// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};

use dashmap::DashMap;

use super::{
    config::ProductMode, HottestResource, KeyspaceAdmissionState, ResourceAttributionCollector,
    WriteAdmissionConfig, WriteTokenBucket,
};

pub trait KeyspaceGovernor: Send + Sync {
    fn local_bucket(&self, keyspace_id: u32) -> Arc<WriteTokenBucket>;

    fn tick(
        &self,
        current_cost_refill_rate: u64,
        keyspace_states: &DashMap<u32, Arc<KeyspaceAdmissionState>>,
        resource_attribution: &ResourceAttributionCollector,
        hottest_resource: HottestResource,
        hottest_pressure: f64,
        high_watermark: f64,
        config: &WriteAdmissionConfig,
    );

    fn on_keyspace_active(&self, keyspace_id: u32, current_cost_refill_rate: u64);

    fn on_keyspace_inactive(&self, keyspace_id: u32);

    fn product_mode(&self) -> ProductMode;
}

pub struct UnifiedTopKGovernor {
    topk_buckets: DashMap<u32, Arc<WriteTokenBucket>>,
    others_bucket: Arc<WriteTokenBucket>,
    topk_set: RwLock<HashSet<u32>>,
    dominant_top_k: usize,
    others_reserve_factor: f64,
    max_keyspace_share: f64,
    rotation_interval: Duration,
    last_rotation: Mutex<Instant>,
    product_mode: ProductMode,
    bucket_burst_seconds: f64,
}

impl UnifiedTopKGovernor {
    pub fn new(config: &WriteAdmissionConfig) -> Self {
        UnifiedTopKGovernor {
            topk_buckets: DashMap::new(),
            others_bucket: WriteTokenBucket::new(
                config.base_cost_refill_rate.0,
                config.bucket_burst_seconds,
            ),
            topk_set: RwLock::new(HashSet::new()),
            dominant_top_k: config.dominant_top_k,
            others_reserve_factor: config.others_reserve_factor,
            max_keyspace_share: config.max_keyspace_share,
            rotation_interval: config.topk_rotation_interval.0,
            last_rotation: Mutex::new(Instant::now()),
            product_mode: config.product_mode,
            bucket_burst_seconds: config.bucket_burst_seconds,
        }
    }

    pub fn others_bucket(&self) -> Arc<WriteTokenBucket> {
        Arc::clone(&self.others_bucket)
    }

    fn rotate_topk(
        &self,
        current_cost_refill_rate: u64,
        keyspace_states: &DashMap<u32, Arc<KeyspaceAdmissionState>>,
        resource_attribution: &ResourceAttributionCollector,
        hottest_resource: HottestResource,
        config: &WriteAdmissionConfig,
    ) {
        let active: HashSet<u32> = keyspace_states.iter().map(|entry| *entry.key()).collect();
        let mut next_topk = HashSet::new();
        if active.len() <= self.dominant_top_k {
            next_topk.extend(active.iter().copied());
        } else {
            for (keyspace_id, _) in
                resource_attribution.top_k(hottest_resource, self.dominant_top_k)
            {
                if active.contains(&keyspace_id) {
                    next_topk.insert(keyspace_id);
                }
            }
            if next_topk.len() < self.dominant_top_k {
                for keyspace_id in active.iter().copied() {
                    if next_topk.len() >= self.dominant_top_k {
                        break;
                    }
                    next_topk.insert(keyspace_id);
                }
            }
        }

        let mut topk_set = self
            .topk_set
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let removed: Vec<_> = topk_set.difference(&next_topk).copied().collect();
        let added: Vec<_> = next_topk.difference(&topk_set).copied().collect();

        for keyspace_id in removed {
            if let Some((_, bucket)) = self.topk_buckets.remove(&keyspace_id) {
                bucket.retire();
            }
        }

        for keyspace_id in added {
            let refill_rate =
                local_refill_rate(current_cost_refill_rate, config.max_keyspace_share);
            let capacity = bucket_capacity(refill_rate, config.bucket_burst_seconds).max(1);
            let recent_share = resource_attribution.share(hottest_resource, keyspace_id);
            let seed_tokens = ((self.others_bucket.capacity() as f64 * recent_share) as u64)
                .min(capacity)
                .min(self.others_bucket.available_tokens());
            if seed_tokens > 0 {
                let _ = self.others_bucket.try_consume(seed_tokens);
            }
            let bucket = WriteTokenBucket::with_initial_tokens(
                refill_rate,
                config.bucket_burst_seconds,
                seed_tokens,
            );
            self.topk_buckets.insert(keyspace_id, bucket);
        }

        *topk_set = next_topk;
    }

    fn should_rotate(&self) -> bool {
        let mut last_rotation = self
            .last_rotation
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if last_rotation.elapsed() < self.rotation_interval {
            return false;
        }
        *last_rotation = Instant::now();
        true
    }

    fn topk_ids(&self) -> Vec<u32> {
        self.topk_set
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .copied()
            .collect()
    }
}

impl KeyspaceGovernor for UnifiedTopKGovernor {
    fn local_bucket(&self, keyspace_id: u32) -> Arc<WriteTokenBucket> {
        if self
            .topk_set
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&keyspace_id)
        {
            if let Some(bucket) = self.topk_buckets.get(&keyspace_id) {
                return Arc::clone(bucket.value());
            }
        }
        Arc::clone(&self.others_bucket)
    }

    fn tick(
        &self,
        current_cost_refill_rate: u64,
        keyspace_states: &DashMap<u32, Arc<KeyspaceAdmissionState>>,
        resource_attribution: &ResourceAttributionCollector,
        hottest_resource: HottestResource,
        hottest_pressure: f64,
        high_watermark: f64,
        config: &WriteAdmissionConfig,
    ) {
        if self.should_rotate() {
            self.rotate_topk(
                current_cost_refill_rate,
                keyspace_states,
                resource_attribution,
                hottest_resource,
                config,
            );
        }

        let active_count = keyspace_states.len();
        let effective_topk_share = if active_count <= self.dominant_top_k {
            1.0
        } else {
            1.0 - (config.others_reserve_factor / self.dominant_top_k as f64).min(1.0)
        };
        let topk_ids = self.topk_ids();
        let topk_total_refill = (current_cost_refill_rate as f64 * effective_topk_share).max(0.0);
        let local_base_refill =
            local_refill_rate(current_cost_refill_rate, config.max_keyspace_share);
        let sum_local_base = local_base_refill.saturating_mul(topk_ids.len() as u64);
        let scale = if sum_local_base as f64 > topk_total_refill && sum_local_base > 0 {
            topk_total_refill / sum_local_base as f64
        } else {
            1.0
        };

        for keyspace_id in topk_ids {
            let Some(bucket) = self.topk_buckets.get(&keyspace_id) else {
                continue;
            };
            let penalty = penalty(
                resource_attribution.share(hottest_resource, keyspace_id),
                config.default_dominant_threshold,
                hottest_pressure,
                high_watermark,
                config.penalty_k,
            );
            let refill_rate = (local_base_refill as f64 * scale * penalty)
                .max(1.0)
                .min(u64::MAX as f64) as u64;
            bucket.update_rate(refill_rate);
            bucket.refill(config.refill_interval.0);
        }

        let others_share = 1.0 - effective_topk_share;
        let others_refill = (current_cost_refill_rate as f64 * others_share)
            .max(0.0)
            .min(u64::MAX as f64) as u64;
        self.others_bucket.update_rate(others_refill);
        self.others_bucket.refill(config.refill_interval.0);
    }

    fn on_keyspace_active(&self, keyspace_id: u32, current_cost_refill_rate: u64) {
        let mut topk_set = self
            .topk_set
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if topk_set.contains(&keyspace_id) {
            return;
        }
        if topk_set.len() >= self.dominant_top_k {
            let others_refill_rate = (current_cost_refill_rate as f64
                * (self.others_reserve_factor / self.dominant_top_k as f64).min(1.0))
            .max(1.0)
            .min(u64::MAX as f64) as u64;
            self.others_bucket.update_rate(others_refill_rate);
            return;
        }
        topk_set.insert(keyspace_id);
        let refill_rate = local_refill_rate(current_cost_refill_rate, self.max_keyspace_share);
        self.topk_buckets.insert(
            keyspace_id,
            WriteTokenBucket::new(refill_rate, self.bucket_burst_seconds),
        );
    }

    fn on_keyspace_inactive(&self, keyspace_id: u32) {
        self.topk_set
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&keyspace_id);
        if let Some((_, bucket)) = self.topk_buckets.remove(&keyspace_id) {
            bucket.retire();
        }
    }

    fn product_mode(&self) -> ProductMode {
        self.product_mode
    }
}

fn local_refill_rate(current_cost_refill_rate: u64, max_keyspace_share: f64) -> u64 {
    (current_cost_refill_rate as f64 * max_keyspace_share.clamp(0.0, 1.0))
        .max(1.0)
        .min(u64::MAX as f64) as u64
}

fn bucket_capacity(refill_rate: u64, bucket_burst_seconds: f64) -> u64 {
    (refill_rate as f64 * bucket_burst_seconds.max(0.0))
        .max(0.0)
        .min(u64::MAX as f64) as u64
}

fn penalty(
    share: f64,
    dominant_threshold: f64,
    hottest_pressure: f64,
    high_watermark: f64,
    penalty_k: f64,
) -> f64 {
    if hottest_pressure <= high_watermark {
        return 1.0;
    }
    let threshold = dominant_threshold.max(f64::EPSILON);
    let excess = (share / threshold - 1.0).max(0.0);
    let hotness = ((hottest_pressure - high_watermark) / (1.0 - high_watermark)).clamp(0.0, 1.0);
    1.0 / (1.0 + penalty_k * excess * hotness)
}
