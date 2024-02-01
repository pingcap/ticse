// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use bytes::{Buf, Bytes};
use tikv_util::time::Limiter;

use crate::{
    metrics::ENGINE_THROTTLE_ACTION_COUNTER, DeletePrefixes, LimiterOptions, ShardMeta, ShardTag,
    DEL_PREFIXES_KEY,
};

/// A helper function to evenly distribute `total` into `count` parts.
/// Note: when `total` <= `count`, return `[1; total]`.
pub fn evenly_distribute(total: usize, count: usize) -> Vec<usize> {
    debug_assert!(count > 0);
    if total <= count {
        return vec![1; total];
    }
    let quotient = total / count;
    let remainder = total % count;
    let mut ret = vec![quotient; count];
    for i in 0..remainder {
        ret[i] += 1;
    }
    ret
}

/// Helper for merging or splitting properties.
///
/// Currently only delete prefixes are handled.
///
/// Splitting properties is necessary for the following scenarios:
/// 1. `preprocess_pending_splits` (`build_split_pb`).
///
/// Merging properties is necessary for the following scenarios:
/// 1. `ShardMeta.commit_merge` (merge `ShardMeta` on region merge).
/// 2. `kvengine::Engine::commit_merge` (merge `Shard` on region merge).
/// 3. `restore_keyspace::BackupCluster::gather_sstables` (merge `ShardMeta` on
/// merging backup regions).
pub struct PropertiesHelper {
    del_prefixes: DeletePrefixes,
}

impl PropertiesHelper {
    pub fn new_from_shard_meta(meta: &ShardMeta) -> Self {
        Self::new(
            meta.get_property(DEL_PREFIXES_KEY),
            meta.range.inner_key_off,
        )
    }

    fn new(del_prefixes_bytes: Option<Bytes>, inner_key_off: usize) -> Self {
        let del_prefixes = if let Some(bs) = del_prefixes_bytes {
            DeletePrefixes::unmarshal(bs.chunk(), inner_key_off)
        } else {
            DeletePrefixes::new_with_inner_key_off(inner_key_off)
        };
        Self { del_prefixes }
    }

    pub fn merge_shard_meta(&mut self, other: &ShardMeta) {
        self.merge(
            other
                .get_property(DEL_PREFIXES_KEY)
                .map(|prop| prop.to_vec()),
            other.range.inner_key_off,
        );
    }

    // TODO: pub fn merge_shard(..)

    fn merge(&mut self, del_prefixes_bytes: Option<Vec<u8>>, inner_key_off: usize) {
        // `self.del_prefixes.inner_key_off` & `inner_key_off` are not necessarily
        // equal.
        if let Some(bs) = del_prefixes_bytes {
            let del_prefixes = DeletePrefixes::unmarshal(&bs, inner_key_off);
            self.del_prefixes.merge(&del_prefixes);
        }
    }

    pub fn build_to_shard_meta(&self, meta: &mut ShardMeta) {
        if !self.del_prefixes.prefixes.is_empty() {
            info!(
                "{} PropertiesMerger.build_to_shard_meta: {:?}",
                meta.tag(),
                self.del_prefixes
            );
            meta.set_property(DEL_PREFIXES_KEY, &self.del_prefixes.marshal());
        }
    }

    fn split(&self, start_key: &[u8], end_key: &[u8]) -> DeletePrefixes {
        self.del_prefixes
            .build_split(start_key, end_key, self.del_prefixes.inner_key_off)
    }

    pub fn split_to_properties(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        props: &mut kvenginepb::Properties,
    ) {
        let split_del_prefixes = self.split(start_key, end_key);
        if !split_del_prefixes.is_empty() {
            props.mut_keys().push(DEL_PREFIXES_KEY.to_owned());
            props.mut_values().push(split_del_prefixes.marshal());
        }
    }
}

#[derive(Clone)]
pub struct ShardLimiter {
    enabled: bool, // TODO: support online enable/disable
    limiter: Arc<Limiter>,

    soft_mem_limit: u64,
    hard_mem_limit: u64,
    max_speed_limit: u64,
    min_speed_limit: u64,
}

impl Default for ShardLimiter {
    fn default() -> Self {
        Self::new(&LimiterOptions::default())
    }
}

impl ShardLimiter {
    pub fn new(opt: &LimiterOptions) -> Self {
        let limiter = Arc::new(
            <Limiter>::builder(f64::INFINITY)
                .refill(Duration::from_millis(1))
                .build(),
        );
        Self {
            enabled: opt.enable,
            limiter,
            soft_mem_limit: opt.soft_shard_mem_limit,
            hard_mem_limit: opt.hard_shard_mem_limit,
            max_speed_limit: opt.max_shard_speed_limit,
            min_speed_limit: opt.min_shard_speed_limit,
        }
    }

    pub fn new_from(another: &ShardLimiter) -> Self {
        let limiter = Arc::new(
            <Limiter>::builder(f64::INFINITY)
                .refill(Duration::from_millis(1))
                .build(),
        );
        Self {
            enabled: another.enabled,
            limiter,
            soft_mem_limit: another.soft_mem_limit,
            hard_mem_limit: another.hard_mem_limit,
            max_speed_limit: another.max_speed_limit,
            min_speed_limit: another.min_speed_limit,
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn consume(&self, bytes: usize) -> Duration {
        self.limiter.consume_duration(bytes)
    }

    pub fn unconsume(&self, bytes: usize) {
        self.limiter.unconsume(bytes);
    }

    pub fn is_unlimited(&self) -> bool {
        self.limiter.speed_limit() == f64::INFINITY
    }

    fn update_speed_limit(&self, tag: &ShardTag, throttle: f64) {
        let pre = self.limiter.speed_limit();
        self.limiter.set_speed_limit(throttle);

        if pre.is_infinite() && throttle.is_finite() {
            info!("{} ShardLimiter::start_throttle", tag; "throttle" => throttle);
            ENGINE_THROTTLE_ACTION_COUNTER
                .with_label_values(&["shard_start_throttle"])
                .inc();
        } else if pre.is_finite() && throttle.is_infinite() {
            info!("{} ShardLimiter::stop_throttle", tag; "pre_throttle" => pre);
            ENGINE_THROTTLE_ACTION_COUNTER
                .with_label_values(&["shard_stop_throttle"])
                .inc();
        }
    }

    pub fn update_mem_usage(&self, tag: &ShardTag, bytes: u64) {
        if !self.enabled {
            return;
        }

        let throttle = Self::calc_throttle_by_mem_usage(
            bytes,
            self.soft_mem_limit,
            self.hard_mem_limit,
            self.max_speed_limit,
            self.min_speed_limit,
        );
        debug!("{} ShardLimiter::update_mem_usage", tag;
            "throttle" => throttle,
            "mem_usage" => bytes,
            "enabled" => self.enabled,
        );
        self.update_speed_limit(tag, throttle);
    }

    fn calc_throttle_by_mem_usage(
        bytes: u64,
        soft_limit: u64,
        hard_limit: u64,
        max_speed_limit: u64,
        min_speed_limit: u64,
    ) -> f64 {
        debug_assert!(hard_limit >= soft_limit);
        debug_assert!(max_speed_limit >= min_speed_limit);

        if bytes < soft_limit {
            f64::INFINITY
        } else if bytes >= hard_limit {
            min_speed_limit as f64
        } else if max_speed_limit == min_speed_limit {
            max_speed_limit as f64
        } else {
            (hard_limit - bytes) as f64 / (hard_limit - soft_limit) as f64
                * (max_speed_limit - min_speed_limit) as f64
                + min_speed_limit as f64
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_evenly_distribute() {
        assert_eq!(evenly_distribute(0, 1), Vec::<usize>::new());
        assert_eq!(evenly_distribute(10, 1), vec![10]);
        assert_eq!(evenly_distribute(10, 2), vec![5, 5]);
        assert_eq!(evenly_distribute(10, 3), vec![4, 3, 3]);
        assert_eq!(evenly_distribute(10, 4), vec![3, 3, 2, 2]);
        assert_eq!(evenly_distribute(10, 5), vec![2, 2, 2, 2, 2]);
        assert_eq!(evenly_distribute(10, 6), vec![2, 2, 2, 2, 1, 1]);
        assert_eq!(evenly_distribute(10, 7), vec![2, 2, 2, 1, 1, 1, 1]);
        assert_eq!(evenly_distribute(10, 8), vec![2, 2, 1, 1, 1, 1, 1, 1]);
        assert_eq!(evenly_distribute(10, 9), vec![2, 1, 1, 1, 1, 1, 1, 1, 1]);
        assert_eq!(evenly_distribute(10, 10), vec![1; 10]);
        assert_eq!(evenly_distribute(10, 11), vec![1; 10]);
        assert_eq!(evenly_distribute(10, 100), vec![1; 10]);
    }

    #[test]
    fn test_shard_limiter() {
        let cases = vec![
            (0, f64::INFINITY), // (mem_usage, expected throttle)
            (200, f64::INFINITY),
            (255, f64::INFINITY),
            (256, 50.0),
            (300, 45.8),
            (512, 25.0),
            (600, 17.0),
            (700, 7.5),
            (767, 1.0),
            (768, 1.0),
            (800, 1.0),
        ];

        for (bytes, throttle_mb) in cases {
            let result = ShardLimiter::calc_throttle_by_mem_usage(
                bytes << 20,
                256 << 20,
                768 << 20,
                50 << 20,
                1 << 20,
            );

            let throttle = throttle_mb * 1024.0 * 1024.0;
            let result_mb = result / 1024.0 / 1024.0;
            let diff = (result_mb - throttle_mb).abs();
            assert!(
                result == throttle || diff < 1.0,
                "result: {}, throttle: {}, diff: {}",
                result_mb,
                throttle_mb,
                diff
            );
        }
    }
}
