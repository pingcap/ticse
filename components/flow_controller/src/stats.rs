// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

use tikv_util::info;

use crate::{
    event::{Metric, Resource, ResourceType, Scope, Severity, SeverityThreshold},
    ACTIVE_KEYSPACE_READ_BYTES, ACTIVE_KEYSPACE_READ_CPU,
};

#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct Usage {
    pub cpu_time_ms: u32,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
    pub network_throughput: u64,
    pub read_cpu_time_ms: u32,
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub pending_compact_wal: u8,
    pub mem_table_bytes: u64,
    pub l0_table_bytes: u64,
}

impl Usage {
    pub fn is_default(&self) -> bool {
        self.eq(&Usage::default())
    }

    pub fn add(&mut self, other: &Usage) {
        self.cpu_time_ms += other.cpu_time_ms;
        self.read_cpu_time_ms += other.read_cpu_time_ms;
        self.read_bytes += other.read_bytes;
        self.write_bytes += other.write_bytes;
        self.mem_table_bytes += other.mem_table_bytes;
        self.l0_table_bytes += other.l0_table_bytes;
    }

    pub fn subtract(&mut self, other: &Usage) {
        self.cpu_time_ms -= other.cpu_time_ms;
        self.read_cpu_time_ms -= other.read_cpu_time_ms;
        self.read_bytes -= other.read_bytes;
        self.write_bytes -= other.write_bytes;
        self.mem_table_bytes -= other.mem_table_bytes;
        self.l0_table_bytes -= other.l0_table_bytes;
    }

    pub fn avg(&mut self, other: &Usage) {
        self.add(other);
        *self = self.divide(2);
    }

    pub fn is_heavy(&self, heavy_usage: &Usage) -> bool {
        self.cpu_time_ms > heavy_usage.cpu_time_ms
            || self.read_cpu_time_ms > heavy_usage.read_cpu_time_ms
            || self.read_bytes > heavy_usage.read_bytes
            || self.write_bytes > heavy_usage.write_bytes
            || self.mem_table_bytes > heavy_usage.mem_table_bytes
            || self.l0_table_bytes > heavy_usage.l0_table_bytes
    }

    pub fn divide(&self, v: usize) -> Usage {
        assert!(v > 0);
        let mut usage_stats = *self;
        usage_stats.cpu_time_ms /= v as u32;
        usage_stats.read_cpu_time_ms /= v as u32;
        usage_stats.read_bytes /= v as u64;
        usage_stats.write_bytes /= v as u64;
        usage_stats.mem_table_bytes /= v as u64;
        usage_stats.l0_table_bytes /= v as u64;
        usage_stats
    }

    pub fn multiply(&self, v: usize) -> Usage {
        let mut usage_stats = *self;
        usage_stats.cpu_time_ms *= v as u32;
        usage_stats.read_cpu_time_ms *= v as u32;
        usage_stats.read_bytes *= v as u64;
        usage_stats.write_bytes *= v as u64;
        usage_stats.mem_table_bytes *= v as u64;
        usage_stats.l0_table_bytes *= v as u64;
        usage_stats
    }

    pub fn update_resource_severity(
        &self,
        total_quota: &Usage,
        resource_stats: &mut ResourceStats,
        severity_threshold: SeverityThreshold,
    ) {
        let cpu_ratio = self.cpu_time_ms as f64 / total_quota.cpu_time_ms as f64;
        let cpu_severity = Severity::get_severity(cpu_ratio, severity_threshold);
        resource_stats.update_severity(ResourceType::Cpu, cpu_severity);

        let memory_ratio = self.memory_bytes as f64 / total_quota.memory_bytes as f64;
        let memory_severity = Severity::get_severity(memory_ratio, severity_threshold);
        resource_stats.update_severity(ResourceType::Memory, memory_severity);

        let disk_ratio = self.disk_bytes as f64 / total_quota.disk_bytes as f64;
        let disk_severity = Severity::get_severity(disk_ratio, severity_threshold);
        resource_stats.update_severity(ResourceType::Disk, disk_severity);

        let network_throughput_ratio =
            self.network_throughput as f64 / total_quota.network_throughput as f64;
        let network_throughput_severity =
            Severity::get_severity(network_throughput_ratio, severity_threshold);
        resource_stats.update_severity(ResourceType::Network, network_throughput_severity);

        let pending_compact_wal_ratio =
            self.pending_compact_wal as f64 / total_quota.pending_compact_wal as f64;
        let pending_compact_wal_severity =
            Severity::get_severity(pending_compact_wal_ratio, severity_threshold);
        resource_stats.update_severity(
            ResourceType::PendingCompactionWal,
            pending_compact_wal_severity,
        );

        let read_cpu_ratio = self.read_cpu_time_ms as f64 / total_quota.read_cpu_time_ms as f64;
        let read_bytes_ratio = self.read_bytes as f64 / total_quota.read_bytes as f64;
        let read_ratio = read_cpu_ratio.max(read_bytes_ratio);

        let read_severity = Severity::get_severity(read_ratio, severity_threshold);
        info!(
            "flow control update_resource_severity read_cpu_ratio {}, read_bytes_ratio {} read_ratio {} read_severity {}",
            read_cpu_ratio, read_bytes_ratio, read_ratio, read_severity
        );
        resource_stats.update_severity(ResourceType::Read, read_severity);
    }
}

#[derive(Default, Clone)]
pub struct RegionStats {
    pub queue: VecDeque<(Instant, Usage)>,
    pub usage: Usage,
}

impl RegionStats {
    pub fn total(&self) -> usize {
        self.queue.len()
    }

    pub fn evict_old(&mut self, window_size: Duration, now: Instant) -> Usage {
        let mut expired_region_stats = Usage::default();
        while let Some((ts, front_usage_stats)) = self.queue.front() {
            if now.duration_since(*ts) > window_size {
                expired_region_stats.add(front_usage_stats);
                self.queue.pop_front();
            } else {
                break;
            }
        }
        self.usage.subtract(&expired_region_stats);
        expired_region_stats
    }

    pub fn latest(&self) -> Option<Usage> {
        self.queue.back().map(|(_, usage_stats)| *usage_stats)
    }
}

#[derive(Default)]
pub struct KeyspaceStats {
    pub regions: HashMap<u64, RegionStats>,
    pub usage: Usage,
    pub quota: Usage,
}

impl KeyspaceStats {
    pub fn total(&self) -> usize {
        self.regions.values().map(|v| v.total()).sum()
    }

    pub fn evict_old(&mut self, window_size: Duration, now: Instant) -> Usage {
        let mut expired_keyspace_stats = Usage::default();
        self.regions.retain(|_, region_stats| {
            let expired_region_stats = region_stats.evict_old(window_size, now);
            expired_keyspace_stats.add(&expired_region_stats);
            region_stats.total() > 0
        });
        self.usage.subtract(&expired_keyspace_stats);
        expired_keyspace_stats
    }

    pub fn latest(&self, region_id: u64) -> Option<Usage> {
        if let Some(region_stats) = self.regions.get(&region_id) {
            region_stats.latest()
        } else {
            None
        }
    }
}

#[derive(Default)]
pub struct ResourceStats {
    pub resources: HashMap<
        ResourceType,
        (
            Severity,
            Vec<Metric>, // keyspace metrics
            usize,       // active pos
        ),
    >,
    pub keyspace_quota: Usage,
}

impl ResourceStats {
    pub fn update_severity(&mut self, resource_type: ResourceType, severity: Severity) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.0 = severity)
            .or_insert((severity, Vec::default(), 0));
    }

    pub fn get_severity(&mut self, resource_type: ResourceType) -> Severity {
        self.resources
            .get(&resource_type)
            .map(|s| s.0)
            .unwrap_or(Severity::Normal)
    }

    pub fn update_metrics(&mut self, resource_type: ResourceType, metrics: Vec<Metric>) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.1 = metrics);
    }

    pub fn get_metrics(&mut self, resource_type: ResourceType) -> Vec<Metric> {
        self.resources
            .get(&resource_type)
            .map(|s| s.1.clone())
            .unwrap_or_default()
    }

    pub fn update_active_pos(&mut self, resource_type: ResourceType, active_pos: usize) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.2 = active_pos);
    }

    pub fn get_active_pos(&mut self, resource_type: ResourceType) -> usize {
        self.resources
            .get(&resource_type)
            .map(|s| s.2)
            .unwrap_or_default()
    }

    pub fn get_active_metrics(&mut self) -> Option<Vec<Metric>> {
        let mut active_metrics = Vec::new();
        for (severity, metrics, active_pos) in self.resources.values() {
            for i in 0..*active_pos {
                let mut metric = metrics[i];
                metric.severity = *severity;
                active_metrics.push(metric);
            }
        }
        self.resources
            .retain(|_, (severity, ..)| severity.is_not_normal());
        if active_metrics.is_empty() {
            return None;
        }
        Some(active_metrics)
    }
}

pub struct GlobalStats {
    pub keyspaces: HashMap<u32, KeyspaceStats>,
    pub resource_stats: ResourceStats,
    pub usage: Usage,
    pub total_quota: Usage,
    pub window_size: Duration,
    pub stats_interval: Duration,
    pub smoothing_factor: f64, /* The `smoothing_factor` is used to control the weight ratio
                                * between the old value and the new target value */
    pub active_quota_ratio: f64, /* The `active_quota_ratio` represents the proportion of the
                                  * active usage to the total quota. */
    pub min_quota_ratio: f64, /* The `min_quota_ratio` represents the proportion of the
                               * min usage to the total quota. */
    pub severity_threshold: SeverityThreshold,
    pub last_time: Instant,
}

impl GlobalStats {
    pub fn new(
        total_quota: Usage,
        window_size: Duration,
        stats_interval: Duration,
        smoothing_factor: f64,
        active_quota_ratio: f64,
        min_quota_ratio: f64,
        severity_threshold: SeverityThreshold,
    ) -> Self {
        Self {
            keyspaces: HashMap::new(),
            resource_stats: ResourceStats::default(),
            usage: Usage::default(),
            total_quota,
            window_size,
            stats_interval,
            smoothing_factor,
            active_quota_ratio,
            min_quota_ratio,
            severity_threshold,
            last_time: Instant::now(),
        }
    }

    pub fn update_window_size(&mut self, window_size: Duration) {
        self.window_size = window_size;
    }

    pub fn update_stats_interval(&mut self, stats_interval: Duration) {
        self.stats_interval = stats_interval;
    }

    pub fn update_smoothing_factor(&mut self, smoothing_factor: f64) {
        self.smoothing_factor = smoothing_factor;
    }

    pub fn update_active_quota_ratio(&mut self, active_quota_ratio: f64) {
        self.active_quota_ratio = active_quota_ratio;
    }

    pub fn update_min_quota_ratio(&mut self, min_quota_ratio: f64) {
        self.min_quota_ratio = min_quota_ratio;
    }

    pub fn total(&self) -> usize {
        self.keyspaces.values().map(|v| v.total()).sum()
    }

    pub fn evict_old(&mut self, window_size: Duration, now: Instant) -> Usage {
        let mut expired_global_stats = Usage::default();
        self.keyspaces.retain(|_, keyspace_stats| {
            let expired_keyspace_stats = keyspace_stats.evict_old(window_size, now);
            expired_global_stats.add(&expired_keyspace_stats);
            keyspace_stats.total() > 0
        });
        self.usage.subtract(&expired_global_stats);
        expired_global_stats
    }

    pub fn latest(&mut self, keyspace_id: u32, region_id: u64) -> Option<Usage> {
        if let Some(keyspace_stats) = self.keyspaces.get(&keyspace_id) {
            keyspace_stats.latest(region_id)
        } else {
            None
        }
    }

    pub fn on_region_metric(
        &mut self,
        keyspace_id: u32,
        region_id: u64,
        usage_stats: Usage,
    ) -> Option<Vec<Metric>> {
        let window_size = self.window_size;

        let keyspace_stats = self.keyspaces.entry(keyspace_id).or_default();
        let region_stats = keyspace_stats.regions.entry(region_id).or_default();

        let now = Instant::now();
        let old_stats = region_stats.evict_old(window_size, now);
        keyspace_stats.usage.subtract(&old_stats);
        self.usage.subtract(&old_stats);

        region_stats.usage.add(&usage_stats);
        keyspace_stats.usage.add(&usage_stats);
        self.usage.add(&usage_stats);

        region_stats.queue.push_back((now, usage_stats));

        if now.duration_since(self.last_time) > self.stats_interval {
            self.last_time = now;
            self.refresh();
            return self.resource_stats.get_active_metrics();
        }
        None
    }

    pub fn refresh(&mut self) {
        info!("refresh metrics {}", self.total());
        let window_size = self.window_size;
        let heavy_usage = self.get_heavy_usage();
        let now = Instant::now();
        self.evict_old(window_size, now);
        self.keyspaces.retain(|_, keyspace_stats| {
            let is_heavy = keyspace_stats.usage.is_heavy(&heavy_usage);
            if !is_heavy {
                self.usage.subtract(&keyspace_stats.usage)
            }
            is_heavy
        });
        self.update_resource_severity();
        self.update_resource_metrics();
        self.redistribute_quota();
    }

    pub fn update_resource_severity(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        self.usage.update_resource_severity(
            &self.total_quota,
            &mut self.resource_stats,
            self.severity_threshold,
        );
    }

    pub fn update_resource_metrics(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        {
            let read_severity = self.resource_stats.get_severity(ResourceType::Read);
            if read_severity.is_not_normal() {
                let mut read_usage: Vec<(u32, u64, u32)> = self
                    .keyspaces
                    .iter()
                    .map(|(&keyspace_id, keyspace_stats)| {
                        (
                            keyspace_id,
                            keyspace_stats.usage.read_bytes,
                            keyspace_stats.usage.read_cpu_time_ms,
                        )
                    })
                    .collect();
                read_usage.sort_by(|a, b| b.1.cmp(&a.1).then(b.2.cmp(&a.2)));
                let metrics: Vec<Metric> = read_usage
                    .iter()
                    .map(|(keyspace_id, read_bytes, read_cpu_time_ms)| Metric {
                        scope: Scope::Keyspace {
                            keyspace_id: *keyspace_id,
                        },
                        resource: Resource::Read {
                            cpu_time_ms: *read_cpu_time_ms,
                            bytes: *read_bytes,
                        },
                        severity: read_severity,
                    })
                    .collect();
                self.resource_stats
                    .update_metrics(ResourceType::Read, metrics);
            }
        }
    }

    pub fn redistribute_quota(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        let window_secs = self.window_size.as_secs().max(1);
        let active_quota = self
            .total_quota
            .multiply((1000000.0 * self.active_quota_ratio) as usize)
            .divide(1000000);
        let min_quota = self
            .total_quota
            .multiply((1000000.0 * self.min_quota_ratio) as usize)
            .divide(1000000);
        info!(
            "flow control active quota {:?}, min quota {:?}",
            active_quota, min_quota
        );
        {
            let mut keyspace_read_bytes_quota = self.total_quota.read_bytes / 2;
            let mut keyspace_read_cpu_quota = self.total_quota.read_cpu_time_ms / 2;
            let min_read_bytes_quota = min_quota.read_bytes;
            let min_read_cpu_quota = min_quota.read_cpu_time_ms;
            let read_severity = self.resource_stats.get_severity(ResourceType::Read);
            if read_severity.is_not_normal() {
                let mut active_cpu_time_ms = 0u32;
                let mut active_bytes = 0u64;
                let mut active_pos = 0usize;
                let mut metrics = self.resource_stats.get_metrics(ResourceType::Read);
                for &metric in metrics.iter() {
                    if let Resource::Read { cpu_time_ms, bytes } = metric.resource {
                        if let Scope::Keyspace { keyspace_id } = metric.scope {
                            ACTIVE_KEYSPACE_READ_CPU
                                .with_label_values(&[&keyspace_id.to_string()])
                                .inc_by(cpu_time_ms as u64);
                            ACTIVE_KEYSPACE_READ_BYTES
                                .with_label_values(&[&keyspace_id.to_string()])
                                .inc_by(bytes);
                        }
                        active_cpu_time_ms += cpu_time_ms;
                        active_bytes += bytes;
                        active_pos += 1;
                        if active_cpu_time_ms > active_quota.read_cpu_time_ms
                            || active_bytes > active_quota.read_bytes
                        {
                            break;
                        }
                    }
                }
                info!(
                    "flow control active read quota, active_bytes:{} active_cpu_time_ms:{}, active_pos:{}",
                    active_bytes, active_cpu_time_ms, active_pos
                );
                self.resource_stats
                    .update_active_pos(ResourceType::Read, active_pos);

                if active_pos == 0 {
                    return;
                }
                match read_severity {
                    Severity::Normal => {}
                    Severity::Stressed => {
                        keyspace_read_bytes_quota = active_bytes / active_pos as u64;
                        keyspace_read_cpu_quota = active_cpu_time_ms / active_pos as u32;
                    }
                    Severity::Critical => {
                        keyspace_read_bytes_quota = active_bytes / 2 / active_pos as u64;
                        keyspace_read_cpu_quota = active_cpu_time_ms / 2 / active_pos as u32;
                    }
                    Severity::Exhausted => {
                        keyspace_read_bytes_quota = min_read_bytes_quota;
                        keyspace_read_cpu_quota = min_read_cpu_quota;
                    }
                }
                info!(
                    "flow control keyspace read quota, bytes:{}, cpu time ms:{}",
                    keyspace_read_bytes_quota, keyspace_read_cpu_quota
                );
                for metric in metrics.iter_mut() {
                    if let Resource::Read { cpu_time_ms, bytes } = metric.resource {
                        let target_cpu_time_ms = (cpu_time_ms as f64 * self.smoothing_factor
                            + keyspace_read_cpu_quota as f64 * (1.0 - self.smoothing_factor))
                            as u32
                            / window_secs as u32;
                        let target_bytes = (bytes as f64 * self.smoothing_factor
                            + keyspace_read_bytes_quota as f64 * (1.0 - self.smoothing_factor))
                            as u64
                            / window_secs;
                        if let Scope::Keyspace { keyspace_id } = metric.scope {
                            info!(
                                "flow control keyspace {} cpu_time_ms {} bytes {} target read, bytes:{}, cpu time ms:{} ",
                                keyspace_id, cpu_time_ms, bytes, target_bytes, target_cpu_time_ms
                            );
                        }
                        metric.resource = Resource::Read {
                            cpu_time_ms: target_cpu_time_ms
                                .max(min_read_cpu_quota / window_secs as u32),
                            bytes: target_bytes.max(min_read_bytes_quota / window_secs),
                        }
                    }
                }
                self.resource_stats
                    .update_metrics(ResourceType::Read, metrics);
            }
            self.resource_stats.keyspace_quota.read_cpu_time_ms = keyspace_read_cpu_quota;
            self.resource_stats.keyspace_quota.read_bytes = keyspace_read_bytes_quota;
        }
    }

    pub fn get_heavy_usage(&mut self) -> Usage {
        self.usage.divide(100)
    }
}
