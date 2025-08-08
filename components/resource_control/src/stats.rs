// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

use tikv_util::{info, sys::SysQuota};

use crate::{
    event::{Metric, Scope, Severity, SeverityThreshold},
    Config, CpuType, Resource, ResourceType, ACTIVE_KEYSPACE_READ_BYTES,
};

#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct Usage {
    pub cpu_time: f64,
    pub memory_bytes: u64,
    pub disk_bytes: u64,
    pub network_throughput: u64,
    pub read_pool_cpu_time: f64,
    pub read_bytes: u64,
    pub write_bytes: u64,
    pub pending_compact_wal: u8,
    pub mem_table_bytes: u64,
    pub l0_table_bytes: u64,
}

impl Usage {
    pub fn from_metric(metric: &Metric) -> Self {
        let mut usage_stats = Usage::default();
        match metric.resource {
            Resource::Cpu { cpu_time, cpu_type } => {
                usage_stats.cpu_time = cpu_time;
                if cpu_type == CpuType::UnifiedReadPool {
                    usage_stats.read_pool_cpu_time = cpu_time;
                }
            }
            Resource::Read { bytes } => {
                usage_stats.read_bytes = bytes;
            }
            Resource::Write { bytes } => {
                usage_stats.write_bytes = bytes;
            }
            Resource::MemTable { bytes } => {
                usage_stats.mem_table_bytes = bytes;
            }
            Resource::L0Table { bytes } => {
                usage_stats.l0_table_bytes = bytes;
            }
            _ => {}
        }
        usage_stats
    }

    pub fn update_with_config(&mut self, config: Config) {
        let window_secs = config.window_size.as_secs_f64();
        self.read_pool_cpu_time =
            SysQuota::cpu_cores_quota().max(1.0) * window_secs * config.max_read_cpu_ratio;
        self.read_bytes = (config.max_read_bytes_per_second.0 as f64 * window_secs) as u64;
    }

    pub fn is_default(&self) -> bool {
        self.eq(&Usage::default())
    }

    fn is_heavy(&self, heavy_usage: &Usage) -> bool {
        self.cpu_time > heavy_usage.cpu_time
            || self.read_pool_cpu_time > heavy_usage.read_pool_cpu_time
            || self.read_bytes > heavy_usage.read_bytes
            || self.write_bytes > heavy_usage.write_bytes
            || self.mem_table_bytes > heavy_usage.mem_table_bytes
            || self.l0_table_bytes > heavy_usage.l0_table_bytes
    }

    fn add(&mut self, other: &Usage) {
        self.cpu_time += other.cpu_time;
        self.read_pool_cpu_time += other.read_pool_cpu_time;
        self.read_bytes += other.read_bytes;
        self.write_bytes += other.write_bytes;
        self.mem_table_bytes += other.mem_table_bytes;
        self.l0_table_bytes += other.l0_table_bytes;
    }

    pub fn subtract(&mut self, other: &Usage) {
        self.cpu_time -= other.cpu_time;
        self.read_pool_cpu_time -= other.read_pool_cpu_time;
        self.read_bytes -= other.read_bytes;
        self.write_bytes -= other.write_bytes;
        self.mem_table_bytes -= other.mem_table_bytes;
        self.l0_table_bytes -= other.l0_table_bytes;
    }

    fn divide(&self, v: usize) -> Usage {
        assert!(v > 0);
        let mut usage_stats = *self;
        usage_stats.cpu_time /= v as f64;
        usage_stats.read_pool_cpu_time /= v as f64;
        usage_stats.read_bytes /= v as u64;
        usage_stats.write_bytes /= v as u64;
        usage_stats.mem_table_bytes /= v as u64;
        usage_stats.l0_table_bytes /= v as u64;
        usage_stats
    }

    fn multiply(&self, v: usize) -> Usage {
        let mut usage_stats = *self;
        usage_stats.cpu_time *= v as f64;
        usage_stats.read_pool_cpu_time *= v as f64;
        usage_stats.read_bytes *= v as u64;
        usage_stats.write_bytes *= v as u64;
        usage_stats.mem_table_bytes *= v as u64;
        usage_stats.l0_table_bytes *= v as u64;
        usage_stats
    }

    fn update_resource_severity(
        &self,
        total_quota: &Usage,
        resource_stats: &mut ResourceStats,
        severity_threshold: SeverityThreshold,
    ) {
        let cpu_ratio = self.cpu_time / total_quota.cpu_time;
        let cpu_severity = Severity::get_severity(cpu_ratio, severity_threshold);
        resource_stats.update_severity(
            ResourceType::Cpu {
                cpu_type: CpuType::ToTal,
            },
            cpu_severity,
        );

        let read_pool_cpu_ratio = self.read_pool_cpu_time / total_quota.read_pool_cpu_time;
        let read_pool_cpu_ratio_severity =
            Severity::get_severity(read_pool_cpu_ratio, severity_threshold);
        resource_stats.update_severity(
            ResourceType::Cpu {
                cpu_type: CpuType::UnifiedReadPool,
            },
            read_pool_cpu_ratio_severity,
        );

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

        let read_ratio = self.read_bytes as f64 / total_quota.read_bytes as f64;
        let read_severity = Severity::get_severity(read_ratio, severity_threshold);
        info!(
            "resource control update_resource_severity read_ratio {} read_severity {}",
            read_ratio, read_severity
        );
        resource_stats.update_severity(ResourceType::Read, read_severity);
    }
}

#[derive(Default, Clone)]
pub struct WindowStats {
    pub(crate) queue: VecDeque<(Instant, Usage)>,
}

impl WindowStats {
    fn total(&self) -> usize {
        self.queue.len()
    }

    fn usage(&self) -> Usage {
        let mut stats = Usage::default();
        for (_, usage) in self.queue.iter() {
            stats.add(usage);
        }
        stats
    }

    fn evict_old(&mut self, window_size: Duration, now: Instant) {
        while let Some((instant, _)) = self.queue.front() {
            if now.duration_since(*instant) > window_size {
                self.queue.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn oldest(&self) -> Option<(Instant, Usage)> {
        self.queue
            .front()
            .map(|(instant, usage_stats)| (*instant, *usage_stats))
    }

    pub fn latest(&self) -> Option<(Instant, Usage)> {
        self.queue
            .back()
            .map(|(instant, usage_stats)| (*instant, *usage_stats))
    }
}

#[derive(Default)]
pub struct KeyspaceStats {
    pub(crate) regions: HashMap<u64, WindowStats>,
}

impl KeyspaceStats {
    fn total(&self) -> usize {
        self.regions.values().map(|v| v.total()).sum()
    }

    pub(crate) fn usage(&self) -> Usage {
        let mut stats = Usage::default();
        for (_, region_stats) in self.regions.iter() {
            stats.add(&region_stats.usage());
        }
        stats
    }

    fn evict_old(&mut self, window_size: Duration, now: Instant) {
        self.regions.retain(|_, region_stats| {
            region_stats.evict_old(window_size, now);
            region_stats.total() > 0
        });
    }
}

pub struct KeyspaceResource {
    severity: Severity,
    keyspace_metrics: Vec<Metric>,
    active_pos: usize,
}

#[derive(Default)]
pub struct ResourceStats {
    pub(crate) resources: HashMap<ResourceType, KeyspaceResource>,
    pub(crate) keyspace_quota: Usage,
}

impl ResourceStats {
    fn update_severity(&mut self, resource_type: ResourceType, severity: Severity) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.severity = severity)
            .or_insert(KeyspaceResource {
                severity,
                keyspace_metrics: Vec::default(),
                active_pos: 0,
            });
    }

    fn get_severity(&mut self, resource_type: ResourceType) -> Severity {
        self.resources
            .get(&resource_type)
            .map(|s| s.severity)
            .unwrap_or(Severity::Normal)
    }

    fn update_metrics(&mut self, resource_type: ResourceType, metrics: Vec<Metric>) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.keyspace_metrics = metrics);
    }

    fn get_metrics(&mut self, resource_type: ResourceType) -> Vec<Metric> {
        self.resources
            .get(&resource_type)
            .map(|s| s.keyspace_metrics.clone())
            .unwrap_or_default()
    }

    fn update_active_pos(&mut self, resource_type: ResourceType, active_pos: usize) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.active_pos = active_pos);
    }

    fn get_active_metrics(&mut self) -> Option<Vec<Metric>> {
        let mut active_metrics = Vec::new();
        for keyspace_resource in self.resources.values() {
            for i in 0..keyspace_resource.active_pos {
                let mut metric = keyspace_resource.keyspace_metrics[i];
                metric.severity = keyspace_resource.severity;
                active_metrics.push(metric);
            }
        }
        self.resources
            .retain(|_, keyspace_resource| keyspace_resource.severity.is_abnormal());
        if active_metrics.is_empty() {
            return None;
        }
        Some(active_metrics)
    }
}

pub struct GlobalStats {
    pub(crate) keyspaces: HashMap<u32, KeyspaceStats>,
    pub(crate) global_stats: HashMap<ResourceType, WindowStats>,
    pub(crate) resource_stats: ResourceStats,
    pub(crate) total_quota: Usage,
    pub(crate) window_size: Duration,
    pub(crate) smoothing_factor: f64, /* The `smoothing_factor` is used to control the weight
                                       * ratio between the
                                       * old value and the new target value */
    pub(crate) active_quota_ratio: f64, /* The `active_quota_ratio` represents the proportion of
                                         * the
                                         * active usage to the total quota. */
    pub(crate) min_quota_ratio: f64, /* The `min_quota_ratio` represents the proportion of the
                                      * min usage to the total quota. */
    pub(crate) severity_threshold: SeverityThreshold,
    pub(crate) severity_stressed_factor: f64,
    pub(crate) severity_critical_factor: f64,
    pub(crate) severity_exhausted_factor: f64,
    pub(crate) active_metrics: Option<Vec<Metric>>,
}

impl GlobalStats {
    pub(crate) fn new(total_quota: Usage, config: Config) -> Self {
        let severity_threshold = SeverityThreshold {
            stressed: config.severity_threshold_stressed,
            critical: config.severity_threshold_critical,
            exhausted: config.severity_threshold_exhausted,
        };
        let mut total_quota = total_quota;
        total_quota.update_with_config(config.clone());
        info!(
            "resource control config:{:?}, total quota:{:?}, severity threshold {:?}",
            config, total_quota, severity_threshold
        );
        Self {
            keyspaces: HashMap::new(),
            global_stats: HashMap::new(),
            resource_stats: ResourceStats::default(),
            total_quota,
            window_size: config.window_size.0,
            smoothing_factor: config.smoothing_factor,
            active_quota_ratio: config.active_quota_ratio,
            min_quota_ratio: config.min_quota_ratio,
            severity_threshold,
            severity_stressed_factor: config.severity_stressed_factor,
            severity_critical_factor: config.severity_critical_factor,
            severity_exhausted_factor: config.severity_exhausted_factor,
            active_metrics: None,
        }
    }

    pub(crate) fn update_window_size(&mut self, window_size: Duration) {
        self.window_size = window_size;
    }

    pub(crate) fn update_smoothing_factor(&mut self, smoothing_factor: f64) {
        self.smoothing_factor = smoothing_factor;
    }

    pub(crate) fn update_active_quota_ratio(&mut self, active_quota_ratio: f64) {
        self.active_quota_ratio = active_quota_ratio;
    }

    pub(crate) fn update_min_quota_ratio(&mut self, min_quota_ratio: f64) {
        self.min_quota_ratio = min_quota_ratio;
    }

    pub fn total(&self) -> usize {
        self.keyspaces.values().map(|v| v.total()).sum::<usize>()
            + self.global_stats.values().map(|v| v.total()).sum::<usize>()
    }

    fn usage(&self) -> Usage {
        let mut stats = Usage::default();
        for (_, keyspace_stats) in self.keyspaces.iter() {
            stats.add(&keyspace_stats.usage());
        }

        if let Some(read_pool_stats) = self.global_stats.get(&ResourceType::Cpu {
            cpu_type: CpuType::UnifiedReadPool,
        }) {
            if read_pool_stats.total() > 2 {
                if let Some(((old_instant, old_usage), (new_instant, new_usage))) =
                    read_pool_stats.oldest().zip(read_pool_stats.latest())
                {
                    let dur = new_instant.duration_since(old_instant);
                    stats.read_pool_cpu_time = (new_usage.read_pool_cpu_time
                        - old_usage.read_pool_cpu_time)
                        / dur.as_secs_f64()
                }
            }
        }
        stats
    }

    fn evict_old(&mut self, window_size: Duration, now: Instant) {
        self.keyspaces.retain(|_, keyspace_stats| {
            keyspace_stats.evict_old(window_size, now);
            keyspace_stats.total() > 0
        });
        self.global_stats.retain(|_, window_stats| {
            window_stats.evict_old(window_size, now);
            window_stats.total() > 0
        });
    }

    pub(crate) fn on_metric(&mut self, metric: &Metric) {
        let now = Instant::now();
        match metric.scope {
            Scope::Region {
                keyspace_id,
                region_id,
            } => {
                self.on_region_metric(keyspace_id, region_id, metric, now);
            }
            Scope::Keyspace { keyspace_id: _ } => {}
            Scope::Global => self.on_global_metric(metric, now),
        };
    }

    fn on_region_metric(
        &mut self,
        keyspace_id: u32,
        region_id: u64,
        metric: &Metric,
        now: Instant,
    ) {
        let window_size = self.window_size;
        let usage_stats = Usage::from_metric(metric);
        if usage_stats.is_default() {
            return;
        }
        let keyspace_stats = self.keyspaces.entry(keyspace_id).or_default();
        let region_stats = keyspace_stats.regions.entry(region_id).or_default();
        region_stats.evict_old(window_size, now);
        region_stats.queue.push_back((now, usage_stats));
    }

    fn on_global_metric(&mut self, metric: &Metric, now: Instant) {
        let window_size = self.window_size;
        let usage_stats = Usage::from_metric(metric);
        if usage_stats.is_default() {
            return;
        }
        let window_stats = self
            .global_stats
            .entry(metric.resource.resource_type())
            .or_default();
        window_stats.evict_old(window_size, now);
        window_stats.queue.push_back((now, usage_stats));
    }

    pub(crate) fn take_active_metrics(&mut self) -> Option<Vec<Metric>> {
        self.active_metrics.take()
    }

    pub(crate) fn on_tick(&mut self) {
        self.refresh();
        self.active_metrics = self.resource_stats.get_active_metrics();
    }

    fn refresh(&mut self) {
        info!("resource control refresh metrics {}", self.total());
        let window_size = self.window_size;
        let heavy_usage = self.get_heavy_usage();
        let now = Instant::now();
        self.evict_old(window_size, now);
        self.keyspaces
            .retain(|_, keyspace_stats| keyspace_stats.usage().is_heavy(&heavy_usage));
        self.update_resource_severity();
        self.update_resource_metrics();
        self.redistribute_quota();
    }

    fn update_resource_severity(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        self.usage().update_resource_severity(
            &self.total_quota,
            &mut self.resource_stats,
            self.severity_threshold,
        );
    }

    fn update_resource_metrics(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        {
            let read_severity = self.resource_stats.get_severity(ResourceType::Read);
            if read_severity.is_abnormal() {
                let mut read_usage: Vec<(u32, u64)> = self
                    .keyspaces
                    .iter()
                    .map(|(&keyspace_id, keyspace_stats)| {
                        (keyspace_id, keyspace_stats.usage().read_bytes)
                    })
                    .collect();
                read_usage.sort_by(|a, b| b.1.cmp(&a.1));
                let metrics: Vec<Metric> = read_usage
                    .iter()
                    .map(|(keyspace_id, read_bytes)| Metric {
                        scope: Scope::Keyspace {
                            keyspace_id: *keyspace_id,
                        },
                        resource: Resource::Read { bytes: *read_bytes },
                        severity: read_severity,
                    })
                    .collect();
                self.resource_stats
                    .update_metrics(ResourceType::Read, metrics);
            }
        }
    }

    fn redistribute_quota(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        let window_secs = self.window_size.as_secs().max(1);
        let active_quota = self
            .total_quota
            .multiply((1000.0 * self.active_quota_ratio) as usize)
            .divide(1000);
        let min_quota = self
            .total_quota
            .multiply((1000.0 * self.min_quota_ratio) as usize)
            .divide(1000);
        info!(
            "resource control active quota {:?}, min quota {:?}",
            active_quota, min_quota
        );
        {
            let mut keyspace_read_bytes_quota = self.total_quota.read_bytes / 2;
            let min_read_bytes_quota = min_quota.read_bytes;
            let read_severity = self.resource_stats.get_severity(ResourceType::Read);
            if read_severity.is_abnormal() {
                let mut active_bytes = 0u64;
                let mut active_pos = 0usize;
                let mut metrics = self.resource_stats.get_metrics(ResourceType::Read);
                for &metric in metrics.iter() {
                    if let Resource::Read { bytes } = metric.resource {
                        if let Scope::Keyspace { keyspace_id } = metric.scope {
                            ACTIVE_KEYSPACE_READ_BYTES
                                .with_label_values(&[&keyspace_id.to_string()])
                                .inc_by(bytes);
                        }
                        active_bytes += bytes;
                        active_pos += 1;
                        if active_bytes > active_quota.read_bytes {
                            break;
                        }
                    }
                }
                info!(
                    "resource control active read quota, active_bytes:{} active_pos:{}",
                    active_bytes, active_pos
                );
                self.resource_stats
                    .update_active_pos(ResourceType::Read, active_pos);

                if active_pos == 0 {
                    return;
                }
                let mut factor = 1.0;
                match read_severity {
                    Severity::Normal => {}
                    Severity::Stressed => {
                        keyspace_read_bytes_quota = active_bytes / active_pos as u64;
                        factor = 1.1 * self.severity_stressed_factor;
                    }
                    Severity::Critical => {
                        keyspace_read_bytes_quota = active_bytes / active_pos as u64;
                        factor = 0.9 * self.severity_critical_factor;
                    }
                    Severity::Exhausted => {
                        keyspace_read_bytes_quota = min_read_bytes_quota;
                        factor = self.severity_exhausted_factor;
                    }
                }
                keyspace_read_bytes_quota = (keyspace_read_bytes_quota as f64 * factor) as u64;
                info!(
                    "resource control keyspace read quota, bytes:{}",
                    keyspace_read_bytes_quota
                );
                for metric in metrics.iter_mut() {
                    if let Resource::Read { bytes } = metric.resource {
                        let target_bytes = (bytes as f64 * self.smoothing_factor
                            + keyspace_read_bytes_quota as f64 * (1.0 - self.smoothing_factor))
                            as u64
                            / window_secs;
                        if let Scope::Keyspace { keyspace_id } = metric.scope {
                            info!(
                                "resource control keyspace {} bytes {} target read, bytes:{}",
                                keyspace_id, bytes, target_bytes
                            );
                        }
                        metric.resource = Resource::Read {
                            bytes: target_bytes.max(min_read_bytes_quota / window_secs),
                        }
                    }
                }
                self.resource_stats
                    .update_metrics(ResourceType::Read, metrics);
            }
            self.resource_stats.keyspace_quota.read_bytes = keyspace_read_bytes_quota;
        }
    }

    fn get_heavy_usage(&mut self) -> Usage {
        self.usage().divide(100)
    }
}
