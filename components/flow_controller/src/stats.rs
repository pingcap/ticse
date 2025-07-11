// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    time::{Duration, Instant},
};

use tikv_util::info;

use crate::event::{Event, Resource, ResourceType, Scope, Severity};

#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub struct UsageStats {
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

impl UsageStats {
    pub fn is_default(&self) -> bool {
        self.eq(&UsageStats::default())
    }

    pub fn add(&mut self, other: &UsageStats) {
        self.cpu_time_ms += other.cpu_time_ms;
        self.read_cpu_time_ms += other.read_cpu_time_ms;
        self.read_bytes += other.read_bytes;
        self.write_bytes += other.write_bytes;
        self.mem_table_bytes += other.mem_table_bytes;
        self.l0_table_bytes += other.l0_table_bytes;
    }

    pub fn subtract(&mut self, other: &UsageStats) {
        self.cpu_time_ms -= other.cpu_time_ms;
        self.read_cpu_time_ms -= other.read_cpu_time_ms;
        self.read_bytes -= other.read_bytes;
        self.write_bytes -= other.write_bytes;
        self.mem_table_bytes -= other.mem_table_bytes;
        self.l0_table_bytes -= other.l0_table_bytes;
    }

    pub fn avg(&mut self, other: &UsageStats) {
        self.add(other);
        self.divide(2);
    }

    pub fn is_heavy(&self, heavy_usage: &UsageStats) -> bool {
        self.cpu_time_ms > heavy_usage.cpu_time_ms
            || self.read_cpu_time_ms > heavy_usage.read_cpu_time_ms
            || self.read_bytes > heavy_usage.read_bytes
            || self.write_bytes > heavy_usage.write_bytes
            || self.mem_table_bytes > heavy_usage.mem_table_bytes
            || self.l0_table_bytes > heavy_usage.l0_table_bytes
    }

    pub fn divide(&self, v: usize) -> UsageStats {
        let mut usage_stats = *self;
        usage_stats.cpu_time_ms /= v as u32;
        usage_stats.read_cpu_time_ms /= v as u32;
        usage_stats.read_bytes /= v as u64;
        usage_stats.write_bytes /= v as u64;
        usage_stats.mem_table_bytes /= v as u64;
        usage_stats.l0_table_bytes /= v as u64;
        usage_stats
    }

    pub fn update_resource_severity(
        &self,
        total_quota: &UsageStats,
        resource_stats: &mut ResourceStats,
    ) {
        let cpu_ratio = self.cpu_time_ms as f64 / total_quota.cpu_time_ms as f64;
        let cpu_severity = Severity::get_severity(cpu_ratio);
        resource_stats.update_severity(ResourceType::Cpu, cpu_severity);

        let memory_ratio = self.memory_bytes as f64 / total_quota.memory_bytes as f64;
        let memory_severity = Severity::get_severity(memory_ratio);
        resource_stats.update_severity(ResourceType::Memory, memory_severity);

        let disk_ratio = self.disk_bytes as f64 / total_quota.disk_bytes as f64;
        let disk_severity = Severity::get_severity(disk_ratio);
        resource_stats.update_severity(ResourceType::Disk, disk_severity);

        let network_throughput_ratio =
            self.network_throughput as f64 / total_quota.network_throughput as f64;
        let network_throughput_severity = Severity::get_severity(network_throughput_ratio);
        resource_stats.update_severity(ResourceType::Network, network_throughput_severity);

        let pending_compact_wal_ratio =
            self.pending_compact_wal as f64 / total_quota.pending_compact_wal as f64;
        let pending_compact_wal_severity = Severity::get_severity(pending_compact_wal_ratio);
        resource_stats.update_severity(
            ResourceType::PendingCompactionWal,
            pending_compact_wal_severity,
        );

        let read_cpu_ratio = self.read_cpu_time_ms as f64 / total_quota.read_cpu_time_ms as f64;
        let read_bytes_ratio = self.read_bytes as f64 / total_quota.read_bytes as f64;
        let read_ratio = read_cpu_ratio.max(read_bytes_ratio);
        let read_severity = Severity::get_severity(read_ratio);
        resource_stats.update_severity(ResourceType::Read, read_severity);
    }
}

#[derive(Default, Clone)]
pub struct RegionStats {
    pub queue: VecDeque<(Instant, UsageStats)>,
    pub usage: UsageStats,
}

impl RegionStats {
    pub fn total(&self) -> usize {
        self.queue.len()
    }

    pub fn evict_old(&mut self, window_size: Duration, now: Instant) -> UsageStats {
        let mut expired_region_stats = UsageStats::default();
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

    pub fn latest(&self) -> Option<UsageStats> {
        self.queue.back().map(|(_, usage_stats)| *usage_stats)
    }
}

#[derive(Default)]
pub struct KeyspaceStats {
    pub regions: HashMap<u64, RegionStats>,
    pub usage: UsageStats,
    pub quota: UsageStats,
}

impl KeyspaceStats {
    pub fn total(&self) -> usize {
        self.regions.values().map(|v| v.total()).sum()
    }

    pub fn evict_old(&mut self, window_size: Duration, now: Instant) -> UsageStats {
        let mut expired_keyspace_stats = UsageStats::default();
        self.regions.retain(|_, region_stats| {
            let expired_region_stats = region_stats.evict_old(window_size, now);
            expired_keyspace_stats.add(&expired_region_stats);
            region_stats.total() > 0
        });
        self.usage.subtract(&expired_keyspace_stats);
        expired_keyspace_stats
    }

    pub fn latest(&self, region_id: u64) -> Option<UsageStats> {
        if let Some(region_stats) = self.regions.get(&region_id) {
            region_stats.latest()
        } else {
            None
        }
    }
}

#[derive(Default)]
pub struct ResourceStats {
    pub resources: HashMap<ResourceType, (Severity, Vec<Event>, usize /* active pos */)>,
    pub keyspace_quota: UsageStats,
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

    pub fn update_events(&mut self, resource_type: ResourceType, events: Vec<Event>) {
        self.resources
            .entry(resource_type)
            .and_modify(|rs| rs.1 = events);
    }

    pub fn get_events(&mut self, resource_type: ResourceType) -> Vec<Event> {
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

    pub fn get_active_events(&self) -> Option<Vec<Event>> {
        let mut active_events = Vec::new();
        for (_severity, events, active_pos) in self.resources.values() {
            for i in 0..*active_pos {
                active_events.push(events[i]);
            }
        }
        if active_events.is_empty() {
            return None;
        }
        Some(active_events)
    }
}

pub struct GlobalStats {
    pub keyspaces: HashMap<u32, KeyspaceStats>,
    pub resource_stats: ResourceStats,
    pub usage: UsageStats,
    pub total_quota: UsageStats,
    pub window_size: Duration,
    pub last_time: Instant,
}

impl GlobalStats {
    pub fn new(total_quota: UsageStats, window_size: Duration) -> Self {
        Self {
            keyspaces: HashMap::new(),
            resource_stats: ResourceStats::default(),
            usage: UsageStats::default(),
            total_quota,
            window_size,
            last_time: Instant::now(),
        }
    }

    pub fn total(&self) -> usize {
        self.keyspaces.values().map(|v| v.total()).sum()
    }

    pub fn evict_old(&mut self, window_size: Duration, now: Instant) -> UsageStats {
        let mut expired_global_stats = UsageStats::default();
        self.keyspaces.retain(|_, keyspace_stats| {
            let expired_keyspace_stats = keyspace_stats.evict_old(window_size, now);
            expired_global_stats.add(&expired_keyspace_stats);
            keyspace_stats.total() > 0
        });
        self.usage.subtract(&expired_global_stats);
        expired_global_stats
    }

    pub fn latest(&mut self, keyspace_id: u32, region_id: u64) -> Option<UsageStats> {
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
        usage_stats: UsageStats,
    ) -> Option<Vec<Event>> {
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

        if now.duration_since(self.last_time) > window_size / 10 {
            self.last_time = now;
            self.refresh();
            return self.resource_stats.get_active_events();
        }
        None
    }

    pub fn refresh(&mut self) {
        info!("refresh events {}", self.total());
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
        self.update_resource_events();
        self.redistribute_quota();
    }

    pub fn update_resource_severity(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        self.usage
            .update_resource_severity(&self.total_quota, &mut self.resource_stats);
    }

    pub fn update_resource_events(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        {
            let cpu_severity = self.resource_stats.get_severity(ResourceType::Cpu);
            if cpu_severity.is_not_normal() {
                let mut cpu_time_ms_usage: Vec<(u32, u32)> = self
                    .keyspaces
                    .iter()
                    .map(|(&keyspace_id, keyspace_stats)| {
                        (keyspace_id, keyspace_stats.usage.cpu_time_ms)
                    })
                    .collect();
                cpu_time_ms_usage.sort_by(|a, b| b.1.cmp(&a.1));
                let events: Vec<Event> = cpu_time_ms_usage
                    .iter()
                    .map(|(keyspace_id, cpu_time_ms)| Event {
                        scope: Scope::Keyspace {
                            keyspace_id: *keyspace_id,
                        },
                        resource: Resource::Cpu {
                            cpu_time_ms: *cpu_time_ms,
                        },
                        severity: cpu_severity,
                    })
                    .collect();
                self.resource_stats.update_events(ResourceType::Cpu, events);
            }
        }
        {
            let memory_severity = self.resource_stats.get_severity(ResourceType::Memory);
            if memory_severity.is_not_normal() {
                let mut memory_usage: Vec<(u32, u64)> = self
                    .keyspaces
                    .iter()
                    .map(|(&keyspace_id, keyspace_stats)| {
                        (keyspace_id, keyspace_stats.usage.memory_bytes)
                    })
                    .collect();
                memory_usage.sort_by(|a, b| b.1.cmp(&a.1));
                let events: Vec<Event> = memory_usage
                    .iter()
                    .map(|(keyspace_id, memory_bytes)| Event {
                        scope: Scope::Keyspace {
                            keyspace_id: *keyspace_id,
                        },
                        resource: Resource::Memory {
                            used_bytes: *memory_bytes,
                        },
                        severity: memory_severity,
                    })
                    .collect();
                self.resource_stats
                    .update_events(ResourceType::Memory, events);
            }
        }
        {
            let read_severity = self.resource_stats.get_severity(ResourceType::Read);
            if read_severity.is_not_normal() {
                let mut read_usage: Vec<(u32, u32, u64)> = self
                    .keyspaces
                    .iter()
                    .map(|(&keyspace_id, keyspace_stats)| {
                        (
                            keyspace_id,
                            keyspace_stats.usage.read_cpu_time_ms,
                            keyspace_stats.usage.read_bytes,
                        )
                    })
                    .collect();
                read_usage.sort_by(|a, b| b.1.cmp(&a.1));
                let events: Vec<Event> = read_usage
                    .iter()
                    .map(|(keyspace_id, read_cpu_time_ms, read_bytes)| Event {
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
                    .update_events(ResourceType::Read, events);
            }
        }
    }

    pub fn redistribute_quota(&mut self) {
        if self.total_quota.is_default() {
            return;
        }
        let mut total_clone = self.total_quota;
        total_clone.subtract(&self.total_quota.divide(4));
        let active_quota = total_clone;
        {
            let mut keyspace_cpu_quota = self.total_quota.cpu_time_ms / 2;
            let cpu_severity = self.resource_stats.get_severity(ResourceType::Cpu);
            if cpu_severity.is_not_normal() {
                let mut active_cpu_time_ms = 0u32;
                let mut active_pos = 0usize;
                let events = self.resource_stats.get_events(ResourceType::Cpu);
                for &event in events.iter() {
                    if let Resource::Cpu { cpu_time_ms } = event.resource {
                        active_cpu_time_ms += cpu_time_ms;
                        active_pos += 1;
                        if active_cpu_time_ms > active_quota.cpu_time_ms {
                            break;
                        }
                    }
                }
                self.resource_stats
                    .update_active_pos(ResourceType::Cpu, active_pos);
                match cpu_severity {
                    Severity::Normal => {}
                    Severity::Stressed => {
                        keyspace_cpu_quota = active_cpu_time_ms / active_pos as u32;
                    }
                    Severity::Critical => {
                        keyspace_cpu_quota = active_cpu_time_ms / 2 / active_pos as u32;
                    }
                    Severity::Exhausted => keyspace_cpu_quota /= 50,
                }
            }
            self.resource_stats.keyspace_quota.cpu_time_ms = keyspace_cpu_quota;
        }
        {
            let mut keyspace_read_cpu_quota = self.total_quota.read_cpu_time_ms / 2;
            let mut keyspace_read_bytes_quota = self.total_quota.read_bytes / 2;
            let read_severity = self.resource_stats.get_severity(ResourceType::Read);
            if read_severity.is_not_normal() {
                let mut active_cpu_time_ms = 0u32;
                let mut active_bytes = 0u64;
                let mut active_pos = 0usize;
                let mut events = self.resource_stats.get_events(ResourceType::Read);
                for &event in events.iter() {
                    if let Resource::Read { cpu_time_ms, bytes } = event.resource {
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
                self.resource_stats
                    .update_active_pos(ResourceType::Read, active_pos);
                match read_severity {
                    Severity::Normal => {}
                    Severity::Stressed => {
                        keyspace_read_cpu_quota = active_cpu_time_ms / active_pos as u32;
                        keyspace_read_bytes_quota = active_bytes / active_pos as u64;
                    }
                    Severity::Critical => {
                        keyspace_read_cpu_quota = active_cpu_time_ms / 2 / active_pos as u32;
                        keyspace_read_bytes_quota = active_bytes / 2 / active_pos as u64;
                    }
                    Severity::Exhausted => {
                        keyspace_read_cpu_quota /= 50;
                        keyspace_read_bytes_quota /= 50;
                    }
                }

                for event in events.iter_mut() {
                    if let Resource::Read { cpu_time_ms, bytes } = event.resource {
                        event.resource = Resource::Read {
                            cpu_time_ms: (cpu_time_ms + keyspace_read_cpu_quota)
                                / 2
                                / self.window_size.as_secs().max(1) as u32,
                            bytes: (bytes + keyspace_read_bytes_quota)
                                / 2
                                / self.window_size.as_secs().max(1),
                        }
                    }
                }
                self.resource_stats
                    .update_events(ResourceType::Read, events);
            }
            self.resource_stats.keyspace_quota.read_cpu_time_ms = keyspace_read_cpu_quota;
            self.resource_stats.keyspace_quota.read_bytes = keyspace_read_bytes_quota;
        }
    }

    pub fn get_heavy_usage(&mut self) -> UsageStats {
        self.usage.divide(100)
    }
}
