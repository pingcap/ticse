// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    ops::DerefMut,
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc, RwLock,
    },
};

use tikv_util::{info, mpsc};

use crate::{
    event::Metric,
    stats::{GlobalStats, Usage},
    Config, ReadLimiter, Resource, ResourceEvent, ResourceSubscriber, ResourceType, Scope,
    MAX_BATCH_SIZE,
};

#[async_trait::async_trait]
pub trait ResourceHub: Send + Sync {
    fn add_subscriber(&self, resource_type: ResourceType, subscriber: Box<dyn ResourceSubscriber>);
    fn dispatch(&self, event: &ResourceEvent, data: &EventHubData);
}

#[derive(Clone)]
pub struct EventHub {
    pub(crate) enabled: Arc<AtomicBool>,
    pub(crate) dry_run: Arc<AtomicBool>,
    pub(crate) debug: Arc<AtomicBool>,
    pub(crate) read_limiter: Option<ReadLimiter>,
    pub(crate) data: Arc<RwLock<EventHubData>>,
}

pub struct EventHubData {
    pub(crate) config: Config,
    pub(crate) whitelist_keyspace_ids: Vec<u32>,
    pub(crate) ignore_keyspace_ids: Vec<u32>,
    pub(crate) stats: GlobalStats,
    pub(crate) subscribers: HashMap<ResourceType, Vec<Box<dyn ResourceSubscriber>>>,
}

impl EventHubData {
    pub(crate) fn new(config: Config, global_stats: GlobalStats) -> Self {
        let whitelist_keyspace_ids =
            serde_json::from_str::<Vec<u32>>(&config.whitelist_keyspace_ids).unwrap_or_default();
        let ignore_keyspace_ids =
            serde_json::from_str::<Vec<u32>>(&config.ignore_keyspace_ids).unwrap_or_default();
        Self {
            config: config.clone(),
            whitelist_keyspace_ids,
            ignore_keyspace_ids,
            stats: global_stats,
            subscribers: HashMap::new(),
        }
    }
}

impl EventHub {
    pub fn new(config: Config, global_stats: GlobalStats) -> Self {
        Self {
            enabled: Arc::new(AtomicBool::from(config.enabled)),
            dry_run: Arc::new(AtomicBool::from(config.dry_run)),
            debug: Arc::new(AtomicBool::from(config.debug)),
            read_limiter: None,
            data: Arc::new(RwLock::new(EventHubData::new(config, global_stats))),
        }
    }

    pub fn get_enabled(&self) -> bool {
        self.enabled.load(Relaxed)
    }

    pub fn get_dry_run(&self) -> bool {
        self.dry_run.load(Relaxed)
    }

    pub fn get_debug(&self) -> bool {
        self.debug.load(Relaxed)
    }

    #[allow(dead_code)]
    pub(crate) fn get_keyspace_stats(&self, keyspace_id: u32) -> Option<Usage> {
        let data = self.data.read().unwrap();
        data.stats.keyspaces.get(&keyspace_id).map(|ks| ks.usage)
    }

    pub fn set_read_limiter(&mut self, read_limiter: ReadLimiter) {
        self.read_limiter = Some(read_limiter)
    }

    pub fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.read_limiter.clone()
    }

    fn collect_metric(&self, metric: &Metric, data: &mut EventHubData) {
        if let Scope::Region {
            keyspace_id,
            region_id,
        } = metric.scope
        {
            if !data.whitelist_keyspace_ids.is_empty()
                && !data.whitelist_keyspace_ids.contains(&keyspace_id)
            {
                return;
            }
            if data.ignore_keyspace_ids.contains(&keyspace_id) {
                return;
            }
            let mut usage_stats = Usage::default();
            match metric.resource {
                Resource::Cpu { cpu_time_ms } => {
                    usage_stats.cpu_time_ms = cpu_time_ms;
                }
                Resource::Read { bytes, cpu_time_ms } => {
                    usage_stats.read_cpu_time_ms = cpu_time_ms;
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
            if usage_stats.is_default() {
                return;
            }
            data.stats
                .on_region_metric(keyspace_id, region_id, usage_stats);
        }
    }

    pub(crate) fn collect_metrics(&self, metrics: &Vec<Metric>, data: &mut EventHubData) {
        for metric in metrics {
            self.collect_metric(metric, data);
        }

        if let Some(active_metrics) = data.stats.take_active_metrics() {
            for active_metric in active_metrics {
                let active_event = ResourceEvent::CollectMetric(active_metric);
                self.dispatch(&active_event, data);
            }
        }
    }

    fn update_config(&self, new_config: Config, data: &mut EventHubData) {
        let mut config = data.config.clone();
        if config.enabled != new_config.enabled {
            config.enabled = new_config.enabled;
            self.enabled.store(config.enabled, Relaxed);
        }
        if config.dry_run != new_config.dry_run {
            config.dry_run = new_config.dry_run;
            self.dry_run.store(config.dry_run, Relaxed);
        }
        if config.debug != new_config.debug {
            config.debug = new_config.debug;
            self.debug.store(config.debug, Relaxed);
        }
        if config.window_size != new_config.window_size {
            config.window_size = new_config.window_size;
            data.stats.update_window_size(config.window_size.0);
        }
        if config.stats_interval != new_config.stats_interval {
            config.stats_interval = new_config.stats_interval;
            data.stats.update_stats_interval(config.stats_interval.0);
        }
        if config.limiter_timeout != new_config.limiter_timeout {
            config.limiter_timeout = new_config.limiter_timeout;
            if let Some(read_limiter) = &self.read_limiter {
                read_limiter.update_timeout(config.limiter_timeout.0);
            }
        }
        if config.limiter_stats_interval != new_config.limiter_stats_interval {
            config.limiter_stats_interval = new_config.limiter_stats_interval;
            if let Some(read_limiter) = &self.read_limiter {
                read_limiter.update_stats_interval(config.limiter_stats_interval.0);
            }
        }
        if config.whitelist_keyspace_ids != new_config.whitelist_keyspace_ids {
            config.whitelist_keyspace_ids = new_config.whitelist_keyspace_ids.clone();
            data.whitelist_keyspace_ids =
                serde_json::from_str::<Vec<u32>>(&config.whitelist_keyspace_ids)
                    .unwrap_or_default();
        }
        if config.ignore_keyspace_ids != new_config.ignore_keyspace_ids {
            config.ignore_keyspace_ids = new_config.ignore_keyspace_ids.clone();
            data.ignore_keyspace_ids =
                serde_json::from_str::<Vec<u32>>(&config.ignore_keyspace_ids).unwrap_or_default();
        }
        if config.smoothing_factor != new_config.smoothing_factor {
            config.smoothing_factor = new_config.smoothing_factor;
            data.stats.update_smoothing_factor(config.smoothing_factor);
        }
        if config.active_quota_ratio != new_config.active_quota_ratio {
            config.active_quota_ratio = new_config.active_quota_ratio;
            data.stats
                .update_active_quota_ratio(config.active_quota_ratio);
        }
        if config.min_quota_ratio != new_config.min_quota_ratio {
            config.min_quota_ratio = new_config.min_quota_ratio;
            data.stats.update_min_quota_ratio(config.min_quota_ratio);
        }
        if config.severity_stressed_factor != new_config.severity_stressed_factor {
            config.severity_stressed_factor = new_config.severity_stressed_factor;
            data.stats.severity_stressed_factor = config.severity_stressed_factor;
        }
        if config.severity_critical_factor != new_config.severity_critical_factor {
            config.severity_critical_factor = new_config.severity_critical_factor;
            data.stats.severity_critical_factor = config.severity_critical_factor;
        }
        if config.severity_exhausted_factor != new_config.severity_exhausted_factor {
            config.severity_exhausted_factor = new_config.severity_exhausted_factor;
            data.stats.severity_exhausted_factor = config.severity_exhausted_factor;
        }
        if config.severity_threshold_stressed != new_config.severity_threshold_stressed {
            config.severity_threshold_stressed = new_config.severity_threshold_stressed;
            data.stats.severity_threshold.stressed = config.severity_threshold_stressed;
        }
        if config.severity_threshold_critical != new_config.severity_threshold_critical {
            config.severity_threshold_critical = new_config.severity_threshold_critical;
            data.stats.severity_threshold.critical = config.severity_threshold_critical;
        }
        if config.severity_threshold_exhausted != new_config.severity_threshold_exhausted {
            config.severity_threshold_exhausted = new_config.severity_threshold_exhausted;
            data.stats.severity_threshold.exhausted = config.severity_threshold_exhausted;
        }
        if config.max_read_cpu_ratio != new_config.max_read_cpu_ratio {
            config.max_read_cpu_ratio = new_config.max_read_cpu_ratio;
            data.stats.total_quota.update_with_config(config.clone());
        }
        if config.max_read_bytes_per_second != new_config.max_read_bytes_per_second {
            config.max_read_bytes_per_second = new_config.max_read_bytes_per_second;
            data.stats.total_quota.update_with_config(config.clone());
        }
        data.config = config;
    }

    pub fn handle_event(
        &self,
        event: ResourceEvent,
        metrics: &mut Vec<Metric>,
        data: &mut EventHubData,
    ) -> bool {
        match event {
            ResourceEvent::CollectMetric(metric) => {
                if !self.enabled.load(Relaxed) {
                    return false;
                }
                metrics.push(metric);
            }
            ResourceEvent::UpdateConfig(config) => {
                info!("resource control event hub update config {:?}", config);
                self.update_config(config, data);
            }
            ResourceEvent::Stop => {
                info!("resource control event hub stop");
                return true;
            }
        }
        false
    }

    pub fn run(self, receiver: mpsc::Receiver<ResourceEvent>) {
        info!("resource control event hub run");
        let mut metrics = Vec::new();
        while let Ok(event) = receiver.recv() {
            let mut guard = self.data.write().unwrap();
            let data = guard.deref_mut();
            if self.handle_event(event, &mut metrics, data) {
                return;
            }
            while let Ok(event) = receiver.try_recv() {
                if self.handle_event(event, &mut metrics, data) {
                    return;
                }
                if metrics.len() > MAX_BATCH_SIZE {
                    break;
                }
            }
            if !metrics.is_empty() {
                self.collect_metrics(&metrics, data);
                metrics.clear();
            }
        }
    }
}

#[async_trait::async_trait]
impl ResourceHub for EventHub {
    fn add_subscriber(&self, resource_type: ResourceType, subscriber: Box<dyn ResourceSubscriber>) {
        let mut data = self.data.write().unwrap();
        data.subscribers
            .entry(resource_type)
            .or_default()
            .push(subscriber);
    }

    fn dispatch(&self, event: &ResourceEvent, data: &EventHubData) {
        let ResourceEvent::CollectMetric(metric) = event else {
            return;
        };
        if let Some(subscribers) = data.subscribers.get(&metric.resource.resource_type()) {
            for sub in subscribers {
                sub.on_event(event);
            }
        }
    }
}
