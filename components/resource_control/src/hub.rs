// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    ops::{Deref, DerefMut},
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc, RwLock,
    },
    time::Duration,
};

use tikv_util::info;

use crate::{
    event::Metric,
    stats::{GlobalStats, Usage},
    AtomicDuration, Config, ReadLimiter, ResourceEvent, ResourceSubscriber, ResourceType, Scope,
    TimeUnit,
};

#[async_trait::async_trait]
pub trait ResourceHub: Send + Sync {
    fn register_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    );
    fn on_events(&self, events: &[ResourceEvent]) -> bool /* stop */;
}

#[derive(Clone)]
pub struct EventHub {
    pub(crate) core: Arc<EventHubCore>,
    pub(crate) read_limiter: Option<ReadLimiter>,
}

pub struct EventHubCore {
    pub(crate) enabled: AtomicBool,
    pub(crate) dry_run: AtomicBool,
    pub(crate) debug: AtomicBool,
    pub(crate) stopped: AtomicBool,
    pub(crate) stats_interval: AtomicDuration,
    pub(crate) data: RwLock<EventHubData>,
}

impl EventHubCore {
    pub(crate) fn new(config: Config, global_stats: GlobalStats) -> Self {
        Self {
            enabled: AtomicBool::from(config.enabled),
            dry_run: AtomicBool::from(config.dry_run),
            debug: AtomicBool::from(config.debug),
            stopped: AtomicBool::from(false),
            stats_interval: AtomicDuration::new(config.stats_interval.0, TimeUnit::Millisecond),
            data: RwLock::new(EventHubData::new(config, global_stats)),
        }
    }
}

impl Deref for EventHub {
    type Target = EventHubCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct EventHubData {
    pub(crate) config: Config,
    pub(crate) whitelist_keyspace_ids: Vec<u32>,
    pub(crate) ignore_keyspace_ids: Vec<u32>,
    pub(crate) stats: GlobalStats,
    pub(crate) subscribers: HashMap<ResourceType, Vec<Box<dyn ResourceSubscriber>>>,
    pub(crate) metrics: Option<Vec<Metric>>,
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
            metrics: Some(Vec::new()),
        }
    }

    pub(crate) fn get_keyspace_stats(&self, keyspace_id: u32) -> Option<Usage> {
        self.stats.keyspaces.get(&keyspace_id).map(|ks| ks.usage())
    }

    fn allow(&mut self, keyspace_id: u32) -> bool {
        if !self.whitelist_keyspace_ids.is_empty()
            && !self.whitelist_keyspace_ids.contains(&keyspace_id)
        {
            return false;
        }
        !self.ignore_keyspace_ids.contains(&keyspace_id)
    }

    fn collect_metric(&mut self, metric: &Metric) {
        let keyspace_id = match metric.scope {
            Scope::Region {
                keyspace_id,
                region_id: _,
            } => Some(keyspace_id),
            Scope::Keyspace { keyspace_id } => Some(keyspace_id),
            Scope::Global => None,
        };

        if let Some(keyspace_id) = keyspace_id {
            if !self.allow(keyspace_id) {
                return;
            }
        }
        self.stats.on_metric(metric);
    }

    fn dispatch(&mut self, event: &ResourceEvent) {
        let ResourceEvent::CollectMetric(metric) = event else {
            return;
        };
        if let Some(subscribers) = self.subscribers.get(&metric.resource.resource_type()) {
            for sub in subscribers {
                sub.on_event(event);
            }
        }
    }

    fn collect_metrics(&mut self, metrics: &Vec<Metric>) {
        if metrics.is_empty() {
            return;
        }
        for metric in metrics {
            self.collect_metric(metric);
        }
    }

    fn on_tick(&mut self) {
        self.stats.on_tick();
        if let Some(active_metrics) = self.stats.take_active_metrics() {
            for active_metric in active_metrics {
                let active_event = ResourceEvent::CollectMetric(active_metric);
                self.dispatch(&active_event);
            }
        }
    }
}

impl EventHub {
    pub(crate) fn new(config: Config, global_stats: GlobalStats) -> Self {
        Self {
            core: Arc::new(EventHubCore::new(config, global_stats)),
            read_limiter: None,
        }
    }

    pub(crate) fn get_enabled(&self) -> bool {
        self.enabled.load(Relaxed)
    }

    pub(crate) fn get_dry_run(&self) -> bool {
        self.dry_run.load(Relaxed)
    }

    pub(crate) fn get_debug(&self) -> bool {
        self.debug.load(Relaxed)
    }

    pub(crate) fn get_stopped(&self) -> bool {
        self.stopped.load(Relaxed)
    }

    pub(crate) fn get_stats_interval(&self) -> Duration {
        self.stats_interval.load()
    }

    #[allow(dead_code)]
    pub(crate) fn get_keyspace_stats(&self, keyspace_id: u32) -> Option<Usage> {
        let data = self.data.read().unwrap();
        data.get_keyspace_stats(keyspace_id)
    }

    pub(crate) fn set_read_limiter(&mut self, read_limiter: ReadLimiter) {
        self.read_limiter = Some(read_limiter)
    }

    pub(crate) fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.read_limiter.clone()
    }

    fn update_config(&self, new_config: &Config, data: &mut EventHubData) {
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
            self.stats_interval.store(config.stats_interval.0);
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
        if config.max_read_wait_time != new_config.max_read_wait_time {
            config.max_read_wait_time = new_config.max_read_wait_time;
            if let Some(read_limiter) = &self.read_limiter {
                read_limiter.update_max_wait_time(config.max_read_wait_time.0);
            }
        }
        data.stats.total_quota.update_with_config(config.clone());
        data.config = config;
    }

    fn handle_event(
        &self,
        metrics: &mut Vec<Metric>,
        event: &ResourceEvent,
        data: &mut EventHubData,
    ) -> bool /* stop */ {
        match event {
            ResourceEvent::CollectMetric(metric) => {
                if !self.enabled.load(Relaxed) {
                    return false;
                }
                metrics.push(*metric);
            }
            ResourceEvent::UpdateConfig(config) => {
                info!("resource control event hub update config {:?}", config);
                self.update_config(config, data);
            }
            ResourceEvent::Tick => {
                if !metrics.is_empty() {
                    data.collect_metrics(metrics);
                    metrics.clear();
                }
                info!("resource control event hub tick");
                data.on_tick();
            }
            ResourceEvent::Stop => {
                self.stopped.store(true, Relaxed);
                info!("resource control event hub stop");
                return true;
            }
        }
        false
    }
}

#[async_trait::async_trait]
impl ResourceHub for EventHub {
    fn register_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    ) {
        let mut data = self.data.write().unwrap();
        data.subscribers
            .entry(resource_type)
            .or_default()
            .push(subscriber);
    }

    fn on_events(&self, events: &[ResourceEvent]) -> bool /* stop */ {
        info!("resource control on events {} ", events.len());
        let mut guard = self.data.write().unwrap();
        let data = guard.deref_mut();
        let mut metrics = data.metrics.take().unwrap();
        for event in events {
            if self.handle_event(&mut metrics, event, data) {
                return true;
            }
        }
        data.collect_metrics(&metrics);
        metrics.clear();
        data.metrics = Some(metrics);
        false
    }
}
