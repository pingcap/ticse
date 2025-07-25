// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        Arc, Mutex, RwLock,
    },
    time::Duration,
};

use tikv_util::{info, mpsc, sys::SysQuota};

use crate::{
    event::{Metric, ResourceType},
    stats::{GlobalStats, Usage},
    Config, Event, Publisher, ReadLimiter, Resource, Scope, SeverityThreshold, Subscriber,
};

#[async_trait::async_trait]
pub trait Hub: Send + Sync {
    fn publisher(&self) -> Arc<dyn Publisher>;
    fn add_subscriber(&self, resource_type: ResourceType, subscriber: Arc<dyn Subscriber>);
    fn dispatch(&self, event: &Event);
}

#[derive(Clone)]
pub struct EventHub {
    config: Arc<Mutex<Config>>,
    enabled: Arc<AtomicBool>,
    dry_run: Arc<AtomicBool>,
    debug: Arc<AtomicBool>,
    whitelist_keyspace_ids: Arc<Mutex<Vec<u32>>>,
    ignore_keyspace_ids: Arc<Mutex<Vec<u32>>>,
    publisher: Arc<dyn Publisher>,
    stats: Arc<Mutex<GlobalStats>>,
    subscribers: Arc<RwLock<HashMap<ResourceType, Vec<Arc<dyn Subscriber>>>>>,
    read_limiter: Option<ReadLimiter>,
}

impl EventHub {
    pub fn new(publisher: Arc<dyn Publisher>, config: Config, total_quota: Usage) -> Self {
        let severity_threshold = SeverityThreshold {
            stressed: config.severity_threshold_stressed,
            critical: config.severity_threshold_critical,
            exhausted: config.severity_threshold_exhausted,
        };
        info!(
            "new flow control event hub, config:{:?}, total quota:{:?}, severity threshold {:?}",
            config, total_quota, severity_threshold
        );
        let global_stats = GlobalStats::new(
            total_quota,
            Duration::from_secs(config.window_secs),
            Duration::from_secs(config.stats_interval_secs),
            config.smoothing_factor,
            config.active_quota_ratio,
            config.min_quota_ratio,
            severity_threshold,
        );
        let whitelist_keyspace_ids =
            serde_json::from_str::<Vec<u32>>(&config.whitelist_keyspace_ids).unwrap_or_default();
        let ignore_keyspace_ids =
            serde_json::from_str::<Vec<u32>>(&config.ignore_keyspace_ids).unwrap_or_default();
        Self {
            config: Arc::new(Mutex::new(config.clone())),
            enabled: Arc::new(AtomicBool::from(config.enabled)),
            dry_run: Arc::new(AtomicBool::from(config.dry_run)),
            debug: Arc::new(AtomicBool::from(config.debug)),
            whitelist_keyspace_ids: Arc::new(Mutex::new(whitelist_keyspace_ids)),
            ignore_keyspace_ids: Arc::new(Mutex::new(ignore_keyspace_ids)),
            publisher,
            stats: Arc::new(Mutex::new(global_stats)),
            subscribers: Arc::new(RwLock::new(HashMap::new())),
            read_limiter: None,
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

    pub fn get(&self, keyspace_id: u32) -> Option<Usage> {
        let stats = self.stats.lock().unwrap();
        stats.keyspaces.get(&keyspace_id).map(|ks| ks.usage)
    }

    pub fn set_read_limiter(&mut self, read_limiter: ReadLimiter) {
        self.read_limiter = Some(read_limiter)
    }

    pub fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.read_limiter.clone()
    }

    fn collect_metric(&self, metric: Metric) {
        let mut active_metrics = None;
        if let Scope::Region {
            keyspace_id,
            region_id,
        } = metric.scope
        {
            let whitelist_keyspace_ids = self.whitelist_keyspace_ids.lock().unwrap();
            if !whitelist_keyspace_ids.is_empty() && !whitelist_keyspace_ids.contains(&keyspace_id)
            {
                return;
            }
            let ignore_keyspace_ids = self.ignore_keyspace_ids.lock().unwrap();
            if ignore_keyspace_ids.contains(&keyspace_id) {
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
            let mut stats = self.stats.lock().unwrap();
            active_metrics = stats.on_region_metric(keyspace_id, region_id, usage_stats);
        }
        if let Some(active_metrics) = active_metrics {
            for active_metric in active_metrics {
                let active_event = Event::CollectMetric(active_metric);
                self.dispatch(&active_event);
            }
        }
    }

    fn update_config(&self, new_config: Config) {
        let mut config = self.config.lock().unwrap();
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
        if config.window_secs != new_config.window_secs {
            config.window_secs = new_config.window_secs;
            let mut stats = self.stats.lock().unwrap();
            stats.update_window_size(Duration::from_secs(config.window_secs));
        }
        if config.stats_interval_secs != new_config.stats_interval_secs {
            config.stats_interval_secs = new_config.stats_interval_secs;
            let mut stats = self.stats.lock().unwrap();
            stats.update_stats_interval(Duration::from_secs(config.stats_interval_secs));
        }
        if config.limiter_timeout_secs != new_config.limiter_timeout_secs {
            config.limiter_timeout_secs = new_config.limiter_timeout_secs;
            if let Some(read_limiter) = &self.read_limiter {
                read_limiter.update_timeout_secs(config.limiter_timeout_secs as usize);
            }
        }
        if config.limiter_stats_secs != new_config.limiter_stats_secs {
            config.limiter_stats_secs = new_config.limiter_stats_secs;
            if let Some(read_limiter) = &self.read_limiter {
                read_limiter.update_stats_secs(config.limiter_stats_secs as usize);
            }
        }
        if config.whitelist_keyspace_ids != new_config.whitelist_keyspace_ids {
            config.whitelist_keyspace_ids = new_config.whitelist_keyspace_ids.clone();
            let mut whitelist_keyspace_ids = self.whitelist_keyspace_ids.lock().unwrap();
            *whitelist_keyspace_ids =
                serde_json::from_str::<Vec<u32>>(&config.whitelist_keyspace_ids)
                    .unwrap_or_default();
        }
        if config.ignore_keyspace_ids != new_config.ignore_keyspace_ids {
            config.ignore_keyspace_ids = new_config.ignore_keyspace_ids.clone();
            let mut ignore_keyspace_ids = self.ignore_keyspace_ids.lock().unwrap();
            *ignore_keyspace_ids =
                serde_json::from_str::<Vec<u32>>(&config.ignore_keyspace_ids).unwrap_or_default();
        }
        if config.smoothing_factor != new_config.smoothing_factor {
            config.smoothing_factor = new_config.smoothing_factor;
            let mut stats = self.stats.lock().unwrap();
            stats.update_smoothing_factor(config.smoothing_factor);
        }
        if config.active_quota_ratio != new_config.active_quota_ratio {
            config.active_quota_ratio = new_config.active_quota_ratio;
            let mut stats = self.stats.lock().unwrap();
            stats.update_active_quota_ratio(config.active_quota_ratio);
        }
        if config.min_quota_ratio != new_config.min_quota_ratio {
            config.min_quota_ratio = new_config.min_quota_ratio;
            let mut stats = self.stats.lock().unwrap();
            stats.update_min_quota_ratio(config.min_quota_ratio);
        }
        if config.severity_threshold_stressed != new_config.severity_threshold_stressed {
            config.severity_threshold_stressed = new_config.severity_threshold_stressed;
            let mut stats = self.stats.lock().unwrap();
            stats.severity_threshold.stressed = config.severity_threshold_stressed;
        }
        if config.severity_threshold_critical != new_config.severity_threshold_critical {
            config.severity_threshold_critical = new_config.severity_threshold_critical;
            let mut stats = self.stats.lock().unwrap();
            stats.severity_threshold.critical = config.severity_threshold_critical;
        }
        if config.severity_threshold_exhausted != new_config.severity_threshold_exhausted {
            config.severity_threshold_exhausted = new_config.severity_threshold_exhausted;
            let mut stats = self.stats.lock().unwrap();
            stats.severity_threshold.exhausted = config.severity_threshold_exhausted;
        }
        if config.max_read_cpu_ratio != new_config.max_read_cpu_ratio {
            config.max_read_cpu_ratio = new_config.max_read_cpu_ratio;
            let mut stats = self.stats.lock().unwrap();
            stats.total_quota.read_cpu_time_ms =
                (SysQuota::cpu_cores_quota().max(1.0) * 1000.0 * config.max_read_cpu_ratio) as u32
                    * config.window_secs as u32;
        }
        if config.max_read_bytes_per_second != new_config.max_read_bytes_per_second {
            config.max_read_bytes_per_second = new_config.max_read_bytes_per_second;
            let mut stats = self.stats.lock().unwrap();
            stats.total_quota.read_bytes = config.max_read_bytes_per_second * config.window_secs;
        }
    }

    pub fn stop(&self) {
        self.publisher.publish(Event::Stop);
    }

    pub fn run(self, receiver: mpsc::Receiver<Event>) {
        info!("event hub run");
        while let Ok(event) = receiver.recv() {
            match event {
                Event::CollectMetric(metric) => {
                    if !self.enabled.load(Relaxed) {
                        continue;
                    }
                    if self.get_debug() {
                        info!("event hub collect metric {:?}", metric);
                    }
                    self.collect_metric(metric);
                }
                Event::UpdateConfig(config) => {
                    info!("event hub update config {:?}", config);
                    self.update_config(config);
                }
                Event::Stop => {
                    info!("event hub stop");
                    break;
                }
            }
        }
    }
}

#[async_trait::async_trait]
impl Hub for EventHub {
    fn publisher(&self) -> Arc<dyn Publisher> {
        self.publisher.clone()
    }

    fn add_subscriber(&self, resource_type: ResourceType, subscriber: Arc<dyn Subscriber>) {
        let mut subs = self.subscribers.write().unwrap();
        subs.entry(resource_type).or_default().push(subscriber);
    }

    fn dispatch(&self, event: &Event) {
        let subs = self.subscribers.read().unwrap();
        let Event::CollectMetric(metric) = event else {
            return;
        };
        if let Some(subscribers) = subs.get(&metric.resource.resource_type()) {
            for sub in subscribers {
                sub.on_event(event);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tikv_util::info;

    use super::*;
    use crate::*;

    #[tokio::test]
    async fn test_event_hub() {
        test_util::init_log_for_test();
        let window_secs = 2u64;
        let stats_interval_secs = 1u64;
        let limiter_timeout_secs = 6u64;
        let limiter_stats_secs = 1u64;
        let mut config = Config::default();
        config.enabled = true;
        config.dry_run = false;
        config.window_secs = window_secs;
        config.stats_interval_secs = stats_interval_secs;
        config.limiter_timeout_secs = limiter_timeout_secs;
        config.limiter_stats_secs = limiter_stats_secs;
        config.smoothing_factor = 0.9;
        config.active_quota_ratio = 0.75;
        config.whitelist_keyspace_ids = "[41,42,43]".to_string();
        config.ignore_keyspace_ids = "[]".to_string();
        config.max_read_cpu_ratio = 0.3;
        config.max_read_bytes_per_second = 1024 * 1024 * 16;
        let mut total_quota = Usage::default();
        total_quota.read_cpu_time_ms =
            (8000.0 * config.max_read_cpu_ratio) as u32 * window_secs as u32;
        total_quota.read_bytes = config.max_read_bytes_per_second * window_secs;
        let (sender, receiver) = mpsc::unbounded();
        let event_hub = EventHub::new(Arc::new(EventPublisher::new(sender)), config, total_quota);
        let write_subscriber = Arc::new(WriteSubscriber::new());
        let read_subscriber = Arc::new(ReadSubscriber::new());

        let read_limiter = ReadLimiter::new(
            read_subscriber.clone(),
            limiter_timeout_secs as usize,
            stats_interval_secs as usize,
        );

        event_hub.add_subscriber(ResourceType::Write, write_subscriber.clone());
        event_hub.add_subscriber(ResourceType::MemTable, write_subscriber.clone());
        event_hub.add_subscriber(ResourceType::Read, read_subscriber.clone());
        let event_hub_clone = event_hub.clone();
        std::thread::spawn(move || {
            event_hub_clone.run(receiver);
        });
        let publisher = event_hub.publisher();

        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::Cpu { cpu_time_ms: 1000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::Disk {
                used_bytes: 2_000_000_000,
            },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::Read {
                bytes: 600000,
                cpu_time_ms: 1500,
            },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::Write { bytes: 2000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::MemTable { bytes: 600_000_000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::L0Table { bytes: 600_000_000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::Read {
                bytes: 300000,
                cpu_time_ms: 500,
            },
            scope: Scope::Region {
                keyspace_id: 41,
                region_id: 141,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_secs(stats_interval_secs + 1)).await;
        let stats = event_hub.get(42).unwrap();
        info!("stats {:?}", stats);
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(41) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            keyspace_read_limiter.consume(speed_limit.0 as usize, speed_limit.1 as usize);
            let wait_time = keyspace_read_limiter.wait_time();
            info!(
                "keyspace_read_limiter 41 speed_limit cpu {} bytes {} wait time {:?}",
                speed_limit.0, speed_limit.1, wait_time
            );
        }
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(42) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            keyspace_read_limiter.consume(
                (speed_limit.0 / 2.0) as usize,
                (speed_limit.1 / 2.0) as usize,
            );
            let wait_time = keyspace_read_limiter.wait_time();
            info!(
                "keyspace_read_limiter 42 speed_limit cpu {} bytes {} wait time {:?}",
                speed_limit.0, speed_limit.1, wait_time
            );
        }
        publisher.publish(Event::CollectMetric(Metric {
            resource: Resource::Read {
                bytes: 300000,
                cpu_time_ms: 50000,
            },
            scope: Scope::Region {
                keyspace_id: 43,
                region_id: 143,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(43) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            keyspace_read_limiter.consume(
                (speed_limit.0 / 3.0) as usize,
                (speed_limit.1 / 3.0) as usize,
            );
            let wait_time = keyspace_read_limiter.wait_time();
            info!(
                "keyspace_read_limiter 43 speed_limit cpu {} bytes {} wait time {:?}",
                speed_limit.0, speed_limit.1, wait_time
            );
        }
        tokio::time::sleep(Duration::from_secs(limiter_timeout_secs + 1)).await;
        assert!(read_limiter.get_limiter(41).is_none());
        assert!(read_limiter.get_limiter(42).is_none());
    }
}
