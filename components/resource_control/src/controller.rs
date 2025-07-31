// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use tikv_util::mpsc;

use crate::{
    Config, EventHub, EventPublisher, GlobalStats, ReadLimiter, ResourceEvent, ResourceHub,
    ResourcePublisher, ResourceSubscriber, ResourceType, Usage,
};

#[derive(Clone)]
pub struct ResourceController {
    pub(crate) publisher: Arc<dyn ResourcePublisher>,
    pub(crate) event_hub: EventHub,
}

impl ResourceController {
    pub fn new(config: Config, total_quota: Usage) -> Self {
        let global_stats = GlobalStats::new(total_quota, config.clone());
        let event_hub = EventHub::new(config, global_stats);
        let (sender, receiver) = mpsc::unbounded();
        let publisher = Arc::new(EventPublisher::new(sender));
        let event_hub_clone = event_hub.clone();
        std::thread::spawn(move || {
            event_hub_clone.run(receiver);
        });
        Self {
            publisher,
            event_hub,
        }
    }

    pub fn get_enabled(&self) -> bool {
        self.event_hub.get_enabled()
    }

    pub fn get_dry_run(&self) -> bool {
        self.event_hub.get_dry_run()
    }

    pub fn get_debug(&self) -> bool {
        self.event_hub.get_debug()
    }

    pub fn set_read_limiter(&mut self, read_limiter: ReadLimiter) {
        self.event_hub.set_read_limiter(read_limiter);
    }

    pub fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.event_hub.get_read_limiter()
    }

    pub fn add_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    ) {
        self.event_hub.add_subscriber(resource_type, subscriber);
    }

    pub fn publisher(&self) -> Arc<dyn ResourcePublisher> {
        self.publisher.clone()
    }

    pub fn stop(&self) {
        self.publisher.publish(ResourceEvent::Stop);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tikv_util::{
        config::{ReadableDuration, ReadableSize},
        info,
    };

    use super::*;
    use crate::*;

    #[tokio::test]
    async fn test_resource_controller() {
        test_util::init_log_for_test();
        let window_secs = 2u64;
        let stats_interval_secs = 1u64;
        let limiter_timeout_secs = 6u64;
        let limiter_stats_secs = 1u64;
        let mut config = Config::default();
        config.enabled = true;
        config.dry_run = false;
        config.window_size = ReadableDuration(Duration::from_secs(window_secs));
        config.stats_interval = ReadableDuration(Duration::from_secs(stats_interval_secs));
        config.limiter_timeout = ReadableDuration(Duration::from_secs(limiter_timeout_secs));
        config.limiter_stats_interval = ReadableDuration(Duration::from_secs(limiter_stats_secs));
        config.smoothing_factor = 0.9;
        config.active_quota_ratio = 0.75;
        config.whitelist_keyspace_ids = "[41,42,43]".to_string();
        config.ignore_keyspace_ids = "[]".to_string();
        config.max_read_cpu_ratio = 0.3;
        config.max_read_bytes_per_second = ReadableSize::mb(16);
        let mut total_quota = Usage::default();
        total_quota.read_cpu_time_ms =
            (8000.0 * config.max_read_cpu_ratio) as u32 * window_secs as u32;
        total_quota.read_bytes = config.max_read_bytes_per_second.0 * window_secs;
        let controller = ResourceController::new(config.clone(), total_quota);
        let read_subscriber = ReadSubscriber::new();

        let read_limiter = ReadLimiter::new(read_subscriber.clone(), config);

        controller.add_subscriber(ResourceType::Read, Box::new(read_subscriber.clone()));

        let publisher = controller.publisher();

        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::Cpu { cpu_time_ms: 1000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(ResourceEvent::CollectMetric(Metric {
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
        publisher.publish(ResourceEvent::CollectMetric(Metric {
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
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::Write { bytes: 2000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::MemTable { bytes: 600_000_000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::L0Table { bytes: 600_000_000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(ResourceEvent::CollectMetric(Metric {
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
        let stats = controller.event_hub.get_keyspace_stats(42).unwrap();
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
        publisher.publish(ResourceEvent::CollectMetric(Metric {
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
