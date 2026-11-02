// Copyright 2025 PingCAP, Inc.

use std::{sync::Arc, thread};

use tikv_util::{info, mpsc};

use crate::{
    Config, EventHub, EventPublisher, MAX_BATCH_SIZE, ReadLimiter, ResourceCollector,
    ResourceEvent, ResourceHub, ResourcePublisher, ResourceSubscriber, ResourceType, ResourceUsage,
    TotalCpuMonitor,
};

#[derive(Clone)]
pub struct ResourceController {
    pub(crate) publisher: Arc<dyn ResourcePublisher>,
    pub(crate) event_hub: EventHub,
    pub(crate) read_limiter: Option<ReadLimiter>,
    pub(crate) total_cpu_monitor: Arc<TotalCpuMonitor>,
    pub(crate) dir: String,
    pub(crate) for_test: bool,
}

impl ResourceController {
    pub fn new(config: Config) -> Self {
        let usage = ResourceUsage::new(config.clone());
        let event_hub = EventHub::new(config, usage);
        let (sender, receiver) = mpsc::unbounded();
        let publisher = Arc::new(EventPublisher::new(sender));
        let event_hub_clone_1 = event_hub.clone();
        std::thread::spawn(move || {
            ResourceController::recv_events(event_hub_clone_1, receiver);
        });
        Self {
            publisher,
            event_hub,
            read_limiter: None,
            total_cpu_monitor: Arc::new(TotalCpuMonitor::default()),
            dir: String::new(),
            for_test: false,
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
        self.read_limiter = Some(read_limiter)
    }

    pub fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.read_limiter.clone()
    }

    pub fn total_cpu_monitor(&self) -> Arc<TotalCpuMonitor> {
        self.total_cpu_monitor.clone()
    }

    pub fn register_subscriber(
        &self,
        resource_type: ResourceType,
        subscriber: Box<dyn ResourceSubscriber>,
    ) {
        self.event_hub
            .register_subscriber(resource_type, subscriber);
    }

    pub fn publisher(&self) -> Arc<dyn ResourcePublisher> {
        self.publisher.clone()
    }

    pub fn stop(&self) {
        self.publisher.publish(ResourceEvent::Stop);
    }

    pub fn run(&self) {
        info!("resource control run");
        let controller = self.clone();
        let mut collector = ResourceCollector::new(self.dir.clone());
        collector.for_test(self.for_test);
        std::thread::spawn(move || {
            loop {
                thread::sleep(controller.event_hub.get_stats_interval());
                if controller.event_hub.get_stopped() {
                    break;
                }
                if let Some(cpu_events) = collector.collect_cpu_events() {
                    for cpu_event in cpu_events {
                        controller.publisher.publish(cpu_event);
                    }
                }
                if let Some(disk_event) = collector.collect_disk_events() {
                    controller.publisher.publish(disk_event);
                }
                controller.publisher.publish(ResourceEvent::Tick);
            }
        });
    }

    fn recv_events(event_hub: EventHub, receiver: mpsc::Receiver<ResourceEvent>) {
        info!("resource control recv events");
        let mut events = Vec::new();
        while let Ok(event) = receiver.recv() {
            events.push(event);
            while let Ok(event) = receiver.try_recv() {
                events.push(event);
                if events.len() > MAX_BATCH_SIZE {
                    break;
                }
            }
            let stop = event_hub.on_events(&events);
            if stop {
                return;
            }
            events.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    use tikv_util::{
        config::{ReadableDuration, ReadableSize},
        info,
        sys::SysQuota,
    };

    use super::*;
    use crate::*;

    #[test]
    fn test_delayed_cpu_events_preserve_sample_times() {
        struct CpuSnapshot {
            monitor: Arc<TotalCpuMonitor>,
            sender: mpsc::Sender<(Option<f64>, Option<f64>)>,
        }
        impl ResourceSubscriber for CpuSnapshot {
            fn on_event(&mut self, event: &ResourceEvent) {
                if matches!(event, ResourceEvent::Tick) {
                    self.sender
                        .send((self.monitor.ratio(), self.monitor.recent_ratio()))
                        .unwrap();
                }
            }
        }

        for expired in [false, true] {
            let mut config = Config::default();
            config.enabled = true;
            if expired {
                config.stats_interval = ReadableDuration::millis(10);
            }
            let controller = ResourceController::new(config.clone());
            tikv_util::defer!(controller.stop());
            let monitor = controller.total_cpu_monitor();
            controller.register_subscriber(
                ResourceType::Cpu {
                    cpu_type: CpuType::Total,
                },
                Box::new(TotalCpuSubscriber::new(monitor.clone(), config)),
            );
            let (sender, receiver) = mpsc::channel();
            controller.register_subscriber(
                ResourceType::TransferLeader,
                Box::new(CpuSnapshot {
                    monitor: monitor.clone(),
                    sender,
                }),
            );
            let publisher = controller.publisher();
            let publish_sample = |sampled_at, cpu_time| {
                publisher.publish(ResourceEvent::CollectMetric(Metric {
                    resource: Resource::CpuCounter {
                        cpu_type: CpuType::Total,
                        cpu_time,
                        sampled_at,
                    },
                    scope: Scope::Global,
                    severity: Severity::Normal,
                }));
            };

            // Hold the consumer while samples arrive at their original interval.
            let guard = controller.event_hub.data.write().unwrap();
            let start = Instant::now();
            publish_sample(start, 0.0);
            thread::sleep(Duration::from_millis(20));
            let end = Instant::now();
            let cpu_rate = SysQuota::cpu_cores_quota().max(1.0) * 0.25;
            publish_sample(end, cpu_rate * end.duration_since(start).as_secs_f64());
            publisher.publish(ResourceEvent::Tick);
            if expired {
                thread::sleep(Duration::from_millis(40));
            }
            drop(guard);

            let (ratio, recent) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
            if expired {
                assert!(
                    ratio.is_none(),
                    "expired CPU counter was refreshed: {ratio:?}"
                );
                assert!(
                    recent.is_none(),
                    "expired CPU counter was refreshed: {recent:?}"
                );

                // A new source sample must restore a valid observation.
                monitor.set_max_staleness(Duration::from_secs(2));
                let now = Instant::now();
                publish_sample(now, cpu_rate * now.duration_since(start).as_secs_f64());
                publisher.publish(ResourceEvent::Tick);
                let (ratio, recent) = receiver.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!((ratio.unwrap() - 0.25).abs() < 1e-6);
                assert!((recent.unwrap() - 0.25).abs() < 1e-6);
            } else {
                assert!((ratio.unwrap() - 0.25).abs() < 1e-6, "{ratio:?}");
                assert!((recent.unwrap() - 0.25).abs() < 1e-6, "{recent:?}");
            }
        }
    }

    #[tokio::test]
    async fn test_resource_controller() {
        test_util::init_log_for_test();
        let mut config = Config::default();
        config.enabled = true;
        config.dry_run = false;
        config.read_enabled = true;
        config.window_size = ReadableDuration(Duration::from_millis(100));
        config.stats_interval = ReadableDuration(Duration::from_millis(10));
        config.limiter_timeout = ReadableDuration(Duration::from_millis(50));
        config.limiter_stats_interval = ReadableDuration(Duration::from_millis(10));
        config.smoothing_factor = 0.9;
        config.active_quota_ratio = 0.75;
        config.whitelist_keyspace_ids = "[41,42,43]".to_string();
        config.ignore_keyspace_ids = "[]".to_string();
        config.max_read_cpu_ratio = 0.3;
        config.max_read_bytes_per_core_per_second = ReadableSize::mb(2);
        let mut controller = ResourceController::new(config.clone());
        controller.for_test = true;
        controller.run();

        let read_limiter = ReadLimiter::new(config.clone());
        controller.set_read_limiter(read_limiter.clone());

        let read_subscriber = ReadSubscriber::new(read_limiter.clone(), config.clone());
        controller.register_subscriber(
            ResourceType::Cpu {
                cpu_type: CpuType::UnifiedReadPool,
            },
            Box::new(read_subscriber.clone()),
        );
        controller.register_subscriber(ResourceType::Read, Box::new(read_subscriber.clone()));

        let publisher = controller.publisher();

        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::CpuCounter {
                cpu_type: CpuType::UnifiedReadPool,
                cpu_time: 10.0,
                sampled_at: Instant::now(),
            },
            scope: Scope::Global,
            severity: Severity::Normal,
        }));
        tokio::time::sleep(config.stats_interval.0 * 2).await;
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::CpuCounter {
                cpu_type: CpuType::UnifiedReadPool,
                cpu_time: 1000.0,
                sampled_at: Instant::now(),
            },
            scope: Scope::Global,
            severity: Severity::Normal,
        }));
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::Read { bytes: 600000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        }));
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::Read { bytes: 300000 },
            scope: Scope::Region {
                keyspace_id: 41,
                region_id: 141,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(config.stats_interval.0 * 2).await;

        let usage = controller
            .event_hub
            .get_keyspace_usage(ResourceType::Read, 42)
            .unwrap();
        info!("usage {:?} {}", usage.resource_type, usage.usages.total());
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(41) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            keyspace_read_limiter.consume_request();
            keyspace_read_limiter.consume_bytes(speed_limit.1 as usize);
            let wait_time = keyspace_read_limiter.wait_time();
            info!(
                "keyspace_read_limiter 41 speed_limit req {} bytes {} wait time {:?}",
                speed_limit.0, speed_limit.1, wait_time
            );
        }
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(42) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            keyspace_read_limiter.consume_request();
            keyspace_read_limiter.consume_bytes((speed_limit.1 / 2.0) as usize);
            let wait_time = keyspace_read_limiter.wait_time();
            info!(
                "keyspace_read_limiter 42 speed_limit req {} bytes {} wait time {:?}",
                speed_limit.0, speed_limit.1, wait_time
            );
        }
        publisher.publish(ResourceEvent::CollectMetric(Metric {
            resource: Resource::Read { bytes: 300000 },
            scope: Scope::Region {
                keyspace_id: 43,
                region_id: 143,
            },
            severity: Severity::Normal,
        }));
        tokio::time::sleep(config.stats_interval.0 * 2).await;
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(43) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            keyspace_read_limiter.consume_request();
            keyspace_read_limiter.consume_bytes((speed_limit.1 / 3.0) as usize);
            let wait_time = keyspace_read_limiter.wait_time();
            info!(
                "keyspace_read_limiter 43 speed_limit cpu {} bytes {} wait time {:?}",
                speed_limit.0, speed_limit.1, wait_time
            );
        }
        assert!(read_limiter.get_limiter(41).is_some());
        assert!(read_limiter.get_limiter(42).is_some());
        assert!(read_limiter.get_limiter(43).is_some());
        tokio::time::sleep(config.window_size.0 + config.limiter_timeout.0).await;
        assert!(read_limiter.get_limiter(41).is_none());
        assert!(read_limiter.get_limiter(42).is_none());
        assert!(read_limiter.get_limiter(43).is_none());
    }
}
