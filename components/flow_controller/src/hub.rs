// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{mpsc, RwLock};

use crate::{
    event::ResourceType,
    stats::{GlobalStats, UsageStats},
    Event, Publisher, ReadLimiter, Resource, Scope, Subscriber,
};

#[async_trait::async_trait]
pub trait Hub: Send + Sync {
    fn publisher(&self) -> Arc<dyn Publisher>;
    async fn add_subscriber(&self, resource_type: ResourceType, subscriber: Arc<dyn Subscriber>);
    async fn dispatch(&self, event: &Event);
}

#[derive(Clone)]
pub struct EventHub {
    publisher: Arc<dyn Publisher>,
    stats: Arc<Mutex<GlobalStats>>,
    subscribers: Arc<RwLock<HashMap<ResourceType, Vec<Arc<dyn Subscriber>>>>>,
    read_limiter: Option<ReadLimiter>,
}

impl EventHub {
    pub fn new(
        publisher: Arc<dyn Publisher>,
        total_quota: UsageStats,
        window_size: Duration,
    ) -> Self {
        Self {
            publisher,
            stats: Arc::new(Mutex::new(GlobalStats::new(total_quota, window_size))),
            subscribers: Arc::new(RwLock::new(HashMap::new())),
            read_limiter: None,
        }
    }

    pub fn get(&self, keyspace_id: u32) -> Option<UsageStats> {
        let stats = self.stats.lock().unwrap();
        stats.keyspaces.get(&keyspace_id).map(|ks| ks.usage)
    }

    pub fn set_read_limiter(&mut self, read_limiter: ReadLimiter) {
        self.read_limiter = Some(read_limiter)
    }

    pub fn get_read_limiter(&mut self) -> Option<ReadLimiter> {
        self.read_limiter.clone()
    }

    pub async fn run(self, mut receiver: mpsc::UnboundedReceiver<Event>) {
        while let Some(event) = receiver.recv().await {
            let mut active_events = None;
            if let Scope::Region {
                keyspace_id,
                region_id,
            } = event.scope
            {
                let mut usage_stats = UsageStats::default();
                match event.resource {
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
                let mut stats = self.stats.lock().unwrap();
                active_events = stats.on_region_metric(keyspace_id, region_id, usage_stats);
            }
            if let Some(active_events) = active_events {
                for active_event in active_events {
                    self.dispatch(&active_event).await;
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

    async fn add_subscriber(&self, resource_type: ResourceType, subscriber: Arc<dyn Subscriber>) {
        let mut subs = self.subscribers.write().await;
        subs.entry(resource_type).or_default().push(subscriber);
    }

    async fn dispatch(&self, event: &Event) {
        let subs = self.subscribers.read().await;
        if let Some(subscribers) = subs.get(&event.resource.resource_type()) {
            for sub in subscribers {
                sub.on_event(event).await;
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
        let mut total_quota = UsageStats::default();
        let window_secs = 1u64;
        total_quota.read_cpu_time_ms = 4000 * window_secs as u32;
        total_quota.read_bytes = 100 * 1024 * 1024 * window_secs;
        let (sender, receiver) = mpsc::unbounded_channel();
        let event_hub = EventHub::new(
            Arc::new(EventPublisher::new(sender)),
            total_quota,
            Duration::from_secs(window_secs),
        );
        let write_subscriber = Arc::new(WriteSubscriber::new());
        let read_subscriber = Arc::new(ReadSubscriber::new());

        let read_limiter =
            ReadLimiter::new(read_subscriber.clone(), Duration::from_secs(window_secs));

        event_hub
            .add_subscriber(ResourceType::Write, write_subscriber.clone())
            .await;
        event_hub
            .add_subscriber(ResourceType::MemTable, write_subscriber.clone())
            .await;
        event_hub
            .add_subscriber(ResourceType::Read, read_subscriber.clone())
            .await;

        tokio::spawn(event_hub.clone().run(receiver));
        let publisher = event_hub.publisher();

        publisher.publish(Event {
            resource: Resource::Cpu { cpu_time_ms: 1000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;

        publisher.publish(Event {
            resource: Resource::Disk {
                used_bytes: 2_000_000_000,
            },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event {
            resource: Resource::Read {
                bytes: 600000,
                cpu_time_ms: 1500,
            },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event {
            resource: Resource::Write { bytes: 2000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event {
            resource: Resource::MemTable { bytes: 600_000_000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event {
            resource: Resource::L0Table { bytes: 600_000_000 },
            scope: Scope::Region {
                keyspace_id: 42,
                region_id: 142,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        publisher.publish(Event {
            resource: Resource::Read {
                bytes: 300000,
                cpu_time_ms: 500,
            },
            scope: Scope::Region {
                keyspace_id: 41,
                region_id: 143,
            },
            severity: Severity::Normal,
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        let stats = event_hub.get(42).unwrap();
        info!("stats {:?}", stats);
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(41) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            info!(
                "keyspace_read_limiter 41 speed_limit cpu {} bytes {}",
                speed_limit.0, speed_limit.1
            );
        }
        if let Some(keyspace_read_limiter) = read_limiter.get_limiter(42) {
            let speed_limit = keyspace_read_limiter.speed_limit();
            info!(
                "keyspace_read_limiter 42 speed_limit cpu {} bytes {}",
                speed_limit.0, speed_limit.1
            );
        }
        tokio::time::sleep(Duration::from_secs(window_secs)).await;
        assert!(read_limiter.get_limiter(41).is_none());
        assert!(read_limiter.get_limiter(42).is_none());
    }
}
