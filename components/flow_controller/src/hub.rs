// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::{mpsc, RwLock};

use crate::{
    event::ResourceType,
    stats::{GlobalStats, RegionStats, UsageStats},
    Event, EventPublisher, Publisher, ReadLimiterSubscriber, Resource, Scope, Severity, Subscriber,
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
        }
    }

    pub fn get(&self, keyspace_id: u32) -> UsageStats {
        let mut stats = self.stats.lock().unwrap();
        stats.keyspaces.entry(keyspace_id).or_default().usage
    }

    pub async fn run(mut self, mut receiver: mpsc::UnboundedReceiver<Event>) {
        while let Some(event) = receiver.recv().await {
            println!("Received metric: {:?}", event);

            let mut active_events = None;
            if let Scope::Region {
                keyspace_id,
                region_id,
            } = event.scope
            {
                let mut usage_stats = UsageStats::default();
                match event.resource {
                    Resource::CPU { cpu_time_ms } => {
                        usage_stats.cpu_time_ms = cpu_time_ms;
                    }
                    Resource::Read { bytes, cpu_time_ms } => {
                        usage_stats.cpu_time_ms = cpu_time_ms;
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
        subs.entry(resource_type)
            .or_default()
            .push(subscriber.into());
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
    use super::*;
    use crate::subscriber::WriteLimiterSubscriber;

    #[tokio::test]
    async fn test_event_hub() {
        let (sender, receiver) = mpsc::unbounded_channel();
        let event_hub = EventHub::new(
            Arc::new(EventPublisher::new(sender)),
            UsageStats::default(),
            Duration::from_millis(5),
        );
        let write_sub = Arc::new(WriteLimiterSubscriber::new());
        let read_sub = Arc::new(ReadLimiterSubscriber::new());

        event_hub
            .add_subscriber(ResourceType::Write, write_sub.clone())
            .await;
        event_hub
            .add_subscriber(ResourceType::MemTable, write_sub.clone())
            .await;
        event_hub
            .add_subscriber(ResourceType::Read, read_sub.clone())
            .await;

        tokio::spawn(event_hub.clone().run(receiver));
        let publisher = event_hub.publisher();

        publisher
            .publish(Event {
                resource: Resource::CPU { cpu_time_ms: 1000 },
                scope: Scope::Region {
                    keyspace_id: 42,
                    region_id: 142,
                },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(1)).await;

        publisher
            .publish(Event {
                resource: Resource::Disk {
                    used_bytes: 2_000_000_000,
                },
                scope: Scope::Region {
                    keyspace_id: 42,
                    region_id: 142,
                },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        publisher
            .publish(Event {
                resource: Resource::Read {
                    bytes: 6000,
                    cpu_time_ms: 100,
                },
                scope: Scope::Region {
                    keyspace_id: 42,
                    region_id: 142,
                },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        publisher
            .publish(Event {
                resource: Resource::Write { bytes: 2000 },
                scope: Scope::Region {
                    keyspace_id: 42,
                    region_id: 142,
                },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        publisher
            .publish(Event {
                resource: Resource::MemTable { bytes: 600_000_000 },
                scope: Scope::Region {
                    keyspace_id: 42,
                    region_id: 142,
                },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        publisher
            .publish(Event {
                resource: Resource::L0Table { bytes: 600_000_000 },
                scope: Scope::Region {
                    keyspace_id: 42,
                    region_id: 142,
                },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(1)).await;
        let stats = event_hub.get(42);
        println!("{:?}", stats);
        let stats = write_sub.get(42);
        println!("{:?}", stats);
    }
}
