// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, sync::Arc, time::Duration};

use tokio::sync::{mpsc, RwLock};

use crate::{
    Event, EventPublisher, Publisher, ReadLimiterSubscriber, Resource, Scope, Severity, Subscriber,
};

#[async_trait::async_trait]
pub trait Hub: Send + Sync {
    fn publisher(&self) -> Arc<dyn Publisher>;
    async fn add_subscriber(&self, subscriber: Arc<dyn Subscriber>);
    async fn get_subscriber(&self, name: String) -> Arc<dyn Subscriber>;
    async fn dispatch(&self, event: &Event);
}

pub struct EventHub {
    publisher: Arc<dyn Publisher>,
    rx: mpsc::Receiver<Event>,
    subscribers: RwLock<HashMap<String, Arc<dyn Subscriber>>>,
}

impl EventHub {
    pub fn new(buffer: usize) -> Self {
        let (tx, rx) = mpsc::channel(buffer);
        let publisher = EventPublisher::new(tx);
        Self {
            publisher: Arc::new(publisher),
            rx,
            subscribers: RwLock::new(HashMap::new()),
        }
    }

    pub async fn run(mut self) {
        while let Some(event) = self.rx.recv().await {
            println!("Received metric: {:?}", event);
            self.dispatch(&event).await;
        }
    }
}

#[async_trait::async_trait]
impl Hub for EventHub {
    fn publisher(&self) -> Arc<dyn Publisher> {
        self.publisher.clone()
    }

    async fn add_subscriber(&self, subscriber: Arc<dyn Subscriber>) {
        let mut subs = self.subscribers.write().await;
        subs.entry(subscriber.name()).or_insert(subscriber.into());
    }

    async fn get_subscriber(&self, name: String) -> Arc<dyn Subscriber> {
        let subs = self.subscribers.read().await;
        subs.get(&name).unwrap().clone()
    }

    async fn dispatch(&self, event: &Event) {
        let subs = self.subscribers.read().await;
        for sub in subs.values() {
            sub.on_event(event).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subscriber::WriteLimiterSubscriber;

    #[tokio::test]
    async fn test_event_hub() {
        let event_hub = EventHub::new(100);
        let write_sub = Arc::new(WriteLimiterSubscriber::new(Duration::from_secs(1)));
        let read_sub = Arc::new(ReadLimiterSubscriber::new());

        event_hub.add_subscriber(write_sub).await;
        event_hub.add_subscriber(read_sub).await;
        let publisher = event_hub.publisher();
        tokio::spawn(event_hub.run());
        publisher
            .publish(Event {
                resource: Resource::CPU { usage: 0.8 },
                scope: Scope::Keyspace { keyspace_id: 42 },
                severity: Severity::Normal,
            })
            .await;
        publisher
            .publish(Event {
                resource: Resource::Disk {
                    used_bytes: 2_000_000_000,
                },
                scope: Scope::Keyspace { keyspace_id: 42 },
                severity: Severity::Normal,
            })
            .await;
        publisher
            .publish(Event {
                resource: Resource::Read {
                    bytes: 6000,
                    cpu_time_ms: 100,
                },
                scope: Scope::Keyspace { keyspace_id: 42 },
                severity: Severity::Normal,
            })
            .await;
        publisher
            .publish(Event {
                resource: Resource::MemTable { bytes: 600_000_000 },
                scope: Scope::Keyspace { keyspace_id: 42 },
                severity: Severity::Normal,
            })
            .await;
        publisher
            .publish(Event {
                resource: Resource::L0Table { bytes: 600_000_000 },
                scope: Scope::Keyspace { keyspace_id: 42 },
                severity: Severity::Normal,
            })
            .await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
