// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tokio::sync::mpsc;

use crate::Event;

#[async_trait::async_trait]
pub trait Publisher: Send + Sync {
    async fn publish(&self, event: Event);
}

#[derive(Debug, Clone)]
pub struct EventPublisher {
    tx: mpsc::Sender<Event>,
}

impl EventPublisher {
    pub fn new(tx: mpsc::Sender<Event>) -> Self {
        Self { tx }
    }
}

#[async_trait::async_trait]
impl Publisher for EventPublisher {
    async fn publish(&self, event: Event) {
        let _ = self.tx.send(event).await;
    }
}
