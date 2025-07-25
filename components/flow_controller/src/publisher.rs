// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use tikv_util::mpsc;

use crate::Event;

#[async_trait::async_trait]
pub trait Publisher: Send + Sync {
    fn publish(&self, event: Event);
}

#[derive(Clone)]
pub struct EventPublisher {
    sender: mpsc::Sender<Event>,
}

impl EventPublisher {
    pub fn new(sender: mpsc::Sender<Event>) -> Self {
        Self { sender }
    }
}

#[async_trait::async_trait]
impl Publisher for EventPublisher {
    fn publish(&self, event: Event) {
        let _ = self.sender.send(event);
    }
}
