// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use tikv_util::info;
use tokio::sync::RwLock;

use crate::{Event, Resource, Scope, Usage, BUCKETS};

#[async_trait::async_trait]
pub trait Subscriber: Send + Sync {
    fn on_event(&self, event: &Event);
}

#[derive(Clone)]
pub struct WriteSubscriber {
    pub keyspace_quotas: Arc<RwLock<HashMap<u32, Usage>>>,
}

impl WriteSubscriber {
    pub fn new() -> Self {
        Self {
            keyspace_quotas: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Default for WriteSubscriber {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl Subscriber for WriteSubscriber {
    fn on_event(&self, _event: &Event) {}
}

#[derive(Clone)]
pub struct ReadSubscriber {
    pub keyspace_quotas: Vec<Arc<Mutex<HashMap<u32, Usage>>>>,
}

impl Default for ReadSubscriber {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadSubscriber {
    pub fn new() -> Self {
        let mut buckets = Vec::with_capacity(BUCKETS);
        for _ in 0..BUCKETS {
            buckets.push(Arc::new(Mutex::new(HashMap::new())));
        }
        Self {
            keyspace_quotas: buckets,
        }
    }

    fn bucket_index(&self, keyspace_id: u32) -> usize {
        keyspace_id as usize % BUCKETS
    }

    pub fn take(&self, keyspace_id: u32) -> Option<Usage> {
        let mut keyspace_quotas = self.keyspace_quotas[self.bucket_index(keyspace_id)]
            .lock()
            .unwrap();
        keyspace_quotas.remove(&keyspace_id)
    }
}

#[async_trait::async_trait]
impl Subscriber for ReadSubscriber {
    fn on_event(&self, event: &Event) {
        let Event::CollectMetric(metric) = event else {
            return;
        };
        if let Scope::Keyspace { keyspace_id } = metric.scope {
            if let Resource::Read { bytes, cpu_time_ms } = metric.resource {
                let mut keyspace_quotas = self.keyspace_quotas[self.bucket_index(keyspace_id)]
                    .lock()
                    .unwrap();
                let (bytes, cpu_time_ms) = if metric.severity.is_not_normal() {
                    (bytes, cpu_time_ms)
                } else {
                    (u64::MAX, u32::MAX)
                };
                info!(
                    "flow control on event, keyspace_id {}, read bytes {}, read cpu time ms {}, severity {}",
                    keyspace_id, bytes, cpu_time_ms, metric.severity
                );
                keyspace_quotas
                    .entry(keyspace_id)
                    .and_modify(|usage_stats| {
                        usage_stats.read_cpu_time_ms = cpu_time_ms;
                        usage_stats.read_bytes = bytes;
                    })
                    .or_insert_with(|| {
                        let mut usage_stats = Usage::default();
                        usage_stats.read_cpu_time_ms = cpu_time_ms;
                        usage_stats.read_bytes = bytes;
                        usage_stats
                    });
            }
        }
    }
}
