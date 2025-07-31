// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Deref, sync::Arc};

use dashmap::DashMap;
use tikv_util::info;

use crate::{Resource, ResourceEvent, Scope, Usage};

#[async_trait::async_trait]
pub trait ResourceSubscriber: Send + Sync {
    fn on_event(&self, event: &ResourceEvent);
}

#[derive(Clone)]
pub struct ReadSubscriber {
    pub(crate) core: Arc<ReadSubscriberCore>,
}

#[derive(Default)]
pub struct ReadSubscriberCore {
    pub(crate) keyspace_quotas: DashMap<u32, Usage>,
}

impl Deref for ReadSubscriber {
    type Target = ReadSubscriberCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl Default for ReadSubscriber {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadSubscriber {
    pub fn new() -> Self {
        Self {
            core: Arc::new(ReadSubscriberCore::default()),
        }
    }

    pub fn take(&self, keyspace_id: u32) -> Option<Usage> {
        self.keyspace_quotas
            .remove(&keyspace_id)
            .map(|(_, usage)| usage)
    }
}

#[async_trait::async_trait]
impl ResourceSubscriber for ReadSubscriber {
    fn on_event(&self, event: &ResourceEvent) {
        let ResourceEvent::CollectMetric(metric) = event else {
            return;
        };
        if let Scope::Keyspace { keyspace_id } = metric.scope {
            if let Resource::Read { bytes, cpu_time_ms } = metric.resource {
                let (bytes, cpu_time_ms) = if metric.severity.is_abnormal() {
                    (bytes, cpu_time_ms)
                } else {
                    (u64::MAX, u32::MAX)
                };
                info!(
                    "resource control on event, keyspace_id {}, read bytes {}, read cpu time ms {}, severity {}",
                    keyspace_id, bytes, cpu_time_ms, metric.severity
                );
                self.keyspace_quotas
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
