// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{ops::Deref, sync::Arc, time::Instant};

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
    pub(crate) keyspace_quotas: DashMap<u32, (Instant, Usage)>,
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

    pub fn take(&self, keyspace_id: u32) -> Option<(Instant, Usage)> {
        self.keyspace_quotas
            .remove(&keyspace_id)
            .map(|(_, (ts, usage))| (ts, usage))
    }
}

#[async_trait::async_trait]
impl ResourceSubscriber for ReadSubscriber {
    fn on_event(&self, event: &ResourceEvent) {
        let ResourceEvent::CollectMetric(metric) = event else {
            return;
        };
        if let Scope::Keyspace { keyspace_id } = metric.scope {
            if let Resource::Read { bytes } = metric.resource {
                let bytes = if metric.severity.is_abnormal() {
                    bytes
                } else {
                    u64::MAX
                };
                info!(
                    "resource control on event, keyspace_id {}, read bytes {}, severity {}",
                    keyspace_id, bytes, metric.severity
                );
                self.keyspace_quotas
                    .entry(keyspace_id)
                    .and_modify(|(ts, usage_stats)| {
                        *ts = Instant::now();
                        usage_stats.read_bytes = bytes;
                    })
                    .or_insert_with(|| {
                        let mut usage_stats = Usage::default();
                        usage_stats.read_bytes = bytes;
                        (Instant::now(), usage_stats)
                    });
            }
        }
    }
}
