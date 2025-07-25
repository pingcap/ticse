// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod config;
mod event;
mod hub;
mod limiter;
mod metrics;
mod publisher;
mod stats;
mod subscriber;

pub use config::{Config, ConfigManager};
pub use event::{Event, Metric, Resource, ResourceType, Scope, Severity, SeverityThreshold};
pub use hub::{EventHub, Hub};
pub use limiter::{KeyspaceReadLimiter, ReadLimiter};
pub use metrics::{
    ACTIVE_KEYSPACE_READ_BYTES, ACTIVE_KEYSPACE_READ_CPU, REQUEST_WAIT_HISTOGRAM_VEC,
};
pub use publisher::{EventPublisher, Publisher};
pub use stats::{GlobalStats, KeyspaceStats, RegionStats, Usage};
pub use subscriber::{ReadSubscriber, Subscriber, WriteSubscriber};

const BUCKETS: usize = 256;
