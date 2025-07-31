// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod config;
mod controller;
mod event;
mod hub;
mod limiter;
mod metrics;
mod publisher;
mod stats;
mod subscriber;

pub use config::{Config, ConfigManager};
pub use controller::ResourceController;
pub use event::{
    Metric, Resource, ResourceEvent, ResourceType, Scope, Severity, SeverityThreshold,
};
use hub::{EventHub, ResourceHub};
pub use limiter::{KeyspaceReadLimiter, ReadLimiter};
pub use metrics::{
    ACTIVE_KEYSPACE_READ_BYTES, ACTIVE_KEYSPACE_READ_CPU, REQUEST_WAIT_HISTOGRAM_VEC,
};
use publisher::EventPublisher;
pub use publisher::ResourcePublisher;
pub use stats::{GlobalStats, KeyspaceStats, RegionStats, Usage};
pub use subscriber::{ReadSubscriber, ResourceSubscriber};

const MAX_BATCH_SIZE: usize = 1024 * 1024;
