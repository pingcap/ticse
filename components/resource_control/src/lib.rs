// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod collector;
mod config;
mod controller;
mod event;
mod hub;
mod limiter;
mod metrics;
mod publisher;
mod stats;
mod subscriber;
mod util;

pub use collector::{ResourceCollector, ThreadCollector};
pub use config::{Config, ConfigManager};
pub use controller::ResourceController;
pub use event::{
    CpuType, Metric, Resource, ResourceEvent, ResourceType, Scope, Severity, SeverityThreshold,
};
use hub::{EventHub, ResourceHub};
pub use limiter::{KeyspaceReadLimiter, ReadLimiter};
pub use metrics::{ACTIVE_KEYSPACE_READ_BYTES, REQUEST_WAIT_HISTOGRAM_VEC};
use publisher::EventPublisher;
pub use publisher::ResourcePublisher;
use stats::GlobalStats;
pub use stats::Usage;
pub use subscriber::{ReadSubscriber, ResourceSubscriber};
pub use util::{AtomicDuration, AtomicTime, TimeUnit};

const MAX_BATCH_SIZE: usize = 1024 * 1024;
