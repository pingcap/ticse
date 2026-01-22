// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod collector;
mod config;
mod controller;
mod cpu_config;
mod cpu_throttle;
mod cpu_tracker;
mod event;
mod hub;
mod limiter;
mod metrics;
mod publisher;
mod resource;
mod subscriber;
mod usage;
mod util;

pub use collector::{ResourceCollector, ThreadCollector};
pub use config::{Config, ConfigManager};
pub use controller::ResourceController;
pub use cpu_config::CpuThrottleConfig;
pub use cpu_throttle::{CpuThrottleManager, CpuTokenBucket, CpuTokenHandle, ThrottleError};
pub use cpu_tracker::{CpuTimeTracker, CpuTokenResult, with_cpu_token_management, CPU_TRACKER};
pub use event::{Metric, ResourceEvent, Scope, Severity, SeverityThreshold};
use hub::{EventHub, ResourceHub};
pub use limiter::{KeyspaceReadLimiter, ReadLimiter, TransferLeaderLimiter};
pub use metrics::{
    ACTIVE_KEYSPACE_READ_BYTES, CPU_THROTTLE_ALLOCATIONS, CPU_THROTTLE_BURST_COUNT,
    CPU_THROTTLE_BURST_TOKENS_USED, CPU_THROTTLE_FAIR_ALLOCATIONS,
    CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS, CPU_USAGE_MONITOR_GLOBAL, CPU_USAGE_MONITOR_KEYSPACE,
    REQUEST_WAIT_HISTOGRAM_VEC,
};
use publisher::EventPublisher;
pub use publisher::ResourcePublisher;
pub use resource::{CpuType, Resource, ResourceType, ResourceValue, Usage};
pub use subscriber::{ReadSubscriber, ResourceSubscriber, TransferLeaderSubscriber};
use usage::{GlobalInstantUsages, ResourceUsage, Usages};
pub use util::{AtomicDuration, AtomicTime, TimeUnit};

const MAX_BATCH_SIZE: usize = 1024 * 1024;
