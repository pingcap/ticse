// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use kvengine::limiter::WriteRateLimiter;
use tikv_util::time::{Instant, Limiter};

use crate::storage::{config::FlowControlConfig, metrics::*};

pub const MIN_THROTTLE_SPEED: u64 = 1024 * 1024; // 1MB/s

pub struct CloudFlowController {
    limiter: Arc<WriteRateLimiter>,
}

impl CloudFlowController {
    pub fn new(limiter: Arc<WriteRateLimiter>) -> Self {
        Self {
            limiter,
        }
    }

    pub fn should_drop(&self, _region_id: u64) -> bool {
        false
    }

    #[cfg(test)]
    pub fn discard_ratio(&self, _region_id: u64) -> f64 {
        0.0
    }

    pub fn consume(&self, _region_id: u64, bytes: usize) -> Duration {
        self.limiter.consume(bytes)
    }

    pub fn unconsume(&self, _region_id: u64, bytes: usize) {
        self.limiter.unconsume(bytes);
    }

    #[cfg(test)]
    pub fn total_bytes_consumed(&self, _region_id: u64) -> usize {
        self.limiter.total_bytes_consumed()
    }

    pub fn enable(&self, enable: bool) {
        self.limiter.enable(enable);
    }

    pub fn enabled(&self) -> bool {
        self.limiter.enabled()
    }

    #[cfg(test)]
    pub fn set_speed_limit(&self, _region_id: u64, _speed_limit: f64) {
    }

    pub fn is_unlimited(&self, _region_id: u64) -> bool {
        self.limiter.speed_limit() == f64::INFINITY
    }
}
