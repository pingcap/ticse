// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

// #[PerformanceCriticalPath]

use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use tikv_util::time::{Instant, Limiter};

use crate::storage::{config::FlowControlConfig, metrics::*};

const MIN_THROTTLE_SPEED: f64 = 1024.0 * 1024.0; // 1MB

pub struct CloudFlowController {
    limiter: Arc<Limiter>,
    enabled: Arc<AtomicBool>,
}

impl CloudFlowController {
    pub fn new(config: &FlowControlConfig, limiter: Arc<Limiter>) -> Self {
        Self {
            limiter,
            enabled: Arc::new(AtomicBool::new(config.enable)),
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
        self.limiter.consume_duration(bytes)
    }

    pub fn unconsume(&self, _region_id: u64, bytes: usize) {
        self.limiter.unconsume(bytes);
    }

    #[cfg(test)]
    pub fn total_bytes_consumed(&self, _region_id: u64) -> usize {
        self.limiter.total_bytes_consumed()
    }

    pub fn enable(&self, enable: bool) {
        self.enabled.store(enable, Ordering::Relaxed);
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub fn set_speed_limit(&self, _region_id: u64, speed_limit: f64) {
        self.limiter.set_speed_limit(speed_limit);
    }

    pub fn is_unlimited(&self, _region_id: u64) -> bool {
        self.limiter.speed_limit() == f64::INFINITY
    }
}

pub struct CloudStoreLimiter {
    enabled: bool, // TODO: support online enable/disable
    last_record_time: Mutex<Instant>,
    limiter: Arc<tikv_util::time::Limiter>,

    soft_memtables_bytes_limit: u64,
    hard_memtables_bytes_limit: u64,
}

impl CloudStoreLimiter {
    pub fn new(
        config: &FlowControlConfig,
        limiter: Arc<tikv_util::time::Limiter>,
    ) -> CloudStoreLimiter {
        Self {
            enabled: config.enable,
            last_record_time: Mutex::new(Instant::now_coarse()),
            limiter,
            soft_memtables_bytes_limit: config.soft_memtables_bytes_limit.unwrap().0,
            hard_memtables_bytes_limit: config.hard_memtables_bytes_limit.unwrap().0,
        }
    }

    fn update_speed_limit(&self, throttle: f64) {
        let pre = self.limiter.speed_limit();
        self.limiter.set_speed_limit(throttle);

        SCHED_THROTTLE_FLOW_GAUGE.set(if throttle == f64::INFINITY {
            0
        } else {
            throttle as i64
        });
        if pre.is_infinite() && throttle.is_finite() {
            info!("CloudStoreLimiter::start_throttle"; "throttle" => throttle);
        } else if pre.is_finite() && throttle.is_infinite() {
            info!("CloudStoreLimiter::stop_throttle"; "pre_throttle" => pre);
        }
        self.update_statistics();
    }

    fn update_statistics(&self) {
        let mut last_record_time = self.last_record_time.lock().unwrap();
        let dur = last_record_time.saturating_elapsed_secs();
        if dur < f64::EPSILON {
            return;
        }

        let total = self.limiter.total_bytes_consumed();
        self.limiter.reset_statistics();
        *last_record_time = Instant::now_coarse();
        drop(last_record_time);

        let rate = total as f64 / dur;
        debug!("CloudStoreLimiter::update_statistics";
            "rate" => rate,
            "total" => total,
            "dur" => ?dur,
            "enabled" => self.enabled,
        );
        SCHED_WRITE_FLOW_GAUGE.set(rate as i64);
    }

    fn calc_throttle_by_memtables_bytes(
        bytes: u64,
        dur: Duration,
        soft_limit: u64,
        hard_limit: u64,
    ) -> f64 {
        if bytes < soft_limit {
            f64::INFINITY
        } else {
            let throttle = hard_limit.saturating_sub(bytes) as f64 / dur.as_secs_f64();
            throttle.max(MIN_THROTTLE_SPEED)
        }
    }
}

impl kvengine::StatsListener for CloudStoreLimiter {
    fn update_memtables_bytes(&self, bytes: u64, dur: Duration) {
        if !self.enabled {
            return;
        }

        let throttle = Self::calc_throttle_by_memtables_bytes(
            bytes,
            dur,
            self.soft_memtables_bytes_limit,
            self.hard_memtables_bytes_limit,
        );
        debug!("CloudStoreLimiter::update_memtables_bytes";
            "throttle" => throttle,
            "memtables_bytes" => bytes,
            "dur" => ?dur,
        );
        self.update_speed_limit(throttle);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    #[test]
    fn test_cloud_store_limiter() {
        let dur = Duration::from_secs(10);
        let soft_limit = 4_000; // in MB, 4GB
        let hard_limit = 6_000; // 6GB

        let cases = vec![
            (0, f64::INFINITY), // (memtables_bytes, expected throttle)
            (200, f64::INFINITY),
            (3_800, f64::INFINITY),
            (4_000, 200.0),
            (4_200, 180.0),
            (4_400, 160.0),
            (5_000, 100.0),
            (5_200, 80.0),
            (5_800, 20.0),
            (5_990, 1.0),
            (5_999, 1.0),
            (6_000, 1.0),
            (6_200, 1.0),
        ];

        for (bytes, throttle) in cases {
            let result = CloudStoreLimiter::calc_throttle_by_memtables_bytes(
                bytes * 1024 * 1024,
                dur,
                soft_limit * 1024 * 1024,
                hard_limit * 1024 * 1024,
            );
            assert_eq!(result, throttle * 1024.0 * 1024.0);
        }
    }
}
