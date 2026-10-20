// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use kvengine::limiter::{RegionLimiter, StoreLimiter, ThrottleDelay};

pub enum FlowController {
    NoLimit,
    Cloud(Arc<StoreLimiter>),
}

macro_rules! flow_controller_fn {
    ($fn_name:ident, $region_id:ident, $type:ident) => {
        pub fn $fn_name(&self, $region_id: u64) -> $type {
            match self {
                FlowController::NoLimit => $type::default(),
                FlowController::Cloud(ref controller) => controller.$fn_name($region_id),
            }
        }
    };
    ($fn_name:ident, $region_id:ident, $bytes:ident, $keyspace_id:ident, $type:ident) => {
        pub fn $fn_name(&self, $region_id: u64, $bytes: usize, $keyspace_id: u32) -> $type {
            match self {
                FlowController::NoLimit => $type::default(),
                FlowController::Cloud(ref controller) => {
                    controller.$fn_name($region_id, $bytes, $keyspace_id)
                }
            }
        }
    };
}

impl FlowController {
    flow_controller_fn!(should_drop, region_id, bool);
    #[cfg(test)]
    flow_controller_fn!(discard_ratio, region_id, f64);
    flow_controller_fn!(consume, region_id, bytes, keyspace_id, Duration);
    #[cfg(test)]
    flow_controller_fn!(total_bytes_consumed, region_id, usize);
    flow_controller_fn!(is_unlimited, region_id, bool);

    pub fn unconsume(&self, region_id: u64, bytes: usize) {
        match self {
            FlowController::NoLimit => {}
            FlowController::Cloud(ref controller) => controller.unconsume(region_id, bytes),
        }
    }
    pub fn enable(&self, enable: bool) {
        match self {
            FlowController::NoLimit => {}
            FlowController::Cloud(ref controller) => controller.enable(enable),
        }
    }

    pub fn enabled(&self) -> bool {
        match self {
            FlowController::NoLimit => false,
            FlowController::Cloud(ref controller) => controller.enabled(),
        }
    }

    #[cfg(test)]
    pub fn set_speed_limit(&self, region_id: u64, speed_limit: f64) {
        match self {
            FlowController::NoLimit => {}
            FlowController::Cloud(ref controller) => {
                controller.set_speed_limit(region_id, speed_limit)
            }
        }
    }
}

pub const CLOUD_MIN_THROTTLE_SPEED: u64 = 1024 * 1024; // 1MB/s

pub struct FlowControlHelper {
    store_admitted: bool,
    region_id: u64,
    write_size: usize,
    keyspace_id: u32,
    flow_controller: Arc<FlowController>,
    region_limiter: Option<RegionLimiter>,
}

impl FlowControlHelper {
    pub fn new(
        region_id: u64,
        write_size: usize,
        keyspace_id: u32,
        flow_controller: Arc<FlowController>,
        region_limiter: Option<RegionLimiter>,
    ) -> Self {
        Self {
            store_admitted: false,
            region_id,
            write_size,
            keyspace_id,
            flow_controller,
            region_limiter,
        }
    }

    /// This request's admission permit owns Store regulation for its entire
    /// lifetime, even if the global admission mode changes before async_write.
    /// Region limiters retain their original accounting and waits.
    pub fn with_store_admission(mut self, store_admitted: bool) -> Self {
        self.store_admitted = store_admitted;
        self
    }

    pub fn enabled(&self) -> bool {
        self.flow_controller.enabled() || self.region_limiter.as_ref().is_some_and(|s| s.enabled())
    }

    pub fn is_unlimited(&self) -> bool {
        (self.store_admitted || self.flow_controller.is_unlimited(self.region_id))
            && self
                .region_limiter
                .as_ref()
                .is_none_or(|s| s.is_unlimited(self.region_id))
    }

    pub fn consume(&self) -> ThrottleDelay {
        let store = match self.flow_controller.as_ref() {
            FlowController::NoLimit => ThrottleDelay::UNLIMITED,
            FlowController::Cloud(controller) => {
                if self.store_admitted {
                    super::write_admission::record_store_flow("admission_skip", self.write_size);
                    ThrottleDelay::UNLIMITED
                } else {
                    if controller.enabled() {
                        super::write_admission::record_store_flow(
                            "legacy_consume",
                            self.write_size,
                        );
                    }
                    controller.consume_delay(self.region_id, self.write_size, self.keyspace_id)
                }
            }
        };
        let region = self
            .region_limiter
            .as_ref()
            .map_or(ThrottleDelay::UNLIMITED, |s| {
                s.consume_delay(self.region_id, self.write_size, self.keyspace_id)
            });
        store.max(region)
    }

    pub fn unconsume(&self) {
        if !self.store_admitted {
            if self.flow_controller.enabled() {
                super::write_admission::record_store_flow("legacy_refund", self.write_size);
            }
            self.flow_controller
                .unconsume(self.region_id, self.write_size);
        }
        if let Some(s) = self.region_limiter.as_ref() {
            s.unconsume(self.region_id, self.write_size);
        }
    }
}

#[cfg(test)]
mod tests {
    use kvengine::{limiter::LimiterOptions, metrics::ENGINE_LIMITER_THROTTLE_BY_KEYSPACE_COUNTER};

    use super::*;

    fn enabled_store_limiter() -> StoreLimiter {
        StoreLimiter::new(LimiterOptions {
            enable: true,
            ..Default::default()
        })
    }

    #[test]
    fn test_helper_store_throttle_records_keyspace() {
        let store = enabled_store_limiter();
        store.set_speed_limit(0, 1.0);
        let helper = FlowControlHelper::new(
            1,
            4096,
            910_011,
            Arc::new(FlowController::Cloud(Arc::new(store))),
            None,
        );
        let labeled = ENGINE_LIMITER_THROTTLE_BY_KEYSPACE_COUNTER
            .with_label_values(&["store-memtable", "910011"]);
        let before = labeled.get();
        let delay = helper.consume();
        assert!(!delay.is_zero());
        assert_eq!(delay.limiter, "store-memtable");
        assert_eq!(labeled.get(), before + 1);
    }

    #[test]
    fn test_helper_unlimited_does_not_record_throttle() {
        let store = enabled_store_limiter();
        store.set_speed_limit(0, f64::INFINITY);
        let helper = FlowControlHelper::new(
            1,
            4096,
            910_012,
            Arc::new(FlowController::Cloud(Arc::new(store))),
            None,
        );
        let labeled = ENGINE_LIMITER_THROTTLE_BY_KEYSPACE_COUNTER
            .with_label_values(&["store-memtable", "910012"]);
        let before = labeled.get();
        let delay = helper.consume();
        assert!(delay.is_zero());
        assert_eq!(delay.limiter, "");
        assert_eq!(labeled.get(), before);
    }

    #[test]
    fn test_helper_picks_max_of_store_and_region() {
        let store = enabled_store_limiter();
        store.set_speed_limit(0, f64::INFINITY);
        let region = RegionLimiter::new(
            LimiterOptions {
                enable: true,
                ..Default::default()
            },
            LimiterOptions::default(),
        );
        region.set_speed_limits(1.0, f64::INFINITY);
        let helper = FlowControlHelper::new(
            1,
            4096,
            910_013,
            Arc::new(FlowController::Cloud(Arc::new(store))),
            Some(region),
        );
        let delay = helper.consume();
        assert!(!delay.is_zero());
        assert_eq!(delay.limiter, "region-memtable");
    }

    #[test]
    fn test_admission_ownership_skips_store_charge_and_refund_only() {
        let store = Arc::new(enabled_store_limiter());
        store.set_speed_limit(0, 1.0);
        let region = RegionLimiter::new(
            LimiterOptions {
                enable: true,
                ..Default::default()
            },
            LimiterOptions::default(),
        );
        region.set_speed_limits(1.0, f64::INFINITY);
        let helper = FlowControlHelper::new(
            1,
            4096,
            910_019,
            Arc::new(FlowController::Cloud(store.clone())),
            Some(region),
        )
        .with_store_admission(true);
        let delay = helper.consume();
        assert_eq!(delay.limiter, "region-memtable");
        assert_eq!(store.total_bytes_consumed(0), 0);
        helper.unconsume();
        assert_eq!(store.total_bytes_consumed(0), 0);

        // An unowned request still uses the legacy bucket. The decision does
        // not depend on any process-global mode at execution or refund time.
        let legacy = FlowControlHelper::new(
            1,
            4096,
            910_020,
            Arc::new(FlowController::Cloud(store.clone())),
            None,
        );
        assert_eq!(legacy.consume().limiter, "store-memtable");
        assert_eq!(store.total_bytes_consumed(0), 4096);
        legacy.unconsume();
        assert_eq!(store.total_bytes_consumed(0), 0);
    }

    #[test]
    fn test_helper_disabled_store_keeps_region_throttling() {
        for (memtable_speed, l0_speed, expected) in [
            (1.0, f64::INFINITY, "region-memtable"),
            (f64::INFINITY, 1.0, "region-l0table"),
        ] {
            let store = Arc::new(StoreLimiter::new(LimiterOptions {
                enable: false,
                soft_limit: 1024,
                hard_limit: 2048,
                ..Default::default()
            }));
            store.set_speed_limit(0, 1.0);
            let region = RegionLimiter::new(
                LimiterOptions {
                    enable: true,
                    ..Default::default()
                },
                LimiterOptions {
                    enable: true,
                    ..Default::default()
                },
            );
            region.set_speed_limits(memtable_speed, l0_speed);
            let helper = FlowControlHelper::new(
                1,
                4096,
                910_015,
                Arc::new(FlowController::Cloud(store.clone())),
                Some(region),
            );
            let store_metric = ENGINE_LIMITER_THROTTLE_BY_KEYSPACE_COUNTER
                .with_label_values(&["store-memtable", "910015"]);
            let region_metric = ENGINE_LIMITER_THROTTLE_BY_KEYSPACE_COUNTER
                .with_label_values(&[expected, "910015"]);
            let (store_before, region_before) = (store_metric.get(), region_metric.get());
            assert!(helper.enabled());
            assert!(!helper.is_unlimited());
            let delay = helper.consume();
            assert!(!delay.is_zero());
            assert_eq!(delay.limiter, expected);
            assert_eq!(store_metric.get(), store_before);
            assert_eq!(region_metric.get(), region_before + 1);
            assert_eq!(store.total_bytes_consumed(0), 0);
            helper.unconsume();
            assert_eq!(store.total_bytes_consumed(0), 0);
        }
    }
}
