// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Duration};

use kvengine::limiter::{RegionLimiter, StoreLimiter};

mod raft_io_batch_shadow;
mod raft_io_recovery;
pub mod tenant;
mod tenant_policy;

use tenant::{StorePermit, TenantStoreLimiter, TenantWaitError};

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
    ($fn_name:ident, $region_id:ident, $bytes:ident, $type:ident) => {
        pub fn $fn_name(&self, $region_id: u64, $bytes: usize) -> $type {
            match self {
                FlowController::NoLimit => $type::default(),
                FlowController::Cloud(ref controller) => controller.$fn_name($region_id, $bytes),
            }
        }
    };
}

impl FlowController {
    flow_controller_fn!(should_drop, region_id, bool);
    #[cfg(test)]
    flow_controller_fn!(discard_ratio, region_id, f64);
    flow_controller_fn!(consume, region_id, bytes, Duration);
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

/// Outcome reported by the engine's terminal write event.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    Succeeded,
    Failed,
    /// The write may have taken effect, so all existing charges stay in place.
    Undetermined,
}

pub struct FlowControlHelper {
    region_id: u64,
    write_size: usize,
    flow_controller: Arc<FlowController>,
    region_limiter: Option<RegionLimiter>,
    tenant_limiter: Option<Arc<TenantStoreLimiter>>,
    keyspace_id: u32,
    store_permit: Option<StorePermit>,
    legacy_charged: bool,
    region_charged: bool,
    submitted: bool,
    finished: bool,
}

impl FlowControlHelper {
    pub fn new(
        region_id: u64,
        write_size: usize,
        flow_controller: Arc<FlowController>,
        region_limiter: Option<RegionLimiter>,
    ) -> Self {
        Self {
            region_id,
            write_size,
            flow_controller,
            region_limiter,
            tenant_limiter: None,
            keyspace_id: 0,
            store_permit: None,
            legacy_charged: false,
            region_charged: false,
            submitted: false,
            finished: false,
        }
    }

    /// Adds tenant scheduling without changing Region limiter accounting.
    pub fn with_tenant_limiter(
        mut self,
        keyspace_id: u32,
        limiter: Option<Arc<TenantStoreLimiter>>,
    ) -> Self {
        self.keyspace_id = keyspace_id;
        self.tenant_limiter = limiter;
        self
    }

    /// Waits for Region eligibility and exactly one Store accounting owner.
    /// The legacy delays overlap; tenant-aware requests acquire Store tokens
    /// only after their Region delay, so they cannot reserve future Store work.
    pub async fn acquire(
        &mut self,
        deadline: tikv_util::time::Instant,
    ) -> Result<Duration, TenantWaitError> {
        let started = std::time::Instant::now();
        let mut store_waited = false;
        let region_delay = match &self.region_limiter {
            Some(region) if region.enabled() => {
                self.region_charged = true;
                region.consume(self.region_id, self.write_size)
            }
            _ => Duration::ZERO,
        };
        if self.flow_controller.enabled() {
            if let Some(controller) = &self.tenant_limiter {
                self.store_permit = Some(
                    controller
                        .acquire(
                            self.keyspace_id,
                            self.write_size,
                            started + region_delay,
                            deadline,
                        )
                        .await?,
                );
                store_waited = self.store_permit.as_ref().unwrap().did_wait();
            } else {
                self.legacy_charged = true;
                let store_delay = self
                    .flow_controller
                    .consume(self.region_id, self.write_size);
                store_waited = !store_delay.is_zero();
                tenant::wait_until(started + region_delay.max(store_delay), deadline).await?;
            }
        } else {
            tenant::wait_until(started + region_delay, deadline).await?;
        }
        Ok(if store_waited || !region_delay.is_zero() {
            started.elapsed()
        } else {
            Duration::ZERO
        })
    }

    /// Marks the point beyond which cancellation cannot prove non-execution.
    pub fn mark_submitted(&mut self) {
        self.submitted = true;
        if let Some(permit) = &mut self.store_permit {
            permit.mark_submitted();
        }
    }

    /// Retires the Store receipt after a terminal event. Only a known failure
    /// refunds legacy Store and Region charges.
    pub fn finish(&mut self, outcome: WriteOutcome) {
        if self.finished {
            return;
        }
        self.finished = true;
        if let Some(permit) = &mut self.store_permit {
            permit.finish(outcome);
        }
        if outcome == WriteOutcome::Failed {
            self.refund_legacy();
        }
    }

    fn refund_legacy(&mut self) {
        if self.legacy_charged {
            self.flow_controller
                .unconsume(self.region_id, self.write_size);
            self.legacy_charged = false;
        }
        if self.region_charged {
            if let Some(region) = &self.region_limiter {
                region.unconsume(self.region_id, self.write_size);
            }
            self.region_charged = false;
        }
    }
}

impl Drop for FlowControlHelper {
    fn drop(&mut self) {
        if !self.submitted && !self.finished {
            self.refund_legacy();
        }
    }
}
