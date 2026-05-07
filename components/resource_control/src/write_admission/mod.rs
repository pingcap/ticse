// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod config;
mod controller;
mod cost_estimator;
mod governor;
mod keyspace_state;
mod metrics;
mod permit;
mod pressure;
mod resource_attribution;
mod token_bucket;
mod util;

pub use config::WriteAdmissionConfig;
pub use controller::{
    AdmissionError, AdmissionReceiver, AdmissionRejectReason, AdmitResult, DispatchResult,
    TimeoutReason, WriteAdmissionController,
};
pub use cost_estimator::{CostReconcile, WriteCostEstimator};
pub use governor::{KeyspaceGovernor, UnifiedTopKGovernor};
pub use keyspace_state::{KeyspaceAdmissionState, PendingRequest};
pub use permit::WriteAdmissionPermit;
pub use pressure::{
    HottestResource, PressureMonitor, PressureSignalAvailability, PressureSignals, PressureSnapshot,
};
pub use resource_attribution::{KeyspaceAttribution, ResourceAttributionCollector};
pub use token_bucket::{BucketReservation, WriteTokenBucket};

pub type CommandKind = &'static str;

pub trait WritePressureSource: Send + Sync {
    fn sample(&self, config: &WriteAdmissionConfig) -> PressureSignals;

    /// Enable or disable producer-side recording needed by this pressure
    /// source. Most implementations have no producer state to update.
    fn update_recording_enabled(&self, _enabled: bool) {}
}

impl<F> WritePressureSource for F
where
    F: Fn(&WriteAdmissionConfig) -> PressureSignals + Send + Sync,
{
    fn sample(&self, config: &WriteAdmissionConfig) -> PressureSignals {
        self(config)
    }
}

pub(crate) fn try_add_bounded(
    counter: &std::sync::atomic::AtomicU64,
    delta: u64,
    max: u64,
) -> bool {
    use std::sync::atomic::Ordering;

    loop {
        let current = counter.load(Ordering::Acquire);
        if delta > max.saturating_sub(current) {
            return false;
        }
        let next = current + delta;
        if counter
            .compare_exchange(current, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return true;
        }
    }
}
