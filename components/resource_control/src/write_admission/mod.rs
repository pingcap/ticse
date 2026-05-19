// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

mod config;
mod metrics;
mod pressure;

pub use config::WriteAdmissionConfig;
pub use pressure::{
    HottestResource, PressureMonitor, PressureSignalAvailability, PressureSignals, PressureSnapshot,
};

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
