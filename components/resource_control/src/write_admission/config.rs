// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error, time::Duration};

use online_config::OnlineConfig;
use serde_derive::{Deserialize, Serialize};
use tikv_util::config::{ReadableDuration, ReadableSize};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProductMode {
    Premium,
    #[default]
    Essential,
}

#[derive(Clone, Debug, Deserialize, OnlineConfig, PartialEq, Serialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WriteAdmissionConfig {
    /// Reserved for the write-admission controller. Keep this off by default
    /// while pressure monitoring can still run independently.
    pub enabled: bool,
    /// Enables periodic resource pressure sampling/logging independent from
    /// admission decisions.
    pub pressure_monitor_enabled: bool,
    /// Gates admission decisions only. The global `resource_control.dry_run`
    /// flag overrides this when set, so admission-side dry-run is the OR of
    /// the two.
    pub dry_run: bool,
    #[online_config(skip)]
    pub product_mode: ProductMode,

    pub base_cost_refill_rate: ReadableSize,
    pub budget_pressure_window: usize,
    /// Legacy compatibility knobs from the old WAL pressure formula. CSE WAL
    /// pressure is now derived from rfengine latency samples only.
    pub wal_persist_p99_threshold: ReadableDuration,
    pub wal_bytes_per_sec_knee: ReadableSize,
    pub wal_batch_bytes_threshold: ReadableSize,
    pub wal_latency_sample_min_bytes: ReadableSize,
    pub wal_latency_min_samples: usize,
    pub apply_wait_threshold: ReadableDuration,
    pub debug: bool,
}

impl Default for WriteAdmissionConfig {
    fn default() -> Self {
        WriteAdmissionConfig {
            enabled: false,
            pressure_monitor_enabled: true,
            dry_run: true,
            product_mode: ProductMode::Essential,
            base_cost_refill_rate: ReadableSize::mb(100),
            budget_pressure_window: 5,
            wal_persist_p99_threshold: ReadableDuration::millis(20),
            wal_bytes_per_sec_knee: ReadableSize::mb(100),
            wal_batch_bytes_threshold: ReadableSize::mb(16),
            wal_latency_sample_min_bytes: ReadableSize::kb(16),
            wal_latency_min_samples: 5,
            apply_wait_threshold: ReadableDuration::millis(20),
            debug: false,
        }
    }
}

impl WriteAdmissionConfig {
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.base_cost_refill_rate.0 == 0 {
            return Err("base-cost-refill-rate cannot be 0".into());
        }
        if self.budget_pressure_window == 0 {
            return Err("budget-pressure-window cannot be 0".into());
        }
        if self.wal_latency_sample_min_bytes.0 == 0 {
            return Err("wal-latency-sample-min-bytes cannot be 0".into());
        }
        if self.wal_latency_min_samples == 0 {
            return Err("wal-latency-min-samples cannot be 0".into());
        }
        if self.apply_wait_threshold.0 < Duration::from_micros(1) {
            return Err("apply-wait-threshold cannot be less than 1 microsecond".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_monitor_defaults_on_with_admission_off() {
        let config = WriteAdmissionConfig::default();

        assert!(!config.enabled);
        assert!(config.pressure_monitor_enabled);
        assert!(!config.debug);
        config.validate().unwrap();
    }

    #[test]
    fn pressure_monitor_config_parses_kebab_case() {
        let config: WriteAdmissionConfig = serde_json::from_str(
            r#"{
                "enabled": false,
                "pressure-monitor-enabled": false,
                "debug": false,
                "budget-pressure-window": 7,
                "wal-bytes-per-sec-knee": "128MiB",
                "wal-batch-bytes-threshold": "32MiB",
                "wal-latency-sample-min-bytes": "32KiB",
                "wal-latency-min-samples": 9
            }"#,
        )
        .unwrap();

        assert!(!config.enabled);
        assert!(!config.pressure_monitor_enabled);
        assert!(!config.debug);
        assert_eq!(config.budget_pressure_window, 7);
        assert_eq!(config.wal_bytes_per_sec_knee, ReadableSize::mb(128));
        assert_eq!(config.wal_batch_bytes_threshold, ReadableSize::mb(32));
        assert_eq!(config.wal_latency_sample_min_bytes, ReadableSize::kb(32));
        assert_eq!(config.wal_latency_min_samples, 9);
    }
}
