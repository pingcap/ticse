// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error, time::Duration};

use online_config::OnlineConfig;
use serde_derive::{Deserialize, Serialize};
use tikv_util::config::{ReadableDuration, ReadableSize};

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

    pub base_cost_refill_rate: ReadableSize,
    pub cost_alpha_per_key: ReadableSize,
    pub cost_beta_per_request: ReadableSize,
    pub bucket_burst_seconds: f64,
    pub max_overdraft_ratio: f64,

    pub low_watermark: f64,
    pub high_watermark: f64,
    pub ai_step: f64,
    pub md_factor: f64,
    pub min_multiplier: f64,
    pub max_multiplier: f64,
    pub budget_pressure_window: usize,
    /// Legacy compatibility knobs from the old WAL pressure formula. CSE WAL
    /// pressure is now derived from rfengine latency samples only.
    pub wal_persist_p99_threshold: ReadableDuration,
    pub wal_bytes_per_sec_knee: ReadableSize,
    pub wal_batch_bytes_threshold: ReadableSize,
    pub wal_latency_sample_min_bytes: ReadableSize,
    pub wal_latency_min_samples: usize,
    pub apply_wait_threshold: ReadableDuration,

    pub max_keyspace_pending_cost: ReadableSize,
    pub max_keyspace_inflight_cost: ReadableSize,
    pub max_global_pending_cost: ReadableSize,

    pub refill_interval: ReadableDuration,
    pub active_keyspace_ttl: ReadableDuration,
    pub max_admission_wait: ReadableDuration,

    pub fast_path_max_request_share: f64,

    pub max_keyspace_share: f64,
    pub default_dominant_threshold: f64,
    pub penalty_k: f64,

    pub dominant_top_k: usize,
    pub others_reserve_factor: f64,
    pub topk_rotation_interval: ReadableDuration,
    pub resource_attribution_decay_factor: f64,
    pub equal_dispatch_quantum: ReadableSize,

    pub ewma_cold_start_factor: f64,
    pub ewma_min_samples_for_debt: u64,

    pub top_n_metrics: usize,
    pub debug: bool,
}

impl Default for WriteAdmissionConfig {
    fn default() -> Self {
        WriteAdmissionConfig {
            enabled: false,
            pressure_monitor_enabled: true,
            dry_run: false,
            base_cost_refill_rate: ReadableSize::mb(100),
            cost_alpha_per_key: ReadableSize::kb(4),
            cost_beta_per_request: ReadableSize(256),
            bucket_burst_seconds: 1.0,
            max_overdraft_ratio: 1.5,
            low_watermark: 0.70,
            high_watermark: 0.85,
            ai_step: 0.02,
            md_factor: 0.85,
            min_multiplier: 0.30,
            max_multiplier: 1.50,
            budget_pressure_window: 5,
            wal_persist_p99_threshold: ReadableDuration::millis(20),
            wal_bytes_per_sec_knee: ReadableSize::mb(100),
            wal_batch_bytes_threshold: ReadableSize::mb(16),
            wal_latency_sample_min_bytes: ReadableSize::kb(16),
            wal_latency_min_samples: 5,
            apply_wait_threshold: ReadableDuration::millis(20),
            max_keyspace_pending_cost: ReadableSize::mb(256),
            max_keyspace_inflight_cost: ReadableSize::mb(128),
            max_global_pending_cost: ReadableSize::gb(1),
            refill_interval: ReadableDuration::millis(100),
            active_keyspace_ttl: ReadableDuration::secs(60),
            max_admission_wait: ReadableDuration::millis(10),
            fast_path_max_request_share: 0.02,
            max_keyspace_share: 0.40,
            default_dominant_threshold: 0.15,
            penalty_k: 2.0,
            dominant_top_k: 10,
            others_reserve_factor: 1.5,
            topk_rotation_interval: ReadableDuration::secs(1),
            resource_attribution_decay_factor: 0.95,
            equal_dispatch_quantum: ReadableSize::mb(16),
            ewma_cold_start_factor: 1.2,
            ewma_min_samples_for_debt: 100,
            top_n_metrics: 10,
            debug: false,
        }
    }
}

impl WriteAdmissionConfig {
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.base_cost_refill_rate.0 == 0 {
            return Err("base-cost-refill-rate cannot be 0".into());
        }
        if self.bucket_burst_seconds <= 0.0 || !self.bucket_burst_seconds.is_finite() {
            return Err("bucket-burst-seconds must be a positive finite value".into());
        }
        if self.max_overdraft_ratio < 1.0 || !self.max_overdraft_ratio.is_finite() {
            return Err("max-overdraft-ratio must be at least 1.0".into());
        }
        if !(0.0..1.0).contains(&self.low_watermark) {
            return Err("low-watermark must be in range [0.0, 1.0)".into());
        }
        if self.high_watermark <= self.low_watermark || self.high_watermark > 1.0 {
            return Err("high-watermark must be in range (low-watermark, 1.0]".into());
        }
        if self.ai_step <= 0.0 || !self.ai_step.is_finite() {
            return Err("ai-step must be a positive finite value".into());
        }
        if self.md_factor <= 0.0 || self.md_factor >= 1.0 {
            return Err("md-factor must be in range (0.0, 1.0)".into());
        }
        if self.min_multiplier <= 0.0 || self.min_multiplier > self.max_multiplier {
            return Err("min-multiplier must be positive and no larger than max-multiplier".into());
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
        if self.refill_interval.0 < Duration::from_millis(1) {
            return Err("refill-interval cannot be less than 1 millisecond".into());
        }
        if self.max_admission_wait.0 < Duration::from_millis(1) {
            return Err("max-admission-wait cannot be less than 1 millisecond".into());
        }
        if self.fast_path_max_request_share <= 0.0 || self.fast_path_max_request_share > 1.0 {
            return Err("fast-path-max-request-share must be in range (0.0, 1.0]".into());
        }
        if self.max_keyspace_share <= 0.0 || self.max_keyspace_share > 1.0 {
            return Err("max-keyspace-share must be in range (0.0, 1.0]".into());
        }
        if self.default_dominant_threshold <= 0.0 || self.default_dominant_threshold > 1.0 {
            return Err("default-dominant-threshold must be in range (0.0, 1.0]".into());
        }
        if self.penalty_k < 0.0 || !self.penalty_k.is_finite() {
            return Err("penalty-k must be non-negative and finite".into());
        }
        if self.dominant_top_k == 0 {
            return Err("dominant-top-k cannot be 0".into());
        }
        if self.others_reserve_factor < 0.0 || !self.others_reserve_factor.is_finite() {
            return Err("others-reserve-factor must be non-negative and finite".into());
        }
        if self.resource_attribution_decay_factor < 0.0
            || self.resource_attribution_decay_factor > 1.0
            || !self.resource_attribution_decay_factor.is_finite()
        {
            return Err("resource-attribution-decay-factor must be in range [0.0, 1.0]".into());
        }
        if self.equal_dispatch_quantum.0 == 0 {
            return Err("equal-dispatch-quantum cannot be 0".into());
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
        assert!(!config.dry_run);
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
                "cost-alpha-per-key": "3KiB",
                "cost-beta-per-request": "512B",
                "low-watermark": 0.6,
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
        assert_eq!(config.cost_alpha_per_key, ReadableSize::kb(3));
        assert_eq!(config.cost_beta_per_request, ReadableSize(512));
        assert_eq!(config.low_watermark, 0.6);
        assert_eq!(config.wal_bytes_per_sec_knee, ReadableSize::mb(128));
        assert_eq!(config.wal_batch_bytes_threshold, ReadableSize::mb(32));
        assert_eq!(config.wal_latency_sample_min_bytes, ReadableSize::kb(32));
        assert_eq!(config.wal_latency_min_samples, 9);
    }

    #[test]
    fn product_mode_field_is_not_serialized() {
        let value = serde_json::to_value(WriteAdmissionConfig::default()).unwrap();

        assert!(value.get("product-mode").is_none());
    }
}
