// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error, time::Duration};

use online_config::OnlineConfig;
use serde_derive::{Deserialize, Serialize};
use tikv_util::config::{ReadableDuration, ReadableSize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProductMode {
    Premium,
    Essential,
}

impl Default for ProductMode {
    fn default() -> Self {
        ProductMode::Essential
    }
}

#[derive(Clone, Debug, Deserialize, OnlineConfig, PartialEq, Serialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WriteAdmissionConfig {
    /// Enables admission decisions and request queuing. Keep this off by
    /// default so write admission does not affect foreground writes until
    /// explicitly enabled.
    pub enabled: bool,
    /// Enables periodic resource pressure sampling/logging independent from
    /// admission decisions.
    pub pressure_monitor_enabled: bool,
    pub dry_run: bool,
    #[online_config(skip)]
    pub product_mode: ProductMode,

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
    pub wal_persist_p99_threshold: ReadableDuration,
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
            dry_run: true,
            product_mode: ProductMode::Essential,
            base_cost_refill_rate: ReadableSize::mb(100),
            cost_alpha_per_key: ReadableSize::kb(1),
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
            debug: true,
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
        if self.refill_interval.0 < Duration::from_millis(1) {
            return Err("refill-interval cannot be less than 1 millisecond".into());
        }
        if self.max_admission_wait.0 < Duration::from_micros(1) {
            return Err("max-admission-wait cannot be less than 1 microsecond".into());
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
    fn pressure_monitor_and_debug_default_on_with_admission_off() {
        let config = WriteAdmissionConfig::default();

        assert!(config.debug);
        assert!(config.pressure_monitor_enabled);
        assert!(!config.enabled);
    }

    #[test]
    fn debug_config_parses_kebab_case() {
        let config: WriteAdmissionConfig = serde_json::from_str(
            r#"{
                "debug": false,
                "pressure-monitor-enabled": false
            }"#,
        )
        .unwrap();

        assert!(!config.debug);
        assert!(!config.pressure_monitor_enabled);
    }
}
