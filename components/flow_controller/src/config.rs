// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error, sync::Arc};

use online_config::{ConfigChange, OnlineConfig};
use serde_derive::{Deserialize, Serialize};
use tikv_util::info;

use crate::{Event, Publisher, SeverityThreshold};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    pub enabled: bool,
    pub dry_run: bool,
    pub debug: bool,
    pub window_secs: u64,
    pub stats_interval_secs: u64,
    pub limiter_timeout_secs: u64,
    pub limiter_stats_secs: u64,
    pub smoothing_factor: f64,
    pub active_quota_ratio: f64,
    pub min_quota_ratio: f64,
    pub severity_threshold_stressed: f64,
    pub severity_threshold_critical: f64,
    pub severity_threshold_exhausted: f64,
    pub whitelist_keyspace_ids: String,
    pub ignore_keyspace_ids: String,
    pub max_read_cpu_ratio: f64,
    pub max_read_bytes_per_second: u64,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            enabled: false,
            dry_run: false,
            debug: false,
            window_secs: 60,
            stats_interval_secs: 1,
            limiter_timeout_secs: 180,
            limiter_stats_secs: 1,
            smoothing_factor: 0.5,
            active_quota_ratio: 0.8,
            min_quota_ratio: 0.01,
            severity_threshold_stressed: SeverityThreshold::default().stressed,
            severity_threshold_critical: SeverityThreshold::default().critical,
            severity_threshold_exhausted: SeverityThreshold::default().exhausted,
            whitelist_keyspace_ids: "[]".to_string(),
            ignore_keyspace_ids: "[]".to_string(),
            max_read_cpu_ratio: 0.3,
            max_read_bytes_per_second: 1024 * 1024 * 128,
        }
    }
}

impl Config {
    /// Check whether the configuration is legal.
    pub fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.window_secs < 1 {
            return Err("window-secs cannot be 0".into());
        }
        if self.stats_interval_secs < 1 {
            return Err("stats-interval-secs cannot be 0".into());
        }
        if self.limiter_timeout_secs < 1 {
            return Err("limiter-timeout-secs cannot be 0".into());
        }
        if self.smoothing_factor <= 0.0 {
            return Err("smoothing-factor cannot be less than or equal to 0".into());
        }
        if self.severity_threshold_stressed <= 0.0 {
            return Err("severity-threshold-stressed cannot be less than or equal to 0".into());
        }
        if self.severity_threshold_critical <= self.severity_threshold_stressed {
            return Err("severity-threshold-critical cannot be less than or equal to severity-threshold-stressed".into());
        }
        if self.severity_threshold_exhausted <= self.severity_threshold_critical {
            return Err("severity-threshold-exhausted cannot be less than or equal to severity-threshold-critical".into());
        }
        if self.active_quota_ratio <= 0.0 {
            return Err("active-quota-ratio cannot be less than or equal to 0".into());
        }
        if self.max_read_cpu_ratio <= 0.0 {
            return Err("max-read-cpu-ratio cannot be less than or equal to 0".into());
        }
        if self.max_read_bytes_per_second < 1 {
            return Err("max-read-bytes-per-second cannot be 0".into());
        }
        Ok(())
    }
}

pub struct ConfigManager {
    pub event_publisher: Arc<dyn Publisher>,
    current_config: Config,
}

impl ConfigManager {
    pub fn new(event_publisher: Arc<dyn Publisher>, config: Config) -> Self {
        info!("new config manager for flow control {:?}", config);
        Self {
            event_publisher,
            current_config: config,
        }
    }
}

impl online_config::ConfigManager for ConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> online_config::Result<()> {
        info!("flow control config change {:?}", change);
        let mut new_config = self.current_config.clone();
        new_config.update(change)?;
        new_config.validate()?;
        self.event_publisher
            .publish(Event::UpdateConfig(new_config.clone()));
        self.current_config = new_config;
        Ok(())
    }
}
