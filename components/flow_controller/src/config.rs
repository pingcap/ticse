// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{error::Error, sync::Arc};

use online_config::{ConfigChange, OnlineConfig};
use serde_derive::{Deserialize, Serialize};

use crate::{Event, Publisher};

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    pub enabled: bool,
    pub dry_run: bool,
    pub window_secs: u64,
    pub stats_interval_secs: u64,
    pub limiter_timeout_secs: u64,
    pub smoothing_factor: f64,
    pub active_quota_ratio: f64,
    pub whitelist_keyspace_ids: String,
    pub max_read_cpu_ratio: f64,
    pub max_read_bytes_per_second: u64,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            enabled: false,
            dry_run: false,
            window_secs: 60,
            stats_interval_secs: 1,
            limiter_timeout_secs: 180,
            smoothing_factor: 0.9,
            active_quota_ratio: 0.8,
            whitelist_keyspace_ids: "[]".to_string(),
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
        Self {
            event_publisher,
            current_config: config,
        }
    }
}

impl online_config::ConfigManager for ConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> online_config::Result<()> {
        let mut new_config = self.current_config.clone();
        new_config.update(change)?;
        new_config.validate()?;
        self.event_publisher
            .publish(Event::UpdateConfig(new_config));
        Ok(())
    }
}
