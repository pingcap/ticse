// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use tikv_util::warn;

/// CPU throttle configuration
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct CpuThrottleConfig {
    /// Whether CPU throttling is enabled
    pub enabled: bool,

    /// Global CPU quota in millicores (1000 millicores = 1 CPU core)
    /// 0 means no limit
    pub global_cpu_millicores: u64,

    /// Keyspace CPU quotas in format "keyspace_id:millicores,..."
    /// Example: "1:1000,2:2000,3:500" means keyspace 1 gets 1 core, keyspace 2 gets 2 cores, etc.
    pub keyspace_cpu_quotas: String,

    /// Estimated CPU time per request in microseconds
    /// Used as the initial token allocation for each request
    pub estimated_cpu_per_request_us: u64,

    /// Token refill interval in milliseconds
    pub refill_interval_ms: u64,

    /// Enable dynamic refill rate adjustment based on CPU watermarks
    pub enable_dynamic_adjustment: bool,

    /// High watermark threshold for CPU usage (0.0 - 1.0)
    /// When CPU usage exceeds this threshold, refill rate will be reduced
    pub high_watermark: f64,

    /// Low watermark threshold for CPU usage (0.0 - 1.0)
    /// When CPU usage falls below this threshold, refill rate will be restored
    pub low_watermark: f64,

    /// Enable fair allocation mechanism
    /// When enabled and global CPU exceeds fair_allocation_threshold,
    /// remaining CPU will be allocated proportionally based on keyspace quotas
    pub enable_fair_allocation: bool,

    /// Fair allocation threshold (0.0 - 1.0)
    /// Fair allocation kicks in when global CPU usage exceeds this threshold
    pub fair_allocation_threshold: f64,

    /// Enable burst capability
    /// When enabled, keyspaces can exceed their quota if global CPU has spare capacity
    pub enable_burst: bool,

    /// Burst threshold (0.0 - 1.0)
    /// Burst is allowed when global CPU usage is below this threshold
    pub burst_threshold: f64,

    /// Smoothing factor for token allocation adjustment (0.0 - 1.0)
    /// Higher values mean more aggressive smoothing
    pub smoothing_factor: f64,

    /// Enable runtime CPU token management
    /// When enabled, tokens will be dynamically allocated during request execution
    pub enable_runtime_token_management: bool,

    /// Runtime check interval in microseconds
    /// How often to check CPU consumption and allocate additional tokens
    pub runtime_check_interval_us: u64,

    /// Additional allocation threshold (0.0 - 1.0)
    /// Allocate more tokens when used CPU exceeds this fraction of allocated tokens
    /// Example: if 0.5, allocate more when using 50% of current allocation
    pub additional_allocation_threshold: f64,

    /// Additional CPU tokens to allocate per allocation in microseconds
    /// Must satisfy: per_allocation_us >= runtime_check_interval_us * 2
    /// This constraint ensures tokens are allocated faster than they can be consumed
    pub per_allocation_us: u64,
}

impl Default for CpuThrottleConfig {
    fn default() -> Self {
        CpuThrottleConfig {
            enabled: false,
            global_cpu_millicores: 0,
            keyspace_cpu_quotas: String::new(),
            estimated_cpu_per_request_us: 1000, // 1ms
            refill_interval_ms: 100,
            enable_dynamic_adjustment: true,
            high_watermark: 0.8,
            low_watermark: 0.5,
            enable_fair_allocation: true,
            fair_allocation_threshold: 0.7,
            enable_burst: true,
            burst_threshold: 0.9,
            smoothing_factor: 0.5,
            enable_runtime_token_management: true,
            runtime_check_interval_us: 2000, // 2ms
            additional_allocation_threshold: 0.5, // Allocate more when 50% used
            per_allocation_us: 4000, // 4ms (satisfies per_allocation >= check_interval * 2)
        }
    }
}

impl CpuThrottleConfig {
    /// Convert millicores to microseconds per refill interval
    ///
    /// # Arguments
    /// * `millicores` - CPU quota in millicores
    /// * `refill_interval_ms` - Refill interval in milliseconds
    ///
    /// # Returns
    /// CPU quota in microseconds per refill interval
    ///
    /// # Formula
    /// 1 core = 1000 millicores
    /// 1 core running for 100ms = 100,000 microseconds
    /// So: quota_us = (millicores / 1000) * (refill_interval_ms * 1000)
    pub fn millicores_to_us_per_interval(millicores: u64, refill_interval_ms: u64) -> u64 {
        if millicores == 0 {
            return u64::MAX; // No limit
        }
        (millicores * refill_interval_ms * 1000) / 1000
    }

    /// Parse keyspace CPU quotas from string format
    ///
    /// # Arguments
    /// * `quotas_str` - Quota string in format "keyspace_id:millicores,..."
    /// * `refill_interval_ms` - Refill interval in milliseconds
    ///
    /// # Returns
    /// HashMap of keyspace_id -> quota in microseconds per refill interval
    ///
    /// # Example
    /// ```
    /// let quotas = CpuThrottleConfig::parse_keyspace_quotas("1:1000,2:2000", 100);
    /// assert_eq!(quotas.get(&1), Some(&100000)); // 1 core * 100ms = 100000us
    /// assert_eq!(quotas.get(&2), Some(&200000)); // 2 cores * 100ms = 200000us
    /// ```
    pub fn parse_keyspace_quotas(
        quotas_str: &str,
        refill_interval_ms: u64,
    ) -> HashMap<u32, u64> {
        let mut quotas = HashMap::new();

        if quotas_str.is_empty() {
            return quotas;
        }

        for entry in quotas_str.split(',') {
            let parts: Vec<&str> = entry.trim().split(':').collect();
            if parts.len() != 2 {
                warn!(
                    "Invalid keyspace quota format: {}. Expected 'keyspace_id:millicores'",
                    entry
                );
                continue;
            }

            match (parts[0].parse::<u32>(), parts[1].parse::<u64>()) {
                (Ok(keyspace_id), Ok(millicores)) => {
                    let quota_us = Self::millicores_to_us_per_interval(
                        millicores,
                        refill_interval_ms,
                    );
                    quotas.insert(keyspace_id, quota_us);
                }
                _ => {
                    warn!(
                        "Failed to parse keyspace quota: {}. Expected numeric values",
                        entry
                    );
                }
            }
        }

        quotas
    }

    /// Get global CPU quota in microseconds per refill interval
    pub fn global_cpu_us(&self) -> u64 {
        Self::millicores_to_us_per_interval(self.global_cpu_millicores, self.refill_interval_ms)
    }

    /// Get keyspace CPU quotas in microseconds per refill interval
    pub fn keyspace_cpu_us(&self) -> HashMap<u32, u64> {
        Self::parse_keyspace_quotas(&self.keyspace_cpu_quotas, self.refill_interval_ms)
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<(), String> {
        if self.high_watermark <= self.low_watermark {
            return Err(format!(
                "high_watermark ({}) must be greater than low_watermark ({})",
                self.high_watermark, self.low_watermark
            ));
        }

        if self.high_watermark > 1.0 || self.low_watermark < 0.0 {
            return Err(format!(
                "Watermarks must be in range [0.0, 1.0], got high={}, low={}",
                self.high_watermark, self.low_watermark
            ));
        }

        if self.fair_allocation_threshold > 1.0 || self.fair_allocation_threshold < 0.0 {
            return Err(format!(
                "fair_allocation_threshold must be in range [0.0, 1.0], got {}",
                self.fair_allocation_threshold
            ));
        }

        if self.burst_threshold > 1.0 || self.burst_threshold < 0.0 {
            return Err(format!(
                "burst_threshold must be in range [0.0, 1.0], got {}",
                self.burst_threshold
            ));
        }

        if self.smoothing_factor > 1.0 || self.smoothing_factor < 0.0 {
            return Err(format!(
                "smoothing_factor must be in range [0.0, 1.0], got {}",
                self.smoothing_factor
            ));
        }

        if self.refill_interval_ms == 0 {
            return Err("refill_interval_ms must be greater than 0".to_string());
        }

        // Validate runtime token management parameters
        if self.enable_runtime_token_management {
            if self.runtime_check_interval_us == 0 {
                return Err("runtime_check_interval_us must be greater than 0".to_string());
            }

            if self.additional_allocation_threshold > 1.0 || self.additional_allocation_threshold < 0.0 {
                return Err(format!(
                    "additional_allocation_threshold must be in range [0.0, 1.0], got {}",
                    self.additional_allocation_threshold
                ));
            }

            if self.per_allocation_us == 0 {
                return Err("per_allocation_us must be greater than 0".to_string());
            }

            // Constraint: per_allocation_us >= runtime_check_interval_us * 2
            // This ensures we allocate tokens faster than they can be consumed
            if self.per_allocation_us < self.runtime_check_interval_us * 2 {
                return Err(format!(
                    "per_allocation_us ({}) must be >= runtime_check_interval_us * 2 ({})",
                    self.per_allocation_us,
                    self.runtime_check_interval_us * 2
                ));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_millicores_to_us_conversion() {
        // 1 core = 1000 millicores
        // 1 core for 100ms = 100,000 microseconds
        assert_eq!(
            CpuThrottleConfig::millicores_to_us_per_interval(1000, 100),
            100_000
        );

        // 2 cores for 100ms = 200,000 microseconds
        assert_eq!(
            CpuThrottleConfig::millicores_to_us_per_interval(2000, 100),
            200_000
        );

        // 0.5 cores (500 millicores) for 100ms = 50,000 microseconds
        assert_eq!(
            CpuThrottleConfig::millicores_to_us_per_interval(500, 100),
            50_000
        );

        // 0 millicores = no limit (u64::MAX)
        assert_eq!(
            CpuThrottleConfig::millicores_to_us_per_interval(0, 100),
            u64::MAX
        );
    }

    #[test]
    fn test_parse_keyspace_quotas() {
        let quotas = CpuThrottleConfig::parse_keyspace_quotas("1:1000,2:2000,3:500", 100);

        assert_eq!(quotas.len(), 3);
        assert_eq!(quotas.get(&1), Some(&100_000)); // 1 core
        assert_eq!(quotas.get(&2), Some(&200_000)); // 2 cores
        assert_eq!(quotas.get(&3), Some(&50_000)); // 0.5 cores
    }

    #[test]
    fn test_parse_keyspace_quotas_empty() {
        let quotas = CpuThrottleConfig::parse_keyspace_quotas("", 100);
        assert_eq!(quotas.len(), 0);
    }

    #[test]
    fn test_parse_keyspace_quotas_invalid() {
        // Invalid format should be skipped
        let quotas = CpuThrottleConfig::parse_keyspace_quotas("1:1000,invalid,2:2000", 100);
        assert_eq!(quotas.len(), 2);
        assert_eq!(quotas.get(&1), Some(&100_000));
        assert_eq!(quotas.get(&2), Some(&200_000));
    }

    #[test]
    fn test_config_global_cpu_us() {
        let mut config = CpuThrottleConfig::default();
        config.global_cpu_millicores = 4000; // 4 cores
        config.refill_interval_ms = 100;

        assert_eq!(config.global_cpu_us(), 400_000); // 4 cores * 100ms
    }

    #[test]
    fn test_config_keyspace_cpu_us() {
        let mut config = CpuThrottleConfig::default();
        config.keyspace_cpu_quotas = "1:1000,2:2000".to_string();
        config.refill_interval_ms = 100;

        let quotas = config.keyspace_cpu_us();
        assert_eq!(quotas.len(), 2);
        assert_eq!(quotas.get(&1), Some(&100_000));
        assert_eq!(quotas.get(&2), Some(&200_000));
    }

    #[test]
    fn test_config_validation() {
        let mut config = CpuThrottleConfig::default();

        // Valid config should pass
        assert!(config.validate().is_ok());

        // Invalid watermarks
        config.high_watermark = 0.5;
        config.low_watermark = 0.8;
        assert!(config.validate().is_err());

        config = CpuThrottleConfig::default();
        config.high_watermark = 1.5;
        assert!(config.validate().is_err());

        config = CpuThrottleConfig::default();
        config.fair_allocation_threshold = 1.5;
        assert!(config.validate().is_err());

        config = CpuThrottleConfig::default();
        config.burst_threshold = -0.1;
        assert!(config.validate().is_err());

        config = CpuThrottleConfig::default();
        config.refill_interval_ms = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_config_default() {
        let config = CpuThrottleConfig::default();

        assert!(!config.enabled);
        assert_eq!(config.global_cpu_millicores, 0);
        assert_eq!(config.estimated_cpu_per_request_us, 1000);
        assert_eq!(config.refill_interval_ms, 100);
        assert!(config.enable_dynamic_adjustment);
        assert_eq!(config.high_watermark, 0.8);
        assert_eq!(config.low_watermark, 0.5);
        assert!(config.enable_fair_allocation);
        assert_eq!(config.fair_allocation_threshold, 0.7);
        assert!(config.enable_burst);
        assert_eq!(config.burst_threshold, 0.9);
        assert!(config.enable_runtime_token_management);
        assert_eq!(config.runtime_check_interval_us, 2000);
        assert_eq!(config.additional_allocation_threshold, 0.5);
        assert_eq!(config.per_allocation_us, 4000);
    }

    #[test]
    fn test_runtime_token_management_validation() {
        let mut config = CpuThrottleConfig::default();

        // Default config should be valid
        assert!(config.validate().is_ok());

        // Invalid runtime_check_interval_us
        config.runtime_check_interval_us = 0;
        assert!(config.validate().is_err());

        // Invalid additional_allocation_threshold
        config = CpuThrottleConfig::default();
        config.additional_allocation_threshold = 1.5;
        assert!(config.validate().is_err());

        // Invalid per_allocation_us (too small)
        config = CpuThrottleConfig::default();
        config.per_allocation_us = 2000; // Less than runtime_check_interval_us * 2
        assert!(config.validate().is_err());

        // Valid constraint: per_allocation_us >= runtime_check_interval_us * 2
        config = CpuThrottleConfig::default();
        config.runtime_check_interval_us = 1000;
        config.per_allocation_us = 2000;
        assert!(config.validate().is_ok());

        // Disabled runtime token management should skip validation
        config = CpuThrottleConfig::default();
        config.enable_runtime_token_management = false;
        config.per_allocation_us = 100; // Would fail if enabled
        assert!(config.validate().is_ok());
    }
}
