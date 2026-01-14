// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, time::Duration};

/// Configuration for stress test.
#[derive(Clone)]
pub struct StressConfig {
    /// Total test duration.
    pub duration: Duration,

    /// Number of worker threads.
    pub threads: u32,

    /// Number of keys per thread.
    pub key_range: u64,

    /// Value size in bytes.
    pub value_size: usize,

    /// Minimum interval between crashes.
    pub min_crash_interval: Duration,

    /// Maximum interval between crashes.
    pub max_crash_interval: Duration,

    /// Directory for cluster data.
    pub data_dir: PathBuf,

    /// Directory for RefStore data.
    pub refstore_path: PathBuf,

    /// Directory for pending operation files.
    pub pending_dir: PathBuf,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(90),
            threads: 4,
            key_range: 100_000,
            value_size: 1024,
            min_crash_interval: Duration::from_secs(5),
            max_crash_interval: Duration::from_secs(15),
            data_dir: PathBuf::from("/tmp/stress_test_data"),
            refstore_path: PathBuf::from("/tmp/stress_test_refstore"),
            pending_dir: PathBuf::from("/tmp/stress_test_pending"),
        }
    }
}

impl StressConfig {
    /// Parse config from environment variables (used by worker subprocess).
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(val) = std::env::var("STRESS_DURATION") {
            if let Ok(secs) = val.parse::<u64>() {
                config.duration = Duration::from_secs(secs);
            }
        }

        if let Ok(val) = std::env::var("STRESS_THREADS") {
            if let Ok(threads) = val.parse::<u32>() {
                config.threads = threads;
            }
        }

        if let Ok(val) = std::env::var("STRESS_KEY_RANGE") {
            if let Ok(range) = val.parse::<u64>() {
                config.key_range = range;
            }
        }

        if let Ok(val) = std::env::var("STRESS_VALUE_SIZE") {
            if let Ok(size) = val.parse::<usize>() {
                config.value_size = size;
            }
        }

        if let Ok(val) = std::env::var("STRESS_MIN_CRASH_INTERVAL") {
            if let Ok(secs) = val.parse::<u64>() {
                config.min_crash_interval = Duration::from_secs(secs);
            }
        }

        if let Ok(val) = std::env::var("STRESS_MAX_CRASH_INTERVAL") {
            if let Ok(secs) = val.parse::<u64>() {
                config.max_crash_interval = Duration::from_secs(secs);
            }
        }

        if let Ok(val) = std::env::var("STRESS_DATA_DIR") {
            config.data_dir = PathBuf::from(val);
        }

        if let Ok(val) = std::env::var("STRESS_REFSTORE_PATH") {
            config.refstore_path = PathBuf::from(val);
        }

        if let Ok(val) = std::env::var("STRESS_PENDING_DIR") {
            config.pending_dir = PathBuf::from(val);
        }

        config
    }

    /// Create config for short test (CI).
    pub fn short_test() -> Self {
        Self {
            duration: Duration::from_secs(30),
            threads: 2,
            key_range: 100_000,
            value_size: 256,
            min_crash_interval: Duration::from_secs(5),
            max_crash_interval: Duration::from_secs(10),
            data_dir: std::env::temp_dir().join("stress_test_data"),
            refstore_path: std::env::temp_dir().join("stress_test_refstore"),
            pending_dir: std::env::temp_dir().join("stress_test_pending"),
        }
    }
}
