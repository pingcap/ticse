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

    /// Number of operations before syncing RefStore and clearing pending files.
    ///
    /// After this many operations, batch sync RefStore WAL and clear all
    /// pending files. Set to 1 to sync after every operation (for
    /// performance comparison). Note: Each operation already syncs to TiKV
    /// and pending file individually.
    pub ops_per_refstore_sync: u64,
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
            ops_per_refstore_sync: 100,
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

        if let Ok(val) = std::env::var("STRESS_OPS_PER_REFSTORE_SYNC") {
            if let Ok(ops) = val.parse::<u64>() {
                config.ops_per_refstore_sync = ops;
            }
        }

        config
    }

    /// Parse config from command line arguments.
    ///
    /// Uses `key=value` format to avoid conflicts with libtest's argument
    /// parser.
    ///
    /// Supported arguments (after `--`):
    /// - `duration=<secs>`: Total test duration (default: 30)
    /// - `crash_interval=<secs>`: Crash interval in seconds (default: 5-10)
    /// - `threads=<n>`: Number of worker threads (default: 2)
    /// - `key_range=<n>`: Key range per thread (default: 100000)
    /// - `value_size=<n>`: Value size in bytes (default: 256)
    /// - `ops_per_refstore_sync=<n>`: Ops before refstore sync (default: 100,
    ///   set to 1 for per-op)
    ///
    /// Example:
    /// ```sh
    /// cargo test -p tests --test stress test_stress -- duration=600 ops_per_refstore_sync=100
    /// ```
    pub fn from_args() -> Self {
        let mut config = Self {
            duration: Duration::from_secs(30),
            threads: 2,
            key_range: 100_000,
            value_size: 256,
            min_crash_interval: Duration::from_secs(5),
            max_crash_interval: Duration::from_secs(10),
            data_dir: std::env::temp_dir().join("stress_test_data"),
            refstore_path: std::env::temp_dir().join("stress_test_refstore"),
            pending_dir: std::env::temp_dir().join("stress_test_pending"),
            ops_per_refstore_sync: 100,
        };

        for arg in std::env::args() {
            if let Some((key, value)) = arg.split_once('=') {
                match key {
                    "duration" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.duration = Duration::from_secs(secs);
                        }
                    }
                    "crash_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_crash_interval = Duration::from_secs(secs.saturating_sub(5));
                            config.max_crash_interval = Duration::from_secs(secs.saturating_add(5));
                        }
                    }
                    "threads" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.threads = n;
                        }
                    }
                    "key_range" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.key_range = n;
                        }
                    }
                    "value_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.value_size = n;
                        }
                    }
                    "ops_per_refstore_sync" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.ops_per_refstore_sync = n;
                        }
                    }
                    _ => {}
                }
            }
        }

        config
    }
}
