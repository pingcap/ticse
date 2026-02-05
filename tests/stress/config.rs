// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, time::Duration};

use anyhow::Result;

/// Configuration for minimal stress test.
#[derive(Clone, Debug)]
pub struct StressConfig {
    /// Total test duration (control process).
    pub duration_secs: Duration,
    /// Number of worker threads.
    pub threads: u32,
    /// Number of keys per thread.
    pub key_range: u64,
    /// Fixed value size in bytes.
    pub value_size_bytes: usize,
    /// Number of operations between RefStore WAL syncs and pending clear.
    ///
    /// Each operation still flushes the pending file before writing TiKV.
    /// RefStore writes are buffered, then synced every N operations (per
    /// thread).
    pub ops_per_refstore_sync: u64,
    /// Minimum number of KV pairs per write batch.
    pub write_batch_min: usize,
    /// Maximum number of KV pairs per write batch.
    pub write_batch_max: usize,
    /// Minimum interval between crashes.
    pub min_blackbox_interval_secs: Duration,
    /// Maximum interval between crashes.
    pub max_blackbox_interval_secs: Duration,
    /// Base directory for all stress test data.
    ///
    /// Contains: cluster/, pending/, refstore/, test_report.txt, tikv.log
    pub base_dir: PathBuf,
    /// Initial seed for the stress test run.
    pub init_seed: Option<u64>,
    /// Workload seed passed to workers for deterministic operation sequences.
    pub workload_seed: u64,
    /// Interval between DFS GC ticks (0 = disabled).
    pub dfs_gc_interval_secs: Duration,
    /// Interval between local file GC ticks.
    pub local_file_gc_interval_secs: Duration,
    /// Age threshold for local file GC.
    pub local_file_gc_timeout_secs: Duration,
    /// DFS GC start time safe interval.
    pub dfs_gc_start_time_safe_interval_secs: Duration,
    /// DFS GC lifetime for permanently removing deleted files (None =
    /// disabled).
    pub dfs_gc_lifetime_secs: Option<Duration>,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self {
            duration_secs: Duration::from_secs(300),
            threads: 4,
            key_range: 1_000_000,
            value_size_bytes: 1024,
            ops_per_refstore_sync: 1000,
            write_batch_min: 50,
            write_batch_max: 100,
            min_blackbox_interval_secs: Duration::from_secs(5),
            max_blackbox_interval_secs: Duration::from_secs(15),
            base_dir: PathBuf::from("/tmp/stress_test"),
            init_seed: None,
            workload_seed: 0,
            dfs_gc_interval_secs: Duration::from_secs(10),
            local_file_gc_interval_secs: Duration::from_secs(10),
            local_file_gc_timeout_secs: Duration::from_secs(10),
            dfs_gc_start_time_safe_interval_secs: Duration::from_secs(10),
            dfs_gc_lifetime_secs: Some(Duration::from_secs(20)),
        }
    }
}

impl StressConfig {
    /// Directory for TiKV cluster data.
    pub fn cluster_dir(&self) -> PathBuf {
        self.base_dir.join("cluster")
    }

    /// Directory for RefStore data.
    pub fn refstore_dir(&self) -> PathBuf {
        self.base_dir.join("refstore")
    }

    /// Directory for pending operation files.
    pub fn pending_dir(&self) -> PathBuf {
        self.base_dir.join("pending")
    }

    /// Path to the test report file.
    pub fn report_path(&self) -> PathBuf {
        self.base_dir.join("test_report.txt")
    }

    pub fn blackbox_enabled(&self) -> bool {
        self.min_blackbox_interval_secs > Duration::ZERO
            || self.max_blackbox_interval_secs > Duration::ZERO
    }

    pub fn validate(&self) -> Result<()> {
        if self.threads == 0 {
            anyhow::bail!("threads must be >= 1");
        }
        if self.key_range == 0 {
            anyhow::bail!("key_range must be >= 1");
        }
        if self.value_size_bytes == 0 {
            anyhow::bail!("value_size_bytes must be >= 1");
        }
        if self.ops_per_refstore_sync == 0 {
            anyhow::bail!("ops_per_refstore_sync must be >= 1");
        }
        if self.write_batch_min == 0 || self.write_batch_max == 0 {
            anyhow::bail!("write_batch_min and write_batch_max must be >= 1");
        }
        if self.write_batch_min > self.write_batch_max {
            anyhow::bail!(
                "write_batch_min must be <= write_batch_max: min={}, max={}",
                self.write_batch_min,
                self.write_batch_max
            );
        }
        if self.min_blackbox_interval_secs > self.max_blackbox_interval_secs {
            anyhow::bail!(
                "min_blackbox_interval_secs must be <= max_blackbox_interval_secs: min={:?}, max={:?}",
                self.min_blackbox_interval_secs,
                self.max_blackbox_interval_secs
            );
        }
        // When blackbox is enabled, enforce minimum intervals to ensure
        // cluster has time to initialize and create at least one region.
        const MIN_CRASH_INTERVAL_SECS: u64 = 3;
        if self.blackbox_enabled() {
            if self.min_blackbox_interval_secs < Duration::from_secs(MIN_CRASH_INTERVAL_SECS) {
                anyhow::bail!(
                    "min_blackbox_interval_secs must be >= {}s when blackbox is enabled: {:?}",
                    MIN_CRASH_INTERVAL_SECS,
                    self.min_blackbox_interval_secs
                );
            }
            if self.duration_secs < Duration::from_secs(MIN_CRASH_INTERVAL_SECS) {
                anyhow::bail!(
                    "duration_secs must be >= {}s when blackbox is enabled: {:?}",
                    MIN_CRASH_INTERVAL_SECS,
                    self.duration_secs
                );
            }
        }
        if self.local_file_gc_interval_secs.is_zero() {
            anyhow::bail!("local_file_gc_interval_secs must be > 0");
        }
        if self.local_file_gc_timeout_secs.is_zero() {
            anyhow::bail!("local_file_gc_timeout_secs must be > 0");
        }
        if self.local_file_gc_timeout_secs < self.local_file_gc_interval_secs {
            anyhow::bail!(
                "local_file_gc_timeout_secs must be >= local_file_gc_interval_secs: timeout={:?}, interval={:?}",
                self.local_file_gc_timeout_secs,
                self.local_file_gc_interval_secs
            );
        }
        if self.dfs_gc_start_time_safe_interval_secs.is_zero() {
            anyhow::bail!("dfs_gc_start_time_safe_interval_secs must be > 0");
        }
        if let Some(lifetime) = self.dfs_gc_lifetime_secs {
            if lifetime.is_zero() {
                anyhow::bail!("dfs_gc_lifetime_secs must be > 0 when set");
            }
        }
        Ok(())
    }

    /// Parse config from command line arguments.
    ///
    /// Accepts `--key=value` format after `--` separator.
    pub fn from_args() -> Self {
        let args = stress_args_from_cmdline();
        let mut config = Self::default();

        for arg in &args {
            // Skip flags handled by the test harness, not by config.
            if arg == "nocapture" {
                continue;
            }
            // Handle boolean flags without values
            if arg == "no-fault" || arg == "no_fault" {
                config.min_blackbox_interval_secs = Duration::ZERO;
                config.max_blackbox_interval_secs = Duration::ZERO;
                continue;
            }
            if let Some((key, value)) = arg.split_once('=') {
                match key {
                    "duration" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.duration_secs = Duration::from_secs(secs);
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
                            config.value_size_bytes = n;
                        }
                    }
                    "ops_per_refstore_sync" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.ops_per_refstore_sync = n;
                        }
                    }
                    "write_batch_min" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.write_batch_min = n;
                        }
                    }
                    "write_batch_max" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.write_batch_max = n;
                        }
                    }
                    "min_blackbox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_blackbox_interval_secs = Duration::from_secs(secs);
                        }
                    }
                    "max_blackbox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.max_blackbox_interval_secs = Duration::from_secs(secs);
                        }
                    }
                    "base_dir" => {
                        config.base_dir = PathBuf::from(value);
                    }
                    "init_seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.init_seed = Some(s);
                        }
                    }
                    // Internal: passed from control to worker, not user-facing.
                    "workload_seed" => {
                        if std::env::var("STRESS_WORKER").is_err() {
                            panic!(
                                "--workload_seed is an internal argument, do not pass it directly"
                            );
                        }
                        if let Ok(s) = value.parse::<u64>() {
                            config.workload_seed = s;
                        }
                    }
                    "dfs_gc_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.dfs_gc_interval_secs = Duration::from_secs(secs);
                        }
                    }
                    "local_file_gc_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.local_file_gc_interval_secs = Duration::from_secs(secs);
                        }
                    }
                    "local_file_gc_timeout" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.local_file_gc_timeout_secs = Duration::from_secs(secs);
                        }
                    }
                    "dfs_gc_start_time_safe_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.dfs_gc_start_time_safe_interval_secs = Duration::from_secs(secs);
                        }
                    }
                    "dfs_gc_lifetime" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.dfs_gc_lifetime_secs =
                                (secs > 0).then(|| Duration::from_secs(secs));
                        }
                    }
                    _ => {
                        panic!("unknown stress test argument: --{}={}", key, value);
                    }
                }
            } else {
                panic!("unknown stress test flag: --{}", arg);
            }
        }

        config
    }

    // NOTE: Reproduction command is logged by the control process entry.
}

fn normalize_arg(arg: &str) -> String {
    arg.strip_prefix("--").unwrap_or(arg).to_string()
}

/// Collect stress test arguments from command line.
///
/// With `harness = false`, args are passed directly to the binary.
/// Accepts `--key=value` format and boolean flags like `--no-fault`.
pub fn stress_args_from_cmdline() -> Vec<String> {
    let args: Vec<String> = std::env::args().collect();

    args.iter()
        .skip(1)
        .filter(|a| a.starts_with("--"))
        .map(|a| normalize_arg(a))
        .collect()
}
