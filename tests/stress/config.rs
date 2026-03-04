// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, time::Duration};

use anyhow::Result;

/// Configuration for minimal stress test.
#[derive(Clone, Debug)]
pub struct StressConfig {
    /// Total test duration (control process).
    pub duration: Duration,
    /// Number of worker threads.
    pub threads: u32,
    /// Number of keys per thread.
    pub key_range: u64,
    /// Fixed value size in bytes.
    pub value_size: usize,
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
    pub min_blackbox_interval: Duration,
    /// Maximum interval between crashes.
    pub max_blackbox_interval: Duration,
    /// Base directory for all stress test data.
    ///
    /// Contains: cluster/, pending/, refstore/, test_report.txt, tikv.log
    pub base_dir: PathBuf,
    /// Initial seed for the stress test run.
    pub init_seed: Option<u64>,
    /// Workload seed passed to workers for deterministic operation sequences.
    pub workload_seed: u64,
    /// Interval between DFS GC ticks (0 = disabled).
    pub dfs_gc_interval: Duration,
    /// Interval between local file GC ticks.
    pub local_file_gc_interval: Duration,
    /// Age threshold for local file GC.
    pub local_file_gc_timeout: Duration,
    /// DFS GC start time safe interval.
    pub dfs_gc_start_time_safe_interval: Duration,
    /// DFS GC lifetime for permanently removing deleted files (None =
    /// disabled).
    pub dfs_gc_lifetime: Option<Duration>,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(300),
            threads: 4,
            key_range: 1_000_000,
            value_size: 1024,
            ops_per_refstore_sync: 1000,
            write_batch_min: 50,
            write_batch_max: 100,
            min_blackbox_interval: Duration::from_secs(5),
            max_blackbox_interval: Duration::from_secs(15),
            base_dir: PathBuf::from("/tmp/stress_test"),
            init_seed: None,
            workload_seed: 0,
            dfs_gc_interval: Duration::from_secs(10),
            local_file_gc_interval: Duration::from_secs(10),
            local_file_gc_timeout: Duration::from_secs(10),
            dfs_gc_start_time_safe_interval: Duration::from_secs(10),
            dfs_gc_lifetime: Some(Duration::from_secs(20)),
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
        self.min_blackbox_interval > Duration::ZERO || self.max_blackbox_interval > Duration::ZERO
    }

    /// Auto-adjust blackbox intervals to fit within duration.
    /// Blackbox needs duration > MIN_BLACKBOX_DURATION_SECS to allow at
    /// least one crash cycle. When duration is long enough but intervals
    /// exceed it, clamp them down.
    pub fn auto_adjust_blackbox(&mut self) {
        if !self.blackbox_enabled() {
            return;
        }
        // Blackbox requires min_blackbox_interval >= 3s and
        // max_blackbox_interval < duration, so duration must be > 3s.
        const MIN_BLACKBOX_DURATION_SECS: u64 = 4;
        if self.duration < Duration::from_secs(MIN_BLACKBOX_DURATION_SECS) {
            eprintln!(
                "warning: duration {}s too short for blackbox (need >= {}s), disabling blackbox",
                self.duration.as_secs(),
                MIN_BLACKBOX_DURATION_SECS
            );
            self.min_blackbox_interval = Duration::ZERO;
            self.max_blackbox_interval = Duration::ZERO;
            return;
        }
        // Clamp max to fit within duration.
        let max_allowed = self.duration - Duration::from_secs(1);
        if self.max_blackbox_interval > max_allowed {
            eprintln!(
                "warning: clamping max_blackbox_interval from {}s to {}s (must be < duration {}s)",
                self.max_blackbox_interval.as_secs(),
                max_allowed.as_secs(),
                self.duration.as_secs()
            );
            self.max_blackbox_interval = max_allowed;
        }
        // Clamp min to not exceed max.
        if self.min_blackbox_interval > self.max_blackbox_interval {
            self.min_blackbox_interval = self.max_blackbox_interval;
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.threads == 0 {
            anyhow::bail!("threads must be >= 1");
        }
        if self.key_range == 0 {
            anyhow::bail!("key_range must be >= 1");
        }
        if self.value_size == 0 {
            anyhow::bail!("value_size must be >= 1");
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
        if self.min_blackbox_interval > self.max_blackbox_interval {
            anyhow::bail!(
                "min_blackbox_interval must be <= max_blackbox_interval: min={:?}, max={:?}",
                self.min_blackbox_interval,
                self.max_blackbox_interval
            );
        }
        // When blackbox is enabled, enforce minimum intervals to ensure
        // cluster has time to initialize and create at least one region.
        // Blackbox requires duration > MIN_CRASH_INTERVAL_SECS because
        // max_blackbox_interval must be >= min (>= MIN_CRASH_INTERVAL_SECS)
        // and max_blackbox_interval must be < duration.
        const MIN_CRASH_INTERVAL_SECS: u64 = 3;
        if self.blackbox_enabled() {
            if self.min_blackbox_interval < Duration::from_secs(MIN_CRASH_INTERVAL_SECS) {
                anyhow::bail!(
                    "min_blackbox_interval must be >= {}s when blackbox is enabled: {:?}",
                    MIN_CRASH_INTERVAL_SECS,
                    self.min_blackbox_interval
                );
            }
            if self.duration < Duration::from_secs(MIN_CRASH_INTERVAL_SECS) {
                anyhow::bail!(
                    "duration must be >= {}s when blackbox is enabled: {:?}",
                    MIN_CRASH_INTERVAL_SECS,
                    self.duration
                );
            }
            if self.max_blackbox_interval >= self.duration {
                anyhow::bail!(
                    "max_blackbox_interval must be < duration when blackbox is enabled: max={:?}, duration={:?}",
                    self.max_blackbox_interval,
                    self.duration
                );
            }
        }
        if self.local_file_gc_interval.is_zero() {
            anyhow::bail!("local_file_gc_interval must be > 0");
        }
        if self.local_file_gc_timeout.is_zero() {
            anyhow::bail!("local_file_gc_timeout must be > 0");
        }
        if self.local_file_gc_timeout < self.local_file_gc_interval {
            anyhow::bail!(
                "local_file_gc_timeout must be >= local_file_gc_interval: timeout={:?}, interval={:?}",
                self.local_file_gc_timeout,
                self.local_file_gc_interval
            );
        }
        if self.dfs_gc_start_time_safe_interval.is_zero() {
            anyhow::bail!("dfs_gc_start_time_safe_interval must be > 0");
        }
        if let Some(lifetime) = self.dfs_gc_lifetime {
            if lifetime.is_zero() {
                anyhow::bail!("dfs_gc_lifetime must be > 0 when set");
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
                config.min_blackbox_interval = Duration::ZERO;
                config.max_blackbox_interval = Duration::ZERO;
                continue;
            }
            if let Some((key, value)) = arg.split_once('=') {
                let parse_u64 = |v: &str, name: &str| -> u64 {
                    v.parse::<u64>()
                        .unwrap_or_else(|_| panic!("invalid value for --{}: {}", name, v))
                };
                let parse_u32 = |v: &str, name: &str| -> u32 {
                    v.parse::<u32>()
                        .unwrap_or_else(|_| panic!("invalid value for --{}: {}", name, v))
                };
                let parse_usize = |v: &str, name: &str| -> usize {
                    v.parse::<usize>()
                        .unwrap_or_else(|_| panic!("invalid value for --{}: {}", name, v))
                };
                match key {
                    "duration" => {
                        config.duration = Duration::from_secs(parse_u64(value, key));
                    }
                    "threads" => {
                        config.threads = parse_u32(value, key);
                    }
                    "key_range" => {
                        config.key_range = parse_u64(value, key);
                    }
                    "value_size" => {
                        config.value_size = parse_usize(value, key);
                    }
                    "ops_per_refstore_sync" => {
                        config.ops_per_refstore_sync = parse_u64(value, key);
                    }
                    "write_batch_min" => {
                        config.write_batch_min = parse_usize(value, key);
                    }
                    "write_batch_max" => {
                        config.write_batch_max = parse_usize(value, key);
                    }
                    "min_blackbox_interval" => {
                        config.min_blackbox_interval = Duration::from_secs(parse_u64(value, key));
                    }
                    "max_blackbox_interval" => {
                        config.max_blackbox_interval = Duration::from_secs(parse_u64(value, key));
                    }
                    "base_dir" => {
                        config.base_dir = PathBuf::from(value);
                    }
                    "init_seed" => {
                        config.init_seed = Some(parse_u64(value, key));
                    }
                    // Internal: passed from control to worker, not user-facing.
                    "workload_seed" => {
                        if std::env::var("STRESS_WORKER").is_err() {
                            panic!(
                                "--workload_seed is an internal argument, do not pass it directly"
                            );
                        }
                        config.workload_seed = parse_u64(value, key);
                    }
                    "dfs_gc_interval" => {
                        config.dfs_gc_interval = Duration::from_secs(parse_u64(value, key));
                    }
                    "local_file_gc_interval" => {
                        config.local_file_gc_interval = Duration::from_secs(parse_u64(value, key));
                    }
                    "local_file_gc_timeout" => {
                        config.local_file_gc_timeout = Duration::from_secs(parse_u64(value, key));
                    }
                    "dfs_gc_start_time_safe_interval" => {
                        config.dfs_gc_start_time_safe_interval =
                            Duration::from_secs(parse_u64(value, key));
                    }
                    "dfs_gc_lifetime" => {
                        let secs = parse_u64(value, key);
                        config.dfs_gc_lifetime = (secs > 0).then(|| Duration::from_secs(secs));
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
        .filter(|a| !a.is_empty())
        .collect()
}
