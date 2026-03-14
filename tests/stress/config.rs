// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};

/// Fault injection mode configuration.
#[derive(Clone, Debug)]
pub struct FaultMode {
    /// Enable black-box testing (SIGKILL from control process).
    pub blackbox: bool,
    /// Enable white-box testing (failpoint injection).
    pub whitebox: bool,
}

impl FaultMode {
    pub fn none() -> Self {
        Self::new(false, false)
    }

    pub fn blackbox_only() -> Self {
        Self::new(true, false)
    }

    pub fn whitebox_only() -> Self {
        Self::new(false, true)
    }

    fn new(blackbox: bool, whitebox: bool) -> Self {
        Self { blackbox, whitebox }
    }

    pub fn is_blackbox(&self) -> bool {
        self.blackbox
    }

    pub fn is_whitebox(&self) -> bool {
        self.whitebox
    }

    pub fn is_whitebox_only(&self) -> bool {
        self.whitebox && !self.blackbox
    }

    pub fn is_none(&self) -> bool {
        !self.blackbox && !self.whitebox
    }

    pub fn as_str(&self) -> &'static str {
        if self.whitebox && self.blackbox {
            "invalid"
        } else if self.whitebox {
            "whitebox"
        } else if self.blackbox {
            "blackbox"
        } else {
            "none"
        }
    }
}

impl Default for FaultMode {
    fn default() -> Self {
        FaultMode::blackbox_only()
    }
}

/// Configuration for stress test.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct StressConfig {
    /// Total test duration.
    #[serde(with = "duration_secs", alias = "duration_secs")]
    pub duration: Duration,

    /// Number of worker threads.
    pub threads: u32,

    /// Number of keys per thread.
    pub key_range: u64,

    /// Enable blob table.
    pub enable_blob: bool,

    /// Minimum value size in bytes (per operation).
    pub value_size_min: usize,

    /// Maximum value size in bytes (per operation).
    pub value_size_max: usize,

    /// Minimum interval between crashes.
    #[serde(with = "duration_secs", alias = "min_blackbox_interval_secs")]
    pub min_blackbox_interval: Duration,

    /// Maximum interval between crashes.
    #[serde(with = "duration_secs", alias = "max_blackbox_interval_secs")]
    pub max_blackbox_interval: Duration,

    /// Interval between explicit GC triggers (0 = disabled).
    #[serde(with = "duration_secs", alias = "gc_interval_secs")]
    pub gc_interval: Duration,

    /// Interval between DFS GC triggers (0 = disabled).
    #[serde(with = "duration_secs", alias = "dfs_gc_interval_secs")]
    pub dfs_gc_interval: Duration,

    /// Interval between local file GC ticks.
    #[serde(with = "duration_secs", alias = "local_file_gc_interval_secs")]
    pub local_file_gc_interval: Duration,

    /// Age threshold for local file GC.
    #[serde(with = "duration_secs", alias = "local_file_gc_timeout_secs")]
    pub local_file_gc_timeout: Duration,

    /// DFS GC start time safe interval.
    #[serde(with = "duration_secs", alias = "dfs_gc_start_time_safe_interval_secs")]
    pub dfs_gc_start_time_safe_interval: Duration,

    /// DFS GC lifetime for permanently removing deleted files (None =
    /// disabled).
    #[serde(with = "option_duration_secs", alias = "dfs_gc_lifetime_secs")]
    pub dfs_gc_lifetime: Option<Duration>,

    /// Base directory for all stress test data.
    ///
    /// Contains: logs, config, cluster/, pending/, refstore/
    pub base_dir: PathBuf,

    /// Number of operations before syncing RefStore and clearing pending files.
    ///
    /// After this many write operations per thread, batch sync the RefStore
    /// WAL and clear that thread's pending file. Set to 1 to sync after every
    /// operation (for performance comparison). Note: Each operation already
    /// syncs to TiKV and pending file individually.
    pub ops_per_refstore_sync: u64,

    /// Minimum number of KV pairs per write batch.
    ///
    /// Defaults to 50 to match RocksDB-style stress settings.
    pub write_batch_min: usize,

    /// Maximum number of KV pairs per write batch.
    ///
    /// Defaults to 100 to vary write sizes while staying within bounds.
    pub write_batch_max: usize,

    /// Number of operations between Flush operations (0 = disabled).
    ///
    /// Similar to RocksDB db_stress flush_one_in.
    pub flush_one_in: u64,

    /// Number of operations between Compaction operations (0 = disabled).
    ///
    /// Similar to RocksDB db_stress compact_range_one_in.
    pub compaction_one_in: u64,

    /// Fault injection mode.
    #[serde(with = "fault_mode_serde")]
    pub fault_mode: FaultMode,

    /// Initial seed for the entire stress test run.
    ///
    /// This is the root seed that derives all other seeds:
    /// - workload_seed = init_seed (fixed across iterations)
    ///
    /// If None, auto-generated from timestamp at test start.
    pub init_seed: Option<u64>,

    /// Workload seed passed to worker for deterministic operation sequence.
    ///
    /// Set by control process: workload_seed = init_seed.
    /// Worker uses this to seed WorkloadGenerator RNG.
    pub workload_seed: u64,

    /// Failpoint error rate (e.g., 0.001 = 1 in 1000 operations).
    #[serde(alias = "failpoint_rate")]
    pub failpoint_error_rate: f64,

    /// Only enable this specific failpoint (all others disabled).
    ///
    /// When set, overrides failpoint_error_rate for all other failpoints.
    /// The specified failpoint uses failpoint_error_rate as its rate.
    pub failpoint_only: Option<String>,

    /// Minimum interval before enabling failpoints (whitebox mode).
    ///
    /// After worker threads start, wait this duration before enabling
    /// failpoint injection. Similar to min_blackbox_interval for blackbox mode,
    /// this ensures some data is written before fault injection begins.
    /// Recommended default is 1s, but it is not mandatory.
    #[serde(with = "duration_secs", alias = "min_whitebox_interval_secs")]
    pub min_whitebox_interval: Duration,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(300),
            threads: 4,
            key_range: 1_000_000,
            enable_blob: false,
            value_size_min: 1024,
            value_size_max: 1024,
            min_blackbox_interval: Duration::from_secs(5),
            max_blackbox_interval: Duration::from_secs(15),
            gc_interval: Duration::from_secs(30),
            dfs_gc_interval: Duration::from_secs(10),
            local_file_gc_interval: Duration::from_secs(10),
            local_file_gc_timeout: Duration::from_secs(10),
            dfs_gc_start_time_safe_interval: Duration::from_secs(60),
            dfs_gc_lifetime: Some(Duration::from_secs(300)),
            base_dir: PathBuf::from("/tmp/stress_test"),
            ops_per_refstore_sync: 1000,
            write_batch_min: 50,
            write_batch_max: 100,
            flush_one_in: 1000,
            compaction_one_in: 1000,
            fault_mode: FaultMode::blackbox_only(),
            init_seed: None,
            workload_seed: 0,
            failpoint_error_rate: 0.001,
            failpoint_only: None,
            min_whitebox_interval: Duration::from_secs(1),
        }
    }
}

impl StressConfig {
    pub fn cluster_dir(&self) -> PathBuf {
        self.base_dir.join("cluster")
    }

    pub fn refstore_dir(&self) -> PathBuf {
        self.base_dir.join("refstore")
    }

    pub fn pending_dir(&self) -> PathBuf {
        self.base_dir.join("pending")
    }

    pub fn blackbox_enabled(&self) -> bool {
        self.fault_mode.is_blackbox()
            && (self.min_blackbox_interval > Duration::ZERO
                || self.max_blackbox_interval > Duration::ZERO)
    }

    /// Auto-adjust blackbox intervals to fit within duration.
    pub fn auto_adjust_blackbox(&mut self) {
        if !self.blackbox_enabled() {
            return;
        }
        let max = self.max_blackbox_interval;
        if max >= self.duration {
            self.max_blackbox_interval = self.duration.saturating_sub(Duration::from_secs(1));
        }
        if self.min_blackbox_interval >= self.max_blackbox_interval {
            self.min_blackbox_interval = self.max_blackbox_interval;
        }
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        if self.threads == 0 {
            anyhow::bail!("threads must be >= 1");
        }
        if self.key_range == 0 {
            anyhow::bail!("key_range must be >= 1");
        }
        if self.ops_per_refstore_sync == 0 {
            anyhow::bail!("ops_per_refstore_sync must be >= 1");
        }
        if self.write_batch_min == 0 {
            anyhow::bail!("write_batch_min must be >= 1");
        }
        if self.write_batch_max < self.write_batch_min {
            anyhow::bail!(
                "write_batch_max must be >= write_batch_min: min={}, max={}",
                self.write_batch_min,
                self.write_batch_max
            );
        }
        if self.fault_mode.blackbox && self.fault_mode.whitebox {
            anyhow::bail!("fault_mode cannot enable both whitebox and blackbox");
        }
        if self.min_blackbox_interval > self.max_blackbox_interval {
            anyhow::bail!(
                "min_blackbox_interval must be <= max_blackbox_interval: min={:?}, max={:?}",
                self.min_blackbox_interval,
                self.max_blackbox_interval
            );
        }
        if self.blackbox_enabled() {
            const MIN_CRASH_INTERVAL_SECS: u64 = 3;
            if self.min_blackbox_interval < Duration::from_secs(MIN_CRASH_INTERVAL_SECS) {
                anyhow::bail!(
                    "min_blackbox_interval must be >= {}s when blackbox is enabled: {:?}",
                    MIN_CRASH_INTERVAL_SECS,
                    self.min_blackbox_interval
                );
            }
            if self.max_blackbox_interval >= self.duration {
                anyhow::bail!(
                    "max_blackbox_interval must be < duration: max={:?} duration={:?}",
                    self.max_blackbox_interval,
                    self.duration
                );
            }
        }
        if self.value_size_min == 0 || self.value_size_max == 0 {
            anyhow::bail!("value_size_min and value_size_max must be >= 1");
        }
        if self.value_size_min > self.value_size_max {
            anyhow::bail!(
                "value_size_min must be <= value_size_max: min={}, max={}",
                self.value_size_min,
                self.value_size_max
            );
        }
        if self.local_file_gc_interval.is_zero() {
            anyhow::bail!("local_file_gc_interval must be > 0");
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
        if self.fault_mode.is_whitebox()
            && self.failpoint_error_rate > 0.0
            && !cfg!(feature = "failpoints")
        {
            anyhow::bail!("whitebox failpoints require --features failpoints");
        }
        if self.failpoint_error_rate < 0.0
            || self.failpoint_error_rate > 1.0
            || self.failpoint_error_rate.is_nan()
        {
            anyhow::bail!("failpoint_error_rate must be between 0.0 and 1.0");
        }
        Ok(())
    }

    /// Parse config from command line arguments.
    ///
    /// Uses `--key=value` format after `--` separator.
    pub fn from_args() -> Self {
        let args = stress_args_from_cmdline();
        let mut config = Self::default();

        for arg in &args {
            if let Some((key, value)) = arg.split_once('=') {
                match key {
                    "duration" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.duration = Duration::from_secs(secs);
                        }
                    }
                    "base_dir" => {
                        config.base_dir = PathBuf::from(value);
                    }
                    "crash_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_blackbox_interval =
                                Duration::from_secs(secs.saturating_sub(5));
                            config.max_blackbox_interval =
                                Duration::from_secs(secs.saturating_add(5));
                        }
                    }
                    "min_blackbox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_blackbox_interval = Duration::from_secs(secs);
                        }
                    }
                    "max_blackbox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.max_blackbox_interval = Duration::from_secs(secs);
                        }
                    }
                    "gc_interval_secs" | "gc_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.gc_interval = Duration::from_secs(secs);
                        }
                    }
                    "dfs_gc_interval_secs" | "dfs_gc_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.dfs_gc_interval = Duration::from_secs(secs);
                        }
                    }
                    "local_file_gc_interval_secs" | "local_file_gc_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.local_file_gc_interval = Duration::from_secs(secs);
                        }
                    }
                    "local_file_gc_timeout_secs" | "local_file_gc_timeout" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.local_file_gc_timeout = Duration::from_secs(secs);
                        }
                    }
                    "dfs_gc_start_time_safe_interval_secs" | "dfs_gc_start_time_safe_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.dfs_gc_start_time_safe_interval = Duration::from_secs(secs);
                        }
                    }
                    "dfs_gc_lifetime_secs" | "dfs_gc_lifetime" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.dfs_gc_lifetime = (secs > 0).then(|| Duration::from_secs(secs));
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
                    "value_size_min" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.value_size_min = n;
                        }
                    }
                    "value_size_max" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.value_size_max = n;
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
                    "enable_blob" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.enable_blob = flag;
                        }
                    }
                    "ops_per_refstore_sync" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.ops_per_refstore_sync = n;
                        }
                    }
                    "flush_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.flush_one_in = n;
                        }
                    }
                    "compaction_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.compaction_one_in = n;
                        }
                    }
                    "fault_mode" => {
                        config.fault_mode = match value {
                            "blackbox" => FaultMode::blackbox_only(),
                            "whitebox" => FaultMode::whitebox_only(),
                            "none" => FaultMode::none(),
                            _ => config.fault_mode,
                        };
                    }
                    "init_seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.init_seed = Some(s);
                        }
                    }
                    // Legacy: "seed" maps to init_seed for backward compatibility
                    "seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.init_seed = Some(s);
                        }
                    }
                    "workload_seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.workload_seed = s;
                        }
                    }
                    "failpoint_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_error_rate = rate;
                        }
                    }
                    "failpoint_only" => {
                        config.failpoint_only = Some(value.to_string());
                    }
                    "min_whitebox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_whitebox_interval = Duration::from_secs(secs);
                        }
                    }
                    _ => {}
                }
            } else if arg == "enable_blob" {
                config.enable_blob = true;
            }
        }

        config
    }

    /// Build a reproduction command string for logging.
    ///
    /// Returns a command that can be copy-pasted to reproduce this exact run.
    /// Outputs Level 1 (core) + Level 2 (common) parameters only.
    /// Level 3 (advanced) uses defaults, Level 4 (random) derived from seed.
    pub fn reproduction_command(&self) -> String {
        let init_seed = self.init_seed.unwrap_or(0);
        format!(
            "./scripts/stress-test test_stress -- \
             --init_seed={} --duration={} --fault_mode={} \
             --threads={} --key_range={}",
            init_seed,
            self.duration.as_secs(),
            self.fault_mode.as_str(),
            self.threads,
            self.key_range
        )
    }
}

mod duration_secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_secs())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let secs = u64::deserialize(deserializer)?;
        Ok(Duration::from_secs(secs))
    }
}

mod option_duration_secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(duration: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match duration {
            Some(d) => serializer.serialize_some(&d.as_secs()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let secs = Option::<u64>::deserialize(deserializer)?;
        Ok(secs.map(Duration::from_secs))
    }
}

mod fault_mode_serde {
    use serde::{Deserialize, Deserializer, Serializer};

    use super::FaultMode;

    pub fn serialize<S>(mode: &FaultMode, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(mode.as_str())
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<FaultMode, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        let mode = match value.as_str() {
            "blackbox" => FaultMode::blackbox_only(),
            "whitebox" => FaultMode::whitebox_only(),
            "none" => FaultMode::none(),
            _ => {
                return Err(serde::de::Error::custom(format!(
                    "invalid fault_mode: {}",
                    value
                )));
            }
        };
        Ok(mode)
    }
}

fn normalize_arg(arg: &str) -> String {
    arg.strip_prefix("--").unwrap_or(arg).to_string()
}

/// Collect stress test arguments from command line.
///
/// With `harness = false`, args are passed directly to the binary.
/// Accepts `--key=value` format and boolean flags without values.
///
/// Example:
/// ```sh
/// cargo test -p tests --test stress -- --duration=30 --fault_mode=blackbox
/// ```
pub fn stress_args_from_cmdline() -> Vec<String> {
    let args: Vec<String> = std::env::args().collect();

    args.iter()
        .skip(1)
        .filter(|a| a.starts_with("--"))
        .map(|a| normalize_arg(a))
        .filter(|a| !a.is_empty())
        .collect()
}

fn parse_bool_arg(value: &str) -> Option<bool> {
    match value {
        "1" => Some(true),
        "0" => Some(false),
        _ => value.parse::<bool>().ok(),
    }
}
