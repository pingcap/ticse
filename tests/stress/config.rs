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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum KeyDistribution {
    #[default]
    Uniform,
    Hot,
    Zipf,
}

impl KeyDistribution {
    pub fn as_str(self) -> &'static str {
        match self {
            KeyDistribution::Uniform => "uniform",
            KeyDistribution::Hot => "hot",
            KeyDistribution::Zipf => "zipf",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        match value {
            "uniform" => Some(KeyDistribution::Uniform),
            "hot" => Some(KeyDistribution::Hot),
            "zipf" => Some(KeyDistribution::Zipf),
            _ => None,
        }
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
    ///
    /// When shared_key_range is enabled, this is the total key space shared by
    /// all threads.
    pub key_range: u64,

    /// Enable shared keyspace across threads (default: false).
    pub shared_key_range: bool,

    /// Key selection distribution (uniform, hot, zipf).
    pub key_distribution: KeyDistribution,

    /// Percent of keys in the hot subset (hot distribution only).
    pub hot_key_percent: u32,

    /// Percent of ops targeting the hot subset (hot distribution only).
    pub hot_op_percent: u32,

    /// Zipf exponent (zipf distribution only).
    pub zipf_exponent: f64,

    /// Enable blob table (randomized per iteration by iter_param_seed).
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

    /// Number of operations between Ingest operations (0 = disabled).
    ///
    /// Similar to RocksDB db_stress ingest_external_file_one_in.
    pub ingest_one_in: u64,

    /// Number of operations between Flush operations (0 = disabled).
    ///
    /// Similar to RocksDB db_stress flush_one_in.
    pub flush_one_in: u64,

    /// Number of operations between Compaction operations (0 = disabled).
    ///
    /// Similar to RocksDB db_stress compact_range_one_in.
    pub compaction_one_in: u64,

    /// Number of operations between Split operations (0 = disabled).
    pub split_one_in: u64,

    /// Number of operations between Merge operations (0 = disabled).
    pub merge_one_in: u64,

    /// Number of operations between Scan operations (0 = disabled).
    pub scan_one_in: u64,

    /// Maximum number of keys to scan in each scan operation.
    pub scan_max_limit: usize,

    /// Number of operations between BatchGet operations (0 = disabled).
    pub batch_get_one_in: u64,

    /// Number of keys per BatchGet operation.
    pub batch_get_size: usize,

    /// Number of operations between BatchSplit operations (0 = disabled).
    pub batch_split_one_in: u64,

    /// Number of split keys per BatchSplit operation.
    pub batch_split_size: usize,

    /// Disable foreground ops (Put/Get/Delete/Scan/BatchGet). Background ops
    /// still run based on one_in settings.
    pub disable_foreground_ops: bool,

    /// Operation mix percentages (sum must be 100).
    pub op_mix_put_pct: u32,
    pub op_mix_get_pct: u32,
    pub op_mix_delete_pct: u32,
    pub op_mix_scan_pct: u32,
    pub op_mix_batch_get_pct: u32,

    /// Fault injection mode.
    #[serde(with = "fault_mode_serde")]
    pub fault_mode: FaultMode,

    /// Initial seed for the entire stress test run.
    ///
    /// This is the root seed that derives all other seeds:
    /// - workload_seed = init_seed (fixed across iterations)
    /// - iter_param_seed = RNG derived from init_seed (varies per iteration)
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
            shared_key_range: false,
            key_distribution: KeyDistribution::Uniform,
            hot_key_percent: 10,
            hot_op_percent: 80,
            zipf_exponent: 1.2,
            enable_blob: false,
            value_size_min: 1024,
            value_size_max: 1024,
            min_blackbox_interval: Duration::from_secs(5),
            max_blackbox_interval: Duration::from_secs(15),
            gc_interval: Duration::from_secs(30),
            dfs_gc_interval: Duration::from_secs(10),
            local_file_gc_interval: Duration::from_secs(10),
            local_file_gc_timeout: Duration::from_secs(10),
            dfs_gc_start_time_safe_interval: Duration::from_secs(10),
            dfs_gc_lifetime: Some(Duration::from_secs(20)),
            base_dir: PathBuf::from("/tmp/stress_test"),
            ops_per_refstore_sync: 1000,
            write_batch_min: 50,
            write_batch_max: 100,
            ingest_one_in: 0,
            flush_one_in: 1000,
            compaction_one_in: 1000,
            split_one_in: 0,
            merge_one_in: 0,
            scan_one_in: 0,
            scan_max_limit: 100,
            batch_get_one_in: 0,
            batch_get_size: 16,
            batch_split_one_in: 0,
            batch_split_size: 3,
            disable_foreground_ops: false,
            op_mix_put_pct: 70,
            op_mix_get_pct: 0,
            op_mix_delete_pct: 30,
            op_mix_scan_pct: 0,
            op_mix_batch_get_pct: 0,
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

    pub fn blackbox_enabled(&self) -> bool {
        self.fault_mode.is_blackbox()
            && (self.min_blackbox_interval > Duration::ZERO
                || self.max_blackbox_interval > Duration::ZERO)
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
            // When blackbox is enabled, enforce minimum intervals to ensure
            // cluster has time to initialize and create at least one region.
            // Blackbox requires duration > MIN_CRASH_INTERVAL_SECS because
            // max_blackbox_interval must be >= min (>= MIN_CRASH_INTERVAL_SECS)
            // and max_blackbox_interval must be < duration.
            const MIN_CRASH_INTERVAL_SECS: u64 = 3;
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
        let op_mix_sum = self.op_mix_put_pct
            + self.op_mix_get_pct
            + self.op_mix_delete_pct
            + self.op_mix_scan_pct
            + self.op_mix_batch_get_pct;
        if op_mix_sum != 100 {
            anyhow::bail!("op_mix percentages must sum to 100: sum={}", op_mix_sum);
        }
        match self.key_distribution {
            KeyDistribution::Uniform => {}
            KeyDistribution::Hot => {
                if self.hot_key_percent == 0 || self.hot_key_percent > 100 {
                    anyhow::bail!(
                        "hot_key_percent must be in 1..=100: {}",
                        self.hot_key_percent
                    );
                }
                if self.hot_op_percent == 0 || self.hot_op_percent > 100 {
                    anyhow::bail!("hot_op_percent must be in 1..=100: {}", self.hot_op_percent);
                }
            }
            KeyDistribution::Zipf => {
                if self.zipf_exponent <= 0.0 {
                    anyhow::bail!("zipf_exponent must be > 0");
                }
                if self.key_range > usize::MAX as u64 {
                    anyhow::bail!("key_range must fit in usize for zipf distribution");
                }
            }
        }
        Ok(())
    }

    /// Parse config from command line arguments.
    ///
    /// Uses `--key=value` format after `--` separator.
    ///
    /// Supported arguments:
    /// - `--duration=<secs>`: Total test duration (default: 90)
    /// - `--threads=<n>`: Number of worker threads (default: 8)
    /// - `--key_range=<n>`: Key range per thread (default: 100000)
    /// - `--fault_mode=<blackbox|whitebox|none>`: Fault injection mode
    /// - `--init_seed=<n>`: Initial seed for reproducibility
    /// - `--base_dir=<path>`: Base directory for all test data
    ///
    /// Level 3 (advanced) parameters can also be passed but are not needed
    /// for reproduction since they use fixed defaults.
    ///
    /// Example:
    /// ```sh
    /// cargo test -p tests test_stress -- --nocapture --duration=600 --fault_mode=whitebox
    /// ```
    pub fn from_args() -> Self {
        let args = stress_args_from_cmdline();
        let mut config = Self::default();

        // Apply command-line args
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
                    // Level 4 params: randomized per-iteration by control process,
                    // passed to worker via command line. Users should not set these directly.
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
                    "key_distribution" => {
                        if let Some(dist) = KeyDistribution::from_str(value) {
                            config.key_distribution = dist;
                        }
                    }
                    "enable_blob" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.enable_blob = flag;
                        }
                    }
                    "shared_key_range" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.shared_key_range = flag;
                        }
                    }
                    "hot_key_percent" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.hot_key_percent = n;
                        }
                    }
                    "hot_op_percent" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.hot_op_percent = n;
                        }
                    }
                    "zipf_exponent" => {
                        if let Ok(n) = value.parse::<f64>() {
                            config.zipf_exponent = n;
                        }
                    }
                    "batch_get_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.batch_get_one_in = n;
                        }
                    }
                    "batch_get_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.batch_get_size = n;
                        }
                    }
                    "batch_split_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.batch_split_one_in = n;
                        }
                    }
                    "batch_split_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.batch_split_size = n;
                        }
                    }
                    "ops_per_refstore_sync" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.ops_per_refstore_sync = n;
                        }
                    }
                    "ingest_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.ingest_one_in = n;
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
                    "split_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.split_one_in = n;
                        }
                    }
                    "merge_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.merge_one_in = n;
                        }
                    }
                    "scan_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.scan_one_in = n;
                        }
                    }
                    "scan_max_limit" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.scan_max_limit = n;
                        }
                    }
                    "disable_foreground_ops" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.disable_foreground_ops = flag;
                        }
                    }
                    "op_mix_put_pct" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.op_mix_put_pct = n;
                        }
                    }
                    "op_mix_get_pct" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.op_mix_get_pct = n;
                        }
                    }
                    "op_mix_delete_pct" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.op_mix_delete_pct = n;
                        }
                    }
                    "op_mix_scan_pct" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.op_mix_scan_pct = n;
                        }
                    }
                    "op_mix_batch_get_pct" => {
                        if let Ok(n) = value.parse::<u32>() {
                            config.op_mix_batch_get_pct = n;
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
            }
        }

        config
    }

    /// Randomize test parameters using the given param_seed.
    ///
    /// Called by control process before spawning each iteration's worker.
    /// This provides parameter diversity across iterations while keeping
    /// workload_seed constant for reproducible operation sequences.
    ///
    /// Parameters randomized (Level 4):
    /// - enable_blob (50% true/false)
    /// - value_size_min/max
    /// - write_batch_min/max
    /// - key_distribution (70% uniform, 15% hot, 15% zipf)
    pub fn randomize_params(&mut self, param_seed: u64) {
        use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(param_seed);

        // Enable blob: 50% chance
        self.enable_blob = rng.gen_bool(0.5);

        // Value size: choose from common sizes
        let sizes = [64usize, 128, 256, 512, 1024];
        self.value_size_min = *sizes.choose(&mut rng).unwrap();
        self.value_size_max = self.value_size_min * rng.gen_range(1..=4);

        // Batch size
        self.write_batch_min = rng.gen_range(10..50);
        self.write_batch_max = self.write_batch_min + rng.gen_range(10..50);

        // Key distribution (conservative: mostly uniform)
        self.key_distribution = if rng.gen_bool(0.7) {
            KeyDistribution::Uniform
        } else if rng.gen_bool(0.5) {
            KeyDistribution::Hot
        } else {
            KeyDistribution::Zipf
        };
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
/// Accepts `--key=value` format.
///
/// Example:
/// ```sh
/// cargo test -p tests --test stress -- --duration=30 --fault_mode=blackbox
/// ```
pub fn stress_args_from_cmdline() -> Vec<String> {
    let args: Vec<String> = std::env::args().collect();

    // Skip binary name, parse all --key=value args
    args.iter()
        .skip(1)
        .filter(|a| a.starts_with("--") && a.contains('='))
        .map(|a| normalize_arg(a))
        .collect()
}

fn parse_bool_arg(value: &str) -> Option<bool> {
    match value {
        "1" => Some(true),
        "0" => Some(false),
        _ => value.parse::<bool>().ok(),
    }
}
