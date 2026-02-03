// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::error_injection::FailpointGroupRates;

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

    pub fn all() -> Self {
        Self::new(true, true)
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
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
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
#[derive(Clone)]
pub struct StressConfig {
    /// Total test duration.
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

    /// Enable blob table (randomized by seed if not set explicitly).
    pub enable_blob: bool,

    /// True if enable_blob was explicitly configured.
    pub enable_blob_overridden: bool,

    /// Value size in bytes (legacy).
    pub value_size: usize,

    /// Minimum value size in bytes (per operation).
    pub value_size_min: usize,

    /// Maximum value size in bytes (per operation).
    pub value_size_max: usize,

    /// Minimum interval between crashes.
    pub min_blackbox_interval: Duration,

    /// Maximum interval between crashes.
    pub max_blackbox_interval: Duration,

    /// Interval between explicit GC triggers (0 = disabled).
    pub gc_interval: Duration,

    /// Interval between DFS GC triggers (0 = disabled).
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

    /// Directory for cluster data.
    pub data_dir: PathBuf,

    /// Directory for RefStore data.
    pub refstore_path: PathBuf,

    /// Directory for pending operation files.
    pub pending_dir: PathBuf,

    /// Number of operations before syncing RefStore and clearing pending files.
    ///
    /// After this many write operations per thread, batch sync the RefStore
    /// WAL and clear that thread's pending file. Set to 1 to sync after every
    /// operation (for performance comparison). Note: Each operation already
    /// syncs to TiKV and pending file individually.
    pub ops_per_refstore_sync: u64,

    /// Legacy write batch size setting.
    ///
    /// Kept for backward compatibility with older configs. Use
    /// write_batch_min/max instead.
    pub batch_size: usize,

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

    /// Generate only write operations (Put/Delete), skip reads and background
    /// ops.
    pub write_only: bool,

    /// Disable normal ops (Put/Get/Delete/Scan/BatchGet). Background ops still
    /// run based on one_in settings.
    pub disable_normal_ops: bool,

    /// Operation mix percentages (sum must be 100).
    pub op_mix_put_pct: u32,
    pub op_mix_get_pct: u32,
    pub op_mix_delete_pct: u32,
    pub op_mix_scan_pct: u32,
    pub op_mix_batch_get_pct: u32,

    /// Fault injection mode.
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
    ///
    /// This is a legacy option that sets all groups to the same rate.
    /// Use per-group rates (fp_*_rate) for finer control.
    pub failpoint_error_rate: f64,

    /// Only enable this specific failpoint (all others disabled).
    ///
    /// When set, overrides both failpoint_error_rate and failpoint_group_rates.
    /// The specified failpoint uses failpoint_error_rate as its rate.
    pub failpoint_only: Option<String>,

    /// Per-group failpoint error rates.
    ///
    /// Groups: kvengine_write, kvengine_read, kvengine_lifecycle,
    /// s3_metadata, s3_data, rfengine_write.
    pub failpoint_group_rates: FailpointGroupRates,

    /// Minimum interval before enabling failpoints (whitebox mode).
    ///
    /// After worker threads start, wait this duration before enabling
    /// failpoint injection. Similar to min_blackbox_interval for blackbox mode,
    /// this ensures some data is written before fault injection begins.
    pub min_whitebox_interval: Duration,

    /// Path to log validation allowlist file (TOML).
    pub log_allowlist_path: Option<PathBuf>,

    /// Enable remote compaction via tikv_workers (default: false).
    ///
    /// When false, compaction runs locally in-process. When true, compaction
    /// is offloaded to tikv_worker processes for distributed execution.
    pub use_remote_compaction: bool,
}

impl Default for StressConfig {
    fn default() -> Self {
        Self {
            duration: Duration::from_secs(90),
            threads: 8,
            key_range: 100_000,
            shared_key_range: false,
            key_distribution: KeyDistribution::Uniform,
            hot_key_percent: 10,
            hot_op_percent: 80,
            zipf_exponent: 1.2,
            enable_blob: false,
            enable_blob_overridden: false,
            value_size: 1024,
            value_size_min: 1024,
            value_size_max: 1024,
            min_blackbox_interval: Duration::from_secs(5),
            max_blackbox_interval: Duration::from_secs(15),
            gc_interval: Duration::from_secs(600),
            dfs_gc_interval: Duration::from_secs(300),
            local_file_gc_interval: Duration::from_secs(60),
            local_file_gc_timeout: Duration::from_secs(300),
            dfs_gc_start_time_safe_interval: Duration::from_secs(300),
            dfs_gc_lifetime: None,
            data_dir: PathBuf::from("/tmp/stress_test_data"),
            refstore_path: PathBuf::from("/tmp/stress_test_refstore"),
            pending_dir: PathBuf::from("/tmp/stress_test_pending"),
            ops_per_refstore_sync: 1000,
            batch_size: 50,
            write_batch_min: 50,
            write_batch_max: 100,
            ingest_one_in: 1000,
            flush_one_in: 1000,
            compaction_one_in: 1000,
            split_one_in: 100,
            merge_one_in: 200,
            scan_one_in: 500,
            scan_max_limit: 100,
            batch_get_one_in: 500,
            batch_get_size: 16,
            batch_split_one_in: 1000,
            batch_split_size: 3,
            write_only: false,
            disable_normal_ops: false,
            op_mix_put_pct: 60,
            op_mix_get_pct: 20,
            op_mix_delete_pct: 20,
            op_mix_scan_pct: 0,
            op_mix_batch_get_pct: 0,
            fault_mode: FaultMode::blackbox_only(),
            init_seed: None,
            workload_seed: 0,
            failpoint_error_rate: 0.05,
            failpoint_only: None,
            failpoint_group_rates: FailpointGroupRates::default(),
            min_whitebox_interval: Duration::from_secs(1),
            log_allowlist_path: Some(
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("stress/log_allowlist.toml"),
            ),
            use_remote_compaction: false,
        }
    }
}

impl StressConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.threads == 0 {
            anyhow::bail!("threads must be >= 1");
        }
        if self.key_range == 0 {
            anyhow::bail!("key_range must be >= 1");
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
        self.failpoint_group_rates.validate()?;
        let op_mix_sum = self.op_mix_put_pct
            + self.op_mix_get_pct
            + self.op_mix_delete_pct
            + self.op_mix_scan_pct
            + self.op_mix_batch_get_pct;
        if op_mix_sum != 100 {
            anyhow::bail!("op_mix percentages must sum to 100: sum={}", op_mix_sum);
        }
        if self.write_only && self.disable_normal_ops {
            anyhow::bail!("write_only and disable_normal_ops cannot both be true");
        }
        if self.write_only && self.op_mix_put_pct + self.op_mix_delete_pct == 0 {
            anyhow::bail!("write_only requires put/delete mix to be > 0");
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
    /// Falls back to STRESS_ARGS env var for backward compatibility.
    ///
    /// Supported arguments:
    /// - `--config=<path>`: Load config from TOML file
    /// - `--duration=<secs>`: Total test duration (default: 30)
    /// - `--crash_interval=<secs>`: Crash interval in seconds (default: 5-10)
    /// - `--gc_interval=<secs>`: GC trigger interval in seconds (0 = disabled)
    /// - `--dfs_gc_interval=<secs>`: DFS GC trigger interval (0 = disabled)
    /// - `--local_file_gc_interval=<secs>`: Local file GC tick interval
    /// - `--local_file_gc_timeout=<secs>`: Local file GC timeout
    /// - `--dfs_gc_start_time_safe_interval=<secs>`: DFS GC start time safe
    ///   interval
    /// - `--dfs_gc_lifetime=<secs>`: DFS GC lifetime (0 = disabled)
    /// - `--threads=<n>`: Number of worker threads (default: 2)
    /// - `--key_range=<n>`: Key range per thread (default: 100000)
    /// - `--shared_key_range=<true|false>`: Share keyspace across threads
    /// - `--key_distribution=<uniform|hot|zipf>`: Key distribution mode
    /// - `--enable_blob=<true|false>`: Enable blob table for default keyspace
    /// - `--hot_key_percent=<n>`: Percent of keys in hot set (hot mode)
    /// - `--hot_op_percent=<n>`: Percent of ops hitting hot set (hot mode)
    /// - `--zipf_exponent=<n>`: Zipf exponent (zipf mode)
    /// - `--value_size=<n>`: Legacy fixed value size in bytes
    /// - `--value_size_min=<n>`: Minimum value size in bytes
    /// - `--value_size_max=<n>`: Maximum value size in bytes
    /// - `--data_dir=<path>`: Cluster data directory
    /// - `--refstore_path=<path>`: RefStore directory
    /// - `--pending_dir=<path>`: Pending directory
    /// - `--ops_per_refstore_sync=<n>`: Ops before refstore sync (default: 100)
    /// - `--ingest_one_in=<n>`: Trigger ingest every N ops (0=disabled)
    /// - `--flush_one_in=<n>`: Trigger flush every N ops (0=disabled)
    /// - `--compaction_one_in=<n>`: Trigger compaction every N ops (0=disabled)
    /// - `--batch_get_one_in=<n>`: Trigger batch-get every N ops (0=disabled)
    /// - `--batch_get_size=<n>`: Number of keys per batch-get (default: 16)
    /// - `--batch_split_one_in=<n>`: Trigger batch-split every N ops
    ///   (0=disabled)
    /// - `--batch_split_size=<n>`: Number of split keys per batch-split
    /// - `--write_batch_min=<n>`: Minimum write batch size (default: 50)
    /// - `--write_batch_max=<n>`: Maximum write batch size (default: 100)
    /// - `--write_only=<true|false>`: Only Put/Delete, skip reads/background
    /// - `--disable_normal_ops=<true|false>`: Skip normal ops
    /// - `--op_mix_put_pct=<n>`: Put percent in normal op mix
    /// - `--op_mix_get_pct=<n>`: Get percent in normal op mix
    /// - `--op_mix_delete_pct=<n>`: Delete percent in normal op mix
    /// - `--op_mix_scan_pct=<n>`: Scan percent in normal op mix
    /// - `--op_mix_batch_get_pct=<n>`: BatchGet percent in normal op mix
    ///
    /// Example:
    /// ```sh
    /// # Command line args (after --)
    /// cargo test -p tests test_stress -- --nocapture --duration=600 --fault_mode=whitebox
    ///
    /// # Using config file
    /// cargo test -p tests test_stress -- --nocapture --config=/path/to/config.toml
    /// ```
    pub fn from_args() -> Self {
        let args = stress_args_from_cmdline();
        let mut config = Self::default();
        let mut config_path = None;

        // Check for config path in args
        for arg in &args {
            if let Some((key, value)) = arg.split_once('=') {
                if key == "config" {
                    config_path = Some(PathBuf::from(value));
                    break;
                }
            }
        }

        if let Some(path) = &config_path {
            match Self::from_toml(path) {
                Ok(loaded) => config = loaded,
                Err(err) => {
                    warn!("Failed to load config, using defaults"; "path" => ?path, "error" => ?err);
                }
            }
        }

        // Apply command-line args
        for arg in &args {
            if let Some((key, value)) = arg.split_once('=') {
                match key {
                    "config" => {}
                    "duration" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.duration = Duration::from_secs(secs);
                        }
                    }
                    "data_dir" => {
                        config.data_dir = PathBuf::from(value);
                    }
                    "refstore_path" => {
                        config.refstore_path = PathBuf::from(value);
                    }
                    "pending_dir" => {
                        config.pending_dir = PathBuf::from(value);
                    }
                    "crash_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_blackbox_interval =
                                Duration::from_secs(secs.saturating_sub(5));
                            config.max_blackbox_interval =
                                Duration::from_secs(secs.saturating_add(5));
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
                    "value_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.value_size = n;
                            config.value_size_min = n;
                            config.value_size_max = n;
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
                    "batch_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.batch_size = n;
                        }
                    }
                    "shared_key_range" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.shared_key_range = flag;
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
                            config.enable_blob_overridden = true;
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
                    "write_only" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.write_only = flag;
                        }
                    }
                    "disable_normal_ops" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.disable_normal_ops = flag;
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
                            "all" => FaultMode::all(),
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
                    "fp_kvengine_write_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_group_rates.kvengine_write = rate;
                        }
                    }
                    "fp_kvengine_read_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_group_rates.kvengine_read = rate;
                        }
                    }
                    "fp_kvengine_lifecycle_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_group_rates.kvengine_lifecycle = rate;
                        }
                    }
                    "fp_s3_metadata_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_group_rates.s3_metadata = rate;
                        }
                    }
                    "fp_s3_data_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_group_rates.s3_data = rate;
                        }
                    }
                    "fp_rfengine_write_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_group_rates.rfengine_write = rate;
                        }
                    }
                    "min_whitebox_interval" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.min_whitebox_interval = Duration::from_secs(secs);
                        }
                    }
                    "log_allowlist" => {
                        config.log_allowlist_path = Some(PathBuf::from(value));
                    }
                    "use_remote_compaction" => {
                        if let Some(flag) = parse_bool_arg(value) {
                            config.use_remote_compaction = flag;
                        }
                    }
                    _ => {}
                }
            }
        }

        config.value_size = config.value_size_max;
        config
    }

    /// Load configuration from TOML file.
    pub fn from_toml(path: &PathBuf) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path)?;
        let toml_config: TomlStressConfig = toml::from_str(&content)?;
        Ok(toml_config.into())
    }

    /// Save configuration to TOML file.
    pub fn save_toml(&self, path: &PathBuf) -> anyhow::Result<()> {
        let toml_config = TomlStressConfig::from(self.clone());
        let content = toml::to_string_pretty(&toml_config)?;
        fs::write(path, content)?;
        Ok(())
    }

    /// Finalize configuration and save to file.
    ///
    /// Called by worker after parsing args. This method:
    /// 1. Generates init_seed if not specified
    /// 2. Sets workload_seed = init_seed
    /// 3. Saves the complete configuration to data_dir/stress-test.toml
    ///
    /// Note: Parameter randomization (randomize_params) is done by control
    /// process before spawning worker, not here. Worker receives already-
    /// randomized config via STRESS_ARGS.
    pub fn finalize_and_save(&mut self, data_dir: &Path) -> Result<()> {
        // Generate init_seed if not set
        if self.init_seed.is_none() {
            let seed = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            self.init_seed = Some(seed);
            info!("Generated init_seed from timestamp"; "init_seed" => seed);
        }

        // Set workload_seed from init_seed
        self.workload_seed = self.init_seed.unwrap_or(0);

        // Save to TOML
        let config_path = data_dir.join("stress-test.toml");
        self.save_toml(&config_path)?;
        info!("Config saved"; "path" => ?config_path);

        Ok(())
    }

    /// Check if config was loaded from a file (config=<path> argument).
    pub fn has_config_file_arg() -> bool {
        stress_args_from_cmdline()
            .iter()
            .any(|arg| arg.starts_with("config="))
    }

    /// Randomize test parameters using the given param_seed.
    ///
    /// Called by control process before spawning each iteration's worker.
    /// This provides parameter diversity across iterations while keeping
    /// workload_seed constant for reproducible operation sequences.
    ///
    /// Parameters randomized:
    /// - enable_blob (if not explicitly set)
    /// - value_size_min/max
    /// - write_batch_min/max
    /// - key_distribution (70% uniform, 15% hot, 15% zipf)
    pub fn randomize_params(&mut self, param_seed: u64) {
        use rand::{rngs::StdRng, seq::SliceRandom, Rng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(param_seed);

        // Bool parameters (only if not explicitly set)
        if !self.enable_blob_overridden {
            self.enable_blob = rng.gen_bool(0.5);
        }

        // Value size: choose from common sizes
        let sizes = [64usize, 128, 256, 512, 1024];
        self.value_size_min = *sizes.choose(&mut rng).unwrap();
        self.value_size_max = self.value_size_min * rng.gen_range(1..=4);
        self.value_size = self.value_size_max;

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
    pub fn reproduction_command(&self) -> String {
        let init_seed = self.init_seed.unwrap_or(0);
        format!(
            "cargo test -p tests test_stress -- --nocapture -- --init_seed={}",
            init_seed
        )
    }
}

/// TOML-serializable configuration structure.
#[derive(Debug, Serialize, Deserialize)]
struct TomlStressConfig {
    test: TomlTestConfig,
    fault: TomlFaultConfig,
    operations: TomlOperationsConfig,
    paths: TomlPathsConfig,
}

#[derive(Debug, Serialize, Deserialize)]
struct TomlTestConfig {
    duration_secs: u64,
    #[serde(default = "default_gc_interval_secs")]
    gc_interval_secs: u64,
    #[serde(default = "default_dfs_gc_interval_secs")]
    dfs_gc_interval_secs: u64,
    #[serde(default = "default_local_file_gc_interval_secs")]
    local_file_gc_interval_secs: u64,
    #[serde(default = "default_local_file_gc_timeout_secs")]
    local_file_gc_timeout_secs: u64,
    #[serde(default = "default_dfs_gc_start_time_safe_interval_secs")]
    dfs_gc_start_time_safe_interval_secs: u64,
    #[serde(default)]
    dfs_gc_lifetime_secs: u64,
    threads: u32,
    key_range: u64,
    value_size: usize,
    #[serde(default)]
    value_size_min: usize,
    #[serde(default)]
    value_size_max: usize,
    #[serde(default)]
    shared_key_range: bool,
    #[serde(default = "default_key_distribution")]
    key_distribution: String,
    #[serde(default = "default_hot_key_percent")]
    hot_key_percent: u32,
    #[serde(default = "default_hot_op_percent")]
    hot_op_percent: u32,
    #[serde(default = "default_zipf_exponent")]
    zipf_exponent: f64,
    #[serde(default)]
    enable_blob: bool,
    batch_size: usize,
    ops_per_refstore_sync: u64,
    init_seed: Option<u64>,
    #[serde(default)]
    workload_seed: u64,
    #[serde(default)]
    use_remote_compaction: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct TomlFaultConfig {
    mode: String,
    min_blackbox_interval_secs: u64,
    max_blackbox_interval_secs: u64,
    failpoint_error_rate: f64,
    #[serde(default)]
    failpoint_only: Option<String>,
    #[serde(default = "default_min_whitebox_interval_secs")]
    min_whitebox_interval_secs: u64,
    #[serde(default)]
    fp_kvengine_write_rate: f64,
    #[serde(default)]
    fp_kvengine_read_rate: f64,
    #[serde(default)]
    fp_kvengine_lifecycle_rate: f64,
    #[serde(default)]
    fp_s3_metadata_rate: f64,
    #[serde(default)]
    fp_s3_data_rate: f64,
    #[serde(default)]
    fp_rfengine_write_rate: f64,
}

impl TomlFaultConfig {
    fn failpoint_group_rates(&self) -> FailpointGroupRates {
        FailpointGroupRates {
            kvengine_write: self.fp_kvengine_write_rate,
            kvengine_read: self.fp_kvengine_read_rate,
            kvengine_lifecycle: self.fp_kvengine_lifecycle_rate,
            s3_metadata: self.fp_s3_metadata_rate,
            s3_data: self.fp_s3_data_rate,
            rfengine_write: self.fp_rfengine_write_rate,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct TomlOperationsConfig {
    #[serde(default)]
    write_only: bool,
    #[serde(default)]
    disable_normal_ops: bool,
    #[serde(default = "default_op_mix_put_pct")]
    op_mix_put_pct: u32,
    #[serde(default = "default_op_mix_get_pct")]
    op_mix_get_pct: u32,
    #[serde(default = "default_op_mix_delete_pct")]
    op_mix_delete_pct: u32,
    #[serde(default = "default_op_mix_scan_pct")]
    op_mix_scan_pct: u32,
    #[serde(default = "default_op_mix_batch_get_pct")]
    op_mix_batch_get_pct: u32,
    #[serde(default = "default_write_batch_min")]
    write_batch_min: usize,
    #[serde(default = "default_write_batch_max")]
    write_batch_max: usize,
    ingest_one_in: u64,
    flush_one_in: u64,
    compaction_one_in: u64,
    split_one_in: u64,
    merge_one_in: u64,
    scan_one_in: u64,
    scan_max_limit: usize,
    batch_get_one_in: u64,
    batch_get_size: usize,
    batch_split_one_in: u64,
    batch_split_size: usize,
}

#[derive(Debug, Serialize, Deserialize)]
struct TomlPathsConfig {
    data_dir: String,
    refstore_path: String,
    pending_dir: String,
    log_allowlist_path: Option<String>,
}

impl From<TomlStressConfig> for StressConfig {
    fn from(toml: TomlStressConfig) -> Self {
        let fault_mode = match toml.fault.mode.as_str() {
            "blackbox" => FaultMode::blackbox_only(),
            "whitebox" => FaultMode::whitebox_only(),
            "all" => FaultMode::all(),
            "none" => FaultMode::none(),
            _ => FaultMode::blackbox_only(),
        };
        let key_distribution =
            KeyDistribution::from_str(&toml.test.key_distribution).unwrap_or_default();
        let value_size_min = if toml.test.value_size_min == 0 {
            toml.test.value_size
        } else {
            toml.test.value_size_min
        };
        let value_size_max = if toml.test.value_size_max == 0 {
            toml.test.value_size
        } else {
            toml.test.value_size_max
        };

        Self {
            duration: Duration::from_secs(toml.test.duration_secs),
            gc_interval: Duration::from_secs(toml.test.gc_interval_secs),
            dfs_gc_interval: Duration::from_secs(toml.test.dfs_gc_interval_secs),
            local_file_gc_interval: Duration::from_secs(toml.test.local_file_gc_interval_secs),
            local_file_gc_timeout: Duration::from_secs(toml.test.local_file_gc_timeout_secs),
            dfs_gc_start_time_safe_interval: Duration::from_secs(
                toml.test.dfs_gc_start_time_safe_interval_secs,
            ),
            dfs_gc_lifetime: (toml.test.dfs_gc_lifetime_secs > 0)
                .then(|| Duration::from_secs(toml.test.dfs_gc_lifetime_secs)),
            threads: toml.test.threads,
            key_range: toml.test.key_range,
            shared_key_range: toml.test.shared_key_range,
            key_distribution,
            hot_key_percent: toml.test.hot_key_percent,
            hot_op_percent: toml.test.hot_op_percent,
            zipf_exponent: toml.test.zipf_exponent,
            enable_blob: toml.test.enable_blob,
            enable_blob_overridden: true,
            value_size: value_size_max,
            value_size_min,
            value_size_max,
            batch_size: toml.test.batch_size,
            write_batch_min: toml.operations.write_batch_min,
            write_batch_max: toml.operations.write_batch_max,
            ops_per_refstore_sync: toml.test.ops_per_refstore_sync,
            init_seed: toml.test.init_seed,
            workload_seed: toml.test.workload_seed,
            min_blackbox_interval: Duration::from_secs(toml.fault.min_blackbox_interval_secs),
            max_blackbox_interval: Duration::from_secs(toml.fault.max_blackbox_interval_secs),
            fault_mode,
            failpoint_error_rate: toml.fault.failpoint_error_rate,
            failpoint_only: toml.fault.failpoint_only.clone(),
            failpoint_group_rates: toml.fault.failpoint_group_rates(),
            min_whitebox_interval: Duration::from_secs(toml.fault.min_whitebox_interval_secs),
            ingest_one_in: toml.operations.ingest_one_in,
            flush_one_in: toml.operations.flush_one_in,
            compaction_one_in: toml.operations.compaction_one_in,
            split_one_in: toml.operations.split_one_in,
            merge_one_in: toml.operations.merge_one_in,
            scan_one_in: toml.operations.scan_one_in,
            scan_max_limit: toml.operations.scan_max_limit,
            batch_get_one_in: toml.operations.batch_get_one_in,
            batch_get_size: toml.operations.batch_get_size,
            batch_split_one_in: toml.operations.batch_split_one_in,
            batch_split_size: toml.operations.batch_split_size,
            write_only: toml.operations.write_only,
            disable_normal_ops: toml.operations.disable_normal_ops,
            op_mix_put_pct: toml.operations.op_mix_put_pct,
            op_mix_get_pct: toml.operations.op_mix_get_pct,
            op_mix_delete_pct: toml.operations.op_mix_delete_pct,
            op_mix_scan_pct: toml.operations.op_mix_scan_pct,
            op_mix_batch_get_pct: toml.operations.op_mix_batch_get_pct,
            data_dir: PathBuf::from(toml.paths.data_dir),
            refstore_path: PathBuf::from(toml.paths.refstore_path),
            pending_dir: PathBuf::from(toml.paths.pending_dir),
            log_allowlist_path: toml.paths.log_allowlist_path.map(PathBuf::from),
            use_remote_compaction: toml.test.use_remote_compaction,
        }
    }
}

impl From<StressConfig> for TomlStressConfig {
    fn from(config: StressConfig) -> Self {
        let fault_mode_str = if config.fault_mode.blackbox && config.fault_mode.whitebox {
            "all"
        } else if config.fault_mode.whitebox {
            "whitebox"
        } else if config.fault_mode.blackbox {
            "blackbox"
        } else {
            "none"
        };

        Self {
            test: TomlTestConfig {
                duration_secs: config.duration.as_secs(),
                gc_interval_secs: config.gc_interval.as_secs(),
                dfs_gc_interval_secs: config.dfs_gc_interval.as_secs(),
                local_file_gc_interval_secs: config.local_file_gc_interval.as_secs(),
                local_file_gc_timeout_secs: config.local_file_gc_timeout.as_secs(),
                dfs_gc_start_time_safe_interval_secs: config
                    .dfs_gc_start_time_safe_interval
                    .as_secs(),
                dfs_gc_lifetime_secs: config.dfs_gc_lifetime.map(|d| d.as_secs()).unwrap_or(0),
                threads: config.threads,
                key_range: config.key_range,
                value_size: config.value_size_max,
                value_size_min: config.value_size_min,
                value_size_max: config.value_size_max,
                shared_key_range: config.shared_key_range,
                key_distribution: config.key_distribution.as_str().to_string(),
                hot_key_percent: config.hot_key_percent,
                hot_op_percent: config.hot_op_percent,
                zipf_exponent: config.zipf_exponent,
                enable_blob: config.enable_blob,
                batch_size: config.batch_size,
                ops_per_refstore_sync: config.ops_per_refstore_sync,
                init_seed: config.init_seed,
                workload_seed: config.workload_seed,
                use_remote_compaction: config.use_remote_compaction,
            },
            fault: TomlFaultConfig {
                mode: fault_mode_str.to_string(),
                min_blackbox_interval_secs: config.min_blackbox_interval.as_secs(),
                max_blackbox_interval_secs: config.max_blackbox_interval.as_secs(),
                failpoint_error_rate: config.failpoint_error_rate,
                failpoint_only: config.failpoint_only.clone(),
                min_whitebox_interval_secs: config.min_whitebox_interval.as_secs(),
                fp_kvengine_write_rate: config.failpoint_group_rates.kvengine_write,
                fp_kvengine_read_rate: config.failpoint_group_rates.kvengine_read,
                fp_kvengine_lifecycle_rate: config.failpoint_group_rates.kvengine_lifecycle,
                fp_s3_metadata_rate: config.failpoint_group_rates.s3_metadata,
                fp_s3_data_rate: config.failpoint_group_rates.s3_data,
                fp_rfengine_write_rate: config.failpoint_group_rates.rfengine_write,
            },
            operations: TomlOperationsConfig {
                write_only: config.write_only,
                disable_normal_ops: config.disable_normal_ops,
                op_mix_put_pct: config.op_mix_put_pct,
                op_mix_get_pct: config.op_mix_get_pct,
                op_mix_delete_pct: config.op_mix_delete_pct,
                op_mix_scan_pct: config.op_mix_scan_pct,
                op_mix_batch_get_pct: config.op_mix_batch_get_pct,
                write_batch_min: config.write_batch_min,
                write_batch_max: config.write_batch_max,
                ingest_one_in: config.ingest_one_in,
                flush_one_in: config.flush_one_in,
                compaction_one_in: config.compaction_one_in,
                split_one_in: config.split_one_in,
                merge_one_in: config.merge_one_in,
                scan_one_in: config.scan_one_in,
                scan_max_limit: config.scan_max_limit,
                batch_get_one_in: config.batch_get_one_in,
                batch_get_size: config.batch_get_size,
                batch_split_one_in: config.batch_split_one_in,
                batch_split_size: config.batch_split_size,
            },
            paths: TomlPathsConfig {
                data_dir: config.data_dir.to_string_lossy().to_string(),
                refstore_path: config.refstore_path.to_string_lossy().to_string(),
                pending_dir: config.pending_dir.to_string_lossy().to_string(),
                log_allowlist_path: config
                    .log_allowlist_path
                    .map(|p| p.to_string_lossy().to_string()),
            },
        }
    }
}

fn default_write_batch_min() -> usize {
    50
}

fn default_write_batch_max() -> usize {
    100
}

fn default_key_distribution() -> String {
    "uniform".to_string()
}

fn default_gc_interval_secs() -> u64 {
    600
}

fn default_dfs_gc_interval_secs() -> u64 {
    300
}

fn default_local_file_gc_interval_secs() -> u64 {
    60
}

fn default_local_file_gc_timeout_secs() -> u64 {
    300
}

fn default_dfs_gc_start_time_safe_interval_secs() -> u64 {
    300
}

fn default_hot_key_percent() -> u32 {
    10
}

fn default_hot_op_percent() -> u32 {
    80
}

fn default_zipf_exponent() -> f64 {
    1.2
}

fn default_op_mix_put_pct() -> u32 {
    60
}

fn default_op_mix_get_pct() -> u32 {
    20
}

fn default_op_mix_delete_pct() -> u32 {
    20
}

fn default_op_mix_scan_pct() -> u32 {
    0
}

fn default_op_mix_batch_get_pct() -> u32 {
    0
}

fn default_min_whitebox_interval_secs() -> u64 {
    1
}

fn normalize_arg(arg: &str) -> String {
    arg.strip_prefix("--").unwrap_or(arg).to_string()
}

/// Collect stress test arguments from command line.
///
/// Looks for arguments after `--` in the format `--key=value`.
/// Falls back to STRESS_ARGS env var for backward compatibility.
pub fn stress_args_from_cmdline() -> Vec<String> {
    let args: Vec<String> = std::env::args().collect();

    // Find `--` separator (libtest convention)
    if let Some(sep_pos) = args.iter().position(|a| a == "--") {
        // Everything after `--` is our args
        return args[sep_pos + 1..]
            .iter()
            .filter(|a| a.starts_with("--") && a.contains('='))
            .map(|a| normalize_arg(a))
            .collect();
    }

    // Fallback: check STRESS_ARGS env var (for backward compatibility)
    stress_args_from_env()
}

fn stress_args_from_env() -> Vec<String> {
    std::env::var("STRESS_ARGS")
        .ok()
        .map(|value| value.split_whitespace().map(normalize_arg).collect())
        .unwrap_or_default()
}

fn parse_bool_arg(value: &str) -> Option<bool> {
    match value {
        "1" => Some(true),
        "0" => Some(false),
        _ => value.parse::<bool>().ok(),
    }
}
