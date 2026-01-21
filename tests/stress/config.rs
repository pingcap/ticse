// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::Result;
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
        Self {
            blackbox: false,
            whitebox: false,
        }
    }

    pub fn blackbox_only() -> Self {
        Self {
            blackbox: true,
            whitebox: false,
        }
    }

    pub fn whitebox_only() -> Self {
        Self {
            blackbox: false,
            whitebox: true,
        }
    }

    pub fn combined() -> Self {
        Self {
            blackbox: true,
            whitebox: true,
        }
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

    pub fn is_blackbox_only(&self) -> bool {
        self.blackbox && !self.whitebox
    }

    pub fn is_none(&self) -> bool {
        !self.blackbox && !self.whitebox
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyDistribution {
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

impl Default for KeyDistribution {
    fn default() -> Self {
        KeyDistribution::Uniform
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
    /// When shared_keyspace is enabled, this is the total key space shared by
    /// all threads.
    pub key_range: u64,

    /// Enable shared keyspace across threads (default: false).
    pub shared_keyspace: bool,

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
    pub min_crash_interval: Duration,

    /// Maximum interval between crashes.
    pub max_crash_interval: Duration,

    /// Grace period after worker spawn before crash timers start.
    ///
    /// This avoids killing the process before workload operations begin.
    pub startup_grace: Duration,

    /// Interval between explicit GC triggers (0 = disabled).
    pub gc_interval: Duration,

    /// Interval between DFS GC triggers via cse-ctl (0 = disabled).
    pub dfs_gc_interval: Duration,

    /// Interval between local file GC ticks.
    pub local_file_gc_interval: Duration,

    /// Age threshold for local file GC.
    pub local_file_gc_timeout: Duration,

    /// DFS GC start time safe interval.
    pub dfs_gc_start_time_safe_interval: Duration,

    /// DFS GC lifetime for permanently removing deleted files (None = disabled).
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

    /// Generate only write operations (Put/Delete), skip reads and background ops.
    pub write_only: bool,

    /// Operation mix percentages (sum must be 100).
    pub op_mix_put_pct: u32,
    pub op_mix_get_pct: u32,
    pub op_mix_delete_pct: u32,
    pub op_mix_scan_pct: u32,
    pub op_mix_batch_get_pct: u32,

    /// Fault injection mode.
    pub fault_mode: FaultMode,

    /// Seed for deterministic replay (None = auto-generate from timestamp).
    pub seed: Option<u64>,

    /// Failpoint error rate (e.g., 0.001 = 1 in 1000 operations).
    pub failpoint_error_rate: f64,

    /// Path to log validation allowlist file (TOML).
    pub log_allowlist_path: Option<PathBuf>,

    /// Require all enabled operations to trigger at least once.
    pub require_coverage: bool,

    /// Require at least two regions during the run.
    pub require_multi_region: bool,

    /// Require failpoint hits when whitebox injection is enabled.
    pub require_failpoint_hits: bool,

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
            threads: 4,
            key_range: 100_000,
            shared_keyspace: false,
            key_distribution: KeyDistribution::Uniform,
            hot_key_percent: 10,
            hot_op_percent: 80,
            zipf_exponent: 1.2,
            enable_blob: false,
            enable_blob_overridden: false,
            value_size: 1024,
            value_size_min: 1024,
            value_size_max: 1024,
            min_crash_interval: Duration::from_secs(5),
            max_crash_interval: Duration::from_secs(15),
            startup_grace: Duration::from_secs(1),
            gc_interval: Duration::from_secs(600),
            dfs_gc_interval: Duration::from_secs(600),
            local_file_gc_interval: Duration::from_secs(600),
            local_file_gc_timeout: Duration::from_secs(1800),
            dfs_gc_start_time_safe_interval: Duration::from_secs(3600),
            dfs_gc_lifetime: None,
            data_dir: PathBuf::from("/tmp/stress_test_data"),
            refstore_path: PathBuf::from("/tmp/stress_test_refstore"),
            pending_dir: PathBuf::from("/tmp/stress_test_pending"),
            ops_per_refstore_sync: 1000, // Reduced sync frequency for higher throughput
            batch_size: 50,              // Batch 50 KVs per transaction for higher throughput
            write_batch_min: 50,
            write_batch_max: 100,
            // Background operation frequencies (lower = more frequent)
            ingest_one_in: 1000,
            flush_one_in: 1000,
            compaction_one_in: 1000,
            split_one_in: 100,         // More frequent for stress testing
            merge_one_in: 200,         // More frequent for stress testing
            scan_one_in: 5000,         // Lower frequency to focus on write ops
            scan_max_limit: 100,       // Scan up to 100 keys per operation
            batch_get_one_in: 1000,    // BatchGet coverage without dominating workload
            batch_get_size: 16,        // Moderate batch size for snapshot reads
            batch_split_one_in: 1000,  // BatchSplit coverage without over-fragmenting
            batch_split_size: 3,       // 3 split keys -> 4 regions
            write_only: false,
            op_mix_put_pct: 60,
            op_mix_get_pct: 20,
            op_mix_delete_pct: 20,
            op_mix_scan_pct: 0,
            op_mix_batch_get_pct: 0,
            fault_mode: FaultMode::blackbox_only(),
            seed: None,
            failpoint_error_rate: 0.05, // 5% injection rate for visibility in short tests
            log_allowlist_path: Some(
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("stress/log_allowlist.toml"),
            ),
            require_coverage: false,
            require_multi_region: false,
            require_failpoint_hits: false,
            use_remote_compaction: false,
        }
    }
}

impl StressConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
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
        if self.min_crash_interval > self.max_crash_interval {
            anyhow::bail!(
                "min_crash_interval must be <= max_crash_interval: min={:?}, max={:?}",
                self.min_crash_interval,
                self.max_crash_interval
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
        if self.dfs_gc_interval > Duration::ZERO && find_cse_ctl().is_none() {
            anyhow::bail!(
                "dfs_gc_interval is set but cse-ctl not found; ensure cse-ctl is in PATH"
            );
        }
        if self.fault_mode.is_whitebox()
            && self.failpoint_error_rate > 0.0
            && !cfg!(feature = "failpoints")
        {
            anyhow::bail!("whitebox failpoints require --features failpoints");
        }
        if self.require_failpoint_hits && !cfg!(feature = "failpoints") {
            anyhow::bail!("require_failpoint_hits requires --features failpoints");
        }
        let op_mix_sum = self.op_mix_put_pct
            + self.op_mix_get_pct
            + self.op_mix_delete_pct
            + self.op_mix_scan_pct
            + self.op_mix_batch_get_pct;
        if op_mix_sum != 100 {
            anyhow::bail!(
                "op_mix percentages must sum to 100: sum={}",
                op_mix_sum
            );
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
                    anyhow::bail!(
                        "hot_op_percent must be in 1..=100: {}",
                        self.hot_op_percent
                    );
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
    /// Uses `key=value` format to avoid conflicts with libtest's argument
    /// parser.
    ///
    /// Supported arguments (after `--`):
    /// - `config=<path>`: Load config from TOML file
    /// - `duration=<secs>`: Total test duration (default: 30)
    /// - `crash_interval=<secs>`: Crash interval in seconds (default: 5-10)
    /// - `startup_grace_secs=<secs>`: Grace period before crash timers start
    /// - `startup_grace_ms=<ms>`: Grace period before crash timers start
    /// - `gc_interval_secs=<secs>`: GC trigger interval in seconds (0 = disabled)
    /// - `dfs_gc_interval_secs=<secs>`: DFS GC trigger interval (0 = disabled)
    /// - `local_file_gc_interval_secs=<secs>`: Local file GC tick interval
    /// - `local_file_gc_timeout_secs=<secs>`: Local file GC timeout
    /// - `dfs_gc_start_time_safe_interval_secs=<secs>`: DFS GC start time safe interval
    /// - `dfs_gc_lifetime_secs=<secs>`: DFS GC lifetime (0 = disabled)
    /// - `threads=<n>`: Number of worker threads (default: 2)
    /// - `key_range=<n>`: Key range per thread (default: 100000)
    /// - `shared_keyspace=<true|false>`: Share keyspace across threads
    /// - `key_distribution=<uniform|hot|zipf>`: Key distribution mode
    /// - `enable_blob=<true|false>`: Enable blob table for default keyspace
    /// - `hot_key_percent=<n>`: Percent of keys in hot set (hot mode)
    /// - `hot_op_percent=<n>`: Percent of ops hitting hot set (hot mode)
    /// - `zipf_exponent=<n>`: Zipf exponent (zipf mode)
    /// - `value_size=<n>`: Legacy fixed value size in bytes
    /// - `value_size_min=<n>`: Minimum value size in bytes
    /// - `value_size_max=<n>`: Maximum value size in bytes
    /// - `data_dir=<path>`: Cluster data directory
    /// - `refstore_path=<path>`: RefStore directory
    /// - `pending_dir=<path>`: Pending directory
    /// - `ops_per_refstore_sync=<n>`: Ops before refstore sync (default: 100)
    /// - `ingest_one_in=<n>`: Trigger ingest every N ops (default: 200,
    ///   0=disabled)
    /// - `flush_one_in=<n>`: Trigger flush every N ops (default: 300,
    ///   0=disabled)
    /// - `compaction_one_in=<n>`: Trigger compaction every N ops (default: 500,
    ///   0=disabled)
    /// - `batch_get_one_in=<n>`: Trigger batch-get every N ops (default: 1000,
    ///   0=disabled)
    /// - `batch_get_size=<n>`: Number of keys per batch-get (default: 16)
    /// - `batch_split_one_in=<n>`: Trigger batch-split every N ops (default:
    ///   1000, 0=disabled)
    /// - `batch_split_size=<n>`: Number of split keys per batch-split (default:
    ///   3)
    /// - `write_batch_min=<n>`: Minimum write batch size (default: 50)
    /// - `write_batch_max=<n>`: Maximum write batch size (default: 100)
    /// - `write_only=<true|false>`: Only Put/Delete, skip reads/background ops
    /// - `op_mix_put_pct=<n>`: Put percent in normal op mix
    /// - `op_mix_get_pct=<n>`: Get percent in normal op mix
    /// - `op_mix_delete_pct=<n>`: Delete percent in normal op mix
    /// - `op_mix_scan_pct=<n>`: Scan percent in normal op mix
    /// - `op_mix_batch_get_pct=<n>`: BatchGet percent in normal op mix
    /// - `require_coverage=<true|false>`: Fail if enabled ops never trigger
    /// - `require_multi_region=<true|false>`: Fail if regions stay at 1
    /// - `require_failpoint_hits=<true|false>`: Fail if no failpoint hits
    ///
    /// Example:
    /// ```sh
    /// # Command line arguments
    /// cargo test -p tests --test stress test_stress -- duration=600 fault_mode=whitebox
    ///
    /// # Using config file
    /// cargo test -p tests --test stress test_stress -- config=/path/to/config.toml
    /// ```
    pub fn from_args() -> Self {
        let args: Vec<String> = std::env::args().collect();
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
                            config.min_crash_interval = Duration::from_secs(secs.saturating_sub(5));
                            config.max_crash_interval = Duration::from_secs(secs.saturating_add(5));
                        }
                    }
                    "startup_grace_secs" | "startup_grace" => {
                        if let Ok(secs) = value.parse::<u64>() {
                            config.startup_grace = Duration::from_secs(secs);
                        }
                    }
                    "startup_grace_ms" => {
                        if let Ok(ms) = value.parse::<u64>() {
                            config.startup_grace = Duration::from_millis(ms);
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
                    "dfs_gc_start_time_safe_interval_secs"
                    | "dfs_gc_start_time_safe_interval" => {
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
                    "shared_keyspace" => {
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
                            config.shared_keyspace = flag;
                        }
                    }
                    "require_coverage" => {
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
                            config.require_coverage = flag;
                        }
                    }
                    "require_multi_region" => {
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
                            config.require_multi_region = flag;
                        }
                    }
                    "require_failpoint_hits" => {
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
                            config.require_failpoint_hits = flag;
                        }
                    }
                    "key_distribution" => {
                        if let Some(dist) = KeyDistribution::from_str(value) {
                            config.key_distribution = dist;
                        }
                    }
                    "enable_blob" => {
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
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
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
                            config.write_only = flag;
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
                            "combined" => FaultMode::combined(),
                            "none" => FaultMode::none(),
                            _ => config.fault_mode,
                        };
                    }
                    "seed" => {
                        if let Ok(s) = value.parse::<u64>() {
                            config.seed = Some(s);
                        }
                    }
                    "failpoint_rate" => {
                        if let Ok(rate) = value.parse::<f64>() {
                            config.failpoint_error_rate = rate;
                        }
                    }
                    "log_allowlist" => {
                        config.log_allowlist_path = Some(PathBuf::from(value));
                    }
                    "use_remote_compaction" => {
                        let parsed = match value {
                            "1" => Some(true),
                            "0" => Some(false),
                            _ => value.parse::<bool>().ok(),
                        };
                        if let Some(flag) = parsed {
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
    /// 1. Generates seed if not specified
    /// 2. Randomizes enable_blob based on seed if not explicitly set
    /// 3. Saves the complete configuration to data_dir/stress-test.toml
    pub fn finalize_and_save(&mut self, data_dir: &Path) -> Result<()> {
        // Generate seed if not set
        if self.seed.is_none() {
            let seed = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs();
            self.seed = Some(seed);
            info!("Generated seed from timestamp"; "seed" => seed);
        }

        // Randomize enable_blob if not explicitly set
        if !self.enable_blob_overridden {
            let seed = self.seed.unwrap_or(0);
            self.enable_blob = seed % 2 == 0;
            self.enable_blob_overridden = true;
            info!(
                "Randomized blob table setting";
                "enable_blob" => self.enable_blob,
                "seed" => seed
            );
        }

        // Save to TOML
        let config_path = data_dir.join("stress-test.toml");
        self.save_toml(&config_path)?;
        info!("Config saved"; "path" => ?config_path);

        Ok(())
    }

    /// Check if config was loaded from a file (config=<path> argument).
    pub fn has_config_file_arg() -> bool {
        std::env::args().any(|arg| arg.starts_with("config="))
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
    #[serde(default = "default_startup_grace_secs")]
    startup_grace_secs: u64,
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
    shared_keyspace: bool,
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
    seed: Option<u64>,
    #[serde(default)]
    require_coverage: bool,
    #[serde(default)]
    require_multi_region: bool,
    #[serde(default)]
    require_failpoint_hits: bool,
    #[serde(default)]
    use_remote_compaction: bool,
}

#[derive(Debug, Serialize, Deserialize)]
struct TomlFaultConfig {
    mode: String,
    min_crash_interval_secs: u64,
    max_crash_interval_secs: u64,
    failpoint_error_rate: f64,
}

#[derive(Debug, Serialize, Deserialize)]
struct TomlOperationsConfig {
    #[serde(default)]
    write_only: bool,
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
            "combined" => FaultMode::combined(),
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
            startup_grace: Duration::from_secs(toml.test.startup_grace_secs),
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
            shared_keyspace: toml.test.shared_keyspace,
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
            seed: toml.test.seed,
            min_crash_interval: Duration::from_secs(toml.fault.min_crash_interval_secs),
            max_crash_interval: Duration::from_secs(toml.fault.max_crash_interval_secs),
            fault_mode,
            failpoint_error_rate: toml.fault.failpoint_error_rate,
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
            op_mix_put_pct: toml.operations.op_mix_put_pct,
            op_mix_get_pct: toml.operations.op_mix_get_pct,
            op_mix_delete_pct: toml.operations.op_mix_delete_pct,
            op_mix_scan_pct: toml.operations.op_mix_scan_pct,
            op_mix_batch_get_pct: toml.operations.op_mix_batch_get_pct,
            data_dir: PathBuf::from(toml.paths.data_dir),
            refstore_path: PathBuf::from(toml.paths.refstore_path),
            pending_dir: PathBuf::from(toml.paths.pending_dir),
            log_allowlist_path: toml.paths.log_allowlist_path.map(PathBuf::from),
            require_coverage: toml.test.require_coverage,
            require_multi_region: toml.test.require_multi_region,
            require_failpoint_hits: toml.test.require_failpoint_hits,
            use_remote_compaction: toml.test.use_remote_compaction,
        }
    }
}

impl From<StressConfig> for TomlStressConfig {
    fn from(config: StressConfig) -> Self {
        let fault_mode_str = if config.fault_mode.blackbox && config.fault_mode.whitebox {
            "combined"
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
                startup_grace_secs: config.startup_grace.as_secs(),
                gc_interval_secs: config.gc_interval.as_secs(),
                dfs_gc_interval_secs: config.dfs_gc_interval.as_secs(),
                local_file_gc_interval_secs: config.local_file_gc_interval.as_secs(),
                local_file_gc_timeout_secs: config.local_file_gc_timeout.as_secs(),
                dfs_gc_start_time_safe_interval_secs: config
                    .dfs_gc_start_time_safe_interval
                    .as_secs(),
                dfs_gc_lifetime_secs: config
                    .dfs_gc_lifetime
                    .map(|d| d.as_secs())
                    .unwrap_or(0),
                threads: config.threads,
                key_range: config.key_range,
                value_size: config.value_size_max,
                value_size_min: config.value_size_min,
                value_size_max: config.value_size_max,
                shared_keyspace: config.shared_keyspace,
                key_distribution: config.key_distribution.as_str().to_string(),
                hot_key_percent: config.hot_key_percent,
                hot_op_percent: config.hot_op_percent,
                zipf_exponent: config.zipf_exponent,
                enable_blob: config.enable_blob,
                batch_size: config.batch_size,
                ops_per_refstore_sync: config.ops_per_refstore_sync,
                seed: config.seed,
                require_coverage: config.require_coverage,
                require_multi_region: config.require_multi_region,
                require_failpoint_hits: config.require_failpoint_hits,
                use_remote_compaction: config.use_remote_compaction,
            },
            fault: TomlFaultConfig {
                mode: fault_mode_str.to_string(),
                min_crash_interval_secs: config.min_crash_interval.as_secs(),
                max_crash_interval_secs: config.max_crash_interval.as_secs(),
                failpoint_error_rate: config.failpoint_error_rate,
            },
            operations: TomlOperationsConfig {
                write_only: config.write_only,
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

fn default_startup_grace_secs() -> u64 {
    1
}

fn default_dfs_gc_interval_secs() -> u64 {
    600
}

fn default_local_file_gc_interval_secs() -> u64 {
    600
}

fn default_local_file_gc_timeout_secs() -> u64 {
    1800
}

fn default_dfs_gc_start_time_safe_interval_secs() -> u64 {
    3600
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

fn find_cse_ctl() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("CARGO_BIN_EXE_cse-ctl") {
        let candidate = PathBuf::from(path);
        if candidate.exists() {
            return Some(candidate);
        }
    }
    if let Some(paths) = std::env::var_os("PATH") {
        for path in std::env::split_paths(&paths) {
            let candidate = path.join("cse-ctl");
            if candidate.exists() {
                return Some(candidate);
            }
        }
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(debug_dir) = exe.parent().and_then(|p| p.parent()) {
            let candidate = debug_dir.join("cse-ctl");
            if candidate.exists() {
                return Some(candidate);
            }
        }
    }
    None
}
