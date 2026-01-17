// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{fs, path::PathBuf, time::Duration};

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
}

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

    /// Number of KV pairs per batch write operation.
    ///
    /// Higher values improve throughput by amortizing transaction overhead.
    /// Default: 50 (similar to test_random_all's batch size).
    pub batch_size: usize,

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

    /// Number of operations between DeleteRange operations (0 = disabled).
    ///
    /// Similar to RocksDB db_stress delrangepercent.
    pub delete_range_one_in: u64,

    /// Width of delete range intervals (number of keys to delete).
    ///
    /// Similar to RocksDB db_stress FLAGS_range_deletion_width.
    pub delete_range_width: u64,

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

    /// Fault injection mode.
    pub fault_mode: FaultMode,

    /// Seed for deterministic replay (None = auto-generate from timestamp).
    pub seed: Option<u64>,

    /// Failpoint error rate (e.g., 0.001 = 1 in 1000 operations).
    pub failpoint_error_rate: f64,

    /// Path to log validation allowlist file (TOML).
    pub log_allowlist_path: Option<PathBuf>,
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
            ops_per_refstore_sync: 1000, // Reduced sync frequency for higher throughput
            batch_size: 50,              // Batch 50 KVs per transaction for higher throughput
            // Background operation frequencies (lower = more frequent)
            ingest_one_in: 1000,
            flush_one_in: 1000,
            compaction_one_in: 1000,
            split_one_in: 100,          // More frequent for stress testing
            merge_one_in: 200,          // More frequent for stress testing
            delete_range_one_in: 1000,  // Similar to RocksDB db_stress default
            delete_range_width: 10,     // Similar to RocksDB FLAGS_range_deletion_width
            scan_one_in: 5000,          // Lower frequency to focus on write ops
            scan_max_limit: 100,       // Scan up to 100 keys per operation
            batch_get_one_in: 1000,    // BatchGet coverage without dominating workload
            batch_get_size: 16,        // Moderate batch size for snapshot reads
            batch_split_one_in: 1000,  // BatchSplit coverage without over-fragmenting
            batch_split_size: 3,       // 3 split keys -> 4 regions
            fault_mode: FaultMode::blackbox_only(),
            seed: None,
            failpoint_error_rate: 0.05, // 5% injection rate for visibility in short tests
            log_allowlist_path: None,
        }
    }
}

impl StressConfig {
    /// Parse config from environment variables (DEPRECATED: use from_args
    /// instead).
    #[deprecated(
        note = "Use from_args() instead. All config should be passed via command line arguments."
    )]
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

        if let Ok(val) = std::env::var("STRESS_INGEST_ONE_IN") {
            if let Ok(n) = val.parse::<u64>() {
                config.ingest_one_in = n;
            }
        }

        if let Ok(val) = std::env::var("STRESS_FLUSH_ONE_IN") {
            if let Ok(n) = val.parse::<u64>() {
                config.flush_one_in = n;
            }
        }

        if let Ok(val) = std::env::var("STRESS_COMPACTION_ONE_IN") {
            if let Ok(n) = val.parse::<u64>() {
                config.compaction_one_in = n;
            }
        }

        if let Ok(val) = std::env::var("STRESS_SPLIT_ONE_IN") {
            if let Ok(n) = val.parse::<u64>() {
                config.split_one_in = n;
            }
        }

        if let Ok(val) = std::env::var("STRESS_MERGE_ONE_IN") {
            if let Ok(n) = val.parse::<u64>() {
                config.merge_one_in = n;
            }
        }

        // Fault mode (passed as two booleans)
        let blackbox = std::env::var("STRESS_BLACKBOX")
            .map(|v| v == "1")
            .unwrap_or(true);
        let whitebox = std::env::var("STRESS_WHITEBOX")
            .map(|v| v == "1")
            .unwrap_or(false);
        config.fault_mode = FaultMode { blackbox, whitebox };

        if let Ok(val) = std::env::var("STRESS_SEED") {
            if let Ok(s) = val.parse::<u64>() {
                config.seed = Some(s);
            }
        }

        if let Ok(val) = std::env::var("STRESS_FAILPOINT_RATE") {
            if let Ok(rate) = val.parse::<f64>() {
                config.failpoint_error_rate = rate;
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
    /// - `batch_split_one_in=<n>`: Trigger batch-split every N ops (default: 1000,
    ///   0=disabled)
    /// - `batch_split_size=<n>`: Number of split keys per batch-split (default: 3)
    ///
    /// Example:
    /// ```sh
    /// cargo test -p tests --test stress test_stress -- duration=600 ingest_one_in=100
    /// ```
    pub fn from_args() -> Self {
        // Start with Default values (includes optimized split/merge/failpoint settings)
        let mut config = Self::default();

        for arg in std::env::args() {
            if let Some((key, value)) = arg.split_once('=') {
                match key {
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
                    "batch_size" => {
                        if let Ok(n) = value.parse::<usize>() {
                            config.batch_size = n;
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
                    "delete_range_one_in" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.delete_range_one_in = n;
                        }
                    }
                    "delete_range_width" => {
                        if let Ok(n) = value.parse::<u64>() {
                            config.delete_range_width = n;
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
                    "fault_mode" => {
                        config.fault_mode = match value {
                            "blackbox" => FaultMode::blackbox_only(),
                            "whitebox" => FaultMode::whitebox_only(),
                            "combined" => FaultMode::combined(),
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
                    _ => {}
                }
            }
        }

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
    threads: u32,
    key_range: u64,
    value_size: usize,
    batch_size: usize,
    ops_per_refstore_sync: u64,
    seed: Option<u64>,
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
    ingest_one_in: u64,
    flush_one_in: u64,
    compaction_one_in: u64,
    split_one_in: u64,
    merge_one_in: u64,
    delete_range_one_in: u64,
    delete_range_width: u64,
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
            _ => FaultMode::blackbox_only(),
        };

        Self {
            duration: Duration::from_secs(toml.test.duration_secs),
            threads: toml.test.threads,
            key_range: toml.test.key_range,
            value_size: toml.test.value_size,
            batch_size: toml.test.batch_size,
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
            delete_range_one_in: toml.operations.delete_range_one_in,
            delete_range_width: toml.operations.delete_range_width,
            scan_one_in: toml.operations.scan_one_in,
            scan_max_limit: toml.operations.scan_max_limit,
            batch_get_one_in: toml.operations.batch_get_one_in,
            batch_get_size: toml.operations.batch_get_size,
            batch_split_one_in: toml.operations.batch_split_one_in,
            batch_split_size: toml.operations.batch_split_size,
            data_dir: PathBuf::from(toml.paths.data_dir),
            refstore_path: PathBuf::from(toml.paths.refstore_path),
            pending_dir: PathBuf::from(toml.paths.pending_dir),
            log_allowlist_path: toml.paths.log_allowlist_path.map(PathBuf::from),
        }
    }
}

impl From<StressConfig> for TomlStressConfig {
    fn from(config: StressConfig) -> Self {
        let fault_mode_str = if config.fault_mode.blackbox && config.fault_mode.whitebox {
            "combined"
        } else if config.fault_mode.whitebox {
            "whitebox"
        } else {
            "blackbox"
        };

        Self {
            test: TomlTestConfig {
                duration_secs: config.duration.as_secs(),
                threads: config.threads,
                key_range: config.key_range,
                value_size: config.value_size,
                batch_size: config.batch_size,
                ops_per_refstore_sync: config.ops_per_refstore_sync,
                seed: config.seed,
            },
            fault: TomlFaultConfig {
                mode: fault_mode_str.to_string(),
                min_crash_interval_secs: config.min_crash_interval.as_secs(),
                max_crash_interval_secs: config.max_crash_interval.as_secs(),
                failpoint_error_rate: config.failpoint_error_rate,
            },
            operations: TomlOperationsConfig {
                ingest_one_in: config.ingest_one_in,
                flush_one_in: config.flush_one_in,
                compaction_one_in: config.compaction_one_in,
                split_one_in: config.split_one_in,
                merge_one_in: config.merge_one_in,
                delete_range_one_in: config.delete_range_one_in,
                delete_range_width: config.delete_range_width,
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
