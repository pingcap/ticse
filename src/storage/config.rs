// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

//! Storage configuration.

use std::{
    borrow::ToOwned,
    cmp::max,
    convert::TryFrom,
    error::Error,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use engine_rocks::raw::{Cache, LRUCacheOptions, MemoryAllocator};
use file_system::{IoPriority, IoRateLimitMode, IoRateLimiter, IoType};
use kvengine::config::{
    DEFAULT_HARD_REGION_MEM_USAGE_LIMIT_MB, DEFAULT_MAX_REGION_SPEED_LIMIT_MB_PER_SEC,
    DEFAULT_MIN_REGION_SPEED_LIMIT_MB_PER_SEC, DEFAULT_SOFT_REGION_MEM_USAGE_LIMIT_MB,
};
use kvproto::kvrpcpb::ApiVersion;
use libc::c_int;
use online_config::OnlineConfig;
use tidb_query_common::storage::scanner::{
    DEFAULT_RANGE_SCAN_MAX_TIME_SLICE_US, ScanRescheduleOptions,
};
use tikv_util::{
    config::{self, AbsoluteOrPercentSize, ReadableDuration, ReadableSize},
    sys::SysQuota,
};

use crate::config::{BLOCK_CACHE_RATE, MIN_BLOCK_CACHE_SHARD_SIZE};

pub const DEFAULT_DATA_DIR: &str = "./";
const DEFAULT_GC_RATIO_THRESHOLD: f64 = 1.1;
const DEFAULT_MAX_KEY_SIZE: usize = 8 * 1024;
pub const DEFAULT_RANGE_SCAN_RESCHEDULE_CHECK_KEYS: usize = 32;
pub const DEFAULT_BATCH_GET_FAIRNESS_CHECKPOINT_KEYS: usize = 32;
pub const DEFAULT_CLOUD_STORE_FAIR_CPU_CHECKPOINT_ENTRIES: usize = 512;
const MIN_RANGE_SCAN_MAX_TIME_SLICE_US: u64 = 100;
const MAX_RANGE_SCAN_MAX_TIME_SLICE_US: u64 = 100_000;
const DEFAULT_SCHED_CONCURRENCY: usize = 1024 * 512;
const MAX_SCHED_CONCURRENCY: usize = 2 * 1024 * 1024;
// the minimal thread count of scheduler-worker-pool
pub const SCHED_MIN_WORKER_POOL_SIZE: usize = 4;

/// Startup policy for fairness in the separated YATP write scheduler.
#[derive(Clone, Copy, Serialize, Deserialize, Debug, PartialEq, Eq)]
#[serde(default, rename_all = "kebab-case")]
pub struct SchedulerKeyspaceFairnessConfig {
    pub enabled: bool,
    /// Charge poll wall time instead of thread CPU time, matching the read
    /// pool.
    pub use_wall_time: bool,
    /// Small reservation charged before each poll and reconciled afterward.
    pub slice_precharge_us: u64,
    /// Cooperative poll slice. Zero disables checkpoints for queue-only tests.
    pub max_time_slice_us: u64,
}

impl Default for SchedulerKeyspaceFairnessConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            use_wall_time: true,
            slice_precharge_us: 100,
            max_time_slice_us: tikv_util::task_reschedule::DEFAULT_MAX_TIME_SLICE_US,
        }
    }
}

impl SchedulerKeyspaceFairnessConfig {
    fn validate(&self) -> Result<(), Box<dyn Error>> {
        // Keep concurrent reservations small relative to the fair queue's
        // one-second virtual-time lag. Corrections cannot undo its watermark.
        if self.slice_precharge_us > 10_000 {
            return Err(
                "storage.scheduler-keyspace-fairness.slice-precharge-us must be at most 10000"
                    .into(),
            );
        }
        if self.max_time_slice_us != 0 && !(100..=100_000).contains(&self.max_time_slice_us) {
            return Err("storage.scheduler-keyspace-fairness.max-time-slice-us must be 0 or between 100 and 100000".into());
        }
        Ok(())
    }
}

// According to "Little's law", assuming you can write 100MB per
// second, and it takes about 100ms to process the write requests
// on average, in that situation the writing bytes estimated 10MB,
// here we use 100MB as default value for tolerate 1s latency.
// NOTE: Enlarge the default value to 1024MB to tolerate larger throughput.
const DEFAULT_SCHED_PENDING_WRITE_MB: u64 = 1024;

const DEFAULT_RESERVED_SPACE_GB: u64 = 5;
const DEFAULT_RESERVED_RAFT_SPACE_GB: u64 = 1;

/// Percentage of total system memory used to derive the default soft & hard
/// limits for flow-control store memory usage when no explicit limit is
/// provided.
pub const SOFT_STORE_MEM_LIMIT_RATE: f64 = 0.15;
pub const HARD_STORE_MEM_LIMIT_RATE: f64 = 0.2;

// In tests, we've observed 1.2M entries in the TxnStatusCache. We
// conservatively set the limit to 5M entries in total.
// As TxnStatusCache have 128 slots by default. We round it to 5.12M.
// This consumes at most around 300MB memory theoretically, but usually it's
// much less as it's hard to see the capacity being used up.
const DEFAULT_TXN_STATUS_CACHE_CAPACITY: usize = 40_000 * 128;
const DEFAULT_MAX_TXN_FILE_LOCKS_PER_REGION: usize = 32;

const DEFAULT_ACTION_ON_INVALID_MAX_TS_UPDATE: &str = "panic";
#[cfg(any(test, feature = "testexport"))]
const DEFAULT_EXTRA_CF_SCAN_MODE: &str = "both";
#[cfg(not(any(test, feature = "testexport")))]
const DEFAULT_EXTRA_CF_SCAN_MODE: &str = "pruned";

/// Selects how EXTRA_CF conflict checks scan their underlying datasets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtraCfScanMode {
    /// Scan every dataset using the pre-pruning implementation.
    Legacy = 0,
    /// Prune immutable datasets that cannot contain a conflict.
    Pruned = 1,
    /// Run both implementations and panic if their results differ.
    ///
    /// This mode is available only in test and `testexport` builds.
    Both = 2,
}

impl Default for ExtraCfScanMode {
    fn default() -> Self {
        if cfg!(any(test, feature = "testexport")) {
            Self::Both
        } else {
            Self::Pruned
        }
    }
}

impl ExtraCfScanMode {
    /// Returns the value used in configuration and metric labels.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::Pruned => "pruned",
            Self::Both => "both",
        }
    }

    fn both_allowed_by_build() -> bool {
        cfg!(any(test, feature = "testexport"))
    }
}

impl TryFrom<&str> for ExtraCfScanMode {
    type Error = Box<dyn Error>;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "legacy" => Ok(Self::Legacy),
            "pruned" => Ok(Self::Pruned),
            "both" if Self::both_allowed_by_build() => Ok(Self::Both),
            "both" => Err(
                "storage.extra-cf-scan-mode=both is only allowed in test/testexport builds".into(),
            ),
            _ => {
                let allowed = if Self::both_allowed_by_build() {
                    "\"legacy\", \"pruned\", or \"both\""
                } else {
                    "\"legacy\" or \"pruned\""
                };
                Err(
                    format!("storage.extra-cf-scan-mode must be one of {allowed}, got {value}")
                        .into(),
                )
            }
        }
    }
}

impl TryFrom<String> for ExtraCfScanMode {
    type Error = Box<dyn Error>;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_from(value.as_str())
    }
}

fn default_scheduler_worker_pool_size(cpu_quota: f64) -> usize {
    // For example, a 16-core TiDB X machine reserves one core for sidecars,
    // leaving a 15-core quota for TiKV.
    const RESERVED_CPU_CORES: f64 = 1.0;

    // TiDB X reserves one machine core for sidecars. Add it back before applying
    // the original floor-based worker calculation.
    (((cpu_quota + RESERVED_CPU_CORES) / 2.0).floor() as usize).clamp(1, 8)
}

/// A request-local snapshot of the online read reschedule intervals.
///
/// Callers should take one snapshot when a request starts so an online update
/// does not change checkpoint intervals partway through that request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadRescheduleOptions {
    /// Number of range-scan keys between caller-owned reschedule checks.
    pub range_scan_reschedule_check_keys: usize,
    /// Wall time a range-scan coroutine may run between yields on the legacy
    /// path, used when no cooperative safe-point context is active.
    pub range_scan_max_time_slice_us: u64,
    /// Number of BatchGet keys between fair-CPU checkpoints.
    pub batch_get_fairness_checkpoint_keys: usize,
    /// Number of physical iterator entries between cooperative checkpoints in
    /// bottom-level CloudStore scans and the storage-backed KV ScanLock path.
    /// Zero disables checkpoints in both paths.
    pub cloud_store_fair_cpu_checkpoint_entries: usize,
}

impl Default for ReadRescheduleOptions {
    fn default() -> Self {
        Self {
            range_scan_reschedule_check_keys: DEFAULT_RANGE_SCAN_RESCHEDULE_CHECK_KEYS,
            range_scan_max_time_slice_us: DEFAULT_RANGE_SCAN_MAX_TIME_SLICE_US,
            batch_get_fairness_checkpoint_keys: DEFAULT_BATCH_GET_FAIRNESS_CHECKPOINT_KEYS,
            cloud_store_fair_cpu_checkpoint_entries:
                DEFAULT_CLOUD_STORE_FAIR_CPU_CHECKPOINT_ENTRIES,
        }
    }
}

impl ReadRescheduleOptions {
    /// Returns the rescheduling policy a range scan should use.
    pub fn range_scan(&self) -> ScanRescheduleOptions {
        ScanRescheduleOptions {
            check_keys: self.range_scan_reschedule_check_keys,
            max_time_slice: Duration::from_micros(self.range_scan_max_time_slice_us),
        }
    }
}

/// Shared runtime state for the online read reschedule intervals.
///
/// The atomics are shared by Storage, the coprocessor endpoint, and the online
/// config manager. Hot read loops use [`Self::snapshot`] instead of loading
/// these atomics on every iteration.
#[derive(Clone, Debug)]
pub struct ReadRescheduleConfig {
    range_scan_reschedule_check_keys: Arc<AtomicUsize>,
    range_scan_max_time_slice_us: Arc<AtomicU64>,
    batch_get_fairness_checkpoint_keys: Arc<AtomicUsize>,
    cloud_store_fair_cpu_checkpoint_entries: Arc<AtomicUsize>,
}

impl ReadRescheduleConfig {
    /// Creates runtime state initialized from the persisted storage config.
    pub fn new(config: &Config) -> Self {
        Self::from_options(ReadRescheduleOptions {
            range_scan_reschedule_check_keys: config.range_scan_reschedule_check_keys,
            range_scan_max_time_slice_us: config.range_scan_max_time_slice_us,
            batch_get_fairness_checkpoint_keys: config.batch_get_fairness_checkpoint_keys,
            cloud_store_fair_cpu_checkpoint_entries: config.cloud_store_fair_cpu_checkpoint_entries,
        })
    }

    fn from_options(options: ReadRescheduleOptions) -> Self {
        Self {
            range_scan_reschedule_check_keys: Arc::new(AtomicUsize::new(
                options.range_scan_reschedule_check_keys,
            )),
            range_scan_max_time_slice_us: Arc::new(AtomicU64::new(
                options.range_scan_max_time_slice_us,
            )),
            batch_get_fairness_checkpoint_keys: Arc::new(AtomicUsize::new(
                options.batch_get_fairness_checkpoint_keys,
            )),
            cloud_store_fair_cpu_checkpoint_entries: Arc::new(AtomicUsize::new(
                options.cloud_store_fair_cpu_checkpoint_entries,
            )),
        }
    }

    /// Returns a stable copy of all intervals for one read request.
    pub fn snapshot(&self) -> ReadRescheduleOptions {
        ReadRescheduleOptions {
            range_scan_reschedule_check_keys: self
                .range_scan_reschedule_check_keys
                .load(Ordering::Relaxed),
            range_scan_max_time_slice_us: self.range_scan_max_time_slice_us.load(Ordering::Relaxed),
            batch_get_fairness_checkpoint_keys: self
                .batch_get_fairness_checkpoint_keys
                .load(Ordering::Relaxed),
            cloud_store_fair_cpu_checkpoint_entries: self
                .cloud_store_fair_cpu_checkpoint_entries
                .load(Ordering::Relaxed),
        }
    }

    pub(crate) fn set_range_scan_reschedule_check_keys(&self, value: usize) {
        self.range_scan_reschedule_check_keys
            .store(value, Ordering::Relaxed);
    }

    pub(crate) fn set_range_scan_max_time_slice_us(&self, value: u64) {
        self.range_scan_max_time_slice_us
            .store(value, Ordering::Relaxed);
    }

    pub(crate) fn set_batch_get_fairness_checkpoint_keys(&self, value: usize) {
        self.batch_get_fairness_checkpoint_keys
            .store(value, Ordering::Relaxed);
    }

    pub(crate) fn set_cloud_store_fair_cpu_checkpoint_entries(&self, value: usize) {
        self.cloud_store_fair_cpu_checkpoint_entries
            .store(value, Ordering::Relaxed);
    }
}

impl Default for ReadRescheduleConfig {
    fn default() -> Self {
        Self::from_options(ReadRescheduleOptions::default())
    }
}

/// Shared state for storage settings that can change online.
#[derive(Clone, Debug)]
pub struct StorageRuntimeConfig {
    read_reschedule: ReadRescheduleConfig,
    enable_get_in_read_pool: Arc<AtomicBool>,
}

impl StorageRuntimeConfig {
    /// Creates runtime state initialized from the persisted storage config.
    pub fn new(config: &Config) -> Self {
        Self {
            read_reschedule: ReadRescheduleConfig::new(config),
            enable_get_in_read_pool: Arc::new(AtomicBool::new(config.enable_get_in_read_pool)),
        }
    }

    /// Returns the shared online read-reschedule configuration.
    pub fn read_reschedule(&self) -> &ReadRescheduleConfig {
        &self.read_reschedule
    }

    /// Whether a transactional point get should run entirely on the read pool
    /// when keyspace fairness is disabled.
    pub fn enable_get_in_read_pool(&self) -> bool {
        self.enable_get_in_read_pool.load(Ordering::Relaxed)
    }

    pub(crate) fn set_enable_get_in_read_pool(&self, value: bool) {
        self.enable_get_in_read_pool.store(value, Ordering::Relaxed);
    }
}

impl Default for StorageRuntimeConfig {
    fn default() -> Self {
        Self::new(&Config::default())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Config {
    #[online_config(skip)]
    pub data_dir: String,
    // Replaced by `GcConfig.ratio_threshold`. Keep it for backward compatibility.
    #[online_config(skip)]
    pub gc_ratio_threshold: f64,
    #[online_config(skip)]
    pub max_key_size: usize,
    /// Number of range-scan keys between reschedule checks. Zero disables
    /// checkpoints owned by the range-scan caller.
    pub range_scan_reschedule_check_keys: usize,
    /// Wall time a range-scan coroutine may run between yields on the legacy
    /// path. It applies only when keyspace fairness is not installing a
    /// poll-scoped slice for the request.
    pub range_scan_max_time_slice_us: u64,
    /// Number of BatchGet keys between fair-CPU checkpoints. Zero disables
    /// checkpoints owned by the BatchGet loop.
    pub batch_get_fairness_checkpoint_keys: usize,
    /// Number of physical iterator entries between cooperative checkpoints in
    /// bottom-level CloudStore scans and the storage-backed KV ScanLock path.
    /// Zero disables checkpoints in both paths.
    pub cloud_store_fair_cpu_checkpoint_entries: usize,
    #[online_config(skip)]
    pub scheduler_concurrency: usize,
    pub scheduler_worker_pool_size: usize,
    #[online_config(skip)]
    pub scheduler_low_priority_worker_pool_size: Option<usize>,
    #[online_config(skip)]
    pub scheduler_background_worker_pool_size: usize,
    #[online_config(skip)]
    pub scheduler_pending_write_threshold: ReadableSize,
    #[online_config(skip)]
    pub use_separated_scheduler_pool: bool,
    #[online_config(skip)]
    pub scheduler_use_tokio: bool,
    /// Runs the entire storage-side transactional KvGet task on the read pool.
    /// Keyspace fairness takes precedence and always uses the fair read pool.
    pub enable_get_in_read_pool: bool,
    #[online_config(skip)]
    // Reserve disk space to make tikv would have enough space to compact when disk is full.
    pub reserve_space: ReadableSize,
    #[online_config(skip)]
    pub reserve_raft_space: ReadableSize,
    /// Ingest and restore reject available space below both this threshold and
    /// `low_space_threshold_max`. Percentages use the latest disk capacity.
    #[online_config(skip)]
    pub low_space_threshold: AbsoluteOrPercentSize,
    /// Absolute upper bound on the ingest and restore low-space threshold.
    #[online_config(skip)]
    pub low_space_threshold_max: ReadableSize,
    #[online_config(skip)]
    pub enable_async_apply_prewrite: bool,
    /// Interval to batch async region-level resolve-lock requests.
    ///
    /// Setting this to 0 disables the async resolve-lock path. Requests marked
    /// with `is_async` then fall back to the ordinary region-level resolve
    /// path.
    pub scheduler_async_resolve_lock_batch_interval: ReadableDuration,
    pub max_txn_file_locks_per_region: usize,
    /// Tracks transactions against backup timestamps so backup barriers can
    /// wait for in-flight commit records.
    #[online_config(skip)]
    pub check_backup_ts: bool,
    #[online_config(skip)]
    pub api_version: u8,
    #[online_config(skip)]
    pub enable_ttl: bool,
    /// Selects the dataset scan implementation for EXTRA_CF conflict checks.
    pub extra_cf_scan_mode: String,
    #[online_config(skip)]
    pub background_error_recovery_window: ReadableDuration,
    // Deprecated for nextgen.
    /// Interval to check TTL for all SSTs,
    pub ttl_check_poll_interval: ReadableDuration,
    #[online_config(skip)]
    pub txn_status_cache_capacity: usize,
    /// Startup-only allowlist for detailed write-path diagnostics (at most 16
    /// keyspaces).
    #[online_config(skip)]
    pub write_path_metrics_keyspaces: Vec<u32>,
    /// Independent of read-pool fairness, write admission and diagnostic
    /// metrics.
    #[online_config(skip)]
    pub scheduler_keyspace_fairness: SchedulerKeyspaceFairnessConfig,
    // TODO: next-gen's flow-control parameters (for kvengine) does not
    // support online config currently.
    #[online_config(submodule)]
    pub flow_control: FlowControlConfig,
    #[online_config(submodule)]
    pub write_admission: WriteAdmissionConfig,
    // TODO: Do not support online config currently.
    #[online_config(submodule)]
    pub block_cache: BlockCacheConfig,
    #[online_config(submodule)]
    pub io_rate_limit: IoRateLimitConfig,
    #[online_config(submodule)]
    pub max_ts: MaxTsConfig,
}

impl Default for Config {
    fn default() -> Config {
        let cpu_num = SysQuota::cpu_cores_quota();
        Config {
            data_dir: DEFAULT_DATA_DIR.to_owned(),
            gc_ratio_threshold: DEFAULT_GC_RATIO_THRESHOLD,
            max_key_size: DEFAULT_MAX_KEY_SIZE,
            range_scan_reschedule_check_keys: DEFAULT_RANGE_SCAN_RESCHEDULE_CHECK_KEYS,
            range_scan_max_time_slice_us: DEFAULT_RANGE_SCAN_MAX_TIME_SLICE_US,
            batch_get_fairness_checkpoint_keys: DEFAULT_BATCH_GET_FAIRNESS_CHECKPOINT_KEYS,
            cloud_store_fair_cpu_checkpoint_entries:
                DEFAULT_CLOUD_STORE_FAIR_CPU_CHECKPOINT_ENTRIES,
            scheduler_concurrency: DEFAULT_SCHED_CONCURRENCY,
            scheduler_worker_pool_size: default_scheduler_worker_pool_size(cpu_num),
            scheduler_low_priority_worker_pool_size: None,
            scheduler_background_worker_pool_size: 1,
            scheduler_pending_write_threshold: ReadableSize::mb(DEFAULT_SCHED_PENDING_WRITE_MB),
            // Addresses the issue where burst read traffic can impact
            // write latency and vice versa. See #3892.
            use_separated_scheduler_pool: true,
            scheduler_use_tokio: true,
            scheduler_keyspace_fairness: SchedulerKeyspaceFairnessConfig::default(),
            enable_get_in_read_pool: false,
            reserve_space: ReadableSize::gb(DEFAULT_RESERVED_SPACE_GB),
            reserve_raft_space: ReadableSize::gb(DEFAULT_RESERVED_RAFT_SPACE_GB),
            low_space_threshold: AbsoluteOrPercentSize::Percent(10.),
            low_space_threshold_max: ReadableSize::gb(200),
            enable_async_apply_prewrite: false,
            scheduler_async_resolve_lock_batch_interval: ReadableDuration::millis(500),
            max_txn_file_locks_per_region: DEFAULT_MAX_TXN_FILE_LOCKS_PER_REGION,
            check_backup_ts: true,
            api_version: 1,
            enable_ttl: false,
            extra_cf_scan_mode: DEFAULT_EXTRA_CF_SCAN_MODE.to_owned(),
            ttl_check_poll_interval: ReadableDuration::hours(12),
            txn_status_cache_capacity: DEFAULT_TXN_STATUS_CACHE_CAPACITY,
            flow_control: FlowControlConfig::default(),
            write_admission: WriteAdmissionConfig::default(),
            write_path_metrics_keyspaces: Vec::new(),
            block_cache: BlockCacheConfig::default(),
            io_rate_limit: IoRateLimitConfig::default(),
            background_error_recovery_window: ReadableDuration::hours(1),
            max_ts: MaxTsConfig::default(),
        }
    }
}

impl Config {
    pub(crate) fn adjust_cpu_limited_worker_counts(&mut self, cpu_cores_quota: f64) {
        let limit = std::cmp::max(SCHED_MIN_WORKER_POOL_SIZE, cpu_cores_quota as usize);
        if self.scheduler_worker_pool_size > limit {
            warn!(
                "configured thread pool size exceeds its limit, adjusting to the limit";
                "config" => "storage.scheduler-worker-pool-size",
                "configured" => self.scheduler_worker_pool_size,
                "limit" => limit,
            );
            self.scheduler_worker_pool_size = limit;
        }
        if self.scheduler_background_worker_pool_size > limit {
            warn!(
                "configured thread pool size exceeds its limit, adjusting to the limit";
                "config" => "storage.scheduler-background-worker-pool-size",
                "configured" => self.scheduler_background_worker_pool_size,
                "limit" => limit,
            );
            self.scheduler_background_worker_pool_size = limit;
        }
    }

    pub fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        if self.data_dir != DEFAULT_DATA_DIR {
            self.data_dir = config::canonicalize_path(&self.data_dir)?
        }
        if self.scheduler_concurrency > MAX_SCHED_CONCURRENCY {
            warn!(
                "TiKV has optimized latch since v4.0, so it is not necessary to set large schedule \
                concurrency. To save memory, change it from {:?} to {:?}",
                self.scheduler_concurrency, MAX_SCHED_CONCURRENCY
            );
            self.scheduler_concurrency = MAX_SCHED_CONCURRENCY;
        }
        if !(MIN_RANGE_SCAN_MAX_TIME_SLICE_US..=MAX_RANGE_SCAN_MAX_TIME_SLICE_US)
            .contains(&self.range_scan_max_time_slice_us)
        {
            return Err(format!(
                "storage.range-scan-max-time-slice-us should be between {} and {}",
                MIN_RANGE_SCAN_MAX_TIME_SLICE_US, MAX_RANGE_SCAN_MAX_TIME_SLICE_US
            )
            .into());
        }
        if !matches!(self.api_version, 1 | 2) {
            return Err("storage.api_version can only be set to 1 or 2.".into());
        }
        ExtraCfScanMode::try_from(self.extra_cf_scan_mode.as_str())?;
        if self.api_version == 2 && !self.enable_ttl {
            return Err(
                "storage.enable_ttl must be true in API V2 because API V2 forces to enable TTL."
                    .into(),
            );
        };
        // max worker pool size should be at least 4.
        let max_pool_size = std::cmp::max(
            SCHED_MIN_WORKER_POOL_SIZE,
            SysQuota::cpu_cores_quota() as usize,
        );
        if self.scheduler_worker_pool_size == 0 || self.scheduler_worker_pool_size > max_pool_size {
            return Err(
                format!(
                    "storage.scheduler_worker_pool_size should be greater than 0 and less than or equal to {}",
                    max_pool_size
                ).into()
            );
        }
        if self.scheduler_low_priority_worker_pool_size.is_none() {
            let pool_size = std::cmp::max(1, self.scheduler_worker_pool_size / 4);
            self.scheduler_low_priority_worker_pool_size = Some(pool_size);
        }
        self.flow_control.validate()?;
        self.scheduler_keyspace_fairness.validate()?;
        if self.scheduler_keyspace_fairness.enabled
            && (!self.use_separated_scheduler_pool || self.scheduler_use_tokio)
        {
            return Err("storage.scheduler-keyspace-fairness requires use-separated-scheduler-pool=true and scheduler-use-tokio=false".into());
        }
        self.write_admission.validate()?;
        self.write_admission
            .store_inflight_command_limit(self.scheduler_worker_pool_size)?;
        if self.write_path_metrics_keyspaces.len() > tracker::write_path::MAX_KEYSPACES {
            return Err(
                "storage.write-path-metrics-keyspaces supports at most 16 keyspaces".into(),
            );
        }
        self.io_rate_limit.validate()?;

        if self.scheduler_background_worker_pool_size == 0
            || self.scheduler_background_worker_pool_size > max_pool_size
        {
            return Err(
                format!(
                    "storage.scheduler_background_worker_pool_size should be greater than 0 and less than or equal to {}",
                    max_pool_size
                ).into()
            );
        }
        self.max_ts.validate()?;

        Ok(())
    }

    pub fn api_version(&self) -> ApiVersion {
        match self.api_version {
            1 if self.enable_ttl => ApiVersion::V1ttl,
            1 => ApiVersion::V1,
            2 => ApiVersion::V2,
            _ => unreachable!(),
        }
    }

    pub fn set_api_version(&mut self, api_version: ApiVersion) {
        match api_version {
            ApiVersion::V1 => {
                self.api_version = 1;
                self.enable_ttl = false;
            }
            ApiVersion::V1ttl => {
                self.api_version = 1;
                self.enable_ttl = true;
            }
            ApiVersion::V2 => {
                self.api_version = 2;
                self.enable_ttl = true;
            }
        }
    }

    /// Returns the validated EXTRA_CF scan mode.
    #[inline]
    pub fn extra_cf_scan_mode(&self) -> ExtraCfScanMode {
        ExtraCfScanMode::try_from(self.extra_cf_scan_mode.as_str())
            .expect("storage.extra_cf_scan_mode should be validated before use")
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct FlowControlConfig {
    // do not support online config currently for next-gen.
    #[online_config(skip)]
    pub enable: bool,
    #[online_config(skip)]
    pub soft_pending_compaction_bytes_limit: ReadableSize,
    #[online_config(skip)]
    pub hard_pending_compaction_bytes_limit: ReadableSize,
    #[online_config(skip)]
    pub memtables_threshold: u64,
    #[online_config(skip)]
    pub l0_files_threshold: u64,

    // Store level flow controls:
    /// Execute the Store memtable limiter when flow control is enabled.
    /// Disabling this leaves Region limiters and the Store memory thresholds
    /// used by write-admission feedback and diagnostics unchanged.
    #[online_config(skip)]
    pub store_limiter_enabled: bool,
    #[online_config(skip)]
    pub soft_store_mem_limit: Option<ReadableSize>,
    #[online_config(skip)]
    pub hard_store_mem_limit: Option<ReadableSize>,

    // Region level flow controls:
    #[online_config(skip)]
    pub soft_region_mem_limit: ReadableSize,
    #[online_config(skip)]
    pub hard_region_mem_limit: ReadableSize,
    // Region level flow controls for L0 table size, defaults to the same as soft_region_mem_limit.
    #[online_config(skip)]
    pub soft_region_l0table_size_limit: Option<ReadableSize>,
    // Region level flow controls for L0 table size, defaults to the same as hard_region_mem_limit.
    #[online_config(skip)]
    pub hard_region_l0table_size_limit: Option<ReadableSize>,
    // Max speed limit of single region when size of memory usage reaches `soft_region_mem_limit`,
    // per second.
    #[online_config(skip)]
    pub max_region_speed_limit: ReadableSize,
    // Min speed limit of single region when size of memory usage reaches `hard_region_mem_limit`,
    // per second.
    #[online_config(skip)]
    pub min_region_speed_limit: ReadableSize,
}

impl Default for FlowControlConfig {
    fn default() -> FlowControlConfig {
        FlowControlConfig {
            enable: true,
            soft_pending_compaction_bytes_limit: ReadableSize::gb(192),
            hard_pending_compaction_bytes_limit: ReadableSize::gb(1024),
            memtables_threshold: 5,
            l0_files_threshold: 20,
            store_limiter_enabled: true,
            soft_store_mem_limit: None,
            hard_store_mem_limit: None,
            soft_region_mem_limit: ReadableSize::mb(DEFAULT_SOFT_REGION_MEM_USAGE_LIMIT_MB),
            hard_region_mem_limit: ReadableSize::mb(DEFAULT_HARD_REGION_MEM_USAGE_LIMIT_MB),
            soft_region_l0table_size_limit: None,
            hard_region_l0table_size_limit: None,
            max_region_speed_limit: ReadableSize::mb(DEFAULT_MAX_REGION_SPEED_LIMIT_MB_PER_SEC),
            min_region_speed_limit: ReadableSize::mb(DEFAULT_MIN_REGION_SPEED_LIMIT_MB_PER_SEC),
        }
    }
}

impl FlowControlConfig {
    pub fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        let total_mem = SysQuota::memory_limit_in_bytes() as f64;
        if self.soft_store_mem_limit.is_none() {
            let limit = (total_mem * SOFT_STORE_MEM_LIMIT_RATE) as u64;
            self.soft_store_mem_limit = Some(ReadableSize(limit));
        }
        if self.hard_store_mem_limit.is_none() {
            let limit = (total_mem * HARD_STORE_MEM_LIMIT_RATE) as u64;
            self.hard_store_mem_limit = Some(ReadableSize(limit));
        }
        if self.soft_store_mem_limit.unwrap() > self.hard_store_mem_limit.unwrap() {
            return Err(
                    "storage.flow-control.soft-store-mem-limit should be less than or equal to storage.flow-control.hard-store-mem-limit."
                        .into(),
                );
        }

        if self.soft_region_mem_limit.0 > self.hard_region_mem_limit.0 {
            return Err(
                    "storage.flow-control.soft-region-mem-limit should be less than or equal to storage.flow-control.hard-region-mem-limit."
                        .into(),
                );
        }
        if self.min_region_speed_limit.0 > self.max_region_speed_limit.0 {
            return Err(
                    "storage.flow-control.min-region-speed-limit should be less than or equal to storage.flow-control.max-region-speed-limit."
                        .into(),
                );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct BlockCacheConfig {
    #[online_config(skip)]
    pub shared: bool,
    pub capacity: Option<ReadableSize>,
    #[online_config(skip)]
    pub num_shard_bits: i32,
    #[online_config(skip)]
    pub strict_capacity_limit: bool,
    #[online_config(skip)]
    pub high_pri_pool_ratio: f64,
    #[online_config(skip)]
    pub memory_allocator: Option<String>,
}

impl Default for BlockCacheConfig {
    fn default() -> BlockCacheConfig {
        BlockCacheConfig {
            shared: true,
            capacity: Some(Self::default_capacity()),
            num_shard_bits: 6,
            strict_capacity_limit: false,
            high_pri_pool_ratio: 0.8,
            memory_allocator: Some(String::from("nodump")),
        }
    }
}

impl BlockCacheConfig {
    pub fn default_capacity() -> ReadableSize {
        let total_mem = SysQuota::memory_limit_in_bytes();
        ReadableSize(((total_mem as f64) * BLOCK_CACHE_RATE) as u64)
    }

    fn adjust_shard_bits(&self, capacity: usize) -> i32 {
        let max_shard_count = capacity / MIN_BLOCK_CACHE_SHARD_SIZE;
        if max_shard_count < (2 << self.num_shard_bits) {
            max((max_shard_count as f64).log2() as i32, 1)
        } else {
            self.num_shard_bits
        }
    }

    pub fn build_shared_cache(&self) -> Option<Cache> {
        if !self.shared {
            return None;
        }
        let capacity = match self.capacity {
            None => Self::default_capacity().0 as usize,
            Some(c) => c.0 as usize,
        };
        let mut cache_opts = LRUCacheOptions::new();
        cache_opts.set_capacity(capacity);
        cache_opts.set_num_shard_bits(self.adjust_shard_bits(capacity) as c_int);
        cache_opts.set_strict_capacity_limit(self.strict_capacity_limit);
        cache_opts.set_high_pri_pool_ratio(self.high_pri_pool_ratio);
        if let Some(allocator) = self.new_memory_allocator() {
            cache_opts.set_memory_allocator(allocator);
        }
        Some(Cache::new_lru_cache(cache_opts))
    }

    fn new_memory_allocator(&self) -> Option<MemoryAllocator> {
        if let Some(ref alloc) = self.memory_allocator {
            match alloc.as_str() {
                #[cfg(feature = "jemalloc")]
                "nodump" => match MemoryAllocator::new_jemalloc_memory_allocator() {
                    Ok(allocator) => {
                        return Some(allocator);
                    }
                    Err(e) => {
                        warn!(
                            "Create jemalloc nodump allocator for block cache failed: {}, continue with default allocator",
                            e
                        );
                    }
                },
                "" => {}
                other => {
                    warn!(
                        "Memory allocator {} is not supported, continue with default allocator",
                        other
                    );
                }
            }
        };
        None
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct IoRateLimitConfig {
    pub max_bytes_per_sec: ReadableSize,
    #[online_config(skip)]
    pub mode: IoRateLimitMode,
    /// When this flag is off, high-priority IOs are counted but not limited.
    /// Default set to false because the optimal throughput target provided
    /// by user might not be the maximum available bandwidth. For
    /// multi-tenancy use case, this flag should be turned on.
    #[online_config(skip)]
    pub strict: bool,
    pub foreground_read_priority: IoPriority,
    pub foreground_write_priority: IoPriority,
    pub flush_priority: IoPriority,
    pub level_zero_compaction_priority: IoPriority,
    pub compaction_priority: IoPriority,
    pub replication_priority: IoPriority,
    pub load_balance_priority: IoPriority,
    pub gc_priority: IoPriority,
    pub import_priority: IoPriority,
    pub export_priority: IoPriority,
    pub other_priority: IoPriority,
}

impl Default for IoRateLimitConfig {
    fn default() -> IoRateLimitConfig {
        IoRateLimitConfig {
            max_bytes_per_sec: ReadableSize::mb(0),
            mode: IoRateLimitMode::WriteOnly,
            strict: true,
            foreground_read_priority: IoPriority::High,
            foreground_write_priority: IoPriority::High,
            flush_priority: IoPriority::High,
            level_zero_compaction_priority: IoPriority::Medium,
            compaction_priority: IoPriority::Low,
            replication_priority: IoPriority::High,
            load_balance_priority: IoPriority::High,
            gc_priority: IoPriority::High,
            import_priority: IoPriority::Medium,
            export_priority: IoPriority::Medium,
            other_priority: IoPriority::High,
        }
    }
}

impl IoRateLimitConfig {
    pub fn build(&self, enable_statistics: bool) -> IoRateLimiter {
        let limiter = IoRateLimiter::new(self.mode, self.strict, enable_statistics);
        limiter.set_io_rate_limit(self.max_bytes_per_sec.0 as usize);
        limiter.set_io_priority(IoType::ForegroundRead, self.foreground_read_priority);
        limiter.set_io_priority(IoType::ForegroundWrite, self.foreground_write_priority);
        limiter.set_io_priority(IoType::Flush, self.flush_priority);
        limiter.set_io_priority(
            IoType::LevelZeroCompaction,
            self.level_zero_compaction_priority,
        );
        limiter.set_io_priority(IoType::Compaction, self.compaction_priority);
        limiter.set_io_priority(IoType::Replication, self.replication_priority);
        limiter.set_io_priority(IoType::LoadBalance, self.load_balance_priority);
        limiter.set_io_priority(IoType::Gc, self.gc_priority);
        limiter.set_io_priority(IoType::Import, self.import_priority);
        limiter.set_io_priority(IoType::Export, self.export_priority);
        limiter.set_io_priority(IoType::Other, self.other_priority);
        limiter
    }

    fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        if self.other_priority != IoPriority::High {
            warn!(
                "Occasionally some critical IO operations are tagged as IOType::Other, \
                  e.g. IOs are fired from unmanaged threads, thread-local type storage exceeds \
                  capacity. To be on the safe side, change priority for IOType::Other from \
                  {:?} to {:?}",
                self.other_priority,
                IoPriority::High
            );
            self.other_priority = IoPriority::High;
        }
        if self.gc_priority != self.foreground_write_priority {
            warn!(
                "GC writes are merged with foreground writes. To avoid priority inversion, change \
                  priority for IOType::Gc from {:?} to {:?}",
                self.gc_priority, self.foreground_write_priority,
            );
            self.gc_priority = self.foreground_write_priority;
        }
        if self.mode != IoRateLimitMode::WriteOnly {
            return Err(
                "storage.io-rate-limit.mode other than write-only is not supported.".into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct MaxTsConfig {
    /// Maximum max_ts deviation allowed from PD TSO
    pub max_drift: ReadableDuration,
    /// How often to refresh the max_ts limit from PD
    #[online_config(skip)]
    pub cache_sync_interval: ReadableDuration,
    pub action_on_invalid_update: String,
}

impl Default for MaxTsConfig {
    fn default() -> Self {
        Self {
            max_drift: ReadableDuration::secs(60),
            cache_sync_interval: ReadableDuration::secs(15),
            action_on_invalid_update: DEFAULT_ACTION_ON_INVALID_MAX_TS_UPDATE.to_owned(),
        }
    }
}

impl MaxTsConfig {
    fn validate(&mut self) -> Result<(), Box<dyn Error>> {
        if self.max_drift <= self.cache_sync_interval {
            let msg = format!(
                "storage.max-ts.max-drift {:?} is smaller than or equal to storage.max-ts.cache-sync-interval {:?}",
                self.max_drift, self.cache_sync_interval,
            );
            error!("{}", msg);
            return Err(msg.into());
        }

        if let Err(e) = concurrency_manager::ActionOnInvalidMaxTs::try_from(
            self.action_on_invalid_update.as_str(),
        ) {
            error!(
                "storage.max-ts.action-on-invalid-update is set to an invalid value {}, \
                change to action panic",
                self.action_on_invalid_update,
            );
            return Err(e.into());
        }

        Ok(())
    }
}

/// An optional startup policy for pacing one keyspace's foreground grants.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub struct TenantWriteCeilingConfig {
    pub keyspace_id: u32,
    /// Relative admission cost per second, not physical WAL bytes per second.
    pub cost_per_sec: u64,
    /// Maximum accumulated credit while the keyspace is idle.
    pub burst: ReadableDuration,
}

/// Experimental Store-local admission feedback. Cost rates use the admission
/// model, never WAL bytes. Every active keyspace has the same nominal
/// guarantee.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "kebab-case", deny_unknown_fields)]
pub struct DynamicWriteCeilingConfig {
    pub enabled: bool,
    pub initial_store_admission_cost_per_sec: u64,
    pub tenant_guarantee_cost_per_sec: u64,
    pub guarantee_eligible_command_cost_threshold: u64,
    /// Credit retained for one tenant's private guarantee. This may be wider
    /// than the elastic window without allowing an offender to borrow the
    /// extra private capacity.
    pub tenant_guarantee_burst_window: ReadableDuration,
    /// Credit retained for shared elastic work. Keep this short so one tenant
    /// cannot turn idle Store capacity into a large downstream batch.
    pub elastic_burst_window: ReadableDuration,
    pub large_command_debt_limit_window: ReadableDuration,
    pub admission_command_cost_limit: u64,
    pub raft_io_persist_latency_pressure_threshold: ReadableDuration,
    pub raft_io_persist_latency_recovery_threshold: ReadableDuration,
    pub raft_io_queue_wait_pressure_threshold: ReadableDuration,
    pub raft_io_queue_wait_recovery_threshold: ReadableDuration,
    pub raft_io_stall_age_threshold: ReadableDuration,
    /// Fraction of the TiKV cgroup/system memory quota. Full memory stops
    /// require this pressure together with stalled flush/reclamation.
    pub process_memory_emergency_usage_ratio: f64,
}

impl Default for DynamicWriteCeilingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            initial_store_admission_cost_per_sec: 200 * 1024 * 1024,
            tenant_guarantee_cost_per_sec: 20 * 1024 * 1024,
            guarantee_eligible_command_cost_threshold: 64 * 1024,
            tenant_guarantee_burst_window: ReadableDuration::millis(50),
            elastic_burst_window: ReadableDuration::millis(20),
            large_command_debt_limit_window: ReadableDuration::millis(20),
            admission_command_cost_limit: 8 * 1024 * 1024,
            raft_io_persist_latency_pressure_threshold: ReadableDuration::millis(1),
            raft_io_persist_latency_recovery_threshold: ReadableDuration::micros(500),
            raft_io_queue_wait_pressure_threshold: ReadableDuration::millis(1),
            raft_io_queue_wait_recovery_threshold: ReadableDuration::micros(500),
            raft_io_stall_age_threshold: ReadableDuration::millis(10),
            process_memory_emergency_usage_ratio: 0.95,
        }
    }
}

impl DynamicWriteCeilingConfig {
    pub fn runtime(&self) -> Option<crate::storage::txn::write_admission::IoConfig> {
        use crate::storage::txn::write_admission::IoConfig as Config;
        self.enabled.then_some(Config {
            initial_rate: self.initial_store_admission_cost_per_sec as f64,
            guarantee_rate: self.tenant_guarantee_cost_per_sec as f64,
            guard_cost: self.guarantee_eligible_command_cost_threshold as f64,
            guarantee_burst: self.tenant_guarantee_burst_window.0,
            elastic_burst: self.elastic_burst_window.0,
            debt: self.large_command_debt_limit_window.0,
            max_command_cost: self.admission_command_cost_limit,
            persist_pressure: self.raft_io_persist_latency_pressure_threshold.0,
            persist_recovery: self.raft_io_persist_latency_recovery_threshold.0,
            queue_pressure: self.raft_io_queue_wait_pressure_threshold.0,
            queue_recovery: self.raft_io_queue_wait_recovery_threshold.0,
            stall: self.raft_io_stall_age_threshold.0,
            process_memory_emergency_ratio: self.process_memory_emergency_usage_ratio,
        })
    }

    fn validate(&self) -> Result<(), Box<dyn Error>> {
        if !self.process_memory_emergency_usage_ratio.is_finite()
            || self.process_memory_emergency_usage_ratio <= 0.0
            || self.process_memory_emergency_usage_ratio >= 1.0
        {
            return Err(
                "dynamic ceiling process-memory-emergency-usage-ratio must be in (0, 1)".into(),
            );
        }
        let finite_cost = |v: u64| v > 0 && v <= (1 << 53);
        if !finite_cost(self.initial_store_admission_cost_per_sec)
            || !finite_cost(self.tenant_guarantee_cost_per_sec)
            || !finite_cost(self.admission_command_cost_limit)
            || !finite_cost(self.guarantee_eligible_command_cost_threshold)
            || self.guarantee_eligible_command_cost_threshold > self.admission_command_cost_limit
        {
            return Err("dynamic ceiling rates and command costs must be in (0, 2^53], and the guarantee threshold must not exceed the command limit".into());
        }
        if self.tenant_guarantee_burst_window.0.is_zero()
            || self.tenant_guarantee_burst_window.0 > std::time::Duration::from_millis(100)
            || self.elastic_burst_window.0.is_zero()
            || self.elastic_burst_window.0 > std::time::Duration::from_millis(100)
            || self.large_command_debt_limit_window.0 > std::time::Duration::from_millis(100)
        {
            return Err("dynamic ceiling tenant-guarantee-burst-window and elastic-burst-window must be in (0, 100ms], large-command-debt-limit-window in [0, 100ms]".into());
        }
        if self.guarantee_eligible_command_cost_threshold as f64
            > self.tenant_guarantee_cost_per_sec as f64
                * self.tenant_guarantee_burst_window.0.as_secs_f64()
        {
            return Err("guarantee-eligible-command-cost-threshold must fit the nominal tenant guarantee burst".into());
        }
        for (low, high) in [
            (
                self.raft_io_persist_latency_recovery_threshold.0,
                self.raft_io_persist_latency_pressure_threshold.0,
            ),
            (
                self.raft_io_queue_wait_recovery_threshold.0,
                self.raft_io_queue_wait_pressure_threshold.0,
            ),
        ] {
            if low.is_zero() || low >= high || high >= self.raft_io_stall_age_threshold.0 {
                return Err(
                    "dynamic ceiling Raft IO thresholds require 0 < recovery < pressure < stall-age".into(),
                );
            }
        }
        if self.raft_io_stall_age_threshold.0 > std::time::Duration::from_secs(1) {
            return Err("dynamic ceiling raft-io-stall-age-threshold must be <= 1s".into());
        }
        Ok(())
    }
}

/// Store-local adaptive foreground-write admission. Resource byte caps derive
/// from scheduler_pending_write_threshold; command count scales with workers.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, OnlineConfig)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct WriteAdmissionConfig {
    /// off (default), dryrun (observations only), or auto (enforce admission).
    pub mode: String,
    /// Opt-in calibration metrics and transition logs; independent of mode.
    pub enable_detailed_diagnostics: bool,
    /// Granted foreground commands per scheduler worker, including latch and
    /// asynchronous write waits until true completion. Multiplied by the main
    /// scheduler worker count to form one Store-wide limit shared by keyspaces;
    /// this does not reserve capacity on individual workers. Separate in-flight
    /// byte and memory guards still apply.
    #[online_config(skip)]
    pub max_inflight_commands_per_worker: usize,
    /// Only for calibration tests: byte-equivalent cost per explicit key.
    /// Online changes require off/dryrun mode and drained Auto reservations.
    pub key_cost: u64,
    /// Only for calibration tests: byte-equivalent cost per scheduler command.
    /// Online changes require off/dryrun mode and drained Auto reservations.
    pub request_cost: u64,
    /// Maximum time retained before acquiring any scheduler latch.
    #[online_config(skip)]
    pub max_wait: ReadableDuration,
    #[online_config(skip)]
    pub dynamic_ceiling: DynamicWriteCeilingConfig,
    /// Startup-only experimental per-keyspace grant ceilings. Off/DryRun do
    /// not enforce them; Auto does, including while its Store budget is open.
    #[online_config(skip)]
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tenant_ceilings: Vec<TenantWriteCeilingConfig>,
}

impl Default for WriteAdmissionConfig {
    fn default() -> Self {
        let cost_model = crate::storage::txn::write_admission::CostModel::default();
        Self {
            mode: "off".to_owned(),
            enable_detailed_diagnostics: false,
            max_inflight_commands_per_worker: 4096,
            key_cost: cost_model.key_cost,
            request_cost: cost_model.request_cost,
            max_wait: ReadableDuration::secs(3),
            tenant_ceilings: vec![],
            dynamic_ceiling: DynamicWriteCeilingConfig::default(),
        }
    }
}

impl WriteAdmissionConfig {
    /// Derives the shared Store command limit from the main scheduler pool
    /// size. Rejects zero or overflowing limits instead of silently
    /// weakening the cap.
    pub fn store_inflight_command_limit(
        &self,
        scheduler_worker_pool_size: usize,
    ) -> Result<usize, Box<dyn Error>> {
        scheduler_worker_pool_size
            .checked_mul(self.max_inflight_commands_per_worker)
            .filter(|&limit| limit > 0)
            .ok_or_else(|| {
                "storage.write-admission.max-inflight-commands-per-worker times storage.scheduler-worker-pool-size must be positive and fit in usize".into()
            })
    }

    fn validate(&self) -> Result<(), Box<dyn Error>> {
        crate::storage::txn::write_admission::Mode::try_from(self.mode.as_str())?;
        if self.max_inflight_commands_per_worker == 0 {
            return Err(
                "storage.write-admission.max-inflight-commands-per-worker must be positive".into(),
            );
        }
        crate::storage::txn::write_admission::CostModel {
            key_cost: self.key_cost,
            request_cost: self.request_cost,
        }
        .validate()?;
        if self.max_wait.0.is_zero() || self.max_wait.0 > std::time::Duration::from_secs(60) {
            return Err("storage.write-admission.max-wait must be in (0s, 60s]".into());
        }
        self.dynamic_ceiling.validate()?;
        if self.dynamic_ceiling.enabled && !self.tenant_ceilings.is_empty() {
            return Err("dynamic ceiling and static tenant-ceilings are mutually exclusive".into());
        }
        if self.tenant_ceilings.len() > 16 {
            return Err(
                "storage.write-admission.tenant-ceilings supports at most 16 keyspaces".into(),
            );
        }
        let mut ids = std::collections::HashSet::new();
        for ceiling in &self.tenant_ceilings {
            if !ids.insert(ceiling.keyspace_id) {
                return Err(
                    "storage.write-admission.tenant-ceilings has duplicate keyspace IDs".into(),
                );
            }
            if ceiling.cost_per_sec == 0 || ceiling.cost_per_sec > (1 << 53) {
                return Err(
                    "storage.write-admission.tenant-ceilings cost-per-sec must be in (0, 2^53]"
                        .into(),
                );
            }
            if ceiling.burst.0.is_zero() || ceiling.burst.0 > std::time::Duration::from_secs(1) {
                return Err(
                    "storage.write-admission.tenant-ceilings burst must be in (0s, 1s]".into(),
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_store_limiter_switch_defaults_to_enabled_and_roundtrips() {
        let legacy: FlowControlConfig = toml::from_str("enable = true").unwrap();
        assert!(legacy.store_limiter_enabled);
        assert!(FlowControlConfig::default().store_limiter_enabled);

        let mut config: FlowControlConfig = toml::from_str(
            r#"
            enable = true
            store-limiter-enabled = false
            soft-store-mem-limit = "512MiB"
            hard-store-mem-limit = "1GiB"
            "#,
        )
        .unwrap();
        config.validate().unwrap();
        assert!(config.enable);
        assert!(!config.store_limiter_enabled);
        assert_eq!(config.soft_store_mem_limit, Some(ReadableSize::mb(512)));
        assert_eq!(config.hard_store_mem_limit, Some(ReadableSize::gb(1)));
        let encoded = toml::to_string(&config).unwrap();
        assert!(encoded.contains("store-limiter-enabled = false"));
        assert_eq!(
            toml::from_str::<FlowControlConfig>(&encoded).unwrap(),
            config
        );
    }

    #[test]
    fn test_disabled_store_limiter_still_derives_and_validates_memory_limits() {
        let mut config = FlowControlConfig {
            store_limiter_enabled: false,
            ..Default::default()
        };
        config.validate().unwrap();
        let total_mem = SysQuota::memory_limit_in_bytes() as f64;
        assert_eq!(
            config.soft_store_mem_limit,
            Some(ReadableSize((total_mem * SOFT_STORE_MEM_LIMIT_RATE) as u64))
        );
        assert_eq!(
            config.hard_store_mem_limit,
            Some(ReadableSize((total_mem * HARD_STORE_MEM_LIMIT_RATE) as u64))
        );

        config.soft_store_mem_limit = Some(ReadableSize::gb(2));
        config.hard_store_mem_limit = Some(ReadableSize::gb(1));
        assert!(config.validate().is_err());
        config.soft_store_mem_limit = Some(ReadableSize::mb(512));
        config.validate().unwrap();
        config.soft_region_mem_limit = ReadableSize::gb(2);
        config.hard_region_mem_limit = ReadableSize::gb(1);
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_write_admission_inflight_limit_config_roundtrip_and_rejects_zero() {
        let defaults = WriteAdmissionConfig::default();
        assert_eq!(defaults.max_inflight_commands_per_worker, 4096);
        let mut config: WriteAdmissionConfig =
            toml::from_str("mode = 'auto'\nmax-inflight-commands-per-worker = 512").unwrap();
        config.validate().unwrap();
        assert_eq!(config.max_inflight_commands_per_worker, 512);
        assert_eq!(config.store_inflight_command_limit(4).unwrap(), 2048);
        assert_eq!(
            toml::from_str::<WriteAdmissionConfig>(&toml::to_string(&config).unwrap()).unwrap(),
            config
        );
        config.max_inflight_commands_per_worker = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_write_admission_store_inflight_limit_scales_with_workers_and_rejects_overflow() {
        let config = WriteAdmissionConfig::default();
        for workers in [1, 4, 8] {
            assert_eq!(
                config.store_inflight_command_limit(workers).unwrap(),
                workers * 4096
            );
        }
        config.store_inflight_command_limit(0).unwrap_err();
        config.store_inflight_command_limit(usize::MAX).unwrap_err();

        let mut storage = Config::default();
        storage.write_admission.max_inflight_commands_per_worker = usize::MAX;
        storage.scheduler_worker_pool_size = 4;
        assert!(storage.validate().is_err());
    }

    #[test]
    fn test_write_admission_memory_emergency_config_is_finite_and_bounded() {
        let config: WriteAdmissionConfig = toml::from_str(
            "[dynamic-ceiling]\nenabled = true\nprocess-memory-emergency-usage-ratio = 0.96",
        )
        .unwrap();
        assert_eq!(
            config
                .dynamic_ceiling
                .runtime()
                .unwrap()
                .process_memory_emergency_ratio,
            0.96
        );
        config.validate().unwrap();
        for value in [0.0, 1.0, -0.1, f64::NAN, f64::INFINITY] {
            let mut invalid = config.clone();
            invalid.dynamic_ceiling.process_memory_emergency_usage_ratio = value;
            assert!(invalid.validate().is_err());
        }
        let encoded = toml::to_string(&config).unwrap();
        assert_eq!(
            toml::from_str::<WriteAdmissionConfig>(&encoded).unwrap(),
            config
        );
    }

    #[test]
    fn test_write_admission_dynamic_store_config_roundtrip_and_validation() {
        let mut config: WriteAdmissionConfig = toml::from_str(
            r#"
            mode = "auto"
            [dynamic-ceiling]
            enabled = true
            initial-store-admission-cost-per-sec = 209715200
            tenant-guarantee-cost-per-sec = 20971520
            guarantee-eligible-command-cost-threshold = 65536
            tenant-guarantee-burst-window = "50ms"
            elastic-burst-window = "20ms"
            large-command-debt-limit-window = "20ms"
            admission-command-cost-limit = 8388608
            raft-io-persist-latency-pressure-threshold = "1ms"
            raft-io-persist-latency-recovery-threshold = "500us"
            raft-io-queue-wait-pressure-threshold = "1ms"
            raft-io-queue-wait-recovery-threshold = "500us"
            raft-io-stall-age-threshold = "10ms"
        "#,
        )
        .unwrap();
        config.validate().unwrap();
        let encoded = toml::to_string(&config).unwrap();
        assert_eq!(
            toml::from_str::<WriteAdmissionConfig>(&encoded).unwrap(),
            config
        );
        let runtime = config.dynamic_ceiling.runtime().unwrap();
        assert_eq!(runtime.initial_rate, 209715200.0);
        assert_eq!(runtime.guarantee_rate, 20971520.0);
        assert_eq!(runtime.guard_cost, 65536.0);
        assert_eq!(runtime.max_command_cost, 8388608);
        assert_eq!(
            runtime.guarantee_burst,
            std::time::Duration::from_millis(50)
        );
        assert_eq!(runtime.elastic_burst, std::time::Duration::from_millis(20));
        assert_eq!(runtime.debt, std::time::Duration::from_millis(20));
        assert_eq!(
            runtime.persist_pressure,
            std::time::Duration::from_millis(1)
        );
        assert_eq!(
            runtime.queue_recovery,
            std::time::Duration::from_micros(500)
        );
        config.dynamic_ceiling.initial_store_admission_cost_per_sec = 0;
        assert!(config.validate().is_err());
        config.dynamic_ceiling.initial_store_admission_cost_per_sec = 209715200;
        config
            .dynamic_ceiling
            .guarantee_eligible_command_cost_threshold = 1_100_000;
        assert!(config.validate().is_err());
        config
            .dynamic_ceiling
            .guarantee_eligible_command_cost_threshold = 65536;
        config.dynamic_ceiling.admission_command_cost_limit = 65535;
        assert!(config.validate().is_err());
        config.dynamic_ceiling.admission_command_cost_limit = 8388608;
        config.dynamic_ceiling.raft_io_queue_wait_recovery_threshold = ReadableDuration::millis(1);
        assert!(config.validate().is_err());
        config.dynamic_ceiling.raft_io_queue_wait_recovery_threshold =
            ReadableDuration::micros(500);
        config.validate().unwrap();
        config.tenant_ceilings.push(TenantWriteCeilingConfig {
            keyspace_id: 3,
            cost_per_sec: 1000,
            burst: ReadableDuration::millis(20),
        });
        assert!(config.validate().is_err());
        toml::from_str::<WriteAdmissionConfig>(
            "[dynamic-ceiling]\nenabled = true\nmaximum-cost-per-sec = 419430400",
        )
        .unwrap_err();
        toml::from_str::<WriteAdmissionConfig>(
            "[dynamic-ceiling]\nenabled = true\n[[dynamic-ceiling.tenants]]\nkeyspace-id = 1",
        )
        .unwrap_err();
    }

    #[test]
    fn test_scheduler_keyspace_fairness_requires_separated_yatp() {
        assert!(!Config::default().scheduler_keyspace_fairness.enabled);
        for (separated, tokio, valid) in [
            (true, false, true),
            (true, true, false),
            (false, false, false),
            (false, true, false),
        ] {
            let mut config = Config::default();
            config.use_separated_scheduler_pool = separated;
            config.scheduler_use_tokio = tokio;
            config.scheduler_keyspace_fairness.enabled = true;
            assert_eq!(config.validate().is_ok(), valid);
        }
    }

    #[test]
    fn test_scheduler_keyspace_fairness_validation_and_roundtrip() {
        let mut config = Config::default();
        config.scheduler_use_tokio = false;
        config.scheduler_keyspace_fairness.enabled = true;
        for slice in [0, 100, 1_000, 100_000] {
            config.scheduler_keyspace_fairness.max_time_slice_us = slice;
            config.validate().unwrap();
        }
        for slice in [1, 99, 100_001, u64::MAX] {
            config.scheduler_keyspace_fairness.max_time_slice_us = slice;
            assert!(config.validate().is_err());
        }
        config.scheduler_keyspace_fairness.max_time_slice_us = 1_000;
        config.scheduler_keyspace_fairness.slice_precharge_us = 10_001;
        assert!(config.validate().is_err());
        config.scheduler_keyspace_fairness.slice_precharge_us = 100;
        config.scheduler_keyspace_fairness.use_wall_time = false;
        config.validate().unwrap();
        let decoded: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(
            decoded.scheduler_keyspace_fairness,
            config.scheduler_keyspace_fairness
        );
    }

    #[test]
    fn test_write_path_metrics_allowlist_is_bounded_and_roundtrips() {
        let mut config = Config::default();
        assert!(config.write_path_metrics_keyspaces.is_empty());
        config.write_path_metrics_keyspaces = vec![1, 2];
        config.validate().unwrap();
        let decoded: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(decoded.write_path_metrics_keyspaces, vec![1, 2]);
        config.write_path_metrics_keyspaces =
            (0..=tracker::write_path::MAX_KEYSPACES as u32).collect();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_write_admission_config_validation() {
        let mut config = WriteAdmissionConfig::default();
        assert_eq!(config.mode, "off");
        assert!(!config.enable_detailed_diagnostics);
        assert_eq!(config.key_cost, 588);
        assert_eq!(config.request_cost, 26_773);
        for mode in ["off", "dryrun", "auto"] {
            config.mode = mode.to_owned();
            config.validate().unwrap();
        }
        config.mode = "enabled".to_owned();
        assert!(config.validate().is_err());
        config.mode = "auto".to_owned();
        for wait in [0, 61] {
            config.max_wait = ReadableDuration::secs(wait);
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn test_write_admission_diagnostics_default_and_config_roundtrip() {
        let config: WriteAdmissionConfig = toml::from_str("mode = 'auto'").unwrap();
        assert!(!config.enable_detailed_diagnostics);
        let config: WriteAdmissionConfig =
            toml::from_str("mode = 'dryrun'\nenable-detailed-diagnostics = true").unwrap();
        assert!(config.enable_detailed_diagnostics);
        assert_eq!(
            toml::from_str::<WriteAdmissionConfig>(&toml::to_string(&config).unwrap()).unwrap(),
            config
        );
    }

    #[test]
    fn test_write_admission_tenant_ceiling_validation_and_roundtrip() {
        let mut config: WriteAdmissionConfig = toml::from_str(
            "[[tenant-ceilings]]\nkeyspace-id = 3\ncost-per-sec = 1048576\nburst = '20ms'",
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.tenant_ceilings[0].keyspace_id, 3);
        assert_eq!(
            toml::from_str::<WriteAdmissionConfig>(&toml::to_string(&config).unwrap()).unwrap(),
            config
        );
        config
            .tenant_ceilings
            .push(config.tenant_ceilings[0].clone());
        assert!(config.validate().is_err());
        config.tenant_ceilings.pop();
        config.tenant_ceilings[0].burst = ReadableDuration::millis(0);
        assert!(config.validate().is_err());
        config.tenant_ceilings[0].burst = ReadableDuration::secs(2);
        assert!(config.validate().is_err());
        config.tenant_ceilings[0].burst = ReadableDuration::millis(20);
        config.tenant_ceilings[0].cost_per_sec = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_write_admission_calibration_cost_validation_and_roundtrip() {
        let mut config: WriteAdmissionConfig =
            toml::from_str("key-cost = 64\nrequest-cost = 256").unwrap();
        config.validate().unwrap();
        assert_eq!(config.key_cost, 64);
        assert_eq!(config.request_cost, 256);
        assert_eq!(
            toml::from_str::<WriteAdmissionConfig>(&toml::to_string(&config).unwrap()).unwrap(),
            config
        );
        for (key_cost, request_cost) in [(0, 1), (1, 0), (u64::MAX, 1), (1, 1 << 53)] {
            config.key_cost = key_cost;
            config.request_cost = request_cost;
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn test_check_backup_ts_enabled_by_default() {
        assert!(Config::default().check_backup_ts);
    }

    #[test]
    fn test_validate_storage_config() {
        let mut cfg = Config::default();
        assert_eq!(cfg.extra_cf_scan_mode, DEFAULT_EXTRA_CF_SCAN_MODE);
        assert_eq!(cfg.extra_cf_scan_mode(), ExtraCfScanMode::Both);
        cfg.validate().unwrap();

        let cpu_cores_quota = SysQuota::cpu_cores_quota();
        let max_pool_size = std::cmp::max(4, cpu_cores_quota as usize);
        cfg.scheduler_worker_pool_size = max_pool_size;
        cfg.validate().unwrap();

        cfg.scheduler_worker_pool_size = 0;
        cfg.validate().unwrap_err();

        let mut cfg = Config {
            scheduler_worker_pool_size: max_pool_size + 1,
            ..Default::default()
        };
        cfg.validate().unwrap_err();
        cfg.adjust_cpu_limited_worker_counts(cpu_cores_quota);
        cfg.validate().unwrap();
        assert_eq!(cfg.scheduler_worker_pool_size, max_pool_size);

        let mut cfg = Config {
            scheduler_background_worker_pool_size: 0,
            ..Default::default()
        };
        cfg.validate().unwrap_err();

        let mut cfg = Config {
            scheduler_background_worker_pool_size: max_pool_size + 1,
            ..Default::default()
        };
        cfg.validate().unwrap_err();
        cfg.adjust_cpu_limited_worker_counts(cpu_cores_quota);
        cfg.validate().unwrap();
        assert_eq!(cfg.scheduler_background_worker_pool_size, max_pool_size);

        let mut cfg = Config::default();
        cfg.extra_cf_scan_mode = "legacy".to_owned();
        cfg.validate().unwrap();

        cfg.extra_cf_scan_mode = "pruned".to_owned();
        cfg.validate().unwrap();

        cfg.extra_cf_scan_mode = "both".to_owned();
        cfg.validate().unwrap();

        cfg.extra_cf_scan_mode = "invalid".to_owned();
        cfg.validate().unwrap_err();
    }

    #[test]
    fn test_reserved_cpu_does_not_lower_scheduler_pool_size() {
        assert_eq!(default_scheduler_worker_pool_size(7.0), 4);
        assert_eq!(default_scheduler_worker_pool_size(15.0), 8);
        assert_eq!(default_scheduler_worker_pool_size(31.0), 8);
        assert_eq!(default_scheduler_worker_pool_size(8.1), 4);
    }

    #[test]
    fn test_validate_range_scan_max_time_slice() {
        let mut cfg = Config::default();
        assert_eq!(
            cfg.range_scan_max_time_slice_us,
            DEFAULT_RANGE_SCAN_MAX_TIME_SLICE_US
        );

        for value in [
            MIN_RANGE_SCAN_MAX_TIME_SLICE_US,
            MAX_RANGE_SCAN_MAX_TIME_SLICE_US,
        ] {
            cfg.range_scan_max_time_slice_us = value;
            cfg.validate().unwrap();
        }

        for value in [
            0,
            MIN_RANGE_SCAN_MAX_TIME_SLICE_US - 1,
            MAX_RANGE_SCAN_MAX_TIME_SLICE_US + 1,
        ] {
            cfg.range_scan_max_time_slice_us = value;
            cfg.validate().unwrap_err();
        }
    }

    #[test]
    fn test_read_reschedule_options_build_range_scan_policy() {
        let options = ReadRescheduleOptions {
            range_scan_reschedule_check_keys: 7,
            range_scan_max_time_slice_us: 1_500,
            ..Default::default()
        };
        let range_scan = options.range_scan();
        assert_eq!(range_scan.check_keys, 7);
        assert_eq!(range_scan.max_time_slice, Duration::from_micros(1_500));
    }

    #[test]
    fn test_adjust_shard_bits() {
        let config = BlockCacheConfig::default();
        let shard_bits = config.adjust_shard_bits(ReadableSize::gb(1).0 as usize);
        assert_eq!(shard_bits, 3);

        let shard_bits = config.adjust_shard_bits(ReadableSize::gb(4).0 as usize);
        assert_eq!(shard_bits, 5);

        let shard_bits = config.adjust_shard_bits(ReadableSize::gb(8).0 as usize);
        assert_eq!(shard_bits, 6);

        let shard_bits = config.adjust_shard_bits(ReadableSize::mb(1).0 as usize);
        assert_eq!(shard_bits, 1);
    }
}
