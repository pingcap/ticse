// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};

use async_trait::async_trait;
use dyn_clone::DynClone;
use tikv_util::config::{AbsoluteOrPercentSize, ReadableSize};

use self::config::{
    DEFAULT_HARD_REGION_MEM_USAGE_LIMIT_MB, DEFAULT_MAX_REGION_SPEED_LIMIT_MB_PER_SEC,
    DEFAULT_MIN_REGION_SPEED_LIMIT_MB_PER_SEC, DEFAULT_SOFT_REGION_MEM_USAGE_LIMIT_MB,
};
use crate::{
    config::{
        DEFAULT_COMPACTION_OLD_DATA_RATIO, DEFAULT_COMPACTION_OLD_DATA_SIZE,
        DEFAULT_COMPACTION_REQUEST_VERSION, DEFAULT_COMPACTION_TOMBS_COUNT,
        DEFAULT_COMPACTION_TOMBS_RATIO, DEFAULT_FILE_GC_COMPACTION_MAX_OVERLAP_RATIO,
        DEFAULT_FILE_GC_COMPACTION_MIN_INTERVAL_SECS, DEFAULT_FILE_GC_COMPACTION_RATIO,
    },
    ia::util::IaConfig,
    table::{blobtable, columnar, sstable, vector_index::VectorIndexBuildOptions},
    *,
};

// Options are params for creating Engine object.
//
// This package provides DefaultOptions which contains options that should
// work for most applications. Consider using that as a starting point before
// customizing it for your own needs.
pub struct Options {
    pub local_dir: PathBuf,
    // base_size is th maximum L1 size before trigger a compaction.
    // The L2 size is 10x of the base size, L3 size is 100x of the base size.
    pub base_size: u64,

    pub max_block_cache_size: i64,

    /// Memory limit in bytes for DFS file loading operations.
    pub dfs_load_memory_limit: u64,

    // Number of compaction workers to run concurrently.
    pub num_compactors: usize,

    pub table_builder_options: sstable::TableBuilderOptions,

    pub blob_table_build_options: blobtable::builder::BlobTableBuildOptions,

    pub columnar_build_options: columnar::ColumnarTableBuildOptions,

    pub vector_index_build_options: VectorIndexBuildOptions,

    pub remote_compactor_addr: String,

    pub recovery_concurrency: usize,

    pub preparation_concurrency: usize,

    pub max_mem_table_size: u64,

    pub allow_fallback_local: bool,

    pub blob_table_gc_ratio: f64,

    pub blob_prefetch_size: usize,

    pub max_del_range_delay: Duration,

    pub enable_inner_key_offset: bool,

    pub update_inner_key_offset: bool,

    /// Indicate kvengine is used for restore or not.
    pub for_restore: bool,

    // Start try to get gc safe point from gc v2 cache.
    pub enable_safe_point_v2: bool,

    // Block keyspace gc safe point back to gc v1.
    pub disable_safe_point_fallback_v1: bool,

    pub compaction_request_version: u32,
    /// The ratio threshold of tombstone entries to trigger compaction.
    pub compaction_tombs_ratio: f64,
    /// The number threshold of tombstone entries to trigger compaction.
    pub compaction_tombs_count: u64,
    /// The ratio threshold of old-version data bytes to trigger compaction.
    /// f64 bits in an atomic so online config can update it.
    compaction_old_data_ratio_bits: AtomicU64,
    /// The absolute old-version data size threshold to trigger compaction.
    /// Atomic so online config can update it.
    compaction_old_data_size: AtomicU64,
    /// File-level reclaimable-entries ratio that triggers a file-level GC
    /// compaction. f64 bits in an atomic so online config can update it.
    file_gc_compaction_ratio: AtomicU64,
    /// Skip a file-level GC candidate when its lower-level overlap exceeds this
    /// multiple of its own size. f64 bits in an atomic so online config can
    /// update it.
    file_gc_compaction_max_overlap_ratio: AtomicU64,
    /// Monotonic-ns time of the last online change to a file-GC knob the
    /// candidate hint depends on (`0` = never). Leaders recompute their hint
    /// within a window after this.
    file_gc_compaction_config_changed_at: AtomicU64,
    /// Per-node minimum interval (ns) between file-level GC compaction
    /// triggers. `0` disables the rate limit. Atomic so online config can
    /// update it.
    file_gc_compaction_min_interval_ns: AtomicU64,
    /// Allow the last-level (L3) in-place file-level GC rewrite. Off by default
    /// for rolling-upgrade safety. Atomic so online config can update it.
    file_gc_compaction_allow_l3: AtomicBool,

    pub flow_control: FlowControlOptions,

    pub txn_file_worker_pool_size: usize,

    /// Enable IA by setting `ia.mem_cap > 0 && ia.disk_cap > 0`.
    pub ia: IaConfig,

    /// Ignore columnar table load and ingest when start kvengine. This is used
    /// for clear columnar replica in all shards when encounter critical issue.
    pub ignore_columnar_table_load: bool,
    /// Enable building columnar table.
    build_columnar: AtomicBool,
    /// Enable columnar table read.
    pub read_columnar: bool,

    /// Low-space threshold, evaluated against the latest disk capacity and
    /// capped by `low_space_threshold_max` for ingest and restore admission.
    pub low_space_threshold: AbsoluteOrPercentSize,
    /// Absolute upper bound on the ingest and restore low-space threshold.
    pub low_space_threshold_max: ReadableSize,

    /// File TTL in seconds for idle file expiration.
    pub file_ttl: u64,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            local_dir: PathBuf::from("/tmp"),
            base_size: 16 << 20,
            max_block_cache_size: 0,
            dfs_load_memory_limit: 0, // Will be set at runtime based on system memory
            num_compactors: 3,
            table_builder_options: Default::default(),
            blob_table_build_options: Default::default(),
            columnar_build_options: Default::default(),
            vector_index_build_options: Default::default(),
            remote_compactor_addr: Default::default(),
            recovery_concurrency: Default::default(),
            preparation_concurrency: Default::default(),
            max_mem_table_size: 96 << 20,
            allow_fallback_local: true,
            blob_table_gc_ratio: 0.5,
            blob_prefetch_size: 256 * 1024,
            max_del_range_delay: Duration::from_secs(3600),
            enable_inner_key_offset: false,
            update_inner_key_offset: false,
            for_restore: false,
            enable_safe_point_v2: false,
            disable_safe_point_fallback_v1: false,
            compaction_request_version: DEFAULT_COMPACTION_REQUEST_VERSION,
            compaction_tombs_ratio: DEFAULT_COMPACTION_TOMBS_RATIO,
            compaction_tombs_count: DEFAULT_COMPACTION_TOMBS_COUNT,
            compaction_old_data_ratio_bits: AtomicU64::new(
                DEFAULT_COMPACTION_OLD_DATA_RATIO.to_bits(),
            ),
            compaction_old_data_size: AtomicU64::new(DEFAULT_COMPACTION_OLD_DATA_SIZE.0),
            file_gc_compaction_ratio: AtomicU64::new(DEFAULT_FILE_GC_COMPACTION_RATIO.to_bits()),
            file_gc_compaction_max_overlap_ratio: AtomicU64::new(
                DEFAULT_FILE_GC_COMPACTION_MAX_OVERLAP_RATIO.to_bits(),
            ),
            file_gc_compaction_config_changed_at: AtomicU64::new(0),
            file_gc_compaction_min_interval_ns: AtomicU64::new(
                Duration::from_secs(DEFAULT_FILE_GC_COMPACTION_MIN_INTERVAL_SECS).as_nanos() as u64,
            ),
            file_gc_compaction_allow_l3: AtomicBool::new(false),
            flow_control: Default::default(),
            txn_file_worker_pool_size: 16,
            ia: Default::default(),
            ignore_columnar_table_load: false,
            build_columnar: AtomicBool::new(false),
            read_columnar: false,
            low_space_threshold: AbsoluteOrPercentSize::default(),
            low_space_threshold_max: ReadableSize::gb(200),
            file_ttl: 1800, // 30 minutes
        }
    }
}

impl Options {
    pub fn build_columnar(&self) -> bool {
        self.build_columnar.load(Ordering::Relaxed)
    }

    pub fn set_build_columnar(&self, switch: bool) -> bool /* previous */ {
        self.build_columnar.swap(switch, Ordering::Relaxed)
    }

    pub fn compaction_old_data_ratio(&self) -> f64 {
        f64::from_bits(self.compaction_old_data_ratio_bits.load(Ordering::Relaxed))
    }

    pub fn set_compaction_old_data_ratio(&self, ratio: f64) {
        self.compaction_old_data_ratio_bits
            .store(ratio.to_bits(), Ordering::Relaxed);
    }

    pub fn compaction_old_data_size(&self) -> u64 {
        self.compaction_old_data_size.load(Ordering::Relaxed)
    }

    pub fn set_compaction_old_data_size(&self, size: u64) {
        self.compaction_old_data_size.store(size, Ordering::Relaxed);
    }

    pub fn file_gc_compaction_ratio(&self) -> f64 {
        f64::from_bits(self.file_gc_compaction_ratio.load(Ordering::Relaxed))
    }

    pub fn set_file_gc_compaction_ratio(&self, ratio: f64) {
        self.file_gc_compaction_ratio
            .store(ratio.to_bits(), Ordering::Relaxed);
    }

    pub fn file_gc_compaction_config_changed_at(&self) -> u64 {
        self.file_gc_compaction_config_changed_at
            .load(Ordering::Relaxed)
    }

    pub fn set_file_gc_compaction_config_changed_at(&self, ts: u64) {
        self.file_gc_compaction_config_changed_at
            .store(ts, Ordering::Relaxed);
    }

    pub fn file_gc_compaction_max_overlap_ratio(&self) -> f64 {
        f64::from_bits(
            self.file_gc_compaction_max_overlap_ratio
                .load(Ordering::Relaxed),
        )
    }

    pub fn set_file_gc_compaction_max_overlap_ratio(&self, ratio: f64) {
        self.file_gc_compaction_max_overlap_ratio
            .store(ratio.to_bits(), Ordering::Relaxed);
    }

    pub fn file_gc_compaction_min_interval_ns(&self) -> u64 {
        self.file_gc_compaction_min_interval_ns
            .load(Ordering::Relaxed)
    }

    pub fn set_file_gc_compaction_min_interval_ns(&self, ns: u64) {
        self.file_gc_compaction_min_interval_ns
            .store(ns, Ordering::Relaxed);
    }

    pub fn file_gc_compaction_allow_l3(&self) -> bool {
        self.file_gc_compaction_allow_l3.load(Ordering::Relaxed)
    }

    pub fn set_file_gc_compaction_allow_l3(&self, allow: bool) {
        self.file_gc_compaction_allow_l3
            .store(allow, Ordering::Relaxed);
    }
}

#[derive(Default, Clone, Copy)]
pub struct CfConfig {
    pub managed: bool,
    pub max_levels: usize,
}

impl CfConfig {
    pub fn new(managed: bool, max_levels: usize) -> Self {
        Self {
            managed,
            max_levels,
        }
    }
}

#[derive(Clone)]
pub struct FlowControlOptions {
    pub enable: bool,
    pub soft_region_mem_limit: u64,
    pub hard_region_mem_limit: u64,
    pub max_region_speed_limit: u64,
    pub min_region_speed_limit: u64,
}

impl Default for FlowControlOptions {
    fn default() -> Self {
        Self {
            enable: false,
            soft_region_mem_limit: DEFAULT_SOFT_REGION_MEM_USAGE_LIMIT_MB << 20,
            hard_region_mem_limit: DEFAULT_HARD_REGION_MEM_USAGE_LIMIT_MB << 20,
            max_region_speed_limit: DEFAULT_MAX_REGION_SPEED_LIMIT_MB_PER_SEC << 20,
            min_region_speed_limit: DEFAULT_MIN_REGION_SPEED_LIMIT_MB_PER_SEC << 20,
        }
    }
}

impl From<&FlowControlOptions> for limiter::LimiterOptions {
    fn from(opt: &FlowControlOptions) -> Self {
        Self {
            enable: opt.enable,
            soft_limit: opt.soft_region_mem_limit,
            hard_limit: opt.hard_region_mem_limit,
            max_speed_limit: opt.max_region_speed_limit,
            min_speed_limit: opt.min_region_speed_limit,
        }
    }
}

#[async_trait]
pub trait IdAllocator: Sync + Send {
    // alloc_id returns the last id, and last_id - count is valid.
    fn alloc_id(&self, count: usize) -> Result<Vec<u64>>;

    async fn alloc_id_async(&self, count: usize) -> Result<Vec<u64>>;
}

pub trait RecoverHandler: Clone + Send {
    // Recovers from the shard's state to the state that is stored in the toState
    // property. So the Engine has a chance to execute pre-split command.
    // If toState is nil, the implementation should recovers to the latest state.
    fn recover(&self, engine: &Engine, shard: &Arc<Shard>, info: &ShardMeta) -> Result<()>;
}

pub trait MetaIterator {
    fn iterate<F>(&mut self, f: F) -> Result<()>
    where
        F: FnMut(kvenginepb::ChangeSet);

    fn take_files_in_blacklist(&mut self) -> Vec<u64> {
        vec![]
    }
    fn engine_id(&self) -> u64;
}

pub trait MetaChangeListener: DynClone + Sync + Send {
    fn on_change_set(&self, cs: kvenginepb::ChangeSet);
}

dyn_clone::clone_trait_object!(MetaChangeListener);
