// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::HashMap,
    fs,
    io::{Read, Seek, SeekFrom},
    iter::Iterator,
    ops::Deref,
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use cloud_encryption::EncryptionState;
use dashmap::mapref::entry::Entry;
use fail::fail_point;
use file_system::{DirectWriteStage, DirectWriteStats, IoType};
use kvenginepb::{TxnFileRef, TxnFileRefs};
use protobuf::Message;
use schema::schema::StorageClassSpec;
use tikv_util::{memory::MemoryLimiterGuard, mpsc::Receiver, time::Instant};
use txn_types::TimeStamp;

use crate::{
    EngineCore,
    apply::ChangeSet,
    context::IaCtx,
    dfs::FileType,
    error::IoContext,
    ia::{
        ia_auto_file::IaAutoFile,
        ia_file::{IaFile, table_meta_file_local_path},
    },
    limiter::{DfsLoadLimiter, DfsLoadLimiterPermit},
    meta::FileMeta,
    metrics::{
        ENGINE_DFS_LOAD_MEMORY_BYPASS, ENGINE_LEVEL_WRITE_VEC,
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_ALIGNED_BYTES,
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_CALLS,
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_LOGICAL_BYTES,
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_MAX_DURATION,
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_STAGE_CUMULATIVE_DURATION,
        ENGINE_PREPARE_CHANGE_SET_DURATION, ENGINE_PREPARE_CHANGE_SET_INFLIGHT,
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_BYTES,
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_CUMULATIVE_DURATION,
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_REQUESTS,
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_STAGE_CUMULATIVE_DURATION,
        ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_BYTES,
        ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_CUMULATIVE_DURATION,
        ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_REQUESTS,
        ENGINE_PREPARE_CHANGE_SET_REMOTE_SIZE_CUMULATIVE_DURATION,
        ENGINE_PREPARE_CHANGE_SET_REMOTE_SIZE_REQUESTS, ENGINE_PREPARE_CHANGE_SET_TOTAL,
        ENGINE_PREPARE_MATERIALIZE_BYTES, ENGINE_PREPARE_MATERIALIZE_DURATION,
        ENGINE_PREPARE_MATERIALIZE_TOTAL, ENGINE_PREPARE_REMOTE_READ_BYTES,
        ENGINE_PREPARE_REMOTE_READ_DURATION, ENGINE_PREPARE_REMOTE_READ_TOTAL, PREPARE_COUNTER_VEC,
    },
    table::{
        BoundedDataSet, Error as TableError,
        file::{FdCache, File, InMemFile, LocalFile},
        fts::FtsCache,
        get_local_dir,
        schema_file::SchemaFile,
        sstable::{PROP_KEY_MAX_TS, SsTable, SsTableCore, SsTableProperty},
        tiny_meta::{MetaPackReader, TypedTinyMeta},
        vector_index::VectorIndexFile,
    },
    *,
};

#[derive(Default)]
pub struct PrepareOpts<'a> {
    pub use_direct_io: bool,
    pub prepare_type: FilePrepareType,
    // The snap contains the current files that need to be reloaded.
    pub reload_snap: Option<kvenginepb::Snapshot>,
    pub table_filter: Option<LoadTableFilterFn>,
    // encryption_state will be ignored if cs is snapshot or restore_shard.
    pub encryption_state: EncryptionState,
    pub meta_pack_reader: Option<&'a MetaPackReader>,
    /// Tracks time when admission controls stall preparation of this ChangeSet.
    /// Callers that do not need phase timing leave this unset.
    pub admission_wait_tracker: Option<Arc<PrepareWaitTracker>>,
}

/// Tracks wall-clock time when preparation is stalled on admission.
///
/// A snapshot can load many files concurrently. It is waiting only when at
/// least one file is blocked on admission and no admitted file is doing active
/// work. This avoids both summing overlapping waits and calling a fully
/// utilized prepare phase idle merely because another file is queued.
#[derive(Default)]
pub struct PrepareWaitTracker {
    state: Mutex<PrepareWaitState>,
}

#[derive(Default)]
struct PrepareWaitState {
    waiting_files: usize,
    active_files: usize,
    stalled_at: Option<Instant>,
    wait_duration: Duration,
}

impl PrepareWaitTracker {
    fn begin_wait(self: &Arc<Self>) -> PrepareWaitGuard {
        let mut state = self.state.lock().unwrap();
        state.update_counts(1, 0);
        PrepareWaitGuard {
            tracker: self.clone(),
            active: true,
        }
    }

    fn begin_active(self: &Arc<Self>) -> PrepareActiveGuard {
        let mut state = self.state.lock().unwrap();
        state.update_counts(0, 1);
        PrepareActiveGuard {
            tracker: self.clone(),
        }
    }

    /// Returns the accumulated wall-clock duration covered by at least one
    /// active admission wait.
    pub fn wait_duration(&self) -> Duration {
        let state = self.state.lock().unwrap();
        let active_wait = state
            .stalled_at
            .map(|started_at| started_at.saturating_elapsed())
            .unwrap_or_default();
        state.wait_duration.saturating_add(active_wait)
    }
}

impl PrepareWaitState {
    fn update_counts(&mut self, waiting_delta: isize, active_delta: isize) {
        let was_stalled = self.waiting_files > 0 && self.active_files == 0;
        self.waiting_files = self
            .waiting_files
            .checked_add_signed(waiting_delta)
            .unwrap();
        self.active_files = self.active_files.checked_add_signed(active_delta).unwrap();
        let is_stalled = self.waiting_files > 0 && self.active_files == 0;
        match (was_stalled, is_stalled) {
            (false, true) => self.stalled_at = Some(Instant::now_coarse()),
            (true, false) => {
                let started_at = self
                    .stalled_at
                    .take()
                    .expect("stalled admission must record its start time");
                self.wait_duration = self
                    .wait_duration
                    .saturating_add(started_at.saturating_elapsed());
            }
            _ => {}
        }
    }
}

struct PrepareWaitGuard {
    tracker: Arc<PrepareWaitTracker>,
    active: bool,
}

impl PrepareWaitGuard {
    fn admit(mut self) -> PrepareActiveGuard {
        let mut state = self.tracker.state.lock().unwrap();
        state.update_counts(-1, 1);
        self.active = false;
        PrepareActiveGuard {
            tracker: self.tracker.clone(),
        }
    }
}

impl Drop for PrepareWaitGuard {
    fn drop(&mut self) {
        if self.active {
            self.tracker.state.lock().unwrap().update_counts(-1, 0);
        }
    }
}

struct PrepareActiveGuard {
    tracker: Arc<PrepareWaitTracker>,
}

impl Drop for PrepareActiveGuard {
    fn drop(&mut self) {
        self.tracker.state.lock().unwrap().update_counts(0, -1);
    }
}

struct PrepareChangeSetMetrics {
    started_at: Instant,
    change_set_kind: &'static str,
    prepare_mode: &'static str,
    result: &'static str,
    stats: Arc<PrepareChangeSetStats>,
}

impl PrepareChangeSetMetrics {
    fn new(
        started_at: Instant,
        change_set_kind: ChangeSetPrepareKind,
        prepare_mode: &'static str,
    ) -> Self {
        let change_set_kind = change_set_kind.metric_label();
        ENGINE_PREPARE_CHANGE_SET_INFLIGHT
            .with_label_values(&[change_set_kind, prepare_mode])
            .inc();
        Self {
            started_at,
            change_set_kind,
            prepare_mode,
            result: "error",
            stats: Arc::new(PrepareChangeSetStats::default()),
        }
    }

    fn succeed(&mut self) {
        self.result = "success";
    }
}

impl Drop for PrepareChangeSetMetrics {
    fn drop(&mut self) {
        ENGINE_PREPARE_CHANGE_SET_INFLIGHT
            .with_label_values(&[self.change_set_kind, self.prepare_mode])
            .dec();
        ENGINE_PREPARE_CHANGE_SET_TOTAL
            .with_label_values(&[self.change_set_kind, self.prepare_mode, self.result])
            .inc();
        ENGINE_PREPARE_CHANGE_SET_DURATION
            .with_label_values(&[self.change_set_kind, self.prepare_mode, self.result])
            .observe(self.started_at.saturating_elapsed_secs());
        for read_kind in [RemoteReadKind::Full, RemoteReadKind::Meta] {
            let (requests, bytes, duration_micros) = self.stats.get_remote_read(read_kind);
            let labels = [self.change_set_kind, self.result, read_kind.metric_label()];
            ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_REQUESTS
                .with_label_values(&labels)
                .observe(requests as f64);
            ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_BYTES
                .with_label_values(&labels)
                .observe(bytes as f64);
            ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_CUMULATIVE_DURATION
                .with_label_values(&labels)
                .observe(duration_micros as f64 / 1_000_000.0);
        }
        let labels = [self.change_set_kind, self.result];
        ENGINE_PREPARE_CHANGE_SET_REMOTE_SIZE_REQUESTS
            .with_label_values(&labels)
            .observe(self.stats.remote_size_requests.load(Relaxed) as f64);
        ENGINE_PREPARE_CHANGE_SET_REMOTE_SIZE_CUMULATIVE_DURATION
            .with_label_values(&labels)
            .observe(self.stats.remote_size_duration_micros.load(Relaxed) as f64 / 1_000_000.0);
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_REQUESTS
            .with_label_values(&labels)
            .observe(self.stats.materialize_requests.load(Relaxed) as f64);
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_BYTES
            .with_label_values(&labels)
            .observe(self.stats.materialize_bytes.load(Relaxed) as f64);
        ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_CUMULATIVE_DURATION
            .with_label_values(&labels)
            .observe(self.stats.materialize_duration_micros.load(Relaxed) as f64 / 1_000_000.0);
        for stage in MaterializeStage::ALL {
            ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_STAGE_CUMULATIVE_DURATION
                .with_label_values(&[self.change_set_kind, self.result, stage.metric_label()])
                .observe(self.stats.materialize_stage_duration(stage) as f64 / 1_000_000.0);
        }
        for stage in DirectWriteStage::ALL {
            ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_STAGE_CUMULATIVE_DURATION
                .with_label_values(&[
                    self.change_set_kind,
                    self.result,
                    direct_write_stage_metric_label(stage),
                ])
                .observe(self.stats.direct_write_stage_duration(stage) as f64 / 1_000_000_000.0);
        }
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_CALLS
            .with_label_values(&labels)
            .observe(self.stats.direct_write_pwrite_calls.load(Relaxed) as f64);
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_LOGICAL_BYTES
            .with_label_values(&labels)
            .observe(self.stats.direct_write_pwrite_logical_bytes.load(Relaxed) as f64);
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_ALIGNED_BYTES
            .with_label_values(&labels)
            .observe(self.stats.direct_write_pwrite_aligned_bytes.load(Relaxed) as f64);
        ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_MAX_DURATION
            .with_label_values(&labels)
            .observe(
                self.stats
                    .direct_write_pwrite_max_duration_nanos
                    .load(Relaxed) as f64
                    / 1_000_000_000.0,
            );
    }
}

#[derive(Clone, Copy)]
enum ChangeSetPrepareKind {
    Snapshot,
    Restore,
    Other,
}

impl ChangeSetPrepareKind {
    fn from_change_set(cs: &kvenginepb::ChangeSet) -> Self {
        if cs.has_snapshot() {
            Self::Snapshot
        } else if cs.has_restore_shard() {
            Self::Restore
        } else {
            Self::Other
        }
    }

    fn metric_label(self) -> &'static str {
        match self {
            Self::Snapshot => "snapshot",
            Self::Restore => "restore",
            Self::Other => "other",
        }
    }
}

#[derive(Clone, Copy)]
enum PrepareFileOperation {
    ChangeSet(ChangeSetPrepareKind),
    UnloadedTables,
}

impl PrepareFileOperation {
    fn metric_label(self) -> &'static str {
        match self {
            Self::ChangeSet(kind) => kind.metric_label(),
            Self::UnloadedTables => "unloaded_tables",
        }
    }
}

#[derive(Clone, Copy)]
#[repr(usize)]
enum RemoteReadKind {
    Full = 0,
    Meta = 1,
}

impl RemoteReadKind {
    fn metric_label(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Meta => "meta",
        }
    }
}

#[derive(Clone, Copy)]
#[repr(usize)]
enum MaterializeStage {
    TempCreate = 0,
    Write = 1,
    Sync = 2,
    Rename = 3,
    DirectWrite = 4,
    Reopen = 5,
    AddFile = 6,
}

impl MaterializeStage {
    const ALL: [Self; Self::COUNT] = [
        Self::TempCreate,
        Self::Write,
        Self::Sync,
        Self::Rename,
        Self::DirectWrite,
        Self::Reopen,
        Self::AddFile,
    ];
    const COUNT: usize = 7;

    fn metric_label(self) -> &'static str {
        match self {
            Self::TempCreate => "temp_create",
            Self::Write => "write",
            Self::Sync => "sync",
            Self::Rename => "rename",
            Self::DirectWrite => "direct_write",
            Self::Reopen => "reopen",
            Self::AddFile => "add_file",
        }
    }
}

fn direct_write_stage_metric_label(stage: DirectWriteStage) -> &'static str {
    match stage {
        DirectWriteStage::Alloc => "alloc",
        DirectWriteStage::Open => "open",
        DirectWriteStage::LimiterWait => "limiter_wait",
        DirectWriteStage::CopyAlign => "copy_align",
        DirectWriteStage::Pwrite => "pwrite",
        DirectWriteStage::SetLen => "set_len",
        DirectWriteStage::SyncAll => "sync_all",
    }
}

fn duration_micros(started_at: Instant) -> u64 {
    started_at
        .saturating_elapsed()
        .as_micros()
        .min(u64::MAX as u128) as u64
}

#[derive(Default)]
struct PrepareChangeSetStats {
    requests: [AtomicU64; 2],
    bytes: [AtomicU64; 2],
    duration_micros: [AtomicU64; 2],
    remote_size_requests: AtomicU64,
    remote_size_duration_micros: AtomicU64,
    materialize_requests: AtomicU64,
    materialize_bytes: AtomicU64,
    materialize_duration_micros: AtomicU64,
    materialize_stage_duration_micros: [AtomicU64; MaterializeStage::COUNT],
    direct_write_stage_duration_nanos: [AtomicU64; DirectWriteStage::COUNT],
    direct_write_pwrite_calls: AtomicU64,
    direct_write_pwrite_logical_bytes: AtomicU64,
    direct_write_pwrite_aligned_bytes: AtomicU64,
    direct_write_pwrite_max_duration_nanos: AtomicU64,
}

impl PrepareChangeSetStats {
    fn record_remote_read(&self, read_kind: RemoteReadKind, bytes: u64, duration_micros: u64) {
        let index = read_kind as usize;
        self.requests[index].fetch_add(1, Relaxed);
        self.bytes[index].fetch_add(bytes, Relaxed);
        self.duration_micros[index].fetch_add(duration_micros, Relaxed);
    }

    fn get_remote_read(&self, read_kind: RemoteReadKind) -> (u64, u64, u64) {
        let index = read_kind as usize;
        (
            self.requests[index].load(Relaxed),
            self.bytes[index].load(Relaxed),
            self.duration_micros[index].load(Relaxed),
        )
    }

    fn record_remote_size(&self, duration_micros: u64) {
        self.remote_size_requests.fetch_add(1, Relaxed);
        self.remote_size_duration_micros
            .fetch_add(duration_micros, Relaxed);
    }

    fn record_materialize(&self, bytes: u64, duration_micros: u64) {
        self.materialize_requests.fetch_add(1, Relaxed);
        self.materialize_bytes.fetch_add(bytes, Relaxed);
        self.materialize_duration_micros
            .fetch_add(duration_micros, Relaxed);
    }

    fn record_materialize_stage(&self, stage: MaterializeStage, duration_micros: u64) {
        self.materialize_stage_duration_micros[stage as usize].fetch_add(duration_micros, Relaxed);
    }

    fn materialize_stage_duration(&self, stage: MaterializeStage) -> u64 {
        self.materialize_stage_duration_micros[stage as usize].load(Relaxed)
    }

    fn record_direct_write_stage(&self, stage: DirectWriteStage, duration_nanos: u64) {
        self.direct_write_stage_duration_nanos[stage as usize].fetch_add(duration_nanos, Relaxed);
    }

    fn direct_write_stage_duration(&self, stage: DirectWriteStage) -> u64 {
        self.direct_write_stage_duration_nanos[stage as usize].load(Relaxed)
    }

    fn record_direct_write_pwrite_stats(&self, stats: &DirectWriteStats) {
        self.direct_write_pwrite_calls
            .fetch_add(stats.pwrite_calls(), Relaxed);
        self.direct_write_pwrite_logical_bytes
            .fetch_add(stats.logical_bytes(), Relaxed);
        self.direct_write_pwrite_aligned_bytes
            .fetch_add(stats.aligned_bytes(), Relaxed);
        self.direct_write_pwrite_max_duration_nanos.fetch_max(
            stats.max_pwrite_duration().as_nanos().min(u64::MAX as u128) as u64,
            Relaxed,
        );
    }
}

#[derive(Clone)]
struct PrepareFileContext {
    operation: PrepareFileOperation,
    change_set_stats: Option<Arc<PrepareChangeSetStats>>,
}

impl PrepareFileContext {
    fn for_change_set(
        operation: PrepareFileOperation,
        change_set_stats: Arc<PrepareChangeSetStats>,
    ) -> Self {
        Self {
            operation,
            change_set_stats: Some(change_set_stats),
        }
    }

    fn for_unloaded_tables() -> Self {
        Self {
            operation: PrepareFileOperation::UnloadedTables,
            change_set_stats: None,
        }
    }

    fn start_materialize_stage(&self) -> Option<Instant> {
        self.change_set_stats.as_ref().map(|_| Instant::now())
    }

    fn record_materialize_stage(&self, stage: MaterializeStage, started_at: Option<Instant>) {
        if let (Some(stats), Some(started_at)) = (&self.change_set_stats, started_at) {
            stats.record_materialize_stage(stage, duration_micros(started_at));
        }
    }

    fn record_direct_write_stats(&self, direct_write_stats: &DirectWriteStats) {
        if let Some(stats) = &self.change_set_stats {
            for stage in DirectWriteStage::ALL {
                let duration = direct_write_stats.duration(stage);
                stats.record_direct_write_stage(
                    stage,
                    duration.as_nanos().min(u64::MAX as u128) as u64,
                );
            }
            stats.record_direct_write_pwrite_stats(direct_write_stats);
        }
    }
}

struct PrepareRemoteSizeMetrics<'a> {
    context: &'a PrepareFileContext,
    started_at: Option<Instant>,
}

impl<'a> PrepareRemoteSizeMetrics<'a> {
    fn new(context: &'a PrepareFileContext) -> Self {
        Self {
            context,
            started_at: context.change_set_stats.as_ref().map(|_| Instant::now()),
        }
    }
}

impl Drop for PrepareRemoteSizeMetrics<'_> {
    fn drop(&mut self) {
        if let (Some(stats), Some(started_at)) = (&self.context.change_set_stats, self.started_at) {
            stats.record_remote_size(duration_micros(started_at));
        }
    }
}

struct PrepareMaterializeMetrics<'a> {
    context: &'a PrepareFileContext,
    started_at: Option<Instant>,
    bytes: u64,
}

impl<'a> PrepareMaterializeMetrics<'a> {
    fn new(context: &'a PrepareFileContext, bytes: u64) -> Self {
        Self {
            context,
            started_at: context.change_set_stats.as_ref().map(|_| Instant::now()),
            bytes,
        }
    }
}

impl Drop for PrepareMaterializeMetrics<'_> {
    fn drop(&mut self) {
        if let (Some(stats), Some(started_at)) = (&self.context.change_set_stats, self.started_at) {
            stats.record_materialize(self.bytes, duration_micros(started_at));
        }
    }
}

struct PrepareDirectWriteMetrics<'a> {
    context: Option<&'a PrepareFileContext>,
    stats: Option<DirectWriteStats>,
}

impl<'a> PrepareDirectWriteMetrics<'a> {
    fn new(context: Option<&'a PrepareFileContext>) -> Self {
        Self {
            stats: context
                .and_then(|context| context.change_set_stats.as_ref())
                .map(|_| DirectWriteStats::default()),
            context,
        }
    }

    fn stats_mut(&mut self) -> Option<&mut DirectWriteStats> {
        self.stats.as_mut()
    }
}

impl Drop for PrepareDirectWriteMetrics<'_> {
    fn drop(&mut self) {
        if let (Some(context), Some(stats)) = (self.context, &self.stats) {
            context.record_direct_write_stats(stats);
        }
    }
}

struct PrepareRemoteReadMetrics<'a> {
    context: &'a PrepareFileContext,
    file_type: FileType,
    read_kind: RemoteReadKind,
    started_at: Instant,
    result: &'static str,
    bytes: u64,
}

impl<'a> PrepareRemoteReadMetrics<'a> {
    fn new(
        context: &'a PrepareFileContext,
        file_type: FileType,
        read_kind: RemoteReadKind,
    ) -> Self {
        Self {
            context,
            file_type,
            read_kind,
            started_at: Instant::now_coarse(),
            result: "cancelled",
            bytes: 0,
        }
    }

    fn complete(&mut self, result: &Result<Bytes>) {
        match result {
            Ok(data) => {
                self.result = "success";
                self.bytes = data.len() as u64;
            }
            Err(_) => self.result = "error",
        }
    }

    fn record_bytes(&mut self, bytes: usize) {
        self.bytes = bytes as u64;
    }
}

impl Drop for PrepareRemoteReadMetrics<'_> {
    fn drop(&mut self) {
        let duration = self.started_at.saturating_elapsed();
        let labels = [
            self.context.operation.metric_label(),
            self.read_kind.metric_label(),
            self.result,
        ];
        ENGINE_PREPARE_REMOTE_READ_TOTAL
            .with_label_values(&labels)
            .inc();
        ENGINE_PREPARE_REMOTE_READ_DURATION
            .with_label_values(&labels)
            .observe(duration.as_secs_f64());
        if self.bytes > 0 {
            ENGINE_PREPARE_REMOTE_READ_BYTES
                .with_label_values(&[
                    self.context.operation.metric_label(),
                    self.file_type.suffix(),
                ])
                .inc_by(self.bytes);
        }
        if let Some(stats) = &self.context.change_set_stats {
            stats.record_remote_read(
                self.read_kind,
                self.bytes,
                duration.as_micros().min(u64::MAX as u128) as u64,
            );
        }
    }
}

impl EngineCore {
    #[cfg(test)]
    #[allow(unused)]
    #[allow(deprecated)]
    pub(crate) fn new_for_test(
        fs: Arc<dyn dfs::Dfs>,
        dfs_load_limiter: DfsLoadLimiter,
        opts: Arc<Options>,
    ) -> Self {
        use std::sync::{Mutex, atomic::AtomicBool};

        use collections::HashSet;
        use dashmap::DashMap;
        use tikv_util::{mpsc, rolling_retriever::RollingRetriever};
        use txn_types::ClusterGcStates;

        // Simplest possible IdAllocator for testing
        struct TestIdAllocator;

        #[async_trait::async_trait]
        impl IdAllocator for TestIdAllocator {
            fn alloc_id(&self, count: usize) -> Result<Vec<u64>> {
                Ok(vec![0; count]) // Just return zeros
            }

            async fn alloc_id_async(&self, count: usize) -> Result<Vec<u64>> {
                Ok(vec![0; count]) // Just return zeros
            }
        }

        // For testing, we'll create a minimal EngineCore with only the fields needed
        // for load_tables_by_ids Most fields will be initialized with dummy
        // values or defaults
        let (flush_tx, _) = mpsc::unbounded();
        let (compact_tx, _) = mpsc::unbounded();
        let (free_tx, _) = mpsc::unbounded();

        // Create minimal components with default/dummy values for testing
        let cache = table::sstable::BlockCache::new(
            crate::table::sstable::BlockCacheType::Quick,
            opts.max_block_cache_size as u64,
            opts.table_builder_options.block_size,
        );
        let columnar_meta_cache = table::columnar::ColumnarMetaCache::default();
        let fd_cache = FdCache::new(1024);

        const FILE_LOCK_SLOTS: usize = 1024;
        let file_locks = (0..FILE_LOCK_SLOTS).map(|_| Mutex::new(())).collect();

        // Create a dummy CompactionClient for testing
        let test_id_allocator = Arc::new(TestIdAllocator);
        let test_master_key = cloud_encryption::MasterKey::new(&[1u8; 32]);

        let test_encryption_key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
        let test_security_mgr = Arc::new(security::SecurityManager::default());

        // Clone values before moving them into the struct
        let local_dirs = opts.local_dirs.clone();
        let local_dirs_clone = local_dirs.clone();
        let fs_clone_1 = fs.clone();
        let fs_clone_2 = fs.clone();
        let cache_clone = cache.clone();
        let txn_file_worker_pool_size = opts.txn_file_worker_pool_size;
        let ia_ctx = IaCtx::disabled(&opts.ia);

        let comp_client = CompactionClient::new(
            fs_clone_1,
            "".to_string(),
            1,
            table::ChecksumType::Crc32,
            true, // allow_fallback_local
            test_id_allocator.clone(),
            test_master_key.clone(),
            test_encryption_key_manager.clone(),
            test_security_mgr,
            local_dirs,
            false, // for_restore
            columnar_meta_cache.clone(),
        );

        Self {
            engine_id: AtomicU64::new(1),
            shards: papaya::HashMap::new(),
            keyspace_shards: DashMap::new(),
            opts,
            per_keyspace_configs: Arc::new(HashMap::new()),
            flush_tx,
            compact_tx,
            fs,
            cache,
            comp_client,
            id_allocator: test_id_allocator,
            rate_limiter: Arc::new(file_system::IoRateLimiter::new_for_test()),
            store_limiter: Arc::new(limiter::StoreLimiter::dummy()),
            free_tx,
            loaded: std::sync::atomic::AtomicBool::new(false),
            file_locks,
            shutting_down: std::sync::atomic::AtomicBool::new(false),
            fallback_to_legacy_gc_api: std::sync::atomic::AtomicBool::new(false),
            ks_safepoint_v2: None,
            cluster_gc_states: RollingRetriever::new_with(|| {
                Arc::new(ClusterGcStates::new(
                    HashMap::default(),
                    Instant::now_coarse(),
                ))
            }),
            master_key: test_master_key,
            encryption_key_manager: test_encryption_key_manager,
            txn_chunk_mgr: txn_chunk_manager::TxnChunkManager::new(
                local_dirs_clone.iter().map(|dir| dir.join("txn")).collect(),
                fs_clone_2,
                cache_clone,
                Some(fd_cache.clone()),
                txn_chunk_manager::with_pool_size(txn_file_worker_pool_size),
                txn_chunk_manager::TxnChunkManagerConfig::default(),
            ),
            ia_ctx,
            files_in_blacklist: Arc::new(HashSet::default()),
            schema_files: Arc::new(DashMap::new()),
            dfs_load_limiter,
            fd_cache,
            value_cache: None,
            columnar_meta_cache,
            managed_safe_ts: AtomicU64::new(0),
            meta_pack_scheduler: None,
            available_space_bytes: AtomicU64::new(0),
            worker_handles: Default::default(),
            file_gc_compaction_trigger_limiter: FileGcCompactionTriggerLimiter::new(),
        }
    }

    pub fn prepare_change_set(
        &self,
        cs: kvenginepb::ChangeSet,
        opts: PrepareOpts<'_>,
    ) -> Result<ChangeSet> {
        let prepare_started_at = Instant::now_coarse();
        let change_set_kind = ChangeSetPrepareKind::from_change_set(&cs);
        let operation = PrepareFileOperation::ChangeSet(change_set_kind);
        let PrepareOpts {
            use_direct_io,
            prepare_type,
            reload_snap,
            table_filter,
            mut encryption_state,
            meta_pack_reader,
            admission_wait_tracker,
        } = opts;

        let mut ids: HashMap<u64, FileMeta> = HashMap::new();
        let mut lock_txn_file_refs: Vec<TxnFileRef> = vec![];
        let mut cs = ChangeSet::new(cs);
        let mut snap = None;
        let mut schema_meta = None;
        if cs.has_flush() {
            let flush = cs.get_flush();
            if flush.has_l0_create() {
                ids.insert(
                    flush.get_l0_create().id,
                    FileMeta::from_l0_table(flush.get_l0_create()),
                );
            }
            for l0 in flush.get_l0_creates() {
                ids.insert(l0.get_id(), FileMeta::from_l0_table(l0));
            }
        }
        if cs.has_compaction() {
            let comp = cs.get_compaction();
            if !is_move_down(comp) {
                for tbl in &comp.table_creates {
                    ids.insert(tbl.id, FileMeta::from_table(tbl));
                }
                for bt in comp.get_blob_tables() {
                    ids.insert(bt.get_id(), FileMeta::from_blob_table(bt));
                }
            } else if comp.level == 0 && (prepare_type.not_local() || self.opts.ia.force_ia) {
                for tbl in &comp.table_creates {
                    ids.insert(tbl.id, FileMeta::from_table(tbl));
                }
            }
        }
        if cs.has_destroy_range() {
            for t in cs.get_destroy_range().get_table_creates() {
                ids.insert(t.id, FileMeta::from_table(t));
            }
            for col in cs.get_destroy_range().get_columnar_creates() {
                ids.insert(col.id, FileMeta::from_columnar_table(col));
            }
        }
        if cs.has_truncate_ts() {
            for t in cs.get_truncate_ts().get_table_creates() {
                ids.insert(t.id, FileMeta::from_table(t));
            }
            for col in cs.get_truncate_ts().get_columnar_creates() {
                ids.insert(col.id, FileMeta::from_columnar_table(col));
            }
        }
        if cs.has_trim_over_bound() {
            for t in cs.get_trim_over_bound().get_table_creates() {
                ids.insert(t.id, FileMeta::from_table(t));
            }
            for col in cs.get_trim_over_bound().get_columnar_creates() {
                ids.insert(col.id, FileMeta::from_columnar_table(col));
            }
        }
        if cs.has_snapshot() {
            snap = Some(cs.get_snapshot());
        }
        if cs.has_initial_flush() {
            let snap = cs.get_initial_flush();
            self.collect_snap_ids(snap, &mut ids);
            // Load schema file when prepare initial_flush
            if snap.has_schema_meta() {
                schema_meta = Some(snap.get_schema_meta());
            }
        }
        if cs.has_restore_shard() {
            snap = Some(cs.get_restore_shard());
        }
        if cs.has_ingest_files() {
            let ingest_files = cs.get_ingest_files();
            for l0 in ingest_files.get_l0_creates() {
                ids.insert(l0.id, FileMeta::from_l0_table(l0));
            }
            for tbl in ingest_files.get_table_creates() {
                ids.insert(tbl.id, FileMeta::from_table(tbl));
            }
            for blob in ingest_files.get_blob_creates() {
                ids.insert(blob.id, FileMeta::from_blob_table(blob));
            }
        }
        if cs.has_major_compaction() {
            let major_comp = cs.get_major_compaction();
            for tbl in major_comp.get_sstable_change().get_table_creates() {
                ids.insert(tbl.get_id(), FileMeta::from_table(tbl));
            }
            for blob in major_comp.get_new_blob_tables() {
                ids.insert(blob.get_id(), FileMeta::from_blob_table(blob));
            }
        }
        if cs.has_update_schema_meta() {
            schema_meta = Some(cs.get_update_schema_meta());
        }
        if let Some(reload_snap) = &reload_snap {
            self.collect_snap_ids(reload_snap, &mut ids);
        }
        if cs.has_columnar_compaction() {
            let columnar_comp = cs.get_columnar_compaction();
            for tbl in columnar_comp.get_columnar_change().get_columnar_creates() {
                ids.insert(tbl.get_id(), FileMeta::from_columnar_table(tbl));
            }
        }
        if cs.has_update_vector_index() {
            let update_vec_idx = cs.get_update_vector_index();
            for vec_idx_file in update_vec_idx.get_added() {
                ids.insert(
                    vec_idx_file.get_id(),
                    FileMeta::from_vector_index_file(vec_idx_file),
                );
            }
        }
        for file in cs.get_fts_update().get_l0_add_files() {
            ids.insert(file.get_id(), FileMeta::from_fts_l0_file(file));
        }
        for file in cs.get_fts_update().get_l1_add_files() {
            ids.insert(file.get_id(), FileMeta::from_fts_l1_file(file));
        }
        for file in cs.get_fts_update().get_l2_add_files() {
            ids.insert(file.get_id(), FileMeta::from_fts_l2_file(file));
        }
        let mut prepare_type = prepare_type;
        if let Some(snap) = snap {
            self.collect_snap_ids(snap, &mut ids);
            lock_txn_file_refs.extend(collect_snap_lock_txn_file_refs(snap));
            encryption_state = encryption_state_from_shard_properties(
                snap.get_properties(),
                self.encryption_key_manager.clone(),
                &self.master_key,
                ApiV2::get_u32_keyspace_id_by_key(snap.get_outer_start()),
            );
            prepare_type = FilePrepareType::from_snapshot(snap);
            if snap.has_schema_meta() {
                schema_meta = Some(snap.get_schema_meta());
            }
        }
        let mut prepare_metrics = PrepareChangeSetMetrics::new(
            prepare_started_at,
            change_set_kind,
            prepare_type.prepare_mode_label(),
        );
        let file_context =
            PrepareFileContext::for_change_set(operation, prepare_metrics.stats.clone());
        if let Some(schema_meta) = schema_meta {
            let schema_file_id = schema_meta.get_file_id();
            if schema_file_id != 0 {
                // schema file is already loaded.
                if let Some(file) = self.schema_files.get(&schema_file_id) {
                    cs.schema_file = Some(file.value().clone());
                } else {
                    ids.insert(schema_file_id, FileMeta::from_schema_meta());
                }
            }
        };

        let tag = ShardTag::new(self.get_engine_id(), IdVer::from_change_set(&cs));
        if let Some(table_filter) = table_filter {
            info!(
                "{} is preparing change set (before table filter)", tag;
                "ids" => ?ids.keys(),
            );
            cs.unloaded_tables = ids
                .extract_if(|_, tb| !table_filter(cs.shard_id, tb)) // !table_filter: table will not load
                .collect();
        }

        if self.opts.ignore_columnar_table_load {
            ids.retain(|_, meta| {
                meta.file_type != FileType::Columnar
                    && meta.file_type != FileType::VectorIndex
                    && meta.file_type != FileType::FtsPackedFile
                    && meta.file_type != FileType::FtsDedicatedFile
            });
        }

        (|| fail_point!("before_track_pending_files", |_| {}))();
        // Track pending files to avoid GC mistakenly deleting them before they are
        // applied to KvEngine. Will be untracked in the KvEngine::apply_change_set().
        self.track_unapplied_pending_files(
            cs.shard_id,
            cs.sequence,
            PendingFileType::ChangeSet,
            &ids,
        );
        info!(
            "{} is preparing change set, loading file by ids", tag;
            "ids" => ?ids.keys(),
            "encryption_state" => ?encryption_state,
            "prepare_type" => ?prepare_type,
        );
        self.load_tables_by_ids(
            tag,
            cs.shard_id,
            cs.shard_ver,
            &ids,
            &mut cs,
            use_direct_io,
            prepare_type,
            encryption_state.clone(),
            meta_pack_reader,
            file_context,
            admission_wait_tracker,
        )?;

        if !lock_txn_file_refs.is_empty() {
            cs.lock_txn_files = self.txn_chunk_mgr.load_txn_files_from_refs(
                cs.shard_id,
                cs.shard_ver,
                &lock_txn_file_refs,
                encryption_state.clone(),
            )?;
            info!(
                "{} is preparing change set, load lock txn files", tag;
                "lock_txn_files" => ?cs.lock_txn_files,
                "encryption_state" => ?encryption_state,
            );
        }

        (|| {
            fail_point!("after_load_local_files", cs.flush.is_some(), |_| {});
        })();

        prepare_metrics.succeed();
        Ok(cs)
    }

    fn collect_snap_ids(&self, snap: &kvenginepb::Snapshot, ids: &mut HashMap<u64, FileMeta>) {
        for blob in snap.get_blob_creates() {
            ids.insert(blob.id, FileMeta::from_blob_table(blob));
        }
        for l0 in snap.get_l0_creates() {
            ids.insert(l0.id, FileMeta::from_l0_table(l0));
        }
        for ln in snap.get_table_creates() {
            ids.insert(ln.id, FileMeta::from_table(ln));
        }
        for col in snap.get_columnar_creates() {
            ids.insert(col.id, FileMeta::from_columnar_table(col));
        }
        for vec_idx in snap.get_vector_indexes() {
            for vec_idx_file in vec_idx.get_files() {
                ids.insert(
                    vec_idx_file.id,
                    FileMeta::from_vector_index_file(vec_idx_file),
                );
            }
        }
        for file in snap.get_fts_l0_files() {
            ids.insert(file.id, FileMeta::from_fts_l0_file(file));
        }
        for file in snap.get_fts_l1_files() {
            ids.insert(file.id, FileMeta::from_fts_l1_file(file));
        }
        for file in snap.get_fts_l2_files() {
            ids.insert(file.id, FileMeta::from_fts_l2_file(file));
        }
    }

    fn load_tables_by_ids(
        &self,
        tag: ShardTag,
        shard_id: u64,
        shard_ver: u64,
        ids: &HashMap<u64, FileMeta>,
        cs: &mut ChangeSet,
        use_direct_io: bool,
        shard_prepare_type: FilePrepareType,
        encryption_state: EncryptionState,
        meta_pack_reader: Option<&MetaPackReader>,
        file_context: PrepareFileContext,
        admission_wait_tracker: Option<Arc<PrepareWaitTracker>>,
    ) -> Result<()> {
        let start_time = Instant::now_coarse();
        let (result_tx, result_rx) = tikv_util::mpsc::bounded(ids.len());
        let runtime = self.fs.get_runtime().handle();
        let opts = dfs::Options::default().with_shard(shard_id, shard_ver);
        let current_ts: Option<u64> = matches!(&shard_prepare_type, FilePrepareType::AutoIa(_))
            .then(|| TimeStamp::now().into_inner());
        let available_permits = self.dfs_load_limiter.available_permits();
        let mut join_set = tokio::task::JoinSet::new();
        let mut msg_count = 0;
        for (&id, fm) in ids {
            let fs = self.fs.clone();
            let prepare_type = if self.ia_ctx.is_enabled() {
                shard_prepare_type.convert_for_prepare_table(fm, self.opts.ia.force_ia)
            } else {
                FilePrepareType::Local {
                    transit_from_ia: shard_prepare_type.transit_from_ia(),
                }
            };

            let tiny_meta = meta_pack_reader
                .as_ref()
                .and_then(|reader| reader.get(id))
                .map(|tm| tm.try_convert_to(fm.file_type))
                .inspect(|_| {
                    PREPARE_COUNTER_VEC.tiny_meta_hit.inc();
                })
                .unwrap_or_default();

            // Try open local file first.
            let local_prepare_active = admission_wait_tracker
                .as_ref()
                .map(PrepareWaitTracker::begin_active);
            let mut table_meta_file = None;
            let file: Option<Arc<dyn File>> = match &prepare_type {
                FilePrepareType::Local { .. } => {
                    // TODO: support tiny meta.
                    self.open_local_file(id, fm.file_type, None).ok().map(|f| {
                        PREPARE_COUNTER_VEC.local_files.inc();
                        Arc::new(f) as _
                    })
                }
                FilePrepareType::Ia => self
                    .try_open_local_ia_file(tag, id, fm, use_direct_io, &tiny_meta)?
                    .map(|f| {
                        PREPARE_COUNTER_VEC.local_ia_files.inc();
                        Arc::new(f) as _
                    }),
                FilePrepareType::AutoIa(spec) => {
                    let (ia_auto_f, table_meta_f) = self.try_open_local_auto_ia_file(
                        tag,
                        id,
                        fm,
                        use_direct_io,
                        current_ts.unwrap(),
                        spec,
                        &TypedTinyMeta::None, // TODO: support tiny meta.
                    )?;
                    table_meta_file = table_meta_f;
                    ia_auto_f.map(|f| {
                        PREPARE_COUNTER_VEC.local_auto_ia_files.inc();
                        Arc::new(f) as _
                    })
                }
            };
            if let Some(file) = file {
                match cs.add_file(
                    id,
                    file,
                    fm,
                    self.cache.clone(),
                    None,
                    None,
                    FtsCache::disabled(),
                    encryption_state.clone(),
                    self.columnar_meta_cache.clone(),
                    tiny_meta,
                    self.meta_pack_scheduler.as_ref(),
                ) {
                    Ok(()) => {
                        if fm.file_type == FileType::Schema {
                            if let Some(schema_file) = cs.schema_file.as_ref() {
                                debug_assert_eq!(schema_file.get_file_id(), id);
                                self.schema_files.insert(id, schema_file.clone());
                            }
                        }
                        continue;
                    }
                    Err(e) => {
                        if should_remove_corrupted_local_file(&e) {
                            let path = self.local_file_path(id, fm.file_type);
                            remove_corrupted_local_file(&path, id, &e.to_string());
                        } else {
                            return Err(e);
                        }
                    }
                }
            }
            drop(local_prepare_active);

            // Load from remote.
            let tx = result_tx.clone();
            let fm = fm.clone();
            join_set.spawn_on(
                Self::load_file_from_remote(
                    self.dfs_load_limiter.clone(),
                    fs,
                    id,
                    fm,
                    prepare_type,
                    opts,
                    tag,
                    table_meta_file,
                    current_ts,
                    self.transition_limiter(),
                    file_context.clone(),
                    admission_wait_tracker.clone(),
                    tx,
                ),
                runtime,
            );
            if msg_count < self.opts.dfs_load_concurrency_per_request {
                msg_count += 1;
            } else {
                self.recv_file_data(
                    cs,
                    use_direct_io,
                    &result_rx,
                    encryption_state.clone(),
                    &file_context,
                )?;
            }
        }
        for _ in 0..msg_count {
            self.recv_file_data(
                cs,
                use_direct_io,
                &result_rx,
                encryption_state.clone(),
                &file_context,
            )?;
        }
        PREPARE_COUNTER_VEC.total_files.inc_by(ids.len() as u64);
        info!("{} load tables by ids", tag; "ids" => ids.len(),
            "takes" => ?start_time.saturating_elapsed(), "available_permits" => available_permits);
        Ok(())
    }

    async fn load_file_from_remote(
        dfs_load_limiter: DfsLoadLimiter,
        fs: Arc<dyn dfs::Dfs>,
        id: u64,
        fm: FileMeta,
        prepare_type: FilePrepareType,
        opts: dfs::Options,
        tag: ShardTag,
        table_meta_file: Option<Arc<dyn File>>,
        current_ts: Option<u64>,
        transition_limiter: crate::ia::transition::TransitionLimiter,
        file_context: PrepareFileContext,
        admission_wait_tracker: Option<Arc<PrepareWaitTracker>>,
        tx: tikv_util::mpsc::Sender<Result<LoadRemoteResult>>,
    ) {
        let res = async {
            let transition_file_size = if prepare_type.transit_from_ia() {
                let active_guard = admission_wait_tracker
                    .as_ref()
                    .map(PrepareWaitTracker::begin_active);
                let size_result = Self::load_remote_file_size(
                    id,
                    fm.file_type,
                    opts,
                    fs.as_ref(),
                    &file_context,
                )
                .await;
                drop(active_guard);
                match size_result {
                    Ok(total) => Some(total),
                    Err(err) => {
                        warn!(
                            "failed to get dfs file size for IA to Standard transition, fallback to unbounded loading";
                            "file_id" => id,
                            "err" => ?err
                        );
                        None
                    }
                }
            } else {
                None
            };
            let admission_wait = admission_wait_tracker
                .as_ref()
                .map(PrepareWaitTracker::begin_wait);
            let transition_remote_read_charge = match transition_file_size {
                Some(total) => Some(transition_limiter.throttle_remote_read(total).await),
                None => None,
            };
            let permit = dfs_load_limiter.acquire_permit().await;
            let (memory_guard, active_guard) = if prepare_type.is_local() {
                let size_active = admission_wait.map(PrepareWaitGuard::admit);
                let total = match transition_file_size {
                    Some(total) => Some(total),
                    None => match Self::load_remote_file_size(
                        id,
                        fm.file_type,
                        opts,
                        fs.as_ref(),
                        &file_context,
                    )
                    .await
                    {
                        Ok(total) => Some(total),
                        Err(err) => {
                            ENGINE_DFS_LOAD_MEMORY_BYPASS
                                .with_label_values(&["size_unknown"])
                                .inc();
                            warn!(
                                "failed to get dfs file size, fallback to unbounded loading";
                                "file_id" => id,
                                "err" => ?err
                            );
                            None
                        }
                    },
                };
                drop(size_active);
                match total {
                    Some(total) => {
                        let wait_guard = admission_wait_tracker
                            .as_ref()
                            .map(PrepareWaitTracker::begin_wait);
                        let guard = dfs_load_limiter.acquire_memory_blocking(total).await;
                        let active_guard = wait_guard.map(PrepareWaitGuard::admit);
                        (Some(guard), active_guard)
                    }
                    None => (
                        None,
                        admission_wait_tracker
                            .as_ref()
                            .map(PrepareWaitTracker::begin_active),
                    ),
                }
            } else {
                (None, admission_wait.map(PrepareWaitGuard::admit))
            };
            let res = match prepare_type {
                FilePrepareType::Local { .. } => {
                    Self::load_remote_table(
                        id,
                        fm.file_type,
                        opts,
                        fs.as_ref(),
                        &file_context,
                    )
                    .await
                    .map(|local_data| PreparedFileResult::Local { local_data })
                }
                FilePrepareType::Ia => Self::load_remote_table_meta(
                    tag,
                    id,
                    &fm,
                    opts,
                    fs.as_ref(),
                    &file_context,
                )
                .await
                .map(|table_meta_data| PreparedFileResult::Ia { table_meta_data }),
                FilePrepareType::AutoIa(spec) => {
                    Self::load_remote_auto_ia_file(
                        tag,
                        id,
                        &fm,
                        opts,
                        fs.as_ref(),
                        table_meta_file,
                        current_ts.unwrap(),
                        spec,
                        &file_context,
                    )
                    .await
                }
            };
            if let (true, Some(charge)) = (res.is_ok(), transition_remote_read_charge) {
                charge.commit();
            }
            res.map(|prepared| LoadRemoteResult {
                id,
                fm,
                prepared,
                permit,
                memory_guard,
                active_guard,
            })
        }
        .await;
        let _ = tx.send(res);
        // memory_guard will be passed to recv_file_data and released
        // after file processing
    }

    async fn load_remote_file_size(
        id: u64,
        file_type: FileType,
        opts: dfs::Options,
        fs: &dyn dfs::Dfs,
        file_context: &PrepareFileContext,
    ) -> dfs::Result<u64> {
        let _metrics = PrepareRemoteSizeMetrics::new(file_context);
        fs.size(id, opts.with_type(file_type)).await
    }

    fn recv_file_data(
        &self,
        cs: &mut ChangeSet,
        use_direct_io: bool,
        result_rx: &Receiver<Result<LoadRemoteResult>>,
        encryption_state: EncryptionState,
        file_context: &PrepareFileContext,
    ) -> Result<()> {
        let LoadRemoteResult {
            id,
            fm,
            prepared,
            permit,
            memory_guard: _memory_guard,
            active_guard: _active_guard,
        } = result_rx.recv().unwrap()?;
        fail_point!("doing_recv_file_data");
        fail_point!("return_recv_file_data", |_| { Ok(()) });
        let _materialize_metrics =
            PrepareMaterializeMetrics::new(file_context, prepared.materialize_bytes());
        let file: Arc<dyn File> = match prepared {
            PreparedFileResult::Local { local_data } => self
                .save_and_open_table(id, &fm, local_data, permit, use_direct_io, file_context)
                .map(|f| {
                    PREPARE_COUNTER_VEC.remote_files.inc();
                    Arc::new(f) as _
                })?,
            PreparedFileResult::Ia { table_meta_data } => self
                .save_and_open_ia_file(
                    id,
                    &fm,
                    table_meta_data,
                    Some(permit),
                    use_direct_io,
                    file_context,
                )
                .map(|f| {
                    PREPARE_COUNTER_VEC.remote_ia_files.inc();
                    Arc::new(f) as _
                })?,
            prepared @ PreparedFileResult::AutoIa { .. } => self
                .save_and_open_auto_ia_file(id, &fm, prepared, permit, use_direct_io, file_context)
                .map(|f| {
                    PREPARE_COUNTER_VEC.remote_auto_ia_files.inc();
                    Arc::new(f) as _
                })?,
        };
        if fm.file_type == FileType::Schema {
            let schema_file = SchemaFile::open(file.clone())?;
            self.schema_files.insert(id, schema_file);
        }
        let started_at = file_context.start_materialize_stage();
        let result = cs.add_file(
            file.id(),
            file,
            &fm,
            self.cache.clone(),
            None,
            None,
            FtsCache::disabled(),
            encryption_state,
            self.columnar_meta_cache.clone(),
            TypedTinyMeta::None,
            self.meta_pack_scheduler.as_ref(),
        );
        file_context.record_materialize_stage(MaterializeStage::AddFile, started_at);
        result?;
        // _memory_guard will be dropped here, releasing the memory after file
        // processing is complete
        Ok(())
    }

    pub fn load_unloaded_tables(
        &self,
        shard_id: u64,
        shard_ver: u64,
        use_direct_io: bool,
    ) -> Result<()> {
        let shard = self.get_shard(shard_id).unwrap();
        let tag = shard.tag();
        let mut cs = ChangeSet::new(kvenginepb::ChangeSet::default());
        let data = shard.get_data();
        let mut builder = ShardDataBuilder::new(data.clone());

        let load_tables = data
            .unloaded_tbls
            .iter()
            .filter(|&(_, tbl)| shard.overlap_bound(tbl.data_bound()))
            .map(|(id, tbl)| (*id, tbl.clone()))
            .collect();
        info!("{} load_unloaded_tables: {:?}", tag, load_tables);

        self.load_tables_by_ids(
            tag,
            shard_id,
            shard_ver,
            &load_tables,
            &mut cs,
            use_direct_io,
            FilePrepareType::Local {
                transit_from_ia: false,
            },
            shard.get_encryption_state(),
            None,
            PrepareFileContext::for_unloaded_tables(),
            None,
        )?;

        // level 0
        let mut new_l0s = data.l0_tbls.clone();
        // blob
        let mut new_blob_tbl_map = data.blob_tbl_map.as_ref().clone();
        // columnar
        let mut new_columnar_levels = data.col_levels.clone();
        // level n
        let mut scf_builders = vec![];
        for cf in 0..NUM_CFS {
            let scf = ShardCfBuilder::new(cf);
            scf_builders.push(scf);
        }
        for (cf, shard_cf) in data.cfs.iter().enumerate() {
            for lh in &shard_cf.levels {
                for sst in &(*lh.tables) {
                    let scf = &mut scf_builders.as_mut_slice()[cf];
                    scf.add_table(sst.clone(), lh.level);
                }
            }
        }
        // vector index
        let mut new_vec_indexes = data.vector_indexes.clone();
        // fts
        let mut new_fts_levels = data.fts_levels.deref().clone();
        let mut new_fts_l0_files = vec![];
        let mut new_fts_l1_files = vec![];
        for (id, tbl) in load_tables.into_iter() {
            match tbl.file_type {
                FileType::Sst => {
                    if tbl.level == 0 {
                        let l0 = cs.l0_tables.get(&id).unwrap().clone();
                        new_l0s.push(l0);
                    } else {
                        let sst = cs.ln_tables.get(&id).unwrap().clone();
                        let scf = &mut scf_builders.as_mut_slice()[tbl.get_cf() as usize];
                        scf.add_table(sst, tbl.get_level() as usize);
                    }
                }
                FileType::Columnar => {
                    let col_file = cs.col_files.get(&id).unwrap().clone();
                    new_columnar_levels.add_file(tbl.level as usize, col_file);
                }
                FileType::Blob => {
                    let blob_file = cs.blob_tables.get(&id).unwrap().clone();
                    new_blob_tbl_map.insert(id, blob_file);
                }
                FileType::TxnChunk | FileType::Schema => unreachable!("not supported"),
                FileType::EncryptionDict => unreachable!("EncryptionDict not supported"),
                FileType::VectorIndex => {
                    let vec_idx_file = cs.vec_index_files.get(&id).unwrap().clone();
                    new_vec_indexes.add_index_file(vec_idx_file);
                }
                FileType::FtsPackedFile => {
                    if let Some(l0_file) = cs.fts_l0_files.get(&id) {
                        new_fts_l0_files.push(l0_file.clone());
                    } else if let Some(l1_file) = cs.fts_l1_files.get(&id) {
                        new_fts_l1_files.push(l1_file.clone());
                    } else {
                        panic!("unexpected FTS file id {}", id);
                    }
                }
                FileType::FtsDedicatedFile => {
                    let l2_file = cs.fts_l2_files.get(&id).unwrap().clone();
                    new_fts_levels.insert_l2_file(l2_file);
                }
            }
        }
        if !new_fts_l0_files.is_empty() {
            new_fts_levels.mut_l0(move |l0| l0.extend(new_fts_l0_files));
        }
        if !new_fts_l1_files.is_empty() {
            new_fts_levels.mut_l1(move |l1| l1.extend(new_fts_l1_files));
        }
        new_l0s.sort_by(|a, b| b.snap_version().cmp(&a.snap_version()));
        let mut scfs = [ShardCf::new(0), ShardCf::new(1), ShardCf::new(2)];
        for cf in 0..NUM_CFS {
            let scf = &mut scf_builders.as_mut_slice()[cf];
            scfs[cf] = scf.build();
        }
        new_columnar_levels.sort();
        new_vec_indexes.sort();

        builder.set_l0_tbls(new_l0s);
        builder.set_blob_tbls(new_blob_tbl_map);
        builder.set_cfs(scfs);
        builder.set_unloaded_tbls(HashMap::new());
        builder.set_columnar_levels(new_columnar_levels);
        builder.set_vector_indexes(new_vec_indexes);
        builder.set_fts_levels(new_fts_levels);
        shard.set_data(builder.build());
        Ok(())
    }

    fn write_local_file(
        &self,
        id: u64,
        data: Bytes,
        use_direct_io: bool,
        file_type: FileType,
    ) -> Result<()> {
        let local_file_name = self.local_file_path(id, file_type);
        self.write_local_file_with_file_path(id, data, use_direct_io, &local_file_name)
    }

    fn write_prepare_local_file(
        &self,
        id: u64,
        data: Bytes,
        use_direct_io: bool,
        file_type: FileType,
        file_context: &PrepareFileContext,
    ) -> Result<()> {
        let local_file_name = self.local_file_path(id, file_type);
        self.write_prepare_local_file_with_file_path(
            id,
            data,
            use_direct_io,
            &local_file_name,
            file_context,
        )
    }

    fn write_local_file_with_file_path(
        &self,
        id: u64,
        data: Bytes,
        use_direct_io: bool,
        file_path: &Path,
    ) -> Result<()> {
        self.write_local_file_with_file_path_impl(id, data, use_direct_io, file_path, None)
    }

    fn write_prepare_local_file_with_file_path(
        &self,
        id: u64,
        data: Bytes,
        use_direct_io: bool,
        file_path: &Path,
        file_context: &PrepareFileContext,
    ) -> Result<()> {
        self.write_local_file_with_file_path_impl(
            id,
            data,
            use_direct_io,
            file_path,
            Some(file_context),
        )
    }

    fn write_local_file_with_file_path_impl(
        &self,
        id: u64,
        data: Bytes,
        use_direct_io: bool,
        file_path: &Path,
        file_context: Option<&PrepareFileContext>,
    ) -> Result<()> {
        let start_time = Instant::now_coarse();
        let tmp_file_name = Self::tmp_file_path(file_path);
        if use_direct_io {
            let mut substage_metrics = PrepareDirectWriteMetrics::new(file_context);
            let stage_started_at =
                file_context.and_then(PrepareFileContext::start_materialize_stage);
            let mut writer = if let Some(stats) = substage_metrics.stats_mut() {
                file_system::DirectWriter::new_with_batch_size_and_stats(
                    self.rate_limiter.clone(),
                    IoType::Compaction,
                    self.opts.direct_write_batch_size,
                    stats,
                )
            } else {
                file_system::DirectWriter::new_with_batch_size(
                    self.rate_limiter.clone(),
                    IoType::Compaction,
                    self.opts.direct_write_batch_size,
                )
            };
            let result = if let Some(stats) = substage_metrics.stats_mut() {
                writer.write_to_file_with_stats(data.chunk(), &tmp_file_name, stats)
            } else {
                writer.write_to_file(data.chunk(), &tmp_file_name)
            }
            .table_ctx(id, "write_local_file.direct_write_tmp");
            if let Some(file_context) = file_context {
                file_context
                    .record_materialize_stage(MaterializeStage::DirectWrite, stage_started_at);
            }
            result?;
        } else {
            let stage_started_at =
                file_context.and_then(PrepareFileContext::start_materialize_stage);
            let result =
                std::fs::File::create(&tmp_file_name).table_ctx(id, "write_local_file.create_tmp");
            if let Some(file_context) = file_context {
                file_context
                    .record_materialize_stage(MaterializeStage::TempCreate, stage_started_at);
            }
            let mut file = result?;

            let stage_started_at =
                file_context.and_then(PrepareFileContext::start_materialize_stage);
            let result = file_system::write_all_with_rate_limiter(
                &mut file,
                data.chunk(),
                &self.rate_limiter,
                256 * 1024,
            )
            .table_ctx(id, "write_local_file.write_tmp");
            if let Some(file_context) = file_context {
                file_context.record_materialize_stage(MaterializeStage::Write, stage_started_at);
            }
            let synced_data = result?;
            if synced_data < data.len() {
                let stage_started_at =
                    file_context.and_then(PrepareFileContext::start_materialize_stage);
                let result = file.sync_data().table_ctx(id, "write_local_file.sync_tmp");
                if let Some(file_context) = file_context {
                    file_context.record_materialize_stage(MaterializeStage::Sync, stage_started_at);
                }
                result?;
            }
        }

        fail_point!("before_rename_tmp_to_sst");
        let rename_time = Instant::now_coarse();
        let stage_started_at = file_context.and_then(PrepareFileContext::start_materialize_stage);
        let result =
            std::fs::rename(tmp_file_name, file_path).table_ctx(id, "write_local_file.rename");
        if let Some(file_context) = file_context {
            file_context.record_materialize_stage(MaterializeStage::Rename, stage_started_at);
        }
        result?;
        let end_time = Instant::now_coarse();
        let takes_msg = format!(
            "{:?}(w:{:?},r:{:?})", // total(write,sync,rename)
            end_time.saturating_duration_since(start_time),
            rename_time.saturating_duration_since(start_time),
            end_time.saturating_duration_since(rename_time)
        );
        info!(
            "{}: write local file {}", self.get_engine_id(), id;
            "size" => data.len(),
            "takes" => takes_msg,
            "path" => ?file_path.file_name().unwrap_or_default(),
        );
        Ok(())
    }

    pub fn write_local_file_if_not_exists(
        &self,
        id: u64,
        data: Bytes,
        file_type: FileType,
    ) -> Result<()> {
        let file_path = self.local_file_path(id, file_type);
        let _guard = self.lock_file(id);
        if !file_path.exists() {
            self.write_local_file(id, data, false, file_type)?;
        } else {
            let meta = file_path.metadata().table_ctx(id, "metadata")?;
            if meta.size() != data.len() as u64 {
                return Err(table::Error::InvalidFileSize.into());
            }
        }
        Ok(())
    }

    pub fn read_local_file(
        &self,
        id: u64,
        file_type: FileType,
        start_off: u64,
        end_off: Option<u64>,
        check_exists_only: bool,
    ) -> Result<Bytes> {
        let _guard = self.lock_file(id);
        let path = self.local_file_path(id, file_type);
        if check_exists_only {
            let _ = fs::metadata(path).table_ctx(id, "read_local_file.metadata")?;
            return Ok(Bytes::new());
        }
        let mut f = fs::File::open(path).table_ctx(id, "read_local_file.open")?;
        if let Some(end_off) = end_off {
            let mut buf = vec![0; (end_off - start_off) as usize];
            f.read_exact_at(&mut buf, start_off).dfs_ctx(id, "read")?;
            Ok(buf.into())
        } else {
            if start_off > 0 {
                f.seek(SeekFrom::Start(start_off))
                    .table_ctx(id, "read_local_file.seek")?;
            }
            let mut data = vec![];
            f.read_to_end(&mut data).table_ctx(id, "read_local_file")?;
            Ok(data.into())
        }
    }

    pub fn local_file_size(&self, id: u64, file_type: FileType) -> Result<u64> {
        let _guard = self.lock_file(id);
        let path = self.local_file_path(id, file_type);
        let meta = fs::metadata(path).table_ctx(id, "local_file_size.metadata")?;
        Ok(meta.size())
    }

    pub(crate) fn open_local_file(
        &self,
        id: u64,
        file_type: FileType,
        file_size: Option<u64>,
    ) -> Result<LocalFile> {
        let path = self.local_file_path(id, file_type);
        self.open_local_file_with_file_path(id, Some(self.fd_cache.clone()), path, file_size)
    }

    fn open_local_file_with_file_path(
        &self,
        id: u64,
        fd_cache: Option<FdCache>,
        file_path: PathBuf,
        file_size_opt: Option<u64>,
    ) -> Result<LocalFile> {
        let _guard = self.lock_file(id);
        Ok(LocalFile::open_ext(
            id,
            file_path,
            file_size_opt,
            fd_cache,
            self.loaded.load(Relaxed),
        )?)
    }

    fn try_open_local_ia_file(
        &self,
        tag: ShardTag,
        id: u64,
        fm: &FileMeta,
        use_direct_io: bool,
        tiny_meta: &TypedTinyMeta,
    ) -> Result<Option<IaFile>> {
        let IaCtx::Enabled(ia_mgr, data_dirs) = self.ia_ctx.clone() else {
            return Ok(None);
        };
        let data_dir = get_local_dir(&data_dirs, id);
        let meta_file_path = table_meta_file_local_path(id, fm.file_type, data_dir.deref());
        let mut table_meta_file = self.open_local_file_with_file_path(
            id,
            ia_mgr.get_meta_fd_cache(),
            meta_file_path.clone(),
            tiny_meta.meta_size(),
        );
        if table_meta_file.is_err() {
            if let Ok(local_file) = self.open_local_file(id, fm.file_type, tiny_meta.file_size()) {
                let table_meta_off = fm.table_meta_off as u64;
                // Read table meta from local sst file.
                if let Ok(data) = local_file
                    .read(
                        table_meta_off,
                        local_file.size() as usize - table_meta_off as usize,
                    )
                    .map_err(Into::into)
                    .and_then(|data| validate_table_meta_off(tag, id, fm, data))
                {
                    let data_len = data.len() as u64;
                    self.write_local_file_with_file_path(id, data, use_direct_io, &meta_file_path)?;
                    table_meta_file = self.open_local_file_with_file_path(
                        id,
                        ia_mgr.get_meta_fd_cache(),
                        meta_file_path,
                        Some(data_len),
                    );
                };
            }
        }
        if let Ok(table_meta_file) = table_meta_file {
            if let Ok(ia_file) = IaFile::open_with_tiny_meta(
                id,
                fm,
                Arc::new(table_meta_file),
                ia_mgr,
                tiny_meta,
                true,
            ) {
                return Ok(Some(ia_file));
            }
        }
        Ok(None)
    }

    async fn load_remote_table(
        id: u64,
        ftype: FileType,
        opts: dfs::Options,
        fs: &dyn dfs::Dfs,
        file_context: &PrepareFileContext,
    ) -> Result<Bytes> {
        let mut metrics = PrepareRemoteReadMetrics::new(file_context, ftype, RemoteReadKind::Full);
        let result = fs
            .read_file(id, opts.with_type(ftype))
            .await
            .map_err(Error::from);
        metrics.complete(&result);
        result
    }

    fn save_and_open_table(
        &self,
        id: u64,
        fm: &FileMeta,
        data: Bytes,
        permit: DfsLoadLimiterPermit,
        use_direct_io: bool,
        file_context: &PrepareFileContext,
    ) -> Result<LocalFile> {
        let data_len = data.len() as u64;
        let started_at = Instant::now_coarse();
        let write_result =
            self.write_prepare_local_file(id, data, use_direct_io, fm.file_type, file_context);
        Self::observe_materialize(
            file_context.operation,
            fm.file_type,
            data_len,
            started_at,
            &write_result,
        );
        write_result?;
        drop(permit);

        ENGINE_LEVEL_WRITE_VEC
            .with_label_values(&[&fm.get_level().to_string()])
            .inc_by(data_len);

        let stage_started_at = file_context.start_materialize_stage();
        let result = self.open_local_file(id, fm.file_type, Some(data_len));
        file_context.record_materialize_stage(MaterializeStage::Reopen, stage_started_at);
        let file = result?;
        Ok(file)
    }

    async fn load_remote_table_meta(
        tag: ShardTag,
        id: u64,
        fm: &FileMeta,
        opts: dfs::Options,
        fs: &dyn dfs::Dfs,
        file_context: &PrepareFileContext,
    ) -> Result<Bytes> {
        let mut metrics =
            PrepareRemoteReadMetrics::new(file_context, fm.file_type, RemoteReadKind::Meta);
        let opts = opts
            .with_type(fm.file_type)
            .with_start_off(fm.table_meta_off as u64);
        let result = match fs.read_file(id, opts).await.map_err(Error::from) {
            Ok(data) => {
                metrics.record_bytes(data.len());
                validate_table_meta_off(tag, id, fm, data)
            }
            Err(err) => Err(err),
        };
        metrics.complete(&result);
        result
    }

    fn save_and_open_ia_file(
        &self,
        id: u64,
        fm: &FileMeta,
        table_meta_data: Bytes,
        permit: Option<DfsLoadLimiterPermit>,
        use_direct_io: bool,
        file_context: &PrepareFileContext,
    ) -> Result<IaFile> {
        let IaCtx::Enabled(ia_mgr, data_dirs) = &self.ia_ctx else {
            unreachable!("ia_ctx should be enabled");
        };

        let data_len = table_meta_data.len() as u64;
        let data_dir = get_local_dir(data_dirs, id);
        let meta_file_path = table_meta_file_local_path(id, fm.file_type, data_dir.deref());
        let started_at = Instant::now_coarse();
        let write_result = self.write_prepare_local_file_with_file_path(
            id,
            table_meta_data,
            use_direct_io,
            &meta_file_path,
            file_context,
        );
        Self::observe_materialize(
            file_context.operation,
            fm.file_type,
            data_len,
            started_at,
            &write_result,
        );
        write_result?;
        drop(permit);

        ENGINE_LEVEL_WRITE_VEC
            .with_label_values(&[&fm.get_level().to_string()])
            .inc_by(data_len);

        let stage_started_at = file_context.start_materialize_stage();
        let result = self.open_local_file_with_file_path(
            id,
            ia_mgr.get_meta_fd_cache(),
            meta_file_path,
            Some(data_len),
        );
        file_context.record_materialize_stage(MaterializeStage::Reopen, stage_started_at);
        let meta_file = result?;
        let table_meta_file = Arc::new(meta_file);
        Ok(IaFile::open(id, fm, table_meta_file, ia_mgr.clone(), true)?)
    }

    fn observe_materialize(
        operation: PrepareFileOperation,
        file_type: FileType,
        bytes: u64,
        started_at: Instant,
        result: &Result<()>,
    ) {
        let result_label = if result.is_ok() { "success" } else { "error" };
        ENGINE_PREPARE_MATERIALIZE_TOTAL
            .with_label_values(&[operation.metric_label(), file_type.suffix(), result_label])
            .inc();
        ENGINE_PREPARE_MATERIALIZE_DURATION
            .with_label_values(&[operation.metric_label(), file_type.suffix(), result_label])
            .observe(started_at.saturating_elapsed_secs());
        if result.is_ok() {
            ENGINE_PREPARE_MATERIALIZE_BYTES
                .with_label_values(&[operation.metric_label(), file_type.suffix()])
                .inc_by(bytes);
        }
    }

    fn try_open_local_auto_ia_file(
        &self,
        tag: ShardTag,
        id: u64,
        fm: &FileMeta,
        use_direct_io: bool,
        current_ts: u64,
        spec: &StorageClassSpec,
        tiny_meta: &TypedTinyMeta,
    ) -> Result<(
        Option<IaAutoFile>,
        Option<Arc<dyn File>>, // table_meta_file
    )> {
        debug_assert_eq!(fm.file_type, FileType::Sst);
        let ia_file = self.try_open_local_ia_file(tag, id, fm, use_direct_io, tiny_meta)?;
        let Some(ia_file) = ia_file else {
            return Ok((None, None));
        };

        let SsTableProperty::MaxTs(max_ts) = SsTableCore::extract_property_from_table_meta_file(
            ia_file.table_meta_file().as_ref(),
            PROP_KEY_MAX_TS,
        )?;
        let elapsed = TimeStamp::new(current_ts).duration_since(max_ts.into());
        let target_sc = spec.target_storage_class(elapsed);
        Ok(if target_sc.is_ia() {
            let auto_ia_file = IaAutoFile::new(ia_file, None, max_ts, spec.clone());
            (Some(auto_ia_file), None)
        } else if let Ok(local_file) = self.open_local_file(id, fm.file_type, tiny_meta.file_size())
        {
            let auto_ia_file =
                IaAutoFile::new(ia_file, Some(Arc::new(local_file)), max_ts, spec.clone());
            (Some(auto_ia_file), None)
        } else {
            (None, Some(ia_file.table_meta_file().clone()))
        })
    }

    async fn load_remote_auto_ia_file(
        tag: ShardTag,
        id: u64,
        fm: &FileMeta,
        opts: dfs::Options,
        fs: &dyn dfs::Dfs,
        table_meta_file: Option<Arc<dyn File>>,
        current_ts: u64,
        spec: StorageClassSpec,
        file_context: &PrepareFileContext,
    ) -> Result<PreparedFileResult> {
        debug_assert_eq!(fm.file_type, FileType::Sst);

        let table_meta_file = if let Some(table_meta_file) = table_meta_file {
            table_meta_file
        } else {
            let table_meta =
                Self::load_remote_table_meta(tag, id, fm, opts, fs, file_context).await?;
            Arc::new(InMemFile::new(id, table_meta.clone()))
        };

        let SsTableProperty::MaxTs(max_ts) = SsTableCore::extract_property_from_table_meta_file(
            table_meta_file.as_ref(),
            PROP_KEY_MAX_TS,
        )?;
        let elapsed = TimeStamp::new(current_ts).duration_since(max_ts.into());
        let target_sc = spec.target_storage_class(elapsed);
        let table_data = if target_sc.is_ia() {
            None
        } else {
            Some(Self::load_remote_table(id, fm.file_type, opts, fs, file_context).await?)
        };
        Ok(PreparedFileResult::AutoIa {
            table_meta_file,
            local_data: table_data,
            max_ts,
            spec,
        })
    }

    fn save_and_open_auto_ia_file(
        &self,
        id: u64,
        fm: &FileMeta,
        prepared: PreparedFileResult,
        permit: DfsLoadLimiterPermit,
        use_direct_io: bool,
        file_context: &PrepareFileContext,
    ) -> Result<IaAutoFile> {
        let PreparedFileResult::AutoIa {
            table_meta_file,
            local_data,
            max_ts,
            spec,
        } = prepared
        else {
            unreachable!();
        };
        let ia_file = if table_meta_file.path().is_none() {
            let table_meta_data = table_meta_file.read_all()?;
            self.save_and_open_ia_file(id, fm, table_meta_data, None, use_direct_io, file_context)?
        } else {
            let IaCtx::Enabled(ia_mgr, _) = &self.ia_ctx else {
                unreachable!("ia_ctx should be enabled");
            };
            IaFile::open(id, fm, table_meta_file, ia_mgr.clone(), true)?
        };

        let local_file: Option<Arc<dyn File>> = if let Some(local_data) = local_data {
            let local_file =
                self.save_and_open_table(id, fm, local_data, permit, use_direct_io, file_context)?;
            Some(Arc::new(local_file) as _)
        } else {
            drop(permit);
            None
        };

        Ok(IaAutoFile::new(ia_file, local_file, max_ts, spec))
    }

    pub async fn load_schema_file(&self, id: u64) -> Result<SchemaFile> {
        if let Some(schema_file) = self.schema_files.get(&id) {
            return Ok(schema_file.clone());
        }
        let local_schema_file_path = self.local_schema_file_path(id);
        if let Ok(data) = fs::read(local_schema_file_path.as_path()) {
            let in_mem_file = InMemFile::new(id, data.into());
            match SchemaFile::open(Arc::new(in_mem_file)) {
                Ok(schema_file) => {
                    return match self.schema_files.entry(id) {
                        Entry::Occupied(e) => Ok(e.get().clone()),
                        Entry::Vacant(e) => {
                            e.insert(schema_file.clone());
                            Ok(schema_file)
                        }
                    };
                }
                Err(e) => {
                    if should_remove_corrupted_schema_file(&e) {
                        remove_corrupted_local_file(&local_schema_file_path, id, &e.to_string());
                    } else {
                        return Err(e.into());
                    }
                }
            }
        }
        let opts = dfs::Options::default().with_type(FileType::Schema);
        let data = self.fs.read_file(id, opts).await?;
        let in_mem_file = InMemFile::new(id, data.clone());
        let schema_file = SchemaFile::open(Arc::new(in_mem_file))?;
        match self.schema_files.entry(id) {
            Entry::Occupied(e) => return Ok(e.get().clone()),
            Entry::Vacant(e) => {
                e.insert(schema_file.clone());
            }
        }
        // Only the first one will write the file to disk.
        let tmp_file_name = Self::tmp_file_path(&local_schema_file_path);
        fs::write(&tmp_file_name, data.chunk()).table_ctx(id, "load_schema_file.write_tmp")?;
        fs::rename(&tmp_file_name, local_schema_file_path)
            .table_ctx(id, "load_schema_file.rename")?;
        Ok(schema_file)
    }

    pub(crate) fn local_file_path(&self, file_id: u64, file_type: FileType) -> PathBuf {
        match file_type {
            FileType::Sst => self.local_sst_file_path(file_id),
            FileType::Blob => self.local_blob_file_path(file_id),
            FileType::Schema => self.local_schema_file_path(file_id),
            FileType::Columnar => self.local_columnar_file_path(file_id),
            FileType::TxnChunk => panic!("TxnChunk files are managed by TxnChunkManager"),
            FileType::EncryptionDict => self.local_encryption_dict_file_path(file_id),
            FileType::VectorIndex => self.local_vector_index_file_path(file_id),
            FileType::FtsPackedFile => self.local_fts_packed_file_path(file_id),
            FileType::FtsDedicatedFile => self.local_fts_dedicated_file_path(file_id),
        }
    }

    pub(crate) fn local_sst_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_sst_filename(file_id))
    }

    pub(crate) fn local_blob_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_blob_filename(file_id))
    }

    pub(crate) fn local_schema_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_schema_filename(file_id))
    }

    pub(crate) fn local_columnar_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_columnar_filename(file_id))
    }

    pub(crate) fn local_encryption_dict_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_encryption_dict_filename(file_id))
    }

    pub(crate) fn local_vector_index_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_vector_index_filename(file_id))
    }

    pub(crate) fn local_fts_packed_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_fts_packed_filename(file_id))
    }

    pub(crate) fn local_fts_dedicated_file_path(&self, file_id: u64) -> PathBuf {
        get_local_dir(&self.opts.local_dirs, file_id).join(new_fts_dedicated_filename(file_id))
    }

    fn tmp_file_path(file_path: &Path) -> PathBuf {
        lazy_static::lazy_static! {
            static ref TMP_FILE_ID: AtomicU64 = AtomicU64::default();
        }
        let tmp_id = TMP_FILE_ID.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        file_path.with_extension(format!("{tmp_id}.tmp"))
    }
}

pub fn collect_snap_lock_txn_file_refs(snap: &kvenginepb::Snapshot) -> Vec<TxnFileRef> {
    let props = snap.get_properties();
    debug_assert_eq!(props.keys.len(), props.values.len());
    for (key, val) in props.get_keys().iter().zip(props.get_values().iter()) {
        if key == TXN_FILE_REF {
            let mut txn_file_refs = TxnFileRefs::new();
            txn_file_refs.merge_from_bytes(val).unwrap();
            return txn_file_refs
                .take_txn_file_refs()
                .into_iter()
                .filter(|r| !r.lock_val_prefix.is_empty())
                .collect::<Vec<_>>();
        }
    }
    vec![]
}

// For safety. Table meta offset should have been fixed. See
// `ShardMeta::fix_table_meta_offset`.
fn validate_table_meta_off(tag: ShardTag, id: u64, fm: &FileMeta, data: Bytes) -> Result<Bytes> {
    debug_assert!(fm.can_use_ia(), "{}: {}: {:?}", tag, id, fm);
    if fm.table_meta_off > 0 {
        return Ok(data);
    }

    warn!("{} validate_table_meta_off: table meta offset is 0", tag; "id" => id, "fm" => ?fm);
    match fm.file_type {
        FileType::Sst => SsTable::get_meta_data(&data).map_err(|err| {
            error!("{} validate_table_meta_off: get meta data failed", tag;
                "err" => ?err, "id" => id, "fm" => ?fm);
            Error::TableError(err)
        }),
        FileType::Columnar => {
            // Columnar must have meta offset.
            debug_assert!(false);
            Ok(data)
        }
        FileType::VectorIndex => VectorIndexFile::get_meta_data(&data).map_err(|err| {
            error!("{} validate_table_meta_off: vector index must have meta offset", tag;
                "id" => id, "fm" => ?fm);
            Error::TableError(err)
        }),
        _ => Ok(data),
    }
}

fn should_remove_corrupted_local_file(err: &Error) -> bool {
    matches!(
        err,
        Error::TableError(
            TableError::InvalidChecksum(_)
                | TableError::InvalidMagicNumber
                | TableError::InvalidFileSize,
        )
    )
}

fn should_remove_corrupted_schema_file(err: &TableError) -> bool {
    matches!(
        err,
        TableError::InvalidChecksum(_)
            | TableError::InvalidMagicNumber
            | TableError::InvalidFileSize,
    )
}

/// Remove a corrupted local cache file so the next load falls through to S3.
fn remove_corrupted_local_file(path: &std::path::Path, file_id: u64, err: &str) {
    let res = fs::remove_file(path);
    warn!(
        "remove corrupted local file";
        "file_id" => file_id,
        "path" => ?path,
        "error" => err,
        "remove_result" => ?res,
    );
}

#[derive(Debug, Clone)]
pub enum FilePrepareType {
    Local { transit_from_ia: bool },
    Ia,
    AutoIa(StorageClassSpec),
}

impl Default for FilePrepareType {
    fn default() -> Self {
        Self::Local {
            transit_from_ia: false,
        }
    }
}

impl FilePrepareType {
    fn prepare_mode_label(&self) -> &'static str {
        match self {
            Self::Local { .. } => "local",
            Self::Ia => "ia",
            Self::AutoIa(_) => "auto_ia",
        }
    }

    fn from_storage_class_spec(sc_spec: StorageClassSpec) -> Self {
        if sc_spec.must_be_ia() {
            Self::Ia
        } else if sc_spec.can_be_ia() {
            Self::AutoIa(sc_spec)
        } else {
            Self::Local {
                transit_from_ia: false,
            }
        }
    }

    pub fn from_shard_meta(meta: &ShardMeta) -> Self {
        Self::from_storage_class_spec(meta.get_storage_class_spec())
    }

    pub fn from_snapshot(snap: &kvenginepb::Snapshot) -> Self {
        Self::from_storage_class_spec(StorageClassSpec::unmarshal(
            get_shard_property(STORAGE_CLASS_KEY, snap.get_properties()).as_deref(),
        ))
    }

    pub fn not_local(&self) -> bool {
        !self.is_local()
    }

    pub fn is_local(&self) -> bool {
        matches!(self, Self::Local { .. })
    }

    pub fn transit_from_ia(&self) -> bool {
        matches!(
            self,
            Self::Local {
                transit_from_ia: true
            }
        )
    }

    pub fn convert_for_prepare_table(&self, fm: &FileMeta, force_ia: bool) -> Self {
        match fm.file_type {
            FileType::Sst if fm.can_use_ia() => {
                if force_ia {
                    Self::Ia
                } else {
                    self.clone()
                }
            }
            FileType::Columnar => Self::Ia,
            FileType::VectorIndex => Self::Ia,
            FileType::FtsPackedFile => Self::Ia,
            FileType::FtsDedicatedFile => Self::Ia,
            _ => Self::Local {
                transit_from_ia: self.transit_from_ia(),
            },
        }
    }
}

enum PreparedFileResult {
    Local {
        local_data: Bytes,
    },
    Ia {
        table_meta_data: Bytes,
    },
    AutoIa {
        table_meta_file: Arc<dyn File>,
        local_data: Option<Bytes>,
        max_ts: u64,
        spec: StorageClassSpec,
    },
}

impl PreparedFileResult {
    fn materialize_bytes(&self) -> u64 {
        match self {
            Self::Local { local_data } => local_data.len() as u64,
            Self::Ia { table_meta_data } => table_meta_data.len() as u64,
            Self::AutoIa {
                table_meta_file,
                local_data,
                ..
            } => {
                let table_meta_bytes = if table_meta_file.path().is_none() {
                    table_meta_file.size()
                } else {
                    0
                };
                table_meta_bytes + local_data.as_ref().map_or(0, |data| data.len() as u64)
            }
        }
    }
}

struct LoadRemoteResult {
    id: u64,
    fm: FileMeta,
    prepared: PreparedFileResult,
    permit: DfsLoadLimiterPermit,
    memory_guard: Option<MemoryLimiterGuard>,
    active_guard: Option<PrepareActiveGuard>,
}

#[cfg(test)]
mod tests {
    use std::{str::FromStr, sync::Arc, thread, time::Duration};

    use bytes::Bytes;
    use tidb_query_datatype::{Collation::Utf8Mb4GeneralCi, FieldTypeTp};

    use super::*;
    #[cfg(feature = "failpoints")]
    use crate::limiter::DfsLoadLimiter;
    use crate::table::{
        columnar::{new_common_handle_column_info, new_version_column_info},
        schema_file::{Schema, SchemaBuf, build_schema_file},
    };

    #[test]
    fn test_file_prepare_type_mode_label() {
        assert_eq!(
            FilePrepareType::Local {
                transit_from_ia: false,
            }
            .prepare_mode_label(),
            "local"
        );
        assert_eq!(FilePrepareType::Ia.prepare_mode_label(), "ia");
        assert_eq!(
            FilePrepareType::AutoIa(StorageClassSpec::default()).prepare_mode_label(),
            "auto_ia"
        );
    }

    #[test]
    fn test_change_set_prepare_kind_metric_label() {
        let mut cs = kvenginepb::ChangeSet::default();
        assert_eq!(
            ChangeSetPrepareKind::from_change_set(&cs).metric_label(),
            "other"
        );

        cs.set_snapshot(kvenginepb::Snapshot::default());
        assert_eq!(
            ChangeSetPrepareKind::from_change_set(&cs).metric_label(),
            "snapshot"
        );

        let mut cs = kvenginepb::ChangeSet::default();
        cs.mut_restore_shard();
        assert_eq!(
            ChangeSetPrepareKind::from_change_set(&cs).metric_label(),
            "restore"
        );
    }

    #[test]
    fn test_prepare_change_set_metrics_records_result() {
        let success =
            ENGINE_PREPARE_CHANGE_SET_TOTAL.with_label_values(&["snapshot", "local", "success"]);
        let error =
            ENGINE_PREPARE_CHANGE_SET_TOTAL.with_label_values(&["snapshot", "local", "error"]);
        let remote_read_requests = ENGINE_PREPARE_CHANGE_SET_REMOTE_READ_REQUESTS
            .with_label_values(&["snapshot", "success", "full"]);
        let remote_size_requests = ENGINE_PREPARE_CHANGE_SET_REMOTE_SIZE_REQUESTS
            .with_label_values(&["snapshot", "success"]);
        let materialize_requests = ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_REQUESTS
            .with_label_values(&["snapshot", "success"]);
        let materialize_write_duration =
            ENGINE_PREPARE_CHANGE_SET_MATERIALIZE_STAGE_CUMULATIVE_DURATION
                .with_label_values(&["snapshot", "success", "write"]);
        let direct_write_pwrite_duration =
            ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_STAGE_CUMULATIVE_DURATION
                .with_label_values(&["snapshot", "success", "pwrite"]);
        let direct_write_pwrite_calls = ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_CALLS
            .with_label_values(&["snapshot", "success"]);
        let direct_write_pwrite_logical_bytes =
            ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_LOGICAL_BYTES
                .with_label_values(&["snapshot", "success"]);
        let direct_write_pwrite_aligned_bytes =
            ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_ALIGNED_BYTES
                .with_label_values(&["snapshot", "success"]);
        let direct_write_pwrite_max_duration =
            ENGINE_PREPARE_CHANGE_SET_DIRECT_WRITE_PWRITE_MAX_DURATION
                .with_label_values(&["snapshot", "success"]);
        let success_before = success.get();
        let error_before = error.get();
        let requests_before = remote_read_requests.get_sample_count();
        let size_requests_before = remote_size_requests.get_sample_count();
        let materialize_requests_before = materialize_requests.get_sample_count();
        let materialize_write_before = materialize_write_duration.get_sample_count();
        let direct_write_pwrite_before = direct_write_pwrite_duration.get_sample_count();
        let direct_write_pwrite_calls_before = direct_write_pwrite_calls.get_sample_count();
        let direct_write_pwrite_logical_bytes_before =
            direct_write_pwrite_logical_bytes.get_sample_count();
        let direct_write_pwrite_aligned_bytes_before =
            direct_write_pwrite_aligned_bytes.get_sample_count();
        let direct_write_pwrite_max_duration_before =
            direct_write_pwrite_max_duration.get_sample_count();

        {
            let mut metrics = PrepareChangeSetMetrics::new(
                Instant::now_coarse(),
                ChangeSetPrepareKind::Snapshot,
                "local",
            );
            metrics
                .stats
                .record_remote_read(RemoteReadKind::Full, 128, 2_000_000);
            metrics.stats.record_remote_size(10_000);
            metrics.stats.record_materialize(128, 1_000_000);
            metrics
                .stats
                .record_materialize_stage(MaterializeStage::Write, 900_000);
            metrics
                .stats
                .record_direct_write_stage(DirectWriteStage::Pwrite, 800_000_000);
            metrics
                .stats
                .direct_write_pwrite_calls
                .fetch_add(4, Relaxed);
            metrics
                .stats
                .direct_write_pwrite_logical_bytes
                .fetch_add(1024 * 1024, Relaxed);
            metrics
                .stats
                .direct_write_pwrite_aligned_bytes
                .fetch_add(1024 * 1024, Relaxed);
            metrics
                .stats
                .direct_write_pwrite_max_duration_nanos
                .fetch_max(300_000_000, Relaxed);
            metrics.succeed();
        }
        {
            let _metrics = PrepareChangeSetMetrics::new(
                Instant::now_coarse(),
                ChangeSetPrepareKind::Snapshot,
                "local",
            );
        }

        assert!(success.get() > success_before);
        assert!(error.get() > error_before);
        assert!(remote_read_requests.get_sample_count() > requests_before);
        assert!(remote_size_requests.get_sample_count() > size_requests_before);
        assert!(materialize_requests.get_sample_count() > materialize_requests_before);
        assert!(materialize_write_duration.get_sample_count() > materialize_write_before);
        assert!(direct_write_pwrite_duration.get_sample_count() > direct_write_pwrite_before);
        assert!(direct_write_pwrite_calls.get_sample_count() > direct_write_pwrite_calls_before);
        assert!(
            direct_write_pwrite_logical_bytes.get_sample_count()
                > direct_write_pwrite_logical_bytes_before
        );
        assert!(
            direct_write_pwrite_aligned_bytes.get_sample_count()
                > direct_write_pwrite_aligned_bytes_before
        );
        assert!(
            direct_write_pwrite_max_duration.get_sample_count()
                > direct_write_pwrite_max_duration_before
        );
    }

    #[test]
    fn test_prepare_direct_write_metrics_records_open_error() {
        let change_set_stats = Arc::new(PrepareChangeSetStats::default());
        let context = PrepareFileContext::for_change_set(
            PrepareFileOperation::ChangeSet(ChangeSetPrepareKind::Snapshot),
            change_set_stats.clone(),
        );
        let temp_dir = tempfile::TempDir::new().unwrap();
        let missing_path = temp_dir.path().join("missing").join("direct-write");

        {
            let mut metrics = PrepareDirectWriteMetrics::new(Some(&context));
            let stats = metrics.stats_mut().unwrap();
            let mut writer = file_system::DirectWriter::new_with_stats(
                Arc::new(file_system::IoRateLimiter::new_for_test()),
                IoType::Compaction,
                stats,
            );
            writer
                .write_to_file_with_stats(&[42], &missing_path, metrics.stats_mut().unwrap())
                .unwrap_err();
        }

        assert!(change_set_stats.direct_write_stage_duration(DirectWriteStage::Alloc) > 0);
        assert!(change_set_stats.direct_write_stage_duration(DirectWriteStage::Open) > 0);
        assert_eq!(
            change_set_stats.direct_write_stage_duration(DirectWriteStage::LimiterWait),
            0
        );
        assert_eq!(change_set_stats.direct_write_pwrite_calls.load(Relaxed), 0);
        assert_eq!(
            change_set_stats
                .direct_write_pwrite_logical_bytes
                .load(Relaxed),
            0
        );
    }

    #[test]
    fn test_prepare_direct_write_metrics_aggregates_pwrite_stats() {
        const BATCH_SIZE: usize = 1024 * 1024;

        let change_set_stats = Arc::new(PrepareChangeSetStats::default());
        let context = PrepareFileContext::for_change_set(
            PrepareFileOperation::ChangeSet(ChangeSetPrepareKind::Snapshot),
            change_set_stats.clone(),
        );
        let temp_dir = tempfile::TempDir::new().unwrap();
        let path = temp_dir.path().join("direct-write");
        let data = vec![42; BATCH_SIZE + 1];

        {
            let mut metrics = PrepareDirectWriteMetrics::new(Some(&context));
            let stats = metrics.stats_mut().unwrap();
            let mut writer = file_system::DirectWriter::new_with_batch_size_and_stats(
                Arc::new(file_system::IoRateLimiter::new_for_test()),
                IoType::Compaction,
                BATCH_SIZE,
                stats,
            );
            writer
                .write_to_file_with_stats(&data, &path, metrics.stats_mut().unwrap())
                .unwrap();
        }

        assert_eq!(change_set_stats.direct_write_pwrite_calls.load(Relaxed), 2);
        assert_eq!(
            change_set_stats
                .direct_write_pwrite_logical_bytes
                .load(Relaxed),
            data.len() as u64
        );
        assert_eq!(
            change_set_stats
                .direct_write_pwrite_aligned_bytes
                .load(Relaxed),
            (BATCH_SIZE + file_system::DIRECT_WRITE_ALIGNMENT) as u64
        );
        assert!(
            change_set_stats
                .direct_write_pwrite_max_duration_nanos
                .load(Relaxed)
                > 0
        );
    }

    #[test]
    fn test_prepare_remote_read_metrics_records_all_results() {
        let stats = Arc::new(PrepareChangeSetStats::default());
        let context = PrepareFileContext::for_change_set(
            PrepareFileOperation::ChangeSet(ChangeSetPrepareKind::Snapshot),
            stats.clone(),
        );
        let success =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "full", "success"]);
        let error =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "meta", "error"]);
        let cancelled =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "meta", "cancelled"]);
        let success_before = success.get();
        let error_before = error.get();
        let cancelled_before = cancelled.get();

        {
            let mut metrics =
                PrepareRemoteReadMetrics::new(&context, FileType::Sst, RemoteReadKind::Full);
            metrics.complete(&Ok(Bytes::from_static(b"data")));
        }
        {
            let mut metrics =
                PrepareRemoteReadMetrics::new(&context, FileType::Sst, RemoteReadKind::Meta);
            metrics.record_bytes(8);
            metrics.complete(&Err(Error::RemoteRead("test error".to_owned())));
        }
        {
            let _metrics =
                PrepareRemoteReadMetrics::new(&context, FileType::Sst, RemoteReadKind::Meta);
        }

        assert!(success.get() > success_before);
        assert!(error.get() > error_before);
        assert!(cancelled.get() > cancelled_before);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Full).0, 1);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Full).1, 4);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Meta).0, 2);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Meta).1, 8);
    }

    #[test]
    fn test_load_remote_table_metrics_cover_full_and_meta_results() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = dfs::InMemFs::new();
        let stats = Arc::new(PrepareChangeSetStats::default());
        let context = PrepareFileContext::for_change_set(
            PrepareFileOperation::ChangeSet(ChangeSetPrepareKind::Snapshot),
            stats.clone(),
        );
        let full_success =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "full", "success"]);
        let full_error =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "full", "error"]);
        let meta_success =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "meta", "success"]);
        let meta_error =
            ENGINE_PREPARE_REMOTE_READ_TOTAL.with_label_values(&["snapshot", "meta", "error"]);
        let counters_before = [
            full_success.get(),
            full_error.get(),
            meta_success.get(),
            meta_error.get(),
        ];

        runtime.block_on(async {
            dfs::Dfs::create(&fs, 1, Bytes::from_static(b"full"), dfs::Options::default())
                .await
                .unwrap();
            dfs::Dfs::create(&fs, 2, Bytes::from_static(b"meta"), dfs::Options::default())
                .await
                .unwrap();

            assert_eq!(
                EngineCore::load_remote_file_size(
                    1,
                    FileType::Sst,
                    dfs::Options::default(),
                    &fs,
                    &context,
                )
                .await
                .unwrap(),
                4
            );
            EngineCore::load_remote_file_size(
                11,
                FileType::Sst,
                dfs::Options::default(),
                &fs,
                &context,
            )
            .await
            .unwrap_err();

            assert_eq!(
                EngineCore::load_remote_table(
                    1,
                    FileType::Sst,
                    dfs::Options::default(),
                    &fs,
                    &context,
                )
                .await
                .unwrap(),
                Bytes::from_static(b"full")
            );
            EngineCore::load_remote_table(
                11,
                FileType::Sst,
                dfs::Options::default(),
                &fs,
                &context,
            )
            .await
            .unwrap_err();

            let meta = FileMeta {
                file_type: FileType::Blob,
                table_meta_off: 1,
                ..Default::default()
            };
            assert_eq!(
                EngineCore::load_remote_table_meta(
                    ShardTag::new(1, IdVer::new(1, 1)),
                    2,
                    &meta,
                    dfs::Options::default(),
                    &fs,
                    &context,
                )
                .await
                .unwrap(),
                Bytes::from_static(b"eta")
            );
            EngineCore::load_remote_table_meta(
                ShardTag::new(1, IdVer::new(1, 1)),
                12,
                &meta,
                dfs::Options::default(),
                &fs,
                &context,
            )
            .await
            .unwrap_err();
        });

        assert!(full_success.get() > counters_before[0]);
        assert!(full_error.get() > counters_before[1]);
        assert!(meta_success.get() > counters_before[2]);
        assert!(meta_error.get() > counters_before[3]);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Full).0, 2);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Full).1, 4);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Meta).0, 2);
        assert_eq!(stats.get_remote_read(RemoteReadKind::Meta).1, 3);
        assert_eq!(stats.remote_size_requests.load(Relaxed), 2);
    }

    #[test]
    fn test_observe_successful_materialize() {
        let bytes_counter = ENGINE_PREPARE_MATERIALIZE_BYTES
            .with_label_values(&["snapshot", FileType::Sst.suffix()]);
        let total_counter = ENGINE_PREPARE_MATERIALIZE_TOTAL.with_label_values(&[
            "snapshot",
            FileType::Sst.suffix(),
            "success",
        ]);
        let duration = ENGINE_PREPARE_MATERIALIZE_DURATION.with_label_values(&[
            "snapshot",
            FileType::Sst.suffix(),
            "success",
        ]);
        let bytes_before = bytes_counter.get();
        let total_before = total_counter.get();
        let duration_before = duration.get_sample_count();

        EngineCore::observe_materialize(
            PrepareFileOperation::ChangeSet(ChangeSetPrepareKind::Snapshot),
            FileType::Sst,
            128,
            Instant::now_coarse(),
            &Ok(()),
        );

        assert!(bytes_counter.get() >= bytes_before + 128);
        assert!(total_counter.get() > total_before);
        assert!(duration.get_sample_count() > duration_before);
    }

    #[test]
    fn test_prepare_wait_tracker_unions_overlapping_stalls() {
        let tracker = Arc::new(PrepareWaitTracker::default());
        let started_at = Instant::now_coarse();
        let first_wait = tracker.begin_wait();
        thread::sleep(Duration::from_millis(20));
        let second_wait = tracker.begin_wait();
        thread::sleep(Duration::from_millis(20));
        drop(first_wait);
        thread::sleep(Duration::from_millis(20));
        drop(second_wait);

        let elapsed = started_at.saturating_elapsed();
        let waiting = tracker.wait_duration();
        assert!(waiting >= Duration::from_millis(40));
        assert!(waiting <= elapsed);
    }

    #[test]
    fn test_prepare_wait_tracker_excludes_wait_overlapping_active_work() {
        let tracker = Arc::new(PrepareWaitTracker::default());
        let started_at = Instant::now_coarse();
        let waiting_file = tracker.begin_wait();
        thread::sleep(Duration::from_millis(20));
        let active_file = tracker.begin_active();
        thread::sleep(Duration::from_millis(40));
        drop(active_file);
        thread::sleep(Duration::from_millis(20));
        drop(waiting_file);

        let elapsed = started_at.saturating_elapsed();
        let waiting = tracker.wait_duration();
        assert!(waiting >= Duration::from_millis(30));
        assert!(waiting < elapsed.saturating_sub(Duration::from_millis(20)));
    }

    #[test]
    fn test_tmp_file_path() {
        for p in ["/var/lib/tikv/db/100.sst", "/var/lib/tikv/db/100"] {
            let file_path = PathBuf::from(p);
            let tmp_file_path = EngineCore::tmp_file_path(&file_path);
            let path_str = tmp_file_path.to_str().unwrap();

            let segs = path_str.split('.').collect::<Vec<_>>();
            assert_eq!(segs.len(), 3);
            assert_eq!(segs[0], "/var/lib/tikv/db/100");
            u64::from_str(segs[1]).unwrap();
            assert_eq!(segs[2], "tmp");
        }
    }

    /// Test load_tables_by_ids with memory limiter using 2 concurrent threads
    /// This test verifies that memory limiter works correctly when multiple
    /// threads concurrently call load_tables_by_ids
    /// - 2KB memory cap
    /// - 2KB files with 1s sleep per file
    /// - 2 threads concurrently executing load_tables_by_ids, 2 files per
    ///   thread
    /// - Should take at least 2s due to memory limitation
    #[cfg(feature = "failpoints")]
    #[test]
    fn test_load_tables_by_ids_memory_limiter() {
        fail::cfg("doing_recv_file_data", "sleep(500)").unwrap();
        fail::cfg("return_recv_file_data", "return").unwrap();

        // Create a temporary directory for the test
        let temp_dir = tempfile::TempDir::new().unwrap();

        // Create mock components with very small memory limit
        let config = KvEngineConfig {
            dfs_load_memory_ratio: 0.25, // Very small ratio to get ~2KB limit
            ..Default::default()
        };

        let mut opts = Options::default();
        opts.local_dirs = vec![temp_dir.path().to_path_buf()];
        opts.dfs_load_memory_limit = (config.dfs_load_memory_ratio * 10f64 * 1024f64) as u64; // 2KB memory cap

        let mock_fs = Arc::new(MockDfs::new(2048)); // 2KB files with 1s sleep
        let dfs_load_limiter = DfsLoadLimiter::new(&config, &opts);

        // Create Arc<Options> that will be held until test ends
        let opts_arc = Arc::new(opts);
        // Create EngineCore for testing
        let engine_core = Arc::new(EngineCore::new_for_test(
            mock_fs.clone(),
            dfs_load_limiter,
            opts_arc,
        ));

        // Create file metadata for testing - 4 files total, 2 per thread
        let create_file_meta = |start_id: u64, count: usize| {
            let mut file_ids = HashMap::new();
            for i in 0..count {
                let id = start_id + i as u64;
                file_ids.insert(
                    id,
                    FileMeta {
                        file_type: FileType::Sst,
                        table_meta_off: 0,
                        ..Default::default()
                    },
                );
            }
            file_ids
        };

        let file_ids_1 = create_file_meta(1, 2); // Files 1, 2
        let file_ids_2 = create_file_meta(3, 2); // Files 3, 4

        let start_time = std::time::Instant::now();

        // Helper function to spawn a thread that calls load_tables_by_ids
        let spawn_loading_thread =
            |engine_core: Arc<EngineCore>, shard_id: u64, file_ids: HashMap<u64, FileMeta>| {
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Runtime::new().unwrap();
                    rt.block_on(async {
                        let wait_tracker = Arc::new(PrepareWaitTracker::default());
                        let mut cs = ChangeSet::new(kvenginepb::ChangeSet::default());
                        let tag =
                            ShardTag::new(engine_core.get_engine_id(), IdVer::new(shard_id, 1));
                        let result = engine_core.load_tables_by_ids(
                            tag,
                            shard_id,
                            1, // shard_ver
                            &file_ids,
                            &mut cs,
                            false, // use_direct_io
                            FilePrepareType::Local {
                                transit_from_ia: false,
                            },
                            EncryptionState::Disabled,
                            None, // meta_pack_reader
                            PrepareFileContext::for_change_set(
                                PrepareFileOperation::ChangeSet(ChangeSetPrepareKind::Other),
                                Arc::new(PrepareChangeSetStats::default()),
                            ),
                            Some(wait_tracker.clone()),
                        );
                        (result, wait_tracker.wait_duration())
                    })
                })
            };

        // Spawn two concurrent threads
        let handle1 = spawn_loading_thread(engine_core.clone(), 1, file_ids_1);
        let handle2 = spawn_loading_thread(engine_core.clone(), 2, file_ids_2);

        // Wait for both threads to complete
        let (result1, wait1) = handle1.join().unwrap();
        let (result2, wait2) = handle2.join().unwrap();
        assert!(result1.is_ok(), "result1 is not ok. result1: {:?}", result1);
        assert!(result2.is_ok(), "result2 is not ok. result2: {:?}", result2);
        assert!(
            wait1.saturating_add(wait2) > Duration::ZERO,
            "at least one request should record DFS memory admission waiting"
        );

        let elapsed = start_time.elapsed();

        // Verify memory limiting worked by checking timing
        // With 2KB memory cap and 2KB files, only 1 file can be loaded at a time
        // With 4 files total (2 per thread) and 1s sleep per file, it should take at
        // least 2s because the memory limiter will serialize the file loading
        // across both threads
        assert!(
            elapsed >= Duration::from_secs(2),
            "Should take at least 2s due to memory limiting and concurrent execution, elapsed: {:?}",
            elapsed
        );
    }

    // Mock DFS implementation for testing
    struct MockDfs {
        file_size: usize,
    }

    impl MockDfs {
        #[allow(unused)]
        fn new(file_size: usize) -> Self {
            Self { file_size }
        }
    }

    #[async_trait::async_trait]
    impl dfs::Dfs for MockDfs {
        fn get_prefix(&self) -> String {
            "mock_dfs".to_string()
        }

        async fn size(&self, _file_id: u64, _opts: dfs::Options) -> dfs::Result<u64> {
            Ok(self.file_size as u64)
        }

        async fn read_file(&self, _file_id: u64, _opts: dfs::Options) -> dfs::Result<Bytes> {
            let data = vec![0u8; self.file_size];
            Ok(Bytes::from(data))
        }

        async fn exists(&self, _file_id: u64, _opts: dfs::Options) -> dfs::Result<bool> {
            Ok(true)
        }

        async fn create(
            &self,
            _file_id: u64,
            _data: Bytes,
            _opts: dfs::Options,
        ) -> dfs::Result<()> {
            Ok(())
        }

        async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: dfs::Options) {
            // Mock implementation - just return
        }

        async fn permanently_remove(&self, _file_id: u64, _opts: dfs::Options) -> dfs::Result<()> {
            Ok(())
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            // Return a reference to the current runtime
            // This is a simplified implementation for testing
            std::thread_local! {
                static RUNTIME: std::cell::RefCell<Option<tokio::runtime::Runtime>> = const {std::cell::RefCell::new(None)};
            }

            RUNTIME.with(|rt| {
                let mut runtime = rt.borrow_mut();
                if runtime.is_none() {
                    *runtime = Some(tokio::runtime::Runtime::new().unwrap());
                }
                unsafe { &*(runtime.as_ref().unwrap() as *const tokio::runtime::Runtime) }
            })
        }
    }

    fn new_column_info(id: i64, is_int: bool) -> tipb::ColumnInfo {
        let mut ci = tipb::ColumnInfo::new();
        ci.set_column_id(id);
        if is_int {
            ci.set_tp(FieldTypeTp::LongLong as i32);
        } else {
            ci.set_tp(FieldTypeTp::VarChar as i32);
            ci.set_collation(Utf8Mb4GeneralCi as i32);
        }
        ci
    }

    #[test]
    fn test_corrupted_schema_file_is_deleted() {
        // Build a valid schema file.
        let schema = Schema::new(SchemaBuf::new(
            10,
            new_common_handle_column_info(),
            new_version_column_info(),
            vec![new_column_info(3, true)],
            vec![],
            0,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        ));
        let mut data = build_schema_file(1, 100, vec![schema], 0);

        // Corrupt the data by flipping a byte in the body (before the footer).
        data[0] ^= 0xFF;

        // Write the corrupted file to a temp directory.
        let tmp_dir = tempfile::tempdir().unwrap();
        let file_path = tmp_dir.path().join("schema_100.schm");
        fs::write(&file_path, &data).unwrap();
        assert!(file_path.exists());

        // Simulate load_schema_file logic: read from disk, SchemaFile::open fails.
        let read_data = fs::read(&file_path).unwrap();
        let in_mem_file = InMemFile::new(100, read_data.into());
        let result = SchemaFile::open(Arc::new(in_mem_file));

        // The fix: delete the corrupted file on error.
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("SchemaFile::open should fail on corrupted data"),
        };
        assert!(
            matches!(err, TableError::InvalidChecksum(_)),
            "SchemaFile::open should fail with InvalidChecksum"
        );
        remove_corrupted_local_file(&file_path, 100, &err.to_string());

        // Verify the corrupted file is deleted from disk.
        assert!(
            !file_path.exists(),
            "corrupted file should be deleted after checksum error"
        );
    }

    #[test]
    fn test_should_remove_local_file_only_for_corruption_errors() {
        let checksum_error =
            Error::TableError(TableError::InvalidChecksum("bad checksum".to_owned()));
        assert!(should_remove_corrupted_local_file(&checksum_error));

        let magic_error = Error::TableError(TableError::InvalidMagicNumber);
        assert!(should_remove_corrupted_local_file(&magic_error));

        let file_size_error = Error::TableError(TableError::InvalidFileSize);
        assert!(should_remove_corrupted_local_file(&file_size_error));

        let io_error = Error::TableError(TableError::Io("not a corruption error".to_owned()));
        assert!(!should_remove_corrupted_local_file(&io_error));

        let apply_error = Error::ApplyChangeSet("unexpected apply error".to_owned());
        assert!(!should_remove_corrupted_local_file(&apply_error));
    }

    #[test]
    fn test_should_remove_schema_file_only_for_corruption_errors() {
        let checksum_error = TableError::InvalidChecksum("schema checksum mismatch".to_owned());
        assert!(should_remove_corrupted_schema_file(&checksum_error));

        let magic_error = TableError::InvalidMagicNumber;
        assert!(should_remove_corrupted_schema_file(&magic_error));

        let file_size_error = TableError::InvalidFileSize;
        assert!(should_remove_corrupted_schema_file(&file_size_error));

        let io_error = TableError::Io("schema read io error".to_owned());
        assert!(!should_remove_corrupted_schema_file(&io_error));
    }
}
