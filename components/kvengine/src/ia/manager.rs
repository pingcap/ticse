// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::TryFrom,
    future::Future,
    io::{Read, Write},
    ops,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use bytes::{Buf, BufMut, Bytes};
use dashmap::DashMap;
use futures::FutureExt;
#[cfg(any(test, feature = "testexport"))]
use tikv_util::retry::sleep_async;
use tikv_util::{
    codec::number::{I64_SIZE, U8_SIZE},
    config::ReadableSize,
    deadline::{Deadline, timeout_at},
    memory::{MemoryLimiter, MemoryLimiterGuard},
    time::Instant,
    worker_pool::{WorkerPool, WorkerPoolHandle},
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinHandle,
};
use tracker::with_tls_tracker;

pub use super::memory::{PrefetchReservation, PrefetchedSegment};
use crate::{
    dfs,
    dfs::{Dfs, FileType},
    ia::{
        admission::DiskAdmission,
        flow_control::{IaIoCharge, IaIoRateLimiter},
        memory::{SegmentMemoryBudget, SegmentReadReservation},
        queue::S3FifoHandle,
        transition::TransitionLimiter,
        types::{
            FileSegmentData, FileSegmentIdent, FileSegmentPosition, GuardMap, LocalSegmentMap,
            SegmentHandle, TableMetaInfo,
        },
        util::{LocalStore, new_local_store},
    },
    metrics::{
        ENGINE_IA_MAIN_QUEUE_CAPACITY, ENGINE_IA_MANAGER_SEGMENTS_MEMORY_CAPACITY,
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_WAIT_DURATION, ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT,
        ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS, ENGINE_IA_REMOTE_READ_SEGMENT_DURATION_HISTOGRAM,
        ENGINE_IA_SMALL_QUEUE_CAPACITY,
    },
    table::{Error, Result, file::FdCache},
    try_some,
};

enum RemoteSegmentReservation {
    Disk(OwnedSemaphorePermit),
    Memory(SegmentReadReservation),
}

const MANIFEST_PERSIST_INTERVAL: Duration = Duration::from_secs(60);

const SMALL_QUEUE_MIN_SEGMENT_COUNT: i64 = 64;
const MAIN_QUEUE_MIN_SEGMENT_COUNT: i64 = 256;
const REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR: i64 = 2;

/// `buf` can be empty, which means to request the specified range of data but
/// do not actually read it. Used to prefetch segments from remote.
pub(crate) struct ReadAt<'a> {
    buf: &'a mut [u8],
    offset: u64,

    /// Get handle to keep underlying data available, even the segment is
    /// evicted.
    need_segment_handle: bool,
    prefetch: bool,
    wait_for_memory: bool,
    segment_handle: Option<SegmentHandle>,
    prefetch_reservation: Option<PrefetchReservation>,
    prefetched_segment: Option<PrefetchedSegment>,
}

impl<'a> ReadAt<'a> {
    pub(crate) fn new(buf: &'a mut [u8], offset: u64, need_segment_handle: bool) -> Self {
        Self {
            buf,
            offset,
            need_segment_handle,
            prefetch: false,
            wait_for_memory: true,
            segment_handle: None,
            prefetch_reservation: None,
            prefetched_segment: None,
        }
    }

    pub(crate) fn start_off(&self) -> u64 {
        self.offset
    }

    pub(crate) fn end_off(&self) -> u64 {
        self.offset + self.buf.len() as u64
    }

    fn read_from_segment_bytes(
        &mut self,
        ident: FileSegmentIdent,
        seg_data: &Bytes,
        memory_budget: Option<&SegmentMemoryBudget>,
    ) {
        if let Some(reservation) = self.prefetch_reservation.take() {
            self.prefetched_segment = Some(reservation.finish(ident, seg_data));
        }
        let (start_off, end_off) = (self.start_off(), self.end_off());
        debug_assert!(
            start_off <= end_off && ident.start_off <= start_off && end_off <= ident.end_off
        );
        if self.need_segment_handle {
            let data = match memory_budget {
                Some(budget) => budget.retain(ident, seg_data),
                None => seg_data.clone(),
            };
            let handle = SegmentHandle::from_bytes(ident.file_id, data);
            self.set_handle(handle);
        }
        if !self.buf.is_empty() {
            let seg_slice = seg_data.slice(
                (start_off - ident.start_off) as usize..(end_off - ident.start_off) as usize,
            );
            self.buf.copy_from_slice(&seg_slice);
        }
    }

    fn set_handle(&mut self, handle: SegmentHandle) {
        let prev = self.segment_handle.replace(handle);
        debug_assert!(prev.is_none());
    }
}

#[must_use]
struct ReadSegmentStatsCollector {
    ident: FileSegmentIdent,
    start_time: Instant,
    cache_hit: Option<bool>,
}

impl ReadSegmentStatsCollector {
    fn new(ident: FileSegmentIdent) -> Self {
        Self {
            ident,
            start_time: Instant::now_coarse(),
            cache_hit: None,
        }
    }

    fn hit(mut self) {
        self.cache_hit = Some(true);
    }

    fn miss(mut self) {
        self.cache_hit = Some(false);
    }
}

impl Drop for ReadSegmentStatsCollector {
    fn drop(&mut self) {
        let Some(cache_hit) = self.cache_hit else {
            return;
        };

        let elapsed = self.start_time.saturating_elapsed();
        if cache_hit {
            ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT.inc();
        } else {
            ENGINE_IA_REMOTE_READ_SEGMENT_DURATION_HISTOGRAM.observe(elapsed.as_secs_f64());
            ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS.inc();
        }
        debug!(
            "read segment finished";
            "ident" => %self.ident,
            "elapsed" => ?elapsed,
            "cache_hit" => cache_hit
        );
        let remote_read_segment_nanos = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        with_tls_tracker(|tracker| {
            if cache_hit {
                // Count request-visible cache accesses even when the segment was
                // populated by an earlier prefetch in the same request. The
                // remote-read counters below track only actual remote fetches.
                tracker.metrics.ia_cache_hit_count =
                    tracker.metrics.ia_cache_hit_count.saturating_add(1);
            } else {
                tracker.metrics.ia_remote_read_segment_count = tracker
                    .metrics
                    .ia_remote_read_segment_count
                    .saturating_add(1);
                tracker.metrics.ia_remote_read_segment_bytes = tracker
                    .metrics
                    .ia_remote_read_segment_bytes
                    .saturating_add(self.ident.size());
                tracker.metrics.ia_remote_read_segment_nanos = tracker
                    .metrics
                    .ia_remote_read_segment_nanos
                    .saturating_add(remote_read_segment_nanos);
            }
        });
    }
}

/// Note that the capacity is not strictly limited for performance. So some
/// additional buffer (maybe 10%) should be reserved.
#[derive(Default, Clone, Debug)]
pub struct QueueOptions {
    /// It means in memory when `path` is `None`.
    pub paths: Vec<PathBuf>,
    pub cap: i64,
}

#[derive(Default, Clone, Debug)]
pub struct IaManagerOptions {
    /// Enable the experimental, disk-only tenant limits at startup.
    pub tenant_memory_admission: bool,
    pub small_queue: QueueOptions,
    pub main_queue: QueueOptions,
    /// Keep segment payloads in the shared worker memory budget.
    pub bounded_memory_store: bool,
    /// Shared request and segment accounting for the memory backend.
    pub memory_limiter: Option<MemoryLimiter>,
    pub segment_size: i64,

    /// The minimum interval to update "freq" counter in queue.
    ///
    /// Used to handle the scene that a single request touch multiple slice of a
    /// segment and increase the freq unexpectedly.
    pub freq_update_interval: Duration,

    pub dfs_concurrency: usize,
    pub dfs_keyspace_concurrency: usize,

    // The capacity of the file descriptor cache.
    pub fd_cache_capacity: usize,

    pub table_meta_mtime_interval: Duration,

    /// Whether to enable dynamic capacity adjustment.
    pub dynamic_capacity: bool,

    /// The ratio of cache capacity to total data size.
    ///
    /// Used to dynamic adjust the cache capacity when total data size of IA
    /// changed.
    pub cache_cap_to_total_data_size_ratio: f64,

    pub disable_sync_read: bool,
    pub sync_read_concurrency: usize,
    pub sync_read_timeout: Duration,

    pub remote_read_max_throughput: ReadableSize,
    pub local_write_max_throughput: ReadableSize,
    pub io_rate_limiter_refill_period: Duration,
    pub transition_max_throughput: ReadableSize,
    pub transition_max_regions: usize,
    pub transition_wait_timeout: Duration,
}

impl IaManagerOptions {
    /// Memory-backed small queue plus two buffers per concurrent DFS read.
    /// The opt-in worker carves this amount out of its request budget once.
    pub fn disk_segment_memory_cap(&self) -> i64 {
        self.small_queue.cap
            + self.segment_size
                * self.dfs_concurrency as i64
                * REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR
    }

    /// Validate the bounded memory backend before creating any runtime state.
    pub fn validate_memory_store(&self) -> Result<()> {
        let small = self.small_queue.cap;
        let main = self.main_queue.cap;
        if !self.main_queue.paths.is_empty()
            || self.dynamic_capacity
            || small <= 0
            || main <= 0
            || self.segment_size <= 0
            || self.segment_size > small
            || self.dfs_concurrency == 0
            || self.dfs_keyspace_concurrency == 0
        {
            return Err(Error::IaMgr("memory store requires empty paths, positive static capacities/concurrency and segment-size <= mem-cap".into()));
        }
        Ok(())
    }

    pub fn total_capacity(&self) -> i64 {
        self.small_queue.cap + self.main_queue.cap
    }

    #[inline]
    pub fn small_queue_min_cap(&self) -> i64 {
        if self.dynamic_capacity {
            (self.segment_size * SMALL_QUEUE_MIN_SEGMENT_COUNT).min(self.small_queue.cap)
        } else {
            self.small_queue.cap
        }
    }

    #[inline]
    pub fn main_queue_min_cap(&self) -> i64 {
        if self.dynamic_capacity {
            (self.segment_size * MAIN_QUEUE_MIN_SEGMENT_COUNT).min(self.main_queue.cap)
        } else {
            self.main_queue.cap
        }
    }
}

#[derive(Clone)]
pub struct IaManager {
    core: Arc<IaManagerCore>,
}

impl ops::Deref for IaManager {
    type Target = IaManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl IaManager {
    pub fn new(
        opts: IaManagerOptions,
        fs: Arc<dyn dfs::Dfs>,
        meta_fd_cache: Option<FdCache>,
        runtime: WorkerPool,
    ) -> Result<Self> {
        assert!(
            opts.small_queue.paths.is_empty(),
            "small queue must be in memory"
        );

        let memory_budget = if opts.bounded_memory_store {
            opts.validate_memory_store()?;
            let shared = opts.memory_limiter.clone().ok_or_else(|| {
                Error::IaMgr("memory store requires a shared memory limiter".into())
            })?;
            if opts.small_queue.cap as u64 > shared.capacity() / 2 {
                return Err(Error::IaMgr(
                    "shared memory budget must be at least twice ia.mem-cap".into(),
                ));
            }
            Some(SegmentMemoryBudget::new(shared, opts.segment_size as u64))
        } else {
            None
        };
        info!("create IA manager"; "opts" => ?opts);
        let io_limiter = IaIoRateLimiter::new(
            opts.remote_read_max_throughput,
            opts.local_write_max_throughput,
            opts.io_rate_limiter_refill_period,
        );
        let transition_limiter = TransitionLimiter::new(
            opts.transition_max_throughput,
            opts.transition_max_regions,
            opts.transition_wait_timeout,
        );
        let main_store = new_local_store(
            opts.main_queue.paths.clone(),
            opts.fd_cache_capacity,
            io_limiter.clone(),
        );
        let segments = Arc::new(LocalSegmentMap::default());
        let segment_data_ctx = SegmentDataContext {
            segments: segments.clone(),
            main_store: main_store.clone(),
            bounded_memory_store: opts.bounded_memory_store,
        };

        let small_queue_cap = Arc::new(AtomicI64::new(opts.small_queue_min_cap()));
        let main_queue_max_cap = opts.main_queue_min_cap();
        let main_queue_cap = Arc::new(AtomicI64::new(
            memory_budget
                .as_ref()
                .map(|budget| {
                    main_queue_max_cap.min(
                        budget
                            .retention_limit()
                            .saturating_sub(opts.small_queue.cap.max(0) as u64)
                            .min(i64::MAX as u64) as i64,
                    )
                })
                .unwrap_or(main_queue_max_cap),
        ));
        let fifo = S3FifoHandle::new(
            small_queue_cap.clone(),
            main_queue_cap.clone(),
            opts.segment_size,
            opts.freq_update_interval,
            runtime.handle(),
            segment_data_ctx,
            memory_budget
                .as_ref()
                .map(SegmentMemoryBudget::retention_limit),
        );

        let dfs_concurrency = Arc::new(Semaphore::new(opts.dfs_concurrency));
        let local_segment_memory_cap = if opts.bounded_memory_store {
            opts.memory_limiter
                .as_ref()
                .unwrap()
                .capacity()
                .min(i64::MAX as u64) as i64
        } else {
            opts.disk_segment_memory_cap()
        };
        assert!(local_segment_memory_cap > 0);
        assert!(local_segment_memory_cap as usize <= Semaphore::MAX_PERMITS);
        let disk_admission = if opts.tenant_memory_admission {
            if opts.bounded_memory_store {
                return Err(Error::IaMgr("tenant admission requires disk IA".into()));
            }
            Some(DiskAdmission::new(
                local_segment_memory_cap as u64,
                opts.dfs_concurrency,
                opts.dfs_keyspace_concurrency,
            )?)
        } else {
            None
        };
        let local_segment_memory_limiter = (!opts.bounded_memory_store && disk_admission.is_none())
            .then(|| Arc::new(Semaphore::new(local_segment_memory_cap as usize)));

        let core = Arc::new(IaManagerCore {
            opts,
            fs,
            runtime,
            main_store,
            meta_fd_cache,
            loading_segments: Default::default(),
            segments,
            table_metas: Default::default(),
            small_queue_cap,
            main_queue_cap,
            fifo,
            dfs_concurrency,
            dfs_keyspace_concurrency: Default::default(),
            local_segment_memory_limiter,
            disk_admission,
            local_segment_memory_cap,
            memory_budget,
            memory_pressure: AtomicBool::new(false),
            io_limiter,
            transition_limiter,
            last_persist_manifest_time: AtomicI64::new(Instant::now_coarse().second()),
            sync_read_counter: Arc::new(()),
        });

        let mgr = Self { core };
        mgr.init()?;
        Ok(mgr)
    }
}

pub struct IaManagerCore {
    opts: IaManagerOptions,
    fs: Arc<dyn dfs::Dfs>,
    runtime: WorkerPool,
    main_store: Arc<dyn LocalStore>,
    meta_fd_cache: Option<FdCache>,

    loading_segments: GuardMap<FileSegmentIdent, ()>,
    segments: Arc<LocalSegmentMap>,

    table_metas: Arc<DashMap<u64 /* file_id */, TableMetaInfo>>,

    small_queue_cap: Arc<AtomicI64>,
    main_queue_cap: Arc<AtomicI64>,
    fifo: S3FifoHandle,

    dfs_concurrency: Arc<Semaphore>,
    dfs_keyspace_concurrency: Arc<DashMap<u32 /* keyspace_id */, Arc<Semaphore>>>,
    local_segment_memory_limiter: Option<Arc<Semaphore>>,
    disk_admission: Option<DiskAdmission>,
    memory_budget: Option<SegmentMemoryBudget>,
    memory_pressure: AtomicBool,
    local_segment_memory_cap: i64,
    io_limiter: IaIoRateLimiter,
    transition_limiter: TransitionLimiter,

    last_persist_manifest_time: AtomicI64,

    sync_read_counter: Arc<()>,
}

impl IaManagerCore {
    /// Spawns a task on the runtime that owns IA work.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.runtime.spawn(future)
    }

    /// Select the IA runtime while spawning a cancellable prefetch batch.
    pub fn enter_runtime(&self) -> tokio::runtime::EnterGuard<'_> {
        match &self.runtime {
            WorkerPool::Pool(pool) => pool.as_ref().unwrap().enter(),
            WorkerPool::Handle(handle) => handle.enter(),
        }
    }

    pub(crate) fn runtime_handle(&self) -> WorkerPoolHandle {
        self.runtime.handle()
    }

    pub fn get_dfs(&self) -> &dyn Dfs {
        self.fs.deref()
    }

    pub fn get_meta_fd_cache(&self) -> Option<FdCache> {
        self.meta_fd_cache.clone()
    }

    pub(crate) fn segment_size(&self) -> i64 {
        self.opts.segment_size
    }

    fn init(&self) -> Result<()> {
        if let Some(path) = self.main_store.main_paths().first() {
            match Manifest::read_from_path(path) {
                Ok(Some(manifest)) => {
                    self.init_from_manifest(&manifest);
                }
                Ok(None) => {}
                Err(err) => warn!("open manifest failed: {:?}", err),
            }
        }

        self.main_store.init()?;
        let mut entries = self.main_store.scan()?;
        if let Some(segments) = entries.remove("seg") {
            self.init_segments(segments)?;
        }

        ENGINE_IA_MAIN_QUEUE_CAPACITY.set(self.main_queue_cap.load(Ordering::Relaxed));
        ENGINE_IA_SMALL_QUEUE_CAPACITY.set(self.small_queue_cap.load(Ordering::Relaxed));
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_CAPACITY.set(self.local_segment_memory_cap);
        if self.memory_budget.is_some() {
            crate::metrics::ENGINE_IA_MEMORY_STORE_MAIN_BYTES.set(0);
        }

        Ok(())
    }

    fn init_from_manifest(&self, manifest: &Manifest) {
        info!("init from manifest: {:?}", manifest);
        self.adjust_queue_cap(manifest.main_queue_cap);
    }

    // TODO: take snapshot for queue & restore from it.
    fn init_segments(&self, keys: Vec<String>) -> Result<()> {
        for k in keys {
            if let Some(ident) = FileSegmentIdent::parse_local_filename(&k) {
                self.segments
                    .set_segment_data(ident, FileSegmentData::InStore);
                self.fifo.read(ident, true)?;
            }
        }
        Ok(())
    }

    /// Offset in `read_at` are absolute offsets of the file.
    pub(crate) async fn read_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        keyspace_id: Option<u32>,
        deadline: Option<Deadline>,
        read_at: &mut ReadAt<'_>,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
    ) -> Result<()> {
        let (start_off, end_off) = (read_at.start_off(), read_at.end_off());
        if start_off > end_off || start_off < ident.start_off || ident.end_off < end_off {
            debug_assert!(
                false,
                "invalid range, segment {:?}, range: {}-{}",
                ident, start_off, end_off
            );
            return Err(Error::IaMgr(format!(
                "invalid range, ident: {:?}, range: {}-{}",
                ident, start_off, end_off
            )));
        }

        let collect_ia_remote_read_stats = ReadSegmentStatsCollector::new(ident);
        debug!("read segment"; "ident" => %ident, "start_off" => start_off, "end_off" => end_off);
        if let Some(()) = self.read_segment_from_cache(ident, read_at)? {
            collect_ia_remote_read_stats.hit();
            return Ok(());
        }
        if let Some(budget) = &self.disk_admission {
            let id = keyspace_id.or_else(super::ia_file::worker_keyspace);
            let deadline =
                deadline.unwrap_or_else(|| Deadline::from_now(self.opts.sync_read_timeout));
            let read = self.read_tenant_segment(
                budget,
                ident,
                ftype,
                id,
                deadline,
                read_at,
                dfs,
                charge_ia_remote_read,
                collect_ia_remote_read_stats,
            );
            return timeout_at(deadline, read)
                .await
                .map_err(|_| Error::DeadlineExceeded(format!("disk IA read timeout: {ident}")))?;
        }
        // A bounded memory store must be able to admit each complete segment.
        if self.memory_budget.is_some() {
            self.validate_new_segment_size(ident)?;
        }

        {
            let _loading_guard = self.loading_segments.get_locked(ident).await;

            // Check cache again. Another thread may have filled the cache.
            if let Some(()) = self.read_segment_from_cache(ident, read_at)? {
                collect_ia_remote_read_stats.hit();
                return Ok(());
            }

            let prefetch = self.memory_budget.is_some()
                && read_at.buf.is_empty()
                && !read_at.need_segment_handle;
            let remote = self
                .read_segment_from_remote(
                    ident,
                    ftype,
                    keyspace_id,
                    deadline,
                    dfs,
                    charge_ia_remote_read,
                    prefetch,
                    read_at.wait_for_memory,
                    read_at
                        .prefetch_reservation
                        .as_mut()
                        .and_then(|r| r.read.take()),
                )
                .await;
            let (data, reservation) = match remote {
                Err(Error::MemoryLimitExceeded(_)) if prefetch => {
                    self.record_prefetch_skipped();
                    return Ok(());
                }
                result => result?,
            };
            let data = match reservation {
                RemoteSegmentReservation::Memory(mut reservation) => {
                    if data.len() as u64 != ident.size() {
                        return Err(Error::InvalidFileSize);
                    }
                    reservation.cached &= !self.memory_pressure();
                    let cached = reservation.cached;
                    let data = reservation.into_bytes(data);
                    if cached {
                        self.cache_segment(ident, FileSegmentData::accounted_memory(data.clone()))?;
                    } else {
                        crate::metrics::ENGINE_IA_MEMORY_STORE_ADMISSION_TOTAL
                            .with_label_values(&["cache_bypass"])
                            .inc();
                    }
                    data
                }
                RemoteSegmentReservation::Disk(permit) => {
                    self.cache_segment(ident, FileSegmentData::in_memory(data.clone(), permit))?;
                    data
                }
            };
            // Publish request protection before releasing the loading lock,
            // even if FIFO has already evicted the ordinary cache entry.
            read_at.read_from_segment_bytes(ident, &data, self.memory_budget.as_ref());
        }
        collect_ia_remote_read_stats.miss();
        Ok(())
    }

    /// Do not hold a loading lock while waiting for rate or DFS admission.
    /// If a concurrent load won, refund everything before joining it.
    async fn read_tenant_segment(
        &self,
        budget: &DiskAdmission,
        ident: FileSegmentIdent,
        ftype: FileType,
        id: Option<u32>,
        deadline: Deadline,
        read_at: &mut ReadAt<'_>,
        dfs: Option<&dyn Dfs>,
        throttle: bool,
        stats: ReadSegmentStatsCollector,
    ) -> Result<()> {
        loop {
            let charge = if throttle {
                Some(self.io_limiter.throttle_remote_read(ident.size()).await)
            } else {
                None
            };
            let Some(download) = budget.admit(id, ident.size(), read_at.prefetch).await? else {
                return Ok(());
            };
            let mut lock = std::pin::pin!(self.loading_segments.get_locked(ident));
            let Some(_guard) = lock.as_mut().now_or_never() else {
                drop(download);
                drop(charge);
                let _guard = lock.await;
                if self.read_segment_from_cache(ident, read_at)?.is_some() {
                    stats.hit();
                    return Ok(());
                }
                continue;
            };
            if self.read_segment_from_cache(ident, read_at)?.is_some() {
                stats.hit();
                return Ok(());
            }
            if deadline.check().is_err() {
                return Err(Error::DeadlineExceeded(format!(
                    "disk IA dispatch timeout: {ident}"
                )));
            }
            let (data, reservation) = self
                .fetch_segment(
                    ident,
                    ftype,
                    dfs,
                    charge,
                    download.flight,
                    download.reservation,
                )
                .await?;
            let (data, tag) = reservation.finish(data)?;
            if let Some(tag) = tag {
                self.cache_segment(ident, FileSegmentData::tenant_memory(data.clone(), tag))?;
            }
            read_at.read_from_segment_bytes(ident, &data, None);
            stats.miss();
            return Ok(());
        }
    }

    fn validate_new_segment_size(&self, ident: FileSegmentIdent) -> Result<()> {
        let small_queue_cap = self.small_queue_cap.load(Ordering::Relaxed);
        if small_queue_cap > 0 && ident.size() > small_queue_cap as u64 {
            return Err(Error::IaMgr(format!(
                "IA cache item exceeds live memory capacity: ident: {ident:?}, size: {}, capacity: {small_queue_cap}",
                ident.size()
            )));
        }
        Ok(())
    }

    fn cache_segment(&self, ident: FileSegmentIdent, data: FileSegmentData) -> Result<()> {
        self.segments.set_segment_data(ident, data);
        let admitted = if self.memory_budget.is_some() {
            self.fifo.admit(ident)
        } else {
            self.fifo.read(ident, false)
        };
        if let Err(err) = admitted {
            self.segments.remove(ident);
            return Err(err);
        }
        Ok(())
    }

    /// Acquire shared request memory, reclaiming idle memory-store cache once
    /// if needed. `limiter` must be the manager's shared limiter for a memory
    /// store; disk stores acquire directly without cache reclamation.
    pub async fn acquire_memory(
        &self,
        bytes: u64,
        limiter: &MemoryLimiter,
    ) -> std::result::Result<MemoryLimiterGuard, u64> {
        match limiter.acquire(bytes) {
            Ok(memory) => return Ok(memory),
            Err(exceeded) if self.memory_budget.is_none() || bytes > limiter.capacity() => {
                return Err(exceeded);
            }
            Err(_) => {}
        }
        match self.fifo.acquire_memory(limiter.clone(), bytes).await {
            Ok(memory) => Ok(memory),
            Err(Error::MemoryLimitExceeded(exceeded)) => Err(exceeded),
            Err(err) => {
                warn!("reclaim IA memory for shared admission failed"; "err" => ?err);
                limiter.acquire(bytes)
            }
        }
    }

    /// Reclaim cache references under memory pressure. Pinned readers retain
    /// their charges; reclamation never waits for them. Disk caches are
    /// untouched.
    pub async fn reclaim_memory(&self, bytes: u64) -> Result<()> {
        if let Some(budget) = &self.memory_budget {
            self.fifo
                .reclaim_memory(budget.reclaim_shared(bytes))
                .await?;
        }
        Ok(())
    }

    /// Publish the worker's sampled RSS pressure. Only bounded memory stores
    /// participate; disk-backed managers keep their existing admission policy.
    pub fn set_memory_pressure(&self, high: bool) {
        self.memory_pressure
            .store(high && self.memory_budget.is_some(), Ordering::Relaxed);
    }

    /// Whether the worker's latest RSS sample reached its memory high water.
    pub fn memory_pressure(&self) -> bool {
        self.memory_pressure.load(Ordering::Relaxed)
    }

    fn record_prefetch_skipped(&self) {
        crate::metrics::ENGINE_IA_MEMORY_STORE_ADMISSION_TOTAL
            .with_label_values(&["prefetch_skipped"])
            .inc();
    }

    async fn read_segment_from_remote(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        keyspace_id: Option<u32>,
        deadline: Option<Deadline>,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
        prefetch: bool,
        wait_for_memory: bool,
        reserved: Option<SegmentReadReservation>,
    ) -> Result<(Bytes, RemoteSegmentReservation)> {
        if prefetch && self.memory_pressure() {
            return Err(Error::MemoryLimitExceeded(ident.size()));
        }

        // Demand reserves after throttling; batch prefetch already holds its
        // complete admission and refunds it on cancellation or rejection.
        let remote_read_charge = if charge_ia_remote_read {
            let charge = self.io_limiter.throttle_remote_read(ident.size()).await;
            if deadline.is_some_and(|d| d.check().is_err()) {
                return Err(Error::DeadlineExceeded(format!(
                    "throttle remote read timeout: {ident}"
                )));
            }
            Some(charge)
        } else {
            None
        };

        let acquire_dfs = async || {
            let permit = self.acquire_concurrency_permit(keyspace_id).await;
            if deadline.is_some_and(|d| d.check().is_err()) {
                return Err(Error::DeadlineExceeded(format!(
                    "acquire concurrency permit timeout: {ident}"
                )));
            }
            Ok(permit)
        };

        // Only disk reads can wait for memory with DFS held. Memory-store
        // reads may depend on a reserved prefetch that still needs DFS.
        let mut disk_permit = None;
        let mut reservation = if let Some(reserved) = reserved {
            RemoteSegmentReservation::Memory(reserved)
        } else if let Some(budget) = &self.memory_budget {
            RemoteSegmentReservation::Memory(
                budget
                    .reserve_read(ident, prefetch, deadline, &self.fifo, wait_for_memory)
                    .await?,
            )
        } else {
            let permits = self.local_segment_memory_permits_for_bytes(ident.size())?;
            disk_permit = Some(acquire_dfs().await?);
            RemoteSegmentReservation::Disk(self.acquire_remote_read_memory(permits).await?)
        };
        if deadline.is_some_and(|d| d.check().is_err()) {
            return Err(Error::DeadlineExceeded(format!(
                "acquire remote read memory timeout: {ident}"
            )));
        }
        if let RemoteSegmentReservation::Memory(reservation) = &mut reservation {
            self.memory_budget.as_ref().unwrap().track_read(reservation);
        }
        let permit = match disk_permit {
            Some(permit) => permit,
            None => acquire_dfs().await?,
        };
        if prefetch && self.memory_pressure() {
            return Err(Error::MemoryLimitExceeded(ident.size()));
        }
        self.fetch_segment(ident, ftype, dfs, remote_read_charge, permit, reservation)
            .await
    }

    async fn fetch_segment<P: Send + 'static, R: Send + 'static>(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        dfs: Option<&dyn Dfs>,
        remote_read_charge: Option<IaIoCharge>,
        permit: P,
        reservation: R,
    ) -> Result<(Bytes, R)> {
        let opts = dfs::Options::default()
            .with_type(ftype)
            .with_start_off(ident.start_off)
            .with_end_off(ident.end_off);
        // Keep admission and IO charge in the read until it finishes or is
        // cancelled. Return the memory permit with the bytes so a completed
        // but unreceived result remains accounted.
        let read = async move |dfs: &dyn Dfs| {
            let _permit = permit;
            let data = dfs.read_file(ident.file_id, opts).await?;
            if let Some(remote_read_charge) = remote_read_charge {
                remote_read_charge.commit();
            }
            Ok::<_, Error>((data, reservation))
        };
        if let Some(dfs) = dfs {
            read(dfs).await
        } else {
            let dfs = self.fs.clone();
            let runtime = dfs.get_runtime().handle().clone();
            let task = runtime.spawn(async move { read(dfs.as_ref()).await });
            let abort = task.abort_handle();
            // The task keeps its reservations until cancellation actually finishes.
            tikv_util::defer! { abort.abort() }
            task.await.map_err(|err| Error::Other(err.to_string()))?
        }
    }

    async fn acquire_remote_read_memory(&self, permits: u32) -> Result<OwnedSemaphorePermit> {
        let wait_start = Instant::now_coarse();
        let permit = self
            .local_segment_memory_limiter
            .as_ref()
            .unwrap()
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|err| Error::IaMgr(format!("IA segment memory limiter closed: {err:?}")))?;

        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_WAIT_DURATION
            .observe(wait_start.saturating_elapsed().as_secs_f64());
        Ok(permit)
    }

    fn local_segment_memory_permits_for_bytes(&self, bytes: u64) -> Result<u32> {
        if bytes > self.local_segment_memory_cap as u64 {
            return Err(Error::IaMgr(format!(
                "IA segment exceeds memory admission cap: size: {bytes}, cap: {}",
                self.local_segment_memory_cap
            )));
        }
        u32::try_from(bytes).map_err(|_| {
            Error::IaMgr(format!(
                "IA segment exceeds memory admission permit limit: size: {bytes}, permit_limit: {}",
                u32::MAX
            ))
        })
    }

    fn read_segment_from_cache(
        &self,
        ident: FileSegmentIdent,
        read_at: &mut ReadAt<'_>,
    ) -> Result<Option<()>> {
        if let Some(data) = self.memory_budget.as_ref().and_then(|b| b.retained(ident)) {
            if !self.memory_pressure()
                && self.memory_budget.as_ref().unwrap().can_retain()
                && !self.segments.contains(ident)
            {
                self.cache_segment(ident, FileSegmentData::accounted_memory(data.clone()))?;
            }
            read_at.read_from_segment_bytes(ident, &data, self.memory_budget.as_ref());
            self.fifo.read(ident, false)?;
            return Ok(Some(()));
        }
        let segment_data = try_some!(self.segments.get_segment(ident));
        let res = match &segment_data {
            FileSegmentData::InMem(data) => {
                read_at.read_from_segment_bytes(ident, data.bytes(), self.memory_budget.as_ref());
                Some(())
            }
            FileSegmentData::InStore => self.read_segment_from_local_store(ident, read_at)?,
        };

        if res.is_some() {
            self.fifo.read(ident, false)?;
        }
        Ok(res)
    }

    // Note: when `read_at.buf` is empty, the existence of segment is not checked.
    fn read_segment_from_local_store(
        &self,
        ident: FileSegmentIdent,
        read_at: &mut ReadAt<'_>,
    ) -> Result<Option<()>> {
        debug!("read segment from local"; "ident" => %ident);
        let local_filename = ident.local_filename();
        if read_at.need_segment_handle {
            match self.main_store.handle(ident.file_id, &local_filename)? {
                Some(handle) => read_at.set_handle(handle),
                None => return Ok(None),
            }
        }
        if read_at.buf.is_empty() {
            return Ok(Some(()));
        }
        self.main_store.read_at(
            ident.file_id,
            &local_filename,
            read_at.buf,
            read_at.offset - ident.start_off,
        )
    }

    // Note: It's possible that the segment is of `SegmentData::InStore` but
    // actually not existed. In such condition this method will still return
    // true.
    pub fn is_segment_cached(&self, ident: FileSegmentIdent) -> bool {
        self.segments.get_segment(ident).is_some()
            || self
                .memory_budget
                .as_ref()
                .is_some_and(|budget| budget.retained(ident).is_some())
    }

    pub fn segment_cached_position(&self, ident: FileSegmentIdent) -> FileSegmentPosition {
        match self.segments.get_segment(ident) {
            Some(FileSegmentData::InMem(_)) => FileSegmentPosition::InMem,
            Some(FileSegmentData::InStore) => FileSegmentPosition::InStore,
            None => FileSegmentPosition::NotExist,
        }
    }

    /// Reserve a complete request's prefetch before starting any downloads.
    /// Insufficient memory skips the batch. Disk stores need no reservations.
    pub async fn reserve_prefetch(
        &self,
        segments: &[(FileSegmentIdent, FileType)],
    ) -> Result<Option<Vec<PrefetchReservation>>> {
        let Some(budget) = &self.memory_budget else {
            return Ok(Some(Vec::new()));
        };
        if !self.memory_pressure() {
            if let Some(reservations) = budget
                .reserve_prefetch(segments.iter().map(|s| s.0), &self.fifo)
                .await?
            {
                return Ok(Some(reservations));
            }
        }
        self.record_prefetch_skipped();
        Ok(None)
    }

    /// Prefetches one segment. Retain the returned guard through request
    /// execution when using a batch reservation, so FIFO eviction cannot cause
    /// another remote read of this segment.
    ///
    /// When `dfs` is provided, the caller must poll this future on a runtime
    /// supported by that DFS implementation.
    pub async fn prefetch_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        keyspace_id: u32,
        deadline: Deadline,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
        reservation: Option<PrefetchReservation>,
    ) -> Result<Option<PrefetchedSegment>> {
        let mut buf: [u8; 0] = [];
        let mut read_at = ReadAt::new(buf.as_mut_slice(), ident.start_off, false);
        read_at.prefetch = true;
        read_at.prefetch_reservation = reservation;
        self.read_segment(
            ident,
            ftype,
            Some(keyspace_id),
            Some(deadline),
            &mut read_at,
            dfs,
            charge_ia_remote_read,
        )
        .await?;
        Ok(read_at.prefetched_segment)
    }

    /// Returns a handle for one cached or remotely loaded segment.
    /// With `wait_for_memory` disabled, memory-store admission reclaims cache
    /// once and returns an error if the shared budget is still insufficient.
    ///
    /// When `dfs` is provided, the caller must poll this future on a runtime
    /// supported by that DFS implementation.
    pub async fn get_segment_handle(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
        wait_for_memory: bool,
    ) -> Result<SegmentHandle> {
        let mut buf: [u8; 0] = [];
        let mut read_at = ReadAt::new(buf.as_mut_slice(), ident.start_off, true);
        read_at.wait_for_memory = wait_for_memory;
        self.read_segment(
            ident,
            ftype,
            None,
            None,
            &mut read_at,
            dfs,
            charge_ia_remote_read,
        )
        .await?;
        let handle = read_at.segment_handle.unwrap();
        debug!("get segment handle"; "ident" => ?ident, "ftype" => ?ftype, "handle" => ?handle);
        Ok(handle)
    }

    pub async fn acquire_concurrency_permit(
        &self,
        keyspace_id: Option<u32>,
    ) -> (Option<OwnedSemaphorePermit>, OwnedSemaphorePermit) {
        let keyspace_permit = match keyspace_id {
            Some(keyspace_id) => {
                let sem = self
                    .dfs_keyspace_concurrency
                    .entry(keyspace_id)
                    .or_insert_with(|| Arc::new(Semaphore::new(self.opts.dfs_keyspace_concurrency)))
                    .clone();
                Some(sem.acquire_owned().await.unwrap())
            }
            None => None,
        };
        let global_permit = self.dfs_concurrency.clone().acquire_owned().await.unwrap();
        (keyspace_permit, global_permit)
    }

    pub fn cache_hit_rate(&self) -> f64 {
        let hit = ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT.get();
        let miss = ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS.get();
        let total = hit + miss;
        if total > 0 {
            hit as f64 / total as f64
        } else {
            0.0
        }
    }

    pub fn contains_segment(&self, ident: FileSegmentIdent) -> bool {
        self.segments.contains(ident)
    }

    pub fn main_store_paths(&self) -> &[PathBuf] {
        self.main_store.main_paths()
    }

    pub fn access_table_meta(&self, file_id: u64) -> bool /* should_set_mtime */ {
        match self.table_metas.entry(file_id) {
            dashmap::mapref::entry::Entry::Vacant(e) => {
                e.insert(TableMetaInfo::default());
                // Return false because:
                // The cop worker on spot instances will restart frequently for a short while.
                // If return true here, we will set mtime more than expected.
                // On the other hand, as the lifetime of table meta are much longer than
                // interval (24h vs. 1h by default), miss one or two times of
                // set mtime will not impact too much.
                false
            }
            dashmap::mapref::entry::Entry::Occupied(mut e) => {
                let meta = e.get_mut();
                let now = Instant::now_coarse();
                let last_set_mtime =
                    Instant::from_timespec_second_coarse(meta.last_set_mtime_instant_sec);
                if now.saturating_duration_since(last_set_mtime)
                    >= self.opts.table_meta_mtime_interval
                {
                    meta.last_set_mtime_instant_sec = now.second();
                    true
                } else {
                    false
                }
            }
        }
    }

    pub fn remove_table_meta(&self, file_id: u64) {
        self.table_metas.remove(&file_id);
        if let Some(cache) = self.meta_fd_cache.as_ref() {
            cache.remove(file_id)
        }
    }

    pub fn notify_total_data_size(&self, total_data_size: u64) {
        if self.memory_budget.is_some() {
            return;
        }
        let main_queue_cap =
            (total_data_size as f64 * self.opts.cache_cap_to_total_data_size_ratio) as i64;
        self.adjust_queue_cap(main_queue_cap);
        self.persist_manifest();
    }

    fn adjust_queue_cap(&self, main_queue_cap: i64) {
        if !self.opts.dynamic_capacity {
            return;
        }

        let main_cap =
            main_queue_cap.clamp(self.opts.main_queue_min_cap(), self.opts.main_queue.cap);

        // Should use f64. Otherwise, overflow may happen.
        let small_cap = (main_cap as f64 / self.opts.main_queue.cap as f64
            * self.opts.small_queue.cap as f64) as i64;
        let small_cap = small_cap.max(self.opts.small_queue_min_cap());

        let old_main_cap = self.main_queue_cap.swap(main_cap, Ordering::Relaxed);
        let old_small_cap = self.small_queue_cap.swap(small_cap, Ordering::Relaxed);

        if old_main_cap != main_cap || old_small_cap != small_cap {
            ENGINE_IA_MAIN_QUEUE_CAPACITY.set(main_cap);
            ENGINE_IA_SMALL_QUEUE_CAPACITY.set(small_cap);
            info!(
                "adjust queue cap: small: {}->{}, main: {}->{}",
                old_small_cap, small_cap, old_main_cap, main_cap
            );
        }
    }

    fn persist_manifest(&self) {
        let Some(path) = self.main_store.main_paths().first() else {
            return;
        };

        let last_time_secs = self.last_persist_manifest_time.load(Ordering::Relaxed);
        if Instant::from_timespec_second_coarse(last_time_secs).saturating_elapsed()
            < Self::manifest_persist_interval()
        {
            return;
        }
        if self
            .last_persist_manifest_time
            .compare_exchange_weak(
                last_time_secs,
                Instant::now_coarse().second(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }

        let main_queue_cap = self.main_queue_cap.load(Ordering::Relaxed);
        let manifest = Manifest { main_queue_cap };
        if let Err(err) = manifest.persist_to_path(path) {
            warn!("persist manifest failed"; "err" => ?err);
        }
    }

    pub(crate) fn acquire_sync_read(&self) -> Result<(Arc<()>, Duration)> {
        if self.opts.disable_sync_read {
            return Err(Error::IaMgr("sync read disabled".to_string()));
        }
        let guard = self.sync_read_counter.clone();
        if Arc::strong_count(&guard) > self.opts.sync_read_concurrency + 1 {
            Err(Error::IaMgr("sync read limit exceeded".to_string()))
        } else {
            Ok((guard, self.opts.sync_read_timeout))
        }
    }

    pub fn update_io_rate_limits(
        &self,
        remote_read_max_throughput: ReadableSize,
        local_write_max_throughput: ReadableSize,
    ) {
        self.io_limiter
            .update(remote_read_max_throughput, local_write_max_throughput);
    }

    pub fn update_remote_read_rate_limit(&self, remote_read_max_throughput: ReadableSize) {
        self.io_limiter
            .update_remote_read(remote_read_max_throughput);
    }

    pub fn update_local_write_rate_limit(&self, local_write_max_throughput: ReadableSize) {
        self.io_limiter
            .update_local_write(local_write_max_throughput);
    }

    /// Returns the per-store limiter used by storage-class transition
    /// materialization.
    pub fn transition_limiter(&self) -> TransitionLimiter {
        self.transition_limiter.clone()
    }

    #[inline]
    fn manifest_persist_interval() -> Duration {
        if cfg!(debug_assertion) {
            return Duration::from_secs(3);
        }
        MANIFEST_PERSIST_INTERVAL
    }
}

#[cfg(any(test, feature = "testexport"))]
impl IaManager {
    // Flush all tasks and wait for completion.
    pub async fn flush_tasks(&self, timeout: Duration) -> Result<()> {
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < timeout {
            let pending_tasks = self.fifo.flush_tasks().await?;
            if pending_tasks == 0 {
                return Ok(());
            }
            sleep_async(Duration::from_millis(100)).await;
        }
        Err(Error::IaMgr("wait for pending tasks timeout".to_string()))
    }

    pub async fn get_local_segments(
        &self,
    ) -> Vec<(
        FileSegmentIdent,
        crate::ia::types::FileSegmentData,
        Option<crate::ia::queue::QueueItem>,
    )> {
        let local_segments = self.segments.get_all();
        let mut segments = Vec::with_capacity(local_segments.len());
        // TODO: find segments in queue but not in local store.
        for (ident, segment) in local_segments {
            let queue_item = self.fifo.get_item(ident).await.unwrap();
            segments.push((ident, segment, queue_item));
        }
        segments
    }

    /// Returns bytes committed to the IA remote-read limiter.
    pub fn remote_read_total_bytes_consumed(&self) -> usize {
        self.io_limiter.remote_read_total_bytes_consumed()
    }
}

#[cfg(test)]
impl SegmentDataContext {
    pub(crate) fn set_segment_data_for_test(
        &self,
        ident: FileSegmentIdent,
        segment_data: FileSegmentData,
    ) -> Option<FileSegmentData> {
        self.segments.set_segment_data(ident, segment_data)
    }
}

#[derive(Clone)]
pub(crate) struct SegmentDataContext {
    segments: Arc<LocalSegmentMap>,
    main_store: Arc<dyn LocalStore>,
    pub(crate) bounded_memory_store: bool,
}

impl SegmentDataContext {
    #[inline]
    pub(crate) fn set_segment_data_from_mem_to_store(
        &self,
        ident: FileSegmentIdent,
    ) -> std::result::Result<(), Option<FileSegmentData>> {
        self.segments.set_segment_data_from_mem_to_store(ident)
    }

    #[inline]
    pub(crate) fn get_segment_data(&self, ident: FileSegmentIdent) -> Option<FileSegmentData> {
        self.segments.get_segment(ident)
    }

    #[inline]
    pub(crate) fn remove_segment_data(&self, ident: FileSegmentIdent) -> Option<FileSegmentData> {
        self.segments.remove(ident)
    }

    #[inline]
    pub(crate) fn remove_from_main_store(&self, ident: FileSegmentIdent) -> Result<Option<()>> {
        self.main_store
            .remove(ident.file_id, &ident.local_filename())
    }

    #[inline]
    pub(crate) fn save_to_main_store(&self, ident: FileSegmentIdent, bytes: Bytes) -> Result<()> {
        self.main_store
            .save(ident.file_id, &ident.local_filename(), bytes)
    }

    #[cfg(test)]
    pub(crate) fn new_for_test() -> Self {
        Self {
            bounded_memory_store: false,
            main_store: Arc::new(crate::ia::util::LocalMemoryStore::default()),
            segments: Arc::new(LocalSegmentMap::default()),
        }
    }
}

const MANIFEST_FORMAT_VER: u8 = 1;
const MANIFEST_FILE_NAME: &str = "manifest";

#[derive(Debug, PartialEq)]
struct Manifest {
    main_queue_cap: i64,
    // TODO: main queue snapshot
}

impl Manifest {
    fn marshal(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(U8_SIZE /* ver */ + I64_SIZE /* main_queue_cap */);
        buf.put_u8(MANIFEST_FORMAT_VER);
        buf.put_i64_le(self.main_queue_cap);
        buf
    }

    fn unmarshal(mut data: &[u8]) -> Result<Self> {
        if data.len() < U8_SIZE + I64_SIZE {
            return Err(Error::IaMgr("manifest data too small".to_string()));
        }

        let ver = data.get_u8();
        if ver != MANIFEST_FORMAT_VER {
            return Err(Error::IaMgr(format!("manifest version not match: {ver}")));
        }

        let main_queue_cap = data.get_i64_le();
        Ok(Self { main_queue_cap })
    }

    fn persist_to_path(&self, path: &Path) -> std::io::Result<()> {
        let mut f = tempfile::Builder::new()
            .prefix(MANIFEST_FILE_NAME)
            .tempfile_in(path)?;
        f.write_all(&self.marshal())?;
        f.flush()?;
        f.persist(path.join(MANIFEST_FILE_NAME))?;
        Ok(())
    }

    fn read_from_path(path: &Path) -> Result<Option<Self>> {
        let mut f = match std::fs::File::open(path.join(MANIFEST_FILE_NAME)) {
            Ok(f) => f,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None);
            }
            Err(err) => return Err(Error::IaMgr(format!("open manifest error {err:?}"))),
        };
        let mut data = vec![];
        f.read_to_end(&mut data)
            .map_err(|e| Error::IaMgr(format!("read manifest error {e:?}")))?;
        Ok(Some(Self::unmarshal(&data)?))
    }
}

#[cfg(any(test, feature = "testexport"))]
#[cfg_attr(feature = "testexport", allow(unused))]
pub mod tests {
    use std::sync::atomic::AtomicUsize;

    use futures::FutureExt;
    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::{
        dfs::{InMemFs, Options},
        ia::{
            queue::QueueItemPos,
            util::{IaCapacity, IaManagerOptionsBuilder},
        },
    };

    fn memory_store_manager(
        runtime: &tokio::runtime::Runtime,
        fs: Arc<dyn Dfs>,
        budget: MemoryLimiter,
    ) -> IaManager {
        memory_store_manager_with_capacity(runtime, fs, budget, 2, 4, 1, 1)
    }

    fn memory_store_manager_with_capacity(
        runtime: &tokio::runtime::Runtime,
        fs: Arc<dyn Dfs>,
        budget: MemoryLimiter,
        small: i64,
        main: i64,
        segment_size: i64,
        dfs_concurrency: usize,
    ) -> IaManager {
        let mut options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: small,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: main,
                },
            })
            .segment_size(segment_size)
            .dfs_concurrency(dfs_concurrency, dfs_concurrency)
            .freq_update_interval(Duration::ZERO)
            .build()
            .unwrap();
        options.bounded_memory_store = true;
        options.memory_limiter = Some(budget);
        IaManager::new(options, fs, None, runtime.handle().clone().into()).unwrap()
    }

    async fn read_memory_segment(
        mgr: &IaManager,
        ident: FileSegmentIdent,
    ) -> Result<SegmentHandle> {
        mgr.get_segment_handle(ident, FileType::Sst, None, true, true)
            .await
    }

    async fn prefetch_memory_segment(mgr: &IaManager, ident: FileSegmentIdent) -> Result<()> {
        mgr.prefetch_segment(
            ident,
            FileType::Sst,
            9,
            Deadline::from_now(Duration::from_secs(5)),
            None,
            true,
            None,
        )
        .await
        .map(|_| ())
    }

    #[test]
    fn test_reserved_prefetch_survives_eviction_until_last_request_finishes() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let budget = MemoryLimiter::new(16, None);
        let mgr = memory_store_manager(&runtime, fs.clone(), budget.clone());
        runtime.block_on(async {
            let ident = FileSegmentIdent::new(1, 0, 1);
            let segments = [(ident, FileType::Sst)];
            fs.create(1, Bytes::from_static(b"x"), Options::default())
                .await
                .unwrap();
            let mut requests = Vec::new();
            for _ in 0..2 {
                let reservation = mgr
                    .reserve_prefetch(&segments)
                    .await
                    .unwrap()
                    .unwrap()
                    .pop();
                requests.push(
                    mgr.prefetch_segment(
                        ident,
                        FileType::Sst,
                        9,
                        Deadline::from_now(Duration::from_secs(5)),
                        None,
                        true,
                        reservation,
                    )
                    .await
                    .unwrap()
                    .unwrap(),
                );
                mgr.fifo.flush_tasks().await.unwrap();
                mgr.reclaim_memory(budget.used()).await.unwrap();
                assert!(!mgr.segments.contains(ident));
                // Segment discovery must not reserve download space for this hit.
                assert!(mgr.is_segment_cached(ident));
                assert_eq!(budget.used(), 1);
            }
            drop(requests.pop());
            // Ordinary SST block reads must still find the protected backing,
            // even though FIFO and the first request have released it.
            let mut buf = [0];
            let mut read = ReadAt::new(&mut buf, 0, false);
            mgr.read_segment(ident, FileType::Sst, None, None, &mut read, None, true)
                .await
                .unwrap();
            assert_eq!(buf, [b'x']);
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 1);
            let reader = read_memory_segment(&mgr, ident).await.unwrap();
            drop(requests);
            // A handle keeps discovery alive after prefetch protection ends.
            drop(read_memory_segment(&mgr, ident).await.unwrap());
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 1);
            assert_eq!(budget.used(), 1);
            drop(reader);
            mgr.fifo.flush_tasks().await.unwrap();
            mgr.reclaim_memory(1).await.unwrap();
            assert_eq!(budget.used(), 0);
            assert!(!mgr.is_segment_cached(ident));

            // Batch admission fails before GET and refunds both counters.
            let occupied = budget.acquire(15).unwrap();
            assert!(mgr.reserve_prefetch(&segments).await.unwrap().is_none());
            assert_eq!(budget.used(), 15);
            drop(occupied);
            let reservation = mgr.reserve_prefetch(&segments).await.unwrap().unwrap();
            assert_eq!(budget.used(), 2);
            drop(reservation);
            assert_eq!(budget.used(), 0);
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 1);
        });
    }

    #[test]
    fn test_memory_store_shared_budget_reclaims_and_keeps_pinned_bytes_charged() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let budget = MemoryLimiter::new(1200, None);
        let mgr =
            memory_store_manager_with_capacity(&runtime, fs.clone(), budget.clone(), 4, 1100, 1, 1);
        let pinned = runtime.block_on(async {
            // Exceed the bounded scan's entry count without allocating large
            // payloads. Only the first small entry keeps an external reader.
            let mut pinned = None;
            for id in 1..=1104 {
                fs.create(id, Bytes::from_static(b"x"), Options::default())
                    .await
                    .unwrap();
                for _ in 0..if id <= 1100 || id == 1102 { 3 } else { 1 } {
                    let handle = read_memory_segment(&mgr, FileSegmentIdent::new(id, 0, 1))
                        .await
                        .unwrap();
                    if id == 1101 {
                        pinned = Some(handle);
                    }
                }
                mgr.fifo.flush_tasks().await.unwrap();
            }
            // Promotion resets frequency; touch main entries after promotion.
            for id in 1..=1100 {
                read_memory_segment(&mgr, FileSegmentIdent::new(id, 0, 1))
                    .await
                    .unwrap();
            }
            mgr.fifo.flush_tasks().await.unwrap();
            assert_eq!(budget.used(), 1104);
            let request = budget.acquire(96).unwrap();
            fs.create(1105, Bytes::from_static(b"x"), Options::default())
                .await
                .unwrap();
            // Main is full and hot. Small has a pinned cold victim followed by
            // a hot entry awaiting promotion, then two cold victims. Reclamation
            // must get past both obstacles without discarding the hot small entry.
            drop(
                mgr.get_segment_handle(
                    FileSegmentIdent::new(1105, 0, 1),
                    FileType::Sst,
                    None,
                    true,
                    false,
                )
                .await
                .unwrap(),
            );
            assert_eq!(budget.used(), 1198);
            for id in [1101, 1103, 1104] {
                let ident = FileSegmentIdent::new(id, 0, 1);
                assert!(!mgr.segments.contains(ident));
                assert_eq!(mgr.is_segment_cached(ident), id == 1101);
            }
            assert!(mgr.is_segment_cached(FileSegmentIdent::new(1102, 0, 1)));
            assert!(mgr.is_segment_cached(FileSegmentIdent::new(1, 0, 1)));
            drop(request);
            pinned.unwrap()
        });
        drop(mgr);
        assert_eq!(budget.used(), 1);
        drop(pinned);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn test_memory_cache_borrows_idle_capacity_and_preserves_hot_entries() {
        const SEGMENT_BYTES: u64 = 4096;
        async fn read(mgr: &IaManager, id: u64) -> Result<()> {
            let mut out = [0];
            mgr.read_segment(
                FileSegmentIdent::new(id, 0, SEGMENT_BYTES),
                FileType::Sst,
                None,
                None,
                &mut ReadAt::new(&mut out, 0, false),
                None,
                true,
            )
            .await?;
            assert_eq!(out, [b'x']);
            Ok(())
        }

        let runtime = tokio::runtime::Runtime::new().unwrap();
        // The main target may exceed the shared budget.
        for (small, main) in [(4, 26), (4, 64)] {
            let fs = Arc::new(InMemFs::new());
            let budget = MemoryLimiter::new(32 * SEGMENT_BYTES, None);
            let mgr = memory_store_manager_with_capacity(
                &runtime,
                fs.clone(),
                budget.clone(),
                small * SEGMENT_BYTES as i64,
                main * SEGMENT_BYTES as i64,
                SEGMENT_BYTES as i64,
                512,
            );
            runtime.block_on(async {
                for id in 1..=128 {
                    fs.create(
                        id,
                        Bytes::from(vec![b'x'; SEGMENT_BYTES as usize]),
                        Options::default(),
                    )
                    .await
                    .unwrap();
                }
                // Repeated accesses qualify the hot set for main. Fill the
                // remaining space with cold entries, past the old half-budget cap.
                for id in 1..=30 {
                    for _ in 0..if id <= 26 { 3 } else { 1 } {
                        read(&mgr, id).await.unwrap();
                        mgr.fifo.flush_tasks().await.unwrap();
                    }
                }
                assert_eq!(budget.used(), 30 * SEGMENT_BYTES);
                assert!(matches!(
                    mgr.segments
                        .get_segment(FileSegmentIdent::new(1, 0, SEGMENT_BYTES)),
                    Some(FileSegmentData::InMem(_))
                ));

                // A cold prefetch replaces a small entry without sacrificing main.
                let ident = FileSegmentIdent::new(31, 0, SEGMENT_BYTES);
                prefetch_memory_segment(&mgr, ident).await.unwrap();
                mgr.fifo.flush_tasks().await.unwrap();
                assert!(mgr.is_segment_cached(ident));
                assert_eq!(budget.used(), 30 * SEGMENT_BYTES);

                // A cold scan must preserve all 26 hot entries.
                // Reuse requires no DFS IO.
                for id in 32..=90 {
                    read(&mgr, id).await.unwrap();
                    mgr.fifo.flush_tasks().await.unwrap();
                }
                assert_eq!(budget.used(), 30 * SEGMENT_BYTES);
                let remote_before = mgr.remote_read_total_bytes_consumed();
                for id in 1..=26 {
                    read(&mgr, id).await.unwrap();
                    mgr.fifo.flush_tasks().await.unwrap();
                }
                assert_eq!(mgr.remote_read_total_bytes_consumed(), remote_before);

                // The last cold victim is in ghost history. Its return enters
                // main directly, so reclaim must leave small's four entries alone.
                read(&mgr, 86).await.unwrap();
                mgr.fifo.flush_tasks().await.unwrap();
                assert!(matches!(
                    mgr.fifo
                        .get_item(FileSegmentIdent::new(86, 0, SEGMENT_BYTES))
                        .await
                        .unwrap()
                        .unwrap()
                        .pos,
                    QueueItemPos::Main
                ));
                assert_eq!(budget.used(), 30 * SEGMENT_BYTES);

                // Requests can reclaim more than the remaining read headroom.
                let exceeded = budget.acquire(8 * SEGMENT_BYTES).err().unwrap();
                assert_eq!(exceeded, 6 * SEGMENT_BYTES);
                mgr.reclaim_memory(exceeded).await.unwrap();
                let request = budget.acquire(8 * SEGMENT_BYTES).unwrap();
                assert_eq!(budget.used(), budget.capacity());
                assert_eq!(mgr.segments.memory_size(), 24 * SEGMENT_BYTES as i64);
                drop(request);

                // Concurrent prefetch/demand reads retain admission and cleanup
                // guarantees while sharing the reclaimed capacity.
                futures::future::join_all((91..=128).map(|id| {
                    let mgr = &mgr;
                    async move {
                        prefetch_memory_segment(mgr, FileSegmentIdent::new(id, 0, SEGMENT_BYTES))
                            .await
                            .unwrap();
                        tokio::time::timeout(Duration::from_secs(5), read(mgr, id))
                            .await
                            .unwrap()
                            .unwrap();
                    }
                }))
                .await;
                assert!(budget.used() <= budget.capacity());
                assert_eq!(mgr.loading_segments.len(), 0);
            });
            drop(mgr);
            assert_eq!(budget.used(), 0);
        }
    }

    #[test]
    fn test_memory_store_pinned_cache_bypass_and_recovery() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let budget = MemoryLimiter::new(16, None);
        let mgr = memory_store_manager(&runtime, fs.clone(), budget.clone());
        let (pinned, mmap) = runtime.block_on(async {
            // The one-byte segment must not retain its 1 KiB source allocation.
            fs.create(1, Bytes::from_static(&[b'x'; 1024]), Options::default())
                .await
                .unwrap();
            let mut pinned = vec![
                read_memory_segment(&mgr, FileSegmentIdent::new(1, 0, 1))
                    .await
                    .unwrap(),
            ];
            let file = crate::ia::ia_file::IaFile {
                id: 1,
                size: 1,
                ftype: FileType::Sst,
                table_meta_off: 1,
                segment_offsets: vec![0, 1],
                table_meta_file: Arc::new(crate::table::file::InMemFile::new(1, Bytes::new())),
                mgr: mgr.clone(),
                from_ia_region: true,
            };
            let (mmap, guard) = file.mmap_range(0, 1).await.unwrap();
            assert!(guard.is_valid());
            assert_eq!(budget.used(), 1);
            for id in 2..=16 {
                fs.create(id, Bytes::from_static(b"x"), Options::default())
                    .await
                    .unwrap();
                let ident = FileSegmentIdent::new(id, 0, 1);
                if id == 15 {
                    // Pinned backing reaches the retention waterline. Prefetch must skip
                    // GET, while demand can use the shared remaining headroom.
                    let consumed = mgr.remote_read_total_bytes_consumed();
                    prefetch_memory_segment(&mgr, ident).await.unwrap();
                    assert_eq!(mgr.remote_read_total_bytes_consumed(), consumed);
                }
                let mut read = Box::pin(read_memory_segment(&mgr, ident));
                if id == 16 {
                    tokio::time::timeout(Duration::from_millis(100), &mut read)
                        .await
                        .unwrap_err();
                    assert_eq!(budget.used(), 15);
                    assert_eq!(
                        mgr.dfs_concurrency.available_permits(),
                        mgr.opts.dfs_concurrency
                    );
                    drop(pinned.pop());
                }
                pinned.push(
                    tokio::time::timeout(Duration::from_secs(5), read)
                        .await
                        .unwrap()
                        .unwrap(),
                );
                if id >= 15 {
                    assert!(!mgr.segments.contains(ident));
                }
                assert!(mgr.segments.memory_size() <= 6);
            }
            assert_eq!(budget.used(), 15);
            assert_eq!(mgr.loading_segments.len(), 0);
            assert!(!guard.is_valid());
            assert_eq!(&mmap[..], b"x");
            (pinned, mmap)
        });
        drop(mgr);
        assert_eq!(budget.used(), 15);
        drop(pinned);
        assert_eq!(budget.used(), 1);
        drop(mmap);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn test_memory_exhaustion_aborts_requests_and_releases_loading_entries() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let budget = MemoryLimiter::new(16, None);
        let mgr = memory_store_manager(&runtime, fs.clone(), budget.clone());
        runtime.block_on(async {
            for id in 1..=4 {
                fs.create(id, Bytes::from_static(b"x"), Options::default())
                    .await
                    .unwrap();
            }
            let pinned_a = read_memory_segment(&mgr, FileSegmentIdent::new(1, 0, 1))
                .await
                .unwrap();
            let pinned_b = read_memory_segment(&mgr, FileSegmentIdent::new(2, 0, 1))
                .await
                .unwrap();
            mgr.fifo.flush_tasks().await.unwrap();
            let request_a = budget.acquire(7).unwrap();
            let request_b = budget.acquire(7).unwrap();
            assert_eq!(budget.used(), budget.capacity());

            // Preparation already fails fast; execution must also release its
            // snapshot and pinned backing without sending Err into an iterator.
            assert!(matches!(
                mgr.get_segment_handle(
                    FileSegmentIdent::new(3, 0, 1),
                    FileType::Sst,
                    Some(fs.as_ref()),
                    true,
                    false,
                )
                .await,
                Err(Error::MemoryLimitExceeded(_))
            ));
            let request = |id, guard, pinned| {
                let mgr = &mgr;
                crate::ia::abort_on_memory_limit(async move {
                    let _guard = guard;
                    let _pinned = pinned;
                    // Like the SST iterator, this caller requires a successful
                    // read. Exhaustion must abort outside this future.
                    read_memory_segment(mgr, FileSegmentIdent::new(id, 0, 1))
                        .await
                        .unwrap()
                })
            };
            let (a, b) = tokio::time::timeout(Duration::from_secs(1), async {
                tokio::join!(
                    request(3, request_a, pinned_a),
                    request(4, request_b, pinned_b)
                )
            })
            .await
            .expect("requests must finish without a deadline releasing their quota");
            assert!(a.is_err() || b.is_err());
            drop((a, b));
            assert_eq!(mgr.loading_segments.len(), 0);
            assert_eq!(
                mgr.dfs_concurrency.available_permits(),
                mgr.opts.dfs_concurrency
            );
            for id in 3..=4 {
                drop(
                    crate::ia::abort_on_memory_limit(read_memory_segment(
                        &mgr,
                        FileSegmentIdent::new(id, 0, 1),
                    ))
                    .await
                    .unwrap()
                    .unwrap(),
                );
            }
            mgr.fifo.flush_tasks().await.unwrap();
            mgr.reclaim_memory(budget.used()).await.unwrap();
            assert_eq!(budget.used(), 0);
        });
    }

    #[test]
    fn test_memory_pressure_before_or_during_download_preserves_readers_and_recovers() {
        for pressure_before_read in [false, true] {
            let (mgr, fs, mut reads) = gated_read_manager(true);
            let _release_on_failure = ReleaseGatedReads(fs.clone());
            let budget = mgr.opts.memory_limiter.as_ref().unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                for id in 1..=2 {
                    fs.create(id, Bytes::from_static(&[7; 64]), Options::default())
                        .await
                        .unwrap();
                }
                let cached = FileSegmentIdent::new(1, 0, 64);
                let missing = FileSegmentIdent::new(2, 0, 64);
                fs.gate.add_permits(1);
                let pinned = read_memory_segment(&mgr, cached).await.unwrap();
                assert_eq!(reads.recv().await, Some(1));
                mgr.fifo.flush_tasks().await.unwrap();
                mgr.set_memory_pressure(pressure_before_read);
                if pressure_before_read {
                    // Cached reads work, while prefetch must skip the cold GET.
                    drop(read_memory_segment(&mgr, cached).await.unwrap());
                    prefetch_memory_segment(&mgr, missing).await.unwrap();
                    assert!(matches!(
                        reads.try_recv(),
                        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                    ));
                    assert_eq!(budget.used(), 64);
                }
                let mut read = Box::pin(read_memory_segment(&mgr, missing));
                assert!(futures::poll!(read.as_mut()).is_pending());
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(5), reads.recv())
                        .await
                        .unwrap(),
                    Some(2)
                );
                assert_eq!(budget.used(), 192);
                mgr.set_memory_pressure(true);
                fs.gate.add_permits(1);
                let reader = read.await.unwrap();
                assert!(!mgr.segments.contains(missing));
                assert_eq!(budget.used(), 128);
                drop(reader);
                assert_eq!(budget.used(), 64);
                assert_eq!(mgr.loading_segments.len(), 0);

                // Eviction releases cache ownership; the last reader releases quota.
                mgr.reclaim_memory(64).await.unwrap();
                assert!(!mgr.segments.contains(cached));
                assert_eq!(budget.used(), 64);
                drop(pinned);
                assert_eq!(budget.used(), 0);
                mgr.set_memory_pressure(false);
                fs.gate.add_permits(1);
                drop(read_memory_segment(&mgr, missing).await.unwrap());
                assert!(mgr.segments.contains(missing));
                assert_eq!(budget.used(), 64);
            });
        }
    }

    #[test]
    fn test_admitted_memory_prefetch_finishes_under_request_pressure() {
        let (mgr, fs, mut reads) = gated_read_manager(true);
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let budget = mgr.opts.memory_limiter.as_ref().unwrap().clone();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            fs.create(1, Bytes::from_static(&[7; 64]), Options::default())
                .await
                .unwrap();
            // Later request pressure cannot revoke an admitted prefetch.
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut prefetch = Box::pin(prefetch_memory_segment(&mgr, ident));
            assert!(futures::poll!(prefetch.as_mut()).is_pending());
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), reads.recv())
                    .await
                    .unwrap(),
                Some(1)
            );
            let request = budget.acquire(budget.capacity() - 128).unwrap();
            fs.gate.add_permits(1);
            prefetch.await.unwrap();
            assert!(mgr.segments.contains(ident));
            assert_eq!(budget.used(), budget.capacity() - 64);
            drop(request);
            mgr.reclaim_memory(64).await.unwrap();
            assert_eq!(budget.used(), 0);

            // A failed GET releases the combined source and backing reservation.
            fs.gate.add_permits(1);
            assert!(
                prefetch_memory_segment(&mgr, FileSegmentIdent::new(99, 0, 64))
                    .await
                    .is_err()
            );
            assert_eq!(budget.used(), 0);
            assert_eq!(mgr.loading_segments.len(), 0);
        });
    }

    struct GatedReadDfs {
        inner: InMemFs,
        started: tokio::sync::mpsc::UnboundedSender<u64>,
        gate: Semaphore,
        completed: AtomicUsize,
        dropped: AtomicUsize,
    }

    struct ReleaseGatedReads(Arc<GatedReadDfs>);

    impl Drop for ReleaseGatedReads {
        fn drop(&mut self) {
            self.0.gate.add_permits(64);
        }
    }

    #[async_trait::async_trait]
    impl Dfs for GatedReadDfs {
        async fn exists(&self, file_id: u64, opts: Options) -> dfs::Result<bool> {
            self.inner.exists(file_id, opts).await
        }

        async fn size(&self, file_id: u64, opts: Options) -> dfs::Result<u64> {
            self.inner.size(file_id, opts).await
        }

        async fn read_file(&self, file_id: u64, opts: Options) -> dfs::Result<Bytes> {
            tikv_util::defer!({
                self.dropped.fetch_add(1, Ordering::SeqCst);
            });
            self.started.send(file_id).unwrap();
            self.gate.acquire().await.unwrap().forget();
            let result = self.inner.read_file(file_id, opts).await;
            self.completed.fetch_add(1, Ordering::SeqCst);
            result
        }

        async fn create(&self, file_id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
            self.inner.create(file_id, data, opts).await
        }

        async fn remove(&self, file_id: u64, file_len: Option<u64>, opts: Options) {
            self.inner.remove(file_id, file_len, opts).await;
        }

        async fn permanently_remove(&self, file_id: u64, opts: Options) -> dfs::Result<()> {
            self.inner.permanently_remove(file_id, opts).await
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            self.inner.get_runtime()
        }

        fn get_prefix(&self) -> String {
            self.inner.get_prefix()
        }
    }

    fn gated_read_manager(
        bounded_memory_store: bool,
    ) -> (
        IaManager,
        Arc<GatedReadDfs>,
        tokio::sync::mpsc::UnboundedReceiver<u64>,
    ) {
        let (started, reads) = tokio::sync::mpsc::unbounded_channel();
        let fs = Arc::new(GatedReadDfs {
            inner: InMemFs::new(),
            started,
            gate: Semaphore::new(0),
            completed: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
        });
        let mut options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 64,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 1000,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(false)
            .build()
            .unwrap();
        options.bounded_memory_store = bounded_memory_store;
        options.memory_limiter = Some(MemoryLimiter::new(4096, None));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs.clone(), None, runtime.into()).unwrap();
        if !bounded_memory_store {
            assert_eq!(mgr.core.local_segment_memory_cap, 66);
        }
        (mgr, fs, reads)
    }

    async fn read_gated_segment(mgr: &IaManager, read_at: &mut ReadAt<'_>) -> Result<()> {
        mgr.read_segment(
            FileSegmentIdent::new(1, 0, 64),
            FileType::Sst,
            Some(9),
            None,
            read_at,
            None,
            true,
        )
        .await
    }

    async fn wait_remote_read_admission(
        mgr: &IaManager,
        concurrency: usize,
        memory: usize,
        charged: usize,
    ) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while mgr.core.dfs_concurrency.available_permits() != concurrency
                || mgr
                    .core
                    .local_segment_memory_limiter
                    .as_ref()
                    .is_some_and(|limit| limit.available_permits() != memory)
                || mgr.remote_read_total_bytes_consumed() != charged
                || (charged == 0
                    && mgr.opts.bounded_memory_store
                    && mgr.opts.memory_limiter.as_ref().unwrap().used() != 0)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("remote read admission did not reach the expected state");
    }

    // Pause the single DFS runtime thread so cancellation cannot finish
    // before admission is checked. Dropping the sender resumes the runtime,
    // including when an assertion fails.
    async fn pause_dfs_runtime(fs: &GatedReadDfs) -> (std::sync::mpsc::Sender<()>, JoinHandle<()>) {
        let (resume, resume_rx) = std::sync::mpsc::channel();
        let (paused, paused_rx) = tokio::sync::oneshot::channel();
        let pause = fs.get_runtime().spawn(async move {
            paused.send(()).unwrap();
            let _ = resume_rx.recv();
        });
        tokio::time::timeout(Duration::from_secs(5), paused_rx)
            .await
            .unwrap()
            .unwrap();
        (resume, pause)
    }

    fn check_cancelled_remote_read_admission(
        timeout: bool,
        bounded_memory_store: bool,
        prefetch: bool,
    ) {
        let (mgr, fs, mut reads) = gated_read_manager(bounded_memory_store);
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let read_mgr = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            fs.create(1, Bytes::from_static(&[7; 64]), Options::default())
                .await
                .unwrap();
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(if prefetch { &mut [] } else { &mut buf }, 0, false);
            for cancelled in 0..16 {
                if prefetch && bounded_memory_store {
                    read_at.prefetch_reservation = mgr
                        .reserve_prefetch(&[(ident, FileType::Sst)])
                        .await
                        .unwrap()
                        .unwrap()
                        .pop();
                }
                let mut read = Box::pin(read_gated_segment(&mgr, &mut read_at));
                assert!(futures::poll!(read.as_mut()).is_pending());
                assert_eq!(
                    tokio::time::timeout(Duration::from_secs(5), reads.recv())
                        .await
                        .unwrap(),
                    Some(1)
                );

                let (resume, pause) = pause_dfs_runtime(&fs).await;
                if timeout {
                    // The timeout owns the future and drops it on expiry.
                    tokio::time::timeout(Duration::from_millis(10), read)
                        .await
                        .expect_err("in-flight remote read must time out");
                } else {
                    drop(read);
                }
                // The real prefetch future owns ReadAt and drops its remaining
                // protection when cancelled; the DFS task still owns the bytes.
                drop(read_at.prefetch_reservation.take());

                assert_eq!(mgr.core.dfs_concurrency.available_permits(), 0);
                assert_eq!(
                    mgr.core
                        .dfs_keyspace_concurrency
                        .get(&9)
                        .unwrap()
                        .available_permits(),
                    0
                );
                if let Some(limit) = &mgr.local_segment_memory_limiter {
                    assert_eq!(limit.available_permits(), 2);
                }
                assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);
                if bounded_memory_store {
                    assert_eq!(mgr.opts.memory_limiter.as_ref().unwrap().used(), 128);
                }
                assert_eq!(fs.dropped.load(Ordering::SeqCst), cancelled);

                let mut retry = Box::pin(read_gated_segment(&mgr, &mut read_at));
                assert!(futures::poll!(retry.as_mut()).is_pending());
                drop(retry);
                assert!(matches!(
                    reads.try_recv(),
                    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
                ));

                drop(resume);
                pause.await.unwrap();
                // The DFS gate stays closed. Only cancellation can release
                // admission, and every started read must have been dropped.
                wait_remote_read_admission(&mgr, 1, 66, 0).await;
                assert_eq!(
                    mgr.core
                        .dfs_keyspace_concurrency
                        .get(&9)
                        .unwrap()
                        .available_permits(),
                    1
                );
                assert_eq!(fs.dropped.load(Ordering::SeqCst), cancelled + 1);
                assert_eq!(fs.completed.load(Ordering::SeqCst), 0);
                assert!(!mgr.contains_segment(ident));
            }

            // A new reader of the same segment can still finish and cache it.
            fs.gate.add_permits(1);
            tokio::time::timeout(
                Duration::from_secs(5),
                read_gated_segment(&mgr, &mut read_at),
            )
            .await
            .unwrap()
            .unwrap();
            if !prefetch {
                assert_eq!(buf, [7; 64]);
            }
            assert!(mgr.contains_segment(ident));
            assert_eq!(fs.completed.load(Ordering::SeqCst), 1);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 17);
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);
        });
    }

    #[test]
    fn test_cancelled_remote_reads_retain_admission_until_download_stops() {
        for (memory_store, prefetch) in [(false, false), (true, false), (true, true)] {
            for timeout in [false, true] {
                check_cancelled_remote_read_admission(timeout, memory_store, prefetch);
            }
        }
    }

    #[test]
    fn test_tenant_admission_cancel_same_segment_releases_slot_and_loading_lock() {
        let (mut mgr, fs, mut reads) = gated_read_manager(false);
        let _release = ReleaseGatedReads(fs.clone());
        // Leave exactly one ordinary slot and one source/backing pair.
        let core = Arc::get_mut(&mut mgr.core).unwrap();
        core.disk_admission = Some(DiskAdmission::new((256 << 20) + 128, 33, 9).unwrap());
        let ident = FileSegmentIdent::new(1, 0, 64);
        let read_mgr = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            fs.create(
                1,
                Bytes::from(vec![7; 64]),
                Options::default().with_type(FileType::Sst),
            )
            .await
            .unwrap();
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            let mut leader = Box::pin(read_gated_segment(&mgr, &mut read_at));
            assert!(futures::poll!(leader.as_mut()).is_pending());
            assert_eq!(reads.recv().await, Some(1));
            let mut other = [0; 64];
            let mut other_read = ReadAt::new(&mut other, 0, false);
            let mut waiter = Box::pin(read_gated_segment(&mgr, &mut other_read));
            assert!(futures::poll!(waiter.as_mut()).is_pending());
            assert_eq!(mgr.loading_segments.users(&ident), 2);
            drop(leader);
            fs.gate.add_permits(1);
            tokio::time::timeout(Duration::from_secs(2), waiter)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(other, [7; 64]);
            assert_eq!(mgr.loading_segments.len(), 0);
            assert_eq!(fs.completed.load(Ordering::SeqCst), 1);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 2);
        });
    }

    #[test]
    fn test_remote_read_admission_tracks_download_lifetime() {
        let (mgr, fs, mut reads) = gated_read_manager(false);
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let read_mgr = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(&mut buf, 0, false);

            // Cancellation before the DFS task starts still owns admission
            // until that task is dropped by its runtime.
            let (resume, pause) = pause_dfs_runtime(&fs).await;
            let memory = mgr.local_segment_memory_limiter.as_ref().unwrap();
            let (keyspace, global) = mgr.acquire_concurrency_permit(Some(9)).await;
            drop(global);
            let mut read = Box::pin(read_gated_segment(&mgr, &mut read_at));

            // Waiting for either DFS permit leaves the full segment budget free.
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(memory.available_permits(), 66);
            let global = mgr.dfs_concurrency.try_acquire().unwrap();
            drop(keyspace);
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(memory.available_permits(), 66);
            drop(global);
            assert!(futures::poll!(read.as_mut()).is_pending());
            drop(read);
            assert_eq!(mgr.core.dfs_concurrency.available_permits(), 0);
            assert_eq!(memory.available_permits(), 2);
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);

            drop(resume);
            pause.await.unwrap();
            wait_remote_read_admission(&mgr, 1, 66, 0).await;
            assert!(matches!(
                reads.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            assert_eq!(fs.completed.load(Ordering::SeqCst), 0);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 0);
            assert!(!mgr.contains_segment(ident));

            // A missing file refunds admission and the IO charge.
            fs.gate.add_permits(1);
            tokio::time::timeout(
                Duration::from_secs(5),
                read_gated_segment(&mgr, &mut read_at),
            )
            .await
            .unwrap()
            .unwrap_err();

            wait_remote_read_admission(&mgr, 1, 66, 0).await;
            assert_eq!(reads.try_recv().unwrap(), 1);
            assert_eq!(fs.completed.load(Ordering::SeqCst), 1);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 1);
            assert!(!mgr.contains_segment(ident));

            // A completed but unreceived result keeps its memory admission.
            fs.create(1, Bytes::from_static(&[7; 64]), Options::default())
                .await
                .unwrap();
            let mut read = Box::pin(read_gated_segment(&mgr, &mut read_at));
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), reads.recv())
                    .await
                    .unwrap(),
                Some(1)
            );
            fs.gate.add_permits(1);
            // Do not poll the waiter. The completed JoinHandle owns the bytes.
            wait_remote_read_admission(&mgr, 1, 2, 64).await;
            drop(read);
            wait_remote_read_admission(&mgr, 1, 66, 64).await;
            assert_eq!(fs.completed.load(Ordering::SeqCst), 2);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 2);
            assert!(!mgr.contains_segment(ident));
        });
    }

    #[test]
    fn test_manifest() {
        let dir = tempfile::tempdir().unwrap();

        assert!(Manifest::read_from_path(dir.path()).unwrap().is_none());

        let manifest = Manifest {
            main_queue_cap: 1024,
        };
        manifest
            .persist_to_path(dir.path())
            .expect("persist manifest");

        let manifest1 = Manifest::read_from_path(dir.path()).unwrap().unwrap();
        assert_eq!(manifest1, manifest);
    }

    #[test]
    fn test_remote_read_waits_for_local_segment_map_memory_budget() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![1; 10]),
                Options::default().with_type(FileType::Sst),
            ))
            .unwrap();

        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 10,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .segment_size(10)
            .dfs_concurrency(1, 1)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        // The admission cap is small_queue_cap + segment_size * dfs_concurrency * 2 =
        // 30. Filling it forces the next remote read to wait until memory is
        // released.
        let cached_ident = FileSegmentIdent::new(2, 0, 30);
        let cached_permit = mgr
            .core
            .local_segment_memory_limiter
            .as_ref()
            .unwrap()
            .clone()
            .try_acquire_many_owned(30)
            .unwrap();
        mgr.core.segments.set_segment_data(
            cached_ident,
            FileSegmentData::in_memory(Bytes::from(vec![2; 30]), cached_permit),
        );

        let remote_ident = FileSegmentIdent::new(1, 0, 10);
        let mgr_for_read = mgr.clone();
        let (read_tx, read_rx) = std::sync::mpsc::channel();
        let read_handle = mgr.runtime_handle().spawn(async move {
            let mut buf = [0; 10];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            mgr_for_read
                .read_segment(
                    remote_ident,
                    FileType::Sst,
                    None,
                    None,
                    &mut read_at,
                    None,
                    true,
                )
                .await
                .unwrap();
            read_tx.send(buf).unwrap();
        });
        std::thread::sleep(Duration::from_millis(20));
        assert!(matches!(
            read_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        ));

        mgr.core.segments.remove(cached_ident);
        let buf = read_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        mgr.runtime_handle().block_on(read_handle).unwrap();
        assert_eq!(buf, [1; 10]);
    }

    #[test]
    fn test_remote_read_deadline_after_throttle_unconsumes() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![1; 110]),
                Options::default().with_type(FileType::Sst),
            ))
            .unwrap();

        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .segment_size(110)
            .dfs_concurrency(1, 1)
            .remote_read_max_throughput(ReadableSize::kb(1))
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        let ident = FileSegmentIdent::new(1, 0, 110);
        let mgr_for_read = mgr.clone();
        let err = mgr.runtime_handle().block_on(async move {
            let mut buf = [0; 110];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            mgr_for_read
                .read_segment(
                    ident,
                    FileType::Sst,
                    None,
                    Some(Deadline::from_now(Duration::from_millis(50))),
                    &mut read_at,
                    None,
                    true,
                )
                .await
                .unwrap_err()
        });

        assert!(matches!(err, Error::DeadlineExceeded(_)));
        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 0);
    }

    #[test]
    fn test_remote_read_can_skip_ia_throttle() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![1; 64]),
                Options::default().with_type(FileType::Sst),
            ))
            .unwrap();

        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 1024,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 1024,
                },
            })
            .segment_size(64)
            .remote_read_max_throughput(ReadableSize::kb(1))
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        let ident = FileSegmentIdent::new(1, 0, 64);
        let mgr_for_read = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move {
                mgr_for_read
                    .get_segment_handle(ident, FileType::Sst, None, false, true)
                    .await
            })
            .unwrap();

        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 0);
    }

    #[test]
    fn test_remote_read_with_finite_throttle_without_tokio_context() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![1; 110]),
                Options::default().with_type(FileType::Sst),
            ))
            .unwrap();

        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 220,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 220,
                },
            })
            .segment_size(110)
            .dfs_concurrency(1, 1)
            .remote_read_max_throughput(ReadableSize::kb(1))
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        let ident = FileSegmentIdent::new(1, 0, 110);

        let start = std::time::Instant::now();
        let mut buf = [0; 110];
        let mut read_at = ReadAt::new(&mut buf, 0, false);
        tikv_util::future::block_on_timeout(
            mgr.read_segment(ident, FileType::Sst, None, None, &mut read_at, None, true),
            Duration::from_secs(5),
        )
        .expect("remote IA read timed out")
        .unwrap();

        assert_eq!(buf, [1; 110]);
        assert!(start.elapsed() >= Duration::from_millis(50));
        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 110);

        let mut cached_buf = [0; 110];
        let mut cached_read_at = ReadAt::new(&mut cached_buf, 0, false);
        tikv_util::future::block_on_timeout(
            mgr.read_segment(
                ident,
                FileType::Sst,
                None,
                None,
                &mut cached_read_at,
                None,
                true,
            ),
            Duration::from_secs(5),
        )
        .expect("cached IA read timed out")
        .unwrap();

        assert_eq!(cached_buf, buf);
        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 110);
    }

    #[test]
    fn test_disk_read_rejects_permit_overflow_before_waiting_for_dfs() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: u32::MAX as i64 + 2,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        // Reject an invalid permit count without waiting for the busy DFS slot.
        let _busy = mgr.dfs_concurrency.try_acquire().unwrap();
        let ident = FileSegmentIdent::new(1, 0, u32::MAX as u64 + 1);
        let read = mgr.get_segment_handle(ident, FileType::Sst, None, false, true);
        assert!(matches!(
            read.now_or_never(),
            Some(Err(Error::IaMgr(msg))) if msg.contains("permit limit")
        ));
    }

    #[test]
    fn test_local_segment_map_memory_budget_uses_configured_small_cap() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 1000,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        // Memory admission uses the configured small cap, not the dynamic runtime cap.
        assert_eq!(mgr.core.local_segment_memory_cap, 102);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            102
        );

        mgr.core.adjust_queue_cap(1000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.local_segment_memory_cap, 102);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            102
        );

        mgr.core.adjust_queue_cap(256);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 64);
        assert_eq!(mgr.core.local_segment_memory_cap, 102);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            102
        );
    }

    #[test]
    fn test_io_rate_limits_can_be_updated() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .remote_read_max_throughput(ReadableSize::mb(128))
            .local_write_max_throughput(ReadableSize::mb(64))
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        assert_eq!(
            mgr.core.io_limiter.remote_read_speed_limit(),
            ReadableSize::mb(128).0 as f64
        );
        assert_eq!(
            mgr.core.io_limiter.local_write_speed_limit(),
            ReadableSize::mb(64).0 as f64
        );

        mgr.update_io_rate_limits(ReadableSize::mb(32), ReadableSize(0));
        assert_eq!(
            mgr.core.io_limiter.remote_read_speed_limit(),
            ReadableSize::mb(32).0 as f64
        );
        assert_eq!(mgr.core.io_limiter.local_write_speed_limit(), f64::INFINITY);
    }
}
