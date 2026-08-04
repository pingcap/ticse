// Copyright 2024 PingCAP, Inc.

use std::{
    convert::TryFrom,
    io::{Read, Write},
    ops,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use bytes::{Buf, BufMut, Bytes};
use dashmap::DashMap;
use parking_lot::Mutex;
use tikv_util::{
    codec::number::{I64_SIZE, U8_SIZE},
    config::{AbsoluteOrPercentSize, ReadableSize},
    deadline::Deadline,
    time::Instant,
    worker_pool::{WorkerPool, WorkerPoolHandle},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracker::with_tls_tracker;

use crate::{
    dfs,
    dfs::{Dfs, FileType},
    ia::{
        flow_control::IaIoRateLimiter,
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

const MANIFEST_PERSIST_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) const SMALL_QUEUE_MIN_SEGMENT_COUNT: i64 = 64;
const MAIN_QUEUE_MIN_SEGMENT_COUNT: i64 = 256;
const REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR: i64 = 2;

/// Return the dynamic small-queue capacity floor for the given segment size.
#[inline]
pub(crate) fn small_queue_capacity_floor(segment_size: i64) -> i64 {
    segment_size * SMALL_QUEUE_MIN_SEGMENT_COUNT
}

/// `buf` can be empty, which means to request the specified range of data but
/// do not actually read it. Used to prefetch segments from remote.
pub(crate) struct ReadAt<'a> {
    buf: &'a mut [u8],
    offset: u64,

    /// Get handle to keep underlying data available, even the segment is
    /// evicted.
    need_segment_handle: bool,
    segment_handle: Option<SegmentHandle>,
}

impl<'a> ReadAt<'a> {
    pub(crate) fn new(buf: &'a mut [u8], offset: u64, need_segment_handle: bool) -> Self {
        Self {
            buf,
            offset,
            need_segment_handle,
            segment_handle: None,
        }
    }

    pub(crate) fn start_off(&self) -> u64 {
        self.offset
    }

    pub(crate) fn end_off(&self) -> u64 {
        self.offset + self.buf.len() as u64
    }

    fn read_from_segment_bytes(&mut self, ident: FileSegmentIdent, seg_data: &Bytes) {
        let (start_off, end_off) = (self.start_off(), self.end_off());
        debug_assert!(
            start_off <= end_off && ident.start_off <= start_off && end_off <= ident.end_off
        );
        if self.need_segment_handle {
            let handle = SegmentHandle::from_bytes(ident.file_id, seg_data.clone());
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
    pub small_queue: QueueOptions,
    pub main_queue: QueueOptions,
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
    pub fn total_capacity(&self) -> i64 {
        self.small_queue.cap + self.main_queue.cap
    }

    #[inline]
    pub fn small_queue_min_cap(&self) -> i64 {
        if self.dynamic_capacity {
            small_queue_capacity_floor(self.segment_size).min(self.small_queue.cap)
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
        };

        let small_queue_cap = Arc::new(AtomicI64::new(opts.small_queue_min_cap()));
        let main_queue_cap = Arc::new(AtomicI64::new(opts.main_queue_min_cap()));
        let fifo = S3FifoHandle::new(
            small_queue_cap.clone(),
            main_queue_cap.clone(),
            opts.segment_size,
            opts.freq_update_interval,
            runtime.handle(),
            segment_data_ctx,
        );

        let dfs_concurrency = Arc::new(Semaphore::new(opts.dfs_concurrency));
        let local_segment_memory_cap = IaManagerCore::calc_local_segment_memory_cap(&opts);
        assert!(local_segment_memory_cap > 0);
        assert!(local_segment_memory_cap as usize <= Semaphore::MAX_PERMITS);
        let local_segment_memory_limiter =
            Arc::new(Semaphore::new(local_segment_memory_cap as usize));
        let small_queue_max_cap = opts.small_queue.cap;
        let main_queue_max_cap = opts.main_queue.cap;

        let core = Arc::new(IaManagerCore {
            opts,
            fs,
            runtime,
            main_store,
            meta_fd_cache,
            loading_segments: Default::default(),
            segments,
            table_metas: Default::default(),
            queue_cap_update_lock: Mutex::new(()),
            small_queue_cap,
            main_queue_cap,
            small_queue_max_cap: AtomicI64::new(small_queue_max_cap),
            main_queue_max_cap: AtomicI64::new(main_queue_max_cap),
            fifo,
            dfs_concurrency,
            dfs_keyspace_concurrency: Default::default(),
            local_segment_memory_limiter,
            local_segment_memory_cap,
            io_limiter,
            transition_limiter,
            last_persist_manifest_time: AtomicI64::new(Instant::now_coarse().second()),
            sync_read_counter: Arc::new(()),
        });

        let mgr = Self { core };
        mgr.init()?;
        Ok(mgr)
    }

    /// Update the IA cache queue capacity limits for online config changes.
    ///
    /// This only refreshes the S3-FIFO cache queue caps. Remote-read memory
    /// admission keeps using the startup small-queue capacity.
    pub fn update_cache_capacity(
        &self,
        mem_cap: AbsoluteOrPercentSize,
        disk_cap: AbsoluteOrPercentSize,
    ) -> Result<()> {
        self.core.update_cache_capacity(mem_cap, disk_cap)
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

    // Serializes updates to max and live queue capacities.
    queue_cap_update_lock: Mutex<()>,

    // Live S3-FIFO queue capacities after dynamic adjustment. Unlike the max
    // caps below, these change when the total IA data size changes.
    small_queue_cap: Arc<AtomicI64>,
    main_queue_cap: Arc<AtomicI64>,

    // Online-configurable upper bounds of the live queue capacities.
    small_queue_max_cap: AtomicI64,
    main_queue_max_cap: AtomicI64,
    fifo: S3FifoHandle,

    dfs_concurrency: Arc<Semaphore>,
    dfs_keyspace_concurrency: Arc<DashMap<u32 /* keyspace_id */, Arc<Semaphore>>>,
    local_segment_memory_limiter: Arc<Semaphore>,
    local_segment_memory_cap: i64,
    io_limiter: IaIoRateLimiter,
    transition_limiter: TransitionLimiter,

    last_persist_manifest_time: AtomicI64,

    sync_read_counter: Arc<()>,
}

impl IaManagerCore {
    pub fn enter_runtime(&self) -> tokio::runtime::EnterGuard<'_> {
        self.runtime.enter()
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

        let data = {
            let _loading_guard = self.loading_segments.get_locked(ident).await;

            // Check cache again. Another thread may have filled the cache.
            if let Some(()) = self.read_segment_from_cache(ident, read_at)? {
                collect_ia_remote_read_stats.hit();
                // Not necessary to remove ident from `loading_segments`, as there must be
                // another concurrent request read the segment from remote.
                return Ok(());
            }

            let (data, memory_permit) = self
                .read_segment_from_remote(
                    ident,
                    ftype,
                    keyspace_id,
                    deadline,
                    dfs,
                    charge_ia_remote_read,
                )
                .await?;
            self.segments.set_segment_data(
                ident,
                FileSegmentData::in_memory(data.clone(), memory_permit),
            );

            self.loading_segments.remove(&ident);

            data
        };

        self.fifo.read(ident, false)?;

        read_at.read_from_segment_bytes(ident, &data);
        collect_ia_remote_read_stats.miss();
        Ok(())
    }

    async fn read_segment_from_remote(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        keyspace_id: Option<u32>,
        deadline: Option<Deadline>,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
    ) -> Result<(Bytes, OwnedSemaphorePermit)> {
        let _permit = self.acquire_concurrency_permit(keyspace_id).await;
        if deadline.is_some_and(|d| d.check().is_err()) {
            return Err(Error::DeadlineExceeded(format!(
                "acquire concurrency permit timeout: {ident}"
            )));
        }

        // Throttle before reserving remote-read memory so rate-limit waits do
        // not hold memory admission permits.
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

        // Reserve memory before remote IO starts. The permit is moved into the
        // InMem segment, so concurrent reads cannot accumulate unbounded Bytes
        // while waiting for S3-FIFO to move data into the main store.
        let memory_permit = self.acquire_remote_read_memory(ident).await?;
        // Keep the same deadline semantics as `acquire_concurrency_permit`: the
        // wait itself is not wrapped in a timeout; callers observe deadline
        // expiration at the next checkpoint after the permit is acquired.
        if deadline.is_some_and(|d| d.check().is_err()) {
            return Err(Error::DeadlineExceeded(format!(
                "acquire remote read memory timeout: {ident}"
            )));
        }
        let opts = dfs::Options::default()
            .with_type(ftype)
            .with_start_off(ident.start_off)
            .with_end_off(ident.end_off);
        let data = if let Some(dfs) = dfs {
            dfs.read_file(ident.file_id, opts).await?
        } else {
            let dfs = self.fs.clone();
            let runtime = dfs.get_runtime().handle().clone();
            runtime
                .spawn(async move { dfs.read_file(ident.file_id, opts).await })
                .await
                .map_err(|err| Error::Other(err.to_string()))??
        };
        if let Some(remote_read_charge) = remote_read_charge {
            remote_read_charge.commit();
        }
        Ok((data, memory_permit))
    }

    async fn acquire_remote_read_memory(
        &self,
        ident: FileSegmentIdent,
    ) -> Result<OwnedSemaphorePermit> {
        let segment_bytes = ident.size();
        let permits = self.local_segment_memory_permits_for_bytes(segment_bytes)?;

        let wait_start = Instant::now_coarse();
        let permit = self
            .local_segment_memory_limiter
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|err| Error::IaMgr(format!("IA segment memory limiter closed: {err:?}")))?;

        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_WAIT_DURATION
            .observe(wait_start.saturating_elapsed().as_secs_f64());
        Ok(permit)
    }

    fn calc_local_segment_memory_cap(opts: &IaManagerOptions) -> i64 {
        // Small-queue entries are memory-backed. Add one fixed concurrency
        // buffer for segments that have been fetched from remote but have not
        // yet reached the S3-FIFO main queue or been evicted. Keep a small
        // multiplier to cover temporary Bytes clones during handoff.
        opts.small_queue.cap
            + opts.segment_size
                * opts.dfs_concurrency as i64
                * REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR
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
        let segment_data = try_some!(self.segments.get_segment(ident));
        let res = match &segment_data {
            FileSegmentData::InMem(data) => {
                read_at.read_from_segment_bytes(ident, data.bytes());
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
    }

    pub fn segment_cached_position(&self, ident: FileSegmentIdent) -> FileSegmentPosition {
        match self.segments.get_segment(ident) {
            Some(FileSegmentData::InMem(_)) => FileSegmentPosition::InMem,
            Some(FileSegmentData::InStore) => FileSegmentPosition::InStore,
            None => FileSegmentPosition::NotExist,
        }
    }

    pub async fn prefetch_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        keyspace_id: u32,
        deadline: Deadline,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
    ) -> Result<()> {
        let mut buf: [u8; 0] = [];
        let mut read_at = ReadAt::new(buf.as_mut_slice(), ident.start_off, false);
        self.read_segment(
            ident,
            ftype,
            Some(keyspace_id),
            Some(deadline),
            &mut read_at,
            dfs,
            charge_ia_remote_read,
        )
        .await
    }

    pub async fn get_segment_handle(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
    ) -> Result<SegmentHandle> {
        let mut buf: [u8; 0] = [];
        let mut read_at = ReadAt::new(buf.as_mut_slice(), ident.start_off, true);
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
        let main_queue_cap =
            (total_data_size as f64 * self.opts.cache_cap_to_total_data_size_ratio) as i64;
        self.adjust_queue_cap(main_queue_cap);
        self.persist_manifest();
    }

    /// Update the IA cache queue capacity limits.
    ///
    /// With dynamic capacity, lower limits shrink the live queues immediately;
    /// higher limits take effect on the next total-data-size notification.
    pub fn update_cache_capacity(
        &self,
        mem_cap: AbsoluteOrPercentSize,
        disk_cap: AbsoluteOrPercentSize,
    ) -> Result<()> {
        let small_queue_max_cap = Self::cache_cap_to_i64("ia.mem-cap", mem_cap.as_memory_size())?;
        let main_queue_max_cap = Self::cache_cap_to_i64(
            "ia.disk-cap",
            disk_cap
                .as_disks_size(self.main_store_paths())
                .map_err(|err| Error::Io(format!("get disks capacity failed: {err:?}")))?,
        )?;
        self.update_queue_cap_limits(small_queue_max_cap, main_queue_max_cap)?;
        self.persist_manifest();
        Ok(())
    }

    fn cache_cap_to_i64(name: &str, cap: u64) -> Result<i64> {
        let cap = i64::try_from(cap)
            .map_err(|_| Error::IaMgr(format!("{name} exceeds i64::MAX: {cap}")))?;
        if cap <= 0 {
            return Err(Error::IaMgr(format!("{name} must be positive: {cap}")));
        }
        Ok(cap)
    }

    fn update_queue_cap_limits(
        &self,
        small_queue_max_cap: i64,
        main_queue_max_cap: i64,
    ) -> Result<()> {
        if small_queue_max_cap <= 0 || main_queue_max_cap <= 0 {
            return Err(Error::IaMgr(format!(
                "IA cache capacity must be positive, small: {small_queue_max_cap}, main: {main_queue_max_cap}",
            )));
        }
        let _guard = self.queue_cap_update_lock.lock();
        let old_small_queue_max_cap = self
            .small_queue_max_cap
            .swap(small_queue_max_cap, Ordering::Relaxed);
        let old_main_queue_max_cap = self
            .main_queue_max_cap
            .swap(main_queue_max_cap, Ordering::Relaxed);
        let (small_cap, main_cap) = if self.opts.dynamic_capacity {
            (
                self.small_queue_cap
                    .load(Ordering::Relaxed)
                    .min(small_queue_max_cap),
                self.main_queue_cap
                    .load(Ordering::Relaxed)
                    .min(main_queue_max_cap),
            )
        } else {
            (small_queue_max_cap, main_queue_max_cap)
        };
        self.set_queue_caps_locked(small_cap, main_cap);
        info!(
            "update IA cache capacity: small: {}->{}, main: {}->{}",
            old_small_queue_max_cap,
            small_queue_max_cap,
            old_main_queue_max_cap,
            main_queue_max_cap
        );
        Ok(())
    }

    fn adjust_queue_cap(&self, desired_main_queue_cap: i64) {
        let _guard = self.queue_cap_update_lock.lock();
        let (small_cap, main_cap) = self.calc_queue_caps(desired_main_queue_cap);
        self.set_queue_caps_locked(small_cap, main_cap);
    }

    fn set_queue_caps_locked(&self, small_cap: i64, main_cap: i64) {
        let old_main_cap = self.main_queue_cap.swap(main_cap, Ordering::Relaxed);
        let old_small_cap = self.small_queue_cap.swap(small_cap, Ordering::Relaxed);

        if old_main_cap != main_cap || old_small_cap != small_cap {
            if main_cap < old_main_cap || small_cap < old_small_cap {
                if let Err(err) = self.fifo.trim_to_capacity() {
                    error!("schedule queue capacity trim failed"; "err" => ?err);
                }
            }
            ENGINE_IA_MAIN_QUEUE_CAPACITY.set(main_cap);
            ENGINE_IA_SMALL_QUEUE_CAPACITY.set(small_cap);
            info!(
                "adjust queue cap: small: {}->{}, main: {}->{}",
                old_small_cap, small_cap, old_main_cap, main_cap
            );
        }
    }

    fn calc_queue_caps(&self, desired_main_queue_cap: i64) -> (i64, i64) {
        let main_queue_max_cap = self.main_queue_max_cap.load(Ordering::Relaxed);
        let small_queue_max_cap = self.small_queue_max_cap.load(Ordering::Relaxed);
        if !self.opts.dynamic_capacity {
            return (small_queue_max_cap, main_queue_max_cap);
        }

        let main_cap = desired_main_queue_cap.clamp(
            self.main_queue_min_cap(main_queue_max_cap),
            main_queue_max_cap,
        );

        // Should use f64. Otherwise, overflow may happen.
        let small_cap =
            (main_cap as f64 / main_queue_max_cap as f64 * small_queue_max_cap as f64) as i64;
        let small_cap = small_cap.clamp(
            self.small_queue_min_cap(small_queue_max_cap),
            small_queue_max_cap,
        );
        (small_cap, main_cap)
    }

    #[inline]
    fn small_queue_min_cap(&self, max_cap: i64) -> i64 {
        if self.opts.dynamic_capacity {
            small_queue_capacity_floor(self.opts.segment_size).min(max_cap)
        } else {
            max_cap
        }
    }

    #[inline]
    fn main_queue_min_cap(&self, max_cap: i64) -> i64 {
        if self.opts.dynamic_capacity {
            (self.opts.segment_size * MAIN_QUEUE_MIN_SEGMENT_COUNT).min(max_cap)
        } else {
            max_cap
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
            tokio::time::sleep(Duration::from_millis(100)).await;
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
    use tikv_util::config::ReadableSize;

    use super::*;
    use crate::{
        dfs::{InMemFs, Options},
        ia::{
            queue::QueueItemPos,
            util::{IaCapacity, IaManagerOptionsBuilder},
        },
    };

    fn insert_cached_segment(mgr: &IaManager, ident: FileSegmentIdent, insert_main: bool) {
        let memory_permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        mgr.core.segments.set_segment_data(
            ident,
            FileSegmentData::in_memory(Bytes::from_static(b"x"), memory_permit),
        );
        mgr.core.fifo.read(ident, insert_main).unwrap();
    }

    fn queue_item_counts(
        mgr: &IaManager,
        idents: &[FileSegmentIdent],
    ) -> (usize /* small */, usize /* main */) {
        let mut small_count = 0;
        let mut main_count = 0;
        for &ident in idents {
            let runtime_handle = mgr.runtime_handle();
            let mgr_for_get = mgr.clone();
            let queue_item = runtime_handle
                .block_on(async move { mgr_for_get.core.fifo.get_item(ident).await })
                .unwrap();
            let segment_data = mgr.core.segments.get_segment(ident);
            match (queue_item.map(|item| item.pos), segment_data) {
                (Some(QueueItemPos::Small), Some(FileSegmentData::InMem(_))) => small_count += 1,
                (Some(QueueItemPos::Main), Some(FileSegmentData::InStore)) => main_count += 1,
                (None, None) => {}
                state => panic!(
                    "queue and segment state differ for {:?}: {:?}",
                    ident, state
                ),
            }
        }
        (small_count, main_count)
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
                    .get_segment_handle(ident, FileType::Sst, None, false)
                    .await
            })
            .unwrap();

        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 0);
    }

    #[test]
    fn test_local_segment_memory_permits_rejects_u32_overflow() {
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

        let err = mgr
            .core
            .local_segment_memory_permits_for_bytes(u32::MAX as u64 + 1)
            .unwrap_err();
        assert!(format!("{err:?}").contains("permit limit"));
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
            mgr.core.local_segment_memory_limiter.available_permits(),
            102
        );

        mgr.core.adjust_queue_cap(1000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.local_segment_memory_cap, 102);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            102
        );

        mgr.core.adjust_queue_cap(256);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 64);
        assert_eq!(mgr.core.local_segment_memory_cap, 102);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            102
        );
    }

    #[test]
    fn test_update_cache_capacity_shrinks_dynamic_caps_and_defers_growth() {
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
            .cache_cap_to_total_data_size_ratio(0.1)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 64);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 256);

        mgr.core.notify_total_data_size(10_000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);

        mgr.core.update_queue_cap_limits(120, 400).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 400);

        mgr.core.update_queue_cap_limits(80, 400).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 80);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 400);

        mgr.core.update_queue_cap_limits(20, 100).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 20);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 100);

        mgr.core.notify_total_data_size(100);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 20);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 100);

        mgr.core.update_queue_cap_limits(80, 400).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 20);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 100);

        mgr.core.notify_total_data_size(10_000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 80);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 400);
    }

    #[test]
    fn test_update_cache_capacity_replaces_static_queue_caps() {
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
            .dynamic_capacity(false)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);

        mgr.core.update_queue_cap_limits(30, 300).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 30);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 300);

        mgr.core.update_queue_cap_limits(60, 600).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 60);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 600);

        mgr.core.notify_total_data_size(10_000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 60);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 600);
    }

    #[test]
    fn test_lowering_queue_caps_trims_existing_items_without_new_reads() {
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
                    cap: 4,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 4,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        let small_idents: Vec<_> = (0..4)
            .map(|offset| FileSegmentIdent::new(1, offset, offset + 1))
            .collect();
        let main_idents: Vec<_> = (4..8)
            .map(|offset| FileSegmentIdent::new(1, offset, offset + 1))
            .collect();
        let all_idents: Vec<_> = small_idents.iter().chain(&main_idents).copied().collect();

        for &ident in &small_idents {
            insert_cached_segment(&mgr, ident, false);
        }
        for &ident in &main_idents {
            insert_cached_segment(&mgr, ident, true);
        }
        let runtime_handle = mgr.runtime_handle();
        let mgr_for_flush = mgr.clone();
        runtime_handle
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(queue_item_counts(&mgr, &all_idents), (4, 4));

        mgr.core.update_queue_cap_limits(2, 2).unwrap();
        let runtime_handle = mgr.runtime_handle();
        let mgr_for_flush = mgr.clone();
        runtime_handle
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(queue_item_counts(&mgr, &all_idents), (2, 2));
        for &ident in &main_idents {
            let file_exists = mgr
                .core
                .main_store
                .handle(ident.file_id, &ident.local_filename())
                .unwrap()
                .is_some();
            assert_eq!(
                file_exists,
                mgr.core.segments.get_segment(ident).is_some(),
                "main-store and segment state differ for {ident:?}"
            );
        }
    }

    #[test]
    fn test_new_allows_mem_cap_below_dynamic_floor() {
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
                    cap: 63,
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

        assert_eq!(mgr.core.small_queue_max_cap.load(Ordering::Relaxed), 63);
        assert_eq!(mgr.core.main_queue_max_cap.load(Ordering::Relaxed), 1000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 63);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 256);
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
