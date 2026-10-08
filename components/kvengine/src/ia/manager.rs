// Copyright 2024 PingCAP, Inc.

use std::{
    convert::TryFrom,
    future::Future,
    io::{Read, Write},
    ops,
    ops::Deref,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use bytes::{Buf, BufMut, Bytes};
use crossbeam::atomic::AtomicCell;
use dashmap::DashMap;
use parking_lot::Mutex;
use tikv_util::{
    codec::number::{I64_SIZE, U8_SIZE},
    config::{AbsoluteOrPercentSize, GIB, ReadableSize},
    deadline::Deadline,
    sys::disk,
    time::Instant,
    worker_pool::{WorkerPool, WorkerPoolHandle},
};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore},
    task::{JoinError, JoinHandle},
};
use tracker::with_tls_tracker;

use crate::{
    dfs,
    dfs::{Dfs, FileType},
    ia::{
        flow_control::IaIoRateLimiter,
        queue::{CleanupCompletionSink, S3FifoHandle, S3FifoRuntimeContext},
        transition::TransitionLimiter,
        types::{
            FileSegmentData, FileSegmentIdent, FileSegmentPosition, GuardMap, InMemSegmentData,
            LocalSegmentMap, SegmentHandle, TableMetaInfo,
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
const CACHE_CAPACITY_GRANULARITY: i64 = GIB as i64;
// Normalize the decimal config value before integer arithmetic. Fifteen
// decimal places preserve meaningful f64 precision while preventing values
// such as 0.7 from landing one byte below an exact GiB boundary. Truncation
// keeps the normalization from intentionally increasing the configured ratio.
const CACHE_CAPACITY_RATIO_SCALE: u128 = 1_000_000_000_000_000;

pub(crate) const SMALL_QUEUE_MIN_SEGMENT_COUNT: i64 = 64;
const MAIN_QUEUE_MIN_SEGMENT_COUNT: i64 = 256;
const REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR: i64 = 2;
const DISK_CLEANUP_CONCURRENCY: usize = 2;
const DISK_SAVE_CONCURRENCY: usize = 2;
const DISK_CLEANUP_FAST_RETRIES: u8 = 3;
const DISK_CLEANUP_RETRY_DELAY: Duration = Duration::from_secs(1);
const DISK_CACHE_ENABLED: u64 = 1;
const DISK_CACHE_DRAINING: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Current background state of the IA disk-cache transition.
pub enum DiskCacheTransition {
    Stable,
    Cleaning,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Runtime state returned by the IA disk-cache control API.
pub struct DiskCacheStatus {
    pub runtime_enabled: bool,
    pub enabled: bool,
    pub generation: u64,
    pub transition: DiskCacheTransition,
    pub pending_cleanup_files: usize,
    pub pending_cleanup_bytes: u64,
    pub cleanup_inflight: usize,
    pub cleanup_errors: u64,
    pub cleanup_retries: u64,
}

#[derive(Clone)]
pub(crate) struct DiskCacheControl {
    mode: Arc<AtomicU64>,
    cleanup: DiskCleanupCoordinator,
    runtime_enabled: bool,
    commit_lock: Arc<Mutex<()>>,
    changed: Arc<Notify>,
    pub(crate) save_slots: Arc<Semaphore>,
}

impl DiskCacheControl {
    pub(crate) fn enabled(&self) -> bool {
        self.mode.load(Ordering::Acquire) & DISK_CACHE_ENABLED != 0
    }

    pub(crate) fn generation(&self) -> u64 {
        self.mode.load(Ordering::Acquire) >> 2
    }

    pub(crate) fn set_enabled(&self, enabled: bool) -> u64 {
        let _commit = self.commit_lock.lock();
        let enabled_bit = u64::from(enabled);
        let mut current = self.mode.load(Ordering::Acquire);
        loop {
            let generation = (current >> 2) + 1;
            let next = (generation << 2) | enabled_bit;
            match self.mode.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.changed.notify_waiters();
                    return generation;
                }
                Err(observed) => current = observed,
            }
        }
    }

    pub(crate) fn is_current(&self, generation: u64) -> bool {
        let mode = self.mode.load(Ordering::Acquire);
        mode & DISK_CACHE_ENABLED != 0
            && mode >> 2 == generation
            && !self.cleanup.inner.shutdown.load(Ordering::Acquire)
    }

    pub(crate) async fn wait_until_stale(&self, generation: u64) {
        loop {
            let changed = self.changed.notified();
            if !self.is_current(generation) {
                return;
            }
            changed.await;
        }
    }

    pub(crate) fn commit_save(
        &self,
        generation: u64,
        publish: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let _commit = self.commit_lock.lock();
        if !self.is_current(generation) {
            return Err(Error::IaMgr(
                "IA save cancelled by disk-cache transition".into(),
            ));
        }
        publish()
    }

    pub(crate) fn is_cleanup_pending(&self, ident: FileSegmentIdent) -> bool {
        self.cleanup.contains(ident)
    }

    pub(crate) fn runtime_enabled(&self) -> bool {
        self.runtime_enabled
    }

    pub(crate) fn request_drain(&self) {
        let mut current = self.mode.load(Ordering::Acquire);
        loop {
            if current & DISK_CACHE_ENABLED != 0 {
                return;
            }
            let next = current | DISK_CACHE_DRAINING;
            match self.mode.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    pub(crate) fn finish_drain_if_idle(&self, generation: u64, main_queue_empty: bool) {
        if main_queue_empty && self.generation() == generation && !self.enabled() {
            self.mode.fetch_and(!DISK_CACHE_DRAINING, Ordering::AcqRel);
        }
    }

    fn status(&self) -> DiskCacheStatus {
        let mode = self.mode.load(Ordering::Acquire);
        self.cleanup.status(
            self.runtime_enabled,
            mode & DISK_CACHE_ENABLED != 0,
            mode >> 2,
            mode & DISK_CACHE_DRAINING != 0,
        )
    }

    #[cfg(any(test, feature = "testexport"))]
    #[allow(dead_code)]
    pub(crate) fn new_for_test(cleanup: DiskCleanupCoordinator) -> Self {
        Self {
            mode: Arc::new(AtomicU64::new(1)),
            cleanup,
            runtime_enabled: true,
            commit_lock: Default::default(),
            changed: Default::default(),
            save_slots: Arc::new(Semaphore::new(DISK_SAVE_CONCURRENCY)),
        }
    }
}

#[derive(Clone, Copy)]
struct CleanupTask {
    ident: FileSegmentIdent,
    generation: u64,
    retries: u8,
}

struct CleanupQueue {
    queue: std::collections::VecDeque<CleanupTask>,
    pending: std::collections::HashSet<FileSegmentIdent>,
}

struct DiskCleanupInner {
    queue: Mutex<CleanupQueue>,
    notify: Arc<Notify>,
    shutdown: AtomicBool,
    pending_bytes: AtomicU64,
    inflight: AtomicUsize,
    errors: AtomicU64,
    retries: AtomicU64,
    max_pending_files: usize,
    max_pending_bytes: u64,
    worker_handles: Mutex<Vec<JoinHandle<()>>>,
}

#[derive(Clone)]
pub(crate) struct DiskCleanupCoordinator {
    inner: Arc<DiskCleanupInner>,
}

pub(crate) struct CleanupReservation {
    coordinator: DiskCleanupCoordinator,
    ident: FileSegmentIdent,
    submitted: bool,
}

impl CleanupReservation {
    pub(crate) fn submit(mut self, generation: u64) -> bool {
        if self.coordinator.inner.shutdown.load(Ordering::Acquire) {
            return false;
        }
        self.coordinator.submit_reserved(self.ident, generation);
        self.submitted = true;
        true
    }
}

impl Drop for CleanupReservation {
    fn drop(&mut self) {
        if !self.submitted {
            self.coordinator.cancel_reserved(self.ident);
        }
    }
}

impl DiskCleanupCoordinator {
    pub(crate) fn new(
        segment_ctx: SegmentDataContext,
        io_limiter: IaIoRateLimiter,
        runtime: WorkerPoolHandle,
        completion: CleanupCompletionSink,
        max_pending_bytes: u64,
        segment_size: i64,
    ) -> Self {
        let active = max_pending_bytes > 0
            && (!segment_ctx.main_store.main_paths().is_empty()
                || cfg!(any(test, feature = "testexport")));
        let max_pending_files = (max_pending_bytes / segment_size.max(1) as u64)
            .max(1)
            .min(usize::MAX as u64) as usize;
        let inner = Arc::new(DiskCleanupInner {
            queue: Mutex::new(CleanupQueue {
                queue: Default::default(),
                pending: Default::default(),
            }),
            notify: Arc::new(Notify::new()),
            shutdown: AtomicBool::new(false),
            pending_bytes: AtomicU64::new(0),
            inflight: AtomicUsize::new(0),
            errors: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            max_pending_files,
            max_pending_bytes,
            worker_handles: Mutex::new(Vec::with_capacity(DISK_CLEANUP_CONCURRENCY)),
        });
        if !active {
            return Self { inner };
        }

        let weak_inner = Arc::downgrade(&inner);
        for _ in 0..DISK_CLEANUP_CONCURRENCY {
            let weak_inner = weak_inner.clone();
            let ctx = segment_ctx.clone();
            let io_limiter = io_limiter.clone();
            let completion = completion.clone();
            let runtime = runtime.clone();
            let worker_runtime = runtime.clone();
            let handle = runtime.spawn(async move {
                loop {
                    let Some(inner) = weak_inner.upgrade() else {
                        return;
                    };
                    if inner.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    let notify = inner.notify.clone();
                    let notified = notify.notified();
                    let task = inner.queue.lock().queue.pop_front();
                    drop(inner);
                    let Some(task) = task else {
                        notified.await;
                        continue;
                    };
                    drop(notified);
                    drop(notify);

                    let Some(inner) = weak_inner.upgrade() else {
                        return;
                    };
                    inner.inflight.fetch_add(1, Ordering::AcqRel);
                    drop(inner);

                    let ctx = ctx.clone();
                    let io_limiter = io_limiter.clone();
                    let result = worker_runtime
                        .spawn_blocking(move || {
                            // Deletes have an independent bucket so cleanup
                            // cannot consume the save-write budget.
                            let charge = io_limiter.throttle_local_delete(task.ident.size());
                            let result = ctx.remove_from_main_store(task.ident);
                            if matches!(result, Ok(Some(()))) {
                                charge.commit();
                            }
                            result
                        })
                        .await;

                    let Some(inner) = weak_inner.upgrade() else {
                        return;
                    };
                    inner.inflight.fetch_sub(1, Ordering::AcqRel);
                    match result {
                        Ok(Ok(_)) => {
                            if !completion.complete(task.ident) {
                                let mut queue = inner.queue.lock();
                                if queue.pending.remove(&task.ident) {
                                    inner
                                        .pending_bytes
                                        .fetch_sub(task.ident.size(), Ordering::AcqRel);
                                }
                            }
                        }
                        Ok(Err(err)) if task.retries < DISK_CLEANUP_FAST_RETRIES => {
                            inner.errors.fetch_add(1, Ordering::Relaxed);
                            inner.retries.fetch_add(1, Ordering::Relaxed);
                            let retry_task = CleanupTask {
                                retries: task.retries + 1,
                                ..task
                            };
                            error!("ia disk cleanup retry"; "ident" => %task.ident, "generation" => task.generation, "retry" => task.retries + 1, "err" => ?err);
                            tokio::time::sleep(DISK_CLEANUP_RETRY_DELAY).await;
                            if let Some(inner) = weak_inner.upgrade() {
                                if !inner.shutdown.load(Ordering::Acquire) {
                                    inner.queue.lock().queue.push_back(retry_task);
                                    inner.notify.notify_one();
                                }
                            }
                        }
                        Ok(Err(err)) => {
                            inner.errors.fetch_add(1, Ordering::Relaxed);
                            error!("ia disk cleanup failed"; "ident" => %task.ident, "generation" => task.generation, "err" => ?err);
                            tokio::time::sleep(DISK_CLEANUP_RETRY_DELAY).await;
                            if let Some(inner) = weak_inner.upgrade() {
                                if !inner.shutdown.load(Ordering::Acquire) {
                                    inner.queue.lock().queue.push_back(CleanupTask {
                                        retries: 0,
                                        ..task
                                    });
                                    inner.notify.notify_one();
                                }
                            }
                        }
                        Err(err) => {
                            inner.errors.fetch_add(1, Ordering::Relaxed);
                            error!("ia disk cleanup task failed"; "ident" => %task.ident, "generation" => %task.generation, "err" => ?err);
                            tokio::time::sleep(DISK_CLEANUP_RETRY_DELAY).await;
                            if let Some(inner) = weak_inner.upgrade() {
                                if !inner.shutdown.load(Ordering::Acquire) {
                                    inner.queue.lock().queue.push_back(CleanupTask {
                                        retries: 0,
                                        ..task
                                    });
                                    inner.notify.notify_one();
                                }
                            }
                        }
                    }
                }
            });
            inner.worker_handles.lock().push(handle);
        }
        Self { inner }
    }

    /// Stop accepting cleanup work and wait for workers up to `deadline`.
    ///
    /// Blocking unlink operations cannot be cancelled safely. The deadline
    /// therefore bounds the async worker join and leaves any still-running
    /// blocking operation for the runtime's normal shutdown/reconciliation
    /// path.
    pub(crate) async fn shutdown(&self, deadline: Duration) -> bool {
        self.inner.shutdown.store(true, Ordering::Release);
        self.inner.notify.notify_waiters();
        let handles = std::mem::take(&mut *self.inner.worker_handles.lock());
        let wait = async move {
            for handle in handles {
                let _ = handle.await;
            }
        };
        tokio::time::timeout(deadline, wait).await.is_ok()
    }

    /// Try to submit a deletion without exceeding the cleanup budget.
    ///
    /// A `false` result is backpressure: callers must keep the segment in the
    /// FIFO rather than dropping its logical state and creating an untracked
    /// orphan file.
    pub(crate) fn enqueue(&self, ident: FileSegmentIdent, generation: u64) -> bool {
        let Some(reservation) = self.try_reserve(ident) else {
            return false;
        };
        reservation.submit(generation);
        true
    }

    pub(crate) fn try_reserve(&self, ident: FileSegmentIdent) -> Option<CleanupReservation> {
        if self.inner.shutdown.load(Ordering::Acquire) {
            return None;
        }
        let mut queue = self.inner.queue.lock();
        if queue.pending.contains(&ident) {
            return None;
        }
        queue.pending.insert(ident);
        let over_files = queue.pending.len() > self.inner.max_pending_files;
        let over_bytes = self
            .inner
            .pending_bytes
            .load(Ordering::Relaxed)
            .saturating_add(ident.size())
            > self.inner.max_pending_bytes;
        if over_files || over_bytes {
            queue.pending.remove(&ident);
            return None;
        }
        self.inner
            .pending_bytes
            .fetch_add(ident.size(), Ordering::AcqRel);
        drop(queue);
        Some(CleanupReservation {
            coordinator: self.clone(),
            ident,
            submitted: false,
        })
    }

    fn submit_reserved(&self, ident: FileSegmentIdent, generation: u64) {
        self.inner.queue.lock().queue.push_back(CleanupTask {
            ident,
            generation,
            retries: 0,
        });
        self.inner.notify.notify_one();
    }

    fn cancel_reserved(&self, ident: FileSegmentIdent) {
        let mut queue = self.inner.queue.lock();
        if queue.pending.remove(&ident) {
            self.inner
                .pending_bytes
                .fetch_sub(ident.size(), Ordering::AcqRel);
        }
    }

    pub(crate) fn contains(&self, ident: FileSegmentIdent) -> bool {
        self.inner.queue.lock().pending.contains(&ident)
    }

    pub(crate) fn finish(&self, ident: FileSegmentIdent) {
        let mut queue = self.inner.queue.lock();
        if queue.pending.remove(&ident) {
            self.inner
                .pending_bytes
                .fetch_sub(ident.size(), Ordering::AcqRel);
        }
    }

    fn status(
        &self,
        runtime_enabled: bool,
        enabled: bool,
        generation: u64,
        drain_requested: bool,
    ) -> DiskCacheStatus {
        let queue = self.inner.queue.lock();
        DiskCacheStatus {
            runtime_enabled,
            enabled,
            generation,
            transition: if drain_requested || !queue.pending.is_empty() {
                DiskCacheTransition::Cleaning
            } else {
                DiskCacheTransition::Stable
            },
            pending_cleanup_files: queue.pending.len(),
            pending_cleanup_bytes: self.inner.pending_bytes.load(Ordering::Acquire),
            cleanup_inflight: self.inner.inflight.load(Ordering::Acquire),
            cleanup_errors: self.inner.errors.load(Ordering::Acquire),
            cleanup_retries: self.inner.retries.load(Ordering::Acquire),
        }
    }

    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn idle(&self) -> bool {
        let queue = self.inner.queue.lock();
        queue.pending.is_empty() && self.inner.inflight.load(Ordering::Acquire) == 0
    }
}

impl Drop for DiskCleanupCoordinator {
    fn drop(&mut self) {
        if Arc::strong_count(&self.inner) == 1 {
            self.inner.shutdown.store(true, Ordering::Release);
            self.inner.notify.notify_waiters();
        }
    }
}

/// Requests cancellation on drop. The task owns its resources until it stops.
struct AbortOnDrop<T>(JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// Return the dynamic small-queue capacity floor for the given segment size.
#[inline]
pub(crate) fn small_queue_capacity_floor(segment_size: i64) -> i64 {
    segment_size * SMALL_QUEUE_MIN_SEGMENT_COUNT
}

pub(crate) fn validate_cache_capacity_ratio(ratio: f64) -> Result<()> {
    if !ratio.is_finite() || ratio < 0.0 {
        return Err(Error::IaMgr(format!(
            "ia.cache-cap-to-total-data-size-ratio must be finite and non-negative, got {ratio}"
        )));
    }
    Ok(())
}

pub(crate) fn validate_cache_capacity_shrink_step(step: ReadableSize) -> Result<()> {
    if step.0 == 0 {
        return Err(Error::IaMgr(
            "ia.cache-capacity-shrink-step must be positive".to_string(),
        ));
    }
    Ok(())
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

    fn read_from_segment_bytes(&mut self, ident: FileSegmentIdent, data: &Arc<InMemSegmentData>) {
        let seg_data = data.bytes();
        let (start_off, end_off) = (self.start_off(), self.end_off());
        debug_assert!(
            start_off <= end_off && ident.start_off <= start_off && end_off <= ident.end_off
        );
        if self.need_segment_handle {
            let handle = SegmentHandle::from_bytes(ident.file_id, data.owned_bytes());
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

/// Manager settings. Online capacity fields are read independently and take
/// effect on the next periodic report.
#[derive(Debug)]
pub struct IaManagerOptions {
    /// Desired memory queue capacity; online updates apply on the next report.
    pub mem_cap: AtomicCell<i64>,
    /// Raw disk limit, resolved against each fresh filesystem sample.
    pub disk_cap: AtomicCell<AbsoluteOrPercentSize>,
    pub main_store_paths: Vec<PathBuf>,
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

    /// Whether periodic IA data-size reports dynamically adjust queue
    /// capacities. When disabled, the configured memory and disk capacities
    /// are the queue-capacity targets.
    pub dynamic_capacity: bool,

    /// The ratio of cache capacity to total data size.
    ///
    /// Used to dynamically adjust cache capacity when the total IA data size
    /// changes and dynamic capacity is enabled.
    pub cache_cap_to_total_data_size_ratio: AtomicCell<f64>,

    /// Maximum main-queue capacity decrease per periodic reconciliation.
    /// The small queue uses a proportional step.
    pub cache_capacity_shrink_step: AtomicCell<ReadableSize>,

    pub disable_sync_read: bool,
    pub sync_read_concurrency: usize,
    pub sync_read_timeout: Duration,

    pub remote_read_max_throughput: ReadableSize,
    pub local_write_max_throughput: ReadableSize,
    pub io_rate_limiter_refill_period: Duration,
    pub transition_max_throughput: ReadableSize,
    pub transition_max_regions: usize,
    pub transition_wait_timeout: Duration,

    /// Enables the cloud-worker-only runtime disk-cache control path.
    ///
    /// Keep this opt-in so regular TiKV IA managers retain their existing
    /// eviction and lifecycle behavior.
    pub runtime_disk_cache_enabled: bool,
}

impl IaManagerOptions {
    fn main_queue_max_cap(
        &self,
        total: u64,
        available: u64,
        cache_size: Option<u64>,
    ) -> Result<i64> {
        let disk_cap = self.disk_cap.load();
        let bytes = match disk_cap {
            AbsoluteOrPercentSize::Abs(size) => size.0,
            AbsoluteOrPercentSize::Percent(_) => {
                Self::validate_disk_cap_update(disk_cap)?;
                if total == 0 || available > total {
                    return Err(Error::IaMgr(format!(
                        "invalid disk sample: total={total}, available={available}"
                    )));
                }
                let limit = disk_cap.absolute(total);
                i64::try_from(limit)
                    .map_err(|_| Error::IaMgr(format!("ia.disk-cap exceeds i64::MAX: {limit}")))?;
                // Only ready dynamic managers supply a cache size.
                match cache_size {
                    Some(size) => limit.saturating_sub((total - available).saturating_sub(size)),
                    None => limit,
                }
            }
        };
        i64::try_from(bytes)
            .map_err(|_| Error::IaMgr(format!("ia.disk-cap exceeds i64::MAX: {bytes}")))
    }

    fn validate_disk_cap_update(disk_cap: AbsoluteOrPercentSize) -> Result<()> {
        let valid = match disk_cap {
            AbsoluteOrPercentSize::Abs(size) => size.0 > 0 && size.0 <= i64::MAX as u64,
            AbsoluteOrPercentSize::Percent(percent) => percent.is_finite() && percent > 0.0,
        };
        if !valid {
            return Err(Error::IaMgr(format!("invalid ia.disk-cap: {:?}", disk_cap)));
        }
        Ok(())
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
        validate_cache_capacity_ratio(opts.cache_cap_to_total_data_size_ratio.load())?;
        validate_cache_capacity_shrink_step(opts.cache_capacity_shrink_step.load())?;
        for path in &opts.main_store_paths {
            if !path.exists() {
                std::fs::create_dir_all(path)
                    .map_err(|err| Error::Io(format!("create dir {path:?} failed: {err:?}")))?;
            }
        }
        let small_queue_max_cap = opts.mem_cap.load();
        let (total, available) = match opts.disk_cap.load() {
            AbsoluteOrPercentSize::Abs(_) => (0, 0),
            AbsoluteOrPercentSize::Percent(_) => disk::get_disks_stats(&opts.main_store_paths)
                .map_err(|err| Error::Io(format!("get disks capacity failed: {err:?}")))?,
        };
        let main_queue_max_cap = opts.main_queue_max_cap(total, available, None)?;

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
            opts.main_store_paths.clone(),
            opts.fd_cache_capacity,
            io_limiter.clone(),
        );
        let segments = Arc::new(LocalSegmentMap::default());
        let segment_data_ctx = SegmentDataContext {
            segments: segments.clone(),
            main_store: main_store.clone(),
        };
        let cleanup_completion = CleanupCompletionSink::default();
        let cleanup_capacity = if opts.runtime_disk_cache_enabled {
            main_queue_max_cap.max(0) as u64
        } else {
            0
        };
        let cleanup = DiskCleanupCoordinator::new(
            segment_data_ctx.clone(),
            io_limiter.clone(),
            runtime.handle(),
            cleanup_completion.clone(),
            cleanup_capacity,
            opts.segment_size,
        );
        let disk_cache = DiskCacheControl {
            mode: Arc::new(AtomicU64::new(1)),
            cleanup: cleanup.clone(),
            runtime_enabled: opts.runtime_disk_cache_enabled,
            commit_lock: Default::default(),
            changed: Default::default(),
            save_slots: Arc::new(Semaphore::new(DISK_SAVE_CONCURRENCY)),
        };
        let disk_cache_for_core = disk_cache.clone();

        let (small_queue_cap, main_queue_cap) = if opts.dynamic_capacity {
            (
                small_queue_capacity_floor(opts.segment_size).min(small_queue_max_cap),
                (opts.segment_size * MAIN_QUEUE_MIN_SEGMENT_COUNT).min(main_queue_max_cap),
            )
        } else {
            (small_queue_max_cap, main_queue_max_cap)
        };
        let small_queue_cap = Arc::new(AtomicI64::new(small_queue_cap));
        let main_queue_cap = Arc::new(AtomicI64::new(main_queue_cap));
        let fifo = S3FifoHandle::new(
            small_queue_cap.clone(),
            main_queue_cap.clone(),
            opts.segment_size,
            opts.freq_update_interval,
            runtime.handle(),
            segment_data_ctx,
            S3FifoRuntimeContext {
                disk_cache,
                cleanup,
                cleanup_completion,
                io_limiter: io_limiter.clone(),
            },
        );

        let dfs_concurrency = Arc::new(Semaphore::new(opts.dfs_concurrency));
        let local_segment_memory_cap =
            IaManagerCore::calc_local_segment_memory_cap_for_small_queue(
                &opts,
                small_queue_max_cap,
            )?;
        let local_segment_memory_limiter =
            Arc::new(Semaphore::new(local_segment_memory_cap as usize));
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
            disk_cache: disk_cache_for_core,
            dfs_concurrency,
            dfs_keyspace_concurrency: Default::default(),
            local_segment_memory_limiter,
            local_segment_memory_cap: AtomicI64::new(local_segment_memory_cap),
            io_limiter,
            transition_limiter,
            last_persist_manifest_time: AtomicI64::new(Instant::now_coarse().second()),
            sync_read_counter: Arc::new(()),
        });

        let mgr = Self { core };
        mgr.init(main_queue_max_cap)?;
        Ok(mgr)
    }

    /// Publish IA cache queue capacity limits for the next data-size report.
    /// Validation uses only configuration values; the next successful disk
    /// sample resolves percentage limits.
    pub fn update_cache_capacity(
        &self,
        mem_cap: AbsoluteOrPercentSize,
        disk_cap: AbsoluteOrPercentSize,
    ) -> Result<()> {
        self.core.update_cache_capacity(mem_cap, disk_cap)
    }

    pub(crate) fn update_cache_capacity_config(
        &self,
        mem_cap: Option<AbsoluteOrPercentSize>,
        disk_cap: Option<AbsoluteOrPercentSize>,
        cache_cap_to_total_data_size_ratio: Option<f64>,
        shrink_step: Option<ReadableSize>,
    ) -> Result<()> {
        self.core.update_cache_capacity_config(
            mem_cap,
            disk_cap,
            cache_cap_to_total_data_size_ratio,
            shrink_step,
        )
    }

    #[cfg(test)]
    pub(crate) fn cache_queue_capacities(&self) -> (i64, i64) {
        (
            self.core.small_queue_cap.load(Ordering::Relaxed),
            self.core.main_queue_cap.load(Ordering::Relaxed),
        )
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

    // Live S3-FIFO queue capacities after periodic reconciliation.
    small_queue_cap: Arc<AtomicI64>,
    main_queue_cap: Arc<AtomicI64>,
    fifo: S3FifoHandle,
    disk_cache: DiskCacheControl,

    dfs_concurrency: Arc<Semaphore>,
    dfs_keyspace_concurrency: Arc<DashMap<u32 /* keyspace_id */, Arc<Semaphore>>>,
    local_segment_memory_limiter: Arc<Semaphore>,
    // Monotonic high-water mark of the memory admission limiter. Queue trims
    // enforce lower live caps without trying to revoke permits already in use.
    local_segment_memory_cap: AtomicI64,
    io_limiter: IaIoRateLimiter,
    transition_limiter: TransitionLimiter,

    last_persist_manifest_time: AtomicI64,

    sync_read_counter: Arc<()>,
}

impl IaManagerCore {
    /// Enable or disable new disk-backed IA writes at runtime.
    pub fn set_disk_cache_enabled(&self, enabled: bool) -> Result<DiskCacheStatus> {
        if !self.disk_cache.runtime_enabled() {
            return Err(Error::IaMgr(
                "runtime disk-cache control is not enabled for this IA manager".to_string(),
            ));
        }
        if self
            .disk_cache
            .cleanup
            .inner
            .shutdown
            .load(Ordering::Acquire)
        {
            return Err(Error::IaMgr("IA disk cache is shutting down".into()));
        }
        if self.disk_cache.enabled() == enabled {
            return Ok(self.disk_cache.status());
        }
        let generation = self.disk_cache.set_enabled(enabled);
        if !enabled {
            self.disk_cache.request_drain();
            self.fifo.drain_disk(generation)?;
        }
        info!("IA disk-cache mode updated"; "enabled" => enabled, "generation" => generation);
        Ok(self.disk_cache.status())
    }

    pub fn disk_cache_status(&self) -> DiskCacheStatus {
        if !self.disk_cache.enabled() && self.fifo.main_queue_size() == Some(0) {
            self.disk_cache
                .finish_drain_if_idle(self.disk_cache.generation(), true);
        }
        self.disk_cache.status()
    }

    /// Disable runtime saves and join save IO and cleanup before runtime
    /// shutdown. Started blocking IO retains its resources beyond a join
    /// timeout. The deadline bounds joins; mode changes may wait for a
    /// rename in progress.
    pub async fn shutdown_disk_cache(&self, deadline: Duration) -> bool {
        if !self.disk_cache.runtime_enabled() {
            return true;
        }
        let _ = self.set_disk_cache_enabled(false);
        let wait = async {
            let saves = self
                .disk_cache
                .save_slots
                .clone()
                .acquire_many_owned(DISK_SAVE_CONCURRENCY as u32);
            let (saves, cleanup) = tokio::join!(saves, self.disk_cache.cleanup.shutdown(deadline));
            saves.is_ok() && cleanup
        };
        tokio::time::timeout(deadline, wait).await.unwrap_or(false)
    }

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

    fn init(&self, main_queue_max_cap: i64) -> Result<()> {
        if let Some(path) = self.main_store.main_paths().first() {
            match Manifest::read_from_path(path) {
                Ok(Some(manifest)) => {
                    self.init_from_manifest(&manifest, main_queue_max_cap);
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

        self.fifo.finish_restore()?;

        ENGINE_IA_MAIN_QUEUE_CAPACITY.set(self.main_queue_cap.load(Ordering::Relaxed));
        ENGINE_IA_SMALL_QUEUE_CAPACITY.set(self.small_queue_cap.load(Ordering::Relaxed));
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_CAPACITY.set(self.local_segment_memory_cap());

        Ok(())
    }

    fn init_from_manifest(&self, manifest: &Manifest, main_queue_max_cap: i64) {
        info!("init from manifest: {:?}", manifest);
        if self.opts.dynamic_capacity {
            let (small_cap, main_cap) = self.calc_queue_caps(
                manifest.main_queue_cap,
                self.opts.mem_cap.load(),
                main_queue_max_cap,
            );
            self.set_queue_caps(small_cap, main_cap);
        }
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
        // The read budget is independent of the cache retention target.
        self.local_segment_memory_permits_for_bytes(ident.size())?;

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
            let data = Arc::new(InMemSegmentData::new(data, memory_permit));
            let admission_result = self.admit_remote_segment(ident, data.clone());
            self.loading_segments.remove(&ident);
            admission_result?;

            data
        };

        read_at.read_from_segment_bytes(ident, &data);
        collect_ia_remote_read_stats.miss();
        Ok(())
    }

    fn admit_remote_segment(
        &self,
        ident: FileSegmentIdent,
        data: Arc<InMemSegmentData>,
    ) -> Result<()> {
        let small_cap = self.small_queue_cap.load(Ordering::Relaxed);
        if small_cap > 0 && ident.size() > small_cap as u64 {
            // Zero small-cap preserves the existing direct-main test mode.
            // Oversized reads remain bounded by admission, but are not retained.
            return Ok(());
        }
        self.segments
            .set_segment_data(ident, FileSegmentData::InMem(data));
        if let Err(err) = self.fifo.read(ident, false) {
            self.segments.remove(ident);
            return Err(err);
        }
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
        let permit = self.acquire_concurrency_permit(keyspace_id).await;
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
        // Keep admission and IO charge in the read until it finishes or is
        // cancelled. Return the memory permit with the bytes so a completed
        // but unreceived result remains accounted.
        let read = async move |dfs: &dyn Dfs| {
            let _permit = permit;
            let data = dfs.read_file(ident.file_id, opts).await?;
            if let Some(remote_read_charge) = remote_read_charge {
                remote_read_charge.commit();
            }
            Ok::<_, Error>((data, memory_permit))
        };
        if let Some(dfs) = dfs {
            read(dfs).await
        } else {
            let dfs = self.fs.clone();
            let runtime = dfs.get_runtime().handle().clone();
            AbortOnDrop(runtime.spawn(async move { read(dfs.as_ref()).await }))
                .await
                .map_err(|err| Error::Other(err.to_string()))?
        }
    }

    async fn acquire_remote_read_memory(
        &self,
        ident: FileSegmentIdent,
    ) -> Result<OwnedSemaphorePermit> {
        let segment_bytes = ident.size();
        let permits = self.local_segment_memory_permits_for_bytes(segment_bytes)?;

        let wait_start = Instant::now_coarse();
        let acquire = self
            .local_segment_memory_limiter
            .clone()
            .acquire_many_owned(permits);
        tokio::pin!(acquire);
        let cache_headroom = self
            .local_segment_memory_cap()
            .saturating_sub(segment_bytes as i64);
        let permit = if cache_headroom < self.small_queue_cap.load(Ordering::Relaxed) {
            // A whole-file uncached read may need part of the small queue's
            // budget. Ask its existing owner to evict while waiting, including
            // entries admitted by reads that were already in flight.
            loop {
                tokio::select! {
                    biased;
                    permit = &mut acquire => break permit,
                    result = async {
                        self.fifo.trim_memory_for_read(cache_headroom).await?;
                        tikv_util::retry::sleep_async(self.opts.io_rate_limiter_refill_period).await;
                        Ok::<_, Error>(())
                    } => result?,
                }
            }
        } else {
            acquire.await
        }.map_err(|err| Error::IaMgr(format!("IA segment memory limiter closed: {err:?}")))?;

        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_WAIT_DURATION
            .observe(wait_start.saturating_elapsed().as_secs_f64());
        Ok(permit)
    }

    fn calc_local_segment_memory_cap_for_small_queue(
        opts: &IaManagerOptions,
        small_queue_cap: i64,
    ) -> Result<i64> {
        // Small-queue entries are memory-backed. Keep enough headroom for at
        // least one largest legal item even when the queue is full; otherwise
        // that item could wait forever because only its eventual FIFO insert
        // would trigger eviction. The fixed concurrency buffer remains useful
        // for ordinary segment-sized reads when it is larger than one queue.
        let small_queue_cap = i128::from(small_queue_cap);
        let fixed_buffer = i128::from(opts.segment_size)
            * opts.dfs_concurrency as i128
            * i128::from(REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR);
        let cap = small_queue_cap + small_queue_cap.max(fixed_buffer);
        if cap <= 0 || cap > i128::from(i64::MAX) || cap > Semaphore::MAX_PERMITS as i128 {
            return Err(Error::IaMgr(format!(
                "IA segment memory admission capacity is out of range: {cap}, limit: {}",
                Semaphore::MAX_PERMITS
            )));
        }
        Ok(cap as i64)
    }

    #[inline]
    fn local_segment_memory_cap(&self) -> i64 {
        self.local_segment_memory_cap.load(Ordering::Relaxed)
    }

    // Tokio semaphores support adding permits. Shrinking would need to revoke
    // permits that may already be held, so the admission limit intentionally
    // stays at its high-water mark while the queue trim enforces the live cap.
    // TODO: Replace this grow-only semaphore with a resizable weighted limiter
    // so online shrink can also lower the memory admission limit.
    fn grow_local_segment_memory_cap(&self, small_queue_cap: i64) -> Result<()> {
        let new_cap =
            Self::calc_local_segment_memory_cap_for_small_queue(&self.opts, small_queue_cap)?;
        let old_cap = self.local_segment_memory_cap();
        if new_cap <= old_cap {
            return Ok(());
        }

        self.local_segment_memory_limiter
            .add_permits((new_cap - old_cap) as usize);
        self.local_segment_memory_cap
            .store(new_cap, Ordering::Relaxed);
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_CAPACITY.set(new_cap);
        info!(
            "grow IA segment memory admission capacity: {}->{}",
            old_cap, new_cap
        );
        Ok(())
    }

    fn local_segment_memory_permits_for_bytes(&self, bytes: u64) -> Result<u32> {
        let local_segment_memory_cap = self.local_segment_memory_cap();
        if bytes > local_segment_memory_cap as u64 {
            return Err(Error::IaMgr(format!(
                "IA segment exceeds memory admission cap: size: {bytes}, cap: {}",
                local_segment_memory_cap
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
                read_at.read_from_segment_bytes(ident, data);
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

    /// Prefetches one segment into the IA cache.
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

    /// Returns a handle for one cached or remotely loaded segment.
    /// Memory-backed handles and their byte slices retain read admission until
    /// the last reference drops.
    ///
    /// When `dfs` is provided, the caller must poll this future on a runtime
    /// supported by that DFS implementation.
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

    /// Route orphan observation through FIFO ownership for runtime managers.
    pub(crate) fn schedule_orphan_cleanup(&self, ident: FileSegmentIdent) -> Result<bool> {
        if !self.disk_cache.runtime_enabled() {
            return Ok(false);
        }
        self.fifo.cleanup_orphan(ident)?;
        Ok(true)
    }

    pub fn contains_segment(&self, ident: FileSegmentIdent) -> bool {
        self.segments.contains(ident)
    }

    pub fn main_store_paths(&self) -> &[PathBuf] {
        self.main_store.main_paths()
    }

    pub(crate) fn is_temp_file_active(&self, path: &Path) -> bool {
        self.main_store.is_temp_file_active(path)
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

    /// Reconcile live queue capacities using one fresh filesystem sample and
    /// the current IA data size. Dynamic managers subtract non-IA usage only
    /// after queue restoration. Fixed-capacity managers use the raw disk limit
    /// and ignore the data size and cache ratio. Invalid samples leave live
    /// capacities unchanged.
    pub fn notify_total_data_size(
        &self,
        total_data_size: u64,
        total: u64,
        available: u64,
    ) -> Result<()> {
        let cache_size = if self.opts.dynamic_capacity {
            self.fifo.main_queue_size()
        } else {
            None
        };
        let main_queue_max_cap = self.opts.main_queue_max_cap(total, available, cache_size)?;
        let desired_main_queue_cap = Self::desired_main_queue_cap(
            total_data_size,
            self.opts.cache_cap_to_total_data_size_ratio.load(),
        );
        self.apply_cache_capacity(desired_main_queue_cap, main_queue_max_cap)?;
        self.persist_manifest();
        Ok(())
    }

    /// Publish IA cache queue capacity limits for the next data-size report.
    /// Validation uses only configuration values; the next successful disk
    /// sample resolves percentage limits.
    pub fn update_cache_capacity(
        &self,
        mem_cap: AbsoluteOrPercentSize,
        disk_cap: AbsoluteOrPercentSize,
    ) -> Result<()> {
        self.update_cache_capacity_config(Some(mem_cap), Some(disk_cap), None, None)
    }

    /// Apply a cloud worker's memory-cache capacity without a data-size report.
    ///
    /// The worker's config reload loop serializes updates. Admission grows
    /// before the new queue capacity is published and retains its high-water
    /// mark on shrink; FIFO trims cached entries asynchronously. Disk capacity
    /// and the runtime disk switch are unchanged.
    pub fn update_memory_cache_capacity(&self, mem_cap: AbsoluteOrPercentSize) -> Result<()> {
        if !self.disk_cache.runtime_enabled() || self.opts.dynamic_capacity {
            return Err(Error::IaMgr(
                "immediate memory-cache updates require a fixed-capacity cloud-worker IA manager"
                    .to_string(),
            ));
        }
        let cap = Self::cache_cap_to_i64("ia.mem-cap", mem_cap.as_memory_size())?;
        if cap == self.opts.mem_cap.load() && cap == self.small_queue_cap.load(Ordering::Relaxed) {
            return Ok(());
        }
        self.grow_local_segment_memory_cap(cap)?;
        self.opts.mem_cap.store(cap);
        self.set_queue_caps(cap, self.main_queue_cap.load(Ordering::Relaxed));
        Ok(())
    }

    fn update_cache_capacity_config(
        &self,
        mem_cap: Option<AbsoluteOrPercentSize>,
        disk_cap: Option<AbsoluteOrPercentSize>,
        cache_cap_to_total_data_size_ratio: Option<f64>,
        shrink_step: Option<ReadableSize>,
    ) -> Result<()> {
        let small_queue_max_cap = mem_cap
            .map(|cap| Self::cache_cap_to_i64("ia.mem-cap", cap.as_memory_size()))
            .transpose()?;
        if let Some(ratio) = cache_cap_to_total_data_size_ratio {
            validate_cache_capacity_ratio(ratio)?;
        }
        if let Some(step) = shrink_step {
            validate_cache_capacity_shrink_step(step)?;
        }
        if let Some(cap) = small_queue_max_cap {
            Self::calc_local_segment_memory_cap_for_small_queue(&self.opts, cap)?;
        }

        if let Some(cap) = disk_cap {
            IaManagerOptions::validate_disk_cap_update(cap)?;
        }
        if let Some(cap) = small_queue_max_cap {
            self.opts.mem_cap.store(cap);
        }
        if let Some(cap) = disk_cap {
            self.opts.disk_cap.store(cap);
        }
        if let Some(ratio) = cache_cap_to_total_data_size_ratio {
            self.opts.cache_cap_to_total_data_size_ratio.store(ratio);
        }
        if let Some(step) = shrink_step {
            self.opts.cache_capacity_shrink_step.store(step);
        }
        info!(
            "update desired IA cache capacity options";
            "mem_cap" => ?small_queue_max_cap,
            "disk_cap" => ?disk_cap,
            "ratio" => ?cache_cap_to_total_data_size_ratio,
            "shrink_step" => ?shrink_step,
        );
        Ok(())
    }

    #[inline]
    fn desired_main_queue_cap(total_data_size: u64, ratio: f64) -> i64 {
        let ratio_units = (ratio * CACHE_CAPACITY_RATIO_SCALE as f64).floor() as u128;
        let desired_gib = u128::from(total_data_size).saturating_mul(ratio_units)
            / (GIB as u128 * CACHE_CAPACITY_RATIO_SCALE);
        let desired_gib = desired_gib.min(i64::MAX as u128 / CACHE_CAPACITY_GRANULARITY as u128);
        (desired_gib * CACHE_CAPACITY_GRANULARITY as u128) as i64
    }

    fn cache_cap_to_i64(name: &str, cap: u64) -> Result<i64> {
        let cap = i64::try_from(cap)
            .map_err(|_| Error::IaMgr(format!("{name} exceeds i64::MAX: {cap}")))?;
        if cap <= 0 {
            return Err(Error::IaMgr(format!("{name} must be positive: {cap}")));
        }
        Ok(cap)
    }

    fn apply_cache_capacity(
        &self,
        desired_main_queue_cap: i64,
        main_queue_max_cap: i64,
    ) -> Result<()> {
        // Grow admission before exposing a larger live small-queue cap. The
        // admission high-water mark is intentionally not reduced on shrink.
        let mem_cap = self.opts.mem_cap.load();
        let shrink_step = self.opts.cache_capacity_shrink_step.load();
        self.grow_local_segment_memory_cap(mem_cap)?;
        let (target_small_cap, target_main_cap) =
            self.calc_queue_caps(desired_main_queue_cap, mem_cap, main_queue_max_cap);
        let current_small_cap = self.small_queue_cap.load(Ordering::Relaxed);
        let current_main_cap = self.main_queue_cap.load(Ordering::Relaxed);
        let main_shrink_step = Self::shrink_step_as_i64(shrink_step);
        let small_shrink_step =
            self.small_queue_shrink_step(mem_cap, main_queue_max_cap, shrink_step);
        let next_small_cap =
            Self::next_queue_cap(current_small_cap, target_small_cap, small_shrink_step);
        let next_main_cap =
            Self::next_queue_cap(current_main_cap, target_main_cap, main_shrink_step);
        self.set_queue_caps(next_small_cap, next_main_cap);
        Ok(())
    }

    #[inline]
    fn shrink_step_as_i64(step: ReadableSize) -> i64 {
        i64::try_from(step.0).unwrap_or(i64::MAX)
    }

    fn small_queue_shrink_step(
        &self,
        mem_cap: i64,
        main_queue_max_cap: i64,
        shrink_step: ReadableSize,
    ) -> i64 {
        let main_shrink_step = Self::shrink_step_as_i64(shrink_step);
        if mem_cap <= 0 || main_queue_max_cap <= 0 {
            return main_shrink_step;
        }

        let numerator = u128::from(shrink_step.0) * mem_cap as u128;
        let denominator = main_queue_max_cap as u128;
        let proportional_step = numerator.saturating_add(denominator - 1) / denominator;
        let proportional_step = proportional_step.min(i64::MAX as u128) as i64;
        proportional_step.max(self.opts.segment_size)
    }

    #[inline]
    fn next_queue_cap(current_cap: i64, target_cap: i64, shrink_step: i64) -> i64 {
        if target_cap >= current_cap {
            target_cap
        } else {
            current_cap.saturating_sub(shrink_step).max(target_cap)
        }
    }

    fn set_queue_caps(&self, small_cap: i64, main_cap: i64) {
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

    fn calc_queue_caps(
        &self,
        desired_main_queue_cap: i64,
        small_queue_max_cap: i64,
        main_queue_max_cap: i64,
    ) -> (i64, i64) {
        if !self.opts.dynamic_capacity {
            return (small_queue_max_cap, main_queue_max_cap);
        }

        if main_queue_max_cap == 0 {
            return (self.small_queue_min_cap(small_queue_max_cap), 0);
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

    #[cfg(test)]
    fn apply_queue_cap_limits_for_test(
        &self,
        small_queue_max_cap: i64,
        main_queue_max_cap: i64,
    ) -> Result<()> {
        self.update_cache_capacity_config(
            Some((small_queue_max_cap as u64).into()),
            Some((main_queue_max_cap as u64).into()),
            None,
            None,
        )?;
        self.apply_cache_capacity(main_queue_max_cap, main_queue_max_cap)
    }

    #[inline]
    fn small_queue_min_cap(&self, max_cap: i64) -> i64 {
        small_queue_capacity_floor(self.opts.segment_size).min(max_cap)
    }

    #[inline]
    fn main_queue_min_cap(&self, max_cap: i64) -> i64 {
        (self.opts.segment_size * MAIN_QUEUE_MIN_SEGMENT_COUNT).min(max_cap)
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
            if pending_tasks == 0 && self.disk_cache.cleanup.idle() {
                return Ok(());
            }
            tikv_util::retry::sleep_async(Duration::from_millis(100)).await;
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
    #[cfg(any(test, feature = "testexport"))]
    pub(crate) fn contains_main_store(&self, ident: FileSegmentIdent) -> Result<bool> {
        Ok(self
            .main_store
            .handle(ident.file_id, &ident.local_filename())?
            .is_some())
    }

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

    pub(crate) fn save_to_main_store_guarded(
        &self,
        ident: FileSegmentIdent,
        bytes: Bytes,
        guard: &crate::ia::util::SaveGuard,
    ) -> Result<()> {
        self.main_store
            .save_guarded(ident.file_id, &ident.local_filename(), bytes, guard)
    }

    pub(crate) fn retain_in_store(&self, ident: FileSegmentIdent) {
        self.segments
            .set_segment_data(ident, FileSegmentData::InStore);
    }

    #[inline]
    pub(crate) fn save_to_main_store(&self, ident: FileSegmentIdent, bytes: Bytes) -> Result<()> {
        self.main_store
            .save(ident.file_id, &ident.local_filename(), bytes)
    }

    #[cfg(test)]
    pub(crate) fn with_store_for_test(main_store: Arc<dyn LocalStore>) -> Self {
        Self {
            main_store,
            segments: Arc::new(LocalSegmentMap::default()),
        }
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

    struct GatedReadDfs {
        inner: InMemFs,
        started: tokio::sync::mpsc::UnboundedSender<u64>,
        gate: Semaphore,
        completed: AtomicUsize,
        dropped: AtomicUsize,
    }

    #[test]
    fn test_disk_cache_runtime_toggle_drains_existing_main_entries() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 10,
                },
                main_queue: QueueOptions {
                    paths: vec![dir.path().to_path_buf()],
                    cap: 100,
                },
            })
            .segment_size(1)
            .dynamic_capacity(false)
            .runtime_disk_cache_enabled(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(
            options,
            Arc::new(InMemFs::new()),
            None,
            WorkerPool::from(runtime.handle().clone()),
        )
        .unwrap();
        let ident = FileSegmentIdent::new(42, 0, 1);
        mgr.core
            .main_store
            .save(
                ident.file_id,
                &ident.local_filename(),
                Bytes::from_static(b"x"),
            )
            .unwrap();
        mgr.core
            .segments
            .set_segment_data(ident, FileSegmentData::InStore);
        mgr.core.fifo.read(ident, true).unwrap();
        runtime
            .block_on(mgr.flush_tasks(Duration::from_secs(1)))
            .unwrap();

        let status = mgr.set_disk_cache_enabled(false).unwrap();
        assert!(!status.enabled);
        runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if mgr.disk_cache_status().pending_cleanup_files == 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        });
        runtime
            .block_on(mgr.flush_tasks(Duration::from_secs(1)))
            .unwrap();
        assert!(!mgr.contains_segment(ident));
        assert!(
            mgr.core
                .main_store
                .handle(ident.file_id, &ident.local_filename())
                .unwrap()
                .is_none()
        );
        assert_eq!(
            mgr.disk_cache_status().transition,
            DiskCacheTransition::Stable
        );

        assert!(mgr.set_disk_cache_enabled(true).unwrap().enabled);
    }

    #[test]
    fn test_disabled_disk_cache_keeps_prefetched_ghost_hit_in_memory() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        for id in 1..=2 {
            runtime
                .block_on(fs.create(
                    id,
                    Bytes::from_static(b"x"),
                    Options::default().with_type(FileType::Sst),
                ))
                .unwrap();
        }
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 1,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(false)
            .runtime_disk_cache_enabled(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.handle().clone().into()).unwrap();
        let first = FileSegmentIdent::new(1, 0, 1);

        // Evict the first segment into the ghost queue without saving to disk.
        for id in 1..=2 {
            runtime
                .block_on(mgr.prefetch_segment(
                    FileSegmentIdent::new(id, 0, 1),
                    FileType::Sst,
                    1,
                    Deadline::from_now(Duration::from_secs(5)),
                    None,
                    false,
                ))
                .unwrap();
            runtime
                .block_on(mgr.flush_tasks(Duration::from_secs(5)))
                .unwrap();
        }
        assert!(matches!(
            mgr.segment_cached_position(first),
            FileSegmentPosition::NotExist
        ));

        // A ghost hit must use the available small-queue capacity when disk is off.
        mgr.set_disk_cache_enabled(false).unwrap();
        mgr.update_memory_cache_capacity(2_u64.into()).unwrap();
        runtime
            .block_on(mgr.prefetch_segment(
                first,
                FileType::Sst,
                1,
                Deadline::from_now(Duration::from_secs(5)),
                None,
                false,
            ))
            .unwrap();
        runtime
            .block_on(mgr.flush_tasks(Duration::from_secs(5)))
            .unwrap();
        assert!(matches!(
            mgr.segment_cached_position(first),
            FileSegmentPosition::InMem
        ));
        assert_eq!(queue_item_counts(&mgr, &[first]), (1, 0));
    }

    struct CountReadDrop<'a>(&'a AtomicUsize);

    impl Drop for CountReadDrop<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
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
            let _dropped = CountReadDrop(&self.dropped);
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

    fn gated_read_manager() -> (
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
        let options = IaManagerOptionsBuilder::default()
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
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs.clone(), None, runtime.into()).unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 128);
        (mgr, fs, reads)
    }

    async fn wait_remote_read_admission(
        mgr: &IaManager,
        concurrency: usize,
        memory: usize,
        charged: usize,
    ) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while mgr.core.dfs_concurrency.available_permits() != concurrency
                || mgr.core.local_segment_memory_limiter.available_permits() != memory
                || mgr.remote_read_total_bytes_consumed() != charged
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

    fn check_cancelled_remote_read_admission(timeout: bool) {
        let (mgr, fs, mut reads) = gated_read_manager();
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let read_mgr = mgr.clone();
        let read_fs = fs.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            let fs = read_fs;
            fs.create(1, Bytes::from_static(&[7; 64]), Options::default())
                .await
                .unwrap();
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            for cancelled in 0..16 {
                let mut read = Box::pin(mgr.read_segment(
                    ident,
                    FileType::Sst,
                    Some(9),
                    None,
                    &mut read_at,
                    None,
                    true,
                ));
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

                assert_eq!(mgr.core.dfs_concurrency.available_permits(), 0);
                assert_eq!(
                    mgr.core
                        .dfs_keyspace_concurrency
                        .get(&9)
                        .unwrap()
                        .available_permits(),
                    0
                );
                assert_eq!(
                    mgr.core.local_segment_memory_limiter.available_permits(),
                    64
                );
                assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);
                assert_eq!(fs.dropped.load(Ordering::SeqCst), cancelled);

                let mut retry = Box::pin(mgr.read_segment(
                    ident,
                    FileType::Sst,
                    Some(9),
                    None,
                    &mut read_at,
                    None,
                    true,
                ));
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
                wait_remote_read_admission(&mgr, 1, 128, 0).await;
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
                mgr.read_segment(
                    ident,
                    FileType::Sst,
                    Some(9),
                    None,
                    &mut read_at,
                    None,
                    true,
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(buf, [7; 64]);
            assert!(mgr.contains_segment(ident));
            assert_eq!(fs.completed.load(Ordering::SeqCst), 1);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 17);
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);
        });
    }

    #[test]
    fn test_cancelled_remote_read_aborts_download_before_releasing_admission() {
        check_cancelled_remote_read_admission(false);
    }

    #[test]
    fn test_timed_out_remote_read_aborts_download_before_releasing_admission() {
        check_cancelled_remote_read_admission(true);
    }

    #[test]
    fn test_cancelled_remote_read_before_download_starts_releases_admission() {
        let (mgr, fs, mut reads) = gated_read_manager();
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let read_mgr = mgr.clone();
        let read_fs = fs.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            let fs = read_fs;
            let (resume, pause) = pause_dfs_runtime(&fs).await;
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            let mut read = Box::pin(mgr.read_segment(
                ident,
                FileType::Sst,
                None,
                None,
                &mut read_at,
                None,
                true,
            ));
            assert!(futures::poll!(read.as_mut()).is_pending());
            drop(read);
            assert_eq!(mgr.core.dfs_concurrency.available_permits(), 0);
            assert_eq!(
                mgr.core.local_segment_memory_limiter.available_permits(),
                64
            );
            assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);

            drop(resume);
            pause.await.unwrap();
            wait_remote_read_admission(&mgr, 1, 128, 0).await;
            assert!(matches!(
                reads.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ));
            assert_eq!(fs.completed.load(Ordering::SeqCst), 0);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 0);
            assert!(!mgr.contains_segment(ident));
        });
    }

    #[test]
    fn test_failed_remote_read_releases_admission() {
        let (mgr, fs, mut reads) = gated_read_manager();
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let read_mgr = mgr.clone();
        let read_fs = fs.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            let fs = read_fs;
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            fs.gate.add_permits(1);
            tokio::time::timeout(
                Duration::from_secs(5),
                mgr.read_segment(ident, FileType::Sst, None, None, &mut read_at, None, true),
            )
            .await
            .unwrap()
            .unwrap_err();

            wait_remote_read_admission(&mgr, 1, 128, 0).await;
            assert_eq!(reads.try_recv().unwrap(), 1);
            assert_eq!(fs.completed.load(Ordering::SeqCst), 1);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 1);
            assert!(!mgr.contains_segment(ident));
        });
    }

    #[test]
    fn test_unreceived_remote_read_result_keeps_memory_admission() {
        let (mgr, fs, mut reads) = gated_read_manager();
        let _release_on_failure = ReleaseGatedReads(fs.clone());
        let read_mgr = mgr.clone();
        let read_fs = fs.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = read_mgr;
            let fs = read_fs;
            fs.create(1, Bytes::from_static(&[7; 64]), Options::default())
                .await
                .unwrap();
            let ident = FileSegmentIdent::new(1, 0, 64);
            let mut buf = [0; 64];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            let mut read = Box::pin(mgr.read_segment(
                ident,
                FileType::Sst,
                None,
                None,
                &mut read_at,
                None,
                true,
            ));
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), reads.recv())
                    .await
                    .unwrap(),
                Some(1)
            );
            fs.gate.add_permits(1);
            // Do not poll the waiter. The completed JoinHandle owns the bytes.
            wait_remote_read_admission(&mgr, 1, 64, 64).await;
            drop(read);
            wait_remote_read_admission(&mgr, 1, 128, 64).await;
            assert_eq!(fs.completed.load(Ordering::SeqCst), 1);
            assert_eq!(fs.dropped.load(Ordering::SeqCst), 1);
            assert!(!mgr.contains_segment(ident));
        });
    }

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
    fn test_dynamic_capacity_controls_manifest_restore() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        let dir = tempfile::tempdir().unwrap();
        Manifest {
            main_queue_cap: 256,
        }
        .persist_to_path(dir.path())
        .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
                main_queue: QueueOptions {
                    paths: vec![dir.path().to_path_buf()],
                    cap: 1000,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(false)
            .build()
            .unwrap();

        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 1000));

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        let dir = tempfile::tempdir().unwrap();
        Manifest {
            main_queue_cap: 500,
        }
        .persist_to_path(dir.path())
        .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
                main_queue: QueueOptions {
                    paths: vec![dir.path().to_path_buf()],
                    cap: 1000,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .build()
            .unwrap();

        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (64, 500));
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
                    cap: 110,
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
    fn test_online_mem_cap_growth_grows_memory_admission_high_water() {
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

        let held = mgr
            .core
            .local_segment_memory_limiter
            .clone()
            .try_acquire_many_owned(200)
            .unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 200);
        assert_eq!(mgr.core.local_segment_memory_limiter.available_permits(), 0);

        let mgr_for_acquire = mgr.clone();
        let (pending_tx, pending_rx) = std::sync::mpsc::channel();
        let (permit_tx, permit_rx) = std::sync::mpsc::channel();
        let acquire_handle = mgr.runtime_handle().spawn(async move {
            let ident = FileSegmentIdent::new(42, 0, 100);
            let mut acquire = Box::pin(mgr_for_acquire.core.acquire_remote_read_memory(ident));
            assert!(acquire.as_mut().now_or_never().is_none());
            pending_tx.send(()).unwrap();
            let permit = acquire.await.unwrap();
            permit_tx.send(permit).unwrap();
        });
        pending_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        mgr.core.apply_queue_cap_limits_for_test(200, 1000).unwrap();
        let growth_permit = permit_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        mgr.runtime_handle().block_on(acquire_handle).unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 400);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            100
        );

        // Shrinking the queue leaves admission at its high-water mark because
        // permits may still be in use. The active queue trim enforces the live cap.
        mgr.core.apply_queue_cap_limits_for_test(80, 1000).unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 400);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            100
        );

        drop(held);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            300
        );
        drop(growth_permit);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            400
        );

        mgr.core.apply_queue_cap_limits_for_test(250, 1000).unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 500);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            500
        );
    }

    #[test]
    fn test_cap_sized_remote_reads_progress_with_full_small_queue() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        for file_id in 1..=2 {
            runtime
                .block_on(fs.create(
                    file_id,
                    Bytes::from(vec![file_id as u8; 200]),
                    Options::default().with_type(FileType::Sst),
                ))
                .unwrap();
        }
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 200,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 1000,
                },
            })
            .segment_size(1)
            .dfs_concurrency(2, 2)
            .dynamic_capacity(false)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();

        let cached_ident = FileSegmentIdent::new(3, 0, 200);
        let cached_permit = mgr
            .core
            .local_segment_memory_limiter
            .clone()
            .try_acquire_many_owned(200)
            .unwrap();
        mgr.core.segments.set_segment_data(
            cached_ident,
            FileSegmentData::in_memory(Bytes::from(vec![3; 200]), cached_permit),
        );
        mgr.core.fifo.read(cached_ident, false).unwrap();
        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 400);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            200
        );

        let mgr_for_first = mgr.clone();
        let mgr_for_second = mgr.clone();
        let reads = async move {
            let first = async move {
                let ident = FileSegmentIdent::new(1, 0, 200);
                let mut buf = [0; 200];
                let mut read_at = ReadAt::new(&mut buf, 0, false);
                mgr_for_first
                    .read_segment(ident, FileType::Sst, None, None, &mut read_at, None, true)
                    .await?;
                Ok::<_, Error>(buf)
            };
            let second = async move {
                let ident = FileSegmentIdent::new(2, 0, 200);
                let mut buf = [0; 200];
                let mut read_at = ReadAt::new(&mut buf, 0, false);
                mgr_for_second
                    .read_segment(ident, FileType::Sst, None, None, &mut read_at, None, true)
                    .await?;
                Ok::<_, Error>(buf)
            };
            tokio::try_join!(first, second)
        };
        let (first, second) = mgr
            .runtime_handle()
            .block_on(async move { tokio::time::timeout(Duration::from_secs(2), reads).await })
            .expect("cap-sized reads should not stall behind a full small queue")
            .unwrap();
        assert_eq!(first, [1; 200]);
        assert_eq!(second, [2; 200]);

        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            200
        );
    }

    #[test]
    fn test_mem_cap_growth_rejects_admission_overflow_atomically() {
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

        let err = mgr
            .core
            .update_cache_capacity_config(
                Some((Semaphore::MAX_PERMITS as u64).into()),
                Some(2000_u64.into()),
                None,
                None,
            )
            .unwrap_err();
        assert!(format!("{err:?}").contains("admission capacity is out of range"));
        let opts = &mgr.opts;
        assert_eq!(opts.mem_cap.load(), 100);
        assert_eq!(opts.main_queue_max_cap(0, 0, None).unwrap(), 1000);
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);
        assert_eq!(mgr.core.local_segment_memory_cap(), 200);
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            200
        );
    }

    #[test]
    fn test_remote_read_admitted_before_shrink_finishes_and_is_trimmed() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from(vec![1; 65]),
                Options::default().with_type(FileType::Sst),
            ))
            .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 128,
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
        let ident = FileSegmentIdent::new(1, 0, 65);

        let mgr_for_lock = mgr.clone();
        let loading_guard = mgr
            .runtime_handle()
            .block_on(async move { mgr_for_lock.core.loading_segments.get_locked(ident).await });
        let mgr_for_read = mgr.clone();
        let read_handle = mgr.runtime_handle().spawn(async move {
            let mut buf = [0; 65];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            mgr_for_read
                .read_segment(ident, FileType::Sst, None, None, &mut read_at, None, true)
                .await
                .unwrap();
            buf
        });

        let wait_deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            let strong_count = mgr
                .core
                .loading_segments
                .get(&ident)
                .map(|mutex| Arc::strong_count(mutex.value()))
                .unwrap_or(0);
            if strong_count >= 3 {
                break;
            }
            assert!(
                std::time::Instant::now() < wait_deadline,
                "remote read did not wait on the per-segment loading lock"
            );
            std::thread::sleep(Duration::from_millis(1));
        }

        mgr.core.apply_queue_cap_limits_for_test(64, 1000).unwrap();
        drop(loading_guard);
        let buf = mgr.runtime_handle().block_on(read_handle).unwrap();
        assert_eq!(buf, [1; 65]);

        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();

        assert!(mgr.core.segments.get_segment(ident).is_none());
        let mgr_for_get = mgr.clone();
        assert!(
            mgr.runtime_handle()
                .block_on(async move { mgr_for_get.core.fifo.get_item(ident).await })
                .unwrap()
                .is_none()
        );
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            256
        );
        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 65);
    }

    #[test]
    fn test_oversized_miss_after_shrink_is_uncached_and_handle_holds_admission() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime.block_on(async {
            for id in 1..=4 {
                fs.create(
                    id,
                    Bytes::from(vec![
                        id as u8;
                        if id == 3 {
                            8
                        } else if id == 4 {
                            1
                        } else {
                            4
                        }
                    ]),
                    Options::default().with_type(FileType::Sst),
                )
                .await
                .unwrap();
            }
        });
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 4,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 40,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .runtime_disk_cache_enabled(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        let test_mgr = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            let mgr = test_mgr;
            let mut buf = [0; 4];
            let old_handle = {
                let mut read = ReadAt::new(&mut buf, 0, true);
                mgr.read_segment(
                    FileSegmentIdent::new(1, 0, 4),
                    FileType::Sst,
                    None,
                    None,
                    &mut read,
                    None,
                    true,
                )
                .await
                .unwrap();
                read.segment_handle.take().unwrap().into_inner()
            };
            assert_eq!(buf, [1; 4]);

            mgr.update_memory_cache_capacity(1_u64.into()).unwrap();
            mgr.flush_tasks(Duration::from_secs(2)).await.unwrap();
            assert_eq!(mgr.local_segment_memory_limiter.available_permits(), 4);
            assert_eq!(old_handle.read(0, 4).unwrap().as_ref(), &[1; 4]);

            let ident = FileSegmentIdent::new(2, 0, 4);
            let handle = {
                let mut read = ReadAt::new(&mut buf, 0, true);
                tokio::time::timeout(
                    Duration::from_secs(2),
                    mgr.read_segment(ident, FileType::Sst, None, None, &mut read, None, true),
                )
                .await
                .unwrap()
                .unwrap();
                read.segment_handle.take().unwrap().into_inner()
            };
            assert_eq!(buf, [2; 4]);
            assert!(!mgr.is_segment_cached(ident));
            assert!(mgr.fifo.get_item(ident).await.unwrap().is_none());
            assert_eq!(mgr.local_segment_memory_limiter.available_permits(), 0);

            // A slice outlives both the returned file and the cache entry.
            let slice = handle.read(0, 4).unwrap().slice(1..3);
            drop(handle);
            drop(old_handle);
            assert_eq!(mgr.local_segment_memory_limiter.available_permits(), 4);
            assert_eq!(slice.as_ref(), &[2; 2]);
            drop(slice);
            assert_eq!(mgr.local_segment_memory_limiter.available_permits(), 8);

            // Even an item using the entire read budget progresses when the
            // small queue is full: FIFO releases retained cache memory first.
            let mut tiny = [0; 1];
            mgr.read_segment(
                FileSegmentIdent::new(4, 0, 1),
                FileType::Sst,
                None,
                None,
                &mut ReadAt::new(&mut tiny, 0, false),
                None,
                true,
            )
            .await
            .unwrap();
            mgr.flush_tasks(Duration::from_secs(2)).await.unwrap();
            assert_eq!(mgr.local_segment_memory_limiter.available_permits(), 7);
            let mut large = [0; 8];
            tokio::time::timeout(
                Duration::from_secs(2),
                mgr.read_segment(
                    FileSegmentIdent::new(3, 0, 8),
                    FileType::Sst,
                    None,
                    None,
                    &mut ReadAt::new(&mut large, 0, false),
                    None,
                    true,
                ),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(large, [3; 8]);
            assert_eq!(mgr.local_segment_memory_limiter.available_permits(), 8);

            let mut read = ReadAt::new(&mut [], 0, false);
            let err = mgr
                .read_segment(
                    FileSegmentIdent::new(3, 0, 9),
                    FileType::Sst,
                    None,
                    None,
                    &mut read,
                    None,
                    true,
                )
                .await
                .unwrap_err();
            assert!(err.to_string().contains("memory admission cap"));
        });
    }

    #[test]
    fn test_disk_cache_shutdown_cancels_waiting_saves_and_observes_active_io_deadline() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let fs = Arc::new(InMemFs::new());
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 4,
                },
                main_queue: QueueOptions {
                    paths: vec![dir.path().to_path_buf()],
                    cap: 40,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .local_write_max_throughput(ReadableSize(1))
            .runtime_disk_cache_enabled(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        let ident = FileSegmentIdent::new(1, 0, 4);
        let permit = mgr
            .local_segment_memory_limiter
            .clone()
            .try_acquire_many_owned(4)
            .unwrap();
        mgr.segments.set_segment_data(
            ident,
            FileSegmentData::in_memory(Bytes::from_static(b"data"), permit),
        );
        mgr.fifo.read(ident, true).unwrap();
        let test_mgr = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            tokio::time::timeout(Duration::from_secs(2), async {
                while test_mgr.io_limiter.local_write_total_bytes_consumed() == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(test_mgr.shutdown_disk_cache(Duration::from_secs(2)).await);
            test_mgr.flush_tasks(Duration::from_secs(2)).await.unwrap();
            assert_eq!(test_mgr.io_limiter.local_write_total_bytes_consumed(), 0);
            assert_eq!(test_mgr.local_segment_memory_limiter.available_permits(), 8);
            assert_eq!(
                std::fs::read_dir(&test_mgr.main_store_paths()[0])
                    .unwrap()
                    .count(),
                0
            );
            test_mgr.set_disk_cache_enabled(true).unwrap_err();
        });

        // Actual blocking IO cannot be aborted. Its slot remains owned after
        // the join deadline and returns only when the physical operation ends.
        let slot = mgr
            .disk_cache
            .save_slots
            .clone()
            .try_acquire_owned()
            .unwrap();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let active = mgr.runtime_handle().spawn_blocking(move || {
            release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            drop(slot);
        });
        let test_mgr = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            assert!(
                !test_mgr
                    .shutdown_disk_cache(Duration::from_millis(10))
                    .await
            );
            assert_eq!(test_mgr.disk_cache.save_slots.available_permits(), 1);
            release_tx.send(()).unwrap();
            active.await.unwrap();
            assert!(test_mgr.shutdown_disk_cache(Duration::from_secs(2)).await);
        });
    }

    #[test]
    fn test_remote_item_admission_rolls_back_when_fifo_stopped() {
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
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .build()
            .unwrap();
        let mut mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        let ident = FileSegmentIdent::new(1, 0, 10);
        let memory_permit = mgr
            .core
            .local_segment_memory_limiter
            .clone()
            .try_acquire_many_owned(10)
            .unwrap();
        Arc::get_mut(&mut mgr.core).unwrap().fifo.stop();

        let err = mgr
            .core
            .admit_remote_segment(
                ident,
                Arc::new(InMemSegmentData::new(
                    Bytes::from(vec![1; 10]),
                    memory_permit,
                )),
            )
            .unwrap_err();
        assert!(format!("{err:?}").contains("send failed"));
        assert!(mgr.core.segments.get_segment(ident).is_none());
        assert_eq!(
            mgr.core.local_segment_memory_limiter.available_permits(),
            200
        );
    }

    #[test]
    fn test_init_tracks_main_item_larger_than_small_cap() {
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
                    cap: 64,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(false)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.into()).unwrap();
        let ident = FileSegmentIdent::new(1, 0, 65);
        let filename = ident.local_filename();
        mgr.core
            .main_store
            .save(ident.file_id, &filename, Bytes::from(vec![7; 65]))
            .unwrap();
        mgr.core.init_segments(vec![filename]).unwrap();
        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();

        assert!(matches!(
            mgr.core.segments.get_segment(ident),
            Some(FileSegmentData::InStore)
        ));
        let mgr_for_get = mgr.clone();
        assert_eq!(
            mgr.runtime_handle()
                .block_on(async move { mgr_for_get.core.fifo.get_item(ident).await })
                .unwrap()
                .unwrap()
                .pos,
            QueueItemPos::Main
        );

        let mgr_for_read = mgr.clone();
        let buf = mgr.runtime_handle().block_on(async move {
            let mut buf = [0; 65];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            mgr_for_read
                .read_segment(ident, FileType::Sst, None, None, &mut read_at, None, true)
                .await
                .unwrap();
            buf
        });
        assert_eq!(buf, [7; 65]);
    }

    #[test]
    fn test_worker_memory_capacity_resize_preserves_disk_mode_and_pinned_reads() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        runtime
            .block_on(fs.create(
                1,
                Bytes::from_static(b"abcd"),
                Options::default().with_type(FileType::Sst),
            ))
            .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 2,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(false)
            .runtime_disk_cache_enabled(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, fs, None, runtime.handle().clone().into()).unwrap();

        // Grow admission before serving reads that exceed the old queue cap.
        let permit = mgr
            .core
            .local_segment_memory_limiter
            .clone()
            .try_acquire_many_owned(4)
            .unwrap();
        mgr.update_memory_cache_capacity(4_u64.into()).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (4, 100));
        assert_eq!(mgr.core.local_segment_memory_limiter.available_permits(), 4);
        drop(permit);
        assert!(mgr.disk_cache_status().enabled);
        mgr.set_disk_cache_enabled(false).unwrap();
        runtime
            .block_on(mgr.flush_tasks(Duration::from_secs(5)))
            .unwrap();
        let mode = mgr.disk_cache_status();

        // A repeated reload must not add permits or toggle the disk mode.
        mgr.update_memory_cache_capacity(4_u64.into()).unwrap();
        assert_eq!(mgr.core.local_segment_memory_limiter.available_permits(), 8);
        let ident = FileSegmentIdent::new(1, 0, 4);
        let handle = runtime
            .block_on(mgr.get_segment_handle(ident, FileType::Sst, None, false))
            .unwrap();
        runtime
            .block_on(mgr.flush_tasks(Duration::from_secs(5)))
            .unwrap();
        assert_eq!(mgr.core.segments.memory_size(), 4);
        let pinned_data = mgr.core.segments.get_segment(ident).unwrap();

        // Shrink evicts cached bytes without invalidating an active reader.
        mgr.update_memory_cache_capacity(1_u64.into()).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (1, 100));
        runtime
            .block_on(mgr.flush_tasks(Duration::from_secs(5)))
            .unwrap();
        assert_eq!(mgr.core.segments.memory_size(), 0);
        assert_eq!(mgr.core.local_segment_memory_cap(), 8);
        assert_eq!(mgr.core.local_segment_memory_limiter.available_permits(), 4);
        assert_eq!(mgr.disk_cache_status(), mode);
        let file = handle.into_inner();
        let mut bytes = [0; 4];
        file.read_at(&mut bytes, 0).unwrap();
        assert_eq!(&bytes, b"abcd");
        drop(file);
        drop(pinned_data);
        assert_eq!(mgr.core.local_segment_memory_limiter.available_permits(), 8);

        // An already-published desired value still needs to reach the queue.
        mgr.update_cache_capacity(3_u64.into(), 100_u64.into())
            .unwrap();
        mgr.update_memory_cache_capacity(3_u64.into()).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (3, 100));
    }

    #[test]
    fn test_worker_memory_capacity_rejects_invalid_updates_without_mutation() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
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
            .runtime_disk_cache_enabled(true)
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        for cap in [0, u64::MAX, Semaphore::MAX_PERMITS as u64] {
            assert!(mgr.update_memory_cache_capacity(cap.into()).is_err());
            assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
            assert_eq!(mgr.opts.mem_cap.load(), 100);
            assert_eq!(mgr.core.local_segment_memory_cap(), 200);
            assert_eq!(
                mgr.core.local_segment_memory_limiter.available_permits(),
                200
            );
            assert!(mgr.disk_cache_status().enabled);
        }
    }

    #[test]
    fn test_cache_capacity_updates_apply_only_on_data_size_report() {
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

        assert!(mgr.update_memory_cache_capacity(120_u64.into()).is_err());
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 64);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 256);

        mgr.core.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);

        mgr.update_cache_capacity(120_u64.into(), 400_u64.into())
            .unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);
        assert_eq!(mgr.core.local_segment_memory_cap(), 200);

        // A later desired config replaces the unapplied update. Neither the
        // live caps nor memory admission change before the next report.
        mgr.update_cache_capacity(80_u64.into(), 400_u64.into())
            .unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);
        assert_eq!(mgr.core.local_segment_memory_cap(), 200);

        mgr.core.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 80);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 400);

        mgr.update_cache_capacity(20_u64.into(), 100_u64.into())
            .unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 80);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 400);

        mgr.core.notify_total_data_size(100, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 20);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 100);
    }

    #[test]
    fn test_fixed_capacity_manager_changes_only_after_data_size_report() {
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

        assert!(mgr.update_memory_cache_capacity(30_u64.into()).is_err());
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);

        mgr.update_cache_capacity(30_u64.into(), 300_u64.into())
            .unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);

        mgr.update_cache_capacity(60_u64.into(), 600_u64.into())
            .unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 100);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 1000);

        // Fixed-capacity mode ignores the reported IA data size and applies
        // the latest configured memory and disk capacities.
        mgr.core.notify_total_data_size(10 * GIB, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 60);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 600);

        mgr.update_cache_capacity_config(None, None, Some(0.0), None)
            .unwrap();
        mgr.core.notify_total_data_size(0, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 60);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 600);
    }

    fn capacity_options(mgr: &IaManager) -> (i64, AbsoluteOrPercentSize, f64, ReadableSize) {
        (
            mgr.opts.mem_cap.load(),
            mgr.opts.disk_cap.load(),
            mgr.opts.cache_cap_to_total_data_size_ratio.load(),
            mgr.opts.cache_capacity_shrink_step.load(),
        )
    }

    fn new_disk_capacity_test_manager(
        disk_cap: AbsoluteOrPercentSize,
        dynamic_capacity: bool,
    ) -> (tempfile::TempDir, IaManager) {
        let dir = tempfile::tempdir().unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryAndDiskCap(
                100_u64.into(),
                vec![dir.path().to_path_buf()],
                disk_cap,
            ))
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(dynamic_capacity)
            .cache_cap_to_total_data_size_ratio(1.0)
            .cache_capacity_shrink_step(ReadableSize(400))
            .build()
            .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        let sync = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            sync.fifo.flush_tasks().await.unwrap();
        });
        (dir, mgr)
    }

    #[test]
    fn test_manager_resolves_raw_percentage_capacity_and_creates_paths() {
        let disk_cap = AbsoluteOrPercentSize::Percent(50.0);
        let dir = tempfile::tempdir().unwrap();
        let segment_path = dir.path().join("missing/segments");
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryAndDiskCap(
                100_u64.into(),
                vec![segment_path.clone()],
                disk_cap,
            ))
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .build()
            .unwrap();
        assert_eq!(options.mem_cap.load(), 100);
        assert_eq!(options.disk_cap.load(), disk_cap);
        assert_eq!(options.main_store_paths, vec![segment_path.clone()]);
        assert!(!segment_path.exists());

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        assert!(segment_path.is_dir());
        assert_eq!(mgr.opts.disk_cap.load(), disk_cap);
        let (small, main) = mgr.cache_queue_capacities();
        assert_eq!(small, 64);
        assert!(main <= 256);
        std::fs::remove_dir_all(dir.path()).unwrap();
        mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(25.0))
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (small, main));
    }

    #[test]
    fn test_percentage_disk_capacity_uses_each_sample_and_shrinks_in_steps() {
        for dynamic in [false, true] {
            let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), dynamic);
            mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(50.0))
                .unwrap();
            mgr.notify_total_data_size(100 * GIB, 2000, 2000).unwrap();
            assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
            mgr.notify_total_data_size(100 * GIB, 4000, 4000).unwrap();
            assert_eq!(mgr.cache_queue_capacities(), (100, 2000));
            for expected in [1600, 1200, 1000] {
                mgr.notify_total_data_size(100 * GIB, 2000, 2000).unwrap();
                assert_eq!(mgr.cache_queue_capacities(), (100, expected));
            }
        }
    }

    #[test]
    fn test_percentage_disk_budget_excludes_cache_and_tracks_other_usage() {
        for dynamic in [false, true] {
            let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), dynamic);
            let ident = FileSegmentIdent::new(1, 0, 200);
            mgr.segments
                .set_segment_data(ident, FileSegmentData::InStore);
            mgr.fifo.read(ident, true).unwrap();
            let sync = mgr.clone();
            mgr.runtime_handle().block_on(async move {
                sync.flush_tasks(Duration::from_secs(5)).await.unwrap();
            });
            // 200 cache + 400 other bytes on a 2000-byte disk, target 80%.
            mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(80.0))
                .unwrap();
            // Before restoration, use the raw percentage limit.
            assert_eq!(mgr.opts.main_queue_max_cap(2000, 1400, None).unwrap(), 1600);
            mgr.notify_total_data_size(100 * GIB, 2000, 1400).unwrap();
            assert_eq!(
                mgr.cache_queue_capacities(),
                (100, if dynamic { 1200 } else { 1600 })
            );

            // Cache growth alone must not change the budget for cache.
            let other_ident = FileSegmentIdent::new(2, 0, 200);
            mgr.segments
                .set_segment_data(other_ident, FileSegmentData::InStore);
            mgr.fifo.read(other_ident, true).unwrap();
            let sync = mgr.clone();
            mgr.runtime_handle().block_on(async move {
                sync.flush_tasks(Duration::from_secs(5)).await.unwrap();
            });
            mgr.notify_total_data_size(100 * GIB, 2000, 1200).unwrap();
            assert_eq!(
                mgr.cache_queue_capacities(),
                (100, if dynamic { 1200 } else { 1600 })
            );

            // Other files grow to 1000 bytes; shrink by at most 400 per report.
            for expected in if dynamic { [800, 600] } else { [1600, 1600] } {
                mgr.notify_total_data_size(100 * GIB, 2000, 600).unwrap();
                assert_eq!(mgr.cache_queue_capacities(), (100, expected));
            }
            // Absolute caps continue to limit IA bytes independently.
            mgr.update_cache_capacity(100_u64.into(), 1000_u64.into())
                .unwrap();
            for _ in 0..2 {
                mgr.notify_total_data_size(100 * GIB, 2000, 600).unwrap();
            }
            assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
        }
    }

    #[test]
    fn test_zero_disk_budget_preserves_remote_reads_and_recovers() {
        let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), true);
        mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(80.0))
            .unwrap();
        for _ in 0..3 {
            mgr.notify_total_data_size(100 * GIB, 2000, 0).unwrap();
        }
        assert_eq!(mgr.cache_queue_capacities(), (64, 0));
        let reader = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            reader
                .fs
                .create(
                    1,
                    Bytes::from_static(b"a"),
                    Options::default().with_type(FileType::Sst),
                )
                .await
                .unwrap();
            let mut buf = [0];
            let mut read_at = ReadAt::new(&mut buf, 0, false);
            reader
                .read_segment(
                    FileSegmentIdent::new(1, 0, 1),
                    FileType::Sst,
                    None,
                    None,
                    &mut read_at,
                    None,
                    true,
                )
                .await
                .unwrap();
            assert_eq!(&buf, b"a");
            reader.flush_tasks(Duration::from_secs(5)).await.unwrap();
        });
        mgr.notify_total_data_size(100 * GIB, 2000, 2000).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 1600));
    }

    #[test]
    fn test_absolute_disk_capacity_ignores_filesystem_usage() {
        let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), false);
        mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(50.0))
            .unwrap();
        mgr.update_cache_capacity(100_u64.into(), 1000_u64.into())
            .unwrap();
        mgr.notify_total_data_size(100 * GIB, 4000, 0).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
    }

    #[test]
    fn test_online_percentage_update_needs_no_disk_sample_or_io() {
        let (dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), false);
        std::fs::remove_dir_all(dir.path()).unwrap();
        mgr.update_cache_capacity(200_u64.into(), AbsoluteOrPercentSize::Percent(50.0))
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
        // Only a successful report applies the published configuration.
        mgr.notify_total_data_size(100 * GIB, 4000, 4000).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (200, 2000));
        let before = capacity_options(&mgr);
        mgr.update_cache_capacity_config(Some(300_u64.into()), None, None, None)
            .unwrap();
        assert_eq!(capacity_options(&mgr), (300, before.1, before.2, before.3));
        assert_eq!(mgr.cache_queue_capacities(), (200, 2000));
    }

    #[test]
    fn test_invalid_disk_samples_and_online_updates_preserve_config_and_caps() {
        let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), false);
        mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(50.0))
            .unwrap();
        let before = capacity_options(&mgr);
        for (total, available) in [(0, 0), (u64::MAX, u64::MAX), (2000, 2001)] {
            mgr.notify_total_data_size(100 * GIB, total, available)
                .unwrap_err();
            assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
            assert_eq!(capacity_options(&mgr), before);
        }
        for disk_cap in [
            0_u64.into(),
            u64::MAX.into(),
            AbsoluteOrPercentSize::Percent(0.0),
            AbsoluteOrPercentSize::Percent(-1.0),
            AbsoluteOrPercentSize::Percent(f64::NAN),
            AbsoluteOrPercentSize::Percent(f64::INFINITY),
        ] {
            mgr.update_cache_capacity_config(
                Some(200_u64.into()),
                Some(disk_cap),
                Some(0.5),
                Some(ReadableSize(800)),
            )
            .unwrap_err();
            assert_eq!(capacity_options(&mgr), before);
        }
        mgr.update_cache_capacity_config(Some(u64::MAX.into()), Some(500_u64.into()), None, None)
            .unwrap_err();
        assert_eq!(capacity_options(&mgr), before);
        mgr.update_cache_capacity_config(None, Some(500_u64.into()), Some(f64::NAN), None)
            .unwrap_err();
        assert_eq!(capacity_options(&mgr), before);
        mgr.update_cache_capacity_config(None, Some(500_u64.into()), None, Some(ReadableSize(0)))
            .unwrap_err();
        assert_eq!(capacity_options(&mgr), before);
        assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
    }

    #[test]
    fn test_disk_manager_preserves_zero_memory_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryAndDiskCap(
                0_u64.into(),
                vec![dir.path().join("segments")],
                1000_u64.into(),
            ))
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(false)
            .build()
            .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (0, 1000));
        mgr.update_cache_capacity_config(
            None,
            Some(AbsoluteOrPercentSize::Percent(50.0)),
            None,
            None,
        )
        .unwrap();
        mgr.notify_total_data_size(100 * GIB, 4000, 4000).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (0, 2000));
    }

    #[test]
    fn test_manual_and_memory_only_managers_ignore_disk_samples() {
        let dir = tempfile::tempdir().unwrap();
        for (capacity, expected_caps) in [
            (
                IaCapacity::Manual {
                    small_queue: QueueOptions {
                        paths: vec![],
                        cap: 100,
                    },
                    main_queue: QueueOptions {
                        paths: vec![dir.path().to_path_buf()],
                        cap: 1000,
                    },
                },
                (100, 1000),
            ),
            (IaCapacity::MemoryCap(1000_u64.into()), (100, 900)),
            (IaCapacity::MemoryCap(0_u64.into()), (0, 0)),
        ] {
            let options = IaManagerOptionsBuilder::default()
                .capacity(capacity)
                .segment_size(1)
                .dfs_concurrency(1, 1)
                .dynamic_capacity(false)
                .build()
                .unwrap();
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let mgr =
                IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
            assert_eq!(mgr.cache_queue_capacities(), expected_caps);
            if dir.path().exists() {
                std::fs::remove_dir_all(dir.path()).unwrap();
            }
            let before = capacity_options(&mgr);
            mgr.notify_total_data_size(100 * GIB, 4000, 0).unwrap();
            assert_eq!(mgr.cache_queue_capacities(), expected_caps);
            assert_eq!(capacity_options(&mgr), before);
        }
    }

    #[test]
    fn test_concurrent_capacity_reports_and_online_updates_preserve_all_fields() {
        let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), false);
        let barrier = Arc::new(std::sync::Barrier::new(4));
        let threads: Vec<_> = (0..4)
            .map(|writer| {
                let mgr = mgr.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    for round in 1..=100_u64 {
                        match writer {
                            0 => mgr
                                .update_cache_capacity_config(
                                    Some((100 + round).into()),
                                    None,
                                    None,
                                    None,
                                )
                                .unwrap(),
                            1 => mgr
                                .update_cache_capacity_config(
                                    None,
                                    None,
                                    Some(round as f64 / 200.0),
                                    Some(ReadableSize(400 + round)),
                                )
                                .unwrap(),
                            2 => mgr
                                .update_cache_capacity_config(
                                    None,
                                    Some(AbsoluteOrPercentSize::Percent(round as f64)),
                                    None,
                                    None,
                                )
                                .unwrap(),
                            _ => mgr
                                .notify_total_data_size(100 * GIB, 2000 + round, 2000 + round)
                                .unwrap(),
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let opts = &mgr.opts;
        assert_eq!(opts.mem_cap.load(), 200);
        assert_eq!(opts.cache_cap_to_total_data_size_ratio.load(), 0.5);
        assert_eq!(opts.cache_capacity_shrink_step.load(), ReadableSize(500));
        assert_eq!(opts.disk_cap.load(), AbsoluteOrPercentSize::Percent(100.0));
        mgr.notify_total_data_size(100 * GIB, 2100, 2100).unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (200, 2100));
    }

    fn new_cache_capacity_test_manager() -> IaManager {
        const MIB: u64 = tikv_util::config::MIB;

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
                    cap: 100 * MIB as i64,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 10 * GIB as i64,
                },
            })
            .segment_size(MIB as i64)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .cache_cap_to_total_data_size_ratio(1.0)
            .cache_capacity_shrink_step(ReadableSize::gb(10))
            .build()
            .unwrap();
        IaManager::new(options, fs, None, runtime.into()).unwrap()
    }

    #[test]
    fn test_new_rejects_invalid_cache_capacity_ratio() {
        for invalid_ratio in [-0.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let options = IaManagerOptionsBuilder::default().build().unwrap();
            options
                .cache_cap_to_total_data_size_ratio
                .store(invalid_ratio);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            let result = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into());
            let err = match result {
                Ok(_) => panic!("invalid ratio {} should be rejected", invalid_ratio),
                Err(err) => err,
            };
            assert!(
                err.to_string()
                    .contains("cache-cap-to-total-data-size-ratio"),
                "unexpected error for {}: {}",
                invalid_ratio,
                err
            );
        }
    }

    #[test]
    fn test_cache_capacity_ratio_applies_on_data_size_notification() {
        const MIB: u64 = tikv_util::config::MIB;

        let mgr = new_cache_capacity_test_manager();
        mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();

        // Ratio updates publish desired state without changing live caps.
        mgr.update_cache_capacity_config(None, None, Some(0.5), None)
            .unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            100 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            10 * GIB as i64
        );

        mgr.notify_total_data_size(4 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            64 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            2 * GIB as i64
        );

        // Ratio changes wait for the next size notification.
        mgr.update_cache_capacity_config(None, None, Some(0.1), None)
            .unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            64 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            2 * GIB as i64
        );
        mgr.notify_total_data_size(4 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            64 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            256 * MIB as i64
        );

        mgr.update_cache_capacity_config(None, None, Some(0.75), None)
            .unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            64 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            256 * MIB as i64
        );
        mgr.notify_total_data_size(4 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            64 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            3 * GIB as i64
        );

        assert!(
            mgr.update_cache_capacity_config(None, None, Some(f64::NAN), None)
                .is_err()
        );
        mgr.notify_total_data_size(2 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            64 * MIB as i64
        );
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), GIB as i64);

        // A non-GiB max cap remains the hard ceiling after quantization.
        let non_gib_max_cap = GIB as i64 - 1;
        mgr.core
            .apply_queue_cap_limits_for_test(80 * MIB as i64, non_gib_max_cap)
            .unwrap();
        assert_eq!(
            mgr.core.small_queue_cap.load(Ordering::Relaxed),
            80 * MIB as i64
        );
        assert_eq!(
            mgr.core.main_queue_cap.load(Ordering::Relaxed),
            non_gib_max_cap
        );
    }

    fn new_cache_capacity_shrink_test_manager() -> IaManager {
        const MIB: u64 = tikv_util::config::MIB;

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 5 * GIB as i64,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 20 * GIB as i64,
                },
            })
            .segment_size(MIB as i64)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .cache_cap_to_total_data_size_ratio(1.0)
            .cache_capacity_shrink_step(ReadableSize::gb(4))
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        mgr.update_cache_capacity_config(None, None, Some(0.0), None)
            .unwrap();
        mgr
    }

    #[test]
    fn test_cache_capacity_shrink_converges_to_latest_target_and_grows_immediately() {
        const MIB: u64 = tikv_util::config::MIB;

        let mgr = new_cache_capacity_shrink_test_manager();

        mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (4 * GIB as i64, 16 * GIB as i64)
        );

        // Replace the target while a shrink is in progress. The next report
        // moves toward the latest target, not the superseded one.
        mgr.update_cache_capacity_config(None, None, Some(0.5), None)
            .unwrap();
        mgr.notify_total_data_size(20 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (3 * GIB as i64, 12 * GIB as i64)
        );
        mgr.notify_total_data_size(20 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (5 * GIB as i64 / 2, 10 * GIB as i64)
        );

        // Growth is not rate limited, even when the previous shrink has only
        // just converged.
        mgr.update_cache_capacity_config(None, None, Some(1.0), None)
            .unwrap();
        mgr.notify_total_data_size(20 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (5 * GIB as i64, 20 * GIB as i64)
        );

        mgr.update_cache_capacity_config(None, None, Some(0.0), None)
            .unwrap();
        for expected_main_gib in [16, 12, 8, 4] {
            mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();
            assert_eq!(
                mgr.cache_queue_capacities(),
                (
                    expected_main_gib * GIB as i64 / 4,
                    expected_main_gib * GIB as i64,
                )
            );
        }
        mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (64 * MIB as i64, 256 * MIB as i64)
        );
        mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (64 * MIB as i64, 256 * MIB as i64)
        );
    }

    #[test]
    fn test_periodic_reconciliation_bounds_trim_to_shrink_step() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 100,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 300,
                },
            })
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .cache_cap_to_total_data_size_ratio(1.0)
            .cache_capacity_shrink_step(ReadableSize(4))
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        mgr.notify_total_data_size(100 * GIB, 0, 0).unwrap();
        mgr.update_cache_capacity_config(None, None, Some(0.0), None)
            .unwrap();
        let idents: Vec<_> = (0..300)
            .map(|offset| FileSegmentIdent::new(1, offset, offset + 1))
            .collect();
        for &ident in &idents {
            insert_cached_segment(&mgr, ident, true);
        }
        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(queue_item_counts(&mgr, &idents), (0, 300));

        mgr.notify_total_data_size(0, 0, 0).unwrap();
        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (98, 296));
        assert_eq!(queue_item_counts(&mgr, &idents), (0, 296));

        mgr.notify_total_data_size(0, 0, 0).unwrap();
        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (96, 292));
        assert_eq!(queue_item_counts(&mgr, &idents), (0, 292));
    }

    #[test]
    fn test_desired_main_queue_cap_uses_gib_granularity() {
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(3 * GIB, 0.5),
            GIB as i64
        );
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(4 * GIB, 0.5),
            2 * GIB as i64
        );
        assert_eq!(IaManagerCore::desired_main_queue_cap(GIB - 1, 1.0), 0);
        assert_eq!(IaManagerCore::desired_main_queue_cap(u64::MAX, 0.0), 0);
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(GIB, 0.999_999_999_999_999_6),
            0
        );
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(GIB, 1.000_000_000_000_000_4),
            GIB as i64
        );
        assert_eq!(IaManagerCore::desired_main_queue_cap(u64::MAX, -0.0), 0);
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(u64::MAX, f64::MIN_POSITIVE),
            0
        );
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(90 * GIB, 0.7),
            63 * GIB as i64
        );
        assert_eq!(
            IaManagerCore::desired_main_queue_cap(u64::MAX, f64::MAX),
            i64::MAX / CACHE_CAPACITY_GRANULARITY * CACHE_CAPACITY_GRANULARITY
        );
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

        mgr.core.apply_queue_cap_limits_for_test(2, 2).unwrap();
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

        let opts = &mgr.opts;
        assert_eq!(opts.mem_cap.load(), 63);
        assert_eq!(opts.main_queue_max_cap(0, 0, None).unwrap(), 1000);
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
