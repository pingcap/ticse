// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashMap,
    convert::TryFrom,
    io::{Read, Write},
    ops,
    ops::Deref,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};

use bytes::{Buf, BufMut, Bytes};
use crossbeam::atomic::AtomicCell;
use dashmap::DashMap;
use prometheus::{IntCounterVec, core::Collector};
use tikv_util::{
    codec::number::{I64_SIZE, U8_SIZE, U32_SIZE, U64_SIZE},
    config::{AbsoluteOrPercentSize, GIB, ReadableSize},
    deadline::Deadline,
    memory::{MemoryLimiter, MemoryLimiterGuard},
    sys::disk,
    time::Instant,
    worker_pool::{WorkerPool, WorkerPoolHandle},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracker::with_tls_tracker;

pub use super::memory::{PrefetchReservation, PrefetchedSegment};
use crate::{
    dfs,
    dfs::{Dfs, FileType},
    ia::{
        flow_control::IaIoRateLimiter,
        memory::{SegmentMemoryBudget, SegmentReadReservation},
        queue::{ReconciledKeyspaceQueues, S3FifoHandle, SHARED_MAIN_QUEUE},
        transition::TransitionLimiter,
        types::{
            FileSegmentData, FileSegmentIdent, FileSegmentPosition, GuardMap, LocalSegmentMap,
            SegmentHandle, TableMetaInfo,
        },
        util::{LocalStore, new_local_store},
    },
    metrics::{
        ENGINE_IA_MAIN_QUEUE_CAPACITY, ENGINE_IA_MAIN_QUEUE_DISK_PRESSURE_RATIO,
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_CAPACITY,
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_WAIT_DURATION, ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT,
        ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS, ENGINE_IA_REMOTE_READ_SEGMENT_DURATION_HISTOGRAM,
        ENGINE_IA_SMALL_QUEUE_CAPACITY,
    },
    stats::{IaFileSizes, StoreUsageStats},
    table::{Error, Result, file::FdCache},
    try_some,
};

enum RemoteSegmentReservation {
    Disk(OwnedSemaphorePermit),
    Memory(SegmentReadReservation),
}

const MANIFEST_PERSIST_INTERVAL: Duration = Duration::from_secs(60);
const CACHE_CAPACITY_GRANULARITY: i64 = GIB as i64;
// Normalize the decimal config value before integer arithmetic. Fifteen
// decimal places preserve meaningful f64 precision while preventing values
// such as 0.7 from landing one byte below an exact GiB boundary. Truncation
// keeps the normalization from intentionally increasing the configured ratio.
const CACHE_CAPACITY_RATIO_SCALE: u128 = 1_000_000_000_000_000;

pub(crate) const SMALL_QUEUE_MIN_SEGMENT_COUNT: i64 = 64;
pub(crate) const MAIN_QUEUE_MIN_SEGMENT_COUNT: i64 = 256;
const REMOTE_READ_MEMORY_BUFFER_SEGMENT_FACTOR: i64 = 2;

/// Return the dynamic small-queue capacity floor for the given segment size.
#[inline]
pub(crate) fn small_queue_capacity_floor(segment_size: i64) -> i64 {
    segment_size * SMALL_QUEUE_MIN_SEGMENT_COUNT
}

/// Validate an IA cache ratio: it must be finite and non-negative.
pub fn validate_cache_capacity_ratio(ratio: f64) -> Result<()> {
    if !ratio.is_finite() || ratio < 0.0 {
        return Err(Error::IaMgr(format!(
            "ia.cache-cap-to-total-data-size-ratio must be finite and non-negative, got {ratio}"
        )));
    }
    Ok(())
}

/// Validate the total-disk usage watermark for dynamic IA cache: must be
/// finite and in `(0.0, 1.0]`.
pub fn validate_max_disk_usage(max_disk_usage: f64) -> Result<()> {
    if !max_disk_usage.is_finite() || max_disk_usage <= 0.0 || max_disk_usage > 1.0 {
        return Err(Error::IaMgr(format!(
            "ia.max-disk-usage must be finite and in (0.0, 1.0], got {max_disk_usage}"
        )));
    }
    Ok(())
}

const DISK_PRESSURE_WARN_RATIO: f64 = 0.5;
const DISK_PRESSURE_LOG_INTERVAL: Duration = Duration::from_secs(10 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum DiskPressureLevel {
    Normal,
    Squeezed,
    Starved,
}

#[derive(Debug)]
struct DiskPressureLogState {
    level: DiskPressureLevel,
    last_warn_sec: Option<i64>,
}

impl Default for DiskPressureLogState {
    fn default() -> Self {
        Self {
            level: DiskPressureLevel::Normal,
            last_warn_sec: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DiskBudgetConfig {
    pub disk_cap: AbsoluteOrPercentSize,
    pub max_disk_usage: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiskPressureLogAction {
    None,
    Warn,
    Info,
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct DiskBudget {
    disk_cap: AbsoluteOrPercentSize,
    max_disk_usage: f64,
    cache_limit: i64,
    effective_max_cap: i64,
    disk_limit: Option<u64>,
    non_cache_used: Option<u64>,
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
            wait_for_memory: true,
            segment_handle: None,
            prefetch_reservation: None,
            prefetched_segment: None,
        }
    }

    pub(crate) fn start_off(&self) -> u64 {
        self.offset
    }

    pub(crate) fn end_off(&self) -> Result<u64> {
        self.offset
            .checked_add(self.buf.len() as u64)
            .ok_or(Error::InvalidFileSize)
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
        if self.need_segment_handle {
            let data = match memory_budget {
                Some(budget) => budget.retain(ident, seg_data),
                None => seg_data.clone(),
            };
            let handle = SegmentHandle::from_bytes(ident.file_id, data);
            self.set_handle(handle);
        }
        if !self.buf.is_empty() {
            // read_segment validates the requested range and checks the full
            // segment length before admitting downloaded bytes to the cache.
            let offset = (self.offset - ident.start_off) as usize;
            self.buf
                .copy_from_slice(&seg_data[offset..offset + self.buf.len()]);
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
    /// Keyspace label of the hit and miss counters; `None` without keyspace
    /// isolation.
    keyspace_id: Option<u32>,
    start_time: Instant,
    cache_hit: Option<bool>,
}

impl ReadSegmentStatsCollector {
    fn new(ident: FileSegmentIdent, keyspace_id: Option<u32>) -> Self {
        Self {
            ident,
            keyspace_id,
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
        let keyspace_label = self
            .keyspace_id
            .map_or_else(String::new, |id| id.to_string());
        if cache_hit {
            ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT
                .with_label_values(&[&keyspace_label])
                .inc();
        } else {
            ENGINE_IA_REMOTE_READ_SEGMENT_DURATION_HISTOGRAM.observe(elapsed.as_secs_f64());
            ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS
                .with_label_values(&[&keyspace_label])
                .inc();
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
    /// Switching between zero and nonzero requires a restart.
    pub mem_cap: AtomicCell<i64>,
    /// Main-queue IA cache ceiling and total-disk usage watermark, stored
    /// together so concurrent online updates never expose a torn pair.
    pub disk_budget: Mutex<DiskBudgetConfig>,
    pub main_store_paths: Vec<PathBuf>,
    /// Bound shared payload backing when main_store_paths is empty.
    pub bounded_memory_store: bool,
    /// Shared request and segment budget; memory storage requires this limiter.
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

    /// Whether periodic IA data-size reports dynamically adjust queue
    /// capacities. When disabled, the configured small and main capacities are
    /// the queue-capacity targets, bounded by retention in memory stores.
    pub dynamic_capacity: bool,

    /// The ratio of cache capacity to total data size.
    ///
    /// Used to dynamically adjust cache capacity when the total IA data size
    /// changes and dynamic capacity is enabled.
    pub cache_cap_to_total_data_size_ratio: AtomicCell<f64>,

    /// Maximum main-queue capacity decrease per periodic reconciliation. With
    /// keyspace isolation, each shrinking keyspace queue adds up to this much
    /// to a node-wide allowance split by excess, so one queue may drop more.
    /// The small queue uses a proportional step.
    pub cache_capacity_shrink_step: AtomicCell<ReadableSize>,

    /// Give each keyspace its own main queue and capacity. Takes effect only
    /// with dynamic capacity; see
    /// [`IaManagerCore::keyspace_isolation_enabled`]. Changing it requires
    /// a restart.
    pub keyspace_isolation: bool,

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

/// Groups and valid ratio overrides from one complete PD update.
#[derive(Clone, Default)]
pub struct KeyspaceCacheSnapshot {
    pub groups: Arc<KeyspaceCacheGroups>,
    pub ratios: Arc<HashMap<u32, f64>>,
}

pub trait KeyspaceCacheConfigs: Send + Sync {
    /// None until the first complete update.
    fn snapshot(&self) -> Option<KeyspaceCacheSnapshot>;

    /// Keyspaces that share one main queue, such as an instance and its
    /// branches, which read the same files.
    fn cache_groups(&self) -> Arc<KeyspaceCacheGroups>;
}

/// Keyspaces that share one main queue. A grouped keyspace caches its
/// segments in the queue of its group. The group's cap counts each file once,
/// at the ratio of the queue keyspace. Keyspaces not in a group use their own
/// queues.
#[derive(Debug, Default, PartialEq)]
pub struct KeyspaceCacheGroups {
    /// Main queue ID of each grouped keyspace. It is the keyspace ID of one
    /// member, which may change when members leave.
    pub queue_ids: HashMap<u32, u32>,
    /// Key of each group by its queue ID: the instance's cluster ID. It never
    /// changes, so it identifies a group across queue ID changes.
    pub group_keys: HashMap<u32, u64>,
}

impl KeyspaceCacheGroups {
    /// Main queue that caches the segments of `keyspace_id`.
    pub(crate) fn queue_id(&self, keyspace_id: u32) -> u32 {
        self.queue_ids
            .get(&keyspace_id)
            .copied()
            .unwrap_or(keyspace_id)
    }

    /// Queue ID of the group with `group_key`, if the group exists.
    pub(crate) fn group_queue_id(&self, group_key: u64) -> Option<u32> {
        self.group_keys
            .iter()
            .find_map(|(&queue_id, &key)| (key == group_key).then_some(queue_id))
    }
}

impl IaManagerOptions {
    /// Validate queue targets without treating their sum as reserved memory.
    pub fn validate_memory_store(&self) -> Result<()> {
        let small = self.mem_cap.load();
        if !self.main_store_paths.is_empty()
            || self.dynamic_capacity
            || small <= 0
            || self.segment_size <= 0
            || self.segment_size > small
            || self.dfs_concurrency == 0
            || self.dfs_keyspace_concurrency == 0
        {
            return Err(Error::IaMgr("memory store requires empty paths, positive static capacities/concurrency and segment-size <= mem-cap".into()));
        }
        self.memory_main_queue_max_cap()?;
        Ok(())
    }

    pub fn disk_budget_config(&self) -> DiskBudgetConfig {
        *self.disk_budget.lock().unwrap()
    }

    fn memory_main_queue_max_cap(&self) -> Result<i64> {
        let main = self.disk_budget_config().disk_cap;
        let bytes = main.as_memory_size();
        let valid = match main {
            AbsoluteOrPercentSize::Abs(size) => {
                size.0 > 0 && size.0 <= i64::MAX as u64 && bytes > 0
            }
            AbsoluteOrPercentSize::Percent(percent) => {
                percent.is_finite() && percent > 0.0 && bytes > 0
            }
        };
        if !valid {
            return Err(Error::IaMgr(format!(
                "invalid memory main-queue capacity: {main:?}"
            )));
        }
        i64::try_from(bytes).map_err(|_| {
            Error::IaMgr(format!(
                "memory main-queue capacity exceeds i64::MAX: {bytes}"
            ))
        })
    }

    fn main_queue_max_cap(
        &self,
        total: u64,
        available: u64,
        cache_size: Option<u64>,
    ) -> Result<i64> {
        self.main_queue_disk_budget(total, available, cache_size)
            .map(|budget| budget.effective_max_cap)
    }

    fn main_queue_disk_budget(
        &self,
        total: u64,
        available: u64,
        cache_size: Option<u64>,
    ) -> Result<DiskBudget> {
        let DiskBudgetConfig {
            disk_cap,
            max_disk_usage,
        } = self.disk_budget_config();
        validate_max_disk_usage(max_disk_usage)?;
        let cache_limit_u64 = match disk_cap {
            AbsoluteOrPercentSize::Abs(size) => {
                if total > 0 && available > total {
                    return Err(Error::IaMgr(format!(
                        "invalid disk sample: total={total}, available={available}"
                    )));
                }
                size.0
            }
            AbsoluteOrPercentSize::Percent(_) => {
                Self::validate_disk_cap_update(disk_cap)?;
                if total == 0 || available > total {
                    return Err(Error::IaMgr(format!(
                        "invalid disk sample: total={total}, available={available}"
                    )));
                }
                disk_cap.absolute(total)
            }
        };
        let cache_limit = i64::try_from(cache_limit_u64).map_err(|_| {
            Error::IaMgr(format!("ia.disk-cap exceeds i64::MAX: {cache_limit_u64}"))
        })?;
        // Only ready dynamic managers with a real filesystem sample apply the
        // total-disk usage watermark.
        let (effective_u64, disk_limit, non_cache_used) = match cache_size {
            Some(size) if total > 0 => {
                let disk_limit =
                    (((total as f64) * max_disk_usage).clamp(0.0, total as f64) as u64).min(total);
                let non_cache_used = (total - available).saturating_sub(size);
                let headroom = disk_limit.saturating_sub(non_cache_used);
                (
                    cache_limit_u64.min(headroom),
                    Some(disk_limit),
                    Some(non_cache_used),
                )
            }
            _ => (cache_limit_u64, None, None),
        };
        // `effective_u64 <= cache_limit_u64 <= i64::MAX` is guaranteed above.
        let effective_max_cap = effective_u64 as i64;
        Ok(DiskBudget {
            disk_cap,
            max_disk_usage,
            cache_limit,
            effective_max_cap,
            disk_limit,
            non_cache_used,
        })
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
        validate_max_disk_usage(opts.disk_budget_config().max_disk_usage)?;
        validate_cache_capacity_ratio(opts.cache_cap_to_total_data_size_ratio.load())?;
        validate_cache_capacity_shrink_step(opts.cache_capacity_shrink_step.load())?;
        let memory_budget = if opts.bounded_memory_store {
            opts.validate_memory_store()?;
            let shared = opts.memory_limiter.clone().ok_or_else(|| {
                Error::IaMgr("memory store requires a shared memory limiter".into())
            })?;
            // New remote reads are bounded by the small queue capacity. The
            // shared budget must fit any admitted source plus its normalized copy.
            if opts.mem_cap.load() as u64 > shared.capacity() / 2 {
                return Err(Error::IaMgr(
                    "shared memory budget must be at least twice ia.mem-cap".into(),
                ));
            }
            Some(SegmentMemoryBudget::new(shared, opts.segment_size as u64))
        } else {
            None
        };
        for path in &opts.main_store_paths {
            if !path.exists() {
                std::fs::create_dir_all(path)
                    .map_err(|err| Error::Io(format!("create dir {path:?} failed: {err:?}")))?;
            }
        }
        let small_queue_max_cap = opts.mem_cap.load();
        let (total, available) = match opts.disk_budget_config().disk_cap {
            AbsoluteOrPercentSize::Percent(_) if memory_budget.is_none() => {
                disk::get_disks_stats(&opts.main_store_paths)
                    .map_err(|err| Error::Io(format!("get disks capacity failed: {err:?}")))?
            }
            _ => (0, 0),
        };
        let main_queue_max_cap = if memory_budget.is_some() {
            opts.memory_main_queue_max_cap()?
        } else {
            opts.main_queue_max_cap(total, available, None)?
        };
        let main_queue_max_cap = match &memory_budget {
            Some(budget) => (main_queue_max_cap as u64).min(
                budget
                    .retention_limit()
                    .saturating_sub(small_queue_max_cap as u64),
            ) as i64,
            None => main_queue_max_cap,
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
            opts.main_store_paths.clone(),
            opts.fd_cache_capacity,
            io_limiter.clone(),
        );
        let segments = Arc::new(LocalSegmentMap::default());
        let segment_data_ctx = SegmentDataContext {
            segments: segments.clone(),
            main_store: main_store.clone(),
            bounded_memory_store: opts.bounded_memory_store,
        };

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
            IaManagerCore::calc_local_segment_memory_cap_for_small_queue(
                &opts,
                small_queue_max_cap,
            )?
        };
        let local_segment_memory_limiter = (!opts.bounded_memory_store)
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
            memory_budget,
            memory_pressure: AtomicBool::new(false),
            local_segment_memory_cap: AtomicI64::new(local_segment_memory_cap),
            io_limiter,
            transition_limiter,
            last_persist_manifest_time: AtomicI64::new(Instant::now_coarse().second()),
            disk_pressure_log: Mutex::new(DiskPressureLogState::default()),
            sync_read_counter: Arc::new(()),
            restored_segments: Mutex::new(Vec::new()),
        });

        let mgr = Self { core };
        mgr.init(main_queue_max_cap, total, available)?;
        Ok(mgr)
    }

    /// Publish IA cache queue capacity limits for the next data-size report.
    /// Validation uses only configuration values; the next successful disk
    /// sample resolves percentage limits.
    /// Switching `mem_cap` between zero and nonzero requires a restart.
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
        max_disk_usage: Option<f64>,
        cache_cap_to_total_data_size_ratio: Option<f64>,
        shrink_step: Option<ReadableSize>,
    ) -> Result<()> {
        self.core.update_cache_capacity_config(
            mem_cap,
            disk_cap,
            max_disk_usage,
            cache_cap_to_total_data_size_ratio,
            shrink_step,
        )
    }

    /// Checks a cache capacity update as `update_cache_capacity_config` would,
    /// without applying it.
    pub(crate) fn check_cache_capacity_config(
        &self,
        mem_cap: Option<AbsoluteOrPercentSize>,
        disk_cap: Option<AbsoluteOrPercentSize>,
        max_disk_usage: Option<f64>,
        cache_cap_to_total_data_size_ratio: Option<f64>,
        shrink_step: Option<ReadableSize>,
    ) -> Result<()> {
        self.core
            .check_cache_capacity_config(
                mem_cap,
                disk_cap,
                max_disk_usage,
                cache_cap_to_total_data_size_ratio,
                shrink_step,
            )
            .map(|_| ())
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
    // With keyspace isolation, only the FIFO thread writes this after restore,
    // as the sum of keyspace caps; a `set_queue_caps` here is overwritten.
    main_queue_cap: Arc<AtomicI64>,
    fifo: S3FifoHandle,

    dfs_concurrency: Arc<Semaphore>,
    dfs_keyspace_concurrency: Arc<DashMap<u32 /* keyspace_id */, Arc<Semaphore>>>,
    local_segment_memory_limiter: Option<Arc<Semaphore>>,
    memory_budget: Option<SegmentMemoryBudget>,
    memory_pressure: AtomicBool,
    // Monotonic high-water mark of the memory admission limiter. Queue trims
    // enforce lower live caps without trying to revoke permits already in use.
    local_segment_memory_cap: AtomicI64,
    io_limiter: IaIoRateLimiter,
    transition_limiter: TransitionLimiter,

    last_persist_manifest_time: AtomicI64,
    disk_pressure_log: Mutex<DiskPressureLogState>,

    sync_read_counter: Arc<()>,

    /// Restored main-store segments waiting for keyspace attribution.
    restored_segments: Mutex<Vec<FileSegmentIdent>>,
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

    /// `total` and `available` are the disk sample that sized
    /// `main_queue_max_cap`.
    fn init(&self, main_queue_max_cap: i64, total: u64, available: u64) -> Result<()> {
        if let Some(path) = self.main_store.main_paths().first() {
            match Manifest::read_from_path(path) {
                Ok(Some(manifest)) => {
                    self.init_from_manifest(&manifest, main_queue_max_cap)?;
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

        // With keyspace isolation, restore finishes after shards are loaded and
        // `restore_segment_keyspaces` attributes the restored segments.
        if self.keyspace_isolation_enabled() {
            let unrestored_size: u64 = (self.restored_segments.lock().unwrap())
                .iter()
                .map(|ident| ident.size())
                .sum();
            let main_queue_max_cap =
                self.opts
                    .main_queue_max_cap(total, available, Some(unrestored_size))?;
            self.fifo
                .start_restore(unrestored_size as i64, main_queue_max_cap)?;
        } else {
            self.fifo.finish_restore()?;
        }

        ENGINE_IA_MAIN_QUEUE_CAPACITY.set(self.main_queue_cap.load(Ordering::Relaxed));
        ENGINE_IA_SMALL_QUEUE_CAPACITY.set(self.small_queue_cap.load(Ordering::Relaxed));
        ENGINE_IA_MANAGER_SEGMENTS_MEMORY_CAPACITY.set(self.local_segment_memory_cap());
        if self.memory_budget.is_some() {
            crate::metrics::ENGINE_IA_MEMORY_STORE_MAIN_BYTES.set(0);
        }

        Ok(())
    }

    fn init_from_manifest(&self, manifest: &Manifest, main_queue_max_cap: i64) -> Result<()> {
        info!("init from manifest: {:?}", manifest);
        if self.opts.dynamic_capacity {
            let mem_cap = self.opts.mem_cap.load();
            let (small_cap, main_cap) =
                self.calc_queue_caps(manifest.main_queue_cap, mem_cap, main_queue_max_cap);
            // With keyspace isolation the header holds the sum of keyspace
            // caps, which can derive a small queue far below the one in use.
            let small_cap = match &manifest.keyspace_isolation {
                Some(tail) => tail
                    .small_queue_cap
                    .clamp(self.small_queue_min_cap(mem_cap), mem_cap),
                None => small_cap,
            };
            self.set_queue_caps(small_cap, main_cap);
        }
        if let Some(tail) = &manifest.keyspace_isolation {
            if self.keyspace_isolation_enabled() {
                self.fifo
                    .load_keyspace_queues(tail.keyspace_queues.clone())?;
            }
        }
        Ok(())
    }

    // TODO: take snapshot for queue & restore from it.
    fn init_segments(&self, keys: Vec<String>) -> Result<()> {
        let mut restored = Vec::new();
        for k in keys {
            if let Some(ident) = FileSegmentIdent::parse_local_filename(&k) {
                self.segments
                    .set_segment_data(ident, FileSegmentData::InStore);
                // Local filenames carry no keyspace, so keyspace queues wait
                // for shard metadata. Reads still hit the indexed segments.
                if self.keyspace_isolation_enabled() {
                    restored.push(ident);
                } else {
                    self.fifo.read(ident, true)?;
                }
            }
        }
        *self.restored_segments.lock().unwrap() = restored;
        Ok(())
    }

    /// Whether each keyspace has its own main queue and capacity. It needs
    /// dynamic capacity, which memory stores reject, and is ignored otherwise.
    pub fn keyspace_isolation_enabled(&self) -> bool {
        self.opts.keyspace_isolation && self.opts.dynamic_capacity
    }

    /// Put restored segments into the main queues of their keyspaces after all
    /// local shards are loaded. A file may be referenced by several keyspaces.
    pub fn restore_segment_keyspaces(
        &self,
        files: impl IntoIterator<Item = (u64, u32)>,
    ) -> Result<()> {
        if !self.keyspace_isolation_enabled() {
            return Ok(());
        }
        let restored = std::mem::take(&mut *self.restored_segments.lock().unwrap());
        let total = restored.len();
        let mut owners: HashMap<_, Option<u32>> =
            restored.iter().map(|id| (id.file_id, None)).collect();
        let mut alternatives = HashMap::<u64, Vec<u32>>::new();
        for (file, keyspace) in files {
            let Some(owner) = owners.get_mut(&file) else {
                continue;
            };
            if *owner.get_or_insert(keyspace) != keyspace {
                // Split shards can reference the same file within one keyspace.
                let others = alternatives.entry(file).or_default();
                if !others.contains(&keyspace) {
                    others.push(keyspace);
                }
            }
        }
        let segments: Vec<_> = restored
            .into_iter()
            .map(|ident| (ident, owners[&ident.file_id]))
            .collect();
        let orphans = segments
            .iter()
            .filter(|(_, keyspace_id)| keyspace_id.is_none())
            .count();
        info!("restore IA segment keyspaces"; "segments" => total, "orphans" => orphans);
        self.fifo.restore_keyspaces(segments, alternatives)?;
        self.fifo.finish_restore()
    }

    /// Set the source of keyspace cache configs. Keyspace capacities are
    /// reconciled only after it is synced. It can be set once.
    pub fn set_keyspace_cache_configs(&self, configs: Arc<dyn KeyspaceCacheConfigs>) -> Result<()> {
        self.fifo
            .keyspace_cache_configs
            .set(configs)
            .map_err(|_| Error::IaMgr("keyspace cache configs are already set".into()))
    }

    /// Offset in `read_at` are absolute offsets of the file.
    ///
    /// `cache_keyspace_id` is the keyspace of the file, which owns a newly
    /// cached segment. `keyspace_id` enables the per-keyspace remote-read
    /// concurrency limit.
    pub(crate) async fn read_segment(
        &self,
        ident: FileSegmentIdent,
        ftype: FileType,
        cache_keyspace_id: u32,
        keyspace_id: Option<u32>,
        deadline: Option<Deadline>,
        read_at: &mut ReadAt<'_>,
        dfs: Option<&dyn Dfs>,
        charge_ia_remote_read: bool,
    ) -> Result<()> {
        let (start_off, end_off) = (read_at.start_off(), read_at.end_off()?);
        if start_off < ident.start_off || ident.end_off < end_off {
            return Err(Error::IaMgr(format!(
                "invalid range, ident: {:?}, range: {}-{}",
                ident, start_off, end_off
            )));
        }

        let collect_ia_remote_read_stats = ReadSegmentStatsCollector::new(
            ident,
            self.keyspace_isolation_enabled()
                .then_some(cache_keyspace_id),
        );
        debug!("read segment"; "ident" => %ident, "start_off" => start_off, "end_off" => end_off);
        if let Some(()) = self.read_segment_from_cache(ident, cache_keyspace_id, read_at)? {
            collect_ia_remote_read_stats.hit();
            return Ok(());
        }
        // This is the admission boundary for a new remote read. Once it
        // passes, an online shrink does not cancel it; S3-FIFO will trim the
        // fetched item against the latest live cap after insertion.
        self.validate_new_segment_size(ident)?;

        {
            let _loading_guard = self.loading_segments.get_locked(ident).await;

            // Check cache again. Another thread may have filled the cache.
            if let Some(()) = self.read_segment_from_cache(ident, cache_keyspace_id, read_at)? {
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
            if data.len() as u64 != ident.size() {
                return Err(Error::InvalidFileSize);
            }
            let data = match reservation {
                RemoteSegmentReservation::Memory(mut reservation) => {
                    reservation.cached &= !self.memory_pressure();
                    let cached = reservation.cached;
                    let data = reservation.into_bytes(data);
                    if cached {
                        self.cache_segment(
                            ident,
                            cache_keyspace_id,
                            FileSegmentData::accounted_memory(data.clone()),
                        )?;
                    } else {
                        crate::metrics::ENGINE_IA_MEMORY_STORE_ADMISSION_TOTAL
                            .with_label_values(&["cache_bypass"])
                            .inc();
                    }
                    data
                }
                RemoteSegmentReservation::Disk(permit) => {
                    self.cache_segment(
                        ident,
                        cache_keyspace_id,
                        FileSegmentData::in_memory(data.clone(), permit),
                    )?;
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

    fn cache_segment(
        &self,
        ident: FileSegmentIdent,
        keyspace_id: u32,
        data: FileSegmentData,
    ) -> Result<()> {
        self.segments.set_segment_data(ident, data);
        let queue_keyspace_id = if self.keyspace_isolation_enabled() {
            keyspace_id
        } else {
            SHARED_MAIN_QUEUE
        };
        if let Err(err) = self.fifo.admit(ident, queue_keyspace_id) {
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
            .as_ref()
            .unwrap()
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

    /// Reads a validated range from local IA storage without starting a
    /// download.
    pub(super) fn try_read_cached(
        &self,
        ident: FileSegmentIdent,
        cache_keyspace_id: u32,
        read_at: &mut ReadAt<'_>,
    ) -> Result<bool> {
        let stats = ReadSegmentStatsCollector::new(
            ident,
            self.keyspace_isolation_enabled()
                .then_some(cache_keyspace_id),
        );
        let hit = self
            .read_segment_from_cache(ident, cache_keyspace_id, read_at)?
            .is_some();
        if hit {
            stats.hit();
        }
        Ok(hit)
    }

    fn read_segment_from_cache(
        &self,
        ident: FileSegmentIdent,
        keyspace_id: u32,
        read_at: &mut ReadAt<'_>,
    ) -> Result<Option<()>> {
        if let Some(data) = self.memory_budget.as_ref().and_then(|b| b.retained(ident)) {
            if !self.memory_pressure()
                && self.memory_budget.as_ref().unwrap().can_retain()
                && !self.segments.contains(ident)
            {
                self.cache_segment(
                    ident,
                    keyspace_id,
                    FileSegmentData::accounted_memory(data.clone()),
                )?;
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
        read_at.prefetch_reservation = reservation;
        self.read_segment(
            ident,
            ftype,
            keyspace_id,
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
        keyspace_id: u32,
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
            keyspace_id,
            None,
            None,
            &mut read_at,
            dfs,
            charge_ia_remote_read,
        )
        .await?;
        let handle = read_at
            .segment_handle
            .ok_or_else(|| Error::IaMgr(format!("no handle returned for segment {ident}")))?;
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
        let sum_keyspaces = |counter: &IntCounterVec| -> u64 {
            counter.collect()[0]
                .get_metric()
                .iter()
                .map(|m| m.get_counter().get_value() as u64)
                .sum()
        };
        let hit = sum_keyspaces(&ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT);
        let miss = sum_keyspaces(&ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS);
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

    /// Reconcile live queue capacities using one fresh filesystem sample and
    /// the current IA data sizes: per keyspace with keyspace isolation, the
    /// total otherwise. A partial sample can permanently transfer a share.
    pub fn notify_data_sizes(
        &self,
        stats: &StoreUsageStats,
        total: u64,
        available: u64,
    ) -> Result<()> {
        if !self.keyspace_isolation_enabled() {
            return self.notify_total_data_size(stats.ia.data_size, total, available);
        }
        if stats.incomplete_shard_sample {
            return Ok(());
        }
        self.notify_keyspace_data_sizes(
            &stats.ia_data_size_by_keyspace,
            &stats.ia_files_by_keyspace,
            total,
            available,
        )
    }

    /// Reconcile live queue capacities from the total IA data size. Dynamic
    /// managers subtract non-IA usage only after queue restoration.
    /// Fixed-capacity disk managers use the raw disk limit and ignore the
    /// data size and cache ratio. Invalid samples leave live capacities
    /// unchanged. Memory-store capacities remain fixed at startup.
    pub fn notify_total_data_size(
        &self,
        total_data_size: u64,
        total: u64,
        available: u64,
    ) -> Result<()> {
        if self.memory_budget.is_some() {
            return Ok(());
        }
        let cache_size = if self.opts.dynamic_capacity {
            self.fifo.main_queue_size()
        } else {
            None
        };
        let budget = self
            .opts
            .main_queue_disk_budget(total, available, cache_size)?;
        let desired_main_queue_cap = Self::desired_main_queue_cap(
            total_data_size,
            self.opts.cache_cap_to_total_data_size_ratio.load(),
        );
        // Compute unconstrained shared-queue target (including the 256-segment
        // floor) so small IA datasets still report pressure if squeezed to 0.
        let (_, unconstrained_main_cap) = self.calc_queue_caps(
            desired_main_queue_cap,
            self.opts.mem_cap.load(),
            budget.cache_limit,
        );
        self.record_disk_pressure(budget, unconstrained_main_cap, total, available, cache_size);
        self.apply_cache_capacity(desired_main_queue_cap, budget.effective_max_cap)?;
        self.persist_manifest();
        Ok(())
    }

    fn compute_disk_pressure_ratio(budget: DiskBudget, expected_main_queue_cap: i64) -> f64 {
        if budget.disk_limit.is_none() {
            return 0.0;
        }
        let expected = expected_main_queue_cap.min(budget.cache_limit);
        if expected <= 0 || budget.effective_max_cap >= expected {
            0.0
        } else {
            ((expected - budget.effective_max_cap) as f64 / expected as f64).clamp(0.0, 1.0)
        }
    }

    fn evaluate_disk_pressure_log(
        state: &mut DiskPressureLogState,
        level: DiskPressureLevel,
        now_sec: i64,
    ) -> DiskPressureLogAction {
        let prev_level = state.level;
        state.level = level;
        match level {
            DiskPressureLevel::Normal => {
                if prev_level != DiskPressureLevel::Normal {
                    state.last_warn_sec = None;
                    DiskPressureLogAction::Info
                } else {
                    DiskPressureLogAction::None
                }
            }
            DiskPressureLevel::Squeezed | DiskPressureLevel::Starved => {
                let escalated = level > prev_level;
                let interval_elapsed = state.last_warn_sec.is_none_or(|last| {
                    now_sec.saturating_sub(last) >= DISK_PRESSURE_LOG_INTERVAL.as_secs() as i64
                });
                if escalated || interval_elapsed {
                    state.last_warn_sec = Some(now_sec);
                    DiskPressureLogAction::Warn
                } else {
                    DiskPressureLogAction::None
                }
            }
        }
    }

    fn record_disk_pressure(
        &self,
        budget: DiskBudget,
        expected_main_queue_cap: i64,
        total: u64,
        available: u64,
        cache_size: Option<u64>,
    ) {
        let Some(disk_limit) = budget.disk_limit else {
            ENGINE_IA_MAIN_QUEUE_DISK_PRESSURE_RATIO.set(0.0);
            return;
        };
        let expected = expected_main_queue_cap.min(budget.cache_limit);
        let ratio = Self::compute_disk_pressure_ratio(budget, expected);
        ENGINE_IA_MAIN_QUEUE_DISK_PRESSURE_RATIO.set(ratio);

        let level = if expected > 0 && budget.effective_max_cap == 0 {
            DiskPressureLevel::Starved
        } else if ratio >= DISK_PRESSURE_WARN_RATIO {
            DiskPressureLevel::Squeezed
        } else {
            DiskPressureLevel::Normal
        };

        let now_sec = Instant::now_coarse().second();
        let action = {
            let mut state = self.disk_pressure_log.lock().unwrap();
            Self::evaluate_disk_pressure_log(&mut state, level, now_sec)
        };
        match action {
            DiskPressureLogAction::Info => {
                info!(
                    "IA disk cache pressure recovered";
                    "total" => total,
                    "available" => available,
                    "cache_size" => ?cache_size,
                    "non_cache_used" => ?budget.non_cache_used,
                    "disk_cap" => ?budget.disk_cap,
                    "max_disk_usage" => budget.max_disk_usage,
                    "disk_limit" => disk_limit,
                    "expected" => expected,
                    "effective_max_cap" => budget.effective_max_cap,
                );
            }
            DiskPressureLogAction::Warn => {
                warn!(
                    "IA disk cache capacity suppressed by max-disk-usage";
                    "level" => ?level,
                    "pressure_ratio" => ratio,
                    "total" => total,
                    "available" => available,
                    "cache_size" => ?cache_size,
                    "non_cache_used" => ?budget.non_cache_used,
                    "disk_cap" => ?budget.disk_cap,
                    "max_disk_usage" => budget.max_disk_usage,
                    "disk_limit" => disk_limit,
                    "expected" => expected,
                    "effective_max_cap" => budget.effective_max_cap,
                );
            }
            DiskPressureLogAction::None => {}
        }
    }

    /// Reconcile main-queue capacities with keyspace isolation. Each queue in
    /// the wanted caps gets up to its wanted bytes; other queues shrink to
    /// zero. The FIFO splits the wanted total, capped by the disk budget, so
    /// one queue's growth never shrinks another. Skipped until restore
    /// finishes and keyspace configs are synced.
    fn notify_keyspace_data_sizes(
        &self,
        data_sizes: &HashMap<u32, u64>,
        keyspace_files: &HashMap<u32, Vec<IaFileSizes>>,
        total: u64,
        available: u64,
    ) -> Result<()> {
        let Some(cache_size) = self.fifo.main_queue_size() else {
            return Ok(());
        };
        let Some(KeyspaceCacheSnapshot { groups, ratios }) = self
            .fifo
            .keyspace_cache_configs
            .get()
            .and_then(|c| c.snapshot())
        else {
            return Ok(());
        };
        let budget = self
            .opts
            .main_queue_disk_budget(total, available, Some(cache_size))?;
        let main_queue_max_cap = budget.effective_max_cap;
        let queue_sizes = Self::queue_data_sizes(data_sizes, &groups, keyspace_files);
        let wanted = Self::wanted_keyspace_caps(
            &queue_sizes,
            |queue_id| ratios.get(&queue_id).copied(),
            self.opts.cache_cap_to_total_data_size_ratio.load(),
        );
        let wanted_total = wanted
            .values()
            .fold(0_i64, |sum, &cap| sum.saturating_add(cap));
        self.record_disk_pressure(budget, wanted_total, total, available, Some(cache_size));
        // Size the shared small queue from all keyspaces' IA data and the
        // global ratio, so one keyspace's ratio never changes another's hit rate.
        let small_queue_basis = Self::desired_main_queue_cap(
            queue_sizes
                .values()
                .fold(0_u64, |sum, &size| sum.saturating_add(size)),
            self.opts.cache_cap_to_total_data_size_ratio.load(),
        );
        let target_total = self.apply_keyspace_isolation_capacity(
            wanted_total,
            small_queue_basis,
            main_queue_max_cap,
        )?;
        let shrink_step = Self::shrink_step_as_i64(self.opts.cache_capacity_shrink_step.load());
        self.fifo.reconcile_keyspace_caps(
            groups,
            wanted,
            target_total,
            shrink_step,
            main_queue_max_cap,
        )?;
        self.persist_manifest();
        Ok(())
    }

    /// Returns `size * ratio` of each main queue. A queue whose keyspace has no
    /// ratio of its own uses `global_ratio`. There is no floor, so a queue's
    /// cache never exceeds what its ratio pays for.
    fn wanted_keyspace_caps(
        data_sizes: &HashMap<u32, u64>,
        ratio_of: impl Fn(u32) -> Option<f64>,
        global_ratio: f64,
    ) -> HashMap<u32, i64> {
        data_sizes
            .iter()
            .map(|(&keyspace_id, &size)| {
                let ratio = ratio_of(keyspace_id).unwrap_or(global_ratio);
                (keyspace_id, Self::desired_cache_bytes(size, ratio))
            })
            .collect()
    }

    /// Returns the IA data size of each main queue. A keyspace outside groups
    /// keeps its size. A group counts each file once, at the largest size of
    /// its members, where a member's size of a file sums its shards' shares.
    fn queue_data_sizes(
        data_sizes: &HashMap<u32, u64>,
        groups: &KeyspaceCacheGroups,
        keyspace_files: &HashMap<u32, Vec<IaFileSizes>>,
    ) -> HashMap<u32, u64> {
        let mut queue_sizes: HashMap<u32, u64> = data_sizes
            .iter()
            .filter(|&(keyspace_id, _)| !groups.queue_ids.contains_key(keyspace_id))
            .map(|(&keyspace_id, &size)| (keyspace_id, size))
            .collect();
        // Queue ID -> file ID -> largest member size.
        let mut group_files: HashMap<u32, HashMap<u64, u64>> = HashMap::new();
        for (&keyspace_id, shard_files) in keyspace_files {
            let Some(&queue_id) = groups.queue_ids.get(&keyspace_id) else {
                continue;
            };
            let mut member_files: HashMap<u64, u64> = HashMap::new();
            for &(file_id, size) in shard_files.iter().flat_map(|files| files.iter()) {
                *member_files.entry(file_id).or_default() += size;
            }
            let files = group_files.entry(queue_id).or_default();
            for (file_id, size) in member_files {
                let max_size = files.entry(file_id).or_default();
                *max_size = (*max_size).max(size);
            }
        }
        for (queue_id, files) in group_files {
            queue_sizes.insert(queue_id, files.values().sum());
        }
        queue_sizes
    }

    /// Publish IA cache queue capacity limits for the next data-size report.
    /// Validation uses only configuration values; the next successful disk
    /// sample resolves percentage limits.
    /// Switching `mem_cap` between zero and nonzero requires a restart.
    pub fn update_cache_capacity(
        &self,
        mem_cap: AbsoluteOrPercentSize,
        disk_cap: AbsoluteOrPercentSize,
    ) -> Result<()> {
        self.update_cache_capacity_config(Some(mem_cap), Some(disk_cap), None, None, None)
    }

    /// Checks a cache capacity update without applying it. Returns the new
    /// small queue capacity, if `mem_cap` changes.
    fn check_cache_capacity_config(
        &self,
        mem_cap: Option<AbsoluteOrPercentSize>,
        disk_cap: Option<AbsoluteOrPercentSize>,
        max_disk_usage: Option<f64>,
        cache_cap_to_total_data_size_ratio: Option<f64>,
        shrink_step: Option<ReadableSize>,
    ) -> Result<Option<i64>> {
        if self.memory_budget.is_some() {
            return Err(Error::IaMgr(
                "bounded memory store capacities require restart".into(),
            ));
        }
        let small_queue_max_cap = mem_cap
            .map(|cap| {
                if cap.is_zero() {
                    Ok(0)
                } else {
                    Self::cache_cap_to_i64("ia.mem-cap", cap.as_memory_size())
                }
            })
            .transpose()?;
        if let Some(usage) = max_disk_usage {
            validate_max_disk_usage(usage)?;
        }
        if let Some(ratio) = cache_cap_to_total_data_size_ratio {
            validate_cache_capacity_ratio(ratio)?;
        }
        if let Some(step) = shrink_step {
            validate_cache_capacity_shrink_step(step)?;
        }
        if let Some(cap) = small_queue_max_cap {
            if (cap == 0) != (self.opts.mem_cap.load() == 0) {
                return Err(Error::IaMgr(
                    "changing ia.mem-cap between zero and nonzero requires a restart".into(),
                ));
            }
            Self::calc_local_segment_memory_cap_for_small_queue(&self.opts, cap)?;
        }

        if let Some(cap) = disk_cap {
            IaManagerOptions::validate_disk_cap_update(cap)?;
        }
        Ok(small_queue_max_cap)
    }

    fn update_cache_capacity_config(
        &self,
        mem_cap: Option<AbsoluteOrPercentSize>,
        disk_cap: Option<AbsoluteOrPercentSize>,
        max_disk_usage: Option<f64>,
        cache_cap_to_total_data_size_ratio: Option<f64>,
        shrink_step: Option<ReadableSize>,
    ) -> Result<()> {
        let small_queue_max_cap = self.check_cache_capacity_config(
            mem_cap,
            disk_cap,
            max_disk_usage,
            cache_cap_to_total_data_size_ratio,
            shrink_step,
        )?;
        if let Some(cap) = small_queue_max_cap {
            self.opts.mem_cap.store(cap);
        }
        if disk_cap.is_some() || max_disk_usage.is_some() {
            let mut budget = self.opts.disk_budget.lock().unwrap();
            if let Some(cap) = disk_cap {
                budget.disk_cap = cap;
            }
            if let Some(usage) = max_disk_usage {
                budget.max_disk_usage = usage;
            }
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
            "max_disk_usage" => ?max_disk_usage,
            "ratio" => ?cache_cap_to_total_data_size_ratio,
            "shrink_step" => ?shrink_step,
        );
        Ok(())
    }

    #[inline]
    fn desired_main_queue_cap(total_data_size: u64, ratio: f64) -> i64 {
        Self::desired_cache_bytes(total_data_size, ratio) / CACHE_CAPACITY_GRANULARITY
            * CACHE_CAPACITY_GRANULARITY
    }

    fn desired_cache_bytes(total_data_size: u64, ratio: f64) -> i64 {
        let ratio_units = (ratio * CACHE_CAPACITY_RATIO_SCALE as f64).floor() as u128;
        let bytes =
            u128::from(total_data_size).saturating_mul(ratio_units) / CACHE_CAPACITY_RATIO_SCALE;
        bytes.min(i64::MAX as u128) as i64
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

    /// Apply the small-queue capacity sized from `small_queue_basis` and return
    /// the node target of the main queues for `desired_main_queue_cap`. The
    /// FIFO owns keyspace capacities and publishes their sum as the live
    /// main cap.
    fn apply_keyspace_isolation_capacity(
        &self,
        desired_main_queue_cap: i64,
        small_queue_basis: i64,
        main_queue_max_cap: i64,
    ) -> Result<i64> {
        let mem_cap = self.opts.mem_cap.load();
        self.grow_local_segment_memory_cap(mem_cap)?;
        let (target_small_cap, _) =
            self.calc_queue_caps(small_queue_basis, mem_cap, main_queue_max_cap);
        let (_, target_main_cap) =
            self.calc_queue_caps(desired_main_queue_cap, mem_cap, main_queue_max_cap);
        let small_shrink_step = self.small_queue_shrink_step(
            mem_cap,
            main_queue_max_cap,
            self.opts.cache_capacity_shrink_step.load(),
        );
        let current_small_cap = self.small_queue_cap.load(Ordering::Relaxed);
        let next_small_cap =
            Self::next_queue_cap(current_small_cap, target_small_cap, small_shrink_step);
        if next_small_cap != current_small_cap {
            self.small_queue_cap
                .store(next_small_cap, Ordering::Relaxed);
            if next_small_cap < current_small_cap {
                if let Err(err) = self.fifo.trim_to_capacity() {
                    error!("schedule queue capacity trim failed"; "err" => ?err);
                }
            }
            ENGINE_IA_SMALL_QUEUE_CAPACITY.set(next_small_cap);
            info!(
                "adjust small queue cap: {}->{}",
                current_small_cap, next_small_cap
            );
        }
        Ok(target_main_cap)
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
        // Until the FIFO applies the first reconcile there is no tail, and a
        // manifest without it would restore a small queue derived from the
        // header; wait for the next notify instead of starting a new interval.
        let keyspace_queues = self.fifo.reconciled_keyspace_queues();
        if self.keyspace_isolation_enabled() && keyspace_queues.is_none() {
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
        let keyspace_isolation = keyspace_queues.map(|keyspace_queues| KeyspaceIsolationManifest {
            small_queue_cap: self.small_queue_cap.load(Ordering::Relaxed),
            keyspace_queues,
        });
        let manifest = Manifest {
            main_queue_cap,
            keyspace_isolation,
        };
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
/// Queue ID, cap, and group key of one keyspace main queue.
const MANIFEST_KEYSPACE_QUEUE_SIZE: usize = U32_SIZE + I64_SIZE + U64_SIZE;

#[derive(Debug, PartialEq)]
struct Manifest {
    /// The sum of keyspace caps with keyspace isolation.
    main_queue_cap: i64,
    /// Follows `main_queue_cap` only with keyspace queues to persist, so the
    /// format stays unchanged without isolation and older versions, which
    /// ignore trailing bytes, can still read it.
    keyspace_isolation: Option<KeyspaceIsolationManifest>,
    // TODO: main queue snapshot
}

#[derive(Debug, PartialEq)]
struct KeyspaceIsolationManifest {
    /// The small queue is sized from all IA data, not from `main_queue_cap`.
    small_queue_cap: i64,
    keyspace_queues: ReconciledKeyspaceQueues,
}

impl Manifest {
    fn marshal(&self) -> Vec<u8> {
        let keyspace_count = self
            .keyspace_isolation
            .as_ref()
            .map_or(0, |tail| tail.keyspace_queues.caps.len());
        let mut buf = Vec::with_capacity(
            U8_SIZE /* ver */
                + I64_SIZE /* main_queue_cap */
                + I64_SIZE /* small_queue_cap */
                + U32_SIZE /* keyspace count */
                + keyspace_count * MANIFEST_KEYSPACE_QUEUE_SIZE,
        );
        buf.put_u8(MANIFEST_FORMAT_VER);
        buf.put_i64_le(self.main_queue_cap);
        if let Some(tail) = &self.keyspace_isolation {
            buf.put_i64_le(tail.small_queue_cap);
            let queues = &tail.keyspace_queues;
            buf.put_u32_le(queues.caps.len() as u32);
            for (&queue_id, &cap) in &queues.caps {
                buf.put_u32_le(queue_id);
                buf.put_i64_le(cap);
                // A cluster ID is never 0, so 0 marks a queue of no group.
                buf.put_u64_le(queues.group_keys.get(&queue_id).copied().unwrap_or(0));
            }
        }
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
        let mut keyspace_isolation = None;
        if data.has_remaining() {
            if data.len() < I64_SIZE + U32_SIZE {
                return Err(Error::IaMgr(
                    "manifest keyspace queues too small".to_string(),
                ));
            }
            let small_queue_cap = data.get_i64_le();
            let mut keyspace_queues = ReconciledKeyspaceQueues::default();
            let count = data.get_u32_le() as usize;
            // Future versions may append fields after the declared queues.
            if count > data.len() / MANIFEST_KEYSPACE_QUEUE_SIZE {
                return Err(Error::IaMgr(
                    "manifest keyspace queues size mismatch".to_string(),
                ));
            }
            for _ in 0..count {
                let queue_id = data.get_u32_le();
                keyspace_queues.caps.insert(queue_id, data.get_i64_le());
                let group_key = data.get_u64_le();
                if group_key != 0 {
                    keyspace_queues.group_keys.insert(queue_id, group_key);
                }
            }
            keyspace_isolation = Some(KeyspaceIsolationManifest {
                small_queue_cap,
                keyspace_queues,
            });
        }
        Ok(Self {
            main_queue_cap,
            keyspace_isolation,
        })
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
    use tokio::task::JoinHandle;

    use super::*;
    use crate::{
        dfs::{InMemFs, Options},
        ia::{
            ia_file::{IaFile, IaFileInner},
            queue::{QueueItem, QueueItemPos},
            util::{IaCapacity, IaManagerOptionsBuilder},
        },
        table::file::{File, InMemFile},
    };

    fn memory_store_manager(runtime: &tokio::runtime::Runtime, fs: Arc<dyn Dfs>) -> IaManager {
        memory_store_manager_with_budget(runtime, fs, MemoryLimiter::new(16, None))
    }

    fn memory_store_manager_with_budget(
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
        mgr.get_segment_handle(ident, FileType::Sst, 0, None, true, true)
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
        let mgr = memory_store_manager_with_budget(&runtime, fs.clone(), budget.clone());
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
            mgr.read_segment(ident, FileType::Sst, 0, None, None, &mut read, None, true)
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
                    0,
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
                0,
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
                assert_eq!(mgr.fifo.main_queue_size(), Some(26 * SEGMENT_BYTES));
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
                assert_eq!(mgr.fifo.main_queue_size(), Some(26 * SEGMENT_BYTES));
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
    fn test_memory_store_promotes_reuses_and_evicts_with_pinned_reader() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let mgr = memory_store_manager(&runtime, fs.clone());
        let budget = mgr.opts.memory_limiter.as_ref().unwrap().clone();
        let hot = FileSegmentIdent::new(1, 0, 1);
        let (pinned, mmap, guard) = runtime.block_on(async {
            let mut pinned = None;
            let mut mmap = None;
            for id in 1..=24 {
                // Read a slice of a larger allocation; only normalized backing
                // may remain charged after the download completes.
                fs.create(id, Bytes::from_static(&[b'x'; 1024]), Options::default())
                    .await
                    .unwrap();
                let ident = FileSegmentIdent::new(id, 0, 1);
                // Repeated reads qualify the segment for promotion on small eviction.
                for _ in 0..3 {
                    let mut buf = [0];
                    let mut read = ReadAt::new(&mut buf, 0, true);
                    mgr.read_segment(ident, FileType::Sst, 0, None, None, &mut read, None, true)
                        .await
                        .unwrap();
                    if id == 1 && pinned.is_none() {
                        pinned = read.segment_handle.take();
                    }
                    assert_eq!(buf, [b'x']);
                }
                assert_eq!(mgr.fifo.flush_tasks().await.unwrap(), 0);
                if id == 3 {
                    assert!(matches!(
                        mgr.segments.get_segment(hot),
                        Some(FileSegmentData::InMem(_))
                    ));
                    assert_eq!(
                        mgr.fifo.get_item(hot).await.unwrap().unwrap().pos,
                        QueueItemPos::Main
                    );
                    let file = IaFile::from_inner(
                        Arc::new(IaFileInner {
                            id: 1,
                            size: 1,
                            ftype: FileType::Sst,
                            table_meta_off: 1,
                            segment_offsets: vec![0, 1],
                            table_meta_file: Arc::new(InMemFile::new(1, Bytes::new())),
                            mgr: mgr.clone(),
                        }),
                        true,
                        0,
                    );
                    let (data, guard) = file.mmap_range(0, 1).await.unwrap();
                    assert_eq!(&data[..], b"x");
                    assert!(guard.is_valid());
                    mmap = Some((data, guard));
                }
                assert!(mgr.fifo.main_queue_size().unwrap() <= 4);
                assert!(mgr.segments.memory_size() <= 6);
            }
            assert!(!mgr.segments.contains(hot));
            let (data, guard) = mmap.unwrap();
            assert!(!guard.is_valid());
            assert_eq!(&data[..], b"x");
            (pinned.unwrap(), data, guard)
        });
        assert!(budget.used() > 0);
        drop(pinned);
        // The mmap slice alone keeps the evicted backing discoverable.
        let consumed = mgr.remote_read_total_bytes_consumed();
        // Pressure gates retention; recovery restores mmap cache validity
        // using the same backing and quota, without another GET.
        for (pressure, reserve) in [
            (true, 0),
            (false, budget.capacity() - budget.used()),
            (false, 0),
        ] {
            mgr.set_memory_pressure(pressure);
            let _occupied = budget.acquire(reserve).unwrap();
            let used = budget.used();
            let reused = runtime
                .block_on(read_memory_segment(&mgr, hot))
                .unwrap()
                .into_inner()
                .mmap2()
                .unwrap();
            assert_eq!(mgr.remote_read_total_bytes_consumed(), consumed);
            assert_eq!(reused.as_ptr(), mmap.as_ptr());
            assert_eq!(budget.used(), used);
            assert_eq!(guard.is_valid(), !pressure && reserve == 0);
        }
        runtime.block_on(mgr.reclaim_memory(budget.used())).unwrap();
        assert!(!guard.is_valid());
        drop(mgr);
        assert_eq!(budget.used(), 1);
        drop(mmap);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn test_memory_store_pinned_cache_bypass_and_recovery() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let budget = MemoryLimiter::new(16, None);
        let mgr = memory_store_manager_with_budget(&runtime, fs.clone(), budget.clone());
        let pinned = runtime.block_on(async {
            let mut pinned = Vec::new();
            for id in 1..=16 {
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
            }
            assert_eq!(budget.used(), 15);
            assert_eq!(mgr.loading_segments.len(), 0);
            pinned
        });
        drop(mgr);
        assert_eq!(budget.used(), 15);
        drop(pinned);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn test_memory_exhaustion_aborts_requests_and_releases_loading_entries() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let fs = Arc::new(InMemFs::new());
        let mgr = memory_store_manager(&runtime, fs.clone());
        let budget = mgr.opts.memory_limiter.as_ref().unwrap();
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
                    0,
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
            let (mgr, fs, mut reads) = gated_read_manager_with_backend(true);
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
    fn test_admitted_memory_prefetch_unblocks_execution_under_request_pressure() {
        let (mgr, fs, mut reads) = gated_read_manager_with_backend(true);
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
            let mut read = Box::pin(crate::ia::abort_on_memory_limit(read_memory_segment(
                &mgr,
                FileSegmentIdent::new(99, 0, 64),
            )));
            // Execution waits beyond one retry for the admitted download.
            let waiting = tokio::time::timeout(Duration::from_millis(150), &mut read).await;
            waiting.expect_err("execution must wait for the admitted download");
            fs.gate.add_permits(1);
            prefetch.await.unwrap();
            assert!(mgr.segments.contains(ident));
            assert_eq!(budget.used(), budget.capacity() - 64);

            // Execution can now issue its GET; failure refunds the reservation.
            fs.gate.add_permits(1);
            let result = tokio::time::timeout(Duration::from_secs(5), read).await;
            result.unwrap().unwrap().unwrap_err();
            drop(request);
            mgr.reclaim_memory(64).await.unwrap();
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
        gated_read_manager_with_backend(false)
    }

    fn gated_read_manager_with_backend(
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
            assert_eq!(mgr.core.local_segment_memory_cap(), 128);
        }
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
        let (mgr, fs, mut reads) = gated_read_manager_with_backend(bounded_memory_store);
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
                let mut read = Box::pin(mgr.read_segment(
                    ident,
                    FileType::Sst,
                    0,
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
                    assert_eq!(limit.available_permits(), 64);
                }
                assert_eq!(mgr.remote_read_total_bytes_consumed(), 64);
                if bounded_memory_store {
                    assert_eq!(mgr.opts.memory_limiter.as_ref().unwrap().used(), 128);
                }
                assert_eq!(fs.dropped.load(Ordering::SeqCst), cancelled);

                let mut retry = Box::pin(mgr.read_segment(
                    ident,
                    FileType::Sst,
                    0,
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
                    0,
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
    fn test_cancelled_remote_read_retains_admission_until_download_stops() {
        for (memory_store, prefetch) in [(false, false), (true, false), (true, true)] {
            for timeout in [false, true] {
                check_cancelled_remote_read_admission(timeout, memory_store, prefetch);
            }
        }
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
            let memory = mgr.local_segment_memory_limiter.as_ref().unwrap();
            let (keyspace, global) = mgr.acquire_concurrency_permit(Some(9)).await;
            drop(global);
            let mut read = Box::pin(mgr.read_segment(
                ident,
                FileType::Sst,
                0,
                Some(9),
                None,
                &mut read_at,
                None,
                true,
            ));

            // Wait on the keyspace alone, then on global DFS. Both waits
            // must leave the segment budget available to other keyspaces.
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(memory.available_permits(), 128);
            let global = mgr.dfs_concurrency.try_acquire().unwrap();
            drop(keyspace);
            assert!(futures::poll!(read.as_mut()).is_pending());
            assert_eq!(memory.available_permits(), 128);
            drop(global);
            assert!(futures::poll!(read.as_mut()).is_pending());
            drop(read);
            assert_eq!(mgr.core.dfs_concurrency.available_permits(), 0);
            assert_eq!(memory.available_permits(), 64);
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
                mgr.read_segment(
                    ident,
                    FileType::Sst,
                    0,
                    None,
                    None,
                    &mut read_at,
                    None,
                    true,
                ),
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
                0,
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
        if insert_main {
            mgr.core.fifo.read(ident, true).unwrap();
        } else {
            mgr.core.fifo.admit(ident, SHARED_MAIN_QUEUE).unwrap();
        }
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
            keyspace_isolation: None,
        };
        manifest
            .persist_to_path(dir.path())
            .expect("persist manifest");

        let manifest1 = Manifest::read_from_path(dir.path()).unwrap().unwrap();
        assert_eq!(manifest1, manifest);
        // Without keyspace caps the bytes match the format before they existed.
        assert_eq!(manifest.marshal().len(), U8_SIZE + I64_SIZE);

        // Queue 1 is the queue of group 100; queue 2 is in no group.
        let manifest = Manifest {
            main_queue_cap: 1024,
            keyspace_isolation: Some(KeyspaceIsolationManifest {
                small_queue_cap: 64,
                keyspace_queues: ReconciledKeyspaceQueues {
                    caps: HashMap::from([(1, 768), (2, 256)]),
                    group_keys: HashMap::from([(1, 100)]),
                },
            }),
        };
        manifest
            .persist_to_path(dir.path())
            .expect("persist manifest");
        let manifest1 = Manifest::read_from_path(dir.path()).unwrap().unwrap();
        assert_eq!(manifest1, manifest);
        assert_eq!(
            manifest.marshal().len(),
            U8_SIZE + I64_SIZE + I64_SIZE + U32_SIZE + 2 * MANIFEST_KEYSPACE_QUEUE_SIZE
        );

        // A truncated queue list must still fail even if extensions are allowed.
        let mut encoded = manifest.marshal();
        for len in U8_SIZE + I64_SIZE + 1..encoded.len() {
            assert!(Manifest::unmarshal(&encoded[..len]).is_err(), "len={}", len);
        }

        encoded.extend_from_slice(&[0xAB; MANIFEST_KEYSPACE_QUEUE_SIZE + 6]);
        assert_eq!(Manifest::unmarshal(&encoded).unwrap(), manifest);

        // A tail without keyspace queues still keeps the small queue cap.
        let manifest = Manifest {
            main_queue_cap: 0,
            keyspace_isolation: Some(KeyspaceIsolationManifest {
                small_queue_cap: 64,
                keyspace_queues: ReconciledKeyspaceQueues::default(),
            }),
        };
        let mut encoded = manifest.marshal();
        assert_eq!(Manifest::unmarshal(&encoded).unwrap(), manifest);
        encoded.extend_from_slice(b"future");
        assert_eq!(Manifest::unmarshal(&encoded).unwrap(), manifest);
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
            keyspace_isolation: None,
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
            keyspace_isolation: None,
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
                    0,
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
                    0,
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
                    .get_segment_handle(ident, FileType::Sst, 0, None, false, true)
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
            mgr.read_segment(
                ident,
                FileType::Sst,
                0,
                None,
                None,
                &mut read_at,
                None,
                true,
            ),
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
                0,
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
            .as_ref()
            .unwrap()
            .clone()
            .try_acquire_many_owned(200)
            .unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 200);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            0
        );

        let mgr_for_acquire = mgr.clone();
        let (pending_tx, pending_rx) = std::sync::mpsc::channel();
        let (permit_tx, permit_rx) = std::sync::mpsc::channel();
        let acquire_handle = mgr.runtime_handle().spawn(async move {
            let mut acquire = Box::pin(mgr_for_acquire.core.acquire_remote_read_memory(100));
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
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            100
        );

        // Shrinking the queue leaves admission at its high-water mark because
        // permits may still be in use. The active queue trim enforces the live cap.
        mgr.core.apply_queue_cap_limits_for_test(80, 1000).unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 400);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            100
        );

        drop(held);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            300
        );
        drop(growth_permit);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            400
        );

        mgr.core.apply_queue_cap_limits_for_test(250, 1000).unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 500);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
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
            .as_ref()
            .unwrap()
            .clone()
            .try_acquire_many_owned(200)
            .unwrap();
        mgr.core.segments.set_segment_data(
            cached_ident,
            FileSegmentData::in_memory(Bytes::from(vec![3; 200]), cached_permit),
        );
        mgr.core
            .fifo
            .admit(cached_ident, SHARED_MAIN_QUEUE)
            .unwrap();
        let mgr_for_flush = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { mgr_for_flush.flush_tasks(Duration::from_secs(5)).await })
            .unwrap();
        assert_eq!(mgr.core.local_segment_memory_cap(), 400);
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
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
                    .read_segment(
                        ident,
                        FileType::Sst,
                        0,
                        None,
                        None,
                        &mut read_at,
                        None,
                        true,
                    )
                    .await?;
                Ok::<_, Error>(buf)
            };
            let second = async move {
                let ident = FileSegmentIdent::new(2, 0, 200);
                let mut buf = [0; 200];
                let mut read_at = ReadAt::new(&mut buf, 0, false);
                mgr_for_second
                    .read_segment(
                        ident,
                        FileType::Sst,
                        0,
                        None,
                        None,
                        &mut read_at,
                        None,
                        true,
                    )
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
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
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
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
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
                .read_segment(
                    ident,
                    FileType::Sst,
                    0,
                    None,
                    None,
                    &mut read_at,
                    None,
                    true,
                )
                .await
                .unwrap();
            buf
        });

        let wait_deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            if mgr.core.loading_segments.users(&ident) >= 2 {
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
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
            256
        );
        assert_eq!(mgr.core.io_limiter.remote_read_total_bytes_consumed(), 65);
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
            .as_ref()
            .unwrap()
            .clone()
            .try_acquire_many_owned(10)
            .unwrap();
        Arc::get_mut(&mut mgr.core).unwrap().fifo.stop();

        let err = mgr
            .core
            .cache_segment(
                ident,
                0,
                FileSegmentData::in_memory(Bytes::from(vec![1; 10]), memory_permit),
            )
            .unwrap_err();
        assert!(format!("{err:?}").contains("send failed"));
        assert!(mgr.core.segments.get_segment(ident).is_none());
        assert_eq!(
            mgr.core
                .local_segment_memory_limiter
                .as_ref()
                .unwrap()
                .available_permits(),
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
                .read_segment(
                    ident,
                    FileType::Sst,
                    0,
                    None,
                    None,
                    &mut read_at,
                    None,
                    true,
                )
                .await
                .unwrap();
            buf
        });
        assert_eq!(buf, [7; 65]);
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
        // the latest configured small and main queue capacities.
        let mut sample = StoreUsageStats::default();
        sample.ia.data_size = 10 * GIB;
        sample.incomplete_shard_sample = true;
        mgr.notify_data_sizes(&sample, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 60);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 600);

        mgr.update_cache_capacity_config(None, None, None, Some(0.0), None)
            .unwrap();
        mgr.core.notify_total_data_size(0, 0, 0).unwrap();
        assert_eq!(mgr.core.small_queue_cap.load(Ordering::Relaxed), 60);
        assert_eq!(mgr.core.main_queue_cap.load(Ordering::Relaxed), 600);
    }

    fn capacity_options(mgr: &IaManager) -> (i64, DiskBudgetConfig, f64, ReadableSize) {
        (
            mgr.opts.mem_cap.load(),
            mgr.opts.disk_budget_config(),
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
        assert_eq!(options.disk_budget_config().disk_cap, disk_cap);
        assert_eq!(options.main_store_paths, vec![segment_path.clone()]);
        assert!(!segment_path.exists());

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap();
        assert!(segment_path.is_dir());
        assert_eq!(mgr.opts.disk_budget_config().disk_cap, disk_cap);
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
            // 200 cache + 400 other bytes on a 2000-byte disk, disk_cap 80%,
            // default max_disk_usage 85% (1700 bytes total watermark).
            mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(80.0))
                .unwrap();
            // Before restoration, use the raw percentage limit.
            assert_eq!(mgr.opts.main_queue_max_cap(2000, 1400, None).unwrap(), 1600);
            // Ready dynamic manager: min(disk_cap=1600, max_disk_usage(1700) - other(400) =
            // 1300) = 1300.
            mgr.notify_total_data_size(100 * GIB, 2000, 1400).unwrap();
            assert_eq!(
                mgr.cache_queue_capacities(),
                (100, if dynamic { 1300 } else { 1600 })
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
                (100, if dynamic { 1300 } else { 1600 })
            );

            // Other files grow to 1000 bytes (headroom = 1700 - 1000 = 700);
            // shrink by at most 400 per report (1300 -> 900 -> 700).
            for expected in if dynamic { [900, 700] } else { [1600, 1600] } {
                mgr.notify_total_data_size(100 * GIB, 2000, 600).unwrap();
                assert_eq!(mgr.cache_queue_capacities(), (100, expected));
            }
            // Absolute caps are also bounded by max_disk_usage in ready dynamic mode,
            // while fixed-capacity managers keep the raw absolute limit.
            mgr.update_cache_capacity(100_u64.into(), 1000_u64.into())
                .unwrap();
            for _ in 0..2 {
                mgr.notify_total_data_size(100 * GIB, 2000, 600).unwrap();
            }
            assert_eq!(
                mgr.cache_queue_capacities(),
                (100, if dynamic { 700 } else { 1000 })
            );
        }
    }

    #[test]
    fn test_legacy_disk_cap_70pct_survives_and_reports_disk_pressure() {
        let (_dir, mgr) = new_disk_capacity_test_manager(1000_u64.into(), true);
        // Legacy cluster config: disk-cap = 70%, default max-disk-usage = 0.85.
        mgr.update_cache_capacity(100_u64.into(), AbsoluteOrPercentSize::Percent(70.0))
            .unwrap();
        // TokenPocket-like state: 79% non-cache usage on a 10,000-byte disk (available
        // = 2100, cache = 0). Under old #6428 semantics this clamped to 0; with
        // max-disk-usage=0.85 it keeps 600 bytes (6%).
        mgr.notify_total_data_size(100 * GIB, 10_000, 2_100)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 600));
        let budget = mgr
            .opts
            .main_queue_disk_budget(10_000, 2_100, Some(0))
            .unwrap();
        let squeezed_ratio = IaManagerCore::compute_disk_pressure_ratio(budget, 100 * GIB as i64);
        // expected = min(desired, 7000) = 7000; suppressed = (7000 - 600) / 7000
        assert!((squeezed_ratio - (6_400.0 / 7_000.0)).abs() < 1e-6);
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Squeezed
        );

        // Non-cache crosses 85% (86% used -> available = 1400): budget clamps to 0 and
        // pressure = 1.0.
        for _ in 0..3 {
            mgr.notify_total_data_size(100 * GIB, 10_000, 1_400)
                .unwrap();
        }
        assert_eq!(mgr.cache_queue_capacities(), (64, 0));
        let starved_budget = mgr
            .opts
            .main_queue_disk_budget(10_000, 1_400, Some(0))
            .unwrap();
        assert_eq!(
            IaManagerCore::compute_disk_pressure_ratio(starved_budget, 100 * GIB as i64),
            1.0
        );
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Starved
        );

        // Raising max-disk-usage online to 0.90 restores 400 bytes of headroom.
        mgr.update_cache_capacity_config(None, None, Some(0.90), None, None)
            .unwrap();
        mgr.notify_total_data_size(100 * GIB, 10_000, 1_400)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 400));
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Squeezed
        );

        // When non-cache drops to 10% (available = 9000), disk_cap=70% is the binding
        // limit -> pressure = 0.0.
        mgr.notify_total_data_size(100 * GIB, 10_000, 9_000)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), (100, 7_000));
        let normal_budget = mgr
            .opts
            .main_queue_disk_budget(10_000, 9_000, Some(0))
            .unwrap();
        assert_eq!(
            IaManagerCore::compute_disk_pressure_ratio(normal_budget, 100 * GIB as i64),
            0.0
        );
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Normal
        );

        // Invalid online max-disk-usage updates are rejected without mutating state.
        let before = capacity_options(&mgr);
        for invalid in [0.0, -0.5, 1.05, f64::NAN, f64::INFINITY] {
            assert!(
                mgr.update_cache_capacity_config(
                    None,
                    Some(AbsoluteOrPercentSize::Percent(50.0)),
                    Some(invalid),
                    None,
                    None
                )
                .is_err()
            );
            assert_eq!(capacity_options(&mgr), before);
        }
        assert_eq!(mgr.opts.disk_budget_config().max_disk_usage, 0.90);
    }

    #[test]
    fn test_disk_budget_atomic_pair_and_shared_floor_and_log_rate_limit() {
        // 1. Atomic pair update (F1): swapping (20%, 0.95) <-> (80%, 0.70) on a
        // 1000-byte disk with 500 non-cache must ALWAYS yield effective_max_cap == 200,
        // never the torn 450 intermediate state.
        let (_dir, mgr) =
            new_disk_capacity_test_manager(AbsoluteOrPercentSize::Percent(20.0), true);
        mgr.update_cache_capacity_config(
            None,
            Some(AbsoluteOrPercentSize::Percent(20.0)),
            Some(0.95),
            None,
            None,
        )
        .unwrap();
        let mgr_writer = mgr.clone();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let barrier_writer = barrier.clone();
        let handle = std::thread::spawn(move || {
            barrier_writer.wait();
            for i in 0..2000 {
                let (cap, usage) = if i % 2 == 0 {
                    (AbsoluteOrPercentSize::Percent(80.0), 0.70)
                } else {
                    (AbsoluteOrPercentSize::Percent(20.0), 0.95)
                };
                mgr_writer
                    .update_cache_capacity_config(None, Some(cap), Some(usage), None, None)
                    .unwrap();
            }
        });
        barrier.wait();
        for _ in 0..2000 {
            let b = mgr.opts.main_queue_disk_budget(1000, 500, Some(0)).unwrap();
            assert!(
                (b.disk_cap == AbsoluteOrPercentSize::Percent(20.0) && b.max_disk_usage == 0.95)
                    || (b.disk_cap == AbsoluteOrPercentSize::Percent(80.0)
                        && b.max_disk_usage == 0.70)
            );
            assert_eq!(b.effective_max_cap, 200);
        }
        handle.join().unwrap();

        // 2. Shared-queue 256-segment floor pressure (F2): 1 GiB * 0.33 floors to 0,
        // but unconstrained shared queue keeps 256 segments (256 bytes here with
        // seg=1).
        mgr.update_cache_capacity_config(
            None,
            Some(AbsoluteOrPercentSize::Percent(70.0)),
            Some(0.85),
            Some(0.33),
            None,
        )
        .unwrap();
        // 1000-byte disk, max_disk_usage=0.85 -> disk_limit=850.
        // non_cache=722 -> headroom=128 (half of 256 floor) -> pressure=0.5, Squeezed.
        mgr.notify_total_data_size(1 * GIB, 1000, 278).unwrap();
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Squeezed
        );
        // non_cache=860 -> headroom=0 -> Starved (must NOT falsely recover to Normal).
        mgr.notify_total_data_size(1 * GIB, 1000, 140).unwrap();
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Starved
        );

        // 3. Log rate-limit 599s vs 600s boundary, immediate escalation, single
        //    recovery (F3).
        let mut log_state = DiskPressureLogState::default();
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Normal,
                100
            ),
            DiskPressureLogAction::None
        );
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Squeezed,
                100
            ),
            DiskPressureLogAction::Warn
        );
        // 599s later at same level: suppressed.
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Squeezed,
                699
            ),
            DiskPressureLogAction::None
        );
        // 600s later at same level: emits Warn.
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Squeezed,
                700
            ),
            DiskPressureLogAction::Warn
        );
        // Escalation Squeezed -> Starved 1s later: emits Warn immediately.
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Starved,
                701
            ),
            DiskPressureLogAction::Warn
        );
        // Recovery to Normal: emits Info once, then None on repeated Normal.
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Normal,
                702
            ),
            DiskPressureLogAction::Info
        );
        assert_eq!(
            IaManagerCore::evaluate_disk_pressure_log(
                &mut log_state,
                DiskPressureLevel::Normal,
                703
            ),
            DiskPressureLogAction::None
        );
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
                    0,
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
        mgr.update_cache_capacity_config(Some(300_u64.into()), None, None, None, None)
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
                None,
                Some(0.5),
                Some(ReadableSize(800)),
            )
            .unwrap_err();
            assert_eq!(capacity_options(&mgr), before);
        }
        mgr.update_cache_capacity_config(
            Some(u64::MAX.into()),
            Some(500_u64.into()),
            None,
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(capacity_options(&mgr), before);
        for mem_cap in [
            AbsoluteOrPercentSize::Percent(-1.0),
            AbsoluteOrPercentSize::Percent(f64::NAN),
        ] {
            mgr.update_cache_capacity_config(Some(mem_cap), None, None, None, None)
                .unwrap_err();
            assert_eq!(capacity_options(&mgr), before);
        }
        mgr.update_cache_capacity_config(None, Some(500_u64.into()), None, Some(f64::NAN), None)
            .unwrap_err();
        assert_eq!(capacity_options(&mgr), before);
        mgr.update_cache_capacity_config(
            None,
            Some(500_u64.into()),
            None,
            None,
            Some(ReadableSize(0)),
        )
        .unwrap_err();
        assert_eq!(capacity_options(&mgr), before);
        let err = mgr
            .update_cache_capacity_config(
                Some(0_u64.into()),
                Some(500_u64.into()),
                None,
                Some(0.5),
                Some(ReadableSize(800)),
            )
            .unwrap_err();
        assert!(err.to_string().contains("requires a restart"));
        assert_eq!(capacity_options(&mgr), before);
        assert_eq!(mgr.cache_queue_capacities(), (100, 1000));
    }

    #[test]
    fn test_main_refills_release_memory_with_fixed_small_queue_state() {
        for (dynamic, mem_cap) in [
            (false, 0_u64),
            (true, 0),
            (false, 64 << 20),
            (true, 64 << 20),
        ] {
            let dir = tempfile::tempdir().unwrap();
            Manifest {
                main_queue_cap: GIB as i64,
                keyspace_isolation: None,
            }
            .persist_to_path(dir.path())
            .unwrap();
            let bytes = Bytes::from(vec![7; 1 << 20]);
            let ident = FileSegmentIdent::new(42, 0, bytes.len() as u64);
            // Restore a main entry when the small queue is enabled at startup.
            if mem_cap > 0 {
                std::fs::write(dir.path().join(ident.local_filename()), &bytes).unwrap();
            }
            let fs = Arc::new(InMemFs::new());
            let options = IaManagerOptionsBuilder::default()
                .capacity(IaCapacity::MemoryAndDiskCap(
                    mem_cap.into(),
                    vec![dir.path().to_path_buf()],
                    GIB.into(),
                ))
                .segment_size(1 << 20)
                .dfs_concurrency(1, 1)
                .dynamic_capacity(dynamic)
                .build()
                .unwrap();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let mgr = IaManager::new(options, fs.clone(), None, runtime.into()).unwrap();
            assert_eq!(mgr.cache_queue_capacities().0, mem_cap as i64);
            let reader = mgr.clone();
            mgr.runtime_handle().block_on(async move {
                let mgr = reader;
                fs.create(42, bytes.clone(), Options::default())
                    .await
                    .unwrap();
                let mut buf = vec![0; bytes.len()];

                // Read before any report, then repeatedly refill the tracked main entry.
                mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
                for refill in 0..3 {
                    if mem_cap > 0 || refill > 0 {
                        mgr.main_store.remove(42, &ident.local_filename()).unwrap();
                    }
                    let file = tokio::time::timeout(
                        Duration::from_secs(5),
                        mgr.get_segment_handle(ident, FileType::Sst, 0, None, true, true),
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    .into_inner();
                    buf.fill(0);
                    file.read_at(&mut buf, 0).unwrap();
                    assert_eq!(buf.as_slice(), bytes.as_ref());
                    mgr.flush_tasks(Duration::from_secs(5)).await.unwrap();
                    assert_eq!(mgr.segments.memory_size(), 0);
                    assert_eq!(
                        mgr.local_segment_memory_limiter
                            .as_ref()
                            .unwrap()
                            .available_permits(),
                        mgr.local_segment_memory_cap() as usize
                    );
                    assert_eq!(
                        std::fs::read(dir.path().join(ident.local_filename())).unwrap(),
                        bytes
                    );
                }

                // Later reports preserve the small-queue state; cached data survives
                // remote removal.
                mgr.notify_total_data_size(64 * GIB, 0, 0).unwrap();
                assert_eq!(mgr.cache_queue_capacities().0, mem_cap as i64);
                fs.permanently_remove(42, Options::default()).await.unwrap();
                buf.fill(0);
                mgr.get_segment_handle(ident, FileType::Sst, 0, None, true, true)
                    .await
                    .unwrap()
                    .into_inner()
                    .read_at(&mut buf, 0)
                    .unwrap();
                assert_eq!(buf.as_slice(), bytes.as_ref());
            });
        }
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

        // Reject a segment larger than the two-byte buffer even when DFS is busy.
        let busy = mgr.dfs_concurrency.try_acquire().unwrap();
        let ident = FileSegmentIdent::new(1, 0, 3);
        let read = mgr.get_segment_handle(ident, FileType::Sst, 0, None, false, true);
        assert!(matches!(read.now_or_never(), Some(Err(Error::IaMgr(_)))));
        drop(busy);

        let before = capacity_options(&mgr);
        let err = mgr
            .update_cache_capacity_config(
                Some(64_u64.into()),
                Some(500_u64.into()),
                None,
                Some(0.5),
                Some(ReadableSize(800)),
            )
            .unwrap_err();
        assert!(err.to_string().contains("requires a restart"));
        assert_eq!(capacity_options(&mgr), before);
        mgr.update_cache_capacity(0_u64.into(), 1000_u64.into())
            .unwrap();
        mgr.update_cache_capacity_config(
            None,
            Some(AbsoluteOrPercentSize::Percent(50.0)),
            None,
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
                                    None,
                                )
                                .unwrap(),
                            1 => mgr
                                .update_cache_capacity_config(
                                    None,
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
        assert_eq!(
            opts.disk_budget_config().disk_cap,
            AbsoluteOrPercentSize::Percent(100.0)
        );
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
        mgr.update_cache_capacity_config(None, None, None, Some(0.5), None)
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
        mgr.update_cache_capacity_config(None, None, None, Some(0.1), None)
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

        mgr.update_cache_capacity_config(None, None, None, Some(0.75), None)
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
            mgr.update_cache_capacity_config(None, None, None, Some(f64::NAN), None)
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
        mgr.update_cache_capacity_config(None, None, None, Some(0.0), None)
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
        mgr.update_cache_capacity_config(None, None, None, Some(0.5), None)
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
        mgr.update_cache_capacity_config(None, None, None, Some(1.0), None)
            .unwrap();
        mgr.notify_total_data_size(20 * GIB, 0, 0).unwrap();
        assert_eq!(
            mgr.cache_queue_capacities(),
            (5 * GIB as i64, 20 * GIB as i64)
        );

        mgr.update_cache_capacity_config(None, None, None, Some(0.0), None)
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
        mgr.update_cache_capacity_config(None, None, None, Some(0.0), None)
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

    fn new_keyspace_isolation_test_manager(
        dir: &Path,
        disk_cap: AbsoluteOrPercentSize,
        keyspace_isolation: bool,
    ) -> IaManager {
        let options = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryAndDiskCap(
                100_u64.into(),
                vec![dir.to_path_buf()],
                disk_cap,
            ))
            .segment_size(1)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .keyspace_isolation(keyspace_isolation)
            .cache_cap_to_total_data_size_ratio(0.1)
            .cache_capacity_shrink_step(ReadableSize(1000 * GIB))
            .build()
            .unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap()
    }

    /// Leave cached segments on disk, as a previous process would.
    fn save_segments_from_previous_process(dir: &Path, idents: &[FileSegmentIdent]) {
        let mgr = new_keyspace_isolation_test_manager(dir, GIB.into(), false);
        for ident in idents {
            mgr.main_store
                .save(
                    ident.file_id,
                    &ident.local_filename(),
                    Bytes::from(vec![0; ident.size() as usize]),
                )
                .unwrap();
        }
    }

    #[derive(Default)]
    struct TestCacheConfigs {
        synced: AtomicBool,
        ratios: Mutex<HashMap<u32, f64>>,
        groups: Arc<KeyspaceCacheGroups>,
    }

    impl KeyspaceCacheConfigs for TestCacheConfigs {
        fn snapshot(&self) -> Option<KeyspaceCacheSnapshot> {
            self.synced
                .load(Ordering::Relaxed)
                .then(|| KeyspaceCacheSnapshot {
                    groups: self.cache_groups(),
                    ratios: Arc::new(self.ratios.lock().unwrap().clone()),
                })
        }

        fn cache_groups(&self) -> Arc<KeyspaceCacheGroups> {
            self.groups.clone()
        }
    }

    fn flush_fifo(mgr: &IaManager) {
        let sync = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            sync.flush_tasks(Duration::from_secs(5)).await.unwrap();
        });
    }

    fn get_queue_item(mgr: &IaManager, ident: FileSegmentIdent) -> Option<QueueItem> {
        let sync = mgr.clone();
        mgr.runtime_handle()
            .block_on(async move { sync.fifo.get_item(ident).await.unwrap() })
    }

    #[test]
    fn test_shared_ia_metadata_routes_reads_to_each_handle_keyspace() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = new_keyspace_isolation_test_manager(dir.path(), GIB.into(), true);
        mgr.restore_segment_keyspaces([]).unwrap();
        let fs = mgr.fs.clone();
        mgr.runtime_handle()
            .block_on(async move {
                fs.create(
                    1,
                    Bytes::from_static(b"ab"),
                    Options::default().with_type(FileType::Sst),
                )
                .await
            })
            .unwrap();
        let inner = Arc::new(IaFileInner {
            id: 1,
            size: 2,
            ftype: FileType::Sst,
            table_meta_off: 2,
            segment_offsets: vec![0, 1, 2],
            table_meta_file: Arc::new(InMemFile::new(1, Bytes::new())),
            mgr: mgr.clone(),
        });
        let first = IaFile::from_inner(inner.clone(), true, 501);
        let second = IaFile::from_inner(inner, true, 502);
        assert!(Arc::ptr_eq(first.inner(), second.inner()));
        assert_eq!(
            mgr.runtime_handle()
                .block_on(async move { first.read_async(0, 1).await })
                .unwrap()
                .as_ref(),
            b"a"
        );
        assert_eq!(
            mgr.runtime_handle()
                .block_on(async move { second.read_async(1, 1).await })
                .unwrap()
                .as_ref(),
            b"b"
        );
        flush_fifo(&mgr);
        assert_eq!(
            get_queue_item(&mgr, FileSegmentIdent::new(1, 0, 1))
                .unwrap()
                .keyspace_id(),
            501
        );
        assert_eq!(
            get_queue_item(&mgr, FileSegmentIdent::new(1, 1, 2))
                .unwrap()
                .keyspace_id(),
            502
        );
    }

    #[test]
    fn test_keyspace_isolation_counts_cache_hit_and_miss_by_keyspace_id() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = new_keyspace_isolation_test_manager(dir.path(), GIB.into(), true);
        mgr.restore_segment_keyspaces([]).unwrap();
        let fs = mgr.fs.clone();
        mgr.runtime_handle()
            .block_on(async move {
                fs.create(
                    1,
                    Bytes::from_static(b"ab"),
                    Options::default().with_type(FileType::Sst),
                )
                .await
            })
            .unwrap();
        let inner = Arc::new(IaFileInner {
            id: 1,
            size: 2,
            ftype: FileType::Sst,
            table_meta_off: 2,
            segment_offsets: vec![0, 2],
            table_meta_file: Arc::new(InMemFile::new(1, Bytes::new())),
            mgr: mgr.clone(),
        });
        let file = IaFile::from_inner(inner, true, 601);

        // The first read fetches the segment remotely and the second hits the
        // local cache.
        for _ in 0..2 {
            let file = file.clone();
            let data = mgr
                .runtime_handle()
                .block_on(async move { file.read_async(0, 2).await })
                .unwrap();
            assert_eq!(data.as_ref(), b"ab");
        }
        // Concurrent tests share the aggregate, but both outcomes are present.
        let rate = mgr.cache_hit_rate();
        assert!(rate > 0.0 && rate < 1.0);
        let label = ["601"];
        assert_eq!(
            ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS
                .with_label_values(&label)
                .get(),
            1
        );
        assert_eq!(
            ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_HIT
                .with_label_values(&label)
                .get(),
            1
        );
    }

    #[test]
    fn test_keyspace_isolation_restores_segment_keyspaces_after_shards_load() {
        let dir = tempfile::tempdir().unwrap();
        let first = FileSegmentIdent::new(1, 0, 10);
        let second = FileSegmentIdent::new(2, 0, 20);
        let orphan = FileSegmentIdent::new(3, 0, 30);
        save_segments_from_previous_process(dir.path(), &[first, second, orphan]);

        // The restart indexes the segments without queueing them, so reads
        // hit locally and reconciliation waits for the restore.
        let mgr = new_keyspace_isolation_test_manager(dir.path(), GIB.into(), true);
        for ident in [first, second, orphan] {
            assert!(mgr.contains_segment(ident));
            assert!(get_queue_item(&mgr, ident).is_none());
        }
        assert_eq!(mgr.fifo.main_queue_size(), None);
        let ratios = Arc::new(TestCacheConfigs::default());
        ratios.synced.store(true, Ordering::Relaxed);
        mgr.set_keyspace_cache_configs(ratios).unwrap();
        let caps = mgr.cache_queue_capacities();
        mgr.notify_keyspace_data_sizes(&HashMap::from([(301, GIB)]), &HashMap::new(), 0, 0)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), caps);

        // After shards load, owned segments join keyspace queues and orphans
        // are removed.
        mgr.restore_segment_keyspaces([(1, 301), (2, 302)]).unwrap();
        flush_fifo(&mgr);
        for ident in [first, second] {
            assert_eq!(get_queue_item(&mgr, ident).unwrap().pos, QueueItemPos::Main);
        }
        assert!(!mgr.contains_segment(orphan));
        assert_eq!(mgr.fifo.main_queue_size(), Some(30));
        assert_eq!(
            crate::metrics::ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE
                .with_label_values(&["302"])
                .get(),
            20
        );
    }

    #[test]
    fn test_keyspace_isolation_reconciles_after_ratios_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let first = FileSegmentIdent::new(1, 0, 10);
        let second = FileSegmentIdent::new(2, 0, 20);
        save_segments_from_previous_process(dir.path(), &[first, second]);
        let mgr = new_keyspace_isolation_test_manager(dir.path(), (500 * GIB).into(), true);
        mgr.restore_segment_keyspaces([(1, 401), (2, 402)]).unwrap();
        flush_fifo(&mgr);

        // No reconciliation without a ratio source, or before it syncs.
        let sizes = HashMap::from([(401, 800 * GIB), (402, 100 * GIB)]);
        let caps = mgr.cache_queue_capacities();
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), caps);
        let ratios = Arc::new(TestCacheConfigs::default());
        mgr.set_keyspace_cache_configs(ratios.clone()).unwrap();
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities(), caps);

        // A: 800 GiB * 0.5, B: 100 GiB * 0.2. The 420 GiB total fits disk-cap.
        *ratios.ratios.lock().unwrap() = HashMap::from([(401, 0.5), (402, 0.2)]);
        ratios.synced.store(true, Ordering::Relaxed);
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        flush_fifo(&mgr);
        assert_eq!(mgr.cache_queue_capacities().1, (420 * GIB) as i64);

        // A 210 GiB disk-cap halves the node total.
        mgr.update_cache_capacity(100_u64.into(), (210 * GIB).into())
            .unwrap();
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        flush_fifo(&mgr);
        assert_eq!(mgr.cache_queue_capacities().1, (210 * GIB) as i64);
        assert!(mgr.set_keyspace_cache_configs(ratios).is_err());
    }

    fn isolated_disk_manager(dir: &Path, budget: u64) -> IaManager {
        let opts = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::MemoryAndDiskCap(
                0_u64.into(),
                vec![dir.to_path_buf()],
                budget.into(),
            ))
            .segment_size(6 << 20)
            .dfs_concurrency(1, 1)
            .dynamic_capacity(true)
            .keyspace_isolation(true)
            .cache_cap_to_total_data_size_ratio(1.0)
            .build()
            .unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let mgr = IaManager::new(opts, Arc::new(InMemFs::new()), None, rt.into()).unwrap();
        let configs = Arc::new(TestCacheConfigs::default());
        configs.synced.store(true, Ordering::Relaxed);
        mgr.set_keyspace_cache_configs(configs).unwrap();
        mgr
    }

    fn reconcile_disk_caps(mgr: &IaManager, sizes: &HashMap<u32, u64>) -> HashMap<u32, i64> {
        mgr.notify_keyspace_data_sizes(sizes, &HashMap::new(), 0, 0)
            .unwrap();
        flush_fifo(mgr);
        mgr.fifo.reconciled_keyspace_queues().unwrap().caps
    }

    #[test]
    fn test_keyspace_isolation_enforces_max_disk_usage_and_pressure() {
        let dir = tempfile::tempdir().unwrap();
        let mib = 1_u64 << 20;
        let mgr = isolated_disk_manager(dir.path(), 40 * mib);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        let sizes = HashMap::from([(1_u32, 20 * mib), (2_u32, 20 * mib)]);
        // 100 MiB disk, default max_disk_usage = 0.85 -> disk_limit = 85 MiB.
        // Non-cache = 75 MiB (available = 25 MiB, cache = 0) -> headroom = 10 MiB.
        // Total wanted = 40 MiB, squeezed to 10 MiB (pressure = 0.75 -> Squeezed).
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 100 * mib, 25 * mib)
            .unwrap();
        flush_fifo(&mgr);
        let caps = mgr.fifo.reconciled_keyspace_queues().unwrap().caps;
        let total_cap: i64 = caps.values().sum();
        assert_eq!(total_cap, (10 * mib) as i64);
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Squeezed
        );

        // Non-cache crosses 85% (90 MiB used -> available = 10 MiB): headroom = 0 ->
        // Starved.
        mgr.update_cache_capacity_config(None, None, None, None, Some(ReadableSize(20 * mib)))
            .unwrap();
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 100 * mib, 10 * mib)
            .unwrap();
        flush_fifo(&mgr);
        let caps = mgr.fifo.reconciled_keyspace_queues().unwrap().caps;
        assert_eq!(caps.values().sum::<i64>(), 0);
        assert_eq!(
            mgr.core.disk_pressure_log.lock().unwrap().level,
            DiskPressureLevel::Starved
        );
    }

    fn fetch_disk_segment(mgr: &IaManager, key: u32, ident: FileSegmentIdent, create: bool) {
        let m = mgr.clone();
        mgr.runtime_handle().block_on(async move {
            if create {
                m.fs.create(
                    ident.file_id,
                    Bytes::from(vec![1; ident.size() as usize]),
                    Options::default().with_type(FileType::Sst),
                )
                .await
                .unwrap();
            }
            m.get_segment_handle(ident, FileType::Sst, key, None, false, true)
                .await
                .unwrap();
        });
        flush_fifo(mgr);
    }

    #[test]
    fn test_dynamic_capacity_uses_global_size_during_split_without_isolation() {
        let (_dir, mgr) = new_disk_capacity_test_manager((4 * GIB).into(), true);
        let mut stats = StoreUsageStats::default();
        stats.incomplete_shard_sample = true;
        stats.ia_data_size_by_keyspace.insert(1, 4 * GIB);
        for size in [2 * GIB, 3 * GIB] {
            stats.ia.data_size = size;
            mgr.notify_data_sizes(&stats, 0, 0).unwrap();
            assert_eq!(mgr.cache_queue_capacities().1, size as i64);
        }
    }

    #[test]
    fn test_keyspace_isolation_resumes_shrink_after_repeated_incomplete_samples() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = isolated_disk_manager(dir.path(), 2 * GIB);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        let mut stats = StoreUsageStats::default();
        stats.ia_data_size_by_keyspace = HashMap::from([(851, GIB), (852, GIB)]);
        mgr.notify_data_sizes(&stats, 0, 0).unwrap();
        flush_fifo(&mgr);
        let before = mgr.fifo.reconciled_keyspace_queues().unwrap().caps;
        assert_eq!(before[&851], GIB as i64);
        mgr.update_cache_capacity(0_u64.into(), GIB.into()).unwrap();
        stats.incomplete_shard_sample = true;
        for _ in 0..100 {
            mgr.notify_data_sizes(&stats, 0, 0).unwrap();
        }
        flush_fifo(&mgr);
        assert_eq!(mgr.fifo.reconciled_keyspace_queues().unwrap().caps, before);
        stats.incomplete_shard_sample = false;
        mgr.notify_data_sizes(&stats, 0, 0).unwrap();
        flush_fifo(&mgr);
        let after = mgr.fifo.reconciled_keyspace_queues().unwrap().caps;
        assert_eq!(after.values().sum::<i64>(), GIB as i64);
    }

    #[test]
    fn test_keyspace_isolation_manifest_does_not_credit_shared_bytes_twice() {
        let mib = 1_u64 << 20;
        let sizes = HashMap::from([(801, 60 * mib), (802, 60 * mib), (803, 40 * mib)]);
        let expected = HashMap::from([(801, (60 * mib) as i64), (803, (40 * mib) as i64)]);
        for (owner, shared) in [(801, true), (802, true), (802, false)] {
            let dir = tempfile::tempdir().unwrap();
            let files: Vec<_> = (10..15)
                .map(|id| FileSegmentIdent::new(id, 0, 5 * mib))
                .collect();
            {
                let mgr = isolated_disk_manager(dir.path(), 100 * mib);
                mgr.restore_segment_keyspaces([]).unwrap();
                flush_fifo(&mgr);
                reconcile_disk_caps(&mgr, &HashMap::from([(801, 60 * mib), (803, 40 * mib)]));
                assert_eq!(reconcile_disk_caps(&mgr, &sizes), expected);
                // Five files are cached by A before the shared-file owner is rediscovered.
                for &ident in &files {
                    fetch_disk_segment(&mgr, 801, ident, true);
                    assert!(mgr.is_segment_cached(ident));
                }
                mgr.core
                    .last_persist_manifest_time
                    .store(Instant::now_coarse().second() - 3600, Ordering::Relaxed);
                mgr.core.persist_manifest();
            }
            let mgr = isolated_disk_manager(dir.path(), 100 * mib);
            flush_fifo(&mgr);
            assert_eq!(
                mgr.fifo.reconciled_keyspace_queues().unwrap().caps,
                expected
            );
            let mut owners: Vec<_> = files.iter().map(|id| (id.file_id, owner)).collect();
            if shared {
                for id in &files {
                    owners.extend([(id.file_id, 801), (id.file_id, 802)]);
                }
            }
            mgr.restore_segment_keyspaces(owners).unwrap();
            flush_fifo(&mgr);
            assert!(files.iter().all(|&id| mgr.is_segment_cached(id)));
            mgr.update_cache_capacity_config(None, None, None, None, Some(ReadableSize(5 * mib)))
                .unwrap();
            for _ in 0..5 {
                assert_eq!(reconcile_disk_caps(&mgr, &sizes), expected);
            }
            if shared {
                // The reopened manager has an empty remote store. Both readers
                // must hit the local segments without repopulating them.
                for &id in &files {
                    assert!(mgr.is_segment_cached(id));
                    fetch_disk_segment(&mgr, 802, id, false);
                    fetch_disk_segment(&mgr, 801, id, false);
                }
            } else {
                assert!(files.iter().all(|&id| !mgr.is_segment_cached(id)));
            }
        }
    }

    #[test]
    fn test_keyspace_isolation_replacement_with_free_bytes() {
        check_replacement([811, 812], [0, 4]);
    }

    #[test]
    fn test_keyspace_isolation_partial_neighbor_allows_replacement() {
        // One extra MiB in B changes the shortfall from zero to one.
        check_replacement([813, 814], [2, 3]);
    }

    fn check_replacement([owner, neighbor]: [u32; 2], occupancies: [u64; 2]) {
        let mib = 1_u64 << 20;
        for occupied in occupancies {
            let busy = occupied > 0;
            let dir = tempfile::tempdir().unwrap();
            let mgr = isolated_disk_manager(dir.path(), 10 * mib);
            mgr.restore_segment_keyspaces([]).unwrap();
            flush_fifo(&mgr);
            let sizes = HashMap::from([(owner, 6 * mib), (neighbor, 4 * mib)]);
            let caps = reconcile_disk_caps(&mgr, &sizes);
            assert_eq!(
                (caps[&owner], caps[&neighbor]),
                ((6 * mib) as i64, (4 * mib) as i64)
            );
            let a = FileSegmentIdent::new(11, 0, 2 * mib);
            let b = FileSegmentIdent::new(12, 0, occupied.max(1) * mib);
            let incoming = FileSegmentIdent::new(13, 0, 6 * mib);
            fetch_disk_segment(&mgr, owner, a, true);
            if busy {
                fetch_disk_segment(&mgr, neighbor, b, true);
            }
            assert!(mgr.is_segment_cached(a));
            assert_eq!(mgr.is_segment_cached(b), busy);
            let misses =
                ENGINE_IA_REMOTE_READ_SEGMENT_CACHE_MISS.with_label_values(&[&owner.to_string()]);
            let before = misses.get();
            for i in 0..3 {
                fetch_disk_segment(&mgr, owner, incoming, i == 0);
            }
            assert_eq!(mgr.is_segment_cached(b), busy);
            assert!(mgr.is_segment_cached(incoming));
            assert!(!mgr.is_segment_cached(a));
            assert_eq!(misses.get() - before, 1);
        }
    }

    #[test]
    fn test_keyspace_isolation_split_keeps_share() {
        use crate::tests::collect_during_local_split;
        let (full, mut sample, restored) = collect_during_local_split();
        assert_eq!(full, restored);
        let dir = tempfile::tempdir().unwrap();
        let mgr = isolated_disk_manager(dir.path(), 2 * full);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        let before = reconcile_disk_caps(&mgr, &HashMap::from([(821, full), (822, full)]));
        assert_eq!(before[&821], full as i64);
        let steady = HashMap::from([(821, full), (822, 2 * full)]);
        assert_eq!(reconcile_disk_caps(&mgr, &steady), before);
        let partial = sample.ia_data_size_by_keyspace.values().copied().sum();
        sample.ia_data_size_by_keyspace = HashMap::from([(821, partial), (822, 2 * full)]);
        sample.ia_files_by_keyspace.clear();
        mgr.notify_data_sizes(&sample, 0, 0).unwrap();
        flush_fifo(&mgr);
        let mut last = mgr.fifo.reconciled_keyspace_queues().unwrap().caps;
        assert_eq!(last, before);
        for _ in 0..100 {
            last = reconcile_disk_caps(&mgr, &steady);
        }
        assert_eq!(last, before, "local split must not lose capacity");

        // A subsequent complete sample must still be applied.
        sample.incomplete_shard_sample = false;
        sample.ia_data_size_by_keyspace = HashMap::from([(822, 2 * full)]);
        mgr.notify_data_sizes(&sample, 0, 0).unwrap();
        flush_fifo(&mgr);
        let after = mgr.fifo.reconciled_keyspace_queues().unwrap().caps;
        assert!(after.get(&821).copied().unwrap_or_default() < before[&821]);
        assert!(after[&822] > before[&822]);
    }

    #[test]
    fn test_keyspace_isolation_restart_keeps_unused_share() {
        let dir = tempfile::tempdir().unwrap();
        let ratios = Arc::new(TestCacheConfigs::default());
        *ratios.ratios.lock().unwrap() = HashMap::from([(501, 0.2), (502, 0.2)]);
        ratios.synced.store(true, Ordering::Relaxed);
        let keyspace_caps = || {
            [501, 502].map(|keyspace_id| {
                crate::metrics::ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY
                    .with_label_values(&[&keyspace_id.to_string()])
                    .get()
            })
        };
        let gib = GIB as i64;
        // A wants 200 GiB and B 100 GiB on a 200 GiB node. A had its share
        // first, so the first-come split gives A 150 and B 50.
        let sizes = HashMap::from([(501, 1000 * GIB), (502, 500 * GIB)]);
        {
            let mgr = new_keyspace_isolation_test_manager(dir.path(), (200 * GIB).into(), true);
            mgr.restore_segment_keyspaces([]).unwrap();
            flush_fifo(&mgr);
            mgr.set_keyspace_cache_configs(ratios.clone()).unwrap();
            mgr.notify_keyspace_data_sizes(
                &HashMap::from([(501, 500 * GIB)]),
                &HashMap::new(),
                0,
                0,
            )
            .unwrap();
            mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
                .unwrap();
            flush_fifo(&mgr);
            assert_eq!(keyspace_caps(), [150 * gib, 50 * gib]);
            // Skip the persist interval so the manifest is written now.
            mgr.core
                .last_persist_manifest_time
                .store(Instant::now_coarse().second() - 3600, Ordering::Relaxed);
            mgr.core.persist_manifest();
        }

        // After a restart B has no cached segment, yet keeps its share.
        for keyspace_id in ["501", "502"] {
            crate::metrics::ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY
                .with_label_values(&[keyspace_id])
                .set(0);
        }
        let mgr = new_keyspace_isolation_test_manager(dir.path(), (200 * GIB).into(), true);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        mgr.set_keyspace_cache_configs(ratios).unwrap();
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        flush_fifo(&mgr);
        assert_eq!(keyspace_caps(), [150 * gib, 50 * gib]);
    }

    #[test]
    fn test_keyspace_isolation_restart_keeps_small_queue_cap() {
        let dir = tempfile::tempdir().unwrap();
        let mib = 1 << 20;
        let new_mgr = |keyspace_isolation: bool| {
            let options = IaManagerOptionsBuilder::default()
                .capacity(IaCapacity::MemoryAndDiskCap(
                    GIB.into(),
                    vec![dir.path().to_path_buf()],
                    (90 * GIB).into(),
                ))
                .segment_size(mib)
                .dfs_concurrency(1, 1)
                .dynamic_capacity(true)
                .keyspace_isolation(keyspace_isolation)
                .cache_cap_to_total_data_size_ratio(0.2)
                .build()
                .unwrap();
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .unwrap();
            IaManager::new(options, Arc::new(InMemFs::new()), None, runtime.into()).unwrap()
        };
        // A has 500 GiB of IA data at ratio 0.01 and B 1 GiB at the global
        // 0.2. The small queue is sized from all IA data, so it reaches the
        // 1 GiB mem-cap while the keyspace caps sum to about 5 GiB.
        let ratios = Arc::new(TestCacheConfigs::default());
        *ratios.ratios.lock().unwrap() = HashMap::from([(501, 0.01)]);
        ratios.synced.store(true, Ordering::Relaxed);
        {
            let mgr = new_mgr(true);
            mgr.restore_segment_keyspaces([]).unwrap();
            flush_fifo(&mgr);
            mgr.set_keyspace_cache_configs(ratios).unwrap();
            let sizes = HashMap::from([(501, 500 * GIB), (502, GIB)]);
            mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
                .unwrap();
            flush_fifo(&mgr);
            assert_eq!(mgr.cache_queue_capacities().0, GIB as i64);
            // Skip the persist interval so the manifest is written now.
            mgr.core
                .last_persist_manifest_time
                .store(Instant::now_coarse().second() - 3600, Ordering::Relaxed);
            mgr.core.persist_manifest();
        }

        // After a restart, a cold 128 MiB read before the first
        // reconciliation still fits the small queue, also with isolation off.
        for keyspace_isolation in [true, false] {
            let mgr = new_mgr(keyspace_isolation);
            assert_eq!(mgr.cache_queue_capacities().0, GIB as i64);
            let ident = FileSegmentIdent::new(1, 0, 128 * mib as u64);
            assert!(!mgr.is_segment_cached(ident));
            fetch_disk_segment(&mgr, 502, ident, true);
        }
    }

    #[test]
    fn test_keyspace_isolation_first_persist_waits_for_keyspace_queues() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = new_keyspace_isolation_test_manager(dir.path(), (200 * GIB).into(), true);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        let ratios = Arc::new(TestCacheConfigs::default());
        *ratios.ratios.lock().unwrap() = HashMap::from([(501, 0.2)]);
        ratios.synced.store(true, Ordering::Relaxed);
        mgr.set_keyspace_cache_configs(ratios).unwrap();
        mgr.core
            .last_persist_manifest_time
            .store(Instant::now_coarse().second() - 3600, Ordering::Relaxed);
        let read_manifest = || Manifest::read_from_path(&mgr.main_store_paths()[0]).unwrap();

        // Queue many reads so the FIFO applies the first reconcile only after
        // the notify below has tried to persist.
        for start_off in 0..100_000 {
            mgr.fifo
                .read(FileSegmentIdent::new(1, start_off, start_off + 1), false)
                .unwrap();
        }
        let sizes = HashMap::from([(501, 100 * GIB)]);
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        assert!(read_manifest().is_none_or(|m| m.keyspace_isolation.is_some()));

        // Once the reconcile is applied, the next notify writes the tail.
        flush_fifo(&mgr);
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        assert!(read_manifest().unwrap().keyspace_isolation.is_some());
    }

    #[test]
    fn test_keyspace_isolation_admission_before_restore_counts_scanned_segments() {
        let dir = tempfile::tempdir().unwrap();
        let scanned = FileSegmentIdent::new(1, 0, 10);
        save_segments_from_previous_process(dir.path(), &[scanned]);
        let mgr = new_keyspace_isolation_test_manager(dir.path(), 10_u64.into(), true);

        let admit = |ident: FileSegmentIdent| {
            let memory_permit = Arc::new(tokio::sync::Semaphore::new(1))
                .try_acquire_owned()
                .unwrap();
            mgr.segments.set_segment_data(
                ident,
                FileSegmentData::in_memory(Bytes::from_static(b"x"), memory_permit),
            );
            mgr.fifo.admit(ident, 701).unwrap();
            flush_fifo(&mgr);
        };
        // Cold reads push a segment from the small queue into the ghost
        // history, so its next admission goes to main.
        let ident = FileSegmentIdent::new(2, 0, 1);
        admit(ident);
        let mut start_off = 0;
        while get_queue_item(&mgr, ident).is_some() {
            assert!(start_off < 1000);
            admit(FileSegmentIdent::new(3, start_off, start_off + 1));
            start_off += 1;
        }

        // `init` counts the scanned 10 bytes against the 10-byte disk cap
        // before restore, so the recovery read cannot write to disk.
        admit(ident);
        assert!(get_queue_item(&mgr, ident).is_none());
        assert!(!mgr.contains_segment(ident));
        assert!(mgr.contains_segment(scanned));
    }

    #[test]
    fn test_keyspace_ratio_change_keeps_small_queue_cap() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = new_keyspace_isolation_test_manager(dir.path(), (500 * GIB).into(), true);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        let ratios = Arc::new(TestCacheConfigs::default());
        *ratios.ratios.lock().unwrap() = HashMap::from([(401, 0.5), (402, 0.2)]);
        ratios.synced.store(true, Ordering::Relaxed);
        mgr.set_keyspace_cache_configs(ratios.clone()).unwrap();
        let sizes = HashMap::from([(401, 800 * GIB), (402, 100 * GIB)]);
        // The small queue moves toward its target one bounded step per round.
        for _ in 0..100 {
            mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
                .unwrap();
        }
        let small_cap = mgr.cache_queue_capacities().0;

        // Lowering keyspace 401's ratio must not resize the small queue that
        // keyspace 402 shares.
        ratios.ratios.lock().unwrap().insert(401, 0.1);
        mgr.notify_keyspace_data_sizes(&sizes, &HashMap::new(), 0, 0)
            .unwrap();
        assert_eq!(mgr.cache_queue_capacities().0, small_cap);
    }

    #[test]
    fn test_keyspace_isolation_trims_small_queue_when_data_shrinks() {
        let dir = tempfile::tempdir().unwrap();
        let mgr = new_keyspace_isolation_test_manager(dir.path(), (500 * GIB).into(), true);
        mgr.restore_segment_keyspaces([]).unwrap();
        flush_fifo(&mgr);
        let ratios = Arc::new(TestCacheConfigs::default());
        ratios.synced.store(true, Ordering::Relaxed);
        mgr.set_keyspace_cache_configs(ratios).unwrap();
        for (size, expected) in [(5000, 100), (100, 64), (5000, 100)] {
            mgr.notify_keyspace_data_sizes(
                &HashMap::from([(401, size * GIB)]),
                &HashMap::new(),
                0,
                0,
            )
            .unwrap();
            flush_fifo(&mgr);
            assert_eq!(mgr.cache_queue_capacities().0, expected);
        }
    }

    #[test]
    fn test_keyspace_caps_preserve_sub_gib_ratio() {
        let sizes = HashMap::from([(1, 4 * GIB), (2, GIB / 2), (3, 1)]);
        let wanted = IaManagerCore::wanted_keyspace_caps(&sizes, |_| Some(0.2), 0.1);
        assert_eq!(wanted[&1], (4 * GIB / 5) as i64);
        assert_eq!(wanted[&2], (GIB / 10) as i64);
        assert_eq!(wanted[&3], 0);
    }

    #[test]
    fn test_wanted_keyspace_caps_use_keyspace_or_global_ratio() {
        let gib = GIB as i64;
        let sizes = HashMap::from([(1, 800 * GIB), (2, 100 * GIB), (3, 10 * GIB)]);
        let ratios = HashMap::from([(1, 0.5), (2, 0.2)]);
        // Keyspace 3 uses the global ratio.
        let wanted =
            IaManagerCore::wanted_keyspace_caps(&sizes, |id| ratios.get(&id).copied(), 0.1);
        assert_eq!(
            wanted,
            HashMap::from([(1, 400 * gib), (2, 20 * gib), (3, gib)])
        );
    }

    #[test]
    fn test_cache_group_counts_shared_files_once() {
        // Instance 1 and branch 2 share file 10, which instance 1 splits into
        // two shards. Keyspace 3 is not grouped.
        let groups = KeyspaceCacheGroups {
            queue_ids: HashMap::from([(1, 1), (2, 1)]),
            group_keys: HashMap::from([(1, 100)]),
        };
        let files = |list: &[(u64, u64)]| -> IaFileSizes { list.to_vec().into() };
        let keyspace_files = HashMap::from([
            (
                1,
                vec![
                    files(&[(10, 60 * GIB), (11, 40 * GIB)]),
                    files(&[(10, 40 * GIB)]),
                ],
            ),
            (2, vec![files(&[(10, 100 * GIB), (12, 60 * GIB)])]),
            (3, vec![files(&[(13, 10 * GIB)])]),
        ]);
        let sizes = HashMap::from([(1, 140 * GIB), (2, 160 * GIB), (3, 10 * GIB)]);

        // Queue 1 holds the 200 GiB of distinct files of the group.
        let queue_sizes = IaManagerCore::queue_data_sizes(&sizes, &groups, &keyspace_files);
        assert_eq!(queue_sizes, HashMap::from([(1, 200 * GIB), (3, 10 * GIB)]));
    }

    #[test]
    fn test_keyspace_isolation_takes_effect_only_with_dynamic_capacity() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let new_mgr = |dynamic_capacity: bool| {
            let options = IaManagerOptionsBuilder::default()
                // With 1-byte segments, a 1 GiB disk cap made the fixed-capacity
                // manager allocate 24 GiB at startup; a tiny cap is enough here.
                .capacity(IaCapacity::MemoryAndDiskCap(
                    100_u64.into(),
                    vec![dir.path().to_path_buf()],
                    1024_u64.into(),
                ))
                .segment_size(1)
                .dfs_concurrency(1, 1)
                .dynamic_capacity(dynamic_capacity)
                .keyspace_isolation(true)
                .build()
                .unwrap();
            IaManager::new(
                options,
                Arc::new(InMemFs::new()),
                None,
                runtime.handle().clone().into(),
            )
            .unwrap()
        };

        // Fixed capacity ignores the setting and keeps the shared queue.
        let mgr = new_mgr(false);
        assert!(!mgr.keyspace_isolation_enabled());
        drop(mgr);

        let mgr = new_mgr(true);
        assert!(mgr.keyspace_isolation_enabled());
    }
}
