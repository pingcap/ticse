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
//! An *Single-Threading* implementation of S3-FIFO algorithm.

use std::{
    cell::Cell,
    cmp,
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use tikv_util::{
    memory::{MemoryLimiter, MemoryLimiterGuard},
    sys::thread::StdThreadBuildWrapper,
    time::UnixSecs,
    worker_pool::WorkerPoolHandle,
};

#[cfg(feature = "debug-trace-ia-segments")]
use crate::ia::debug::*;
use crate::{
    ia::{
        manager::{
            KeyspaceCacheConfigs, KeyspaceCacheGroups, MAIN_QUEUE_MIN_SEGMENT_COUNT,
            SegmentDataContext,
        },
        memory::MemoryReclaim,
        types::{FileSegmentData, FileSegmentIdent, InMemSegmentData},
    },
    metrics::{
        ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY, ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE,
        ENGINE_IA_MAIN_QUEUE_CAPACITY, ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE,
    },
    table::{Error, Result},
};

// Limit blocking-task fanout during a large capacity trim.
const MAIN_STORE_REMOVE_BATCH_SIZE: usize = 1024;
// Pinned readers may prevent any release. Bound each pressure pass so cache
// hits and other FIFO work are not starved while admission fails fast.
const MEMORY_RECLAIM_MAX_STEPS: usize = 1024;
/// Keyspace ID of the single main queue used when keyspace isolation is
/// disabled. Keyspace IDs are 24-bit, so it never collides with a real one.
pub(crate) const SHARED_MAIN_QUEUE: u32 = u32::MAX;

/// Keyspace main queues after the last reconciliation, saved in the manifest.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ReconciledKeyspaceQueues {
    pub(crate) caps: HashMap<u32, i64>,
    /// Group key of each group queue, so a restart can tell which queue a
    /// group used even if the group's queue ID changed while the store was
    /// down.
    pub(crate) group_keys: HashMap<u32, u64>,
}

/// A simple wrapper for `S3Fifo`.
pub(crate) struct S3FifoHandle {
    task_tx: crossbeam::channel::Sender<FifoTask>,
    handle: Option<JoinHandle<()>>,
    main_queue_size: Arc<AtomicI64>,
    restore_finished: Arc<AtomicBool>,
    reconciled_keyspace_queues: Arc<Mutex<Option<ReconciledKeyspaceQueues>>>,
    /// Source of keyspace cache configs, set once. Keyspace queues are not
    /// reconciled until it is set and synced.
    pub(crate) keyspace_cache_configs: Arc<OnceLock<Arc<dyn KeyspaceCacheConfigs>>>,
}

impl S3FifoHandle {
    /// `small_cap` can be `0` to disable the small queue.
    /// `memory_capacity` bounds eager metadata relative to the memory-store
    /// retention budget.
    pub(crate) fn new(
        small_cap: Arc<AtomicI64>,
        main_cap: Arc<AtomicI64>,
        item_size: i64,
        freq_update_interval: Duration,
        runtime: WorkerPoolHandle,
        segment_data_ctx: SegmentDataContext,
        memory_capacity: Option<u64>,
    ) -> Self {
        let (task_tx, task_rx) = crossbeam::channel::unbounded();
        let mut fifo = S3Fifo::new(
            small_cap,
            main_cap,
            item_size,
            freq_update_interval,
            task_tx.clone(),
            task_rx,
            runtime,
            segment_data_ctx,
            memory_capacity,
        );
        let main_queue_size = fifo.queue_state.main_queue_size.clone();
        let reconciled_keyspace_queues = fifo.reconciled_keyspace_queues.clone();
        let keyspace_cache_configs = fifo.keyspace_cache_configs.clone();
        let handle = std::thread::Builder::new()
            .name("s3fifo".to_string())
            .spawn_wrapper(move || fifo.run())
            .unwrap();
        Self {
            task_tx,
            handle: Some(handle),
            main_queue_size,
            restore_finished: Arc::new(AtomicBool::new(false)),
            reconciled_keyspace_queues,
            keyspace_cache_configs,
        }
    }

    pub(crate) fn stop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.task_tx.send(FifoTask::Stop).unwrap();
            handle.join().unwrap();
            info!("s3fifo stopped");
        }
    }

    /// Record access to an existing queue item, or restore a main-store item
    /// when `insert_main` is true. Ordinary reads never insert new items.
    pub(crate) fn read(&self, ident: FileSegmentIdent, insert_main: bool) -> Result<()> {
        self.task_tx
            .send(FifoTask::Read { ident, insert_main })
            .map_err(|e| Error::IaMgr(format!("read: send failed: {ident}: {e:?}")))?;
        Ok(())
    }

    /// Admit newly fetched remote data, including refills of tracked main
    /// entries. A new item joins the main queue of `keyspace_id`; a tracked
    /// item keeps the keyspace that first admitted it.
    pub(crate) fn admit(&self, ident: FileSegmentIdent, keyspace_id: u32) -> Result<()> {
        self.task_tx
            .send(FifoTask::Admit { ident, keyspace_id })
            .map_err(|e| Error::IaMgr(format!("admit: send failed: {ident}: {e:?}")))?;
        Ok(())
    }

    /// Insert restored main-store segments into their keyspace queues, and
    /// remove segments without a keyspace. A queue with a persisted cap is
    /// trimmed to it; any other queue starts with a capacity that retains its
    /// restored segments.
    pub(crate) fn restore_keyspaces(
        &self,
        segments: Vec<(FileSegmentIdent, Option<u32>)>,
        alternatives: HashMap<u64, Vec<u32>>,
    ) -> Result<()> {
        self.task_tx
            .send(FifoTask::RestoreKeyspaces(segments, alternatives))
            .map_err(|e| Error::IaMgr(format!("restore keyspaces: send failed: {e:?}")))?;
        Ok(())
    }

    /// Merge the queues of grouped keyspaces into their group queues, then
    /// move keyspace main-queue capacities toward their targets and trim.
    /// Each shrinking queue contributes up to `shrink_step` to a node-wide
    /// allowance. Queues split it in proportion to their excess above target,
    /// so one queue may shrink by more than `shrink_step`. A keyspace missing
    /// from `wanted` moves toward zero. `main_queue_max_cap` is the disk
    /// budget that bounds the cached bytes of all keyspace queues.
    pub(crate) fn reconcile_keyspace_caps(
        &self,
        groups: Arc<KeyspaceCacheGroups>,
        wanted: HashMap<u32, i64>,
        target_total: i64,
        shrink_step: i64,
        main_queue_max_cap: i64,
    ) -> Result<()> {
        self.task_tx
            .send(FifoTask::ReconcileKeyspaceCaps {
                groups,
                wanted,
                target_total,
                shrink_step,
                main_queue_max_cap,
            })
            .map_err(|e| Error::IaMgr(format!("reconcile keyspace caps: send failed: {e:?}")))?;
        Ok(())
    }

    /// Keyspace main queues after the last reconciliation, or the ones loaded
    /// from the manifest until the first reconciliation. `None` before both.
    pub(crate) fn reconciled_keyspace_queues(&self) -> Option<ReconciledKeyspaceQueues> {
        self.reconciled_keyspace_queues.lock().unwrap().clone()
    }

    /// Load the keyspace queues persisted before a restart. Until the first
    /// reconciliation, only they admit into main, up to their persisted caps.
    /// That reconciliation moves them to their groups' queues and resets the
    /// keyspace queues to their caps before it splits.
    pub(crate) fn load_keyspace_queues(&self, queues: ReconciledKeyspaceQueues) -> Result<()> {
        self.task_tx
            .send(FifoTask::LoadKeyspaceQueues(queues))
            .map_err(|e| Error::IaMgr(format!("load keyspace queues: send failed: {e:?}")))?;
        Ok(())
    }

    /// Count the main-store segments scanned at startup toward the disk
    /// budget `main_queue_max_cap` until `restore_keyspaces` queues them.
    pub(crate) fn start_restore(
        &self,
        unrestored_size: i64,
        main_queue_max_cap: i64,
    ) -> Result<()> {
        self.task_tx
            .send(FifoTask::StartRestore {
                unrestored_size,
                main_queue_max_cap,
            })
            .map_err(|e| Error::IaMgr(format!("start restore: send failed: {e:?}")))?;
        Ok(())
    }

    /// Sample cache size after startup restoration, without waiting for queued
    /// tasks or asynchronous file writes and deletions.
    pub(crate) fn main_queue_size(&self) -> Option<u64> {
        self.restore_finished
            .load(Ordering::Acquire)
            .then(|| self.main_queue_size.load(Ordering::Relaxed).max(0) as u64)
    }

    /// Publish readiness after all preceding startup restoration requests.
    pub(crate) fn finish_restore(&self) -> Result<()> {
        self.task_tx
            .send(FifoTask::FinishRestore(self.restore_finished.clone()))
            .map_err(|e| Error::IaMgr(format!("finish restore: send failed: {e:?}")))?;
        Ok(())
    }

    /// Run one bounded eviction pass against actual charged usage.
    pub(crate) async fn reclaim_memory(&self, target: MemoryReclaim) -> Result<()> {
        let (done, wait) = tokio::sync::oneshot::channel();
        self.task_tx
            .send(FifoTask::ReclaimMemory { target, done })
            .map_err(|e| Error::IaMgr(format!("reclaim memory: {e}")))?;
        wait.await
            .map_err(|e| Error::IaMgr(format!("reclaim memory: {e}")))
    }

    /// Reclaim and reserve within one bounded pass. The reply owns the quota
    /// until the caller receives it; cancellation drops any unused guard.
    pub(crate) async fn acquire_memory(
        &self,
        limiter: MemoryLimiter,
        bytes: u64,
    ) -> Result<MemoryLimiterGuard> {
        let (done, wait) = tokio::sync::oneshot::channel();
        self.task_tx
            .send(FifoTask::AcquireMemory {
                limiter,
                bytes,
                done,
            })
            .map_err(|e| Error::IaMgr(format!("acquire memory: {e}")))?;
        wait.await
            .map_err(|e| Error::IaMgr(format!("acquire memory: {e}")))?
    }

    pub(crate) fn trim_to_capacity(&self) -> Result<()> {
        self.task_tx
            .send(FifoTask::TrimToCapacity)
            .map_err(|e| Error::IaMgr(format!("trim to capacity: send failed: {e:?}")))?;
        Ok(())
    }
}

#[cfg(any(test, feature = "testexport"))]
impl S3FifoHandle {
    pub(crate) async fn get_item(&self, ident: FileSegmentIdent) -> Result<Option<QueueItem>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = Box::new(move |x| {
            let _ = tx.send(x);
        });
        self.task_tx
            .send(FifoTask::GetItem { ident, cb })
            .map_err(|e| Error::IaMgr(format!("get_item: send failed: {ident}: {e:?}")))?;
        Ok(rx.await.unwrap())
    }

    pub(crate) async fn flush_tasks(&self) -> Result<usize /* pending_tasks */> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cb = Box::new(move |pending_tasks: usize| {
            let _ = tx.send(pending_tasks);
        });
        self.task_tx
            .send(FifoTask::Flush(cb))
            .map_err(|e| Error::IaMgr(format!("flush_tasks: send failed: {e:?}")))?;
        Ok(rx.await.unwrap())
    }
}

impl Drop for S3FifoHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

enum FifoTask {
    Admit {
        ident: FileSegmentIdent,
        keyspace_id: u32,
    },
    Read {
        ident: FileSegmentIdent,
        insert_main: bool,
    },
    TrimToCapacity,
    ReclaimMemory {
        target: MemoryReclaim,
        done: tokio::sync::oneshot::Sender<()>,
    },
    AcquireMemory {
        limiter: MemoryLimiter,
        bytes: u64,
        done: tokio::sync::oneshot::Sender<Result<MemoryLimiterGuard>>,
    },
    FinishRestore(Arc<AtomicBool>),
    LoadKeyspaceQueues(ReconciledKeyspaceQueues),
    StartRestore {
        unrestored_size: i64,
        main_queue_max_cap: i64,
    },
    RestoreKeyspaces(Vec<(FileSegmentIdent, Option<u32>)>, HashMap<u64, Vec<u32>>),
    ReconcileKeyspaceCaps {
        groups: Arc<KeyspaceCacheGroups>,
        wanted: HashMap<u32, i64>,
        target_total: i64,
        shrink_step: i64,
        main_queue_max_cap: i64,
    },
    SavedToMainStore(FileSegmentIdent, Arc<()> /* task counter */),
    Stop,

    #[cfg(any(test, feature = "testexport"))]
    GetItem {
        ident: FileSegmentIdent,
        cb: Box<dyn FnOnce(Option<QueueItem>) + Send>,
    },
    #[cfg(any(test, feature = "testexport"))]
    Flush(Box<dyn FnOnce(usize /* pending_tasks */) + Send>),
}

impl fmt::Debug for FifoTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FifoTask::Admit { ident, keyspace_id } => f
                .debug_struct("Admit")
                .field("ident", ident)
                .field("keyspace_id", keyspace_id)
                .finish(),
            FifoTask::Read { ident, insert_main } => f
                .debug_struct("Read")
                .field("ident", ident)
                .field("insert_main", insert_main)
                .finish(),
            FifoTask::TrimToCapacity => f.debug_struct("TrimToCapacity").finish(),
            FifoTask::ReclaimMemory { target, .. } => f
                .debug_struct("ReclaimMemory")
                .field("target", target)
                .finish(),
            FifoTask::AcquireMemory { bytes, .. } => {
                f.debug_tuple("AcquireMemory").field(bytes).finish()
            }
            FifoTask::FinishRestore(_) => f.debug_struct("FinishRestore").finish(),
            FifoTask::LoadKeyspaceQueues(queues) => f
                .debug_struct("LoadKeyspaceQueues")
                .field("queues", queues)
                .finish(),
            FifoTask::StartRestore {
                unrestored_size,
                main_queue_max_cap,
            } => f
                .debug_struct("StartRestore")
                .field("unrestored_size", unrestored_size)
                .field("main_queue_max_cap", main_queue_max_cap)
                .finish(),
            FifoTask::RestoreKeyspaces(segments, _) => f
                .debug_struct("RestoreKeyspaces")
                .field("segments", &segments.len())
                .finish(),
            FifoTask::ReconcileKeyspaceCaps {
                groups,
                wanted,
                target_total,
                shrink_step,
                main_queue_max_cap,
            } => f
                .debug_struct("ReconcileKeyspaceCaps")
                .field("groups", groups)
                .field("wanted", wanted)
                .field("target_total", target_total)
                .field("shrink_step", shrink_step)
                .field("main_queue_max_cap", main_queue_max_cap)
                .finish(),
            FifoTask::SavedToMainStore(ident, _) => f
                .debug_struct("SavedToMainStore")
                .field("ident", ident)
                .finish(),
            FifoTask::Stop => f.debug_struct("Stop").finish(),

            #[cfg(any(test, feature = "testexport"))]
            FifoTask::GetItem { ident, cb: _ } => {
                f.debug_struct("GetItem").field("ident", ident).finish()
            }
            #[cfg(any(test, feature = "testexport"))]
            FifoTask::Flush(..) => f.debug_struct("Flush").finish(),
        }
    }
}

struct S3Fifo {
    queue_state: QueueState,

    /// Minimum interval to update `FileSegmentQueueInfo.freq`.
    freq_update_interval: Duration,

    task_tx: crossbeam::channel::Sender<FifoTask>,
    task_rx: crossbeam::channel::Receiver<FifoTask>,

    runtime: WorkerPoolHandle,
    segment_data_ctx: SegmentDataContext,
    task_counter: Arc<()>,
    /// Shared with `S3FifoHandle` so the manager can persist it.
    reconciled_keyspace_queues: Arc<Mutex<Option<ReconciledKeyspaceQueues>>>,
    keyspace_cache_configs: Arc<OnceLock<Arc<dyn KeyspaceCacheConfigs>>>,
    /// Groups applied last, by a reconcile or an admission. A promoted
    /// segment joins its group's queue.
    cache_groups: Arc<KeyspaceCacheGroups>,
}

impl S3Fifo {
    /// `small_cap` can be `0` to disable the small queue.
    fn new(
        small_cap: Arc<AtomicI64>,
        main_cap: Arc<AtomicI64>,
        avg_item_size: i64,
        freq_update_interval: Duration,
        task_tx: crossbeam::channel::Sender<FifoTask>,
        task_rx: crossbeam::channel::Receiver<FifoTask>,
        runtime: WorkerPoolHandle,
        segment_data_ctx: SegmentDataContext,
        memory_capacity: Option<u64>,
    ) -> Self {
        #[cfg(not(any(test, feature = "testexport")))]
        assert!(small_cap.load(Ordering::Relaxed) >= 0);

        Self {
            queue_state: QueueState::new(small_cap, main_cap, avg_item_size, memory_capacity),
            freq_update_interval,
            task_tx,
            task_rx,
            runtime,
            segment_data_ctx,
            task_counter: Default::default(),
            reconciled_keyspace_queues: Default::default(),
            keyspace_cache_configs: Default::default(),
            cache_groups: Default::default(),
        }
    }

    fn run(&mut self) {
        info!("s3fifo core started");
        while let Ok(task) = self.task_rx.recv() {
            match task {
                FifoTask::Admit { ident, keyspace_id } => {
                    self.read(ident, keyspace_id, false, true);
                }
                FifoTask::Read { ident, insert_main } => {
                    let pos = self.read(ident, SHARED_MAIN_QUEUE, insert_main, false);
                    debug!("read"; "ident" => %ident, "pos" => ?pos);
                }
                FifoTask::TrimToCapacity => self.trim_to_capacity(),
                FifoTask::ReclaimMemory { target, done } => {
                    self.reclaim_memory(target.incoming, || done.is_closed() || target.satisfied());
                    let _ = done.send(());
                }
                FifoTask::AcquireMemory {
                    limiter,
                    bytes,
                    done,
                } => {
                    if done.is_closed() {
                        continue;
                    }
                    let mut memory = limiter.acquire(bytes);
                    self.reclaim_memory(None, || {
                        if done.is_closed() || memory.is_ok() {
                            return true;
                        }
                        memory = limiter.acquire(bytes);
                        memory.is_ok()
                    });
                    let _ = done.send(memory.map_err(Error::MemoryLimitExceeded));
                }
                FifoTask::FinishRestore(ready) => ready.store(true, Ordering::Release),
                FifoTask::LoadKeyspaceQueues(queues) => self.load_keyspace_queues(queues),
                FifoTask::StartRestore {
                    unrestored_size,
                    main_queue_max_cap,
                } => {
                    self.queue_state.unrestored_size = unrestored_size;
                    self.queue_state.main_queue_max_cap = main_queue_max_cap;
                }
                FifoTask::RestoreKeyspaces(mut segments, alternatives) => {
                    self.reassign_restored_overflow(&mut segments, &alternatives);
                    self.restore_keyspaces(segments);
                }
                FifoTask::ReconcileKeyspaceCaps {
                    groups,
                    wanted,
                    target_total,
                    shrink_step,
                    main_queue_max_cap,
                } => {
                    self.queue_state.main_queue_max_cap = main_queue_max_cap;
                    self.reconcile_keyspace_caps(groups, &wanted, target_total, shrink_step);
                }
                FifoTask::SavedToMainStore(ident, _task_counter) => {
                    self.post_move_item_to_store(ident);
                }
                FifoTask::Stop => {
                    break;
                }

                #[cfg(any(test, feature = "testexport"))]
                FifoTask::GetItem { ident, cb } => {
                    cb(self.get_item(ident));
                }
                #[cfg(any(test, feature = "testexport"))]
                FifoTask::Flush(cb) => cb(self.pending_tasks()),
            }
        }
    }

    /// A newly inserted item joins the main queue of `keyspace_id`.
    fn read(
        &mut self,
        ident: FileSegmentIdent,
        keyspace_id: u32,
        insert_main: bool,
        is_admission: bool,
    ) -> Option<QueueItemPos> {
        debug!("fifo.read"; "ident" => %ident);
        // A cache hit can arrive before admission or after eviction. Only
        // admission and startup restoration may insert a new queue item.
        if !is_admission && !insert_main {
            let (item, pos) = self.queue_state.get_item_ref(ident)?;
            item.access(self.freq_update_interval);
            return Some(pos);
        }
        if is_admission {
            self.refresh_cache_groups();
        }
        let pos = match self
            .queue_state
            .read(ident, insert_main, self.freq_update_interval)
        {
            QueueReadResult::Hit(pos) => {
                // A remote reload can replace InStore data after a disk-cache miss
                // while the main queue still tracks the segment.
                if is_admission && pos == QueueItemPos::Main {
                    if let Some(FileSegmentData::InMem(data)) =
                        self.segment_data_ctx.get_segment_data(ident)
                    {
                        self.spawn_save_to_main_store(ident, data);
                    }
                }
                pos
            }
            QueueReadResult::InsertSmall => {
                let queue_id = self.cache_groups.queue_id(keyspace_id);
                self.queue_state.insert_small(ident, queue_id);
                self.trim_small_queue();
                QueueItemPos::Small
            }
            QueueReadResult::InsertMain => {
                let queue_id = self.cache_groups.queue_id(keyspace_id);
                let small_cap = self.queue_state.small_queue.capacity();
                if !insert_main
                    && small_cap > 0
                    && ident.size() <= small_cap as u64
                    && ident.size() > self.admission_cap(queue_id).max(0) as u64
                {
                    // A ghost hit for a keyspace whose disk cap cannot hold
                    // this segment still falls back to the shared memory queue.
                    self.queue_state.insert_small(ident, queue_id);
                    self.trim_small_queue();
                    QueueItemPos::Small
                } else {
                    self.promote_to_main(ident, keyspace_id);
                    QueueItemPos::Main
                }
            }
        };
        Some(pos)
    }

    /// Applies groups changed since the last reconcile before an admission
    /// picks its queue, so a keyspace ID reused by another cluster never joins
    /// its previous group. The first reconcile applies groups first, as it
    /// also restores the persisted caps.
    fn refresh_cache_groups(&mut self) {
        if self.queue_state.keyspace_targets.is_none() {
            return;
        }
        let Some(configs) = self.keyspace_cache_configs.get() else {
            return;
        };
        let groups = configs.cache_groups();
        if !Arc::ptr_eq(&groups, &self.cache_groups) {
            self.regroup_keyspace_queues(groups);
        }
    }

    fn promote_to_main(&mut self, ident: FileSegmentIdent, keyspace_id: u32) {
        let queue_id = self.cache_groups.queue_id(keyspace_id);
        if self.insert_main(ident, queue_id) {
            self.trim_main_queues([queue_id]);
        }
    }

    fn admission_cap(&self, queue_id: u32) -> i64 {
        let (used, cap) = self.queue_state.main_queue_usage(queue_id);
        // Only isolated queues protect restored excess. Shared queues trim on
        // promotion.
        if queue_id != SHARED_MAIN_QUEUE && used > cap {
            0
        } else {
            cap
        }
    }

    // Pressure reclamation checks space first and performs only bounded scans;
    // `promote_to_main` additionally trims the keyspace's main queue to its cap.
    fn insert_main(&mut self, ident: FileSegmentIdent, keyspace_id: u32) -> bool {
        debug!("fifo.insert_main"; "ident" => %ident, "keyspace_id" => keyspace_id);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::InsertMain);

        match self.segment_data_ctx.get_segment_data(ident) {
            Some(FileSegmentData::InMem(_))
                if ident.size() > self.admission_cap(keyspace_id) as u64 =>
            {
                // Do not write a segment that the main queue cannot retain.
                self.segment_data_ctx.remove_segment_data(ident);
                return false;
            }
            Some(_) if !self.insert_within_disk_budget(ident, keyspace_id) => {
                return false;
            }
            Some(FileSegmentData::InMem(data)) => {
                self.spawn_save_to_main_store(ident, data);
            }
            Some(FileSegmentData::InStore) => {
                // Restored files still need insertion and trimming to reclaim disk.
                #[cfg(feature = "debug-trace-ia-segments")]
                trace_segment_action(ident, SegmentAction::SkipMoveAlreadyInStore);
            }
            None => {
                warn!("insert main: skip, segment data is not cached"; "ident" => %ident);
                #[cfg(feature = "debug-trace-ia-segments")]
                trace_segment_action(ident, SegmentAction::SkipMoveNotCached);
                return false;
            }
        }
        true
    }

    /// Returns whether queue `queue_id` may admit `ident` within the disk
    /// budget. During shrink, an above-target queue must not consume
    /// space promised to growing queues.
    fn insert_within_disk_budget(&mut self, ident: FileSegmentIdent, queue_id: u32) -> bool {
        let state = &self.queue_state;
        let size = ident.size() as i64;
        let (queue_size, cap) = state.main_queue_usage(queue_id);
        let budget = state.main_queue_max_cap;
        let cached_total = state.main_queue_total_size() + state.unrestored_size;
        let mut free = budget.saturating_sub(cached_total).max(0);
        if state.main_queues[&SHARED_MAIN_QUEUE].capacity() > budget {
            if let Some(targets) = &state.keyspace_targets {
                // Limit net growth, not the size of a replacement. A queue
                // above its target must still replace every incoming byte.
                let target = targets.get(&queue_id).copied().unwrap_or(0);
                free = free.min((target - queue_size).max(0));
            }
        }
        if queue_id != SHARED_MAIN_QUEUE {
            free = free.min((cap - queue_size).max(0));
        }
        let required = size - free;
        if queue_size < required {
            self.segment_data_ctx.remove_segment_data(ident);
            return false;
        }
        // Let the cold candidate compete with hot residents even on a full
        // disk. Only a survivor needs a write to the main store.
        self.queue_state.insert_main(ident, queue_id);
        if required <= 0 {
            return true;
        }
        // Safe: insertion created the queue.
        let queue = self.queue_state.main_queues.get_mut(&queue_id).unwrap();
        let mut evicted = Vec::new();
        let mut freed = 0;
        while freed < required {
            // Safe: the queue still holds at least `required - freed` bytes.
            let (tail, _) = queue.pop_with_zero_freq().unwrap();
            freed += tail.size() as i64;
            evicted.push(tail);
        }
        let retained = queue.items.contains_key(&ident);
        self.evict_main_items(evicted);
        retained
    }

    fn reclaim_memory(
        &mut self,
        incoming: Option<FileSegmentIdent>,
        mut finished: impl FnMut() -> bool,
    ) {
        assert!(self.segment_data_ctx.bounded_memory_store);
        let mut remaining = MEMORY_RECLAIM_MAX_STEPS;
        let mut small_remaining = (remaining / 2).min(self.queue_state.small_queue.items.len());
        while remaining > 0 {
            if finished() {
                break;
            }
            // Make room in the incoming entry's queue before GET. In
            // particular, a cold insertion must not evict main and then also
            // trim small on completion. Shared request/RSS pressure filters
            // small first too, retaining its promotion and ghost semantics.
            let prefer_small = incoming.is_none_or(|ident| !self.queue_state.is_in_ghost(ident));
            if prefer_small && small_remaining > 0 && self.reclaim_small(&mut remaining) {
                small_remaining -= 1;
                continue;
            }
            // Make room for a hot small entry before promoting it. Bound clock
            // rotations as well as removals, leaving scan steps for cold small
            // entries if hot main cannot release memory.
            let main_budget = remaining - small_remaining.min(remaining / 2);
            let mut main_remaining = main_budget;
            let item = self
                .queue_state
                .shared_main_queue_mut()
                .pop_with_zero_freq_bounded(&mut main_remaining);
            remaining -= main_budget - main_remaining;
            if let Some((ident, _)) = item {
                self.segment_data_ctx.remove_segment_data(ident);
            } else if self.reclaim_small(&mut remaining) {
                small_remaining = small_remaining.saturating_sub(1);
            } else {
                break;
            }
        }
        // The final eviction may have exhausted the scan budget.
        finished();
        crate::metrics::ENGINE_IA_MEMORY_STORE_MAIN_BYTES
            .set(self.queue_state.main_queue_total_size());
    }

    // Use the same small-queue filter under quota pressure and queue overflow.
    // A hot entry stays in small until the bounded main scan makes room,
    // without blocking cold entries behind it.
    fn reclaim_small(&mut self, remaining: &mut usize) -> bool {
        if *remaining == 0 {
            return false;
        }
        let Some(&ident) = self.queue_state.small_queue.queue.front() else {
            return false;
        };
        let item = self.queue_state.small_queue.get(ident).unwrap();
        let queue_id = self.cache_groups.queue_id(item.keyspace_id);
        let (main_size, main_capacity) = self.queue_state.main_queue_usage(queue_id);
        let main_capacity = main_capacity as u64;
        if item.freq() > 1
            && ident.size() <= main_capacity
            && main_size as u64 + ident.size() > main_capacity
        {
            let small = &mut self.queue_state.small_queue.queue;
            small.pop_front();
            small.push_back(ident);
            *remaining -= 1;
            return true;
        }
        let action = self.queue_state.pop_small().unwrap();
        *remaining -= 1;
        match action {
            SmallQueueAction::PromoteToMain(ident, keyspace_id) => {
                self.insert_main(ident, self.cache_groups.queue_id(keyspace_id));
            }
            SmallQueueAction::Evict(ident) => {
                self.segment_data_ctx.remove_segment_data(ident);
            }
        }
        true
    }

    fn trim_to_capacity(&mut self) {
        self.trim_small_queue();
        self.trim_main_queue();
    }

    fn trim_small_queue(&mut self) {
        let mut main_store_removals = Vec::new();
        while let Some(action) = self.queue_state.evict_small() {
            match action {
                SmallQueueAction::PromoteToMain(tail, keyspace_id) => {
                    self.promote_to_main(tail, keyspace_id)
                }
                SmallQueueAction::Evict(tail) => self.evict_item(tail, &mut main_store_removals),
            }
        }
        self.spawn_remove_from_main_store_batch(main_store_removals);
    }

    fn trim_main_queue(&mut self) {
        let keyspace_ids: Vec<u32> = self.queue_state.main_queues.keys().copied().collect();
        self.trim_main_queues(keyspace_ids);
    }

    /// Trim admissions to the live cap. Reconciliation drains restored excess.
    fn trim_main_queues(&mut self, keyspace_ids: impl IntoIterator<Item = u32>) {
        let mut evicted = Vec::new();
        for keyspace_id in keyspace_ids {
            let Some(queue) = self.queue_state.main_queues.get_mut(&keyspace_id) else {
                continue;
            };
            while let Some(tail) = QueueState::evict_main(queue) {
                evicted.push(tail);
            }
        }
        self.evict_main_items(evicted);
    }

    /// Removes the data of items already popped from keyspace main queues.
    fn evict_main_items(&mut self, evicted: Vec<FileSegmentIdent>) {
        let mut main_store_removals = Vec::new();
        for tail in evicted {
            self.queue_state.item_keyspace_ids.remove(&tail);
            self.evict_item(tail, &mut main_store_removals);
        }
        self.spawn_remove_from_main_store_batch(main_store_removals);
        if self.segment_data_ctx.bounded_memory_store {
            crate::metrics::ENGINE_IA_MEMORY_STORE_MAIN_BYTES
                .set(self.queue_state.main_queue_total_size());
        } else {
            ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE.set(self.queue_state.main_queue_total_size());
        }
    }

    fn evict_item(&self, ident: FileSegmentIdent, main_store_removals: &mut Vec<FileSegmentIdent>) {
        match self.segment_data_ctx.remove_segment_data(ident) {
            None => {
                warn!("evict item: skip, not cached"; "ident" => %ident);
            }
            Some(FileSegmentData::InMem(_)) => {
                debug!("evict item: done, removed from mem"; "ident" => %ident);
            }
            Some(FileSegmentData::InStore) => {
                main_store_removals.push(ident);
                if main_store_removals.len() == MAIN_STORE_REMOVE_BATCH_SIZE {
                    let batch = std::mem::replace(
                        main_store_removals,
                        Vec::with_capacity(MAIN_STORE_REMOVE_BATCH_SIZE),
                    );
                    self.spawn_remove_from_main_store_batch(batch);
                }
            }
        }
    }

    fn load_keyspace_queues(&mut self, queues: ReconciledKeyspaceQueues) {
        for (&queue_id, &cap) in &queues.caps {
            self.queue_state.ensure_keyspace_queue(queue_id, cap);
        }
        self.queue_state.keyspace_queues_loaded = true;
        *self.reconciled_keyspace_queues.lock().unwrap() = Some(queues);
    }

    // Plan before inserting so moving a shared segment never changes FIFO order.
    // Without saved caps the restored bytes themselves determine initial shares.
    fn reassign_restored_overflow(
        &self,
        segments: &mut Vec<(FileSegmentIdent, Option<u32>)>,
        alternatives: &HashMap<u64, Vec<u32>>,
    ) {
        if alternatives.is_empty() {
            return;
        }
        let Some(saved) = self.reconciled_keyspace_queues.lock().unwrap().clone() else {
            return;
        };
        let mut room = saved.caps;
        let group_keys = saved.group_keys;
        for (&id, bytes) in &mut room {
            *bytes -= self.queue_state.main_queue_usage(id).0;
        }
        // Exclude segments already handled by early reads or eviction.
        segments.retain(|(ident, owner)| {
            let Some(id) = owner else { return true };
            if self.queue_state.get_item_ref(*ident).is_some()
                || !matches!(
                    self.segment_data_ctx.get_segment_data(*ident),
                    Some(FileSegmentData::InStore)
                )
            {
                return false;
            }
            *room.entry(*id).or_default() -= ident.size() as i64;
            true
        });
        // Only shared files have alternatives, typically one other keyspace.
        for (ident, owner) in segments {
            let Some(id) = *owner else { continue };
            if room[&id] >= 0 {
                continue;
            }
            let Some(others) = alternatives.get(&ident.file_id) else {
                continue;
            };
            let size = ident.size() as i64;
            let target = others
                .iter()
                .copied()
                // Branch bytes join their group at the first PD snapshot.
                // Until then its apparent spare room may already be in use.
                .filter(|key| !group_keys.contains_key(key))
                .filter(|key| room.get(key).is_some_and(|&left| left >= size))
                .max_by_key(|key| (room[key], cmp::Reverse(*key)));
            if let Some(target) = target {
                *room.get_mut(&id).unwrap() += size;
                *room.get_mut(&target).unwrap() -= size;
                *owner = Some(target);
            }
        }
    }

    fn restore_keyspaces(&mut self, segments: Vec<(FileSegmentIdent, Option<u32>)>) {
        let mut main_store_removals = Vec::new();
        for (ident, keyspace_id) in segments {
            // Admission or eviction may have handled the segment already.
            if self.queue_state.get_item_ref(ident).is_some() {
                continue;
            }
            match keyspace_id {
                Some(keyspace_id) => {
                    if let Some(FileSegmentData::InStore) =
                        self.segment_data_ctx.get_segment_data(ident)
                    {
                        self.queue_state.insert_main(ident, keyspace_id);
                        // Safe: `insert_main` creates the queue if it is missing.
                        let queue = self.queue_state.main_queues.get_mut(&keyspace_id).unwrap();
                        queue.restored_size += ident.size() as i64;
                    }
                }
                None => self.evict_item(ident, &mut main_store_removals),
            }
        }
        self.spawn_remove_from_main_store_batch(main_store_removals);
        self.queue_state.keyspaces_restored = true;
        self.queue_state.unrestored_size = 0;
        let initial_cap = self.queue_state.keyspace_queue_initial_cap;
        let persisted = self.reconciled_keyspace_queues.lock().unwrap();
        for (&keyspace_id, queue) in &self.queue_state.main_queues {
            if keyspace_id != SHARED_MAIN_QUEUE {
                let size = queue.total_size.load(Ordering::Relaxed);
                // Restored files may belong to a different queue after restart.
                let cap = match persisted.as_ref() {
                    Some(persisted) => persisted.caps.get(&keyspace_id).copied().unwrap_or(0),
                    None => size.max(initial_cap),
                };
                queue.cap.store(cap, Ordering::Relaxed);
            }
        }
        drop(persisted);
        // Trim early admissions without forcing out the restored working set.
        self.trim_main_queue();
        self.publish_keyspace_cap_total();
        self.update_main_queue_metrics();
    }

    fn reconcile_keyspace_caps(
        &mut self,
        groups: Arc<KeyspaceCacheGroups>,
        wanted: &HashMap<u32, i64>,
        target_total: i64,
        shrink_step: i64,
    ) {
        // Admissions may already use newer groups than this reconcile was
        // computed from. Applying it would move their queues back, so skip it;
        // the next one uses the new groups.
        if let Some(configs) = self.keyspace_cache_configs.get() {
            if !Arc::ptr_eq(&groups, &configs.cache_groups()) {
                return;
            }
        }
        let first_reconcile = self.queue_state.keyspace_targets.is_none();
        let mut persisted_caps = HashMap::new();
        if first_reconcile {
            let persisted = self
                .reconciled_keyspace_queues
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_default();
            // A group whose queue ID changed while the store was down takes
            // its persisted cap. Its segments need no move: restore put them
            // in their shards' keyspace queues, which follow the new groups.
            for (queue_id, cap) in persisted.caps {
                let new_queue_id = persisted
                    .group_keys
                    .get(&queue_id)
                    .and_then(|&group_key| groups.group_queue_id(group_key))
                    .unwrap_or(queue_id);
                let new_cap = persisted_caps.entry(new_queue_id).or_default();
                *new_cap = i64::saturating_add(*new_cap, cap);
            }
            for &keyspace_id in persisted_caps.keys() {
                self.queue_state.ensure_keyspace_queue(keyspace_id, 0);
            }
        }
        let merges = self.regroup_keyspace_queues(groups);
        if first_reconcile {
            let moved_caps: Vec<(u32, i64)> = merges
                .iter()
                .filter_map(|&(from, to)| Some((to, persisted_caps.remove(&from)?)))
                .collect();
            for (to, cap) in moved_caps {
                let to_cap = persisted_caps.entry(to).or_default();
                *to_cap = to_cap.saturating_add(cap);
            }
            self.restore_initial_caps(&persisted_caps);
        }
        let targets = split_keyspace_caps(&self.keyspace_caps(), wanted, target_total);
        self.set_keyspace_targets(&targets, shrink_step);
    }

    // File discovery order must not decide who gets spare capacity. Only
    // legacy manifests without isolation data bootstrap from restored bytes.
    fn restore_initial_caps(&mut self, persisted: &HashMap<u32, i64>) {
        for (&id, queue) in &mut self.queue_state.main_queues {
            if id == SHARED_MAIN_QUEUE {
                continue;
            }
            let cap = if self.queue_state.keyspace_queues_loaded {
                persisted.get(&id).copied().unwrap_or(0)
            } else {
                let restored = std::mem::take(&mut queue.restored_size);
                queue.total_size.load(Ordering::Relaxed).min(restored)
            };
            queue.cap.store(cap, Ordering::Relaxed);
            queue.update_restored_size();
        }
    }

    /// Merges each keyspace queue into the queue its group uses now, without
    /// eviction. Restored segments join the queue of their shard's keyspace,
    /// and a group's queue ID changes when its queue keyspace leaves. Returns
    /// the merged `(from, to)` queue IDs.
    fn regroup_keyspace_queues(&mut self, groups: Arc<KeyspaceCacheGroups>) -> Vec<(u32, u32)> {
        let previous_groups = std::mem::replace(&mut self.cache_groups, groups);
        let merges: Vec<(u32, u32)> = self
            .queue_state
            .main_queues
            .keys()
            .filter(|&&queue_id| queue_id != SHARED_MAIN_QUEUE)
            .filter_map(|&queue_id| {
                let target = self.regrouped_queue_id(&previous_groups, queue_id);
                (target != queue_id).then_some((queue_id, target))
            })
            .collect();
        // Remove every source first, so a queue ID that is both a source and a
        // target never carries another group's segments. Safe to unwrap: each
        // source was taken from `main_queues` above.
        let sources: Vec<(u32, Queue, u32)> = merges
            .iter()
            .map(|&(from, to)| {
                (
                    from,
                    self.queue_state.main_queues.remove(&from).unwrap(),
                    to,
                )
            })
            .collect();
        // Between reconciles a group queue's target is the sum of its
        // members', moved like the queues so swapped IDs are not counted twice.
        if let Some(targets) = &mut self.queue_state.keyspace_targets {
            let moved_targets: Vec<(u32, i64)> = sources
                .iter()
                .filter_map(|&(from, _, to)| Some((to, targets.remove(&from)?)))
                .collect();
            for (to, target) in moved_targets {
                let to_target = targets.entry(to).or_default();
                *to_target = to_target.saturating_add(target);
            }
        }
        for (from, queue, to) in sources {
            info!("merge IA keyspace queue into its cache group"; "from" => from, "to" => to);
            self.queue_state.merge_main_queue(queue, to);
            let label = from.to_string();
            let _ = ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE.remove_label_values(&[&label]);
            let _ = ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY.remove_label_values(&[&label]);
        }
        if !Arc::ptr_eq(&previous_groups, &self.cache_groups) {
            self.regroup_small_queue_items(&previous_groups);
        }
        merges
    }

    /// Moves small-queue entries to their group's new queue, or a later
    /// promotion would follow a stale ID into a keyspace that reuses it.
    fn regroup_small_queue_items(&mut self, previous_groups: &KeyspaceCacheGroups) {
        let queue_ids: HashSet<u32> = self
            .queue_state
            .small_queue
            .items
            .values()
            .map(|meta| meta.keyspace_id)
            .collect();
        let moved_to: HashMap<u32, u32> = queue_ids
            .into_iter()
            .map(|queue_id| (queue_id, self.regrouped_queue_id(previous_groups, queue_id)))
            .filter(|&(from, to)| from != to)
            .collect();
        if moved_to.is_empty() {
            return;
        }
        for meta in self.queue_state.small_queue.items.values_mut() {
            if let Some(&to) = moved_to.get(&meta.keyspace_id) {
                meta.keyspace_id = to;
            }
        }
    }

    /// Queue that the segments of queue `queue_id` belong to now. A former
    /// group queue follows its group by key, because its keyspace ID may
    /// have left the group or been reused by another keyspace.
    fn regrouped_queue_id(&self, previous_groups: &KeyspaceCacheGroups, queue_id: u32) -> u32 {
        let groups = &self.cache_groups;
        if let Some(group_key) = previous_groups.group_keys.get(&queue_id) {
            if groups.group_keys.get(&queue_id) != Some(group_key) {
                if let Some(new_queue_id) = groups.group_queue_id(*group_key) {
                    return new_queue_id;
                }
            }
        }
        groups.queue_id(queue_id)
    }

    fn keyspace_caps(&self) -> HashMap<u32, i64> {
        self.queue_state
            .main_queues
            .iter()
            .filter(|&(&keyspace_id, _)| keyspace_id != SHARED_MAIN_QUEUE)
            .map(|(&keyspace_id, queue)| (keyspace_id, queue.capacity()))
            .collect()
    }

    fn set_keyspace_targets(&mut self, targets: &HashMap<u32, i64>, shrink_step: i64) {
        // A keyspace with a target gets its queue now, not on its first read,
        // so its cap counts as its current capacity in the next split. Without
        // a queue, it would keep nothing and lose its share to the others.
        for (&keyspace_id, &target) in targets {
            if target > 0 {
                self.queue_state.ensure_keyspace_queue(keyspace_id, 0);
            }
        }
        let next = next_keyspace_caps(&self.keyspace_caps(), targets, shrink_step);
        for (keyspace_id, cap) in next {
            self.queue_state.main_queues[&keyspace_id]
                .cap
                .store(cap, Ordering::Relaxed);
        }
        self.queue_state.keyspace_targets = Some(targets.clone());
        let before = self.queue_state.main_queue_total_size();
        self.trim_main_queue();
        // Both eviction paths spend the same per-round allowance.
        let trimmed = before - self.queue_state.main_queue_total_size();
        if trimmed < shrink_step {
            self.evict_above_targets(targets, shrink_step - trimmed);
        }
        self.queue_state.main_queues.retain(|&keyspace_id, queue| {
            queue.update_restored_size();
            let keep = keyspace_id == SHARED_MAIN_QUEUE
                || queue.capacity() > 0
                || !queue.items.is_empty()
                || targets.get(&keyspace_id).is_some_and(|&target| target > 0);
            if !keep {
                let label = keyspace_id.to_string();
                let _ = ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE.remove_label_values(&[&label]);
                let _ = ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY.remove_label_values(&[&label]);
            }
            keep
        });
        self.publish_keyspace_cap_total();
        self.update_main_queue_metrics();
        let mut caps = self.keyspace_caps();
        // A queue retained only for old segments has no share to persist.
        caps.retain(|_, cap| *cap > 0);
        *self.reconciled_keyspace_queues.lock().unwrap() = Some(ReconciledKeyspaceQueues {
            caps,
            group_keys: self.cache_groups.group_keys.clone(),
        });
    }

    /// A shrinking queue whose cap is above its cached bytes frees no disk,
    /// while growing queues already admit into their new caps. Evict up to
    /// `shrink_step` above the targets, split by excess, until the committed
    /// bytes (what each queue holds or may still fill toward its target) fit
    /// the disk budget. A segment larger than the step fits after some rounds.
    fn evict_above_targets(&mut self, targets: &HashMap<u32, i64>, shrink_step: i64) {
        let mut committed: i128 = 0;
        let mut excesses = Vec::new();
        for (&queue_id, queue) in &self.queue_state.main_queues {
            if queue_id == SHARED_MAIN_QUEUE {
                continue;
            }
            let cached = i128::from(queue.total_size.load(Ordering::Relaxed));
            let target = i128::from(targets.get(&queue_id).copied().unwrap_or(0));
            committed += cached.max(i128::from(queue.capacity()).min(target));
            if cached > target {
                excesses.push((queue_id, cached - target));
            }
        }
        let pressure = committed - i128::from(self.queue_state.main_queue_max_cap);
        let mut allowance = i128::from(shrink_step);
        if pressure > 0 {
            allowance = allowance.min(pressure);
        } else {
            // Even with free disk, drain restored bytes above both cap and target.
            // Bytes the queue will need as a stale share expires can stay.
            excesses.retain_mut(|(id, excess)| {
                let (used, cap) = self.queue_state.main_queue_usage(*id);
                *excess = (*excess).min(i128::from(used - cap));
                *excess > 0
            });
        }
        let excess_total: i128 = excesses.iter().map(|&(_, excess)| excess).sum();
        let evict_total = allowance.min(excess_total);
        if evict_total <= 0 {
            return;
        }
        let mut shares: Vec<(u32, i128, i128)> = excesses
            .into_iter()
            .map(|(queue_id, excess)| (queue_id, excess * evict_total / excess_total, excess))
            .collect();
        // Give the rounding remainder to queues with excess left, so a
        // positive total always evicts something.
        let mut remainder = evict_total - shares.iter().map(|&(_, share, _)| share).sum::<i128>();
        for (_, share, excess) in &mut shares {
            let extra = (*excess - *share).min(remainder);
            *share += extra;
            remainder -= extra;
        }
        let mut evicted = Vec::new();
        // Segments are whole, so many queues with sub-segment shares would
        // each evict a segment; stop at `evict_total`, at most one segment over.
        let mut freed_total = 0;
        for (queue_id, share, _) in shares {
            // Safe: `excesses` was taken from `main_queues` above.
            let queue = self.queue_state.main_queues.get_mut(&queue_id).unwrap();
            let mut freed = 0;
            while freed < share && freed_total < evict_total {
                let Some((tail, _)) = queue.pop_with_zero_freq() else {
                    break;
                };
                freed += i128::from(tail.size());
                freed_total += i128::from(tail.size());
                evicted.push(tail);
            }
        }
        self.evict_main_items(evicted);
    }

    /// With keyspace isolation, the shared main queue holds nothing and its
    /// capacity mirrors the node total: the sum of keyspace capacities.
    fn publish_keyspace_cap_total(&self) {
        let total = self
            .queue_state
            .main_queues
            .iter()
            .filter(|&(&keyspace_id, _)| keyspace_id != SHARED_MAIN_QUEUE)
            .fold(0_i64, |sum, (_, queue)| {
                sum.saturating_add(queue.capacity())
            });
        self.queue_state.main_queues[&SHARED_MAIN_QUEUE]
            .cap
            .store(total, Ordering::Relaxed);
        ENGINE_IA_MAIN_QUEUE_CAPACITY.set(total);
    }

    fn update_main_queue_metrics(&self) {
        for (&keyspace_id, queue) in &self.queue_state.main_queues {
            if keyspace_id == SHARED_MAIN_QUEUE {
                continue;
            }
            let label = keyspace_id.to_string();
            ENGINE_IA_KEYSPACE_MAIN_QUEUE_SIZE
                .with_label_values(&[&label])
                .set(queue.total_size.load(Ordering::Relaxed));
            ENGINE_IA_KEYSPACE_MAIN_QUEUE_CAPACITY
                .with_label_values(&[&label])
                .set(queue.capacity());
        }
    }

    fn spawn_remove_from_main_store_batch(&self, idents: Vec<FileSegmentIdent>) {
        if idents.is_empty() {
            return;
        }
        let task_counter = self.task_counter.clone();
        let ctx = self.segment_data_ctx.clone();
        self.runtime.spawn_blocking(move || {
            for ident in idents {
                let res = ctx.remove_from_main_store(ident);
                match &res {
                    Ok(Some(())) => {
                        debug!("remove from main store: done"; "ident" => %ident);
                    }
                    Ok(None) => {
                        // There should be another evict task for the same segment.
                        warn!("remove from main store: failed, not in main store"; "ident" => %ident);
                    }
                    Err(err) => {
                        error!("remove from main store: failed"; "ident" => %ident, "err" => ?err);
                    }
                }

                #[cfg(feature = "debug-trace-ia-segments")]
                trace_segment_action(ident, SegmentAction::RemoveFromMainStore(res));
            }

            drop(task_counter);
        });
    }

    fn spawn_save_to_main_store(&self, ident: FileSegmentIdent, data: Arc<InMemSegmentData>) {
        // Memory mode keeps both queues in one map, without a second store.
        if self.segment_data_ctx.bounded_memory_store {
            return;
        }
        let task_counter = self.task_counter.clone();
        let ctx = self.segment_data_ctx.clone();
        let task_tx = self.task_tx.clone();
        self.runtime.spawn_blocking(move || {
            // Keep the memory permit while the write is pending, even if FIFO
            // evicts the segment before the blocking task finishes.
            let res = ctx.save_to_main_store(ident, data.bytes().clone());
            drop(data);
            match &res {
                Ok(()) => {
                    debug!("save to main store: done"; "ident" => %ident);
                }
                Err(err) => {
                    // The main store is full ?
                    // Still notify to remove data from memory. Otherwise, the memory usage would be
                    // exceeded.
                    // `read_segment` can handle the scene that segment is not existed in main
                    // store.
                    error!("save to main store: failed"; "ident" => %ident, "err" => ?err);
                }
            }

            #[cfg(feature = "debug-trace-ia-segments")]
            trace_segment_action(ident, SegmentAction::MoveToMainStore(res));

            // Hold the `task_counter` to help detecting there is another new task.
            if let Err(err) = task_tx.send(FifoTask::SavedToMainStore(ident, task_counter)) {
                warn!("save to main store: send task failed"; "ident" => %ident, "err" => ?err);
            }
        });
    }

    fn post_move_item_to_store(&self, ident: FileSegmentIdent) {
        let res = self
            .segment_data_ctx
            .set_segment_data_from_mem_to_store(ident);
        match &res {
            Ok(()) => {
                debug!("post move item: done"; "ident" => %ident);
            }
            Err(Some(FileSegmentData::InMem(_))) => unreachable!(),
            Err(Some(FileSegmentData::InStore)) => {
                warn!("post move item: duplicated, already in store"; "ident" => %ident);
            }
            Err(None) => {
                // Aggressively remove from main store, as disk usage is more important.
                warn!("move item: skip, segment has been evicted"; "ident" => %ident);
                self.spawn_remove_from_main_store_batch(vec![ident]);
            }
        }

        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::PostMoveToMainStore(res));
    }
}

#[cfg(any(test, feature = "testexport"))]
impl S3Fifo {
    fn get_item(&self, ident: FileSegmentIdent) -> Option<QueueItem> {
        self.queue_state.get_item(ident)
    }

    fn pending_tasks(&self) -> usize {
        Arc::strong_count(&self.task_counter) - 1
    }
}

/// Returns the next capacity of each keyspace queue in `current`.
///
/// Queues above their targets (0 without one) release what per-queue steps
/// would (`min(shrink_step, excess)` each), split by excess, so they keep their
/// proportions and finish together. Queues below their targets grow by
/// shortfall into the room under `max(sum of targets, current total)`, so the
/// total only drops after growing queues take what shrinking queues free.
fn next_keyspace_caps(
    current: &HashMap<u32, i64>,
    targets: &HashMap<u32, i64>,
    shrink_step: i64,
) -> HashMap<u32, i64> {
    let target_of = |keyspace_id| i128::from(targets.get(&keyspace_id).copied().unwrap_or(0));
    let target_total: i128 = targets.values().map(|&cap| i128::from(cap)).sum();
    let current_total: i128 = current.values().map(|&cap| i128::from(cap)).sum();
    let shrink_step = i128::from(shrink_step);
    let excess_of = |keyspace_id, cap: i64| (i128::from(cap) - target_of(keyspace_id)).max(0);
    let excesses: Vec<i128> = current
        .iter()
        .map(|(&id, &cap)| excess_of(id, cap))
        .collect();
    let excess_total: i128 = excesses.iter().sum();
    let release: i128 = excesses.iter().map(|&excess| excess.min(shrink_step)).sum();
    let mut next = HashMap::with_capacity(current.len());
    let mut shortfalls = Vec::new();
    for (&keyspace_id, &cap) in current {
        let excess = excess_of(keyspace_id, cap);
        let cap = i128::from(cap);
        let target = target_of(keyspace_id);
        if excess > 0 {
            // The product overflows only for caps near i64::MAX; then shrink
            // straight to the target.
            let shrink = excess
                .checked_mul(release)
                .map_or(excess, |product| product / excess_total);
            next.insert(keyspace_id, cap - shrink);
        } else {
            next.insert(keyspace_id, cap);
            if target > cap {
                shortfalls.push((keyspace_id, target - cap));
            }
        }
    }
    let used: i128 = next.values().sum();
    let room = (target_total.max(current_total) - used).max(0);
    let shortfall_total: i128 = shortfalls.iter().map(|&(_, shortfall)| shortfall).sum();
    for (keyspace_id, shortfall) in shortfalls {
        *next.get_mut(&keyspace_id).unwrap() +=
            shortfall * room.min(shortfall_total) / shortfall_total;
    }
    // Each cap stays within `[0, max(current, target)]`, so it fits in i64.
    next.into_iter()
        .map(|(keyspace_id, cap)| (keyspace_id, cap as i64))
        .collect()
}

/// Splits `target_total` into keyspace targets without taking capacity from
/// one keyspace to serve another's growth. Each keyspace keeps
/// `min(wanted, current)`, and the rest goes to keyspaces below their wanted
/// capacity in proportion to their shortfall. Only when the kept total exceeds
/// `target_total` does every keyspace shrink in proportion.
fn split_keyspace_caps(
    current: &HashMap<u32, i64>,
    wanted: &HashMap<u32, i64>,
    target_total: i64,
) -> HashMap<u32, i64> {
    let target_total = i128::from(target_total);
    let kept: HashMap<u32, i128> = wanted
        .iter()
        .map(|(&keyspace_id, &cap)| {
            let current_cap = current.get(&keyspace_id).copied().unwrap_or(0);
            (keyspace_id, i128::from(cap.min(current_cap)))
        })
        .collect();
    let kept_total: i128 = kept.values().sum();
    let shortfall_of = |keyspace_id: u32| i128::from(wanted[&keyspace_id]) - kept[&keyspace_id];
    let shortfall_total: i128 = wanted.keys().map(|&id| shortfall_of(id)).sum();
    let room = target_total - kept_total;
    // Each target stays within `[0, wanted]`, so it fits in i64.
    kept.iter()
        .map(|(&keyspace_id, &kept_cap)| {
            let target = if room < 0 {
                kept_cap * target_total / kept_total
            } else if shortfall_total == 0 {
                kept_cap
            } else {
                kept_cap + shortfall_of(keyspace_id) * room.min(shortfall_total) / shortfall_total
            };
            (keyspace_id, target as i64)
        })
        .collect()
}

#[derive(Clone, Default)]
pub struct QueueItemMeta {
    freq: Cell<u8>,
    access_time: Cell<u64>,
    /// Main queue that holds the item, or receives it on promotion.
    /// `SHARED_MAIN_QUEUE` without keyspace isolation.
    keyspace_id: u32,
}

impl fmt::Debug for QueueItemMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueItemMeta")
            .field("freq", &self.freq.get())
            .field("access_time", &self.access_time.get())
            .field("keyspace_id", &self.keyspace_id)
            .finish()
    }
}

impl QueueItemMeta {
    pub(crate) fn freq(&self) -> u8 {
        self.freq.get()
    }

    pub(crate) fn freq_desc(&self) {
        self.freq.update(|x| x - 1);
    }

    pub(crate) fn access(&self, freq_update_interval: Duration) {
        let now = UnixSecs::now().into_inner();
        if now.saturating_sub(self.access_time.get()) >= freq_update_interval.as_secs() {
            self.access_time.set(now);
            self.freq.set(cmp::min(self.freq.get() + 1, 3))
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum QueueItemPos {
    Small,
    Main,
}

enum QueueReadResult {
    Hit(QueueItemPos),
    InsertSmall,
    InsertMain,
}

enum SmallQueueAction {
    PromoteToMain(FileSegmentIdent, u32 /* keyspace_id */),
    Evict(FileSegmentIdent),
}

#[derive(Clone, Debug)]
#[cfg(any(test, feature = "testexport"))]
pub struct QueueItem {
    // For debug info.
    #[allow(dead_code)]
    pub meta: QueueItemMeta,
    pub pos: QueueItemPos,
}

#[cfg(any(test, feature = "testexport"))]
impl QueueItem {
    /// Keyspace whose queue tracks this segment.
    pub fn keyspace_id(&self) -> u32 {
        self.meta.keyspace_id
    }

    pub(crate) fn from_small(meta: QueueItemMeta) -> Self {
        Self {
            meta,
            pos: QueueItemPos::Small,
        }
    }

    pub(crate) fn from_main(meta: QueueItemMeta) -> Self {
        Self {
            meta,
            pos: QueueItemPos::Main,
        }
    }
}

struct Queue {
    items: HashMap<FileSegmentIdent, QueueItemMeta>,
    queue: VecDeque<FileSegmentIdent>,
    cap: Arc<AtomicI64>,
    // Only the owning FIFO thread writes these counters; handles may sample
    // them.
    total_size: Arc<AtomicI64>,
    /// Sum of all main-queue sizes; `None` for the small queue.
    main_queue_size: Option<Arc<AtomicI64>>,
    /// Restored bytes protected from immediate trimming until the cap catches
    /// up. These bytes confer no admission rights or persisted capacity.
    restored_size: i64,
}

impl Queue {
    fn new(
        cap: Arc<AtomicI64>,
        initial_entries: usize,
        main_queue_size: Option<Arc<AtomicI64>>,
    ) -> Self {
        Self {
            items: HashMap::new(),
            queue: VecDeque::with_capacity(initial_entries),
            cap,
            total_size: Arc::new(AtomicI64::new(0)),
            main_queue_size,
            restored_size: 0,
        }
    }

    fn get(&self, ident: FileSegmentIdent) -> Option<&QueueItemMeta> {
        self.items.get(&ident)
    }

    // Protect only the restored working set that exceeds its assigned cap.
    fn update_restored_size(&mut self) {
        if self.restored_size == 0 {
            return;
        }
        self.restored_size = self
            .restored_size
            .min(self.total_size.load(Ordering::Relaxed));
        if self.restored_size <= self.capacity() {
            self.restored_size = 0;
        }
    }

    fn add_size(&self, delta: i64) {
        let size = self.total_size.load(Ordering::Relaxed) + delta;
        self.total_size.store(size, Ordering::Relaxed);
        if let Some(main_queue_size) = &self.main_queue_size {
            let size = main_queue_size.load(Ordering::Relaxed) + delta;
            main_queue_size.store(size, Ordering::Relaxed);
        }
    }

    fn push(&mut self, ident: FileSegmentIdent, keyspace_id: u32) {
        self.add_size(ident.size() as i64);
        let meta = QueueItemMeta {
            keyspace_id,
            ..Default::default()
        };
        self.items.insert(ident, meta);
        self.queue.push_back(ident);
    }

    fn pop(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        let ident = self.queue.pop_front()?;
        self.add_size(-(ident.size() as i64));
        let item = self.items.remove(&ident).unwrap();
        Some((ident, item))
    }

    /// Pop item with `freq == 0`. Other items will decrease freq and push to
    /// queue again.
    fn pop_with_zero_freq(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        let mut remaining = usize::MAX;
        self.pop_with_zero_freq_bounded(&mut remaining)
    }

    // Count examined entries, including hot entries rotated back into the queue.
    fn pop_with_zero_freq_bounded(
        &mut self,
        remaining: &mut usize,
    ) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        while *remaining > 0 {
            let ident = self.queue.pop_front()?;
            *remaining -= 1;
            let item = self.items.get(&ident).unwrap();
            if item.freq() > 0 {
                item.freq_desc();
                self.queue.push_back(ident);
            } else {
                self.add_size(-(ident.size() as i64));
                let item = self.items.remove(&ident).unwrap();
                return Some((ident, item));
            }
        }
        None
    }

    fn is_oversize(&self) -> bool {
        self.total_size.load(Ordering::Relaxed) > self.capacity()
    }

    fn capacity(&self) -> i64 {
        self.cap.load(Ordering::Relaxed)
    }
}

struct QueueState {
    small_queue: Queue,
    /// Main queues by keyspace ID. Without keyspace isolation, only
    /// `SHARED_MAIN_QUEUE` exists. With it, each keyspace has its own queue
    /// and evicts only its own segments.
    main_queues: HashMap<u32, Queue>,
    /// Sum of all main-queue sizes.
    main_queue_size: Arc<AtomicI64>,
    /// Capacity of a keyspace queue created before the first reconciliation.
    /// Later reconciliations move it toward its target.
    keyspace_queue_initial_cap: i64,
    /// Last reconciled targets; missing keyspaces have no disk budget. Every
    /// keyspace with a positive target has a queue.
    keyspace_targets: Option<HashMap<u32, i64>>,
    /// Keyspace of each item in a keyspace main queue, so a lookup does not
    /// scan every queue. Items of `SHARED_MAIN_QUEUE` are not indexed.
    item_keyspace_ids: HashMap<FileSegmentIdent, u32>,
    /// Whether restored segments have joined their keyspace queues. Before
    /// that, keyspace queues are unbounded so restoration never evicts.
    keyspaces_restored: bool,
    /// Disk budget of all keyspace main queues; `i64::MAX` without keyspace
    /// isolation. Admissions keep the cached bytes within it.
    main_queue_max_cap: i64,
    /// Bytes of main-store segments scanned at startup that restore has not
    /// queued yet. They count toward `main_queue_max_cap`.
    unrestored_size: i64,
    /// Whether keyspace queues were loaded from the manifest. Until the first
    /// reconciliation, a keyspace without a loaded queue then admits nothing
    /// into main.
    keyspace_queues_loaded: bool,
    ghost_queue: Vec<Option<FileSegmentIdent>>,
}

impl QueueState {
    fn new(
        small_cap: Arc<AtomicI64>,
        main_cap: Arc<AtomicI64>,
        avg_item_size: i64,
        memory_capacity: Option<u64>,
    ) -> Self {
        assert!(avg_item_size > 0, "avg_item_size must be positive");
        let small_entries = (small_cap.load(Ordering::Relaxed) / avg_item_size) as usize;
        let main_entries = (main_cap.load(Ordering::Relaxed) / avg_item_size) as usize;
        // Grow live memory-mode queues only as entries arrive; bound eagerly
        // initialized ghost history to 1/64 of the effective cache budget. This
        // keeps normal segment-sized history while limiting overhead for tiny
        // segments.
        let (small_initial, main_initial, ghost_entries) = match memory_capacity {
            Some(capacity) => (
                0,
                0,
                main_entries.min(
                    (capacity / 64 / std::mem::size_of::<Option<FileSegmentIdent>>() as u64)
                        as usize,
                ),
            ),
            None => (small_entries, main_entries, main_entries),
        };
        let main_queue_size = Arc::new(AtomicI64::new(0));
        let shared_main_queue = Queue::new(main_cap, main_initial, Some(main_queue_size.clone()));
        Self {
            small_queue: Queue::new(small_cap, small_initial, None),
            main_queues: HashMap::from([(SHARED_MAIN_QUEUE, shared_main_queue)]),
            main_queue_size,
            keyspace_queue_initial_cap: avg_item_size * MAIN_QUEUE_MIN_SEGMENT_COUNT,
            keyspace_targets: None,
            item_keyspace_ids: HashMap::new(),
            keyspaces_restored: false,
            main_queue_max_cap: i64::MAX,
            unrestored_size: 0,
            keyspace_queues_loaded: false,
            ghost_queue: vec![None; ghost_entries],
        }
    }

    fn get_main_item(&self, ident: FileSegmentIdent) -> Option<&QueueItemMeta> {
        let keyspace_id = self
            .item_keyspace_ids
            .get(&ident)
            .copied()
            .unwrap_or(SHARED_MAIN_QUEUE);
        self.main_queues.get(&keyspace_id)?.get(ident)
    }

    fn get_item_ref(&self, ident: FileSegmentIdent) -> Option<(&QueueItemMeta, QueueItemPos)> {
        self.small_queue
            .get(ident)
            .map(|item| (item, QueueItemPos::Small))
            .or_else(|| {
                self.get_main_item(ident)
                    .map(|item| (item, QueueItemPos::Main))
            })
    }

    /// Memory stores never enable keyspace isolation.
    fn shared_main_queue_mut(&mut self) -> &mut Queue {
        self.main_queues.get_mut(&SHARED_MAIN_QUEUE).unwrap()
    }

    /// Returns the size and capacity of `keyspace_id`'s main queue, including
    /// one that is not created yet.
    fn main_queue_usage(&self, keyspace_id: u32) -> (i64, i64) {
        match self.main_queues.get(&keyspace_id) {
            Some(queue) => (queue.total_size.load(Ordering::Relaxed), queue.capacity()),
            None => (0, self.new_keyspace_queue_cap()),
        }
    }

    /// Capacity of a keyspace queue created on its first promotion. After the
    /// first reconciliation, a keyspace without a queue has no target.
    fn new_keyspace_queue_cap(&self) -> i64 {
        if self.keyspace_queues_loaded && self.keyspace_targets.is_none() {
            return 0;
        }
        if !self.keyspaces_restored {
            return i64::MAX;
        }
        if self.keyspace_targets.is_some() {
            return 0;
        }
        self.keyspace_queue_initial_cap
    }

    fn ensure_keyspace_queue(&mut self, keyspace_id: u32, cap: i64) {
        if !self.main_queues.contains_key(&keyspace_id) {
            let queue = Queue::new(
                Arc::new(AtomicI64::new(cap)),
                0,
                Some(self.main_queue_size.clone()),
            );
            self.main_queues.insert(keyspace_id, queue);
        }
    }

    fn read(
        &self,
        ident: FileSegmentIdent,
        insert_main: bool,
        freq_update_interval: Duration,
    ) -> QueueReadResult {
        let small_queue_cap = self.small_queue.capacity();
        if let Some((queue_item, pos)) = self.get_item_ref(ident) {
            queue_item.access(freq_update_interval);
            return QueueReadResult::Hit(pos);
        }

        if insert_main || small_queue_cap == 0 || self.is_in_ghost(ident) {
            QueueReadResult::InsertMain
        } else {
            QueueReadResult::InsertSmall
        }
    }

    fn ghost_index(&self, ident: FileSegmentIdent) -> Option<usize> {
        (!self.ghost_queue.is_empty())
            .then(|| ident.fingerprint() as usize % self.ghost_queue.len())
    }

    fn is_in_ghost(&self, ident: FileSegmentIdent) -> bool {
        self.ghost_index(ident)
            .and_then(|idx| self.ghost_queue[idx].as_ref())
            .is_some_and(|&x| x == ident)
    }

    fn insert_small(&mut self, ident: FileSegmentIdent, keyspace_id: u32) {
        debug!("fifo.insert_small"; "ident" => %ident);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::InsertSmall);

        self.small_queue.push(ident, keyspace_id);
    }

    fn evict_small(&mut self) -> Option<SmallQueueAction> {
        if !self.small_queue.is_oversize() {
            return None;
        }
        self.pop_small()
    }

    fn pop_small(&mut self) -> Option<SmallQueueAction> {
        let (tail, queue_item) = self.small_queue.pop()?;

        debug!("fifo.evict_tail (small)";
            "tail" => %tail,
            "queue_item" => ?queue_item);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(tail, SegmentAction::EvictFromSmall);

        if queue_item.freq() > 1 {
            // Frequency restarts in the main queue; the keyspace carries over.
            Some(SmallQueueAction::PromoteToMain(
                tail,
                queue_item.keyspace_id,
            ))
        } else {
            self.insert_ghost(tail);
            Some(SmallQueueAction::Evict(tail))
        }
    }

    fn insert_ghost(&mut self, ident: FileSegmentIdent) {
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::InsertGhost);

        let Some(idx) = self.ghost_index(ident) else {
            return;
        };
        self.ghost_queue[idx] = Some(ident);
    }

    fn insert_main(&mut self, ident: FileSegmentIdent, keyspace_id: u32) {
        self.ensure_keyspace_queue(keyspace_id, self.new_keyspace_queue_cap());
        // Safe: the queue was inserted above if it was missing.
        self.main_queues
            .get_mut(&keyspace_id)
            .unwrap()
            .push(ident, keyspace_id);
        if keyspace_id != SHARED_MAIN_QUEUE {
            self.item_keyspace_ids.insert(ident, keyspace_id);
        }
    }

    /// Moves the items of a removed main queue to the tail of queue `to`, in
    /// order, and adds its capacity to `to`.
    fn merge_main_queue(&mut self, from: Queue, to: u32) {
        let Queue {
            mut items,
            queue,
            cap,
            total_size,
            restored_size,
            ..
        } = from;
        self.ensure_keyspace_queue(to, 0);
        // Safe: the queue was inserted above if it was missing.
        let to_queue = self.main_queues.get_mut(&to).unwrap();
        for ident in queue {
            // Safe: every queued ident has an item.
            let mut meta = items.remove(&ident).unwrap();
            meta.keyspace_id = to;
            to_queue.items.insert(ident, meta);
            to_queue.queue.push_back(ident);
            self.item_keyspace_ids.insert(ident, to);
        }
        // The bytes stay in the main queues, so `main_queue_size` is unchanged.
        to_queue
            .total_size
            .fetch_add(total_size.load(Ordering::Relaxed), Ordering::Relaxed);
        to_queue.restored_size += restored_size;
        let cap = to_queue
            .capacity()
            .saturating_add(cap.load(Ordering::Relaxed));
        to_queue.cap.store(cap, Ordering::Relaxed);
    }

    fn evict_main(main_queue: &mut Queue) -> Option<FileSegmentIdent> {
        if main_queue.total_size.load(Ordering::Relaxed)
            <= main_queue.capacity().max(main_queue.restored_size)
        {
            return None;
        }
        debug!("fifo.evict_main");

        let (tail, queue_item) = main_queue.pop_with_zero_freq()?;
        debug_assert_eq!(queue_item.freq(), 0);
        debug!("fifo.evict_tail (main)";
            "tail" => %tail,
            "queue_item" => ?queue_item);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(tail, SegmentAction::EvictFromMain);

        Some(tail)
    }

    #[cfg(any(test, feature = "testexport"))]
    fn get_item(&self, ident: FileSegmentIdent) -> Option<QueueItem> {
        self.small_queue
            .get(ident)
            .map(|meta| QueueItem::from_small(meta.clone()))
            .or_else(|| {
                self.get_main_item(ident)
                    .map(|meta| QueueItem::from_main(meta.clone()))
            })
    }

    fn main_queue_total_size(&self) -> i64 {
        self.main_queue_size.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use tikv_util::worker_pool::WorkerPool;
    use tokio::{
        runtime::Runtime,
        time::{Duration, sleep},
    };

    use super::*;
    use crate::ia::manager::KeyspaceCacheSnapshot;

    #[test]
    fn test_fifo_diagnostics_identify_owner_and_bound_restore_output() {
        let segment = keyspace_ident(731, 0);
        let admit = FifoTask::Admit {
            ident: segment,
            keyspace_id: 731,
        };
        assert!(format!("{admit:?}").contains("keyspace_id: 731"));
        let load = FifoTask::LoadKeyspaceQueues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(731, 90)]),
            ..Default::default()
        });
        assert!(format!("{load:?}").contains("731: 90"));
        let start = FifoTask::StartRestore {
            unrestored_size: 45,
            main_queue_max_cap: 100,
        };
        assert!(format!("{start:?}").contains("unrestored_size: 45"));
        // A restore can contain millions of segments. Only log the count.
        let restore = FifoTask::RestoreKeyspaces(vec![(segment, Some(731)); 32], HashMap::new());
        assert_eq!(format!("{restore:?}"), "RestoreKeyspaces { segments: 32 }");
        let reconcile = FifoTask::ReconcileKeyspaceCaps {
            groups: Arc::default(),
            wanted: HashMap::from([(731, 80)]),
            target_total: 80,
            shrink_step: 4,
            main_queue_max_cap: 100,
        };
        let details = format!("{reconcile:?}");
        for field in [
            "731: 80",
            "target_total: 80",
            "shrink_step: 4",
            "main_queue_max_cap: 100",
        ] {
            assert!(details.contains(field), "{}", details);
        }
    }

    #[test]
    fn test_cancelled_memory_admission_releases_quota() {
        let runtime = Runtime::new().unwrap();
        let (fifo, _) = test_fifo(&runtime, 2, 4);
        let limiter = MemoryLimiter::new(16, None);
        let (done, wait) = tokio::sync::oneshot::channel();
        drop(wait);
        fifo.task_tx
            .send(FifoTask::AcquireMemory {
                limiter: limiter.clone(),
                bytes: 16,
                done,
            })
            .unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));
        assert_eq!(limiter.used(), 0);
    }

    fn test_ident(start_off: u64) -> FileSegmentIdent {
        FileSegmentIdent::new(42, start_off, start_off + 1)
    }

    fn insert_in_mem_segment(ctx: &SegmentDataContext, ident: FileSegmentIdent) {
        let memory_permit = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        ctx.set_segment_data_for_test(
            ident,
            FileSegmentData::in_memory(Bytes::from_static(b"x"), memory_permit),
        );
    }

    async fn wait_for_fifo_idle(fifo: &S3FifoHandle) {
        for _ in 0..50 {
            if fifo.flush_tasks().await.unwrap() == 0 {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
        panic!("wait for fifo idle timeout");
    }

    fn test_fifo(
        runtime: &Runtime,
        small_cap: i64,
        main_cap: i64,
    ) -> (S3FifoHandle, SegmentDataContext) {
        let segment_data_ctx = SegmentDataContext::new_for_test();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let fifo = S3FifoHandle::new(
            Arc::new(AtomicI64::new(small_cap)),
            Arc::new(AtomicI64::new(main_cap)),
            1,
            Duration::ZERO,
            worker_pool.handle(),
            segment_data_ctx.clone(),
            None,
        );
        (fifo, segment_data_ctx)
    }

    #[test]
    fn test_s3fifo_admission_inserts_small() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 2, 4);
        let ident = test_ident(0);

        insert_in_mem_segment(&segment_data_ctx, ident);
        fifo.read(ident, false).unwrap();
        assert!(runtime.block_on(fifo.get_item(ident)).unwrap().is_none());
        fifo.admit(ident, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        let queue_item = runtime.block_on(fifo.get_item(ident)).unwrap().unwrap();
        assert_eq!(queue_item.pos, QueueItemPos::Small);
        assert!(matches!(
            segment_data_ctx.get_segment_data(ident),
            Some(FileSegmentData::InMem(_))
        ));

        drop(fifo);
        drop(runtime);
    }

    #[test]
    fn test_main_admission_preserves_store_ownership() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        for (small_cap, memory_store) in [(0, false), (2, false), (2, true)] {
            let mut ctx = SegmentDataContext::new_for_test();
            ctx.bounded_memory_store = memory_store;
            let (tx, rx) = crossbeam::channel::unbounded();
            let mut fifo = S3Fifo::new(
                Arc::new(AtomicI64::new(small_cap)),
                Arc::new(AtomicI64::new(4)),
                1,
                Duration::ZERO,
                tx,
                rx,
                worker_pool.handle(),
                ctx.clone(),
                None,
            );
            let ident = test_ident(0);
            if small_cap > 0 {
                fifo.queue_state.insert_ghost(ident);
            }

            // A reader hits published data before the remote loader sends Admit.
            insert_in_mem_segment(&ctx, ident);
            fifo.read(ident, SHARED_MAIN_QUEUE, false, false);
            assert!(fifo.get_item(ident).is_none());
            assert_eq!(fifo.pending_tasks(), 0);
            fifo.read(ident, SHARED_MAIN_QUEUE, false, true);

            // Completion events stay queued, keeping the save counter deterministic.
            let expected_saves = usize::from(!memory_store);
            assert_eq!(fifo.pending_tasks(), expected_saves);
            assert_eq!(fifo.get_item(ident).unwrap().pos, QueueItemPos::Main);
            assert_eq!(fifo.queue_state.main_queue_total_size(), 1);
            fifo.read(ident, SHARED_MAIN_QUEUE, false, false);
            assert_eq!(fifo.pending_tasks(), expected_saves);

            // Re-admission of a tracked main entry must also bypass the store
            // in memory mode, while disk mode persists the replacement.
            fifo.read(ident, SHARED_MAIN_QUEUE, false, true);
            assert_eq!(fifo.pending_tasks(), 2 * expected_saves);
        }
    }

    #[test]
    fn test_evicted_pending_write_keeps_memory_permit_until_save_finishes() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (fifo, ctx) = test_fifo(&runtime, 0, 1);
        let memory = Arc::new(tokio::sync::Semaphore::new(2));

        // Hold the only blocking worker so both cache writes stay queued.
        // Dropping resume also releases the worker if an assertion panics.
        let (resume, resume_rx) = std::sync::mpsc::channel::<()>();
        let (ready, ready_rx) = std::sync::mpsc::channel();
        runtime.spawn_blocking(move || {
            ready.send(()).unwrap();
            let _ = resume_rx.recv();
        });
        ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        for offset in 0..2 {
            let ident = test_ident(offset);
            ctx.set_segment_data_for_test(
                ident,
                FileSegmentData::in_memory(
                    Bytes::from_static(b"x"),
                    memory.clone().try_acquire_owned().unwrap(),
                ),
            );
            fifo.admit(ident, SHARED_MAIN_QUEUE).unwrap();
            assert!(runtime.block_on(fifo.get_item(ident)).unwrap().is_some());
        }

        // A hit during a pending write must not submit another save.
        fifo.read(test_ident(1), false).unwrap();
        assert_eq!(runtime.block_on(fifo.flush_tasks()).unwrap(), 2);

        // Main-queue eviction must not unaccount bytes still owned by a write.
        assert!(ctx.get_segment_data(test_ident(0)).is_none());
        assert_eq!(memory.available_permits(), 0);
        drop(resume);
        runtime.block_on(wait_for_fifo_idle(&fifo));
        assert_eq!(memory.available_permits(), 2);
    }

    #[test]
    fn test_s3fifo_insert_main_flag_bypasses_small_queue() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 2, 4);
        let ident = test_ident(0);

        insert_in_mem_segment(&segment_data_ctx, ident);
        fifo.read(ident, true).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        let queue_item = runtime.block_on(fifo.get_item(ident)).unwrap().unwrap();
        assert_eq!(queue_item.pos, QueueItemPos::Main);
        assert!(matches!(
            segment_data_ctx.get_segment_data(ident),
            Some(FileSegmentData::InStore)
        ));

        drop(fifo);
        drop(runtime);
    }

    #[test]
    fn test_s3fifo_skips_save_when_segment_exceeds_live_main_capacity() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        for main_capacity in [0, 1] {
            for promote_hot in [false, true] {
                let ctx = SegmentDataContext::new_for_test();
                let main_cap = Arc::new(AtomicI64::new(4));
                let (tx, rx) = crossbeam::channel::unbounded();
                let mut fifo = S3Fifo::new(
                    Arc::new(AtomicI64::new(2)),
                    main_cap.clone(),
                    2,
                    Duration::ZERO,
                    tx,
                    rx,
                    worker_pool.handle(),
                    ctx.clone(),
                    None,
                );
                let ident = FileSegmentIdent::new(42, 0, 2);
                let permit = Arc::new(tokio::sync::Semaphore::new(2))
                    .try_acquire_many_owned(2)
                    .unwrap();
                ctx.set_segment_data_for_test(
                    ident,
                    FileSegmentData::in_memory(Bytes::from_static(b"xx"), permit),
                );

                if promote_hot {
                    fifo.read(ident, SHARED_MAIN_QUEUE, false, true);
                    for _ in 0..2 {
                        fifo.read(ident, SHARED_MAIN_QUEUE, false, false);
                    }
                }
                main_cap.store(main_capacity, Ordering::Relaxed);
                if promote_hot {
                    let incoming = test_ident(2);
                    insert_in_mem_segment(&ctx, incoming);
                    fifo.read(incoming, SHARED_MAIN_QUEUE, false, true);
                } else {
                    fifo.read(ident, SHARED_MAIN_QUEUE, true, false);
                }

                // A save retains its task counter until the completion is consumed.
                // This core does not process completions, so zero proves no save
                // was submitted, even if a background write would finish quickly.
                assert_eq!(fifo.pending_tasks(), 0);
                assert!(ctx.get_segment_data(ident).is_none());
                assert!(fifo.get_item(ident).is_none());

                // A recovered budget that fits exactly must allow saving again.
                main_cap.store(2, Ordering::Relaxed);
                let permit = Arc::new(tokio::sync::Semaphore::new(2))
                    .try_acquire_many_owned(2)
                    .unwrap();
                ctx.set_segment_data_for_test(
                    ident,
                    FileSegmentData::in_memory(Bytes::from_static(b"xx"), permit),
                );
                fifo.read(ident, SHARED_MAIN_QUEUE, true, false);
                assert_eq!(fifo.pending_tasks(), 1);
                assert_eq!(fifo.get_item(ident).unwrap().pos, QueueItemPos::Main);
            }
        }
    }

    #[test]
    fn test_s3fifo_trims_stored_segment_exceeding_main_capacity() {
        let runtime = Runtime::new().unwrap();
        for main_capacity in [0, 1] {
            let (fifo, ctx) = test_fifo(&runtime, 2, main_capacity);
            let ident = FileSegmentIdent::new(42, 0, 2);
            ctx.save_to_main_store(ident, Bytes::from_static(b"xx"))
                .unwrap();
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);

            fifo.read(ident, true).unwrap();
            runtime.block_on(wait_for_fifo_idle(&fifo));

            assert!(ctx.get_segment_data(ident).is_none());
            assert!(runtime.block_on(fifo.get_item(ident)).unwrap().is_none());
            assert!(ctx.remove_from_main_store(ident).unwrap().is_none());
        }
    }

    #[test]
    fn test_main_queue_size_tracks_cached_bytes_and_eviction() {
        let runtime = Runtime::new().unwrap();
        let main_cap = Arc::new(AtomicI64::new(35));
        let segment_data_ctx = SegmentDataContext::new_for_test();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let mut fifo = S3FifoHandle::new(
            Arc::new(AtomicI64::new(2)),
            main_cap.clone(),
            1,
            Duration::ZERO,
            worker_pool.handle(),
            segment_data_ctx.clone(),
            None,
        );

        let small = test_ident(100);
        insert_in_mem_segment(&segment_data_ctx, small);
        fifo.admit(small, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));
        assert_eq!(fifo.main_queue_size(), None);
        let restored = FileSegmentIdent::new(10, 0, 10);
        segment_data_ctx.set_segment_data_for_test(restored, FileSegmentData::InStore);
        fifo.read(restored, true).unwrap();
        fifo.finish_restore().unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));
        assert_eq!(fifo.main_queue_size(), Some(10));

        // Different segment lengths verify byte accounting rather than item count.
        for (size, expected) in [(20, 30), (30, 30)] {
            let ident = FileSegmentIdent::new(size, 0, size);
            segment_data_ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
            fifo.read(ident, true).unwrap();
            runtime.block_on(wait_for_fifo_idle(&fifo));
            assert_eq!(fifo.main_queue_size(), Some(expected));
        }

        main_cap.store(0, Ordering::Relaxed);
        fifo.trim_to_capacity().unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));
        assert_eq!(fifo.main_queue_size(), Some(0));

        // Sampling does not require the FIFO thread to process another task.
        fifo.stop();
        assert_eq!(fifo.main_queue_size(), Some(0));
    }

    #[test]
    fn test_s3fifo_hot_small_item_promotes_to_main() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 2, 4);
        let hot = test_ident(0);
        let cold = test_ident(1);
        let incoming = test_ident(2);

        insert_in_mem_segment(&segment_data_ctx, hot);
        insert_in_mem_segment(&segment_data_ctx, cold);
        insert_in_mem_segment(&segment_data_ctx, incoming);

        fifo.admit(hot, SHARED_MAIN_QUEUE).unwrap();
        fifo.read(hot, false).unwrap();
        fifo.read(hot, false).unwrap();
        fifo.admit(cold, SHARED_MAIN_QUEUE).unwrap();
        fifo.admit(incoming, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        let hot_item = runtime.block_on(fifo.get_item(hot)).unwrap().unwrap();
        assert_eq!(hot_item.pos, QueueItemPos::Main);
        assert!(matches!(
            segment_data_ctx.get_segment_data(hot),
            Some(FileSegmentData::InStore)
        ));

        let cold_item = runtime.block_on(fifo.get_item(cold)).unwrap().unwrap();
        assert_eq!(cold_item.pos, QueueItemPos::Small);
        assert!(matches!(
            segment_data_ctx.get_segment_data(cold),
            Some(FileSegmentData::InMem(_))
        ));

        let incoming_item = runtime.block_on(fifo.get_item(incoming)).unwrap().unwrap();
        assert_eq!(incoming_item.pos, QueueItemPos::Small);
        assert!(matches!(
            segment_data_ctx.get_segment_data(incoming),
            Some(FileSegmentData::InMem(_))
        ));

        drop(fifo);
        drop(runtime);
    }

    #[test]
    fn test_s3fifo_ghost_hit_promotes_reloaded_segment_to_main() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 1, 4);
        let evicted = test_ident(0);
        let survivor = test_ident(1);

        insert_in_mem_segment(&segment_data_ctx, evicted);
        insert_in_mem_segment(&segment_data_ctx, survivor);

        fifo.admit(evicted, SHARED_MAIN_QUEUE).unwrap();
        fifo.admit(survivor, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        assert!(runtime.block_on(fifo.get_item(evicted)).unwrap().is_none());
        assert!(segment_data_ctx.get_segment_data(evicted).is_none());

        insert_in_mem_segment(&segment_data_ctx, evicted);
        fifo.admit(evicted, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        let queue_item = runtime.block_on(fifo.get_item(evicted)).unwrap().unwrap();
        assert_eq!(queue_item.pos, QueueItemPos::Main);
        assert!(matches!(
            segment_data_ctx.get_segment_data(evicted),
            Some(FileSegmentData::InStore)
        ));

        let survivor_item = runtime.block_on(fifo.get_item(survivor)).unwrap().unwrap();
        assert_eq!(survivor_item.pos, QueueItemPos::Small);

        drop(fifo);
        drop(runtime);
    }

    #[test]
    fn test_s3fifo_main_queue_keeps_recently_accessed_item() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 0, 2);
        let hot = test_ident(0);
        let cold = test_ident(1);
        let incoming = test_ident(2);

        insert_in_mem_segment(&segment_data_ctx, hot);
        insert_in_mem_segment(&segment_data_ctx, cold);
        insert_in_mem_segment(&segment_data_ctx, incoming);

        fifo.admit(hot, SHARED_MAIN_QUEUE).unwrap();
        fifo.admit(cold, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        fifo.read(hot, false).unwrap();
        fifo.admit(incoming, SHARED_MAIN_QUEUE).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        let hot_item = runtime.block_on(fifo.get_item(hot)).unwrap().unwrap();
        assert_eq!(hot_item.pos, QueueItemPos::Main);
        assert!(matches!(
            segment_data_ctx.get_segment_data(hot),
            Some(FileSegmentData::InStore)
        ));

        assert!(runtime.block_on(fifo.get_item(cold)).unwrap().is_none());
        assert!(segment_data_ctx.get_segment_data(cold).is_none());

        let incoming_item = runtime.block_on(fifo.get_item(incoming)).unwrap().unwrap();
        assert_eq!(incoming_item.pos, QueueItemPos::Main);
        assert!(matches!(
            segment_data_ctx.get_segment_data(incoming),
            Some(FileSegmentData::InStore)
        ));

        drop(fifo);
        drop(runtime);
    }

    #[test]
    #[should_panic(expected = "avg_item_size must be positive")]
    fn test_queue_state_rejects_non_positive_avg_item_size() {
        let _ = QueueState::new(
            Arc::new(AtomicI64::new(1)),
            Arc::new(AtomicI64::new(1)),
            0,
            None,
        );
    }

    #[test]
    fn test_queue_state_skips_ghost_tracking_when_main_queue_is_smaller_than_item() {
        let small_cap = Arc::new(AtomicI64::new(1));
        let mut queue_state =
            QueueState::new(small_cap.clone(), Arc::new(AtomicI64::new(0)), 1, None);
        let ident = test_ident(0);

        assert!(!queue_state.is_in_ghost(ident));
        queue_state.insert_ghost(ident);
        assert!(!queue_state.is_in_ghost(ident));

        queue_state.insert_small(ident, SHARED_MAIN_QUEUE);
        small_cap.store(0, Ordering::Relaxed);
        assert!(matches!(
            queue_state.evict_small(),
            Some(SmallQueueAction::Evict(evicted)) if evicted == ident
        ));
        assert!(!queue_state.is_in_ghost(ident));
    }

    fn new_keyspace_fifo(worker_pool: &WorkerPool, small_cap: i64) -> (S3Fifo, SegmentDataContext) {
        let mut ctx = SegmentDataContext::new_for_test();
        // Keep admitted data in memory so tests need no main-store writes.
        ctx.bounded_memory_store = true;
        let (tx, rx) = crossbeam::channel::unbounded();
        let fifo = S3Fifo::new(
            Arc::new(AtomicI64::new(small_cap)),
            Arc::new(AtomicI64::new(0)),
            1,
            Duration::ZERO,
            tx,
            rx,
            worker_pool.handle(),
            ctx.clone(),
            None,
        );
        (fifo, ctx)
    }

    fn admit_keyspace_segment(
        fifo: &mut S3Fifo,
        ctx: &SegmentDataContext,
        keyspace_id: u32,
        ident: FileSegmentIdent,
    ) {
        insert_in_mem_segment(ctx, ident);
        fifo.read(ident, keyspace_id, false, true);
    }

    fn keyspace_ident(keyspace_id: u32, start_off: u64) -> FileSegmentIdent {
        FileSegmentIdent::new(u64::from(keyspace_id), start_off, start_off + 1)
    }

    #[test]
    fn test_keyspace_victim_is_independent_of_neighbor_usage() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        for hot in [false, true] {
            for busy in [false, true] {
                let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
                fifo.restore_keyspaces(Vec::new());
                fifo.queue_state.main_queue_max_cap = 2;
                fifo.reconcile_keyspace_caps(
                    Default::default(),
                    &HashMap::from([(1, 1), (2, 1)]),
                    2,
                    2,
                );
                let old = keyspace_ident(1, 0);
                let incoming = keyspace_ident(1, 1);
                let neighbor = keyspace_ident(2, 0);
                admit_keyspace_segment(&mut fifo, &ctx, 1, old);
                if hot {
                    fifo.read(old, 1, false, false);
                }
                if busy {
                    admit_keyspace_segment(&mut fifo, &ctx, 2, neighbor);
                }

                admit_keyspace_segment(&mut fifo, &ctx, 1, incoming);
                assert_eq!(fifo.get_item(old).is_some(), hot, "hot={hot}, busy={busy}");
                assert_eq!(fifo.get_item(incoming).is_some(), !hot);
                assert_eq!(fifo.get_item(neighbor).is_some(), busy);
                assert_eq!(fifo.queue_state.main_queue_usage(1), (1, 1));
            }
        }
    }

    #[test]
    fn test_keyspace_queue_evicts_only_its_own_segments() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        for start_off in 0..2 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
            admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, start_off));
        }
        fifo.set_keyspace_targets(&HashMap::from([(1, 2), (2, 2)]), i64::MAX);

        // Keyspace 1 grows past its cap and evicts its own oldest segment.
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 2));
        assert!(fifo.get_item(keyspace_ident(1, 0)).is_none());
        assert!(fifo.get_item(keyspace_ident(1, 2)).is_some());
        for start_off in 0..2 {
            assert!(fifo.get_item(keyspace_ident(2, start_off)).is_some());
        }
        assert_eq!(fifo.queue_state.main_queue_total_size(), 4);
        assert_eq!(fifo.queue_state.item_keyspace_ids.len(), 4);

        // A hit from another keyspace does not move the segment.
        fifo.read(keyspace_ident(1, 1), 2, false, false);
        assert!(
            fifo.queue_state.main_queues[&1]
                .get(keyspace_ident(1, 1))
                .is_some()
        );
    }

    #[test]
    fn test_keyspace_queues_shrink_by_step_and_drop_departed_keyspaces() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        let shared_cap =
            |fifo: &S3Fifo| fifo.queue_state.main_queues[&SHARED_MAIN_QUEUE].capacity();

        // A keyspace queue created between reconciliations starts at the floor.
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        assert_eq!(
            fifo.queue_state.main_queues[&1].capacity(),
            MAIN_QUEUE_MIN_SEGMENT_COUNT
        );

        // Each reconciliation shrinks the queue by at most the step, and the
        // shared queue capacity mirrors the node total.
        let targets = HashMap::from([(1, 100)]);
        for expected in [206, 156, 106, 100, 100] {
            fifo.set_keyspace_targets(&targets, 50);
            assert_eq!(fifo.queue_state.main_queues[&1].capacity(), expected);
            assert_eq!(shared_cap(&fifo), expected);
        }

        // Keyspace 1 has no IA data any more: its queue moves toward 0, then
        // its segments are evicted and the queue is removed.
        fifo.set_keyspace_targets(&HashMap::new(), 60);
        assert_eq!(fifo.queue_state.main_queues[&1].capacity(), 40);
        fifo.set_keyspace_targets(&HashMap::new(), 60);
        assert!(!fifo.queue_state.main_queues.contains_key(&1));
        assert!(ctx.get_segment_data(keyspace_ident(1, 0)).is_none());
        assert_eq!(fifo.queue_state.main_queue_total_size(), 0);
        assert_eq!(shared_cap(&fifo), 0);
    }

    #[test]
    fn test_keyspace_zero_target_blocks_readmission() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        fifo.set_keyspace_targets(&HashMap::from([(1, 0), (2, 2)]), i64::MAX);
        assert!(!fifo.queue_state.main_queues.contains_key(&1));

        for keyspace_id in [1, 2, 3] {
            let ident = keyspace_ident(keyspace_id, 1);
            admit_keyspace_segment(&mut fifo, &ctx, keyspace_id, ident);
            assert_eq!(fifo.get_item(ident).is_some(), keyspace_id == 2);
            assert_eq!(ctx.get_segment_data(ident).is_some(), keyspace_id == 2);
        }
        assert_eq!(fifo.queue_state.main_queue_usage(1), (0, 0));
        assert_eq!(fifo.queue_state.main_queue_usage(2), (1, 2));
        assert_eq!(fifo.queue_state.main_queue_usage(3), (0, 0));
    }

    #[test]
    fn test_keyspace_new_queue_stays_within_node_target() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        fifo.set_keyspace_targets(&HashMap::from([(1, 4)]), i64::MAX);
        fifo.set_keyspace_targets(&HashMap::from([(1, 0), (2, 4)]), 1);
        for start_off in 0..4 {
            admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, start_off));
        }
        assert!(fifo.queue_state.main_queue_total_size() <= 4);
        assert_eq!(fifo.queue_state.main_queue_usage(2), (1, 1));
    }

    #[test]
    fn test_next_keyspace_caps_shrinks_together_and_grows_into_freed_room() {
        // Two queues over their targets release 4 + 4 per round, split by
        // excess (40:10), so the 80:20 split holds.
        let caps = next_keyspace_caps(
            &HashMap::from([(1, 80), (2, 20)]),
            &HashMap::from([(1, 40), (2, 10)]),
            4,
        );
        assert_eq!(caps, HashMap::from([(1, 74), (2, 19)]));

        // A queue barely over its target adds only its excess to the release,
        // so it does not speed up the other queue's shrink.
        let caps = next_keyspace_caps(
            &HashMap::from([(1, 100), (2, 21)]),
            &HashMap::from([(1, 50), (2, 20)]),
            4,
        );
        assert_eq!(caps, HashMap::from([(1, 96), (2, 21)]));

        // A shrinks from 400 to 80 by one step; B is at its target and does
        // not take the slack.
        let caps = next_keyspace_caps(
            &HashMap::from([(1, 400), (2, 20)]),
            &HashMap::from([(1, 80), (2, 20)]),
            4,
        );
        assert_eq!(caps, HashMap::from([(1, 396), (2, 20)]));

        // B grows only by what A frees, so the total stays at the target.
        let caps = next_keyspace_caps(
            &HashMap::from([(1, 200), (2, 10)]),
            &HashMap::from([(1, 10), (2, 200)]),
            4,
        );
        assert_eq!(caps, HashMap::from([(1, 196), (2, 14)]));

        // With room under the target total, a queue grows straight to its
        // target. A keyspace without a queue takes no room yet.
        let caps = next_keyspace_caps(
            &HashMap::from([(1, 10)]),
            &HashMap::from([(1, 50), (2, 30)]),
            4,
        );
        assert_eq!(caps, HashMap::from([(1, 50)]));

        // Growing queues split the limited room by their shortfalls.
        let caps = next_keyspace_caps(
            &HashMap::from([(1, 100), (2, 0), (3, 0)]),
            &HashMap::from([(1, 0), (2, 30), (3, 10)]),
            8,
        );
        assert_eq!(caps, HashMap::from([(1, 92), (2, 6), (3, 2)]));
    }

    #[test]
    fn test_split_keyspace_caps_keeps_other_keyspaces_when_one_grows() {
        let current = HashMap::from([(1, 60), (2, 40)]);

        // With enough room every keyspace gets what it wants.
        let wanted = HashMap::from([(1, 60), (2, 30)]);
        assert_eq!(split_keyspace_caps(&current, &wanted, 90), wanted);

        // Keyspace 1 raises its ratio on a full node: keyspace 2 keeps its
        // capacity and keyspace 1 waits for more room.
        let wanted = HashMap::from([(1, 90), (2, 40)]);
        assert_eq!(
            split_keyspace_caps(&current, &wanted, 100),
            HashMap::from([(1, 60), (2, 40)])
        );

        // A new keyspace on a full node takes nothing from existing ones.
        let wanted = HashMap::from([(1, 60), (2, 40), (3, 10)]);
        assert_eq!(
            split_keyspace_caps(&current, &wanted, 100),
            HashMap::from([(1, 60), (2, 40), (3, 0)])
        );

        // Free room goes to keyspaces below their wanted capacity in
        // proportion to their shortfall.
        let current = HashMap::from([(1, 60), (2, 20)]);
        let wanted = HashMap::from([(1, 60), (2, 50), (3, 10)]);
        assert_eq!(
            split_keyspace_caps(&current, &wanted, 100),
            HashMap::from([(1, 60), (2, 35), (3, 5)])
        );

        // When the node total itself drops, kept capacities shrink in
        // proportion.
        let current = HashMap::from([(1, 60), (2, 40)]);
        let wanted = HashMap::from([(1, 60), (2, 40)]);
        assert_eq!(
            split_keyspace_caps(&current, &wanted, 80),
            HashMap::from([(1, 48), (2, 32)])
        );
    }

    #[test]
    fn test_unread_keyspace_keeps_its_share_across_rounds() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        let gib = 1_i64 << 30;
        fifo.set_keyspace_targets(&HashMap::from([(1, 100 * gib)]), i64::MAX);

        // Keyspace 2 has IA data but no cached segment yet. Its share is
        // settled in one round and holds while keyspace 1 still wants more.
        let wanted = HashMap::from([(1, 200 * gib), (2, 100 * gib)]);
        for _ in 0..10 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 200 * gib, 4 * gib);
            assert_eq!(
                fifo.keyspace_caps(),
                HashMap::from([(1, 150 * gib), (2, 50 * gib)])
            );
        }
        // Its first read can use the whole share.
        assert_eq!(fifo.queue_state.main_queue_usage(2), (0, 50 * gib));
    }

    #[test]
    fn test_restart_keeps_shares_without_the_restore_floor() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Before the restart the node was full, and keyspace 2 had a cap
        // below the 256-segment floor that a queue without a manifest starts
        // with. Keyspace 3 appeared after the last manifest write.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 900), (2, 100)]),
            ..Default::default()
        });
        let restored = [keyspace_ident(2, 0), keyspace_ident(3, 0)];
        for ident in restored {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        fifo.restore_keyspaces(vec![(restored[0], Some(2)), (restored[1], Some(3))]);
        assert_eq!(
            fifo.keyspace_caps(),
            HashMap::from([(1, 900), (2, 100), (3, 0)])
        );

        // Split five spare bytes by shortfall (200:300), ignoring the floor.
        let wanted = HashMap::from([(1, 900), (2, 300), (3, 300)]);
        for _ in 0..10 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 1005, 50);
            assert_eq!(
                fifo.keyspace_caps(),
                HashMap::from([(1, 900), (2, 102), (3, 3)])
            );
        }
    }

    #[test]
    fn test_restart_divides_spare_bytes_without_diluting_persisted_shares() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 90)]),
            ..Default::default()
        });
        let mut segments = Vec::new();
        for (owner, bytes) in [(2, 8), (3, 12)] {
            let ident = FileSegmentIdent::new(owner as u64, 0, bytes);
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
            segments.push((ident, Some(owner)));
        }
        fifo.restore_keyspaces(segments);
        let wanted = HashMap::from([(1, 100), (2, 100), (3, 100)]);
        fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100, 50);
        assert_eq!(
            fifo.keyspace_caps(),
            HashMap::from([(1, 90), (2, 4), (3, 4)])
        );
    }

    #[test]
    fn test_multi_round_node_shrink_keeps_keyspace_proportions() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 0));
        let gib = 1_i64 << 30;
        fifo.set_keyspace_targets(&HashMap::from([(1, 80 * gib), (2, 20 * gib)]), i64::MAX);
        let assert_caps_near = |fifo: &S3Fifo, expected: [i64; 2]| {
            let caps = fifo.keyspace_caps();
            for (keyspace_id, expected) in [(1, expected[0]), (2, expected[1])] {
                // Integer division may leave a few bytes per round.
                assert!((caps[&keyspace_id] - expected).abs() <= 64, "{:?}", caps);
            }
        };

        // The node total drops from 100 to 50 GiB while both keyspaces still
        // want 80. Shrinking takes several rounds and keeps the 80:20 split.
        let wanted = HashMap::from([(1, 80 * gib), (2, 80 * gib)]);
        for _ in 0..3 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 50 * gib, 4 * gib);
        }
        let caps = fifo.keyspace_caps();
        assert!((caps[&1] - 4 * caps[&2]).abs() <= 64, "{:?}", caps);
        for _ in 0..20 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 50 * gib, 4 * gib);
        }
        assert_caps_near(&fifo, [40 * gib, 10 * gib]);

        // The budget recovers to 70 GiB, still below what the queues held
        // before: the split stays 80:20 and keyspace 2 does not grow at
        // keyspace 1's expense.
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 0));
        fifo.set_keyspace_targets(&HashMap::from([(1, 80 * gib), (2, 20 * gib)]), i64::MAX);
        for _ in 0..3 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 50 * gib, 4 * gib);
        }
        for _ in 0..20 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 70 * gib, 4 * gib);
        }
        assert_caps_near(&fifo, [56 * gib, 14 * gib]);
    }

    #[test]
    fn test_reverted_ratio_cut_keeps_live_keyspace_cap() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 0));
        fifo.set_keyspace_targets(&HashMap::from([(1, 80), (2, 20)]), i64::MAX);

        // Keyspace 1 cuts its ratio for one round and gives 4 to keyspace 2,
        // then restores it on a node that is not over budget.
        fifo.reconcile_keyspace_caps(
            Default::default(),
            &HashMap::from([(1, 0), (2, 100)]),
            100,
            4,
        );
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 76), (2, 24)]));
        let wanted = HashMap::from([(1, 80), (2, 100)]);
        for _ in 0..20 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100, 4);
        }
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 76), (2, 24)]));
    }

    #[test]
    fn test_small_queue_promotes_to_segment_keyspace_queue() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 1);
        fifo.restore_keyspaces(Vec::new());
        let hot = keyspace_ident(7, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 7, hot);
        assert_eq!(fifo.get_item(hot).unwrap().pos, QueueItemPos::Small);
        fifo.read(hot, 8, false, false);
        fifo.read(hot, 8, false, false);

        // The next admission overflows small; the hot entry keeps its keyspace.
        admit_keyspace_segment(&mut fifo, &ctx, 8, keyspace_ident(8, 0));
        assert!(fifo.queue_state.main_queues[&7].get(hot).is_some());
        assert!(!fifo.queue_state.main_queues.contains_key(&8));
    }

    #[test]
    fn test_small_queue_segment_follows_its_group_when_its_keyspace_id_is_reused() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 1);
        fifo.restore_keyspaces(Vec::new());
        let groups = cache_groups(&[(1, 1), (2, 1)], &[(1, 100)]);
        fifo.reconcile_keyspace_caps(groups, &HashMap::from([(1, 10)]), 10, i64::MAX);
        let hot = keyspace_ident(1, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 1, hot);
        assert_eq!(fifo.get_item(hot).unwrap().pos, QueueItemPos::Small);

        // Instance 1 is gone, its group moves to queue 2, and a new ungrouped
        // keyspace reuses ID 1 while the branch keeps the segment hot.
        let groups = cache_groups(&[(2, 2)], &[(2, 100)]);
        let wanted = HashMap::from([(1, 10), (2, 10)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 20, i64::MAX);
        fifo.read(hot, 2, false, false);
        fifo.read(hot, 2, false, false);

        // The next admission overflows small and promotes the hot segment.
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 0));
        assert!(fifo.queue_state.main_queues[&2].get(hot).is_some());
        assert!(fifo.queue_state.main_queues[&1].get(hot).is_none());
    }

    #[test]
    fn test_small_queue_segment_stays_in_group_when_its_branch_id_is_reused() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 1);
        fifo.restore_keyspaces(Vec::new());
        let groups = cache_groups(&[(1, 1), (2, 1), (3, 1)], &[(1, 100)]);
        fifo.reconcile_keyspace_caps(groups, &HashMap::from([(1, 10)]), 10, i64::MAX);
        let hot = keyspace_ident(1, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 2, hot);
        assert_eq!(fifo.get_item(hot).unwrap().pos, QueueItemPos::Small);

        // Branch 2 is gone and a new ungrouped keyspace reuses ID 2 while
        // branch 3 keeps the segment hot.
        let groups = cache_groups(&[(1, 1), (3, 1)], &[(1, 100)]);
        let wanted = HashMap::from([(1, 10), (2, 10)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 20, i64::MAX);
        fifo.read(hot, 3, false, false);
        fifo.read(hot, 3, false, false);

        // The next admission overflows small and promotes the hot segment.
        admit_keyspace_segment(&mut fifo, &ctx, 3, keyspace_ident(3, 0));
        assert!(fifo.queue_state.main_queues[&1].get(hot).is_some());
        assert!(fifo.queue_state.main_queues[&2].get(hot).is_none());
    }

    fn cache_groups(
        queue_ids: &[(u32, u32)],
        group_keys: &[(u32, u64)],
    ) -> Arc<KeyspaceCacheGroups> {
        Arc::new(KeyspaceCacheGroups {
            queue_ids: queue_ids.iter().copied().collect(),
            group_keys: group_keys.iter().copied().collect(),
        })
    }

    #[test]
    fn test_reconcile_merges_branch_queue_into_group_queue() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // After a restart, segments of instance 1 and branch 2 are restored to
        // the queues of their shards' keyspaces.
        let restored = [
            keyspace_ident(1, 0),
            keyspace_ident(2, 0),
            keyspace_ident(1, 1),
        ];
        for ident in restored {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        fifo.restore_keyspaces(vec![
            (restored[0], Some(1)),
            (restored[1], Some(2)),
            (restored[2], Some(1)),
        ]);

        // The first reconciliation merges branch 2's queue into queue 1.
        let groups = cache_groups(&[(1, 1), (2, 1)], &[(1, 100)]);
        fifo.reconcile_keyspace_caps(groups, &HashMap::from([(1, 10)]), 10, i64::MAX);
        assert!(!fifo.queue_state.main_queues.contains_key(&2));
        let queue = &fifo.queue_state.main_queues[&1];
        let expected_order = [restored[0], restored[2], restored[1]];
        assert!(queue.queue.iter().eq(expected_order.iter()));
        assert_eq!(queue.total_size.load(Ordering::Relaxed), 3);
        assert_eq!(fifo.queue_state.main_queue_total_size(), 3);
        for ident in restored {
            assert_eq!(fifo.queue_state.item_keyspace_ids[&ident], 1);
        }
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 10)]));

        // A new segment of branch 2 joins queue 1.
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 1));
        assert!(
            fifo.queue_state.main_queues[&1]
                .get(keyspace_ident(2, 1))
                .is_some()
        );
        assert!(!fifo.queue_state.main_queues.contains_key(&2));
    }

    #[test]
    fn test_restore_reassigns_only_whole_shared_segments_above_cap() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        let shared = [keyspace_ident(8, 0), keyspace_ident(8, 1)];
        let private = keyspace_ident(9, 0);
        let large = FileSegmentIdent::new(8, 2, 4);
        let mut segments = vec![
            (large, Some(1)),
            (shared[0], Some(1)),
            (shared[1], Some(1)),
            (private, Some(1)),
        ];
        for &(id, _) in &segments {
            ctx.set_segment_data_for_test(id, FileSegmentData::InStore);
        }
        let alternatives = HashMap::from([(8, vec![3, 2])]);
        let original = segments.clone();
        fifo.reassign_restored_overflow(&mut segments, &alternatives);
        assert_eq!(segments, original);

        let caps = HashMap::from([(1, 4), (2, 1), (3, 2)]);
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: caps.clone(),
            ..Default::default()
        });
        // An early admission leaves one byte in each alternate queue.
        let early = keyspace_ident(3, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 3, early);
        segments.push((early, Some(3)));
        fifo.reassign_restored_overflow(&mut segments, &alternatives);
        assert_eq!(
            segments,
            [
                (large, Some(1)),
                (shared[0], Some(2)),
                (shared[1], Some(1)),
                (private, Some(1))
            ]
        );
        fifo.restore_keyspaces(segments);
        assert_eq!(fifo.keyspace_caps(), caps);
        assert_eq!(fifo.queue_state.main_queue_usage(1), (4, 4));
        assert_eq!(fifo.queue_state.main_queue_usage(2), (1, 1));
        assert_eq!(fifo.queue_state.main_queue_usage(3), (1, 2));
    }

    #[test]
    fn test_restore_shared_segment_reserves_room_for_branch_before_regroup() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        let caps = HashMap::from([(1, 1), (2, 2)]);
        fifo.queue_state.main_queue_max_cap = 3;
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: caps.clone(),
            group_keys: HashMap::from([(1, 100), (2, 200)]),
        });

        // Branch 11 shares an SST with instance 2. The latter appears to
        // have one spare byte, but its branch 22 already uses that byte.
        let private = keyspace_ident(7, 0);
        let shared = keyspace_ident(8, 0);
        let branch = keyspace_ident(9, 0);
        let orphan = keyspace_ident(10, 0);
        let mut segments = vec![
            (private, Some(2)),
            (shared, Some(11)),
            (branch, Some(22)),
            (orphan, None),
        ];
        for &(id, _) in &segments {
            ctx.set_segment_data_for_test(id, FileSegmentData::InStore);
        }
        fifo.reassign_restored_overflow(&mut segments, &HashMap::from([(8, vec![2])]));
        assert_eq!(segments[1].1, Some(11));
        fifo.restore_keyspaces(segments);
        let groups = cache_groups(&[(1, 1), (11, 1), (2, 2), (22, 2)], &[(1, 100), (2, 200)]);
        fifo.reconcile_keyspace_caps(groups, &caps, 3, 3);
        assert_eq!(fifo.keyspace_caps(), caps);
        assert_eq!(fifo.queue_state.main_queue_usage(1), (1, 1));
        assert_eq!(fifo.queue_state.main_queue_usage(2), (2, 2));
        assert!(fifo.get_item(private).is_some());
        assert!(fifo.get_item(shared).is_some());
        assert!(fifo.get_item(branch).is_some());
        assert!(fifo.get_item(orphan).is_none());
    }

    #[test]
    fn test_restart_merges_persisted_cap_of_branch_queue_into_group() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Before the restart branch 2 had its own queue. After the restart it
        // joins the group of instance 1, and keyspace 3 wants more room.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 800), (2, 100), (3, 100)]),
            ..Default::default()
        });
        let restored = keyspace_ident(2, 0);
        ctx.set_segment_data_for_test(restored, FileSegmentData::InStore);
        fifo.restore_keyspaces(vec![(restored, Some(2))]);

        // The group queue keeps both persisted caps, so only the one free
        // byte goes to keyspace 3.
        let groups = cache_groups(&[(1, 1), (2, 1)], &[(1, 100)]);
        let wanted = HashMap::from([(1, 900), (3, 300)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 1001, 50);
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 900), (3, 101)]));
        assert!(fifo.queue_state.main_queues[&1].get(restored).is_some());
    }

    #[test]
    fn test_restart_keeps_group_share_when_branch_queue_has_no_persisted_cap() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Branch 2 cached into group queue 1, so only queue 1 has a persisted
        // cap. After the restart the branch's own files come back to queue 2.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 800), (3, 200)]),
            ..Default::default()
        });
        let restored = [keyspace_ident(1, 0), keyspace_ident(2, 0)];
        for ident in restored {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        fifo.restore_keyspaces(vec![(restored[0], Some(1)), (restored[1], Some(2))]);

        // The branch's bytes are already in the group's cap, so keyspace 3
        // keeps its share on a full node.
        let groups = cache_groups(&[(1, 1), (2, 1)], &[(1, 100)]);
        let wanted = HashMap::from([(1, 1100), (3, 200)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 1000, 50);
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 800), (3, 200)]));
    }

    #[test]
    fn test_restart_moves_group_cap_whose_queue_id_changed_while_down() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Before the restart group 100 cached in queue 1. While the store was
        // down, instance 1 was gone, the group moved to branch 2's queue, and
        // a new instance reused ID 1.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 800), (3, 200)]),
            group_keys: HashMap::from([(1, 100)]),
        });
        let branch_segment = keyspace_ident(2, 0);
        let new_instance_segment = keyspace_ident(1, 0);
        for ident in [branch_segment, new_instance_segment] {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        fifo.restore_keyspaces(vec![
            (branch_segment, Some(2)),
            (new_instance_segment, Some(1)),
        ]);

        // The group keeps its persisted cap on a full node, and the new
        // instance's segment stays in its own queue.
        let groups = cache_groups(&[(2, 2)], &[(2, 100)]);
        let wanted = HashMap::from([(1, 1), (2, 800), (3, 200)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 1001, 50);
        assert_eq!(
            fifo.keyspace_caps(),
            HashMap::from([(1, 1), (2, 800), (3, 200)])
        );
        assert!(
            fifo.queue_state.main_queues[&1]
                .get(new_instance_segment)
                .is_some()
        );
        assert!(
            fifo.queue_state.main_queues[&2]
                .get(branch_segment)
                .is_some()
        );
        let persisted = fifo.reconciled_keyspace_queues.lock().unwrap().clone();
        assert_eq!(persisted.unwrap().group_keys, HashMap::from([(2, 100)]));
    }

    #[test]
    fn test_restart_moves_swapped_group_caps_independently() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, _ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Before the restart group 100 cached in queue 1 and group 200 in
        // queue 2. While the store was down, both IDs were reused and the
        // groups swapped queues.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 600), (2, 300)]),
            group_keys: HashMap::from([(1, 100), (2, 200)]),
        });

        // Each group keeps its own persisted cap on a full node.
        let groups = cache_groups(&[(1, 1), (2, 2)], &[(2, 100), (1, 200)]);
        let wanted = HashMap::from([(1, 1000), (2, 1000)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 900, 50);
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 300), (2, 600)]));
    }

    #[test]
    fn test_admission_uses_groups_changed_since_the_last_reconcile() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 1);
        fifo.restore_keyspaces(Vec::new());
        let configs = Arc::new(TestCacheGroups::new(cache_groups(
            &[(1, 1), (2, 1)],
            &[(1, 100)],
        )));
        assert!(fifo.keyspace_cache_configs.set(configs.clone()).is_ok());
        fifo.reconcile_keyspace_caps(
            configs.cache_groups(),
            &HashMap::from([(1, 10)]),
            10,
            i64::MAX,
        );

        // Branch 2 is gone and a new ungrouped keyspace reuses ID 2 before
        // the next reconcile. Its first segment uses its own queue.
        configs.set(cache_groups(&[], &[]));
        let ident = keyspace_ident(2, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 2, ident);
        assert_eq!(fifo.queue_state.small_queue.items[&ident].keyspace_id, 2);
    }

    #[test]
    fn test_reconcile_with_older_groups_than_admission_is_skipped() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 1);
        fifo.restore_keyspaces(Vec::new());
        let old_groups = cache_groups(&[(1, 1), (2, 1)], &[(1, 100)]);
        let configs = Arc::new(TestCacheGroups::new(old_groups.clone()));
        assert!(fifo.keyspace_cache_configs.set(configs.clone()).is_ok());
        let wanted = HashMap::from([(1, 10)]);
        fifo.reconcile_keyspace_caps(old_groups.clone(), &wanted, 10, i64::MAX);

        // Branch 2 leaves the group, and an admission applies the new groups.
        configs.set(cache_groups(&[], &[]));
        let ident = keyspace_ident(2, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 2, ident);

        // A reconcile computed from the old groups does not move it back.
        fifo.reconcile_keyspace_caps(old_groups, &wanted, 10, i64::MAX);
        assert_eq!(fifo.queue_state.small_queue.items[&ident].keyspace_id, 2);
    }

    struct TestCacheGroups(Mutex<Arc<KeyspaceCacheGroups>>);

    impl TestCacheGroups {
        fn new(groups: Arc<KeyspaceCacheGroups>) -> Self {
            Self(Mutex::new(groups))
        }

        fn set(&self, groups: Arc<KeyspaceCacheGroups>) {
            *self.0.lock().unwrap() = groups;
        }
    }

    impl KeyspaceCacheConfigs for TestCacheGroups {
        fn snapshot(&self) -> Option<KeyspaceCacheSnapshot> {
            Some(KeyspaceCacheSnapshot {
                groups: self.cache_groups(),
                ..Default::default()
            })
        }

        fn cache_groups(&self) -> Arc<KeyspaceCacheGroups> {
            self.0.lock().unwrap().clone()
        }
    }

    #[test]
    fn test_reconcile_keeps_groups_apart_when_queue_ids_swap() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        let groups = cache_groups(&[(1, 1), (3, 1), (2, 2), (4, 2)], &[(1, 100), (2, 200)]);
        let wanted = HashMap::from([(1, 10), (2, 10)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 20, i64::MAX);
        admit_keyspace_segment(&mut fifo, &ctx, 3, keyspace_ident(3, 0));
        admit_keyspace_segment(&mut fifo, &ctx, 4, keyspace_ident(4, 0));

        // Group 100 moves to queue 3 while group 200 moves to the reused ID 1.
        let groups = cache_groups(&[(3, 3), (1, 1), (4, 1)], &[(3, 100), (1, 200)]);
        let wanted = HashMap::from([(3, 10), (1, 10)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 20, i64::MAX);
        let queues = &fifo.queue_state.main_queues;
        assert_eq!(
            queues[&3].queue.iter().copied().collect::<Vec<_>>(),
            vec![keyspace_ident(3, 0)]
        );
        assert_eq!(
            queues[&1].queue.iter().copied().collect::<Vec<_>>(),
            vec![keyspace_ident(4, 0)]
        );
        assert!(!queues.contains_key(&2));
    }

    #[test]
    fn test_reconcile_moves_group_queue_when_its_keyspace_id_is_reused() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        let groups = cache_groups(&[(1, 1), (2, 1), (3, 1)], &[(1, 100)]);
        fifo.reconcile_keyspace_caps(groups, &HashMap::from([(1, 10)]), 10, i64::MAX);
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 0));
        admit_keyspace_segment(&mut fifo, &ctx, 3, keyspace_ident(3, 0));

        // Instance 1 is gone and a new ungrouped keyspace reuses ID 1. The
        // group's segments and cap follow its key to queue 2.
        let groups = cache_groups(&[(2, 2), (3, 2)], &[(2, 100)]);
        fifo.reconcile_keyspace_caps(groups, &HashMap::from([(2, 10)]), 10, i64::MAX);
        assert!(!fifo.queue_state.main_queues.contains_key(&1));
        for ident in [keyspace_ident(2, 0), keyspace_ident(3, 0)] {
            assert!(fifo.queue_state.main_queues[&2].get(ident).is_some());
        }
        assert_eq!(fifo.keyspace_caps(), HashMap::from([(2, 10)]));
    }

    // On a full node, a keyspace without a share reads between
    // restore and the first reconciliation; the restart must not turn those
    // reads into a share taken from the other keyspaces.
    #[test]
    fn test_restart_window_reads_do_not_take_share_on_full_node() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let wanted = HashMap::from([(1, 1000), (2, 500)]);

        // Without a restart, keyspace 2 gets nothing on the full node, even
        // after it reads.
        let (mut live, live_ctx) = new_keyspace_fifo(&worker_pool, 0);
        live.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut live, &live_ctx, 1, keyspace_ident(1, 0));
        live.set_keyspace_targets(&HashMap::from([(1, 1000)]), i64::MAX);
        live.reconcile_keyspace_caps(Default::default(), &wanted, 1000, 50);
        for start_off in 0..100 {
            admit_keyspace_segment(&mut live, &live_ctx, 2, keyspace_ident(2, start_off));
        }
        live.reconcile_keyspace_caps(Default::default(), &wanted, 1000, 50);
        assert_eq!(live.keyspace_caps(), HashMap::from([(1, 1000)]));

        // Restart with the caps persisted before it, and the same reads by
        // keyspace 2 before the first reconciliation.
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        let persisted = live.reconciled_keyspace_queues.lock().unwrap().clone();
        fifo.load_keyspace_queues(persisted.unwrap());
        let restored = keyspace_ident(1, 0);
        ctx.set_segment_data_for_test(restored, FileSegmentData::InStore);
        fifo.restore_keyspaces(vec![(restored, Some(1))]);
        for start_off in 0..100 {
            admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, start_off));
        }
        fifo.reconcile_keyspace_caps(Default::default(), &wanted, 1000, 50);
        assert_eq!(fifo.keyspace_caps(), live.keyspace_caps());
    }

    #[test]
    fn test_restart_window_admits_up_to_persisted_cap_without_restored_segments() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 400), (2, 100)]),
            ..Default::default()
        });
        let restored = keyspace_ident(2, 0);
        ctx.set_segment_data_for_test(restored, FileSegmentData::InStore);
        fifo.restore_keyspaces(vec![(restored, Some(2))]);

        // Keyspace 1 had a share before the restart but no restored segment.
        // Before the first reconciliation it admits up to its persisted cap.
        for start_off in 0..500 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        assert_eq!(fifo.queue_state.main_queue_usage(1), (400, 400));
    }

    #[test]
    fn test_admission_before_restore_follows_persisted_caps() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 4)]),
            ..Default::default()
        });

        // Raft-log recovery reads IA files while shards load, before restore.
        // Keyspace 1 stays within its persisted cap, and keyspace 2, which had
        // no share, admits nothing into main.
        for start_off in 0..8 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        let ident = keyspace_ident(2, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 2, ident);
        assert_eq!(fifo.queue_state.main_queue_usage(1), (4, 4));
        assert!(fifo.get_item(ident).is_none());
        assert!(ctx.get_segment_data(ident).is_none());
    }

    #[test]
    fn test_restart_window_reads_of_reused_keyspace_id_keep_group_share() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Before the restart group 100 cached in queue 1. While the store was
        // down, instance 1 was gone, the group moved to branch 2's queue, and
        // a new instance reused ID 1.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 800), (3, 200)]),
            group_keys: HashMap::from([(1, 100)]),
        });

        // Recovery reads of the new instance before restore admit under the
        // old group's cap.
        for start_off in 1..=50 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        let branch_segment = keyspace_ident(2, 0);
        let new_instance_segment = keyspace_ident(1, 0);
        for ident in [branch_segment, new_instance_segment] {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        fifo.restore_keyspaces(vec![
            (branch_segment, Some(2)),
            (new_instance_segment, Some(1)),
        ]);

        // The group keeps its share. Six spare bytes follow the new instance
        // and group shortfalls (1000:200), regardless of restored bytes.
        let groups = cache_groups(&[(2, 2)], &[(2, 100)]);
        let wanted = HashMap::from([(1, 1000), (2, 1000), (3, 200)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 1006, 50);
        assert_eq!(
            fifo.keyspace_caps(),
            HashMap::from([(1, 5), (2, 801), (3, 200)])
        );
    }

    // A queue whose cap is above its cached bytes frees no disk while its cap
    // shrinks, yet a growing queue can already write into the granted room.
    #[test]
    fn test_shrinking_keyspace_frees_disk_before_growing_keyspace_writes() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        for start_off in 0..60 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        fifo.set_keyspace_targets(&HashMap::from([(1, 90)]), i64::MAX);

        // Non-cache data grows and the disk budget drops to 60. Keyspace 1
        // cuts its ratio to 0 while keyspace 2 wants 60.
        fifo.queue_state.main_queue_max_cap = 60;
        let wanted = HashMap::from([(2, 60)]);
        let mut start_off = 60;
        for round in 1..=5 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 60, 4);
            assert_eq!(
                fifo.keyspace_caps(),
                HashMap::from([(1, 90 - 4 * round), (2, 4 * round)])
            );
            // Both keep reading: keyspace 2 fills its new room, and keyspace 1
            // only replaces its own segments.
            for keyspace_id in [2, 2, 2, 2, 1] {
                let ident = keyspace_ident(keyspace_id, start_off);
                admit_keyspace_segment(&mut fifo, &ctx, keyspace_id, ident);
                start_off += 1;
            }
            assert_eq!(fifo.queue_state.main_queue_usage(1).0, 60 - 4 * round);
            assert_eq!(fifo.queue_state.main_queue_usage(2).0, 4 * round);
            assert_eq!(fifo.queue_state.main_queue_total_size(), 60);
        }
    }

    #[test]
    fn test_growing_keyspace_admits_segment_larger_than_shrink_step() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let two_byte_ident = |keyspace_id: u32, index: u64| {
            FileSegmentIdent::new(keyspace_id.into(), 2 * index, 2 * index + 2)
        };
        let wanted = HashMap::from([(2, 60)]);
        // Keyspace 1 starts above the budget, or one step below it so the
        // committed bytes equal the budget.
        for (cap, segment_count, admitted_round) in [(90, 30, 2), (59, 29, 1)] {
            let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
            fifo.restore_keyspaces(Vec::new());
            for index in 0..segment_count {
                admit_keyspace_segment(&mut fifo, &ctx, 1, two_byte_ident(1, index));
            }
            fifo.set_keyspace_targets(&HashMap::from([(1, cap)]), i64::MAX);
            fifo.queue_state.main_queue_max_cap = 60;

            // Keyspace 2 reads 2-byte segments while caps move by 1 per round.
            for round in 1..=2 {
                fifo.reconcile_keyspace_caps(Default::default(), &wanted, 60, 1);
                if fifo.queue_state.main_queue_usage(2).0 == 0 {
                    admit_keyspace_segment(&mut fifo, &ctx, 2, two_byte_ident(2, round));
                }
                let expected = if round >= admitted_round { 2 } else { 0 };
                assert_eq!(
                    fifo.queue_state.main_queue_usage(2).0,
                    expected,
                    "cap {cap}"
                );
                assert!(fifo.queue_state.main_queue_total_size() <= 60);
            }
        }
    }

    #[test]
    fn test_keyspace_without_target_cannot_refill_while_caps_step_down() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        for start_off in 0..40 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        fifo.set_keyspace_targets(&HashMap::from([(1, 90)]), i64::MAX);
        fifo.queue_state.main_queue_max_cap = 60;
        fifo.reconcile_keyspace_caps(Default::default(), &HashMap::from([(2, 60)]), 60, 4);
        assert_eq!(fifo.queue_state.main_queue_usage(1), (40, 86));

        // Keyspace 1 left the targets. The node is not full, but its unused
        // cap is room granted to keyspace 2, so it only replaces its own data.
        for start_off in 40..50 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        assert_eq!(fifo.queue_state.main_queue_usage(1).0, 40);
        assert!(fifo.get_item(keyspace_ident(1, 0)).is_none());
        assert!(fifo.get_item(keyspace_ident(1, 49)).is_some());
    }

    #[test]
    fn test_replacement_at_target_while_neighbor_shrinks() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.restore_keyspaces(Vec::new());
        fifo.queue_state.main_queue_max_cap = 100;
        fifo.set_keyspace_targets(&HashMap::from([(1, 6), (2, 94)]), 4);
        let old = FileSegmentIdent::new(1, 0, 2);
        let neighbor = FileSegmentIdent::new(2, 0, 40);
        admit_keyspace_segment(&mut fifo, &ctx, 1, old);
        admit_keyspace_segment(&mut fifo, &ctx, 2, neighbor);
        fifo.queue_state.main_queue_max_cap = 60;
        fifo.set_keyspace_targets(&HashMap::from([(1, 6), (2, 54)]), 4);
        assert_eq!(fifo.queue_state.main_queue_usage(2), (40, 90));
        let incoming = FileSegmentIdent::new(1, 2, 8);
        admit_keyspace_segment(&mut fifo, &ctx, 1, incoming);
        assert!(fifo.get_item(incoming).is_some());
        assert!(fifo.get_item(old).is_none());
        assert!(fifo.get_item(neighbor).is_some());
        assert_eq!(fifo.queue_state.main_queue_total_size(), 46);
    }

    #[test]
    fn test_restart_missing_share_cannot_replace_restored_bytes() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        for owner in [1, 2] {
            let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
            fifo.queue_state.main_queue_max_cap = 100;
            fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
                caps: HashMap::from([(1, 60), (3, 40)]),
                ..Default::default()
            });
            let shared = FileSegmentIdent::new(1, 0, 25);
            ctx.set_segment_data_for_test(shared, FileSegmentData::InStore);
            fifo.restore_keyspaces(vec![(shared, Some(owner))]);
            let fresh = FileSegmentIdent::new(2, 0, 5);
            admit_keyspace_segment(&mut fifo, &ctx, 2, fresh);
            assert!(fifo.get_item(fresh).is_none());
            assert!(fifo.get_item(shared).is_some());
            let wanted = HashMap::from([(1, 60), (2, 60), (3, 40)]);
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100, 50);
            assert_eq!(fifo.keyspace_caps(), HashMap::from([(1, 60), (3, 40)]));
        }
    }

    #[test]
    fn test_restart_shared_owner_preserves_shares_with_spare_capacity() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let wanted = HashMap::from([(1, 60), (2, 60), (3, 60)]);
        for owner in [1, 2] {
            let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
            fifo.queue_state.main_queue_max_cap = 108;
            fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
                caps: HashMap::from([(1, 60), (3, 40)]),
                ..Default::default()
            });
            let shared = FileSegmentIdent::new(1, 0, 25);
            ctx.set_segment_data_for_test(shared, FileSegmentData::InStore);
            fifo.restore_keyspaces(vec![(shared, Some(owner))]);
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 108, 50);
            let caps = fifo.keyspace_caps();
            assert_eq!(caps, HashMap::from([(1, 60), (2, 6), (3, 42)]));
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 108, 50);
            assert_eq!(fifo.keyspace_caps(), caps);
        }
    }

    #[test]
    fn test_restart_allows_replacement_while_shrinking_within_persisted_caps() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        // Slight competing growth and a node-wide cut both used to leave
        // restored queues above the live cap for multiple rounds.
        for (initial, wanted, budget, rounds) in
            [([80, 20], [20, 21], 100, 15), ([50, 50], [50, 50], 60, 5)]
        {
            let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
            fifo.queue_state.main_queue_max_cap = 100;
            fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
                caps: HashMap::from([(1, initial[0]), (2, initial[1])]),
                ..Default::default()
            });
            let mut restored = Vec::new();
            // At most 100 one-byte segments across both queues.
            for (id, size) in [(1, initial[0]), (2, initial[1])] {
                for offset in 0..size {
                    let ident = keyspace_ident(id, offset as u64);
                    ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
                    restored.push((ident, Some(id)));
                }
            }
            fifo.restore_keyspaces(restored);
            fifo.queue_state.main_queue_max_cap = budget;
            let targets = HashMap::from([(1, wanted[0]), (2, wanted[1])]);
            let total = budget.min(wanted[0] + wanted[1]);
            for round in 1..=rounds {
                fifo.reconcile_keyspace_caps(Default::default(), &targets, total, 4);
                let fresh = keyspace_ident(1, 100 + round);
                admit_keyspace_segment(&mut fifo, &ctx, 1, fresh);
                assert!(fifo.get_item(fresh).is_some(), "round {}", round);
                let (used, cap) = fifo.queue_state.main_queue_usage(1);
                assert_eq!(used, cap);
            }
        }
    }

    #[test]
    fn test_shared_queue_replaces_before_pending_trim() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        let cap = fifo.queue_state.main_queues[&SHARED_MAIN_QUEUE].cap.clone();
        cap.store(10, Ordering::Relaxed);
        for offset in 0..10 {
            admit_keyspace_segment(
                &mut fifo,
                &ctx,
                SHARED_MAIN_QUEUE,
                keyspace_ident(1, offset),
            );
        }
        assert_eq!(
            fifo.queue_state.main_queue_usage(SHARED_MAIN_QUEUE),
            (10, 10)
        );
        // Online updates publish the cap before the queued trim runs.
        cap.store(8, Ordering::Relaxed);
        let fresh = keyspace_ident(1, 10);
        admit_keyspace_segment(&mut fifo, &ctx, SHARED_MAIN_QUEUE, fresh);
        fifo.trim_to_capacity();
        assert!(fifo.get_item(fresh).is_some());
        assert_eq!(fifo.queue_state.main_queue_usage(SHARED_MAIN_QUEUE), (8, 8));
    }

    #[test]
    fn test_restart_trims_restored_excess_only_during_reconciliation() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        for persisted in [0, 4] {
            let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
            fifo.queue_state.main_queue_max_cap = 100;
            let mut caps = HashMap::from([(1, 96)]);
            if persisted > 0 {
                caps.insert(2, persisted);
            }
            fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
                caps,
                ..Default::default()
            });
            let segments = (0..25)
                .map(|i| {
                    let id = keyspace_ident(2, i);
                    ctx.set_segment_data_for_test(id, FileSegmentData::InStore);
                    (id, Some(2))
                })
                .collect();
            fifo.restore_keyspaces(segments);
            assert_eq!(fifo.queue_state.main_queue_usage(2).0, 25);
            let early = keyspace_ident(2, 99);
            admit_keyspace_segment(&mut fifo, &ctx, 2, early);
            assert!(fifo.get_item(early).is_none());
            let wanted = HashMap::from([(1, 96), (2, 4)]);
            for expected in [21, 17, 13, 9, 5, 4] {
                fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100, 4);
                assert_eq!(fifo.queue_state.main_queue_usage(2), (expected, 4));
                fifo.trim_to_capacity();
                let fresh = keyspace_ident(2, 100);
                admit_keyspace_segment(&mut fifo, &ctx, 2, fresh);
                assert_eq!(fifo.get_item(fresh).is_some(), expected == 4);
                assert_eq!(fifo.queue_state.main_queue_usage(2), (expected, 4));
            }
        }
    }

    #[test]
    fn test_restart_keeps_wanted_bytes_while_stale_share_expires() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.queue_state.main_queue_max_cap = 100;
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 60), (2, 40)]),
            ..Default::default()
        });
        let segments = (0..40)
            .map(|i| {
                let id = keyspace_ident(3, i);
                ctx.set_segment_data_for_test(id, FileSegmentData::InStore);
                (id, Some(3))
            })
            .collect();
        fifo.restore_keyspaces(segments);
        let wanted = HashMap::from([(1, 60), (3, 40)]);
        for round in 1..=10 {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100, 4);
            assert_eq!(fifo.queue_state.main_queue_usage(3), (40, round * 4));
            assert_eq!(fifo.keyspace_caps().values().sum::<i64>(), 100);
        }
    }

    #[test]
    fn test_partial_trim_counts_towards_each_shrink_step() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.restore_keyspaces(Vec::new());
        fifo.queue_state.main_queue_max_cap = 100;
        let wanted = HashMap::from([(1, 100)]);
        fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100, 4);
        for offset in 0..98 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, offset));
        }
        assert_eq!(fifo.queue_state.main_queue_usage(1), (98, 100));
        fifo.queue_state.main_queue_max_cap = 80;
        // Trimming to the cap already frees two of the four units per step.
        for expected in [(94, 96), (90, 92)] {
            fifo.reconcile_keyspace_caps(Default::default(), &wanted, 80, 4);
            assert_eq!(fifo.queue_state.main_queue_usage(1), expected);
        }
    }

    #[test]
    fn test_admission_rejects_insufficient_free_space_and_shrinking_target_overflow() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        // With two bytes in the queue, a five-byte replacement needs three free bytes.
        for (neighbor_size, shrinking) in [(56, false), (40, true)] {
            let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
            fifo.restore_keyspaces(Vec::new());
            fifo.queue_state.main_queue_max_cap = 100;
            fifo.set_keyspace_targets(&HashMap::from([(1, 10), (2, 90)]), 4);
            let old = FileSegmentIdent::new(1, 0, 2);
            let neighbor = FileSegmentIdent::new(2, 0, neighbor_size);
            admit_keyspace_segment(&mut fifo, &ctx, 1, old);
            admit_keyspace_segment(&mut fifo, &ctx, 2, neighbor);
            fifo.queue_state.main_queue_max_cap = 60;
            // Test both the new disk limit and a target smaller than the pending cap.
            if shrinking {
                fifo.set_keyspace_targets(&HashMap::from([(1, 4), (2, 56)]), 4);
            }
            assert_eq!(
                fifo.queue_state.main_queue_total_size(),
                2 + neighbor_size as i64
            );
            assert!(fifo.get_item(neighbor).is_some());
            let before = fifo.queue_state.main_queue_usage(1);
            assert_eq!(before.0, 2);
            assert!(before.1 >= 5);
            let incoming = FileSegmentIdent::new(1, 2, 7);
            admit_keyspace_segment(&mut fifo, &ctx, 1, incoming);
            assert!(fifo.get_item(incoming).is_none());
            assert!(fifo.get_item(old).is_some());
            assert!(fifo.get_item(neighbor).is_some());
            assert_eq!(fifo.queue_state.main_queue_usage(1), before);
        }
    }

    #[test]
    fn test_multiple_trims_do_not_trigger_extra_eviction() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.restore_keyspaces(Vec::new());
        fifo.queue_state.main_queue_max_cap = 90;
        fifo.set_keyspace_targets(&HashMap::from([(1, 30), (2, 30), (3, 30)]), 4);
        for offset in 0..28 {
            admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, offset));
        }
        for offset in [0, 10, 20] {
            admit_keyspace_segment(
                &mut fifo,
                &ctx,
                3,
                FileSegmentIdent::new(3, offset, offset + 10),
            );
        }
        assert_eq!(fifo.queue_state.main_queue_total_size(), 58);
        fifo.queue_state.main_queue_max_cap = 60;
        fifo.set_keyspace_targets(&HashMap::from([(1, 20), (2, 20), (3, 20)]), 4);
        assert_eq!(fifo.queue_state.main_queue_usage(1), (0, 26));
        assert_eq!(fifo.queue_state.main_queue_usage(2), (26, 26));
        assert_eq!(fifo.queue_state.main_queue_usage(3), (20, 26));
        assert_eq!(fifo.queue_state.main_queue_total_size(), 46);
    }

    #[test]
    fn test_legacy_manifest_shrinks_from_restored_usage() {
        let runtime = Runtime::new().unwrap();
        let pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.queue_state.main_queue_max_cap = 60;
        let segments = (0..80)
            .map(|i| {
                let id = keyspace_ident(1, i);
                ctx.set_segment_data_for_test(id, FileSegmentData::InStore);
                (id, Some(1))
            })
            .collect();
        fifo.restore_keyspaces(segments);
        fifo.reconcile_keyspace_caps(Default::default(), &HashMap::from([(1, 80)]), 60, 4);
        assert_eq!(fifo.queue_state.main_queue_usage(1), (76, 76));
    }

    #[test]
    fn test_full_queue_single_shrink_step() {
        let rt = Runtime::new().unwrap();
        let pool = WorkerPool::from(rt.handle().clone());
        let gib = 1_i64 << 30;
        let segment = 4_u64 << 20;
        let (mut fifo, ctx) = new_keyspace_fifo(&pool, 0);
        fifo.restore_keyspaces(Vec::new());
        fifo.queue_state.main_queue_max_cap = 100 * gib;
        let wanted = HashMap::from([(831, 100 * gib)]);
        fifo.reconcile_keyspace_caps(Default::default(), &wanted, 100 * gib, 4 * gib);
        // Use logical sizes, as in the neighbouring FIFO tests. No disk allocation.
        for i in 0..25600 {
            let id = FileSegmentIdent::new(831, i * segment, (i + 1) * segment);
            admit_keyspace_segment(&mut fifo, &ctx, 831, id);
        }
        assert_eq!(
            fifo.queue_state.main_queue_usage(831),
            (100 * gib, 100 * gib)
        );
        fifo.queue_state.main_queue_max_cap = 80 * gib;
        fifo.reconcile_keyspace_caps(Default::default(), &wanted, 80 * gib, 4 * gib);
        let (used, cap) = fifo.queue_state.main_queue_usage(831);
        assert_eq!(cap, 96 * gib);
        assert_eq!(used, cap, "credit the bytes already trimmed");
    }

    #[test]
    fn test_full_node_rejects_segment_larger_than_own_cached_bytes() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, 0));
        admit_keyspace_segment(&mut fifo, &ctx, 2, keyspace_ident(2, 0));
        fifo.set_keyspace_targets(&HashMap::from([(1, 10), (2, 10)]), i64::MAX);
        fifo.queue_state.main_queue_max_cap = 2;

        // Keyspace 1 holds 1 byte, too little to make room for 2 bytes.
        let large = FileSegmentIdent::new(1, 1, 3);
        admit_keyspace_segment(&mut fifo, &ctx, 1, large);
        assert!(fifo.get_item(large).is_none());
        assert!(ctx.get_segment_data(large).is_none());
        assert!(fifo.get_item(keyspace_ident(1, 0)).is_some());
        assert_eq!(fifo.queue_state.main_queue_total_size(), 2);
    }

    #[test]
    fn test_admission_before_restore_counts_scanned_segments() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Startup scanned 60 bytes that wait for restore, on a 60-byte budget.
        fifo.queue_state.unrestored_size = 60;
        fifo.queue_state.main_queue_max_cap = 60;

        let ident = keyspace_ident(1, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 1, ident);
        assert!(fifo.get_item(ident).is_none());
        assert!(ctx.get_segment_data(ident).is_none());
    }

    #[test]
    fn test_reconcile_eviction_stops_at_its_total_across_queues() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        // Eight keyspaces each cache two 4-byte segments under a cap of 100.
        let four_byte_ident = |keyspace_id: u32, index: u64| {
            FileSegmentIdent::new(keyspace_id.into(), 4 * index, 4 * index + 4)
        };
        for keyspace_id in 1..=8 {
            for index in 0..2 {
                admit_keyspace_segment(
                    &mut fifo,
                    &ctx,
                    keyspace_id,
                    four_byte_ident(keyspace_id, index),
                );
            }
        }
        fifo.set_keyspace_targets(&(1..=8).map(|id| (id, 100)).collect(), i64::MAX);
        fifo.queue_state.main_queue_max_cap = 0;

        // Each queue's share of the 8-byte eviction is 1 byte, below a
        // segment, yet the total freed stays within 8 plus one segment.
        fifo.set_keyspace_targets(&(1..=8).map(|id| (id, 0)).collect(), 8);
        assert!(fifo.queue_state.main_queue_total_size() >= 64 - 12);
    }

    #[test]
    fn test_reconcile_eviction_splits_by_excess() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        for (keyspace_id, segment_count) in [(1, 30), (2, 10)] {
            for start_off in 0..segment_count {
                admit_keyspace_segment(
                    &mut fifo,
                    &ctx,
                    keyspace_id,
                    keyspace_ident(keyspace_id, start_off),
                );
            }
        }
        fifo.set_keyspace_targets(&HashMap::from([(1, 100), (2, 100)]), i64::MAX);
        fifo.queue_state.main_queue_max_cap = 0;

        // Excess 30 and 10 split an eviction of 4 into 3 and 1.
        fifo.set_keyspace_targets(&HashMap::from([(1, 0), (2, 0)]), 4);
        assert_eq!(fifo.queue_state.main_queue_usage(1).0, 27);
        assert_eq!(fifo.queue_state.main_queue_usage(2).0, 9);
    }

    #[test]
    fn test_ghost_hit_falls_back_to_small_queue_when_disk_cap_too_small() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let mut ctx = SegmentDataContext::new_for_test();
        ctx.bounded_memory_store = true;
        let (tx, rx) = crossbeam::channel::unbounded();
        // Small queue holds 4 bytes; global disk cap is 100 bytes so ghost
        // queue tracking is active.
        let mut fifo = S3Fifo::new(
            Arc::new(AtomicI64::new(4)),
            Arc::new(AtomicI64::new(100)),
            4,
            Duration::ZERO,
            tx,
            rx,
            worker_pool.handle(),
            ctx.clone(),
            None,
        );
        fifo.restore_keyspaces(Vec::new());
        // Keyspace 1 has zero disk cap, keyspace 2 has disk cap 2 (< 4-byte segment),
        // keyspace 3 has disk cap 100.
        fifo.set_keyspace_targets(&HashMap::from([(1, 0), (2, 2), (3, 100)]), i64::MAX);

        let four_byte_ident = |keyspace_id: u32, index: u64| {
            FileSegmentIdent::new(u64::from(keyspace_id), index * 4, (index + 1) * 4)
        };
        for ks in [1_u32, 2_u32] {
            let seg = four_byte_ident(ks, 0);
            // Initial read inserts into small queue.
            insert_in_mem_segment(&ctx, seg);
            let pos = fifo.read(seg, ks, false, true);
            assert_eq!(pos, Some(QueueItemPos::Small));

            // Keyspace 3 fills the small queue, evicting `seg` into the ghost queue.
            admit_keyspace_segment(&mut fifo, &ctx, 3, four_byte_ident(3, ks as u64));
            assert!(fifo.queue_state.is_in_ghost(seg));
            assert!(ctx.get_segment_data(seg).is_none());

            // Rereading `seg` hits the ghost entry; because its disk cap cannot
            // hold it, it falls back to the shared small queue and subsequent
            // rereads hit in memory instead of discarding the segment.
            insert_in_mem_segment(&ctx, seg);
            let pos = fifo.read(seg, ks, false, true);
            assert_eq!(pos, Some(QueueItemPos::Small));
            assert!(ctx.get_segment_data(seg).is_some());
            assert_eq!(fifo.read(seg, ks, false, false), Some(QueueItemPos::Small));
            assert_eq!(fifo.read(seg, ks, false, false), Some(QueueItemPos::Small));
        }
    }

    #[test]
    fn test_restore_trims_queue_above_persisted_cap() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        // Keyspaces 1 and 2 each kept 4 bytes of an 8-byte budget. Keyspace 1's
        // 4 cached bytes wait for restore while recovery reads admit 4 more.
        fifo.load_keyspace_queues(ReconciledKeyspaceQueues {
            caps: HashMap::from([(1, 4), (2, 4)]),
            ..Default::default()
        });
        fifo.queue_state.main_queue_max_cap = 8;
        fifo.queue_state.unrestored_size = 4;
        for start_off in 10..14 {
            admit_keyspace_segment(&mut fifo, &ctx, 1, keyspace_ident(1, start_off));
        }
        let restored: Vec<_> = (0..4)
            .map(|start_off| keyspace_ident(1, start_off))
            .collect();
        for &ident in &restored {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        fifo.restore_keyspaces(restored.iter().map(|&ident| (ident, Some(1))).collect());
        assert_eq!(fifo.queue_state.main_queue_usage(1), (4, 4));

        // Keyspace 2 can still fill its share.
        let ident = keyspace_ident(2, 0);
        admit_keyspace_segment(&mut fifo, &ctx, 2, ident);
        assert!(fifo.get_item(ident).is_some());
    }

    #[test]
    fn test_first_reconcile_resets_group_to_restored_bytes_of_its_members() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        let mut restored = Vec::new();
        for (keyspace_id, segment_count) in [(1, 10), (2, 20)] {
            for start_off in 0..segment_count {
                let ident = keyspace_ident(keyspace_id, start_off);
                ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
                restored.push((ident, Some(keyspace_id)));
            }
        }
        fifo.restore_keyspaces(restored);

        // Branch 2 joins group queue 1, which keeps all 30 restored bytes on a
        // full node.
        let groups = cache_groups(&[(1, 1), (2, 1)], &[(1, 100)]);
        let wanted = HashMap::from([(1, 1000), (3, 1000)]);
        fifo.reconcile_keyspace_caps(groups, &wanted, 30, i64::MAX);
        assert_eq!(fifo.keyspace_caps()[&1], 30);
    }

    #[test]
    fn test_regroup_between_reconciles_moves_member_targets_into_group_queue() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, _ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        let configs = Arc::new(TestCacheGroups::new(cache_groups(&[], &[])));
        assert!(fifo.keyspace_cache_configs.set(configs.clone()).is_ok());
        let wanted = HashMap::from([(5, 30), (7, 10)]);
        fifo.reconcile_keyspace_caps(configs.cache_groups(), &wanted, 40, i64::MAX);
        assert_eq!(fifo.queue_state.keyspace_targets, Some(wanted));

        // Keyspace 5 becomes a branch of instance 7 before the next reconcile.
        configs.set(cache_groups(&[(5, 7), (7, 7)], &[(7, 100)]));
        fifo.refresh_cache_groups();
        assert_eq!(
            fifo.queue_state.keyspace_targets,
            Some(HashMap::from([(7, 40)]))
        );
    }

    #[test]
    fn test_regroup_between_reconciles_moves_swapped_targets_apart() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, _ctx) = new_keyspace_fifo(&worker_pool, 0);
        fifo.restore_keyspaces(Vec::new());
        let configs = Arc::new(TestCacheGroups::new(cache_groups(
            &[(1, 1), (3, 1), (2, 2), (4, 2)],
            &[(1, 100), (2, 200)],
        )));
        assert!(fifo.keyspace_cache_configs.set(configs.clone()).is_ok());
        let wanted = HashMap::from([(1, 10), (2, 30)]);
        fifo.reconcile_keyspace_caps(configs.cache_groups(), &wanted, 40, i64::MAX);
        assert_eq!(fifo.queue_state.keyspace_targets, Some(wanted));

        // Group 100 moves to queue 3 while group 200 moves to the reused ID 1.
        configs.set(cache_groups(
            &[(3, 3), (1, 1), (4, 1)],
            &[(3, 100), (1, 200)],
        ));
        fifo.refresh_cache_groups();
        assert_eq!(
            fifo.queue_state.keyspace_targets,
            Some(HashMap::from([(3, 10), (1, 30)]))
        );
    }

    #[test]
    fn test_restore_keyspaces_retains_restored_segments_and_removes_orphans() {
        let runtime = Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let (mut fifo, ctx) = new_keyspace_fifo(&worker_pool, 0);
        let large = FileSegmentIdent::new(1, 0, 300);
        let small = FileSegmentIdent::new(1, 300, 301);
        let other = FileSegmentIdent::new(2, 0, 1);
        let orphan = FileSegmentIdent::new(3, 0, 1);
        for ident in [large, small, other, orphan] {
            ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        }
        // Admissions before the restore are never evicted, even past the floor.
        let admitted_count = MAIN_QUEUE_MIN_SEGMENT_COUNT as u64 + 1;
        for start_off in 0..admitted_count {
            admit_keyspace_segment(&mut fifo, &ctx, 4, keyspace_ident(4, start_off));
        }
        assert!(fifo.get_item(keyspace_ident(4, 0)).is_some());

        fifo.restore_keyspaces(vec![
            (large, Some(1)),
            (small, Some(1)),
            (other, Some(2)),
            (orphan, None),
        ]);
        for ident in [large, small, other] {
            assert_eq!(fifo.get_item(ident).unwrap().pos, QueueItemPos::Main);
        }
        assert!(ctx.get_segment_data(orphan).is_none());
        // Restore never evicts: each cap covers the restored bytes, and is at
        // least the floor.
        assert_eq!(fifo.queue_state.main_queues[&1].capacity(), 301);
        assert_eq!(
            fifo.queue_state.main_queues[&2].capacity(),
            MAIN_QUEUE_MIN_SEGMENT_COUNT
        );
        assert_eq!(
            fifo.queue_state.main_queues[&4].capacity(),
            admitted_count as i64
        );
        assert_eq!(
            fifo.queue_state.main_queue_total_size(),
            302 + admitted_count as i64
        );
    }
}

#[cfg(test)]
mod benches {
    use futures::future::join_all;
    use rand::prelude::*;
    use test::black_box;
    use tikv_util::worker_pool::WorkerPool;

    use super::*;

    #[bench]
    fn bench_s3fifo_1(b: &mut test::Bencher) {
        bench_s3fifo_impl(b, 100, 900, 100000, 10000, 1);
    }

    #[bench]
    fn bench_s3fifo_8(b: &mut test::Bencher) {
        bench_s3fifo_impl(b, 100, 900, 100000, 10000, 8);
    }

    fn bench_s3fifo_impl(
        b: &mut test::Bencher,
        small_cap: i64,
        main_cap: i64,
        data_range: usize,
        data_count: usize,
        concurrency: usize,
    ) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let segment_data_ctx = SegmentDataContext::new_for_test();
        let fifo = Arc::new(S3FifoHandle::new(
            Arc::new(AtomicI64::new(small_cap)),
            Arc::new(AtomicI64::new(main_cap)),
            1,
            Duration::ZERO,
            worker_pool.handle(),
            segment_data_ctx,
            None,
        ));

        let mut access_seqs = vec![];
        access_seqs.resize_with(concurrency, || {
            generate_access_seq(data_range, data_count / concurrency)
        });

        b.iter(|| {
            let mut handles = Vec::with_capacity(concurrency);
            for seq in access_seqs.clone() {
                let fifo = fifo.clone();
                let h = runtime.spawn_blocking(move || {
                    for i in seq {
                        let ident = FileSegmentIdent {
                            file_id: 42,
                            start_off: i,
                            end_off: i + 1,
                        };
                        black_box(fifo.admit(ident, SHARED_MAIN_QUEUE)).unwrap();
                    }
                });
                handles.push(h);
            }
            runtime.block_on(join_all(handles));
        })
    }

    pub(crate) fn generate_access_seq(range: usize, count: usize) -> Vec<u64> {
        let mut rng = thread_rng();
        let zipf = zipf::ZipfDistribution::new(range, 1.03).unwrap();
        (0..count).map(|_| zipf.sample(&mut rng) as u64).collect()
    }
}

#[cfg(test)]
mod memory_allocation_tests {
    use super::*;

    #[test]
    fn test_memory_fifo_overcommitted_targets_bound_initial_allocation() {
        let small = Arc::new(AtomicI64::new(1 << 40));
        let main = Arc::new(AtomicI64::new(1 << 42));
        let budget = 1 << 20;
        let mut queues = QueueState::new(small.clone(), main.clone(), 1, Some(budget));
        assert_eq!(queues.small_queue.queue.capacity(), 0);
        assert_eq!(queues.main_queues[&SHARED_MAIN_QUEUE].queue.capacity(), 0);
        assert!(
            queues.ghost_queue.capacity() * std::mem::size_of::<Option<FileSegmentIdent>>()
                <= budget as usize / 64
        );
        assert_eq!(queues.small_queue.capacity(), small.load(Ordering::Relaxed));
        assert_eq!(
            queues.main_queues[&SHARED_MAIN_QUEUE].capacity(),
            main.load(Ordering::Relaxed)
        );
        let ident = FileSegmentIdent::new(1, 0, 1);
        queues.insert_small(ident, SHARED_MAIN_QUEUE);
        assert_eq!(queues.small_queue.pop().unwrap().0, ident);
        queues.insert_ghost(ident);
        assert!(queues.ghost_queue.contains(&Some(ident)));
    }

    #[test]
    fn test_disk_fifo_retains_target_sized_initial_allocation() {
        let queues = QueueState::new(
            Arc::new(AtomicI64::new(8)),
            Arc::new(AtomicI64::new(32)),
            2,
            None,
        );
        assert!(queues.small_queue.queue.capacity() >= 4);
        assert!(queues.main_queues[&SHARED_MAIN_QUEUE].queue.capacity() >= 16);
        assert_eq!(queues.ghost_queue.len(), 16);
    }
}
