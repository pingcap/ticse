// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

//! An *Single-Threading* implementation of S3-FIFO algorithm.

use std::{
    cell::Cell,
    cmp,
    collections::{HashMap, VecDeque},
    fmt,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use bytes::Bytes;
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
        admission::Writeback,
        manager::SegmentDataContext,
        memory::MemoryReclaim,
        types::{FileSegmentData, FileSegmentIdent, InMemSegmentData},
    },
    metrics::ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE,
    table::{Error, Result},
};

// Bound pressure passes even when readers pin all payloads.
const MEMORY_RECLAIM_MAX_STEPS: usize = 1024;

/// A simple wrapper for `S3Fifo`.
pub(crate) struct S3FifoHandle {
    task_tx: crossbeam::channel::Sender<FifoTask>,
    handle: Option<JoinHandle<()>>,
}

impl S3FifoHandle {
    /// `memory_capacity` bounds eager metadata relative to the memory-store
    /// retention budget.
    /// `small_cap` can be `0` to disable the small queue for test.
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
        let task_tx_clone = task_tx.clone();
        let handle = std::thread::Builder::new()
            .name("s3fifo".to_string())
            .spawn_wrapper(move || {
                let mut fifo = S3Fifo::new(
                    small_cap,
                    main_cap,
                    item_size,
                    freq_update_interval,
                    task_tx_clone,
                    task_rx,
                    runtime,
                    segment_data_ctx,
                    memory_capacity,
                );
                fifo.run()
            })
            .unwrap();
        Self {
            task_tx,
            handle: Some(handle),
        }
    }

    pub(crate) fn stop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.task_tx.send(FifoTask::Stop).unwrap();
            handle.join().unwrap();
            info!("s3fifo stopped");
        }
    }

    pub(crate) fn read(&self, ident: FileSegmentIdent, insert_main: bool) -> Result<()> {
        self.task_tx
            .send(FifoTask::Read { ident, insert_main })
            .map_err(|e| Error::IaMgr(format!("read: send failed: {ident}: {e:?}")))?;
        Ok(())
    }
    /// Admit new payload independently from later cache-hit notifications.
    pub(crate) fn admit(&self, ident: FileSegmentIdent) -> Result<()> {
        self.task_tx
            .send(FifoTask::Admit(ident))
            .map_err(|e| Error::IaMgr(format!("admit: send failed: {ident}: {e:?}")))?;
        Ok(())
    }

    /// Run a bounded eviction pass against actual charged usage.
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

/// Pin the exact generation being written through the FIFO completion.
/// Its address also distinguishes a reload after eviction.
struct PendingWrite {
    source: Arc<InMemSegmentData>,
    _permit: Writeback,
}

enum FifoTask {
    Admit(FileSegmentIdent),
    ReclaimMemory {
        target: MemoryReclaim,
        done: tokio::sync::oneshot::Sender<()>,
    },
    AcquireMemory {
        limiter: MemoryLimiter,
        bytes: u64,
        done: tokio::sync::oneshot::Sender<Result<MemoryLimiterGuard>>,
    },
    Read {
        ident: FileSegmentIdent,
        insert_main: bool,
    },
    SavedToMainStore(FileSegmentIdent, Arc<()>, Option<Box<PendingWrite>>, bool),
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
            FifoTask::Admit(ident) => f.debug_tuple("Admit").field(ident).finish(),
            FifoTask::ReclaimMemory { target, .. } => {
                f.debug_tuple("ReclaimMemory").field(target).finish()
            }
            FifoTask::AcquireMemory { bytes, .. } => {
                f.debug_tuple("AcquireMemory").field(bytes).finish()
            }
            FifoTask::Read { ident, insert_main } => f
                .debug_struct("Read")
                .field("ident", ident)
                .field("insert_main", insert_main)
                .finish(),
            FifoTask::SavedToMainStore(ident, ..) => f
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
}

impl S3Fifo {
    /// `small_cap` can be `0` to disable small queue for test.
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
        assert!(small_cap.load(Ordering::Relaxed) > 0);

        Self {
            queue_state: QueueState::new(small_cap, main_cap, avg_item_size, memory_capacity),
            freq_update_interval,
            task_tx,
            task_rx,
            runtime,
            segment_data_ctx,
            task_counter: Default::default(),
        }
    }

    fn run(&mut self) {
        info!("s3fifo core started");
        while let Ok(task) = self.task_rx.recv() {
            match task {
                FifoTask::Admit(ident) => {
                    if let Err(err) = self.read(ident, false) {
                        error!("admit failed"; "ident" => %ident, "err" => ?err);
                    }
                }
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
                FifoTask::Read { ident, .. }
                    if self.segment_data_ctx.bounded_memory_store
                        && self.queue_state.get_item_ref(ident).is_none() => {}
                FifoTask::Read { ident, insert_main } => match self.read(ident, insert_main) {
                    Ok(pos) => debug!("read"; "ident" => %ident, "pos" => ?pos),
                    Err(err) => error!("read failed"; "ident" => %ident, "err" => ?err),
                },
                FifoTask::SavedToMainStore(ident, _task_counter, pending, saved) => {
                    if let Some(write) = &pending {
                        let current = self.segment_data_ctx.get_segment_data(ident);
                        if !matches!(current, Some(FileSegmentData::InMem(ref data)) if Arc::ptr_eq(data, &write.source))
                        {
                            if saved && current.is_none() {
                                self.spawn_remove_from_main_store(ident);
                            }
                            continue;
                        }
                        if !saved {
                            self.queue_state.main_queue.remove(ident);
                            self.segment_data_ctx.remove_segment_data(ident);
                            ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE
                                .set(self.queue_state.main_queue_total_size());
                            continue;
                        }
                    }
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

    fn read(&mut self, ident: FileSegmentIdent, insert_main: bool) -> Result<QueueItemPos> {
        debug!("fifo.read"; "ident" => %ident);
        let pos = match self
            .queue_state
            .read(ident, insert_main, self.freq_update_interval)?
        {
            QueueReadResult::Hit(pos) => pos,
            QueueReadResult::InsertMain
                if self.promote_to_main(ident)
                    || !matches!(self.segment_data_ctx.get_segment_data(ident), Some(FileSegmentData::InMem(data)) if data.backing.is_some()) =>
            {
                QueueItemPos::Main
            }
            QueueReadResult::InsertMain | QueueReadResult::InsertSmall => {
                // A refused ghost promotion can still serve the reader from
                // the bounded small queue instead of redownloading the data.
                self.queue_state.insert_small(ident);
                let mut cap = None;
                while let Some(action) = self.queue_state.evict_small(ident, &mut cap) {
                    match action {
                        SmallQueueAction::PromoteToMain(tail) => {
                            if !self.promote_to_main(tail) {
                                self.segment_data_ctx.remove_segment_data(tail);
                            }
                        }
                        SmallQueueAction::Evict(tail) => self.evict_item(tail),
                    }
                }
                QueueItemPos::Small
            }
        };
        Ok(pos)
    }

    fn promote_to_main(&mut self, ident: FileSegmentIdent) -> bool {
        let inserted = self.insert_main(ident);
        if inserted {
            let mut cap = None;
            while let Some(tail) = self.queue_state.evict_main(ident, &mut cap) {
                self.evict_item(tail);
            }
        }
        if self.segment_data_ctx.bounded_memory_store {
            crate::metrics::ENGINE_IA_MEMORY_STORE_MAIN_BYTES
                .set(self.queue_state.main_queue_total_size());
        } else {
            ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE.set(self.queue_state.main_queue_total_size());
        }
        inserted
    }

    // Pressure reclaim inserts without an unbounded main-queue trim.
    fn insert_main(&mut self, ident: FileSegmentIdent) -> bool {
        if self.segment_data_ctx.bounded_memory_store
            && ident.size() > self.queue_state.main_queue.capacity() as u64
        {
            self.segment_data_ctx.remove_segment_data(ident);
            return false;
        }
        if self.move_item_to_store(ident).is_some() {
            self.queue_state.insert_main(ident);
            true
        } else {
            false
        }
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
                .main_queue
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
        let main = &self.queue_state.main_queue;
        let main_capacity = main.capacity() as u64;
        if self.queue_state.small_queue.get(ident).unwrap().freq() > 1
            && ident.size() <= main_capacity
            && main.total_size as u64 + ident.size() > main_capacity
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
            SmallQueueAction::PromoteToMain(ident) => {
                self.insert_main(ident);
            }
            SmallQueueAction::Evict(ident) => {
                self.segment_data_ctx.remove_segment_data(ident);
            }
        }
        true
    }

    fn evict_item(&self, ident: FileSegmentIdent) {
        match self.segment_data_ctx.remove_segment_data(ident) {
            None => {
                warn!("evict item: skip, not cached"; "ident" => %ident);
            }
            Some(FileSegmentData::InMem(_)) => {
                debug!("evict item: done, removed from mem"; "ident" => %ident);
            }
            Some(FileSegmentData::InStore) => {
                self.spawn_remove_from_main_store(ident);
            }
        }
    }

    fn spawn_remove_from_main_store(&self, ident: FileSegmentIdent) {
        let task_counter = self.task_counter.clone();
        let ctx = self.segment_data_ctx.clone();
        self.runtime.spawn_blocking(move || {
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

            drop(task_counter);
        });
    }

    // Return current segment data before move.
    fn move_item_to_store(&self, ident: FileSegmentIdent) -> Option<FileSegmentData> {
        let segment_data = self.segment_data_ctx.get_segment_data(ident);
        if self.segment_data_ctx.bounded_memory_store {
            return segment_data;
        }
        match &segment_data {
            Some(FileSegmentData::InMem(data)) => {
                let pending = if let Some(backing) = &data.backing {
                    let permit = backing.try_write()?;
                    Some(Box::new(PendingWrite {
                        source: data.clone(),
                        _permit: permit,
                    }))
                } else {
                    None
                };
                self.spawn_save_to_main_store(ident, data.bytes().clone(), pending);
            }
            Some(FileSegmentData::InStore) => {
                debug!("move item: skip, already in main store"; "ident" => %ident);
                #[cfg(feature = "debug-trace-ia-segments")]
                trace_segment_action(ident, SegmentAction::SkipMoveAlreadyInStore);
            }
            None => {
                warn!("move item: skip, not cached"; "ident" => %ident);
                #[cfg(feature = "debug-trace-ia-segments")]
                trace_segment_action(ident, SegmentAction::SkipMoveNotCached);
            }
        }
        segment_data
    }

    fn spawn_save_to_main_store(
        &self,
        ident: FileSegmentIdent,
        bytes: Bytes,
        pending: Option<Box<PendingWrite>>,
    ) {
        let task_counter = self.task_counter.clone();
        let ctx = self.segment_data_ctx.clone();
        let task_tx = self.task_tx.clone();
        self.runtime.spawn_blocking(move || {
            let res = ctx.save_to_main_store(ident, bytes);
            let saved = res.is_ok();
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
            if let Err(err) = task_tx.send(FifoTask::SavedToMainStore(
                ident,
                task_counter,
                pending,
                saved,
            )) {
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
                self.spawn_remove_from_main_store(ident);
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

#[derive(Clone, Default)]
pub struct QueueItemMeta {
    freq: Cell<u8>,
    access_time: Cell<u64>,
}

impl fmt::Debug for QueueItemMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueItemMeta")
            .field("freq", &self.freq.get())
            .field("access_time", &self.access_time.get())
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
    PromoteToMain(FileSegmentIdent),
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
    total_size: i64,
}

impl Queue {
    fn new(cap: Arc<AtomicI64>, initial_capacity: usize) -> Self {
        Self {
            items: HashMap::new(),
            queue: VecDeque::with_capacity(initial_capacity),
            cap,
            total_size: 0,
        }
    }

    fn get(&self, ident: FileSegmentIdent) -> Option<&QueueItemMeta> {
        self.items.get(&ident)
    }

    fn push(&mut self, ident: FileSegmentIdent) {
        self.total_size += ident.size() as i64;
        self.items.insert(ident, QueueItemMeta::default());
        self.queue.push_back(ident);
    }

    fn pop(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        let ident = self.queue.pop_front()?;
        self.total_size -= ident.size() as i64;
        let item = self.items.remove(&ident).unwrap();
        Some((ident, item))
    }

    /// Only used for failed writes. Remove the queue node as well as the
    /// index so a retry of the same immutable range cannot hit a stale entry.
    fn remove(&mut self, ident: FileSegmentIdent) {
        if self.items.remove(&ident).is_some() {
            self.queue.retain(|key| *key != ident);
            self.total_size -= ident.size() as i64;
        }
    }

    /// Pop item with `freq == 0`. Other items will decrease freq and push to
    /// queue again.
    fn pop_with_zero_freq(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        let mut remaining = usize::MAX;
        self.pop_with_zero_freq_bounded(&mut remaining)
    }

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
                self.total_size -= ident.size() as i64;
                let item = self.items.remove(&ident).unwrap();
                return Some((ident, item));
            }
        }
        None
    }

    fn is_oversize(&self, cap: &mut Option<i64>) -> bool {
        self.total_size > *cap.get_or_insert_with(|| self.capacity())
    }

    fn capacity(&self) -> i64 {
        self.cap.load(Ordering::Relaxed)
    }
}

struct QueueState {
    small_queue: Queue,
    main_queue: Queue,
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
        Self {
            small_queue: Queue::new(small_cap, small_initial),
            main_queue: Queue::new(main_cap, main_initial),
            ghost_queue: vec![None; ghost_entries],
        }
    }

    fn get_item_ref(&self, ident: FileSegmentIdent) -> Option<(&QueueItemMeta, QueueItemPos)> {
        self.small_queue
            .get(ident)
            .map(|item| (item, QueueItemPos::Small))
            .or_else(|| {
                self.main_queue
                    .get(ident)
                    .map(|item| (item, QueueItemPos::Main))
            })
    }

    fn read(
        &self,
        ident: FileSegmentIdent,
        insert_main: bool,
        freq_update_interval: Duration,
    ) -> Result<QueueReadResult> {
        let small_queue_cap = self.small_queue.capacity();
        if small_queue_cap > 0 && ident.size() > small_queue_cap as u64 {
            debug_assert!(false, "too large item: {:?} > {}", ident, small_queue_cap);
            return Err(Error::IaMgr(format!(
                "too large item, ident: {:?}, size: {}",
                ident,
                ident.size()
            )));
        }

        if let Some((queue_item, pos)) = self.get_item_ref(ident) {
            queue_item.access(freq_update_interval);
            return Ok(QueueReadResult::Hit(pos));
        }

        if insert_main || small_queue_cap == 0 || self.is_in_ghost(ident) {
            Ok(QueueReadResult::InsertMain)
        } else {
            Ok(QueueReadResult::InsertSmall)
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

    fn insert_small(&mut self, ident: FileSegmentIdent) {
        debug!("fifo.insert_small"; "ident" => %ident);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::InsertSmall);

        self.small_queue.push(ident);
    }

    fn evict_small(
        &mut self,
        ident: FileSegmentIdent,
        cap: &mut Option<i64>,
    ) -> Option<SmallQueueAction> {
        if !self.small_queue.is_oversize(cap) {
            return None;
        }
        debug!("fifo.evict_small"; "for" => %ident);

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
            // Item meta is cleared when move to main queue.
            Some(SmallQueueAction::PromoteToMain(tail))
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

    fn insert_main(&mut self, ident: FileSegmentIdent) {
        self.main_queue.push(ident);
    }

    fn evict_main(
        &mut self,
        ident: FileSegmentIdent,
        cap: &mut Option<i64>,
    ) -> Option<FileSegmentIdent> {
        if !self.main_queue.is_oversize(cap) {
            return None;
        }
        debug!("fifo.evict_main"; "for" => %ident);

        let (tail, queue_item) = self.main_queue.pop_with_zero_freq()?;
        debug_assert_eq!(queue_item.freq(), 0);
        debug!("fifo.evict_tail (main)";
            "tail" => %tail,
            "queue_item" => ?queue_item,
            "for" => %ident);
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
                self.main_queue
                    .get(ident)
                    .map(|meta| QueueItem::from_main(meta.clone()))
            })
    }

    fn main_queue_total_size(&self) -> i64 {
        self.main_queue.total_size
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tikv_util::worker_pool::WorkerPool;
    use tokio::{
        runtime::Runtime,
        time::{Duration, sleep},
    };

    use super::*;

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
    fn test_s3fifo_first_read_inserts_small() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 2, 4);
        let ident = test_ident(0);

        insert_in_mem_segment(&segment_data_ctx, ident);
        fifo.read(ident, false).unwrap();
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
    fn test_s3fifo_hot_small_item_promotes_to_main() {
        let runtime = Runtime::new().unwrap();
        let (fifo, segment_data_ctx) = test_fifo(&runtime, 2, 4);
        let hot = test_ident(0);
        let cold = test_ident(1);
        let incoming = test_ident(2);

        insert_in_mem_segment(&segment_data_ctx, hot);
        insert_in_mem_segment(&segment_data_ctx, cold);
        insert_in_mem_segment(&segment_data_ctx, incoming);

        fifo.read(hot, false).unwrap();
        fifo.read(hot, false).unwrap();
        fifo.read(hot, false).unwrap();
        fifo.read(cold, false).unwrap();
        fifo.read(incoming, false).unwrap();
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

        fifo.read(evicted, false).unwrap();
        fifo.read(survivor, false).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        assert!(runtime.block_on(fifo.get_item(evicted)).unwrap().is_none());
        assert!(segment_data_ctx.get_segment_data(evicted).is_none());

        insert_in_mem_segment(&segment_data_ctx, evicted);
        fifo.read(evicted, false).unwrap();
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

        fifo.read(hot, false).unwrap();
        fifo.read(cold, false).unwrap();
        runtime.block_on(wait_for_fifo_idle(&fifo));

        fifo.read(hot, false).unwrap();
        fifo.read(incoming, false).unwrap();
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
        let mut queue_state = QueueState::new(
            Arc::new(AtomicI64::new(1)),
            Arc::new(AtomicI64::new(0)),
            1,
            None,
        );
        let ident = test_ident(0);

        assert!(!queue_state.is_in_ghost(ident));
        queue_state.insert_ghost(ident);
        assert!(!queue_state.is_in_ghost(ident));

        queue_state.insert_small(ident);
        let mut cap = Some(0);
        assert!(matches!(
            queue_state.evict_small(ident, &mut cap),
            Some(SmallQueueAction::Evict(evicted)) if evicted == ident
        ));
        assert!(!queue_state.is_in_ghost(ident));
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
                        black_box(fifo.read(ident, false)).unwrap();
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
