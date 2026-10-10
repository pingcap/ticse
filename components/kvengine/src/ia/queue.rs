// Copyright 2024 PingCAP, Inc.
//! An *Single-Threading* implementation of S3-FIFO algorithm.

use std::{
    cell::Cell,
    cmp,
    collections::{HashMap, VecDeque},
    fmt,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use tikv_util::{
    sys::thread::StdThreadBuildWrapper, time::UnixSecs, worker_pool::WorkerPoolHandle,
};

#[cfg(feature = "debug-trace-ia-segments")]
use crate::ia::debug::*;
use crate::{
    ia::{
        flow_control::IaIoRateLimiter,
        manager::{DiskCacheControl, DiskCleanupCoordinator, SegmentDataContext},
        types::{FileSegmentData, FileSegmentIdent, InMemSegmentData},
        util::SaveGuard,
    },
    metrics::ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE,
    table::{Error, Result},
};

// Limit blocking-task fanout during a large capacity trim.
const MAIN_STORE_REMOVE_BATCH_SIZE: usize = 1024;

/// A simple wrapper for `S3Fifo`.
pub(crate) struct S3FifoHandle {
    task_tx: crossbeam::channel::Sender<FifoTask>,
    handle: Option<JoinHandle<()>>,
    main_queue_size: Arc<AtomicI64>,
    restore_finished: Arc<AtomicBool>,
}

#[derive(Clone)]
pub(crate) struct CleanupCompletionSink {
    task_tx: Arc<OnceLock<crossbeam::channel::Sender<FifoTask>>>,
}

impl Default for CleanupCompletionSink {
    fn default() -> Self {
        Self {
            task_tx: Arc::new(OnceLock::new()),
        }
    }
}

impl CleanupCompletionSink {
    fn install(&self, task_tx: crossbeam::channel::Sender<FifoTask>) {
        let _ = self.task_tx.set(task_tx);
    }

    pub(crate) fn complete(&self, ident: FileSegmentIdent) -> bool {
        self.task_tx
            .get()
            .is_some_and(|task_tx| task_tx.send(FifoTask::CleanupFinished(ident)).is_ok())
    }
}

#[derive(Clone)]
pub(crate) struct S3FifoRuntimeContext {
    pub(crate) disk_cache: DiskCacheControl,
    pub(crate) cleanup: DiskCleanupCoordinator,
    pub(crate) cleanup_completion: CleanupCompletionSink,
    pub(crate) io_limiter: IaIoRateLimiter,
}

impl S3FifoHandle {
    /// `small_cap` can be `0` to disable small queue for test.
    pub(crate) fn new(
        small_cap: Arc<AtomicI64>,
        main_cap: Arc<AtomicI64>,
        item_size: i64,
        freq_update_interval: Duration,
        runtime: WorkerPoolHandle,
        segment_data_ctx: SegmentDataContext,
        runtime_context: S3FifoRuntimeContext,
    ) -> Self {
        let (task_tx, task_rx) = crossbeam::channel::unbounded();
        runtime_context.cleanup_completion.install(task_tx.clone());
        let task_tx_clone = task_tx.clone();
        let main_queue_size = Arc::new(AtomicI64::new(0));
        let queue_size = main_queue_size.clone();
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
                    runtime_context,
                );
                fifo.queue_state.main_queue.total_size = queue_size;
                fifo.run()
            })
            .unwrap();
        Self {
            task_tx,
            handle: Some(handle),
            main_queue_size,
            restore_finished: Arc::new(AtomicBool::new(false)),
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

    pub(crate) fn trim_to_capacity(&self) -> Result<()> {
        self.task_tx
            .send(FifoTask::TrimToCapacity)
            .map_err(|e| Error::IaMgr(format!("trim to capacity: send failed: {e:?}")))?;
        Ok(())
    }

    pub(crate) fn cleanup_orphan(&self, ident: FileSegmentIdent) -> Result<()> {
        // GC runs on a dedicated synchronous thread. Acknowledge each owner
        // check so a large scan cannot fill the FIFO channel with orphan jobs.
        let (done, wait) = crossbeam::channel::bounded(1);
        self.task_tx
            .send(FifoTask::CleanupOrphan(ident, done))
            .map_err(|err| Error::IaMgr(format!("cleanup orphan: {ident}: {err:?}")))?;
        wait.recv()
            .map_err(|err| Error::IaMgr(format!("cleanup orphan completion: {ident}: {err:?}")))
    }

    pub(crate) fn drain_disk(&self, generation: u64) -> Result<()> {
        self.task_tx
            .send(FifoTask::DrainDisk(generation))
            .map_err(|e| Error::IaMgr(format!("drain disk: send failed: {e:?}")))?;
        Ok(())
    }
}

impl S3FifoHandle {
    #[cfg(any(test, feature = "testexport"))]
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
    Read {
        ident: FileSegmentIdent,
        insert_main: bool,
    },
    TrimToCapacity,
    FinishRestore(Arc<AtomicBool>),
    SavedToMainStore(
        FileSegmentIdent,
        u64,     // save generation
        bool,    // save succeeded
        u64,     // expected in-memory owner
        Arc<()>, // task counter
    ),
    CleanupFinished(FileSegmentIdent),
    CleanupOrphan(FileSegmentIdent, crossbeam::channel::Sender<()>),
    DrainDisk(u64),
    Stop,

    #[cfg(any(test, feature = "testexport"))]
    GetItem {
        ident: FileSegmentIdent,
        cb: Box<dyn FnOnce(Option<QueueItem>) + Send>,
    },
    Flush(Box<dyn FnOnce(usize /* pending_tasks */) + Send>),
}

struct SaveTaskGuard(DiskCacheControl);

impl Drop for SaveTaskGuard {
    fn drop(&mut self) {
        self.0.save_finished();
    }
}

impl fmt::Debug for FifoTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FifoTask::Read { ident, insert_main } => f
                .debug_struct("Read")
                .field("ident", ident)
                .field("insert_main", insert_main)
                .finish(),
            FifoTask::TrimToCapacity => f.debug_struct("TrimToCapacity").finish(),
            FifoTask::FinishRestore(_) => f.debug_struct("FinishRestore").finish(),
            FifoTask::SavedToMainStore(ident, ..) => f
                .debug_struct("SavedToMainStore")
                .field("ident", ident)
                .finish(),
            FifoTask::CleanupFinished(ident) => f
                .debug_struct("CleanupFinished")
                .field("ident", ident)
                .finish(),
            FifoTask::DrainDisk(generation) => f
                .debug_struct("DrainDisk")
                .field("generation", generation)
                .finish(),
            FifoTask::CleanupOrphan(ident, _) => {
                f.debug_tuple("CleanupOrphan").field(ident).finish()
            }
            FifoTask::Stop => f.debug_struct("Stop").finish(),

            #[cfg(any(test, feature = "testexport"))]
            FifoTask::GetItem { ident, cb: _ } => {
                f.debug_struct("GetItem").field("ident", ident).finish()
            }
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
    disk_cache: DiskCacheControl,
    cleanup: DiskCleanupCoordinator,
    saves_inflight: std::collections::HashSet<FileSegmentIdent>,
    io_limiter: IaIoRateLimiter,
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
        runtime_context: S3FifoRuntimeContext,
    ) -> Self {
        #[cfg(not(any(test, feature = "testexport")))]
        assert!(small_cap.load(Ordering::Relaxed) > 0);

        Self {
            queue_state: QueueState::new(small_cap, main_cap, avg_item_size),
            freq_update_interval,
            task_tx,
            task_rx,
            runtime,
            segment_data_ctx,
            task_counter: Default::default(),
            disk_cache: runtime_context.disk_cache,
            cleanup: runtime_context.cleanup,
            saves_inflight: Default::default(),
            io_limiter: runtime_context.io_limiter,
        }
    }

    fn run(&mut self) {
        info!("s3fifo core started");
        while let Ok(task) = self.task_rx.recv() {
            match task {
                FifoTask::Read { ident, insert_main } => {
                    let pos = self.read(ident, insert_main);
                    debug!("read"; "ident" => %ident, "pos" => ?pos);
                }
                FifoTask::TrimToCapacity => self.trim_to_capacity(),
                FifoTask::FinishRestore(ready) => ready.store(true, Ordering::Release),
                FifoTask::SavedToMainStore(
                    ident,
                    generation,
                    succeeded,
                    expected_owner,
                    _task_counter,
                ) => {
                    self.post_move_item_to_store(ident, generation, succeeded, expected_owner);
                }
                FifoTask::CleanupFinished(ident) => {
                    self.cleanup.finish(ident);
                    self.cleanup.retry_deferred(self.disk_cache.generation());
                    if self.disk_cache.enabled() {
                        self.trim_to_capacity();
                    } else {
                        self.drain_disk(self.disk_cache.generation());
                    }
                }
                FifoTask::CleanupOrphan(ident, done) => {
                    self.cleanup_orphan(ident);
                    let _ = done.send(());
                }
                FifoTask::DrainDisk(generation) => {
                    self.drain_disk(generation);
                }
                FifoTask::Stop => {
                    if self.disk_cache.runtime_enabled() {
                        self.disk_cache.set_enabled(false);
                    }
                    break;
                }

                #[cfg(any(test, feature = "testexport"))]
                FifoTask::GetItem { ident, cb } => {
                    cb(self.get_item(ident));
                }
                FifoTask::Flush(cb) => cb(self.pending_tasks()),
            }
        }
    }

    fn read(&mut self, ident: FileSegmentIdent, insert_main: bool) -> QueueItemPos {
        debug!("fifo.read"; "ident" => %ident);
        match self
            .queue_state
            .read(ident, insert_main, self.freq_update_interval)
        {
            QueueReadResult::Hit(pos) => pos,
            QueueReadResult::InsertSmall => {
                self.queue_state.insert_small(ident);
                self.trim_small_queue();
                QueueItemPos::Small
            }
            QueueReadResult::InsertMain => {
                // Ghost hits bypass the small queue only while disk is enabled.
                // Otherwise prefetch must retain its bytes for subsequent reads.
                if !self.disk_cache.enabled()
                    && matches!(
                        self.segment_data_ctx.get_segment_data(ident),
                        Some(FileSegmentData::InMem(_))
                    )
                {
                    self.queue_state.insert_small(ident);
                    self.trim_small_queue();
                    return QueueItemPos::Small;
                }
                self.promote_to_main(ident);
                QueueItemPos::Main
            }
        }
    }

    fn promote_to_main(&mut self, ident: FileSegmentIdent) {
        debug!("fifo.insert_main"; "ident" => %ident);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::InsertMain);

        if !self.disk_cache.enabled() {
            match self.segment_data_ctx.get_segment_data(ident) {
                Some(FileSegmentData::InStore) => {
                    let Some(reservation) = self.cleanup.try_reserve(ident) else {
                        self.queue_state.insert_main(ident);
                        return;
                    };
                    self.queue_state.remove(ident);
                    let removed = self.segment_data_ctx.remove_segment_data(ident);
                    debug_assert!(matches!(&removed, Some(FileSegmentData::InStore)));
                    if !reservation.submit(self.disk_cache.generation()) {
                        if let Some(removed) = removed {
                            self.segment_data_ctx.set_segment_data(ident, removed);
                        }
                        self.queue_state.insert_main(ident);
                    }
                }
                Some(FileSegmentData::InMem(_)) | None => {
                    self.queue_state.remove(ident);
                    self.segment_data_ctx.remove_segment_data(ident);
                }
            }
            return;
        }
        if self.disk_cache.is_cleanup_pending(ident) {
            self.queue_state.remove(ident);
            self.segment_data_ctx.remove_segment_data(ident);
            return;
        }

        match self.segment_data_ctx.get_segment_data(ident) {
            Some(FileSegmentData::InMem(_))
                if ident.size() > self.queue_state.main_queue.capacity() as u64 =>
            {
                // Do not write a segment that the main queue cannot retain.
                self.segment_data_ctx.remove_segment_data(ident);
                return;
            }
            Some(FileSegmentData::InMem(data)) => {
                if self.saves_inflight.insert(ident) && !self.spawn_save_to_main_store(ident, data)
                {
                    self.saves_inflight.remove(&ident);
                    self.queue_state.remove(ident);
                    self.segment_data_ctx.remove_segment_data(ident);
                    return;
                }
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
                return;
            }
        }
        self.queue_state.insert_main(ident);
        self.trim_main_queue();
    }

    fn trim_to_capacity(&mut self) {
        self.trim_small_queue();
        self.trim_main_queue();
    }

    fn drain_disk(&mut self, generation: u64) {
        if self.disk_cache.enabled() || generation != self.disk_cache.generation() {
            return;
        }
        let batch = self
            .queue_state
            .drain_main_batch(MAIN_STORE_REMOVE_BATCH_SIZE);
        let mut remaining = Vec::new();
        let mut blocked = false;
        let mut batch = batch.into_iter();
        while let Some((ident, meta)) = batch.next() {
            if !matches!(
                self.segment_data_ctx.get_segment_data(ident),
                Some(FileSegmentData::InStore)
            ) {
                self.segment_data_ctx.remove_segment_data(ident);
                continue;
            }
            let Some(reservation) = self.cleanup.try_reserve(ident) else {
                blocked = true;
                remaining.push((ident, meta));
                remaining.extend(batch);
                break;
            };
            let removed = self.segment_data_ctx.remove_segment_data(ident);
            debug_assert!(matches!(&removed, Some(FileSegmentData::InStore)));
            if !reservation.submit(generation) {
                if let Some(removed) = removed {
                    self.segment_data_ctx.set_segment_data(ident, removed);
                }
                remaining.push((ident, meta));
                blocked = true;
                remaining.extend(batch);
                break;
            }
        }
        for (ident, meta) in remaining.into_iter().rev() {
            self.queue_state.reinsert_main_front(ident, meta);
        }
        ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE.set(self.queue_state.main_queue_total_size());
        self.disk_cache
            .finish_drain_if_idle(generation, self.queue_state.main_queue_is_empty());
        if !blocked && !self.queue_state.main_queue_is_empty() {
            let _ = self.task_tx.send(FifoTask::DrainDisk(generation));
        }
    }

    fn trim_small_queue(&mut self) {
        let mut main_store_removals = Vec::new();
        while let Some(action) = self.queue_state.evict_small() {
            match action {
                SmallQueueAction::PromoteToMain(tail) => self.promote_to_main(tail),
                SmallQueueAction::Evict(tail, meta) => {
                    if !self.evict_item(tail, &mut main_store_removals) {
                        self.queue_state.reinsert_small_front(tail, meta);
                        break;
                    }
                }
            }
        }
        self.spawn_remove_from_main_store_batch(main_store_removals);
    }

    fn trim_main_queue(&mut self) {
        let mut main_store_removals = Vec::new();
        while let Some((tail, meta)) = self.queue_state.evict_main() {
            if !self.evict_item(tail, &mut main_store_removals) {
                self.queue_state.reinsert_main_front(tail, meta);
                break;
            }
        }
        self.spawn_remove_from_main_store_batch(main_store_removals);
        ENGINE_IA_MANAGER_SEGMENTS_DISK_SIZE.set(self.queue_state.main_queue_total_size());
    }

    fn evict_item(
        &self,
        ident: FileSegmentIdent,
        main_store_removals: &mut Vec<FileSegmentIdent>,
    ) -> bool {
        if self.disk_cache.runtime_enabled() {
            match self.segment_data_ctx.get_segment_data(ident) {
                None => {
                    warn!("evict item: skip, not cached"; "ident" => %ident);
                }
                Some(FileSegmentData::InMem(_)) => {
                    self.segment_data_ctx.remove_segment_data(ident);
                    debug!("evict item: done, removed from mem"; "ident" => %ident);
                }
                Some(FileSegmentData::InStore) => {
                    let Some(reservation) = self.cleanup.try_reserve(ident) else {
                        return false;
                    };
                    let removed = self.segment_data_ctx.remove_segment_data(ident);
                    debug_assert!(matches!(&removed, Some(FileSegmentData::InStore)));
                    if !reservation.submit(self.disk_cache.generation()) {
                        if let Some(removed) = removed {
                            self.segment_data_ctx.set_segment_data(ident, removed);
                        }
                        return false;
                    }
                }
            }
            return true;
        }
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
        true
    }

    fn spawn_remove_from_main_store_batch(&self, idents: Vec<FileSegmentIdent>) {
        if idents.is_empty() {
            return;
        }
        if !self.disk_cache.runtime_enabled() {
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
                            warn!("remove from main store: not found"; "ident" => %ident);
                        }
                        Err(err) => {
                            error!("remove from main store: failed"; "ident" => %ident, "err" => ?err);
                        }
                    }
                }
                drop(task_counter);
            });
            return;
        }
        for ident in idents {
            if !self.cleanup.enqueue(ident, self.disk_cache.generation()) {
                // The runtime path applies backpressure through the bounded
                // cleanup budget. A segment that could not be admitted is
                // left for the IA GC scan rather than retained in an
                // unbounded in-memory retry queue.
                warn!("ia cleanup budget full"; "ident" => %ident);
            }
        }
    }

    fn spawn_save_to_main_store(
        &self,
        ident: FileSegmentIdent,
        data: Arc<InMemSegmentData>,
    ) -> bool {
        let task_counter = self.task_counter.clone();
        let ctx = self.segment_data_ctx.clone();
        let task_tx = self.task_tx.clone();
        let generation = self.disk_cache.generation();
        if self.disk_cache.runtime_enabled() {
            let control = self.disk_cache.clone();
            let limiter = self.io_limiter.clone();
            let runtime = self.runtime.clone();
            let expected_owner = data.owner_token();
            self.runtime.spawn(async move {
                let charge = tokio::select! {
                    biased;
                    _ = control.wait_until_stale(generation) => None,
                    charge = limiter.throttle_local_write_async(ident.size()) => Some(charge),
                };
                let succeeded = if let Some(charge) = charge {
                    let guard = SaveGuard::new(control.clone(), generation);
                    let write_data = data.clone();
                    control.save_started();
                    let save_guard = SaveTaskGuard(control.clone());
                    let result = runtime
                        .spawn_blocking(move || {
                            let _save_guard = save_guard;
                            let result = ctx.save_to_main_store_guarded(
                                ident,
                                write_data.bytes().clone(),
                                &guard,
                            );
                            if result.is_ok() {
                                charge.commit();
                            }
                            result
                        })
                        .await;
                    match result {
                        Ok(Ok(())) => true,
                        Ok(Err(err)) => {
                            if control.is_current(generation) {
                                error!("save to main store: failed"; "ident" => %ident, "err" => ?err);
                            }
                            false
                        }
                        Err(err) => {
                            error!("save to main store: task failed"; "ident" => %ident, "err" => ?err);
                            false
                        }
                    }
                } else {
                    false
                };
                if let Err(err) = task_tx.send(FifoTask::SavedToMainStore(
                    ident,
                    generation,
                    succeeded,
                    expected_owner,
                    task_counter,
                )) {
                    warn!("save to main store: send task failed"; "ident" => %ident, "err" => ?err);
                }
            });
            return true;
        }
        self.runtime.spawn_blocking(move || {
            let res = ctx.save_to_main_store(ident, data.bytes().clone());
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
                generation,
                res.is_ok(),
                data.owner_token(),
                task_counter,
            )) {
                warn!("save to main store: send task failed"; "ident" => %ident, "err" => ?err);
            }
        });
        true
    }

    fn cleanup_orphan(&mut self, ident: FileSegmentIdent) {
        // The observation may be old. Recheck on the same owner that admits
        // saves before reserving physical deletion.
        if self.saves_inflight.contains(&ident)
            || self.segment_data_ctx.get_segment_data(ident).is_some()
            || self.disk_cache.is_cleanup_pending(ident)
        {
            return;
        }
        if !self.cleanup.enqueue(ident, self.disk_cache.generation()) {
            // This file already belongs to the disk scan. Leave it for a later
            // scan on backpressure, without accumulating FIFO owners.
            debug!("ia orphan cleanup deferred"; "ident" => %ident);
        }
    }

    fn cleanup_saved_segment(&mut self, ident: FileSegmentIdent, expected_owner: u64) {
        if !self.disk_cache.runtime_enabled() {
            self.spawn_remove_from_main_store_batch(vec![ident]);
            return;
        }
        if matches!(
            self.segment_data_ctx.get_segment_data(ident),
            Some(FileSegmentData::InStore)
        ) {
            return;
        }
        if self.cleanup.enqueue(ident, self.disk_cache.generation()) {
            match self
                .segment_data_ctx
                .remove_segment_data_if_owner(ident, expected_owner)
            {
                Ok(_) | Err(None) => {
                    self.queue_state.remove(ident);
                }
                Err(Some(FileSegmentData::InMem(_))) => {
                    self.queue_state.remove(ident);
                    self.queue_state.insert_small(ident);
                    self.trim_small_queue();
                }
                Err(Some(FileSegmentData::InStore)) => {
                    // FIFO is the only writer of InStore owners. Keep it if a
                    // valid store entry appeared before this cleanup request.
                }
            }
            return;
        }
        if self
            .segment_data_ctx
            .set_segment_data_from_mem_to_store_if_owner(ident, expected_owner)
            .is_err()
        {
            // A newer in-memory value may have replaced the save owner. Keep
            // it visible and retry deleting the stale file later.
            if self.cleanup.defer(ident) {
                return;
            }
            warn!("ia cleanup budget full; leaving stale file for IA GC"; "ident" => %ident);
            return;
        }
        self.queue_state.remove(ident);
        self.queue_state.insert_main(ident);
        if self.disk_cache.enabled() {
            self.trim_main_queue();
        } else {
            self.drain_disk(self.disk_cache.generation());
        }
    }

    fn post_move_item_to_store(
        &mut self,
        ident: FileSegmentIdent,
        generation: u64,
        succeeded: bool,
        expected_owner: u64,
    ) {
        self.saves_inflight.remove(&ident);
        if !succeeded {
            if self
                .segment_data_ctx
                .remove_segment_data_if_owner(ident, expected_owner)
                .is_ok()
            {
                self.queue_state.remove(ident);
            } else if matches!(
                self.segment_data_ctx.get_segment_data(ident),
                Some(FileSegmentData::InMem(_))
            ) {
                // A new read may have replaced the failed save's owner.
                self.queue_state.remove(ident);
                self.queue_state.insert_small(ident);
                self.trim_small_queue();
            }
            return;
        }
        if generation != self.disk_cache.generation()
            || !self.disk_cache.enabled()
            || self.disk_cache.is_cleanup_pending(ident)
        {
            self.cleanup_saved_segment(ident, expected_owner);
            return;
        }
        let res = self
            .segment_data_ctx
            .set_segment_data_from_mem_to_store_if_owner(ident, expected_owner);
        match &res {
            Ok(()) => {
                debug!("post move item: done"; "ident" => %ident);
            }
            Err(Some(FileSegmentData::InMem(_))) => {}
            Err(Some(FileSegmentData::InStore)) => {
                warn!("post move item: duplicated, already in store"; "ident" => %ident);
            }
            Err(None) => {
                // Aggressively remove from main store, as disk usage is more important.
                warn!("move item: skip, segment has been evicted"; "ident" => %ident);
                self.cleanup_saved_segment(ident, expected_owner);
            }
        }

        if matches!(&res, Err(Some(FileSegmentData::InMem(_)))) {
            // The same key was reloaded while the save was in flight. Keep the
            // newer bytes and remove only the stale file written by this save.
            self.cleanup_saved_segment(ident, expected_owner);
            self.queue_state.remove(ident);
            self.queue_state.insert_small(ident);
            self.trim_small_queue();
        }

        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::PostMoveToMainStore(res));
    }
}

impl S3Fifo {
    #[cfg(any(test, feature = "testexport"))]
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
    Evict(FileSegmentIdent, QueueItemMeta),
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
    // Only the owning FIFO thread writes this counter; handles may sample it.
    total_size: Arc<AtomicI64>,
}

impl Queue {
    fn new(cap: Arc<AtomicI64>, item_size: i64) -> Self {
        Self {
            items: HashMap::new(),
            queue: VecDeque::with_capacity((cap.load(Ordering::Relaxed) / item_size) as usize),
            cap,
            total_size: Arc::new(AtomicI64::new(0)),
        }
    }

    fn get(&self, ident: FileSegmentIdent) -> Option<&QueueItemMeta> {
        self.items.get(&ident)
    }

    fn push(&mut self, ident: FileSegmentIdent) {
        let size = self.total_size.load(Ordering::Relaxed) + ident.size() as i64;
        self.total_size.store(size, Ordering::Relaxed);
        self.items.insert(ident, QueueItemMeta::default());
        self.queue.push_back(ident);
    }

    fn pop(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        let ident = self.queue.pop_front()?;
        let size = self.total_size.load(Ordering::Relaxed) - ident.size() as i64;
        self.total_size.store(size, Ordering::Relaxed);
        let item = self.items.remove(&ident).unwrap();
        Some((ident, item))
    }

    /// Pop item with `freq == 0`. Other items will decrease freq and push to
    /// queue again.
    fn pop_with_zero_freq(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        while let Some(ident) = self.queue.pop_front() {
            let item = self.items.get(&ident).unwrap();
            if item.freq() > 0 {
                item.freq_desc();
                self.queue.push_back(ident);
            } else {
                let size = self.total_size.load(Ordering::Relaxed) - ident.size() as i64;
                self.total_size.store(size, Ordering::Relaxed);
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
    main_queue: Queue,
    ghost_queue: Vec<Option<FileSegmentIdent>>,
}

impl QueueState {
    fn new(small_cap: Arc<AtomicI64>, main_cap: Arc<AtomicI64>, avg_item_size: i64) -> Self {
        assert!(avg_item_size > 0, "avg_item_size must be positive");
        let main_queue_len = main_cap.load(Ordering::Relaxed) / avg_item_size;
        let mut ghost_queue = vec![];
        ghost_queue.resize(main_queue_len as usize, None);
        Self {
            small_queue: Queue::new(small_cap, avg_item_size),
            main_queue: Queue::new(main_cap, avg_item_size),
            ghost_queue,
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

    fn insert_small(&mut self, ident: FileSegmentIdent) {
        debug!("fifo.insert_small"; "ident" => %ident);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(ident, SegmentAction::InsertSmall);

        self.small_queue.push(ident);
    }

    fn evict_small(&mut self) -> Option<SmallQueueAction> {
        if !self.small_queue.is_oversize() {
            return None;
        }
        debug!("fifo.evict_small");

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
            Some(SmallQueueAction::Evict(tail, queue_item))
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

    fn reinsert_small_front(&mut self, ident: FileSegmentIdent, meta: QueueItemMeta) {
        self.small_queue
            .total_size
            .fetch_add(ident.size() as i64, Ordering::Relaxed);
        self.small_queue.items.insert(ident, meta);
        self.small_queue.queue.push_front(ident);
    }

    fn reinsert_main_front(&mut self, ident: FileSegmentIdent, meta: QueueItemMeta) {
        self.main_queue
            .total_size
            .fetch_add(ident.size() as i64, Ordering::Relaxed);
        self.main_queue.items.insert(ident, meta);
        self.main_queue.queue.push_front(ident);
    }

    fn remove(&mut self, ident: FileSegmentIdent) -> bool {
        if self.main_queue.items.remove(&ident).is_some() {
            self.main_queue
                .total_size
                .fetch_sub(ident.size() as i64, Ordering::Relaxed);
            self.main_queue.queue.retain(|item| *item != ident);
            return true;
        }
        if self.small_queue.items.remove(&ident).is_some() {
            self.small_queue
                .total_size
                .fetch_sub(ident.size() as i64, Ordering::Relaxed);
            self.small_queue.queue.retain(|item| *item != ident);
            return true;
        }
        false
    }

    fn drain_main_batch(&mut self, limit: usize) -> Vec<(FileSegmentIdent, QueueItemMeta)> {
        let mut idents = Vec::with_capacity(limit);
        while idents.len() < limit {
            let Some((ident, meta)) = self.main_queue.pop() else {
                break;
            };
            idents.push((ident, meta));
        }
        idents
    }

    fn main_queue_is_empty(&self) -> bool {
        self.main_queue.queue.is_empty()
    }

    fn evict_main(&mut self) -> Option<(FileSegmentIdent, QueueItemMeta)> {
        if !self.main_queue.is_oversize() {
            return None;
        }
        debug!("fifo.evict_main");

        let (tail, queue_item) = self.main_queue.pop_with_zero_freq()?;
        debug_assert_eq!(queue_item.freq(), 0);
        debug!("fifo.evict_tail (main)";
            "tail" => %tail,
            "queue_item" => ?queue_item);
        #[cfg(feature = "debug-trace-ia-segments")]
        trace_segment_action(tail, SegmentAction::EvictFromMain);

        Some((tail, queue_item))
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
        self.main_queue.total_size.load(Ordering::Relaxed)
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
    use crate::ia::flow_control::IaIoRateLimiter;

    struct GatedSaveStore {
        inner: crate::ia::util::LocalMemoryStore,
        started: std::sync::mpsc::Sender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        gate_save: bool,
        gate_remove: bool,
        fail_first_remove: AtomicBool,
    }

    #[async_trait::async_trait]
    impl crate::ia::util::LocalStore for GatedSaveStore {
        fn main_paths(&self) -> &[std::path::PathBuf] {
            &[]
        }
        fn init(&self) -> Result<()> {
            Ok(())
        }
        fn scan(&self) -> Result<HashMap<String, Vec<String>>> {
            self.inner.scan()
        }
        fn save(&self, id: u64, key: &str, bytes: Bytes) -> Result<()> {
            self.inner.save(id, key, bytes)
        }
        fn save_guarded(&self, id: u64, key: &str, bytes: Bytes, guard: &SaveGuard) -> Result<()> {
            if self.gate_save {
                self.started.send(()).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            guard.commit(|| self.inner.save(id, key, bytes))
        }
        fn read_at(&self, id: u64, key: &str, buf: &mut [u8], off: u64) -> Result<Option<()>> {
            self.inner.read_at(id, key, buf, off)
        }
        fn read(&self, id: u64, key: &str, start: u64, end: u64) -> Result<Option<Bytes>> {
            self.inner.read(id, key, start, end)
        }
        fn remove(&self, id: u64, key: &str) -> Result<Option<()>> {
            if self.gate_remove {
                self.started.send(()).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            if self.fail_first_remove.swap(false, Ordering::AcqRel) {
                return Err(Error::Io("injected remove failure".into()));
            }
            self.inner.remove(id, key)
        }
        fn handle(&self, id: u64, key: &str) -> Result<Option<crate::ia::types::SegmentHandle>> {
            self.inner.handle(id, key)
        }
    }

    fn test_fifo_core(
        runtime: &Runtime,
        ctx: SegmentDataContext,
        context: S3FifoRuntimeContext,
    ) -> S3Fifo {
        let (tx, rx) = crossbeam::channel::unbounded();
        S3Fifo::new(
            Arc::new(AtomicI64::new(1)),
            Arc::new(AtomicI64::new(16)),
            1,
            Duration::ZERO,
            tx,
            rx,
            WorkerPool::from(runtime.handle().clone()).handle(),
            ctx,
            context,
        )
    }

    async fn wait_for(check: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !check() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("condition did not become true");
    }

    fn finish_save(fifo: &mut S3Fifo) -> bool {
        let FifoTask::SavedToMainStore(ident, generation, succeeded, owner, _counter) =
            fifo.task_rx.recv_timeout(Duration::from_secs(2)).unwrap()
        else {
            panic!("expected save completion")
        };
        fifo.post_move_item_to_store(ident, generation, succeeded, owner);
        succeeded
    }

    #[test]
    fn test_runtime_save_fences_old_generation() {
        let runtime = Runtime::new().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let store = Arc::new(GatedSaveStore {
            inner: Default::default(),
            started: started_tx,
            release: std::sync::Mutex::new(release_rx),
            gate_save: true,
            gate_remove: false,
            fail_first_remove: AtomicBool::new(false),
        });
        let ctx = SegmentDataContext::with_store_for_test(store);
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), test_runtime_context(&runtime, &ctx));
        let admission = Arc::new(tokio::sync::Semaphore::new(8));
        let ident = test_ident(0);
        let permit = admission.clone().try_acquire_owned().unwrap();
        ctx.set_segment_data_for_test(
            ident,
            FileSegmentData::in_memory(Bytes::from_static(b"x"), permit),
        );
        fifo.read(ident, true);
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(fifo.saves_inflight.len(), 1);
        assert_eq!(admission.available_permits(), 7);

        let old_generation = fifo.disk_cache.generation();
        let disabled = fifo.disk_cache.set_enabled(false);
        fifo.drain_disk(disabled);
        // The active write keeps its admission until physical IO completes.
        assert_eq!(admission.available_permits(), 7);
        fifo.disk_cache.set_enabled(true);
        release_tx.send(()).unwrap();
        runtime.block_on(wait_for(|| admission.available_permits() == 8));
        let FifoTask::SavedToMainStore(ident, generation, succeeded, owner, _counter) =
            fifo.task_rx.recv_timeout(Duration::from_secs(2)).unwrap()
        else {
            panic!("expected save completion")
        };
        assert!(!succeeded);
        assert_eq!(admission.available_permits(), 8);
        assert!(fifo.disk_cache.generation() > old_generation);
        assert!(!ctx.contains_main_store(ident).unwrap());
        fifo.post_move_item_to_store(ident, generation, succeeded, owner);
        assert!(fifo.saves_inflight.is_empty());
    }

    #[test]
    fn test_runtime_disable_cancels_rate_wait_without_starting_io() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let mut context = test_runtime_context(&runtime, &ctx);
        context.io_limiter = IaIoRateLimiter::new(
            tikv_util::config::ReadableSize(0),
            tikv_util::config::ReadableSize(1),
            Duration::from_millis(100),
        );
        let limiter = context.io_limiter.clone();
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), context);
        insert_in_mem_segment(&ctx, test_ident(0));
        fifo.read(test_ident(0), true);
        runtime.block_on(wait_for(|| limiter.local_write_total_bytes_consumed() > 0));
        let generation = fifo.disk_cache.set_enabled(false);
        fifo.drain_disk(generation);
        assert!(!finish_save(&mut fifo));
        assert_eq!(limiter.local_write_total_bytes_consumed(), 0);
        assert!(!ctx.contains_main_store(test_ident(0)).unwrap());
    }

    #[test]
    fn test_cancelled_old_save_preserves_new_same_key_cache() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), test_runtime_context(&runtime, &ctx));
        let ident = test_ident(0);
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(old)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(new)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        fifo.queue_state.insert_main(ident);
        fifo.saves_inflight.insert(ident);
        fifo.post_move_item_to_store(ident, 0, false, old.owner_token());
        let Some(FileSegmentData::InMem(current)) = ctx.get_segment_data(ident) else {
            panic!("new cache was removed")
        };
        assert!(Arc::ptr_eq(&current, &new));
        assert_eq!(fifo.get_item(ident).unwrap().pos, QueueItemPos::Small);
        assert!(fifo.saves_inflight.is_empty());
    }

    #[test]
    fn test_stale_committed_save_defers_cleanup_with_bounded_budget() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let completion = CleanupCompletionSink::default();
        let cleanup = DiskCleanupCoordinator::new(
            ctx.clone(),
            IaIoRateLimiter::unlimited(),
            WorkerPool::from(runtime.handle().clone()).handle(),
            completion.clone(),
            2,
            1,
        );
        let reservation = cleanup.try_reserve(test_ident(1)).unwrap();
        let context = S3FifoRuntimeContext {
            disk_cache: DiskCacheControl::new_for_test(cleanup.clone()),
            cleanup: cleanup.clone(),
            cleanup_completion: completion,
            io_limiter: IaIoRateLimiter::unlimited(),
        };
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), context);
        let ident = test_ident(0);
        ctx.save_to_main_store(ident, Bytes::from_static(b"x"))
            .unwrap();
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(data)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        fifo.queue_state.insert_main(ident);
        fifo.saves_inflight.insert(ident);
        fifo.disk_cache.set_enabled(false);
        fifo.post_move_item_to_store(ident, 0, true, data.owner_token());
        assert!(ctx.get_segment_data(ident).is_none());
        assert!(ctx.contains_main_store(ident).unwrap());
        assert!(cleanup.contains(ident));

        drop(reservation);
        cleanup.retry_deferred(0);
        runtime.block_on(wait_for(|| !ctx.contains_main_store(ident).unwrap()));
        runtime.block_on(wait_for(|| cleanup.idle()));
    }

    #[test]
    fn test_stale_save_preserves_new_memory_with_deferred_cleanup() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let completion = CleanupCompletionSink::default();
        let cleanup = DiskCleanupCoordinator::new(
            ctx.clone(),
            IaIoRateLimiter::unlimited(),
            WorkerPool::from(runtime.handle().clone()).handle(),
            completion.clone(),
            2,
            1,
        );
        let blocked_ident = test_ident(1);
        ctx.save_to_main_store(blocked_ident, Bytes::from_static(b"x"))
            .unwrap();
        let blocked = cleanup.try_reserve(blocked_ident).unwrap();

        let context = S3FifoRuntimeContext {
            disk_cache: DiskCacheControl::new_for_test(cleanup.clone()),
            cleanup: cleanup.clone(),
            cleanup_completion: completion,
            io_limiter: IaIoRateLimiter::unlimited(),
        };
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), context);
        let ident = test_ident(0);
        ctx.save_to_main_store(ident, Bytes::from_static(b"old"))
            .unwrap();
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(old)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(new)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        fifo.saves_inflight.insert(ident);

        fifo.post_move_item_to_store(ident, 0, true, old.owner_token());

        let Some(FileSegmentData::InMem(current)) = ctx.get_segment_data(ident) else {
            panic!("new cache was replaced by stale save")
        };
        assert!(Arc::ptr_eq(&current, &new));
        assert!(cleanup.contains(ident));
        assert!(ctx.contains_main_store(ident).unwrap());

        drop(blocked);
        cleanup.retry_deferred(0);
        runtime.block_on(wait_for(|| !ctx.contains_main_store(ident).unwrap()));
        runtime.block_on(wait_for(|| cleanup.idle()));
    }

    #[test]
    fn test_save_completion_preserves_new_same_key_memory_owner() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let completion = CleanupCompletionSink::default();
        let cleanup = DiskCleanupCoordinator::new(
            ctx.clone(),
            IaIoRateLimiter::unlimited(),
            WorkerPool::from(runtime.handle().clone()).handle(),
            completion.clone(),
            2,
            1,
        );
        let blocked_ident = test_ident(1);
        ctx.save_to_main_store(blocked_ident, Bytes::from_static(b"x"))
            .unwrap();
        let blocked = cleanup.try_reserve(blocked_ident).unwrap();
        let context = S3FifoRuntimeContext {
            disk_cache: DiskCacheControl::new_for_test(cleanup.clone()),
            cleanup: cleanup.clone(),
            cleanup_completion: completion,
            io_limiter: IaIoRateLimiter::unlimited(),
        };
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), context);
        let ident = test_ident(0);
        ctx.save_to_main_store(ident, Bytes::from_static(b"stale"))
            .unwrap();
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(old)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(new)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        fifo.queue_state.insert_main(ident);

        fifo.post_move_item_to_store(ident, fifo.disk_cache.generation(), true, old.owner_token());

        let Some(FileSegmentData::InMem(current)) = ctx.get_segment_data(ident) else {
            panic!("new cache owner was replaced by stale save")
        };
        assert!(Arc::ptr_eq(&current, &new));
        assert_eq!(fifo.get_item(ident).unwrap().pos, QueueItemPos::Small);
        assert!(cleanup.contains(ident));

        drop(blocked);
        cleanup.retry_deferred(fifo.disk_cache.generation());
        runtime.block_on(wait_for(|| !ctx.contains_main_store(ident).unwrap()));
        runtime.block_on(wait_for(|| cleanup.idle()));
    }

    #[test]
    fn test_runtime_cleanup_admits_oversized_file_when_idle() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let completion = CleanupCompletionSink::default();
        let cleanup = DiskCleanupCoordinator::new(
            ctx.clone(),
            IaIoRateLimiter::unlimited(),
            WorkerPool::from(runtime.handle().clone()).handle(),
            completion.clone(),
            4,
            1,
        );
        let ident = FileSegmentIdent::new(42, 0, 10);
        ctx.save_to_main_store(ident, Bytes::from_static(b"0123456789"))
            .unwrap();

        let reservation = cleanup.try_reserve(ident).unwrap();
        reservation.submit(0);
        assert!(cleanup.contains(ident));
        assert!(cleanup.try_reserve(test_ident(20)).is_none());
        runtime.block_on(wait_for(|| !ctx.contains_main_store(ident).unwrap()));
        runtime.block_on(wait_for(|| cleanup.idle()));
    }

    #[test]
    fn test_orphan_observation_rechecks_new_read_and_inflight_save() {
        let runtime = Runtime::new().unwrap();
        let ctx = SegmentDataContext::new_for_test();
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), test_runtime_context(&runtime, &ctx));
        let ident = test_ident(0);
        ctx.save_to_main_store(ident, Bytes::from_static(b"x"))
            .unwrap();
        // GC observed an orphan; a read published InMem before FIFO handles it.
        insert_in_mem_segment(&ctx, ident);
        fifo.cleanup_orphan(ident);
        assert!(!fifo.cleanup.contains(ident));
        ctx.remove_segment_data(ident);
        fifo.saves_inflight.insert(ident);
        fifo.cleanup_orphan(ident);
        assert!(!fifo.cleanup.contains(ident));
        assert!(ctx.contains_main_store(ident).unwrap());
    }

    #[test]
    fn test_same_key_cleanup_retry_blocks_save_until_old_remove_finishes() {
        let runtime = Runtime::new().unwrap();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let store = Arc::new(GatedSaveStore {
            inner: Default::default(),
            started: started_tx,
            release: std::sync::Mutex::new(release_rx),
            gate_save: false,
            gate_remove: true,
            fail_first_remove: AtomicBool::new(true),
        });
        let ctx = SegmentDataContext::with_store_for_test(store);
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), test_runtime_context(&runtime, &ctx));
        let ident = test_ident(0);
        ctx.save_to_main_store(ident, Bytes::from_static(b"x"))
            .unwrap();
        ctx.set_segment_data_for_test(ident, FileSegmentData::InStore);
        fifo.queue_state.insert_main(ident);
        let generation = fifo.disk_cache.set_enabled(false);
        fifo.drain_disk(generation);
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        fifo.disk_cache.set_enabled(true);

        // A request can still use its downloaded immutable bytes while the
        // old remove is pending, but it cannot publish a fresh disk save.
        insert_in_mem_segment(&ctx, ident);
        let Some(FileSegmentData::InMem(read)) = ctx.get_segment_data(ident) else {
            unreachable!()
        };
        fifo.read(ident, true);
        assert!(ctx.get_segment_data(ident).is_none());
        assert!(fifo.saves_inflight.is_empty());
        assert_eq!(read.bytes().as_ref(), b"x");
        release_tx.send(()).unwrap();
        started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(fifo.cleanup.contains(ident));
        insert_in_mem_segment(&ctx, ident);
        fifo.read(ident, true);
        assert!(fifo.saves_inflight.is_empty());
        release_tx.send(()).unwrap();
        runtime.block_on(wait_for(|| !fifo.cleanup.contains(ident)));
        insert_in_mem_segment(&ctx, ident);
        fifo.read(ident, true);
        // Any save attempt must be admitted through FIFO after pending clears.
        while fifo.pending_tasks() > 0 {
            finish_save(&mut fifo);
        }
        assert!(ctx.contains_main_store(ident).unwrap());
        assert!(matches!(
            ctx.get_segment_data(ident),
            Some(FileSegmentData::InStore)
        ));
        assert!(fifo.cleanup.idle());
    }

    #[test]
    fn test_failed_runtime_file_save_refunds_charge_and_never_publishes_store() {
        let runtime = Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        // No init: creation of the missing parent is a deterministic IO error.
        let ctx = SegmentDataContext::with_store_for_test(Arc::new(
            crate::ia::util::LocalFileStore::new(vec![dir.path().join("missing")], 1),
        ));
        let context = test_runtime_context(&runtime, &ctx);
        let limiter = context.io_limiter.clone();
        let mut fifo = test_fifo_core(&runtime, ctx.clone(), context);
        insert_in_mem_segment(&ctx, test_ident(0));
        fifo.read(test_ident(0), true);
        assert!(!finish_save(&mut fifo));
        assert!(ctx.get_segment_data(test_ident(0)).is_none());
        assert!(fifo.get_item(test_ident(0)).is_none());
        assert_eq!(limiter.local_write_total_bytes_consumed(), 0);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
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

    pub(super) fn test_runtime_context(
        runtime: &Runtime,
        segment_data_ctx: &SegmentDataContext,
    ) -> S3FifoRuntimeContext {
        let completion = CleanupCompletionSink::default();
        let cleanup = DiskCleanupCoordinator::new(
            segment_data_ctx.clone(),
            IaIoRateLimiter::unlimited(),
            WorkerPool::from(runtime.handle().clone()).handle(),
            completion.clone(),
            u64::MAX,
            1,
        );
        let disk_cache = DiskCacheControl::new_for_test(cleanup.clone());
        S3FifoRuntimeContext {
            disk_cache,
            cleanup,
            cleanup_completion: completion,
            io_limiter: IaIoRateLimiter::unlimited(),
        }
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
            test_runtime_context(runtime, &segment_data_ctx),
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
                    test_runtime_context(&runtime, &ctx),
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
                    for _ in 0..3 {
                        fifo.read(ident, false);
                    }
                }
                main_cap.store(main_capacity, Ordering::Relaxed);
                if promote_hot {
                    let incoming = test_ident(2);
                    insert_in_mem_segment(&ctx, incoming);
                    fifo.read(incoming, false);
                } else {
                    fifo.read(ident, true);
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
                fifo.read(ident, true);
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
            runtime.block_on(async {
                for _ in 0..50 {
                    if !ctx.contains_main_store(ident).unwrap() {
                        return;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
                panic!("cleanup did not finish for {}", ident);
            });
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
            test_runtime_context(&runtime, &segment_data_ctx),
        );

        let small = test_ident(100);
        insert_in_mem_segment(&segment_data_ctx, small);
        fifo.read(small, false).unwrap();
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
        let _ = QueueState::new(Arc::new(AtomicI64::new(1)), Arc::new(AtomicI64::new(1)), 0);
    }

    #[test]
    fn test_queue_state_skips_ghost_tracking_when_main_queue_is_smaller_than_item() {
        let small_cap = Arc::new(AtomicI64::new(1));
        let mut queue_state = QueueState::new(small_cap.clone(), Arc::new(AtomicI64::new(0)), 1);
        let ident = test_ident(0);

        assert!(!queue_state.is_in_ghost(ident));
        queue_state.insert_ghost(ident);
        assert!(!queue_state.is_in_ghost(ident));

        queue_state.insert_small(ident);
        small_cap.store(0, Ordering::Relaxed);
        assert!(matches!(
            queue_state.evict_small(),
            Some(SmallQueueAction::Evict(evicted, _)) if evicted == ident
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

    use super::{tests::test_runtime_context, *};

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
            segment_data_ctx.clone(),
            test_runtime_context(&runtime, &segment_data_ctx),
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
