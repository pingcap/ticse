// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    sync::{
        Arc, Weak,
        atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering},
    },
};

use async_channel::bounded;
use slog_global::{error, warn};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::{fixup::worker::FixupWorker, index::Index, partition_meta::PartitionKey};

pub const DEFAULT_MAX_FIXUPS: usize = 200;

/// `FixupType` enumerates the different kinds of fixups.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FixupType {
    /// `Split` starts or continues the split of an over-sized partition.
    Split,
    /// `Merge` starts or continues the merge of an under-sized partition.
    Merge,
}

/// `Fixup` describes an index fixup so that it can be enqueued for processing.
/// Each fixup type needs to have some subset of the fields defined.
#[derive(Debug, Clone)]
pub struct Fixup {
    /// `typ` is the kind of fixup.
    pub typ: FixupType,
    /// `partition_key` is the key of the fixup's target partition, if the fixup
    /// operates on a partition.
    pub partition_key: PartitionKey,
    /// `parent_partition_key` is the key of the parent of the fixup's target
    /// partition, if the fixup operates on a partition.
    pub parent_partition_key: PartitionKey,
    /// `cached_key` caches the key for the fixup, suitable for use in a map.
    pub cached_key: Option<FixupKey>,
    /// `single_step`, if true, indicates that split and merge fixups will be
    /// aborted after each step in their execution. This is used for testing, in
    /// order to deterministically interleave multiple fixups together in the
    /// same tree.
    pub single_step: bool,
}

/// Runtime snapshot of fixup queue and worker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixupQueueState {
    /// Maximum number of pending fixups allowed in memory.
    pub max_fixups: usize,
    /// Number of fixups tracked as pending (queued or running).
    pub pending_fixups: usize,
    /// Number of fixups currently queued in the channel.
    pub queued_fixups: usize,
    /// Number of workers currently processing a fixup.
    pub running_workers: usize,
    /// Total number of workers spawned for this index.
    pub total_workers: usize,
}

/// `FixupKey` is used to detect duplicate fixups on the same partition/vector,
/// so that we don't enqueue duplicates.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FixupKey {
    /// `typ` is in the key to ensure that different types of fixups on the same
    /// partition are not treated as duplicates.
    pub typ: FixupType,
    /// `partition_key` is the fixup.partition_key field.
    pub partition_key: PartitionKey,
}

impl FixupKey {
    /// `new` constructs a new fixup key.
    pub fn new(typ: FixupType, partition_key: PartitionKey) -> Self {
        FixupKey { typ, partition_key }
    }
}

/// FixupProcessor applies index fixups in the background.
/// Fixups repair issues like dangling vectors and maintain the index by
/// splitting and merging partitions. Rather than interrupt a search or insert
/// by performing a fixup in a foreground goroutine, the fixup is enqueued and
/// run later in a background goroutine. This scheme avoids adding unpredictable
/// latency to foreground operations.
///
/// In addition, it’s important that each fixup is performed in its own
/// transaction, with no re-entrancy allowed. If a fixup itself triggers another
/// fixup, then that will likewise be enqueued and performed in a separate
/// transaction, in order to avoid contention and re-entrancy, both of which can
/// cause problems.
///
/// All entry methods in FixupProcessor are thread-safe.
pub struct FixupProcessor {
    // These fields can be read on any task after initialization.
    /// `shutdown` is used to signal quiescence to background workers.
    shutdown: CancellationToken,
    /// `index` points back to the vector index to which fixups are applied.
    pub(crate) index: Weak<Index>,
    /// seed, if non-zero, specifies that a deterministic random number
    /// generator should be used by the fixup processor. This is useful in
    /// testing.
    pub(crate) seed: u64,

    // These fields can be accessed on any task.
    /// `fixups_tx` is an ordered list of fixups to process.
    fixups_tx: async_channel::Sender<Fixup>,
    /// `fixups_rx` is used by workers to receive fixups.
    fixups_rx: async_channel::Receiver<Fixup>,

    /// Maximum number of pending fixups allowed in memory.
    max_fixups: usize,

    /// Cached pending fixup count, updated under the `inner` mutex.
    ///
    /// This supports fast, non-blocking pending-count checks on hot paths such
    /// as bulk ingestion, without relying on `try_lock()` fallbacks that can
    /// under-report under contention.
    pending_fixups_len: AtomicUsize,

    /// Number of successful split fixups completed by this processor's index.
    ///
    /// This is maintained per index instance so tests can assert split behavior
    /// without relying on process-wide Prometheus counters (which are shared
    /// across concurrently running tests).
    split_fixup_success_total: AtomicU64,

    /// Last value used to update `SPFRESH_FIXUP_PENDING` via per-processor
    /// deltas, keeping the exported gauge as a process-wide aggregate without
    /// per-index labels.
    pending_fixups_metric_last: AtomicI64,

    /// `inner` contains fields that must be protected by a mutex.
    inner: Mutex<FixupProcessorInner>,

    /// Notifies the worker manager that new fixups are available or worker
    /// configuration has changed.
    worker_notify: Notify,

    /// Publishes pending-fixup count changes to async waiters.
    pending_count_tx: tokio::sync::watch::Sender<usize>,
}

struct FixupProcessorInner {
    /// `pending_fixups` tracks fixups that are waiting to be processed.
    pending_fixups: HashSet<FixupKey>,
    /// `total_workers` is the number of background workers available to process
    /// fixups.
    total_workers: usize,
    /// `running_workers` is the number of background workers that are actively
    /// processing fixups. This is always <= total_workers.
    running_workers: usize,
    /// `suspended`, if `Some`, prevents background workers from processing
    /// fixups. Only once the `Notify` is triggered will they begin processing.
    suspended: Option<Arc<Notify>>,
    /// `fixups_done` is created when the caller to `process()` is waiting for
    /// pending fixups to be processed. It is notified when all fixups have
    /// been processed.
    fixups_done: Option<Arc<Notify>>,

    /// Configured maximum number of background workers for this index.
    max_workers: usize,

    /// True once the worker-manager task has been started.
    worker_manager_started: bool,
}

#[derive(Debug)]
struct WorkerExit {
    join_result: std::result::Result<(), tokio::task::JoinError>,
}

impl FixupProcessor {
    /// `new` initializes the fixup processor.
    pub fn new(
        shutdown: CancellationToken,
        index: Weak<Index>,
        seed: u64,
        is_deterministic: bool,
        max_fixups: usize,
    ) -> Self {
        let max_fixups = if max_fixups == 0 {
            DEFAULT_MAX_FIXUPS
        } else {
            max_fixups
        };

        let (fixups_tx, fixups_rx) = bounded(max_fixups);
        let suspended = if is_deterministic {
            Some(Arc::new(Notify::new()))
        } else {
            None
        };

        let inner = Mutex::new(FixupProcessorInner {
            pending_fixups: HashSet::with_capacity(max_fixups),
            total_workers: 0,
            running_workers: 0,
            suspended,
            fixups_done: None,
            max_workers: 0,
            worker_manager_started: false,
        });

        let pending_fixups_len = AtomicUsize::new(0);
        let split_fixup_success_total = AtomicU64::new(0);
        let pending_fixups_metric_last = AtomicI64::new(0);
        let (pending_count_tx, _pending_count_rx) = tokio::sync::watch::channel(0usize);

        FixupProcessor {
            shutdown,
            index,
            seed,
            fixups_tx,
            fixups_rx,
            max_fixups,
            pending_fixups_len,
            split_fixup_success_total,
            pending_fixups_metric_last,
            inner,
            worker_notify: Notify::new(),
            pending_count_tx,
        }
    }

    /// Spawns background worker tasks to process fixups.
    ///
    /// This is intentionally decoupled from `add_split`/`add_merge` so that
    /// enqueueing fixups does not spawn tasks on hot paths.
    pub(crate) async fn start_workers(
        self: &Arc<Self>,
        max_workers: usize,
        close_rx: tokio::sync::watch::Receiver<()>,
    ) {
        let should_start_manager = {
            let mut inner = self.inner.lock().await;
            inner.max_workers = max_workers;
            if max_workers == 0 || inner.worker_manager_started {
                false
            } else {
                inner.worker_manager_started = true;
                true
            }
        };
        if should_start_manager {
            let fp = self.clone();
            tokio::spawn(async move {
                fp.run_worker_manager(close_rx).await;
            });
        }

        // Always nudge the manager: this allows (a) starting with pending work
        // and (b) increasing `max_workers` later.
        self.worker_notify.notify_one();
    }

    async fn run_worker_manager(self: Arc<Self>, mut close_rx: tokio::sync::watch::Receiver<()>) {
        let (exit_tx, mut exit_rx) = tokio::sync::mpsc::unbounded_channel::<WorkerExit>();

        // Ensure we spawn workers if work was queued before the manager started.
        self.maybe_spawn_workers(exit_tx.clone(), close_rx.clone())
            .await;

        loop {
            tokio::select! {
                _ = self.worker_notify.notified() => {
                    self.maybe_spawn_workers(exit_tx.clone(), close_rx.clone()).await;
                }
                exit = exit_rx.recv() => {
                    let Some(exit) = exit else {
                        break;
                    };
                    self.handle_worker_exit(exit).await;
                    self.maybe_spawn_workers(exit_tx.clone(), close_rx.clone()).await;
                }
                _ = self.shutdown.cancelled() => {
                    break;
                }
                _ = close_rx.changed() => {
                    break;
                }
            }
        }
    }

    async fn maybe_spawn_workers(
        self: &Arc<Self>,
        exit_tx: tokio::sync::mpsc::UnboundedSender<WorkerExit>,
        close_rx: tokio::sync::watch::Receiver<()>,
    ) {
        let to_spawn = {
            let inner = self.inner.lock().await;
            let pending_work = self.fixups_rx.len() + inner.running_workers;
            let desired = pending_work.min(inner.max_workers);
            desired.saturating_sub(inner.total_workers)
        };
        if to_spawn == 0 {
            return;
        }

        // Update `total_workers` up front so concurrent notifications don't
        // over-spawn.
        {
            let mut inner = self.inner.lock().await;
            inner.total_workers += to_spawn;
            if to_spawn > 0 {
                crate::metrics::SPFRESH_FIXUP_QUEUE_TOTAL_WORKERS
                    .add(to_spawn.min(i64::MAX as usize) as i64);
            }
        }

        for _ in 0..to_spawn {
            let fp = self.clone();
            let close_rx = close_rx.clone();
            let exit_tx = exit_tx.clone();

            let handle = tokio::spawn(async move {
                let mut worker = match FixupWorker::new(fp) {
                    Some(worker) => worker,
                    None => return,
                };
                worker.start(close_rx).await;
            });

            tokio::spawn(async move {
                let join_result = handle.await;
                let _ = exit_tx.send(WorkerExit { join_result });
            });
        }
    }

    async fn handle_worker_exit(&self, exit: WorkerExit) {
        if let Err(join_err) = &exit.join_result {
            if join_err.is_panic() {
                error!("fixup worker panicked");
            } else if join_err.is_cancelled() {
                warn!("fixup worker cancelled");
            } else {
                warn!("fixup worker join error"; "err" => format!("{join_err:?}"));
            }
        }

        let mut inner = self.inner.lock().await;
        if inner.total_workers == 0 {
            error!("FixupProcessor total_workers underflow on worker exit");
        } else {
            inner.total_workers -= 1;
            crate::metrics::SPFRESH_FIXUP_QUEUE_TOTAL_WORKERS.dec();
        }
    }

    /// Returns a snapshot of queue/workers state for observability.
    pub async fn queue_state(&self) -> FixupQueueState {
        let inner = self.inner.lock().await;
        self.queue_state_locked(&inner)
    }

    /// Returns the number of pending fixups (queued or in-progress).
    /// This is a non-blocking, non-async method suitable for quick checks.
    pub fn pending_count(&self) -> usize {
        self.pending_fixups_len.load(Ordering::Relaxed)
    }

    /// Waits until the pending fixup count drops to `threshold` or below.
    pub async fn wait_pending_count_at_most(
        &self,
        threshold: usize,
        mut close_rx: tokio::sync::watch::Receiver<()>,
    ) {
        let mut pending_count_rx = self.pending_count_tx.subscribe();
        loop {
            if *pending_count_rx.borrow() <= threshold {
                return;
            }

            tokio::select! {
                _ = pending_count_rx.changed() => {}
                _ = self.shutdown.cancelled() => return,
                _ = close_rx.changed() => return,
            }
        }
    }

    pub(crate) fn split_fixup_success_count(&self) -> u64 {
        self.split_fixup_success_total.load(Ordering::Relaxed)
    }

    pub(crate) fn record_successful_split_fixup(&self) {
        self.split_fixup_success_total
            .fetch_add(1, Ordering::Relaxed);
        crate::metrics::SPFRESH_SPLIT_FIXUP_SUCCESS_TOTAL.inc();
    }

    fn queue_state_locked(&self, inner: &FixupProcessorInner) -> FixupQueueState {
        FixupQueueState {
            max_fixups: self.max_fixups,
            pending_fixups: inner.pending_fixups.len(),
            queued_fixups: self.fixups_rx.len(),
            running_workers: inner.running_workers,
            total_workers: inner.total_workers,
        }
    }

    fn record_overflow_locked(&self, inner: &FixupProcessorInner, reason: &'static str) {
        let state = self.queue_state_locked(inner);
        warn!(
            "reached limit of unprocessed fixups";
            "reason" => reason,
            "max_fixups" => state.max_fixups,
            "pending_fixups" => state.pending_fixups,
            "queued_fixups" => state.queued_fixups,
            "running_workers" => state.running_workers,
            "total_workers" => state.total_workers,
        );
        crate::metrics::SPFRESH_FIXUP_ENQUEUE_OVERFLOW_TOTAL.inc();
        crate::metrics::SPFRESH_FIXUP_DROPPED_TOTAL
            .with_label_values(&[reason])
            .inc();
    }

    #[inline]
    fn update_pending_fixups_metric(&self, pending_len: usize) {
        let pending_len = pending_len.min(i64::MAX as usize) as i64;
        let prev = self
            .pending_fixups_metric_last
            .swap(pending_len, Ordering::Relaxed);
        let delta = pending_len - prev;
        if delta != 0 {
            crate::metrics::SPFRESH_FIXUP_PENDING.add(delta);
        }
    }

    /// `add_split` enqueues a split fixup.
    pub async fn add_split(
        &self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        single_step: bool,
    ) {
        self.add_fixup(Fixup {
            typ: FixupType::Split,
            partition_key,
            parent_partition_key,
            cached_key: None,
            single_step,
        })
        .await;
    }

    /// `add_merge` enqueues a merge fixup.
    pub async fn add_merge(
        &self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        single_step: bool,
    ) {
        self.add_fixup(Fixup {
            typ: FixupType::Merge,
            partition_key,
            parent_partition_key,
            cached_key: None,
            single_step,
        })
        .await;
    }

    /// `process` waits until all pending fixups have been processed.
    pub async fn process(&self, mut close_rx: tokio::sync::watch::Receiver<()>) {
        loop {
            let fixups_done = {
                let mut inner = self.inner.lock().await;
                if inner.pending_fixups.is_empty() {
                    return;
                }
                let fixups_done = inner
                    .fixups_done
                    .get_or_insert_with(|| Arc::new(Notify::new()))
                    .clone();

                if let Some(s) = inner.suspended.clone() {
                    s.notify_waiters();
                    inner.suspended = Some(Arc::new(Notify::new()));
                };
                fixups_done
            };

            tokio::select! {
                _ = fixups_done.notified() => {},
                _ = self.shutdown.cancelled() => return,
                _ = close_rx.changed() => return,
            }
        }
    }

    /// `discard` pops all unprocessed fixups from the queue.
    pub async fn discard(&self) {
        let pending_len = {
            let mut inner = self.inner.lock().await;
            self.discard_fixups_locked(&mut inner);
            if inner.pending_fixups.is_empty() {
                if let Some(done) = inner.fixups_done.take() {
                    done.notify_waiters();
                }
            }
            inner.pending_fixups.len()
        };
        self.update_pending_fixups_metric(pending_len);
        let _ = self.pending_count_tx.send(pending_len);

        self.worker_notify.notify_one();
    }

    /// Enqueues a fixup for background processing,
    /// deduplicating by `(type, partition_key)`.
    async fn add_fixup(&self, mut fixup: Fixup) {
        // Only enqueue fixups when the index still exists.
        if self.index.upgrade().is_none() {
            return;
        }

        let pending_len = {
            let mut inner = self.inner.lock().await;

            // Check whether fixup limit has been reached.
            // It's okay to drop new fixups when we are overloaded.
            if inner.pending_fixups.len() >= self.max_fixups {
                self.record_overflow_locked(&inner, "pending_limit");
                return;
            }

            let key = FixupKey::new(fixup.typ, fixup.partition_key);
            if inner.pending_fixups.contains(&key) {
                return;
            }
            fixup.cached_key = Some(key.clone());
            inner.pending_fixups.insert(key.clone());
            self.pending_fixups_len
                .store(inner.pending_fixups.len(), Ordering::Relaxed);

            if let Err(err) = self.fixups_tx.try_send(fixup) {
                match err {
                    async_channel::TrySendError::Full(_) => {
                        self.record_overflow_locked(&inner, "channel_full");
                    }
                    async_channel::TrySendError::Closed(_) => {
                        // This should not happen if workers are running.
                        let state = self.queue_state_locked(&inner);
                        error!(
                            "failed to send fixup to channel";
                            "max_fixups" => state.max_fixups,
                            "pending_fixups" => state.pending_fixups,
                            "queued_fixups" => state.queued_fixups,
                            "running_workers" => state.running_workers,
                            "total_workers" => state.total_workers,
                        );
                        crate::metrics::SPFRESH_FIXUP_DROPPED_TOTAL
                            .with_label_values(&["channel_closed"])
                            .inc();
                    }
                }
                inner.pending_fixups.remove(&key);
                let pending_len = inner.pending_fixups.len();
                self.pending_fixups_len
                    .store(pending_len, Ordering::Relaxed);
                let _ = self.pending_count_tx.send(pending_len);
                return;
            }

            crate::metrics::SPFRESH_FIXUP_QUEUE_QUEUED_FIXUPS.inc();

            inner.pending_fixups.len()
        };

        self.update_pending_fixups_metric(pending_len);
        let _ = self.pending_count_tx.send(pending_len);

        self.worker_notify.notify_one();
    }

    /// Fetches the next pending fixup for a background worker.
    ///
    /// Blocks until a fixup is available, the processor is suspended/shut down,
    /// or the underlying channel is closed.
    pub async fn next_fixup(&self) -> Option<Fixup> {
        loop {
            // First, check if shutdown has been cancelled. If so, exit immediately.
            if self.shutdown.is_cancelled() {
                return None;
            }

            let (suspended_notify, fixups_done_notify) = {
                let inner = self.inner.lock().await;
                (inner.suspended.clone(), inner.fixups_done.clone())
            };

            // If suspended and not waiting for fixups_done, wait on suspended_notify
            if let Some(s) = suspended_notify {
                if fixups_done_notify.is_none() {
                    tokio::select! {
                        _ = s.notified() => {}, // Suspended notification received, continue to try and get fixup
                        _ = self.shutdown.cancelled() => return None, // Shutdown while suspended
                    }
                }
            }

            // Now, try to receive a fixup.
            match fixups_done_notify {
                Some(done) => {
                    tokio::select! {
                        fixup_result = self.fixups_rx.recv() => {
                                match fixup_result {
                                    Ok(fixup) => {
                                        let mut inner = self.inner.lock().await;
                                        inner.running_workers += 1;
                                        crate::metrics::SPFRESH_FIXUP_QUEUE_QUEUED_FIXUPS.dec();
                                        crate::metrics::SPFRESH_FIXUP_QUEUE_RUNNING_WORKERS.inc();
                                        return Some(fixup);
                                    },
                                    Err(_) => {
                                        return None;
                                    }
                            }
                        }
                        _ = done.notified() => {
                            // Other routines have processed the fixups, so jump back to top of loop to suspend again.
                            continue;
                        }
                        _ = self.shutdown.cancelled() => return None,
                    }
                }
                None => {
                    tokio::select! {
                        fixup_result = self.fixups_rx.recv() => {
                                match fixup_result {
                                    Ok(fixup) => {
                                        let mut inner = self.inner.lock().await;
                                        inner.running_workers += 1;
                                        crate::metrics::SPFRESH_FIXUP_QUEUE_QUEUED_FIXUPS.dec();
                                        crate::metrics::SPFRESH_FIXUP_QUEUE_RUNNING_WORKERS.inc();
                                        return Some(fixup);
                                    },
                                    Err(_) => {
                                        return None;
                                    }
                            }
                        }
                        _ = self.shutdown.cancelled() => return None,
                    }
                }
            }
        }
    }

    /// Marks `to_remove` as completed and updates internal accounting.
    pub async fn remove_fixup(&self, to_remove: Fixup) {
        let pending_len = {
            let mut inner = self.inner.lock().await;
            if let Some(key) = &to_remove.cached_key {
                inner.pending_fixups.remove(key);
            }
            self.pending_fixups_len
                .store(inner.pending_fixups.len(), Ordering::Relaxed);

            if inner.running_workers == 0 {
                error!(
                    "FixupProcessor running_workers underflow on remove_fixup: {:?}",
                    to_remove
                );
            } else {
                inner.running_workers -= 1;
                crate::metrics::SPFRESH_FIXUP_QUEUE_RUNNING_WORKERS.dec();
            }

            if inner.pending_fixups.is_empty() {
                if let Some(done) = inner.fixups_done.take() {
                    done.notify_waiters();
                }
            }

            inner.pending_fixups.len()
        };
        self.update_pending_fixups_metric(pending_len);
        let _ = self.pending_count_tx.send(pending_len);
    }

    /// Removes a fixup from the pending set without completing it.
    ///
    /// This is best-effort cleanup for cases where a worker panics after taking
    /// a fixup from the queue. The fixup itself is dropped, but internal
    /// accounting must be updated to avoid permanently blocking `process()` and
    /// deduplicating future fixups for the same key.
    pub(crate) async fn abandon_fixup(&self, key: FixupKey) {
        let pending_len = {
            let mut inner = self.inner.lock().await;
            inner.pending_fixups.remove(&key);
            self.pending_fixups_len
                .store(inner.pending_fixups.len(), Ordering::Relaxed);

            if inner.running_workers == 0 {
                error!(
                    "FixupProcessor running_workers underflow on abandon_fixup";
                    "fixup_key" => format!("{:?}", key),
                );
            } else {
                inner.running_workers -= 1;
                crate::metrics::SPFRESH_FIXUP_QUEUE_RUNNING_WORKERS.dec();
            }

            if inner.pending_fixups.is_empty() {
                if let Some(done) = inner.fixups_done.take() {
                    done.notify_waiters();
                }
            }

            inner.pending_fixups.len()
        };
        self.update_pending_fixups_metric(pending_len);
        let _ = self.pending_count_tx.send(pending_len);
    }

    /// Drains any queued fixups from the channel and removes them from
    /// `pending_fixups`.
    fn discard_fixups_locked(&self, inner: &mut FixupProcessorInner) {
        let mut drained = 0usize;
        while let Ok(fixup) = self.fixups_rx.try_recv() {
            drained += 1;
            if let Some(key) = fixup.cached_key {
                inner.pending_fixups.remove(&key);
            }
        }
        self.pending_fixups_len
            .store(inner.pending_fixups.len(), Ordering::Relaxed);
        if drained > 0 {
            crate::metrics::SPFRESH_FIXUP_QUEUE_QUEUED_FIXUPS
                .sub(drained.min(i64::MAX as usize) as i64);
        }
    }
}

impl Drop for FixupProcessor {
    fn drop(&mut self) {
        let last = self.pending_fixups_metric_last.swap(0, Ordering::Relaxed);
        if last != 0 {
            crate::metrics::SPFRESH_FIXUP_PENDING.add(-last);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicI32, Ordering},
        time::Duration,
    };

    use tokio::time::{sleep, timeout};

    use super::*;
    use crate::{
        DistanceMetric, index::IndexOptions, kvstore::KvStore,
        test_util::new_mock_store as new_shared_mock_store,
    };

    const SEED: u64 = 42;

    async fn new_mock_store() -> KvStore {
        new_shared_mock_store(1).await
    }

    async fn new_test_index() -> Arc<Index> {
        let store = Arc::new(new_mock_store().await);
        Index::new(
            store,
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 0),
            1,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_process_shutdown_aborts_process() {
        let index = new_test_index().await;
        let (_tx, rx) = tokio::sync::watch::channel(());

        // `process` blocks when there are pending fixups and returns promptly when
        // shutdown is cancelled.
        let shutdown = CancellationToken::new();
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        fp.add_split(1, 2, false).await;
        let fp_clone = fp.clone();
        let rx_clone = rx.clone();
        let mut process_task = tokio::spawn(async move {
            fp_clone.process(rx_clone).await;
        });

        tokio::select! {
            _ = &mut process_task => panic!("process returned early without shutdown"),
            _ = sleep(Duration::from_millis(50)) => {}
        }

        shutdown.cancel();
        timeout(Duration::from_secs(1), &mut process_task)
            .await
            .expect("process should return on shutdown")
            .unwrap();

        // `next_fixup` blocks when the queue is empty and returns `None` when
        // shutdown is cancelled.
        let shutdown = CancellationToken::new();
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));
        let fp_clone = fp.clone();
        let mut next_fixup_task = tokio::spawn(async move { fp_clone.next_fixup().await });

        tokio::select! {
            _ = &mut next_fixup_task => panic!("next_fixup returned early without shutdown"),
            _ = sleep(Duration::from_millis(50)) => {}
        }

        shutdown.cancel();
        let next = timeout(Duration::from_secs(1), &mut next_fixup_task)
            .await
            .expect("next_fixup should return on shutdown")
            .unwrap();
        assert!(next.is_none());
    }

    #[tokio::test]
    async fn test_process_waits_for_completion() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        let (_tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false).await;

        let fp_clone = fp.clone();
        let rx = rx.clone();
        let process_task = tokio::spawn(async move {
            // This will block until the fixup is processed.
            fp_clone.process(rx).await;
        });

        // Small delay to allow the process task to run and wait.
        sleep(Duration::from_millis(10)).await;

        // Process the enqueued fixup.
        let next = fp.next_fixup().await.unwrap();
        assert_eq!(fp.inner.lock().await.running_workers, 1);
        fp.remove_fixup(next).await;
        assert_eq!(fp.inner.lock().await.running_workers, 0);

        // The process task should now complete.
        let _ = timeout(Duration::from_secs(1), process_task).await.unwrap();
    }

    #[tokio::test]
    async fn test_abandon_fixup_unblocks_process() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            false, // avoid deterministic suspension in this unit test
            index.options.max_fixups,
        ));

        let (_tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false).await;

        let fp_clone = fp.clone();
        let rx = rx.clone();
        let process_task = tokio::spawn(async move {
            fp_clone.process(rx).await;
        });

        // Small delay to allow the process task to run and wait.
        sleep(Duration::from_millis(10)).await;

        let fixup = fp.next_fixup().await.unwrap();
        assert_eq!(fp.inner.lock().await.running_workers, 1);
        let key = fixup.cached_key.clone().expect("expected cached_key");

        fp.abandon_fixup(key).await;

        assert_eq!(fp.inner.lock().await.running_workers, 0);
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 0);
        assert_eq!(fp.pending_count(), 0);

        let _ = timeout(Duration::from_secs(1), process_task).await.unwrap();
    }

    #[tokio::test]
    async fn test_discard_unblocks_process() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        let (_tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 1);

        let fp_clone = fp.clone();
        let process_task = tokio::spawn(async move {
            fp_clone.process(rx).await;
        });

        // Give the process task a moment to observe the pending fixup and block.
        sleep(Duration::from_millis(10)).await;
        assert!(
            !process_task.is_finished(),
            "process should block when fixups are pending"
        );

        fp.discard().await;
        let _ = timeout(Duration::from_secs(1), process_task).await.unwrap();

        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 0);
        assert_eq!(fp.fixups_rx.len(), 0);
    }

    #[tokio::test]
    async fn test_remove_fixup_does_not_underflow_running_workers() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        let (_tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false).await;

        // In deterministic mode, `process` wakes suspended workers.
        let fp_clone = fp.clone();
        let rx_clone = rx.clone();
        let process_task = tokio::spawn(async move {
            fp_clone.process(rx_clone).await;
        });

        sleep(Duration::from_millis(10)).await;

        let fixup = fp.next_fixup().await.unwrap();
        fp.remove_fixup(fixup.clone()).await;
        assert_eq!(fp.inner.lock().await.running_workers, 0);

        // A second removal should not underflow in debug builds (and should not
        // wrap in release builds).
        fp.remove_fixup(fixup).await;
        assert_eq!(fp.inner.lock().await.running_workers, 0);

        let _ = timeout(Duration::from_secs(1), process_task).await.unwrap();
    }

    #[tokio::test]
    async fn test_add_fixup_deduplication_and_limit() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let max_fixups = index.options.max_fixups;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        // Add a fixup
        fp.add_split(1, 10, false).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 1);
        assert_eq!(fp.fixups_rx.len(), 1);

        // Add a duplicate fixup, should not increase count
        fp.add_split(1, 10, false).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 1);
        assert_eq!(fp.fixups_rx.len(), 1);

        // Add a different fixup
        fp.add_merge(1, 20, false).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 2);
        assert_eq!(fp.fixups_rx.len(), 2);

        // Fill up to max_fixups.
        for i in 0..(max_fixups - 2) {
            fp.add_split(1, 100 + i as u64, false).await;
        }
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), max_fixups);
        assert_eq!(fp.fixups_rx.len(), max_fixups);

        // Try to add one more, should be warned and not added
        fp.add_split(1, 999, false).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), max_fixups);
        assert_eq!(fp.fixups_rx.len(), max_fixups);

        let state = fp.queue_state().await;
        assert_eq!(state.max_fixups, max_fixups);
        assert_eq!(state.pending_fixups, max_fixups);
        assert_eq!(state.queued_fixups, max_fixups);

        // Verify next_fixup retrieves them and remove_fixup clears them
        let counter = Arc::new(AtomicI32::new(0));

        for i in 0..max_fixups {
            let fp_clone = fp.clone();
            let counter_clone = counter.clone();
            let task = tokio::spawn(async move {
                fp_clone
                    .inner
                    .lock()
                    .await
                    .suspended
                    .as_ref()
                    .unwrap()
                    .notify_one();
                counter_clone.fetch_add(1, Ordering::SeqCst);
            });
            // Small delay to allow background tasks to run.
            sleep(Duration::from_millis(1)).await;
            assert_eq!(counter.load(Ordering::SeqCst), i as i32 + 1);
            let fixup = fp.next_fixup().await.unwrap();
            fp.remove_fixup(fixup).await;
            task.await.unwrap();
        }
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 0);
        assert_eq!(fp.fixups_rx.len(), 0);
    }

    #[tokio::test]
    async fn test_discard_fixups() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        fp.add_split(1, 1, false).await;
        fp.add_merge(1, 2, false).await;
        fp.add_split(1, 3, false).await;

        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 3);
        assert_eq!(fp.fixups_rx.len(), 3);

        fp.discard().await;

        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 0);
        assert_eq!(fp.fixups_rx.len(), 0);

        // Ensure no new workers were started if there were no workers running before
        // discard
        let inner = fp.inner.lock().await;
        assert_eq!(inner.running_workers, 0);
        assert_eq!(inner.total_workers, 0);
    }

    #[tokio::test]
    async fn test_wait_pending_count_at_most_unblocks_when_fixup_completes() {
        let shutdown = CancellationToken::new();
        let store = Arc::new(new_mock_store().await);
        let index = Index::new(
            store,
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(false, 0),
            1,
        )
        .await
        .unwrap();
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        let (_tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false).await;

        let remover = tokio::spawn({
            let fp = fp.clone();
            async move {
                let fixup = timeout(Duration::from_millis(50), fp.next_fixup())
                    .await
                    .unwrap()
                    .unwrap();
                fp.remove_fixup(fixup).await;
            }
        });

        timeout(
            Duration::from_millis(50),
            fp.wait_pending_count_at_most(0, rx),
        )
        .await
        .unwrap();
        remover.await.unwrap();
    }

    #[tokio::test]
    async fn test_cancel_context_aborts_processing() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = Arc::new(FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
            index.options.max_fixups,
        ));

        let (tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false).await;

        drop(tx);
        fp.process(rx).await;

        // First call to next_fixup should return the fixup.
        let next = fp.next_fixup().await;
        assert!(next.is_some());
        assert_eq!(next.unwrap().typ, FixupType::Split);

        let counter = Arc::new(AtomicI32::new(0));

        // Next call should block until we call the shutdown.
        let counter_clone = counter.clone();
        tokio::spawn(async move {
            let next = fp.next_fixup().await;
            assert_eq!(counter_clone.load(Ordering::SeqCst), 1);
            assert!(next.is_none());
        });
        shutdown.cancel();
        counter.fetch_add(1, Ordering::SeqCst);
    }
}
