// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashSet,
    sync::{Arc, OnceLock, Weak},
};

use async_channel::bounded;
use slog_global::{error, warn};
use tokio::sync::{Mutex, Notify};
use tokio_util::sync::CancellationToken;

use crate::{fixup::worker::FixupWorker, index::Index, partition_meta::PartitionKey};

const MAX_FIXUPS: usize = 200;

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
#[derive(Clone)]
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
    /// `on_successful_split` is called when a partition is split without error.
    pub(crate) on_successful_split: OnceLock<Arc<dyn Fn() + Send + Sync>>,
    /// `on_pending_splits_merges` is called when a split or merge fixup is
    /// added or removed to/from the queue.
    pub(crate) on_pending_splits_merges: OnceLock<Arc<dyn Fn(usize) + Send + Sync>>,

    // These fields can be accessed on any task.
    /// `fixups_tx` is an ordered list of fixups to process.
    fixups_tx: async_channel::Sender<Fixup>,
    /// `fixups_rx` is used by workers to receive fixups.
    fixups_rx: async_channel::Receiver<Fixup>,

    /// `inner` contains fields that must be protected by a mutex.
    inner: Arc<Mutex<FixupProcessorInner>>,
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
}

impl FixupProcessor {
    /// `new` initializes the fixup processor.
    pub fn new(
        shutdown: CancellationToken,
        index: Weak<Index>,
        seed: u64,
        is_deterministic: bool,
    ) -> Self {
        let (fixups_tx, fixups_rx) = bounded(MAX_FIXUPS);
        let suspended = if is_deterministic {
            Some(Arc::new(Notify::new()))
        } else {
            None
        };

        let inner = Arc::new(Mutex::new(FixupProcessorInner {
            pending_fixups: HashSet::with_capacity(MAX_FIXUPS),
            total_workers: 0,
            running_workers: 0,
            suspended,
            fixups_done: None,
        }));

        FixupProcessor {
            shutdown,
            index,
            seed,
            on_successful_split: OnceLock::new(),
            on_pending_splits_merges: OnceLock::new(),
            fixups_tx,
            fixups_rx,
            inner,
        }
    }

    /// `on_successful_split` sets a callback function that's invoked when a
    /// partition is split without error.
    pub fn on_successful_split(&self, f: impl Fn() + Send + Sync + 'static) {
        let _ = self.on_successful_split.set(Arc::new(f));
    }

    /// `on_pending_splits_merges` sets a callback function that's invoked when
    /// a split or merge fixup is added or removed from the queue.
    pub fn on_pending_splits_merges(&self, f: impl Fn(usize) + Send + Sync + 'static) {
        let _ = self.on_pending_splits_merges.set(Arc::new(f));
    }

    /// `add_split` enqueues a split fixup.
    pub async fn add_split(
        &self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        single_step: bool,
        close_rx: tokio::sync::watch::Receiver<()>,
    ) {
        self.add_fixup(
            Fixup {
                typ: FixupType::Split,
                partition_key,
                parent_partition_key,
                cached_key: None,
                single_step,
            },
            close_rx,
        )
        .await;
    }

    /// `add_merge` enqueues a merge fixup.
    pub async fn add_merge(
        &self,
        parent_partition_key: PartitionKey,
        partition_key: PartitionKey,
        single_step: bool,
        close_rx: tokio::sync::watch::Receiver<()>,
    ) {
        self.add_fixup(
            Fixup {
                typ: FixupType::Merge,
                partition_key,
                parent_partition_key,
                cached_key: None,
                single_step,
            },
            close_rx,
        )
        .await;
    }

    /// `process` waits until all pending fixups have been processed.
    pub async fn process(&self, mut close_rx: tokio::sync::watch::Receiver<()>) {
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
            _ = self.shutdown.cancelled() => {},
            _ = close_rx.changed() => {},
        }
    }

    /// `discard` pops all unprocessed fixups from the queue.
    pub async fn discard(&self) {
        let mut inner = self.inner.lock().await;
        self.discard_fixups_locked(&mut inner);
    }

    /// Enqueues a fixup for background processing,
    /// deduplicating by `(type, partition_key)`.
    async fn add_fixup(&self, mut fixup: Fixup, close_rx: tokio::sync::watch::Receiver<()>) {
        let index = match self.index.upgrade() {
            Some(index) => index,
            None => return,
        };

        let mut inner = self.inner.lock().await;

        // Check whether fixup limit has been reached.
        // It's okay to drop new fixups when we are overloaded.
        if inner.pending_fixups.len() >= MAX_FIXUPS {
            warn!("reached limit of unprocessed fixups");
            return;
        }

        let key = FixupKey::new(fixup.typ, fixup.partition_key);
        if inner.pending_fixups.contains(&key) {
            return;
        }
        fixup.cached_key = Some(key.clone());
        inner.pending_fixups.insert(key.clone());

        if let Err(err) = self.fixups_tx.try_send(fixup) {
            match err {
                async_channel::TrySendError::Full(_) => {
                    warn!("reached limit of unprocessed fixups");
                }
                async_channel::TrySendError::Closed(_) => {
                    // This should not happen if workers are running.
                    error!("failed to send fixup to channel");
                }
            }
            inner.pending_fixups.remove(&key);
            return;
        }

        if let Some(cb) = self.on_pending_splits_merges.get() {
            cb(inner.pending_fixups.len());
        }

        if inner.running_workers < inner.total_workers {
            return;
        }
        let max_workers = index.options.max_workers;
        if inner.total_workers >= max_workers {
            return;
        }

        inner.total_workers += 1;

        let fp = Arc::new(self.clone());
        tokio::spawn(async move {
            let mut worker = FixupWorker::new(fp);
            worker.start(close_rx).await;
        });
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
        let mut inner = self.inner.lock().await;
        if let Some(key) = &to_remove.cached_key {
            inner.pending_fixups.remove(key);
        }

        inner.running_workers -= 1;
        if let Some(cb) = &self.on_pending_splits_merges.get() {
            cb(inner.pending_fixups.len());
        }

        if to_remove.single_step {
            self.discard_fixups_locked(&mut inner);
        }

        if inner.pending_fixups.is_empty() {
            if let Some(done) = inner.fixups_done.take() {
                done.notify_waiters();
            }
        }
    }

    /// Drains any queued fixups from the channel and removes them from
    /// `pending_fixups`.
    fn discard_fixups_locked(&self, inner: &mut FixupProcessorInner) {
        while let Ok(fixup) = self.fixups_rx.try_recv() {
            if let Some(key) = fixup.cached_key {
                inner.pending_fixups.remove(&key);
            }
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
        DistanceMetric, index::IndexOptions, kv_client_mock::MockKvTxnClient, kvstore::KvStore,
        store::Store,
    };

    const SEED: u64 = 42;

    async fn new_mock_store() -> KvStore {
        let mock_client = MockKvTxnClient::new();
        KvStore::new(Box::new(mock_client), 1, 1, 1, 1)
            .await
            .unwrap()
    }

    async fn new_test_index() -> Arc<Index> {
        let store: Arc<dyn Store> = Arc::new(new_mock_store().await);
        Index::new(
            store,
            1,
            DistanceMetric::L2Squared,
            0,
            IndexOptions::new_deterministic(true, 0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_process_shutdown_aborts_process() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let mut fp = FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
        );
        let (_tx, rx) = tokio::sync::watch::channel(());

        // `process` should immediately return when there are no fixups.
        fp.process(rx.clone()).await;

        // Add fixup and ensure that canceling the shutdown token will
        // abort fixup processing.
        fp.add_split(1, 2, false, rx.clone()).await;
        shutdown.cancel();
        fp.process(rx).await;

        fp.shutdown = CancellationToken::new(); // Reset shutdown for next test
        // First call to next_fixup should return the fixup.
        let next = fp.next_fixup().await;
        assert!(next.is_some());
        assert_eq!(next.unwrap().typ, FixupType::Split);

        // Next call should block until we call the shutdown.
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

    #[tokio::test]
    async fn test_process_waits_for_completion() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
        );

        let (_tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false, rx.clone()).await;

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
    async fn test_add_fixup_deduplication_and_limit() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
        );
        let (_tx, rx) = tokio::sync::watch::channel(());

        // Add a fixup
        fp.add_split(1, 10, false, rx.clone()).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 1);
        assert_eq!(fp.fixups_rx.len(), 1);

        // Add a duplicate fixup, should not increase count
        fp.add_split(1, 10, false, rx.clone()).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 1);
        assert_eq!(fp.fixups_rx.len(), 1);

        // Add a different fixup
        fp.add_merge(1, 20, false, rx.clone()).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), 2);
        assert_eq!(fp.fixups_rx.len(), 2);

        // Fill up to MAX_FIXUPS
        for i in 0..(MAX_FIXUPS - 2) {
            fp.add_split(1, 100 + i as u64, false, rx.clone()).await;
        }
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), MAX_FIXUPS);
        assert_eq!(fp.fixups_rx.len(), MAX_FIXUPS);

        // Try to add one more, should be warned and not added
        fp.add_split(1, 999, false, rx.clone()).await;
        assert_eq!(fp.inner.lock().await.pending_fixups.len(), MAX_FIXUPS);
        assert_eq!(fp.fixups_rx.len(), MAX_FIXUPS);

        // Verify next_fixup retrieves them and remove_fixup clears them
        let counter = Arc::new(AtomicI32::new(0));

        for i in 0..MAX_FIXUPS {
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
        let fp = FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
        );
        let (_tx, rx) = tokio::sync::watch::channel(());

        fp.add_split(1, 1, false, rx.clone()).await;
        fp.add_merge(1, 2, false, rx.clone()).await;
        fp.add_split(1, 3, false, rx.clone()).await;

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
    async fn test_cancel_context_aborts_processing() {
        let shutdown = CancellationToken::new();
        let index = new_test_index().await;
        let fp = FixupProcessor::new(
            shutdown.clone(),
            Arc::downgrade(&index),
            SEED,
            index.options.is_deterministic,
        );

        let (tx, rx) = tokio::sync::watch::channel(());
        fp.add_split(1, 2, false, rx.clone()).await;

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
