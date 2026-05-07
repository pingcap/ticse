// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Internal queue for async region-level resolve lock signals.

use std::{
    collections::VecDeque,
    error::Error as StdError,
    fmt::{self, Display, Formatter},
    time::{Duration, Instant},
};

use collections::HashMap;
use futures::{pin_mut, FutureExt};
use futures_timer::Delay;
use kvproto::{kvrpcpb::Context, metapb::RegionEpoch};
use tokio::sync::mpsc;
use txn_types::TimeStamp;

use crate::storage::txn::{
    commands::{ResolveLockReadPhase, TypedCommand},
    Error, ErrorInner,
};

pub const ASYNC_RESOLVE_LOCK_CHANNEL_CAPACITY: usize = 1024;
pub const ASYNC_RESOLVE_LOCK_DISPATCH_TIMEOUT: Duration = Duration::from_millis(5000);
pub const ASYNC_RESOLVE_LOCK_TICK_INTERVAL: Duration = Duration::from_millis(200);
pub const ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT: Duration = Duration::from_secs(1);
pub const ASYNC_RESOLVE_LOCK_BATCH_BUSY_WAIT: Duration = Duration::from_secs(5);
pub const ASYNC_RESOLVE_LOCK_MAX_PENDING_BATCHES: usize = 10000;
pub const ASYNC_RESOLVE_LOCK_MAX_TXNS_PER_BATCH: usize = 1024;
pub const ASYNC_RESOLVE_LOCK_INFLIGHT_CHECK_INTERVAL: Duration = Duration::from_secs(10);
pub const ASYNC_RESOLVE_LOCK_INFLIGHT_WARN_THRESHOLD: Duration = Duration::from_secs(60);
pub const ASYNC_RESOLVE_LOCK_MAX_INFLIGHT_BATCHES_PER_KEY: usize = 8;
pub const ASYNC_RESOLVE_LOCK_MAX_TOTAL_INFLIGHT_BATCHES: usize = 1024;
pub const ASYNC_RESOLVE_LOCK_PENDING_FULL_LOG_INTERVAL: Duration = Duration::from_secs(10);

pub type AsyncResolveLockReceiver = mpsc::Receiver<AsyncResolveLockTask>;

#[derive(Clone)]
pub struct AsyncResolveLockScheduler {
    tx: mpsc::Sender<AsyncResolveLockTask>,
}

impl AsyncResolveLockScheduler {
    pub fn new() -> (Self, AsyncResolveLockReceiver) {
        let (tx, rx) = mpsc::channel(ASYNC_RESOLVE_LOCK_CHANNEL_CAPACITY);
        (Self { tx }, rx)
    }

    pub async fn schedule(
        &self,
        task: AsyncResolveLockTask,
    ) -> Result<(), AsyncResolveLockScheduleError> {
        let region_id = task.region_id();
        let txn_count = task.txn_count();
        let reserve = self.tx.reserve().fuse();
        let timeout = Delay::new(ASYNC_RESOLVE_LOCK_DISPATCH_TIMEOUT).fuse();
        pin_mut!(reserve, timeout);
        futures::select! {
            permit = reserve => {
                match permit {
                    Ok(permit) => {
                        permit.send(task);
                        Ok(())
                    }
                    Err(_) => {
                        warn!(
                            "async resolve lock dispatch failed because scheduler queue is closed";
                            "region_id" => region_id,
                            "txn_count" => txn_count,
                        );
                        Err(AsyncResolveLockScheduleError::Closed)
                    }
                }
            },
            _ = timeout => {
                warn!(
                    "async resolve lock dispatch timed out";
                    "region_id" => region_id,
                    "txn_count" => txn_count,
                    "timeout_ms" => ASYNC_RESOLVE_LOCK_DISPATCH_TIMEOUT.as_millis(),
                );
                Err(AsyncResolveLockScheduleError::Timeout)
            }
        }
    }
}

#[derive(Debug)]
pub struct AsyncResolveLockTask {
    ctx: Context,
    txn_status: HashMap<TimeStamp, TimeStamp>,
}

impl AsyncResolveLockTask {
    /// Builds a task from an async region-level resolve signal.
    pub fn new(
        ctx: Context,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> Result<Self, AsyncResolveLockScheduleError> {
        if txn_status.is_empty() {
            return Err(AsyncResolveLockScheduleError::EmptyTxnStatus);
        }

        Ok(Self { ctx, txn_status })
    }

    /// Returns the target region id carried by the original request context.
    pub fn region_id(&self) -> u64 {
        self.ctx.get_region_id()
    }

    /// Returns the keyspace id carried by the original request context.
    pub fn keyspace_id(&self) -> u32 {
        self.ctx.get_keyspace_id()
    }

    /// Returns the target region epoch carried by the original request context.
    pub fn region_epoch(&self) -> &RegionEpoch {
        self.ctx.get_region_epoch()
    }

    /// Builds the queue key used to batch signals for the same keyspace,
    /// region, and epoch.
    pub fn batch_key(&self) -> AsyncResolveLockBatchKey {
        AsyncResolveLockBatchKey::from_context(&self.ctx)
    }

    /// Returns the number of txn final statuses carried by this signal.
    pub fn txn_count(&self) -> usize {
        self.txn_status.len()
    }

    /// Converts this task into the existing region-level resolve lock read
    /// phase.
    pub fn into_command(self) -> TypedCommand<()> {
        ResolveLockReadPhase::new(self.txn_status, None, self.ctx)
    }

    /// Splits the task so the queue can merge txn statuses while preserving the
    /// request context.
    fn into_parts(self) -> (Context, HashMap<TimeStamp, TimeStamp>) {
        (self.ctx, self.txn_status)
    }
}

/// Stable key for batching async resolve lock signals.
///
/// Region id alone is not enough because the same region id may be observed
/// with different epochs during split, merge, or membership changes.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct AsyncResolveLockBatchKey {
    keyspace_id: u32,
    region_id: u64,
    region_epoch_version: u64,
    region_epoch_conf_ver: u64,
}

impl AsyncResolveLockBatchKey {
    /// Extracts the batch key from the request context.
    fn from_context(ctx: &Context) -> Self {
        let epoch = ctx.get_region_epoch();
        Self {
            keyspace_id: ctx.get_keyspace_id(),
            region_id: ctx.get_region_id(),
            region_epoch_version: epoch.get_version(),
            region_epoch_conf_ver: epoch.get_conf_ver(),
        }
    }

    /// Returns the keyspace id part of the batch key.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the region id part of the batch key.
    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    /// Returns the region epoch version part of the batch key.
    pub fn region_epoch_version(&self) -> u64 {
        self.region_epoch_version
    }

    /// Returns the region epoch conf version part of the batch key.
    pub fn region_epoch_conf_ver(&self) -> u64 {
        self.region_epoch_conf_ver
    }
}

/// Pending async resolve batch for one keyspace, region, and epoch.
#[derive(Debug)]
pub struct AsyncResolveLockBatch {
    /// Context reused when the batch is eventually converted to
    /// `ResolveLockReadPhase`.
    ctx: Context,
    /// Merged txn final statuses. The key is lock ts and the value is commit
    /// ts, where 0 means rollback.
    txn_status: HashMap<TimeStamp, TimeStamp>,
    /// The time when the pending batch was first created. Merge operations do
    /// not refresh it.
    first_seen: Instant,
}

impl AsyncResolveLockBatch {
    /// Creates an empty pending batch with a fixed first-seen timestamp.
    fn new(ctx: Context, first_seen: Instant) -> Self {
        Self {
            ctx,
            txn_status: HashMap::default(),
            first_seen,
        }
    }

    /// Rebuilds the queue key from the batch context.
    pub fn key(&self) -> AsyncResolveLockBatchKey {
        AsyncResolveLockBatchKey::from_context(&self.ctx)
    }

    /// Returns the target region id of this batch.
    pub fn region_id(&self) -> u64 {
        self.ctx.get_region_id()
    }

    /// Returns the number of unique txn statuses currently merged into this
    /// batch.
    pub fn txn_count(&self) -> usize {
        self.txn_status.len()
    }

    /// Checks whether the batch has waited long enough to dispatch.
    ///
    /// A key with inflight work uses the busy wait threshold so small follow-up
    /// batches can be merged longer, while an idle key uses the shorter
    /// threshold.
    fn is_ready(&self, now: Instant, has_inflight: bool) -> bool {
        let wait = if has_inflight {
            ASYNC_RESOLVE_LOCK_BATCH_BUSY_WAIT
        } else {
            ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT
        };
        now.duration_since(self.first_seen) >= wait
    }

    /// Checks whether the batch is large enough to dispatch immediately.
    ///
    /// This is a dispatch trigger only. `merge_txn_status` does not enforce
    /// this limit so that a large signal can be accepted and dispatched as
    /// one batch.
    fn exceeds_dispatch_size(&self) -> bool {
        self.txn_count() > ASYNC_RESOLVE_LOCK_MAX_TXNS_PER_BATCH
    }

    /// Merges txn final statuses into this pending batch.
    ///
    /// Duplicate `start_ts -> commit_ts` pairs are ignored. Conflicting
    /// statuses for the same `start_ts` are logged and the existing status
    /// wins.
    fn merge_txn_status(
        &mut self,
        key: &AsyncResolveLockBatchKey,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> usize {
        let mut inserted = 0;
        for (start_ts, commit_ts) in txn_status {
            match self.txn_status.get(&start_ts) {
                Some(existing_commit_ts) if *existing_commit_ts == commit_ts => {}
                Some(existing_commit_ts) => {
                    warn!(
                        "async resolve lock signal has conflicting txn status";
                        "key" => ?key,
                        "start_ts" => ?start_ts,
                        "existing_status" => ?existing_commit_ts,
                        "incoming_status" => ?commit_ts,
                    );
                }
                None => {
                    self.txn_status.insert(start_ts, commit_ts);
                    inserted += 1;
                }
            }
        }
        inserted
    }

    /// Converts this pending batch into the existing region-level resolve lock
    /// read phase.
    pub fn into_command(self) -> TypedCommand<()> {
        ResolveLockReadPhase::new(self.txn_status, None, self.ctx)
    }
}

/// Completion token for one dispatched async resolve batch.
///
/// Multiple inflight batches can exist for the same batch key, so completion
/// must carry both the key and a unique id.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AsyncResolveLockInflightToken {
    /// Batch key shared by the dispatched batch and future completion callback.
    key: AsyncResolveLockBatchKey,
    /// Per-worker unique id used to remove exactly one inflight batch.
    id: u64,
}

/// Txn statuses of one dispatched async resolve batch.
#[derive(Debug)]
struct AsyncResolveLockInflightBatch {
    /// Id matched by `AsyncResolveLockInflightToken`.
    id: u64,
    /// Txn final statuses already being resolved by this inflight batch.
    txn_status: HashMap<TimeStamp, TimeStamp>,
    /// Time when the batch was dispatched to the transaction scheduler.
    dispatched_at: Instant,
}

/// Single-threaded in-memory queue owned by `run_async_resolve_lock_worker`.
///
/// The queue has three layers:
/// - `pending_by_key` stores at most one mergeable pending batch per key.
/// - `region_queue` keeps pending keys in insertion order for periodic
///   dispatch.
/// - `inflight_by_key` tracks dispatched batches so new duplicate txn statuses
///   can be filtered while still allowing multiple inflight batches for one
///   key.
#[derive(Default)]
pub struct AsyncResolveLockQueue {
    /// Pending merge state keyed by keyspace, region id, and region epoch.
    ///
    /// Each key has at most one pending batch. New signals for the same key
    /// merge into this batch until it becomes ready by time or size.
    pending_by_key: HashMap<AsyncResolveLockBatchKey, AsyncResolveLockBatch>,
    /// Insertion-order index of pending batch keys.
    ///
    /// A key appears at most once. When the pending batch is dispatched, the
    /// key is removed from this queue and from `pending_by_key` together.
    region_queue: VecDeque<AsyncResolveLockBatchKey>,
    /// Dispatched batches that have not completed yet, grouped by batch key.
    ///
    /// Multiple inflight batches are allowed for one key. This lets a large
    /// pending batch dispatch even if an older batch for the same region is
    /// still running, while still filtering duplicate or conflicting txn
    /// statuses.
    inflight_by_key: HashMap<AsyncResolveLockBatchKey, Vec<AsyncResolveLockInflightBatch>>,
    /// Number of unique txn statuses currently stored in all pending batches.
    ///
    /// This does not include txn statuses in inflight batches.
    pending_txn_count: usize,
    /// Monotonic id generator for inflight completion tokens.
    ///
    /// The id only needs to be unique within this worker process lifetime.
    next_inflight_id: u64,
    /// Last time the pending-full drop path emitted a warning.
    ///
    /// The queue can be full for a while, and every incoming signal would be
    /// dropped. This timestamp keeps that warning rate-limited.
    last_pending_full_log_at: Option<Instant>,
    /// Number of pending-full drops accumulated since the last emitted warning.
    pending_full_dropped_since_last_log: u64,
}

impl AsyncResolveLockQueue {
    /// Inserts one async resolve signal into the pending queue.
    ///
    /// Returns a batch when the pending batch exceeds the dispatch size
    /// threshold. Otherwise the signal is merged and dispatch is left to
    /// periodic ticks.
    pub fn insert(
        &mut self,
        task: AsyncResolveLockTask,
        now: Instant,
    ) -> Option<AsyncResolveLockBatch> {
        let key = task.batch_key();
        let (ctx, txn_status) = task.into_parts();
        let txn_status = self.filter_inflight_txn_status(&key, txn_status);
        if txn_status.is_empty() {
            return None;
        }

        if let Some(batch) = self.pending_by_key.get_mut(&key) {
            let inserted = batch.merge_txn_status(&key, txn_status);
            self.pending_txn_count += inserted;
        } else {
            if self.pending_by_key.len() >= ASYNC_RESOLVE_LOCK_MAX_PENDING_BATCHES {
                self.log_pending_full_drop(&key, now);
                return None;
            }
            let mut batch = AsyncResolveLockBatch::new(ctx, now);
            let inserted = batch.merge_txn_status(&key, txn_status);
            if inserted == 0 {
                return None;
            }
            self.pending_txn_count += inserted;
            self.pending_by_key.insert(key.clone(), batch);
            self.region_queue.push_back(key.clone());
        }

        if self
            .pending_by_key
            .get(&key)
            .map_or(false, AsyncResolveLockBatch::exceeds_dispatch_size)
        {
            return self.take_pending_batch(&key);
        }

        None
    }

    /// Pops one pending batch that is ready by size or by elapsed wait time.
    ///
    /// Idle keys use `ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT`. Keys with at least
    /// one inflight batch use `ASYNC_RESOLVE_LOCK_BATCH_BUSY_WAIT`.
    pub fn pop_ready_batch(&mut self, now: Instant) -> Option<AsyncResolveLockBatch> {
        let pos = self.region_queue.iter().position(|key| {
            let has_inflight = self.has_inflight(key);
            self.pending_by_key.get(key).map_or(false, |batch| {
                batch.exceeds_dispatch_size() || batch.is_ready(now, has_inflight)
            })
        })?;
        let key = self.region_queue.remove(pos).unwrap();
        self.remove_pending_batch(&key)
    }

    /// Marks a dispatched batch as inflight and returns its completion token.
    pub fn mark_inflight(
        &mut self,
        batch: &AsyncResolveLockBatch,
        dispatched_at: Instant,
    ) -> AsyncResolveLockInflightToken {
        let key = batch.key();
        let id = self.next_inflight_id;
        self.next_inflight_id = self.next_inflight_id.wrapping_add(1);
        self.inflight_by_key
            .entry(key.clone())
            .or_default()
            .push(AsyncResolveLockInflightBatch {
                id,
                txn_status: batch.txn_status.clone(),
                dispatched_at,
            });
        AsyncResolveLockInflightToken { key, id }
    }

    /// Removes one completed inflight batch identified by its completion token.
    pub fn complete_inflight(&mut self, token: &AsyncResolveLockInflightToken) {
        let Some(inflight_batches) = self.inflight_by_key.get_mut(&token.key) else {
            return;
        };
        inflight_batches.retain(|batch| batch.id != token.id);
        if inflight_batches.is_empty() {
            self.inflight_by_key.remove(&token.key);
        }
    }

    /// Returns the number of pending batch keys.
    pub fn pending_batch_count(&self) -> usize {
        self.pending_by_key.len()
    }

    /// Returns the number of unique txn statuses currently pending.
    pub fn pending_txn_count(&self) -> usize {
        self.pending_txn_count
    }

    /// Returns the number of dispatched batches that have not completed yet.
    pub fn inflight_batch_count(&self) -> usize {
        self.inflight_by_key.values().map(Vec::len).sum::<usize>()
    }

    /// Periodically logs suspicious inflight state.
    ///
    /// This does not mutate queue state. It only reports batches that have been
    /// running longer than `ASYNC_RESOLVE_LOCK_INFLIGHT_WARN_THRESHOLD`, keys
    /// that accumulated too many inflight batches, and excessive global
    /// inflight count.
    pub fn log_inflight_health(&self, now: Instant) {
        let total_inflight = self.inflight_batch_count();
        if total_inflight > ASYNC_RESOLVE_LOCK_MAX_TOTAL_INFLIGHT_BATCHES {
            warn!(
                "async resolve lock has too many inflight batches";
                "total_inflight_batches" => total_inflight,
                "max_total_inflight_batches" => ASYNC_RESOLVE_LOCK_MAX_TOTAL_INFLIGHT_BATCHES,
                "pending_batches" => self.pending_batch_count(),
                "pending_txns" => self.pending_txn_count(),
            );
        }

        for (key, batches) in &self.inflight_by_key {
            if batches.len() > ASYNC_RESOLVE_LOCK_MAX_INFLIGHT_BATCHES_PER_KEY {
                let total_txns = batches
                    .iter()
                    .map(|batch| batch.txn_status.len())
                    .sum::<usize>();
                let oldest_elapsed_ms = batches
                    .iter()
                    .map(|batch| now.saturating_duration_since(batch.dispatched_at))
                    .max()
                    .map_or(0, |duration| duration.as_millis());
                warn!(
                    "async resolve lock key has too many inflight batches";
                    "key" => ?key,
                    "inflight_batches" => batches.len(),
                    "max_inflight_batches_per_key" => ASYNC_RESOLVE_LOCK_MAX_INFLIGHT_BATCHES_PER_KEY,
                    "inflight_txns" => total_txns,
                    "oldest_elapsed_ms" => oldest_elapsed_ms,
                );
            }

            for batch in batches {
                let elapsed = now.saturating_duration_since(batch.dispatched_at);
                if elapsed >= ASYNC_RESOLVE_LOCK_INFLIGHT_WARN_THRESHOLD {
                    warn!(
                        "async resolve lock inflight batch has not completed for a long time";
                        "key" => ?key,
                        "inflight_id" => batch.id,
                        "txn_count" => batch.txn_status.len(),
                        "elapsed_ms" => elapsed.as_millis(),
                        "warn_threshold_ms" => ASYNC_RESOLVE_LOCK_INFLIGHT_WARN_THRESHOLD.as_millis(),
                    );
                }
            }
        }
    }

    /// Checks whether a key currently has at least one inflight batch.
    fn has_inflight(&self, key: &AsyncResolveLockBatchKey) -> bool {
        self.inflight_by_key
            .get(key)
            .is_some_and(|batches| !batches.is_empty())
    }

    /// Logs pending-full drops at a bounded frequency.
    ///
    /// When the queue is full, the drop path can be hit once per incoming
    /// signal. This helper emits at most one warning per
    /// `ASYNC_RESOLVE_LOCK_PENDING_FULL_LOG_INTERVAL` and includes the number
    /// of drops accumulated since the previous warning.
    fn log_pending_full_drop(&mut self, key: &AsyncResolveLockBatchKey, now: Instant) {
        self.pending_full_dropped_since_last_log =
            self.pending_full_dropped_since_last_log.saturating_add(1);
        let should_log = self.last_pending_full_log_at.map_or(true, |last_log_at| {
            now.saturating_duration_since(last_log_at)
                >= ASYNC_RESOLVE_LOCK_PENDING_FULL_LOG_INTERVAL
        });
        if !should_log {
            return;
        }

        warn!(
            "async resolve lock queue drops signal because it reaches max pending batches";
            "key" => ?key,
            "max_pending_batches" => ASYNC_RESOLVE_LOCK_MAX_PENDING_BATCHES,
            "pending_batches" => self.pending_batch_count(),
            "pending_txns" => self.pending_txn_count(),
            "dropped_signals_since_last_log" => self.pending_full_dropped_since_last_log,
        );
        self.last_pending_full_log_at = Some(now);
        self.pending_full_dropped_since_last_log = 0;
    }

    /// Drops txn statuses already covered by inflight batches of the same key.
    ///
    /// If the same `start_ts` is inflight with a different final status, the
    /// incoming status is treated as conflicting and is ignored.
    fn filter_inflight_txn_status(
        &self,
        key: &AsyncResolveLockBatchKey,
        txn_status: HashMap<TimeStamp, TimeStamp>,
    ) -> HashMap<TimeStamp, TimeStamp> {
        let Some(inflight_batches) = self.inflight_by_key.get(key) else {
            return txn_status;
        };

        txn_status
            .into_iter()
            .filter_map(|(start_ts, commit_ts)| {
                for inflight_batch in inflight_batches {
                    if let Some(existing_commit_ts) = inflight_batch.txn_status.get(&start_ts) {
                        if *existing_commit_ts != commit_ts {
                            warn!(
                                "async resolve lock signal conflicts with inflight txn status";
                                "key" => ?key,
                                "start_ts" => ?start_ts,
                                "inflight_status" => ?existing_commit_ts,
                                "incoming_status" => ?commit_ts,
                            );
                        }
                        return None;
                    }
                }
                Some((start_ts, commit_ts))
            })
            .collect()
    }

    /// Removes a pending batch immediately and drops its queued key.
    fn take_pending_batch(
        &mut self,
        key: &AsyncResolveLockBatchKey,
    ) -> Option<AsyncResolveLockBatch> {
        self.region_queue.retain(|queued_key| queued_key != key);
        self.remove_pending_batch(key)
    }

    /// Removes a pending batch by key and updates the aggregate pending txn
    /// count.
    fn remove_pending_batch(
        &mut self,
        key: &AsyncResolveLockBatchKey,
    ) -> Option<AsyncResolveLockBatch> {
        let batch = self.pending_by_key.remove(key)?;
        self.pending_txn_count -= batch.txn_count();
        Some(batch)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum AsyncResolveLockScheduleError {
    EmptyTxnStatus,
    MissingScheduler,
    SyncDispatchUnsupported,
    Closed,
    Timeout,
}

impl Display for AsyncResolveLockScheduleError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyTxnStatus => write!(f, "async resolve lock task has empty txn status"),
            Self::MissingScheduler => write!(f, "async resolve lock scheduler is not injected"),
            Self::SyncDispatchUnsupported => {
                write!(
                    f,
                    "async resolve lock scheduler does not support sync dispatch"
                )
            }
            Self::Closed => write!(f, "async resolve lock scheduler queue is closed"),
            Self::Timeout => write!(f, "async resolve lock scheduler queue dispatch timed out"),
        }
    }
}

impl StdError for AsyncResolveLockScheduleError {}

impl From<AsyncResolveLockScheduleError> for Error {
    fn from(err: AsyncResolveLockScheduleError) -> Self {
        Error::from(ErrorInner::Other(Box::new(err)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(ts: u64) -> TimeStamp {
        TimeStamp::from(ts)
    }

    fn new_task(
        keyspace_id: u32,
        region_id: u64,
        epoch_version: u64,
        epoch_conf_ver: u64,
        txn_status: &[(u64, u64)],
    ) -> AsyncResolveLockTask {
        let mut ctx = Context::default();
        ctx.set_keyspace_id(keyspace_id);
        ctx.set_region_id(region_id);
        ctx.mut_region_epoch().set_version(epoch_version);
        ctx.mut_region_epoch().set_conf_ver(epoch_conf_ver);
        AsyncResolveLockTask::new(
            ctx,
            txn_status
                .iter()
                .map(|(start_ts, commit_ts)| (ts(*start_ts), ts(*commit_ts)))
                .collect(),
        )
        .unwrap()
    }

    #[test]
    fn test_async_resolve_lock_queue_merges_same_batch() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(30, 40)]), now)
                .is_none()
        );

        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 2);

        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
            .unwrap();
        assert_eq!(batch.txn_count(), 2);
    }

    #[test]
    fn test_async_resolve_lock_queue_does_not_overwrite_conflicting_status() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 0)]), now)
                .is_none()
        );

        assert_eq!(queue.pending_batch_count(), 1);
        assert_eq!(queue.pending_txn_count(), 1);

        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
            .unwrap();
        assert_eq!(batch.txn_status.get(&ts(10)), Some(&ts(20)));
    }

    #[test]
    fn test_async_resolve_lock_queue_separates_region_epoch() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        assert!(
            queue
                .insert(new_task(1, 2, 4, 4, &[(30, 40)]), now)
                .is_none()
        );

        assert_eq!(queue.pending_batch_count(), 2);
        assert_eq!(queue.pending_txn_count(), 2);
    }

    #[test]
    fn test_async_resolve_lock_queue_defers_same_key_while_inflight() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
            .unwrap();
        let token = queue.mark_inflight(&batch, now);

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        assert_eq!(queue.pending_batch_count(), 0);
        assert_eq!(queue.inflight_batch_count(), 1);

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(30, 40)]), now)
                .is_none()
        );
        assert_eq!(queue.pending_batch_count(), 1);
        assert!(
            queue
                .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
                .is_none()
        );

        queue.complete_inflight(&token);
        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
            .unwrap();
        assert_eq!(batch.txn_count(), 1);
        assert_eq!(batch.txn_status.get(&ts(30)), Some(&ts(40)));
    }

    #[test]
    fn test_async_resolve_lock_queue_dispatches_large_pending_batch_with_inflight() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
            .unwrap();
        let first_token = queue.mark_inflight(&batch, now);

        let txns = (0..=ASYNC_RESOLVE_LOCK_MAX_TXNS_PER_BATCH)
            .map(|i| {
                let start_ts = 1000 + i as u64;
                (start_ts, start_ts + 1)
            })
            .collect::<Vec<_>>();
        let batch = queue
            .insert(new_task(1, 2, 3, 4, &txns), now)
            .expect("large pending batch should dispatch even when same key is inflight");

        assert_eq!(batch.txn_count(), ASYNC_RESOLVE_LOCK_MAX_TXNS_PER_BATCH + 1);
        assert_eq!(queue.pending_batch_count(), 0);
        let second_token = queue.mark_inflight(&batch, now);
        assert_eq!(queue.inflight_batch_count(), 2);

        queue.complete_inflight(&first_token);
        assert_eq!(queue.inflight_batch_count(), 1);
        queue.complete_inflight(&second_token);
        assert_eq!(queue.inflight_batch_count(), 0);
    }

    #[test]
    fn test_async_resolve_lock_queue_uses_busy_wait_when_inflight_exists() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(10, 20)]), now)
                .is_none()
        );
        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
            .unwrap();
        let _token = queue.mark_inflight(&batch, now);

        assert!(
            queue
                .insert(new_task(1, 2, 3, 4, &[(30, 40)]), now)
                .is_none()
        );
        assert!(
            queue
                .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_IDLE_WAIT)
                .is_none()
        );
        let batch = queue
            .pop_ready_batch(now + ASYNC_RESOLVE_LOCK_BATCH_BUSY_WAIT)
            .unwrap();
        assert_eq!(batch.txn_status.get(&ts(30)), Some(&ts(40)));
    }

    #[test]
    fn test_async_resolve_lock_queue_rate_limits_pending_full_log() {
        let now = Instant::now();
        let mut queue = AsyncResolveLockQueue::default();
        let key = new_task(1, 2, 3, 4, &[(10, 20)]).batch_key();

        queue.log_pending_full_drop(&key, now);
        assert_eq!(queue.pending_full_dropped_since_last_log, 0);
        assert_eq!(queue.last_pending_full_log_at, Some(now));

        queue.log_pending_full_drop(&key, now + Duration::from_secs(1));
        queue.log_pending_full_drop(&key, now + Duration::from_secs(2));
        assert_eq!(queue.pending_full_dropped_since_last_log, 2);
        assert_eq!(queue.last_pending_full_log_at, Some(now));

        let next_log_at = now + ASYNC_RESOLVE_LOCK_PENDING_FULL_LOG_INTERVAL;
        queue.log_pending_full_drop(&key, next_log_at);
        assert_eq!(queue.pending_full_dropped_since_last_log, 0);
        assert_eq!(queue.last_pending_full_log_at, Some(next_log_at));
    }
}
