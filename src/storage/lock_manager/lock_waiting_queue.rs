// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
//! This mod contains the [`LockWaitQueues`] for managing waiting and waking up
//! of `AcquirePessimisticLock` requests in lock-contention scenarios, and other
//! related accessories, including:
//!
//! - [`SharedError`]: A wrapper type to [`crate::storage::Error`] to allow the
//!   error being shared in multiple places
//! - Related type aliases
//! - [`LockWaitEntry`]: which is used to represent lock-waiting requests in the
//!   queue
//! - [`Box<LockWaitEntry>`]: The comparable wrapper of [`LockWaitEntry`] which
//!   defines the priority ordering among lock-waiting requests
//!
//! Each key may have its own lock-waiting queue, which is a priority queue that
//! orders the entries with the order defined by
//! [`Box<LockWaitEntry>`].
//!
//! There are be two kinds of `AcquirePessimisticLock` requests:
//!
//! * Requests in legacy mode: indicated by `allow_lock_with_conflict = false`.
//!   A legacy request is woken up, it should return a `WriteConflict`
//!   immediately to the client to tell the client to retry. Then, the remaining
//!   lock-waiting entries should be woken up after delaying for
//!   `wake-up-delay-duration` which is a configurable value.
//! * Resumable requests: indicated by `allow_lock_with_conflict = true`.  This
//!   kind of requests are allowed to lock even if there is write conflict, When
//!   it's woken up after waiting for another lock, it can then resume execution
//!   and try to acquire the lock again. No delayed waking up is necessary.
//!   **Note that though the `LockWaitQueues` is designed to accept it, this
//!   kind of requests are currently not implemented yet.**
//!
//! ## Details about delayed waking up
//!
//! The delayed waking-up is needed after waking up a request in legacy mode.
//! The reasons are:
//!
//! * The head of the queue (let's denote its belonging transaction by `T1`) is
//!   woken up after the current lock being released, then the request will
//!   return a `WriteConflict` error immediately, and the key is left unlocked.
//!   It's possible that `T1` won't lock the key again. However, the other
//!   waiting requests need releasing-lock event to be woken up. In this case,
//!   we should not let them wait forever until timeout.
//! * When many transactions are blocked on the same key, and a transaction is
//!   granted the lock after another releasing the lock, the transaction that's
//!   blocking other transactions is changed. After cancelling the other
//!   transactions and let them retry the `AcquirePessimisticLock` request, they
//!   will be able to re-detect deadlocks with the latest information.
//!
//! To achieve this, after delaying for `wake-up-delay-duration` since the
//! latest waking-up event on the key, a call to
//! [`LockWaitQueues::delayed_notify_all`] will be made. However, since the
//! [`LockWaitQueues`] do not have its own thread pool, the user may receive a
//! future after calling some of the functions, and the user will be responsible
//! for executing the future in a suitable place.

use std::{
    collections::HashSet,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use dashmap::{self, mapref::entry::Entry as DashMapEntry};
use futures_util::compat::Future01CompatExt;
use keyed_priority_queue::KeyedPriorityQueue;
use kvproto::kvrpcpb;
use smallvec::SmallVec;
use sync_wrapper::SyncWrapper;
use tikv_util::{time::InstantExt, timer::GLOBAL_TIMER_HANDLE};
use txn_types::{Key, LockInfoExt, TimeStamp};

use crate::storage::{
    Error as StorageError, ErrorInner as StorageErrorInner,
    lock_manager::{
        KeyLockWaitInfo, LockDigest, LockManager, LockWaitToken, UpdateWaitForEvent,
        lock_wait_context::{LockWaitContextSharedState, PessimisticLockKeyCallback},
    },
    metrics::*,
    mvcc::{
        Error as MvccError, ErrorInner as MvccErrorInner, LockStateUpdate, MaterializedLockState,
    },
    txn::{Error as TxnError, ErrorInner as TxnErrorInner},
    types::PessimisticLockParameters,
};

/// Represents an `AcquirePessimisticLock` request that's waiting for a lock,
/// and contains the request's parameters.
pub struct LockWaitEntry {
    pub key: Key,
    pub lock_hash: u64,
    pub parameters: PessimisticLockParameters,
    // `parameters` provides parameter for a request, but `should_not_exist` is specified key-wise.
    // Put it in a separated field.
    pub should_not_exist: bool,
    /// Whether this waiting request is trying to acquire a shared lock.
    pub is_shared_lock: bool,
    /// Whether this waiting request is a same-key shared-lock upgrade.
    pub is_lock_upgrade: bool,
    pub lock_wait_token: LockWaitToken,
    pub req_states: Arc<LockWaitContextSharedState>,
    pub legacy_wake_up_index: Option<usize>,
    pub key_cb: Option<SyncWrapper<PessimisticLockKeyCallback>>,
}

impl PartialEq<Self> for LockWaitEntry {
    fn eq(&self, other: &Self) -> bool {
        self.parameters.start_ts == other.parameters.start_ts
    }
}

impl Eq for LockWaitEntry {}

impl PartialOrd<Self> for LockWaitEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        // Reverse it since the priority queue is a max heap and we want to pop the
        // minimal.
        other
            .parameters
            .start_ts
            .partial_cmp(&self.parameters.start_ts)
    }
}

impl Ord for LockWaitEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Reverse it since the priority queue is a max heap and we want to pop the
        // minimal.
        other.parameters.start_ts.cmp(&self.parameters.start_ts)
    }
}

#[derive(Clone, Copy)]
struct PendingUpgrader {
    start_ts: TimeStamp,
    token: LockWaitToken,
}

pub struct KeyLockWaitState {
    #[allow(dead_code)]
    current_lock: kvrpcpb::LockInfo,

    /// The counter of wake up events of legacy pessimistic lock requests
    /// (`allow_lock_with_conflict == false`). When an lock wait entry is
    /// pushed to the queue, it records the current counter. The purpose
    /// is to mark the entries that needs to be woken up after delaying.
    ///
    /// Here is an example showing how it works (note that requests in
    /// the example are all in legacy mode):
    ///
    /// Let's denote a lock-wait entry by `(start_ts,
    /// legacy_wake_up_index)`. Consider there are three requests with
    /// start_ts 20, 30, 40 respectively, and they are pushed to the
    /// queue when the `KeyLockWaitState::legacy_wake_up_index` is 0. Then the
    /// `KeyLockWaitState` is:
    ///
    /// ```text
    /// legacy_wake_up_index: 0, queue: [(20, 0), (30, 0), (40, 0)]
    /// ```
    ///
    /// Then the lock on the key is released. We pops the first entry in the
    /// queue to wake it up, and then schedule a call to
    /// [`LockWaitQueues::delayed_notify_all`] after delaying for
    /// `wake_up_delay_duration`. The current state becomes:
    ///
    /// ```text
    /// legacy_wake_up_index: 1, queue: [(30, 0), (40, 0)]
    /// ````
    ///
    /// Here, if some other request arrives, one of them may successfully
    /// acquire the lock and others are pushed to the queue. the state
    /// becomes:
    ///
    /// ```text
    /// legacy_wake_up_index: 1, queue: [(30, 0), (40, 0), (50, 1), (60, 1)]
    /// ```
    ///
    /// Then `wake_up_delay_duration` is elapsed since the previous waking up.
    /// Here, we expect that the lock wait entries 30 and 40 can be woken
    /// up, since they exists when the previous waking up occurs. But we
    /// don't want to wake up later-arrived entries (50 and 60) since it
    /// introduces useless pessimistic retries to transaction 50 and 60 when
    /// they don't need to. The solution is, only wake up the entries that
    /// has `entry.legacy_wake_up_index <
    /// key_lock_wait_state.legacy_wake_up_index`. Therefore, we only wakes up
    /// entries 30 and 40 who has `legacy_wake_up_index < 1`, while 50
    /// and 60 will be left untouched.
    ///
    /// When waking up resumable requests, the mechanism above won't take
    /// effect. If a legacy request is woken up and triggered the mechanism,
    /// and there is a resumable request in the queue, `delayed_notify_all`
    /// will stop at the first resumable request it meets, pop it out, and
    /// return it from a [`DelayedNotifyAllFuture`]. See
    /// [`LockWaitQueues::pop_for_waking_up`].
    legacy_wake_up_index: usize,
    queue: KeyedPriorityQueue<
        LockWaitToken,
        Box<LockWaitEntry>,
        std::hash::BuildHasherDefault<fxhash::FxHasher>,
    >,

    /// The start_ts of the most recent waking up event.
    last_conflict_start_ts: TimeStamp,
    /// The commit_ts of the most recent waking up event.
    last_conflict_commit_ts: TimeStamp,

    /// `(id, start_time, delay_duration)`
    delayed_notify_all_state: Option<(u64, Instant, Arc<AtomicU64>)>,
    pending_upgrader: Option<PendingUpgrader>,
}

impl KeyLockWaitState {
    fn new() -> Self {
        Self {
            current_lock: kvrpcpb::LockInfo::default(),
            legacy_wake_up_index: 0,
            queue: KeyedPriorityQueue::default(),
            last_conflict_start_ts: TimeStamp::zero(),
            last_conflict_commit_ts: TimeStamp::zero(),
            delayed_notify_all_state: None,
            pending_upgrader: None,
        }
    }
}

pub type DelayedNotifyAllFuture = Pin<Box<dyn Future<Output = Option<Box<LockWaitEntry>>> + Send>>;

enum PendingUpgraderWakeupKind {
    Retry,
    SharedLockLost,
}

pub struct LockWaitQueueInner<L: LockManager> {
    queue_map: dashmap::DashMap<Key, KeyLockWaitState>,
    id_allocated: AtomicU64,
    entries_count: AtomicUsize,
    lock_mgr: L,
}

#[derive(Clone)]
pub struct LockWaitQueues<L: LockManager> {
    inner: Arc<LockWaitQueueInner<L>>,
}

impl<L: LockManager> LockWaitQueues<L> {
    pub fn new(lock_mgr: L) -> Self {
        Self {
            inner: Arc::new(LockWaitQueueInner {
                queue_map: dashmap::DashMap::new(),
                id_allocated: AtomicU64::new(1),
                entries_count: AtomicUsize::new(0),
                lock_mgr,
            }),
        }
    }

    /// Enqueues a lock wait entry. The key is indicated by the `key` field of
    /// the `lock_wait_entry`. The caller also needs to provide the
    /// information of the current-holding lock.
    ///
    /// Returns whether the entry is actually inserted into the queue.
    pub fn push_lock_wait(
        &self,
        mut lock_wait_entry: Box<LockWaitEntry>,
        current_lock: kvrpcpb::LockInfo,
    ) -> bool {
        let mut new_key = false;

        let map_entry = self.inner.queue_map.entry(lock_wait_entry.key.clone());

        // If it's not the first time the request is put into the queue, the request
        // might be canceled from outside when the entry is temporarily absent
        // in the queue. In this case, the cancellation operation is not done.
        // Do it here. For details about this corner case, see document of
        // `LockWaitContext::is_canceled` field.
        if lock_wait_entry.req_states.is_canceled() {
            self.on_push_canceled_entry(lock_wait_entry, map_entry);
            return false;
        }

        let mut key_state = map_entry.or_insert_with(|| {
            new_key = true;
            KeyLockWaitState::new()
        });
        if !current_lock.key.is_empty() {
            key_state.current_lock = current_lock;
        }

        if lock_wait_entry.legacy_wake_up_index.is_none() {
            lock_wait_entry.legacy_wake_up_index = Some(key_state.value().legacy_wake_up_index);
        }

        // Shared-lock upgrade waits have a stricter invariant than ordinary waiters:
        // each key may have at most one pending upgrader. A later upgrader is rejected
        // immediately as DuplicateInFlight / SecondUpgrader instead of entering the
        // ordinary wait queue; otherwise it would keep its shared lock while queued
        // behind the current upgrader and create an unresolvable deadlock.
        if lock_wait_entry.is_lock_upgrade {
            let pending_upgrader = key_state.value().pending_upgrader;
            match pending_upgrader {
                None => {
                    key_state.pending_upgrader = Some(PendingUpgrader {
                        start_ts: lock_wait_entry.parameters.start_ts,
                        token: lock_wait_entry.lock_wait_token,
                    });
                }
                Some(pending_upgrader) => {
                    // Release the queue-map guard before invoking external callback.
                    drop(key_state);

                    let cb = lock_wait_entry.key_cb.unwrap().into_inner();
                    let reason = if pending_upgrader.start_ts == lock_wait_entry.parameters.start_ts
                    {
                        LOCK_UPGRADE_CONFLICT_COUNTER_VEC.duplicate_in_flight.inc();
                        kvrpcpb::LockUpgradeConflictReason::DuplicateInFlight
                    } else {
                        LOCK_UPGRADE_CONFLICT_COUNTER_VEC.second_upgrader.inc();
                        kvrpcpb::LockUpgradeConflictReason::SecondUpgrader
                    };
                    let err = StorageError::from(TxnError::from(MvccError::from(
                        MvccErrorInner::LockUpgradeConflict {
                            start_ts: lock_wait_entry.parameters.start_ts,
                            owner_start_ts: pending_upgrader.start_ts,
                            key: lock_wait_entry.key.clone().into_raw().unwrap(),
                            reason,
                        },
                    )));
                    cb(Err(err.into()), true);
                    return false;
                }
            }
        }

        key_state
            .value_mut()
            .queue
            .push(lock_wait_entry.lock_wait_token, lock_wait_entry);
        self.inner.entries_count.fetch_add(1, Ordering::SeqCst);

        let len = key_state.value_mut().queue.len();
        drop(key_state);
        LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.inc();
        LOCK_WAIT_QUEUE_LENGTH_HISTOGRAM.observe(len as f64);
        if new_key {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.inc()
        }
        true
    }

    fn clear_pending_upgrader_if_matches(
        key_state: &mut KeyLockWaitState,
        lock_wait_token: LockWaitToken,
    ) {
        if key_state
            .pending_upgrader
            .as_ref()
            .is_some_and(|pending| pending.token == lock_wait_token)
        {
            key_state.pending_upgrader = None;
        }
    }

    fn pending_upgrader_wakeup_kind(
        lock_info: &kvrpcpb::LockInfo,
        pending_start_ts: TimeStamp,
    ) -> Option<PendingUpgraderWakeupKind> {
        if !lock_info.is_shared_lock() {
            return Some(PendingUpgraderWakeupKind::SharedLockLost);
        }
        let holders = lock_info.get_shared_lock_infos();
        let holder_count = holders.len();
        let still_holds = holders
            .iter()
            .any(|lock| TimeStamp::from(lock.get_lock_version()) == pending_start_ts);
        if !still_holds {
            Some(PendingUpgraderWakeupKind::SharedLockLost)
        } else if holder_count == 1 {
            Some(PendingUpgraderWakeupKind::Retry)
        } else {
            None
        }
    }

    fn finish_pending_upgrader(
        lock_wait_entry: Box<LockWaitEntry>,
        wakeup_kind: PendingUpgraderWakeupKind,
    ) {
        let cb = lock_wait_entry.key_cb.unwrap().into_inner();
        let err = match wakeup_kind {
            PendingUpgraderWakeupKind::Retry => StorageError::from(TxnError::from(
                MvccError::from(MvccErrorInner::WriteConflict {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    conflict_start_ts: TimeStamp::zero(),
                    conflict_commit_ts: TimeStamp::zero(),
                    key: lock_wait_entry.key.into_raw().unwrap(),
                    primary: lock_wait_entry.parameters.primary,
                    reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                }),
            )),
            PendingUpgraderWakeupKind::SharedLockLost => StorageError::from(TxnError::from(
                MvccError::from(MvccErrorInner::SharedLockLost {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    key: lock_wait_entry.key.into_raw().unwrap(),
                }),
            )),
        };
        cb(Err(err.into()), false);
    }

    fn on_push_canceled_entry(
        &self,
        lock_wait_entry: Box<LockWaitEntry>,
        key_state: DashMapEntry<'_, Key, KeyLockWaitState, impl std::hash::BuildHasher>,
    ) {
        let mut err = lock_wait_entry.req_states.get_external_error();

        if let DashMapEntry::Occupied(key_state_entry) = key_state {
            if let StorageError(box StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(
                MvccError(box MvccErrorInner::KeyIsLocked(lock_info)),
            )))) = &mut err
            {
                // Update the lock info in the error to the latest if possible.
                let latest_lock_info = &key_state_entry.get().current_lock;
                if !latest_lock_info.key.is_empty() {
                    *lock_info = latest_lock_info.clone();
                }
            }
        }

        // `key_state` is dropped here, so the mutex in the queue map is released.

        let cb = lock_wait_entry.key_cb.unwrap().into_inner();
        cb(Err(err.into()), true);
    }

    /// Dequeues the head of the lock waiting queue of the specified key,
    /// assuming the popped entry will be woken up.
    ///
    /// If it's waking up a legacy request and the queue is not empty, a future
    /// will be returned and the caller will be responsible for executing it.
    /// The future waits until `wake_up_delay_duration` is elapsed since the
    /// most recent waking-up, and then wakes up all lock waiting entries that
    /// exists at the time when the latest waking-up happens. The future will
    /// return a `LockWaitEntry` if a resumable entry is popped out from the
    /// queue while executing, and in this case the caller will be responsible
    /// to wake it up. When the head of the queue is a shared lock wait, all
    /// consecutive shared lock waits are returned together in the vector.
    #[allow(clippy::vec_box)]
    pub fn pop_for_waking_up(
        &self,
        key: &Key,
        conflicting_start_ts: TimeStamp,
        conflicting_commit_ts: TimeStamp,
        wake_up_delay_duration_ms: u64,
    ) -> (Vec<Box<LockWaitEntry>>, Option<DelayedNotifyAllFuture>) {
        self.pop_for_waking_up_impl(
            key,
            conflicting_start_ts,
            conflicting_commit_ts,
            Some(wake_up_delay_duration_ms),
        )
    }

    #[allow(clippy::vec_box)]
    fn pop_for_waking_up_impl(
        &self,
        key: &Key,
        conflicting_start_ts: TimeStamp,
        conflicting_commit_ts: TimeStamp,
        wake_up_delay_duration_ms: Option<u64>,
    ) -> (Vec<Box<LockWaitEntry>>, Option<DelayedNotifyAllFuture>) {
        let mut popped_entries = Vec::new();
        let mut popped_future = None;
        // For statistics.
        let mut removed_waiters = 0usize;

        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            v.last_conflict_start_ts = conflicting_start_ts;
            v.last_conflict_commit_ts = conflicting_commit_ts;

            if let Some((_, lock_wait_entry)) = v.queue.pop() {
                removed_waiters += 1;
                Self::clear_pending_upgrader_if_matches(v, lock_wait_entry.lock_wait_token);

                let mut group_entries = Vec::with_capacity(4);
                let mut schedule_delayed_wake_up = false;

                if !lock_wait_entry.parameters.allow_lock_with_conflict {
                    v.legacy_wake_up_index += 1;
                    schedule_delayed_wake_up = true;
                }

                let shared_group = lock_wait_entry.is_shared_lock;
                group_entries.push(lock_wait_entry);

                if shared_group {
                    while let Some((_, front)) = v.queue.peek() {
                        if !front.is_shared_lock {
                            break;
                        }
                        let (_, shared_entry) = v.queue.pop().unwrap();
                        removed_waiters += 1;
                        Self::clear_pending_upgrader_if_matches(v, shared_entry.lock_wait_token);
                        if !shared_entry.parameters.allow_lock_with_conflict {
                            v.legacy_wake_up_index += 1;
                            schedule_delayed_wake_up = true;
                        }
                        group_entries.push(shared_entry);
                    }
                }

                let notify_all_future = if schedule_delayed_wake_up {
                    match wake_up_delay_duration_ms {
                        Some(delay) if !v.queue.is_empty() => {
                            self.handle_delayed_wake_up(v, key, delay)
                        }
                        _ => None,
                    }
                } else {
                    None
                };

                popped_future = notify_all_future;
                popped_entries = group_entries;
            }

            self.inner
                .entries_count
                .fetch_sub(removed_waiters, Ordering::SeqCst);

            // Remove the queue if it's emptied.
            v.queue.is_empty()
        });

        if removed_waiters != 0 {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC
                .waiters
                .sub(removed_waiters as i64);
        }
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        (popped_entries, popped_future)
    }

    /// Schedule delayed waking up on the specified key.
    ///
    /// Returns a future if it's needed to spawn a new async task to do the
    /// delayed waking up. The caller should be responsible for executing
    /// it.
    fn handle_delayed_wake_up(
        &self,
        key_lock_wait_state: &mut KeyLockWaitState,
        key: &Key,
        wake_up_delay_duration_ms: u64,
    ) -> Option<DelayedNotifyAllFuture> {
        if let Some((_, start_time, delay_duration)) =
            &mut key_lock_wait_state.delayed_notify_all_state
        {
            // There's already an async task spawned for handling delayed waking up on this
            // key. Update its state to extend its delaying duration (until now
            // + wake_up_delay_duration).
            let new_delay_duration =
                (start_time.saturating_elapsed().as_millis() as u64) + wake_up_delay_duration_ms;
            delay_duration.store(new_delay_duration, Ordering::Release);
            None
        } else {
            // It's needed to spawn a new async task for performing delayed waking up on
            // this key. Return a future to let the caller execute it in a
            // proper thread pool.
            let notify_id = self.allocate_internal_id();
            let start_time = Instant::now();
            let delay_ms = Arc::new(AtomicU64::new(wake_up_delay_duration_ms));

            key_lock_wait_state.delayed_notify_all_state =
                Some((notify_id, start_time, delay_ms.clone()));
            Some(Box::pin(self.clone().async_delayed_notify_all(
                key.clone(),
                start_time,
                delay_ms,
                notify_id,
            )))
        }
    }

    fn allocate_internal_id(&self) -> u64 {
        self.inner.id_allocated.fetch_add(1, Ordering::SeqCst)
    }

    async fn async_delayed_notify_all(
        self,
        key: Key,
        start_time: Instant,
        delay_ms: Arc<AtomicU64>,
        notify_id: u64,
    ) -> Option<Box<LockWaitEntry>> {
        let mut prev_delay_ms = 0;
        // The delay duration may be extended by later waking-up events, by updating the
        // value of `delay_ms`. So we loop until we find that the elapsed
        // duration is larger than `delay_ms`.
        loop {
            let current_delay_ms = delay_ms.load(Ordering::Acquire);
            if current_delay_ms == 0 {
                // Cancelled.
                return None;
            }

            if current_delay_ms <= prev_delay_ms
                || (start_time.saturating_elapsed().as_millis() as u64) >= current_delay_ms
            {
                // Timed out.
                break;
            }

            let deadline = start_time + Duration::from_millis(current_delay_ms);

            GLOBAL_TIMER_HANDLE.delay(deadline).compat().await.unwrap();

            prev_delay_ms = current_delay_ms;
        }

        fail_point!("lock_waiting_queue_before_delayed_notify_all");

        self.delayed_notify_all(&key, notify_id)
    }

    fn delayed_notify_all(&self, key: &Key, notify_id: u64) -> Option<Box<LockWaitEntry>> {
        let mut popped_lock_wait_entries = SmallVec::<[_; 4]>::new();

        let mut woken_up_resumable_entry = None;
        let mut conflicting_start_ts = TimeStamp::zero();
        let mut conflicting_commit_ts = TimeStamp::zero();

        let mut removed_waiters = 0usize;

        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            // The KeyLockWaitState of the key might have been removed from the map and then
            // recreated. Skip.
            if v.delayed_notify_all_state
                .as_ref()
                .is_none_or(|(id, ..)| *id != notify_id)
            {
                return false;
            }

            // Clear the state which indicates the scheduled `delayed_notify_all` has
            // finished.
            v.delayed_notify_all_state = None;

            conflicting_start_ts = v.last_conflict_start_ts;
            conflicting_commit_ts = v.last_conflict_commit_ts;

            let legacy_wake_up_index = v.legacy_wake_up_index;

            while let Some((_, front)) = v.queue.peek() {
                if front
                    .legacy_wake_up_index
                    .is_some_and(|idx| idx >= legacy_wake_up_index)
                {
                    // This entry is added after the legacy-wakeup that issued the current
                    // delayed_notify_all operation. Keep it and other remaining items in the queue.
                    break;
                }
                let (_, lock_wait_entry) = v.queue.pop().unwrap();
                Self::clear_pending_upgrader_if_matches(v, lock_wait_entry.lock_wait_token);
                removed_waiters += 1;
                if lock_wait_entry.parameters.allow_lock_with_conflict {
                    woken_up_resumable_entry = Some(lock_wait_entry);
                    break;
                }
                popped_lock_wait_entries.push(lock_wait_entry);
            }

            self.inner
                .entries_count
                .fetch_sub(removed_waiters, Ordering::SeqCst);

            // If the queue is empty, remove it from the map.
            v.queue.is_empty()
        });

        if removed_waiters != 0 {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC
                .waiters
                .sub(removed_waiters as i64);
        }
        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        // Call callbacks to cancel these entries here.
        // TODO: Perhaps we'd better make it concurrent with scheduling the new command
        // (if `woken_up_resumable_entry` is some) if there are too many.
        for lock_wait_entry in popped_lock_wait_entries {
            let lock_wait_entry = *lock_wait_entry;
            let cb = lock_wait_entry.key_cb.unwrap().into_inner();
            let e = StorageError::from(TxnError::from(MvccError::from(
                MvccErrorInner::WriteConflict {
                    start_ts: lock_wait_entry.parameters.start_ts,
                    conflict_start_ts: conflicting_start_ts,
                    conflict_commit_ts: conflicting_commit_ts,
                    key: lock_wait_entry.key.into_raw().unwrap(),
                    primary: lock_wait_entry.parameters.primary,
                    reason: kvrpcpb::WriteConflictReason::PessimisticRetry,
                },
            )));
            cb(Err(e.into()), false);
        }

        // Return the item to be woken up in resumable way.
        woken_up_resumable_entry
    }

    /// Finds a specific LockWaitEntry by key and token, and removes it from the
    /// queue. No extra operation will be performed on the removed entry.
    /// The caller is responsible for finishing or cancelling the request to
    /// let it return the response to the client.
    pub fn remove_by_token(
        &self,
        key: &Key,
        lock_wait_token: LockWaitToken,
    ) -> Option<Box<LockWaitEntry>> {
        let mut result = None;

        // We don't want other threads insert any more entries between finding the
        // queue is empty and removing the queue from the map. Wrap the logic
        // within a call to `remove_if_mut` to avoid releasing lock during the
        // procedure.
        let removed_key = self.inner.queue_map.remove_if_mut(key, |_, v| {
            if let Some(res) = v.queue.remove(&lock_wait_token) {
                self.inner.entries_count.fetch_sub(1, Ordering::SeqCst);
                LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.waiters.dec();
                Self::clear_pending_upgrader_if_matches(v, lock_wait_token);
                result = Some(res);
            }
            v.queue.is_empty()
        });

        if removed_key.is_some() {
            LOCK_WAIT_QUEUE_ENTRIES_GAUGE_VEC.keys.dec();
        }

        result
    }

    pub fn update_lock_wait(&self, lock_info: Vec<kvrpcpb::LockInfo>) {
        let mut update_wait_for_events = vec![];
        for lock_info in lock_info {
            let key = Key::from_raw(lock_info.get_key());
            if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
                key_state.current_lock = lock_info;
                update_wait_for_events.reserve(key_state.queue.len());
                for (&token, entry) in key_state.queue.iter() {
                    update_wait_for_events.push(UpdateWaitForEvent {
                        token,
                        start_ts: entry.parameters.start_ts,
                        is_first_lock: entry.parameters.is_first_lock,
                        wait_info: KeyLockWaitInfo {
                            key: key.clone(),
                            lock_digest: LockDigest {
                                ts: key_state.current_lock.lock_version.into(),
                                hash: entry.lock_hash,
                            },
                            lock_info: key_state.current_lock.clone(),
                        },
                    });
                }
            }
        }
        if !update_wait_for_events.is_empty() {
            self.inner.lock_mgr.update_wait_for(update_wait_for_events);
        }
    }

    /// Retains only the final update for each key that currently has an active
    /// waiter.
    ///
    /// For every update, the hash produced by
    /// `txn::latch::Lock::hash(update.key())` must be present in the
    /// caller's acquired `TaskContext::lock.required_hashes`. The caller
    /// keeps those latches through `WriteEvent::Finished` handling.
    pub fn retain_final_updates_for_waiting_keys(&self, updates: &mut Vec<LockStateUpdate>) {
        if updates.is_empty() {
            return;
        }
        if self.inner.entries_count.load(Ordering::SeqCst) == 0 {
            *updates = Vec::new();
            return;
        }
        Self::retain_final_updates(updates, |key| self.inner.queue_map.contains_key(key));
    }

    fn retain_final_updates<F>(updates: &mut Vec<LockStateUpdate>, mut is_interested: F)
    where
        F: FnMut(&Key) -> bool,
    {
        if updates.len() == 1 {
            if !is_interested(updates[0].key()) {
                *updates = Vec::new();
            }
            return;
        }

        let mut seen = HashSet::with_capacity(updates.len());
        let mut keep = vec![false; updates.len()];
        let mut retained = 0;

        for (index, update) in updates.iter().enumerate().rev() {
            if seen.insert(update.key()) && is_interested(update.key()) {
                keep[index] = true;
                retained += 1;
            }
        }
        drop(seen);

        if retained == updates.len() {
            drop(keep);
            return;
        }
        if retained == 0 {
            drop(keep);
            *updates = Vec::new();
            return;
        }

        let mut final_updates = Vec::with_capacity(retained);
        for (update, keep) in std::mem::take(updates).into_iter().zip(keep) {
            if keep {
                final_updates.push(update);
            }
        }
        *updates = final_updates;
    }

    pub fn apply_lock_state_updates(&self, updates: Vec<LockStateUpdate>) {
        let mut pending_wakeups = vec![];

        for update in updates {
            if !self.inner.queue_map.contains_key(update.key()) {
                continue;
            }

            fail_point!("before_lock_state_update_materialize");
            match update.materialize() {
                MaterializedLockState::Present { key, lock_info } => {
                    if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
                        key_state.current_lock = lock_info;
                        if let Some(pending_upgrader) = key_state.pending_upgrader {
                            if let Some(wakeup_kind) = Self::pending_upgrader_wakeup_kind(
                                &key_state.current_lock,
                                pending_upgrader.start_ts,
                            ) {
                                key_state.pending_upgrader = None;
                                pending_wakeups.push((
                                    key.clone(),
                                    pending_upgrader.token,
                                    wakeup_kind,
                                ));
                            }
                        }
                    }
                }
                MaterializedLockState::Deleted(key) => {
                    if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
                        if let Some(pending_upgrader) = key_state.pending_upgrader.take() {
                            pending_wakeups.push((
                                key.clone(),
                                pending_upgrader.token,
                                PendingUpgraderWakeupKind::SharedLockLost,
                            ));
                        }
                    }
                }
            }
        }

        for (key, token, wakeup_kind) in pending_wakeups {
            if let Some(lock_wait_entry) = self.remove_by_token(&key, token) {
                Self::finish_pending_upgrader(lock_wait_entry, wakeup_kind);
            }
        }
    }

    /// Retries pending lock upgraders affected by an undetermined engine write.
    ///
    /// The staged holder state is deliberately ignored because the write may or
    /// may not have reached storage. The scheduler still holds the writer's
    /// same-key latch, so a returned `PessimisticRetry` cannot re-read the key
    /// until that write has finished. Missing tokens are expected when an
    /// earlier release, cancellation, timeout, or queue replacement
    /// consumed the entry.
    pub fn retry_pending_upgraders(&self, updates: Vec<LockStateUpdate>) {
        let mut pending_retries = Vec::new();

        for update in updates {
            let key = update.into_key();
            if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
                if let Some(pending) = key_state.pending_upgrader.take() {
                    pending_retries.push((key, pending.token));
                }
            }
        }

        // Removing by token after releasing all map guards prevents stale outcome
        // handling from consuming a newer request and avoids external callbacks
        // while DashMap holds the per-key state lock.
        for (key, token) in pending_retries {
            if let Some(entry) = self.remove_by_token(&key, token) {
                Self::finish_pending_upgrader(entry, PendingUpgraderWakeupKind::Retry);
            }
        }
    }

    /// Gets the count of entries currently waiting in queues.
    ///
    /// Mind that the contents of the queues may be changed concurrently.
    pub fn entry_count(&self) -> usize {
        self.inner.entries_count.load(Ordering::SeqCst)
    }

    /// Checks whether there's nothing at all waiting in queue.
    ///
    /// Mind that the contents of the queues may be changed concurrently.
    pub fn is_empty(&self) -> bool {
        self.entry_count() == 0
    }

    #[allow(dead_code)]
    pub(super) fn get_lock_mgr(&self) -> &L {
        &self.inner.lock_mgr
    }

    #[cfg(test)]
    pub fn must_not_contain_key(&self, key: &[u8]) {
        assert!(self.inner.queue_map.get(&Key::from_raw(key)).is_none());
    }

    #[cfg(test)]
    pub(crate) fn current_lock_for_test(&self, key: &Key) -> Option<kvrpcpb::LockInfo> {
        self.inner
            .queue_map
            .get(key)
            .map(|key_state| key_state.current_lock.clone())
    }

    #[cfg(test)]
    pub fn must_have_next_entry(&self, key: &[u8], start_ts: impl Into<TimeStamp>) {
        assert_eq!(
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .unwrap()
                .queue
                .peek()
                .unwrap()
                .1
                .parameters
                .start_ts,
            start_ts.into()
        );
    }
}

#[cfg(test)]
mod tests {
    use std::{
        any::Any,
        collections::HashMap,
        panic::{AssertUnwindSafe, catch_unwind},
        sync::{
            Mutex,
            mpsc::{Receiver, RecvTimeoutError, channel},
        },
        time::Duration,
    };

    use concurrency_manager::ConcurrencyManager;
    use tikv_util::codec::bytes::BytesEncoder;
    use txn_types::{PessimisticLock, decode_lock_start_ts, parse_lock, parse_non_shared_lock};

    use super::*;
    use crate::storage::{
        ErrorInner as StorageErrorInner, PessimisticLockKeyResult, StorageCallback,
        errors::SharedError,
        lock_manager::{MockLockManager, WaitTimeout, lock_wait_context::LockWaitContext},
        mvcc::{Lock, LockStateUpdate, LockType, MvccTxn, SharedLockWriteKind, SharedLocks},
        txn::ErrorInner as TxnErrorInner,
    };

    const LOCK_UPGRADE_CONFLICT_METRIC: &str = "tikv_lock_upgrade_conflict_total";
    static LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX: Mutex<()> = Mutex::new(());

    fn lock_upgrade_conflict_count(reason: &str) -> f64 {
        for family in prometheus::gather() {
            if family.get_name() != LOCK_UPGRADE_CONFLICT_METRIC {
                continue;
            }
            for metric in family.get_metric() {
                let has_reason = metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "reason" && label.get_value() == reason);
                if has_reason {
                    return metric.get_counter().get_value();
                }
            }
        }
        0.0
    }

    struct TestLockWaitEntryHandle {
        token: LockWaitToken,
        wake_up_rx: Receiver<Result<PessimisticLockKeyResult, SharedError>>,
        cancel_cb: Box<dyn FnOnce()>,
    }

    fn lazy_shared_update(key: &[u8], holders: &[u64]) -> LockStateUpdate {
        let mut shared_locks = SharedLocks::new();
        for start_ts in holders {
            shared_locks
                .insert_lock(Lock::new(
                    LockType::Pessimistic,
                    key.to_vec(),
                    (*start_ts).into(),
                    1000,
                    None,
                    (*start_ts).into(),
                    1,
                    TimeStamp::zero(),
                ))
                .unwrap();
        }
        let mut txn = MvccTxn::new(
            TimeStamp::zero(),
            ConcurrencyManager::new(TimeStamp::zero()),
        );
        txn.put_shared_locks(
            Key::from_raw(key),
            shared_locks,
            SharedLockWriteKind::ExistingHolderStateChanged,
        );
        txn.take_lock_updates().pop().unwrap()
    }

    fn lazy_exclusive_update(key: &[u8], start_ts: u64) -> LockStateUpdate {
        let mut txn = MvccTxn::new(
            TimeStamp::zero(),
            ConcurrencyManager::new(TimeStamp::zero()),
        );
        txn.put_pessimistic_lock_with_shared_lifecycle(
            Key::from_raw(key),
            PessimisticLock {
                primary: key.to_vec().into(),
                start_ts: start_ts.into(),
                ttl: 1000,
                for_update_ts: start_ts.into(),
                min_commit_ts: TimeStamp::zero(),
                last_change_ts: TimeStamp::zero(),
                versions_to_last_change: 0,
            },
        );
        txn.take_lock_updates().pop().unwrap()
    }

    fn lazy_deleted_update(key: &[u8]) -> LockStateUpdate {
        let mut txn = MvccTxn::new(
            TimeStamp::zero(),
            ConcurrencyManager::new(TimeStamp::zero()),
        );
        txn.delete_shared_lock_wrapper(Key::from_raw(key), TimeStamp::zero());
        txn.take_lock_updates().pop().unwrap()
    }

    fn malformed_lazy_shared_update(key: &[u8]) -> LockStateUpdate {
        let holder = Lock::new(
            LockType::Pessimistic,
            b"malformed-holder-primary".to_vec(),
            10.into(),
            1000,
            None,
            11.into(),
            1,
            TimeStamp::zero(),
        );
        let holder_bytes = holder.to_bytes();
        let malformed_holder = (1..holder_bytes.len())
            .map(|len| &holder_bytes[..len])
            .find(|prefix| {
                decode_lock_start_ts(prefix).is_ok() && parse_non_shared_lock(prefix).is_err()
            })
            .expect("valid holder should contain a header-only malformed prefix");

        let mut shared_locks = SharedLocks::new();
        shared_locks.insert_lock(holder).unwrap();
        let mut encoded_holder = Vec::new();
        encoded_holder.encode_compact_bytes(&holder_bytes).unwrap();
        let mut wrapper_bytes = shared_locks.to_bytes();
        assert!(wrapper_bytes.ends_with(&encoded_holder));
        wrapper_bytes.truncate(wrapper_bytes.len() - encoded_holder.len());
        wrapper_bytes
            .encode_compact_bytes(malformed_holder)
            .unwrap();

        let shared_locks = parse_lock(&wrapper_bytes)
            .unwrap()
            .right()
            .expect("expected malformed shared-lock wrapper");
        let mut txn = MvccTxn::new(
            TimeStamp::zero(),
            ConcurrencyManager::new(TimeStamp::zero()),
        );
        txn.put_shared_locks(
            Key::from_raw(key),
            shared_locks,
            SharedLockWriteKind::ExistingHolderStateChanged,
        );
        txn.take_lock_updates().pop().unwrap()
    }

    fn panic_message(payload: Box<dyn Any + Send>) -> String {
        if let Some(message) = payload.downcast_ref::<String>() {
            return message.clone();
        }
        if let Some(message) = payload.downcast_ref::<&str>() {
            return (*message).to_owned();
        }
        "non-string panic payload".to_owned()
    }

    fn assert_shared_lock_holders(lock_info: kvrpcpb::LockInfo, expected_holders: &[u64]) {
        assert!(lock_info.is_shared_lock());
        let mut actual_holders = lock_info
            .get_shared_lock_infos()
            .iter()
            .map(|holder| holder.get_lock_version())
            .collect::<Vec<_>>();
        actual_holders.sort_unstable();
        assert_eq!(actual_holders, expected_holders);
    }

    fn update_keys(updates: &[LockStateUpdate]) -> Vec<Vec<u8>> {
        updates
            .iter()
            .map(|update| update.key().clone().into_raw().unwrap())
            .collect()
    }

    impl TestLockWaitEntryHandle {
        fn wait_for_result_timeout(
            &self,
            timeout: Duration,
        ) -> Option<Result<PessimisticLockKeyResult, SharedError>> {
            match self.wake_up_rx.recv_timeout(timeout) {
                Ok(res) => Some(res),
                Err(RecvTimeoutError::Timeout) => None,
                Err(e) => panic!(
                    "unexpected error when receiving result of a LockWaitEntry: {:?}",
                    e
                ),
            }
        }

        fn wait_for_result(self) -> Result<PessimisticLockKeyResult, SharedError> {
            self.wake_up_rx
                .recv_timeout(Duration::from_secs(10))
                .unwrap()
        }

        fn cancel(self) {
            (self.cancel_cb)();
        }
    }

    // Additionally add some helper functions to the LockWaitQueues for simplifying
    // test code.
    impl<L: LockManager> LockWaitQueues<L> {
        pub fn make_lock_info_pb(&self, key: &[u8], ts: impl Into<TimeStamp>) -> kvrpcpb::LockInfo {
            let ts = ts.into();
            let mut lock_info = kvrpcpb::LockInfo::default();
            lock_info.set_lock_version(ts.into_inner());
            lock_info.set_lock_for_update_ts(ts.into_inner());
            lock_info.set_key(key.to_owned());
            lock_info.set_primary_lock(key.to_owned());
            lock_info
        }

        fn current_lock(&self, key: &[u8]) -> kvrpcpb::LockInfo {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .expect("queue state should exist")
                .current_lock
                .clone()
        }

        fn make_shared_wrapper(&self, key: &[u8], holders: &[u64]) -> kvrpcpb::LockInfo {
            let mut wrapper = self.make_lock_info_pb(key, 0);
            wrapper.set_lock_type(kvrpcpb::Op::SharedLock);
            wrapper.set_shared_lock_infos(
                holders
                    .iter()
                    .map(|start_ts| {
                        let mut holder = self.make_lock_info_pb(key, *start_ts);
                        holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
                        holder
                    })
                    .collect::<Vec<_>>()
                    .into(),
            );
            wrapper
        }

        fn make_mock_lock_wait_entry(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            lock_info_pb: kvrpcpb::LockInfo,
        ) -> (Box<LockWaitEntry>, TestLockWaitEntryHandle) {
            let start_ts = start_ts.into();
            let token = self.inner.lock_mgr.allocate_token();
            let dummy_request_cb = StorageCallback::PessimisticLock(Box::new(|_| ()));
            let dummy_ctx = LockWaitContext::new(
                Key::from_raw(key),
                self.clone(),
                token,
                dummy_request_cb,
                false,
            );

            let parameters = PessimisticLockParameters {
                pb_ctx: Default::default(),
                primary: key.to_owned(),
                start_ts,
                lock_ttl: 1000,
                for_update_ts: start_ts,
                wait_timeout: Some(WaitTimeout::Default),
                return_values: false,
                min_commit_ts: 0.into(),
                check_existence: false,
                is_first_lock: false,
                lock_only_if_exists: false,
                allow_lock_with_conflict: false,
            };

            let key = Key::from_raw(key);
            let lock_hash = key.gen_hash();
            let (tx, rx) = channel();
            let lock_wait_entry = Box::new(LockWaitEntry {
                key,
                lock_hash,
                parameters,
                should_not_exist: false,
                is_shared_lock: false,
                is_lock_upgrade: false,
                lock_wait_token: token,
                req_states: dummy_ctx.get_shared_states().clone(),
                legacy_wake_up_index: None,
                key_cb: Some(SyncWrapper::new(Box::new(move |res, _| {
                    tx.send(res).unwrap()
                }))),
            });

            let cancel_callback = dummy_ctx.get_callback_for_cancellation();
            let cancel = move || {
                cancel_callback(StorageError::from(TxnError::from(MvccError::from(
                    MvccErrorInner::KeyIsLocked(lock_info_pb),
                ))))
            };

            (
                lock_wait_entry,
                TestLockWaitEntryHandle {
                    token,
                    wake_up_rx: rx,
                    cancel_cb: Box::new(cancel),
                },
            )
        }

        fn mock_lock_wait(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
            resumable: bool,
        ) -> TestLockWaitEntryHandle {
            self.mock_lock_wait_with_shared(key, start_ts, encountered_lock_ts, resumable, false)
        }

        fn mock_lock_wait_with_shared(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
            resumable: bool,
            shared: bool,
        ) -> TestLockWaitEntryHandle {
            let mut lock_info_pb = self.make_lock_info_pb(key, encountered_lock_ts);
            if shared {
                lock_info_pb.set_lock_type(kvrpcpb::Op::SharedPessimisticLock);
            }
            let (mut entry, handle) =
                self.make_mock_lock_wait_entry(key, start_ts, lock_info_pb.clone());
            entry.parameters.allow_lock_with_conflict = resumable;
            entry.is_shared_lock = shared;
            self.push_lock_wait(entry, lock_info_pb);
            handle
        }

        fn mock_upgrade_wait(
            &self,
            key: &[u8],
            start_ts: impl Into<TimeStamp>,
            encountered_lock_ts: impl Into<TimeStamp>,
        ) -> TestLockWaitEntryHandle {
            let start_ts = start_ts.into();
            let mut lock_info_pb = self.make_lock_info_pb(key, encountered_lock_ts);
            lock_info_pb.set_lock_type(kvrpcpb::Op::SharedLock);

            let mut holder = self.make_lock_info_pb(key, start_ts);
            holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
            lock_info_pb.set_shared_lock_infos(vec![holder].into());

            let (mut entry, handle) =
                self.make_mock_lock_wait_entry(key, start_ts, lock_info_pb.clone());
            entry.is_lock_upgrade = true;
            self.push_lock_wait(entry, lock_info_pb);
            handle
        }

        /// Pop an entry from the queue of the specified key, but do not create
        /// the future for delayed wake up. Used in tests that do not
        /// care about the delayed wake up.
        fn must_pop(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) -> Box<LockWaitEntry> {
            let (mut entries, f) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                None,
            );
            assert_eq!(entries.len(), 1);
            assert!(f.is_none());
            entries.pop().unwrap()
        }

        fn must_pop_none(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) {
            let (entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                Some(1),
            );
            assert!(entries.is_empty());
            assert!(future.is_none());
        }

        fn must_pop_with_delayed_notify(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) -> (Box<LockWaitEntry>, DelayedNotifyAllFuture) {
            let (mut entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                Some(50),
            );
            assert_eq!(entries.len(), 1);
            (entries.pop().unwrap(), future.unwrap())
        }

        fn must_pop_with_no_delayed_notify(
            &self,
            key: &[u8],
            conflicting_start_ts: impl Into<TimeStamp>,
            conflicting_commit_ts: impl Into<TimeStamp>,
        ) -> Box<LockWaitEntry> {
            let (mut entries, future) = self.pop_for_waking_up_impl(
                &Key::from_raw(key),
                conflicting_start_ts.into(),
                conflicting_commit_ts.into(),
                Some(50),
            );
            assert_eq!(entries.len(), 1);
            assert!(future.is_none());
            entries.pop().unwrap()
        }

        fn get_delayed_notify_id(&self, key: &[u8]) -> Option<u64> {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .unwrap()
                .delayed_notify_all_state
                .as_ref()
                .map(|(id, ..)| *id)
        }

        fn get_queue_length_of_key(&self, key: &[u8]) -> usize {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .map_or(0, |v| v.queue.len())
        }

        fn pending_upgrader(&self, key: &[u8]) -> Option<PendingUpgrader> {
            self.inner
                .queue_map
                .get(&Key::from_raw(key))
                .and_then(|v| v.pending_upgrader)
        }
    }

    impl LockWaitEntry {
        fn check_key(&self, expected_key: &[u8]) -> &Self {
            assert_eq!(self.key, Key::from_raw(expected_key));
            self
        }

        fn check_shared(&self, expected: bool) -> &Self {
            assert_eq!(self.is_shared_lock, expected);
            self
        }

        fn check_start_ts(&self, expected_start_ts: impl Into<TimeStamp>) -> &Self {
            assert_eq!(self.parameters.start_ts, expected_start_ts.into());
            self
        }
    }

    fn expect_write_conflict(
        err: &StorageError,
        expect_conflict_start_ts: impl Into<TimeStamp>,
        expect_conflict_commit_ts: impl Into<TimeStamp>,
    ) {
        match &*err.0 {
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::WriteConflict {
                    conflict_start_ts,
                    conflict_commit_ts,
                    ..
                },
            )))) => {
                assert_eq!(*conflict_start_ts, expect_conflict_start_ts.into());
                assert_eq!(*conflict_commit_ts, expect_conflict_commit_ts.into());
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    fn expect_lock_upgrade_conflict(
        err: &StorageError,
        expect_start_ts: impl Into<TimeStamp>,
        expect_owner_start_ts: impl Into<TimeStamp>,
        expect_key: &[u8],
        expect_reason: kvrpcpb::LockUpgradeConflictReason,
    ) {
        match &*err.0 {
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::LockUpgradeConflict {
                    start_ts,
                    owner_start_ts,
                    key,
                    reason,
                },
            )))) => {
                assert_eq!(*start_ts, expect_start_ts.into());
                assert_eq!(*owner_start_ts, expect_owner_start_ts.into());
                assert_eq!(key, expect_key);
                assert_eq!(*reason, expect_reason);
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    fn expect_shared_lock_lost(
        err: &StorageError,
        expect_start_ts: impl Into<TimeStamp>,
        expect_key: &[u8],
    ) {
        match &*err.0 {
            StorageErrorInner::Txn(TxnError(box TxnErrorInner::Mvcc(MvccError(
                box MvccErrorInner::SharedLockLost { start_ts, key },
            )))) => {
                assert_eq!(*start_ts, expect_start_ts.into());
                assert_eq!(key, expect_key);
            }
            e => panic!("unexpected error: {:?}", e),
        }
    }

    #[test]
    fn test_simple_push_pop() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);
        assert_eq!(queues.is_empty(), true);

        queues.mock_lock_wait(b"k1", 10, 5, false);
        queues.mock_lock_wait(b"k2", 11, 5, false);
        assert_eq!(queues.entry_count(), 2);
        assert_eq!(queues.is_empty(), false);

        queues
            .must_pop(b"k1", 5, 6)
            .check_key(b"k1")
            .check_start_ts(10);
        queues.must_pop_none(b"k1", 5, 6);
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 1);
        assert_eq!(queues.is_empty(), false);

        queues
            .must_pop(b"k2", 5, 6)
            .check_key(b"k2")
            .check_start_ts(11);
        queues.must_pop_none(b"k2", 5, 6);
        queues.must_not_contain_key(b"k2");
        assert_eq!(queues.entry_count(), 0);
        assert_eq!(queues.is_empty(), true);
    }

    #[test]
    fn test_popping_priority() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait(b"k1", 10, 5, false);
        queues.mock_lock_wait(b"k1", 20, 5, false);
        queues.mock_lock_wait(b"k1", 12, 5, false);
        queues.mock_lock_wait(b"k1", 13, 5, false);
        // Duplication is possible considering network issues and RPC retrying.
        queues.mock_lock_wait(b"k1", 12, 5, false);
        assert_eq!(queues.entry_count(), 5);

        // Ordered by start_ts
        for &expected_start_ts in &[10u64, 12, 12, 13, 20] {
            queues
                .must_pop(b"k1", 5, 6)
                .check_key(b"k1")
                .check_start_ts(expected_start_ts);
        }

        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_removing_by_token() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait(b"k1", 10, 5, false);
        let token11 = queues.mock_lock_wait(b"k1", 11, 5, false).token;
        queues.mock_lock_wait(b"k1", 12, 5, false);
        let token13 = queues.mock_lock_wait(b"k1", 13, 5, false).token;
        queues.mock_lock_wait(b"k1", 14, 5, false);
        assert_eq!(queues.get_queue_length_of_key(b"k1"), 5);
        assert_eq!(queues.entry_count(), 5);

        queues
            .remove_by_token(&Key::from_raw(b"k1"), token11)
            .unwrap()
            .check_key(b"k1")
            .check_start_ts(11);
        queues
            .remove_by_token(&Key::from_raw(b"k1"), token13)
            .unwrap()
            .check_key(b"k1")
            .check_start_ts(13);
        assert_eq!(queues.get_queue_length_of_key(b"k1"), 3);
        assert_eq!(queues.entry_count(), 3);

        // Removing not-existing entry takes no effect.
        assert!(
            queues
                .remove_by_token(&Key::from_raw(b"k1"), token11)
                .is_none()
        );
        assert!(
            queues
                .remove_by_token(&Key::from_raw(b"k2"), token11)
                .is_none()
        );
        assert_eq!(queues.get_queue_length_of_key(b"k1"), 3);
        assert_eq!(queues.entry_count(), 3);

        queues.must_pop(b"k1", 5, 6).check_start_ts(10);
        queues.must_pop(b"k1", 5, 6).check_start_ts(12);
        queues.must_pop(b"k1", 5, 6).check_start_ts(14);
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_dropping_cancelled_entries() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        let h10 = queues.mock_lock_wait(b"k1", 10, 5, false);
        let h11 = queues.mock_lock_wait(b"k1", 11, 5, false);
        queues.mock_lock_wait(b"k1", 12, 5, false);
        let h13 = queues.mock_lock_wait(b"k1", 13, 5, false);
        queues.mock_lock_wait(b"k1", 14, 5, false);

        assert_eq!(queues.get_queue_length_of_key(b"k1"), 5);
        assert_eq!(queues.entry_count(), 5);

        h10.cancel();
        h11.cancel();
        h13.cancel();

        assert_eq!(queues.get_queue_length_of_key(b"k1"), 2);
        assert_eq!(queues.entry_count(), 2);

        for &expected_start_ts in &[12u64, 14] {
            queues
                .must_pop(b"k1", 5, 6)
                .check_start_ts(expected_start_ts);
        }
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[tokio::test]
    async fn test_delayed_notify_all() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait(b"k1", 8, 5, false);

        let handles1 = vec![
            queues.mock_lock_wait(b"k1", 11, 5, false),
            queues.mock_lock_wait(b"k1", 12, 5, false),
            queues.mock_lock_wait(b"k1", 13, 5, false),
        ];

        // Current queue: [8, 11, 12, 13]
        assert_eq!(queues.entry_count(), 4);

        let (entry, delay_wake_up_future) = queues.must_pop_with_delayed_notify(b"k1", 5, 6);
        entry.check_key(b"k1").check_start_ts(8);

        // Current queue: [11*, 12*, 13*] (Items marked with * means it has
        // legacy_wake_up_index less than that in KeyLockWaitState, so it might
        // be woken up when calling delayed_notify_all).
        assert_eq!(queues.entry_count(), 3);

        let handles2 = vec![
            queues.mock_lock_wait(b"k1", 14, 5, false),
            queues.mock_lock_wait(b"k1", 15, 5, true),
            queues.mock_lock_wait(b"k1", 16, 5, false),
        ];

        // Current queue: [11*, 12*, 13*, 14, 15, 16]
        assert_eq!(queues.entry_count(), 6);

        assert!(
            handles1[0]
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // Wakes up transaction 11 to 13, and cancels them.
        assert!(delay_wake_up_future.await.is_none());
        assert!(queues.get_delayed_notify_id(b"k1").is_none());
        handles1
            .into_iter()
            .for_each(|h| expect_write_conflict(&h.wait_for_result().unwrap_err().0, 5, 6));
        // 14 is not woken up.
        assert!(
            handles2[0]
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // Current queue: [14, 15, 16]
        assert_eq!(queues.entry_count(), 3);

        queues.mock_lock_wait(b"k1", 9, 5, false);
        // Current queue: [9, 14, 15, 16]
        assert_eq!(queues.entry_count(), 4);

        // 9 will be woken up and delayed wake up should be scheduled. After delaying,
        // 14 to 16 should be all woken up later if they are all not resumable.
        // However since 15 is resumable, it will only wake up 14 and return 15
        // through the result of the `delay_wake_up_future`.
        let (entry, delay_wake_up_future) = queues.must_pop_with_delayed_notify(b"k1", 7, 8);
        entry.check_key(b"k1").check_start_ts(9);

        // Current queue: [14*, 15*, 16*]
        assert_eq!(queues.entry_count(), 3);

        queues.mock_lock_wait(b"k1", 17, 5, false);
        let handle18 = queues.mock_lock_wait(b"k1", 18, 5, false);

        // Current queue: [14*, 15*, 16*, 17, 18]
        assert_eq!(queues.entry_count(), 5);

        // Wakes up 14, and stops at 15 which is resumable. Then, 15 should be returned
        // and the caller should be responsible for waking it up.
        let entry15 = delay_wake_up_future.await.unwrap();
        entry15.check_key(b"k1").check_start_ts(15);

        // Current queue: [16*, 17, 18]
        assert_eq!(queues.entry_count(), 3);

        let mut it = handles2.into_iter();
        // Receive 14.
        expect_write_conflict(&it.next().unwrap().wait_for_result().unwrap_err().0, 7, 8);
        // 15 is not woken up.
        assert!(
            it.next()
                .unwrap()
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
        // Neither did 16.
        let handle16 = it.next().unwrap();
        assert!(
            handle16
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        queues.must_have_next_entry(b"k1", 16);

        // Call delayed_notify_all when the key does not have
        // `delayed_notify_all_state`. This case may happen when the key is
        // removed and recreated in the map. Nothing would happen.
        assert!(queues.get_delayed_notify_id(b"k1").is_none());
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k1"), 1)
                .is_none()
        );
        queues.must_have_next_entry(b"k1", 16);
        assert!(
            handle16
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // Current queue: [16*, 17, 18]
        assert_eq!(queues.entry_count(), 3);

        let (entry, delayed_wake_up_future) = queues.must_pop_with_delayed_notify(b"k1", 7, 8);
        entry.check_key(b"k1").check_start_ts(16);
        queues.must_have_next_entry(b"k1", 17);
        let notify_id = queues.get_delayed_notify_id(b"k1").unwrap();
        // Call `delayed_notify_all` with a different ID. Nothing happens.
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k1"), notify_id - 1)
                .is_none()
        );
        queues.must_have_next_entry(b"k1", 17);

        // Current queue: [17*, 18*]
        assert_eq!(queues.entry_count(), 2);

        // Don't need to create new future if there already exists one for the key.
        let entry = queues.must_pop_with_no_delayed_notify(b"k1", 9, 10);
        entry.check_key(b"k1").check_start_ts(17);
        queues.must_have_next_entry(b"k1", 18);

        // Current queue: [18*]
        assert_eq!(queues.entry_count(), 1);

        queues.mock_lock_wait(b"k1", 19, 5, false);
        // Current queue: [18*, 19]
        assert_eq!(queues.entry_count(), 2);
        assert!(delayed_wake_up_future.await.is_none());
        // 18 will be cancelled with ts of the latest wake-up event.
        expect_write_conflict(&handle18.wait_for_result().unwrap_err().0, 9, 10);
        // Current queue: [19]
        assert_eq!(queues.entry_count(), 1);

        // Don't need to create new future if the queue is cleared.
        let entry = queues.must_pop_with_no_delayed_notify(b"k1", 9, 10);
        entry.check_key(b"k1").check_start_ts(19);
        // Current queue: empty
        assert_eq!(queues.entry_count(), 0);
        queues.must_not_contain_key(b"k1");

        // Calls delayed_notify_all on keys that not exists (maybe deleted due to
        // completely waking up). Nothing would happen.
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k1"), 1)
                .is_none()
        );
        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_pop_shared_group() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        assert_eq!(queues.entry_count(), 0);

        queues.mock_lock_wait_with_shared(b"k1", 10, 5, false, true);
        queues.mock_lock_wait_with_shared(b"k1", 11, 5, false, true);
        queues.mock_lock_wait_with_shared(b"k1", 12, 5, false, true);
        queues.mock_lock_wait_with_shared(b"k1", 20, 5, false, false);
        assert_eq!(queues.entry_count(), 4);

        let (entries, future) =
            queues.pop_for_waking_up_impl(&Key::from_raw(b"k1"), 5.into(), 6.into(), Some(50));
        assert_eq!(entries.len(), 3);
        let mut start_ts_set = vec![];
        for entry in &entries {
            entry.check_shared(true);
            start_ts_set.push(entry.parameters.start_ts.into_inner());
        }
        start_ts_set.sort();
        assert_eq!(start_ts_set, vec![10, 11, 12]);
        assert!(future.is_some());

        let (next_entries, next_future) =
            queues.pop_for_waking_up_impl(&Key::from_raw(b"k1"), 7.into(), 8.into(), Some(50));
        assert_eq!(next_entries.len(), 1);
        next_entries[0].check_shared(false).check_start_ts(20);
        assert!(next_future.is_none());

        queues.must_not_contain_key(b"k1");
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_shared_lock_upgrade_second_upgrader_records_conflict_metric() {
        let _metric_guard = LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let count_before = lock_upgrade_conflict_count("second_upgrader");
        let queues = LockWaitQueues::new(MockLockManager::new());

        let first = queues.mock_upgrade_wait(b"k-upgrade", 10, 5);
        let second = queues.mock_upgrade_wait(b"k-upgrade", 20, 5);

        assert_eq!(queues.get_queue_length_of_key(b"k-upgrade"), 1);
        let pending = queues.pending_upgrader(b"k-upgrade").unwrap();
        assert_eq!(pending.start_ts, 10.into());
        assert_eq!(pending.token, first.token);

        let err = second
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("second upgrader should not be queued")
            .unwrap_err();
        expect_lock_upgrade_conflict(
            &err.0,
            20,
            10,
            b"k-upgrade",
            kvrpcpb::LockUpgradeConflictReason::SecondUpgrader,
        );
        assert_eq!(
            lock_upgrade_conflict_count("second_upgrader"),
            count_before + 1.0
        );
        assert!(
            first
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_shared_lock_upgrade_duplicate_in_flight_records_conflict_metric() {
        let _metric_guard = LOCK_UPGRADE_CONFLICT_METRIC_TEST_MUTEX
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let count_before = lock_upgrade_conflict_count("duplicate_in_flight");
        let queues = LockWaitQueues::new(MockLockManager::new());

        let first = queues.mock_upgrade_wait(b"k-duplicate", 10, 5);
        let duplicate = queues.mock_upgrade_wait(b"k-duplicate", 10, 5);

        assert_eq!(queues.get_queue_length_of_key(b"k-duplicate"), 1);
        let pending = queues.pending_upgrader(b"k-duplicate").unwrap();
        assert_eq!(pending.start_ts, 10.into());
        assert_eq!(pending.token, first.token);

        let err = duplicate
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("duplicate upgrader should not be queued")
            .unwrap_err();
        expect_lock_upgrade_conflict(
            &err.0,
            10,
            10,
            b"k-duplicate",
            kvrpcpb::LockUpgradeConflictReason::DuplicateInFlight,
        );
        assert_eq!(
            lock_upgrade_conflict_count("duplicate_in_flight"),
            count_before + 1.0
        );
        assert!(
            first
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_delayed_notify_clears_pending_upgrader() {
        let queues = LockWaitQueues::new(MockLockManager::new());

        queues.mock_lock_wait(b"k-delayed-upgrader", 10, 5, false);
        let upgrader = queues.mock_upgrade_wait(b"k-delayed-upgrader", 20, 5);

        let (first, _delayed_notify) =
            queues.must_pop_with_delayed_notify(b"k-delayed-upgrader", 5, 6);
        first.check_start_ts(10);

        // This waiter is newer than the delayed batch, so it keeps the key state alive.
        queues.mock_lock_wait(b"k-delayed-upgrader", 30, 5, false);

        let notify_id = queues.get_delayed_notify_id(b"k-delayed-upgrader").unwrap();
        assert!(
            queues
                .delayed_notify_all(&Key::from_raw(b"k-delayed-upgrader"), notify_id)
                .is_none()
        );
        expect_write_conflict(&upgrader.wait_for_result().unwrap_err().0, 5, 6);

        assert!(queues.pending_upgrader(b"k-delayed-upgrader").is_none());

        let fresh_upgrader = queues.mock_upgrade_wait(b"k-delayed-upgrader", 20, 5);
        assert_eq!(queues.get_queue_length_of_key(b"k-delayed-upgrader"), 2);
        let pending = queues.pending_upgrader(b"k-delayed-upgrader").unwrap();
        assert_eq!(pending.start_ts, 20.into());
        assert_eq!(pending.token, fresh_upgrader.token);
        assert!(
            fresh_upgrader
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_confirmed_partial_shrink_updates_queue_without_refreshing_waiters() {
        let lock_mgr = MockLockManager::new();
        let queues = LockWaitQueues::new(lock_mgr.clone());
        let upgrader = queues.mock_upgrade_wait(b"k-partial-shrink", 10, 5);
        let waiter = queues.mock_lock_wait(b"k-partial-shrink", 30, 5, false);

        let durable_view = queues.make_shared_wrapper(b"k-partial-shrink", &[10, 20, 40]);
        queues.update_lock_wait(vec![durable_view]);
        let refresh_count = lock_mgr.update_wait_for_event_count();

        queues.apply_lock_state_updates(vec![lazy_shared_update(b"k-partial-shrink", &[10, 40])]);

        assert_shared_lock_holders(queues.current_lock(b"k-partial-shrink"), &[10, 40]);
        assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
        assert_eq!(queues.get_queue_length_of_key(b"k-partial-shrink"), 2);
        let pending = queues.pending_upgrader(b"k-partial-shrink").unwrap();
        assert_eq!(pending.start_ts, 10.into());
        assert_eq!(pending.token, upgrader.token);
        assert!(
            upgrader
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
        assert!(
            waiter
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_success_skips_materialization_after_last_waiter_cancels() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"k-canceled-after-filter";
        let waiter = queues.mock_lock_wait(key, 20, 5, false);
        let mut updates = vec![malformed_lazy_shared_update(key)];

        queues.retain_final_updates_for_waiting_keys(&mut updates);
        assert_eq!(updates.len(), 1);
        waiter.cancel();

        queues.apply_lock_state_updates(updates);
        assert_eq!(queues.entry_count(), 0);
        queues.must_not_contain_key(key);
    }

    #[test]
    fn test_success_materializes_shared_state_and_refreshes_ordinary_waiter() {
        let lock_mgr = MockLockManager::new();
        let queues = LockWaitQueues::new(lock_mgr.clone());
        let key = b"k-successful-holder-refresh";
        let waiter = queues.mock_lock_wait(key, 30, 5, false);
        let durable_view = queues.make_shared_wrapper(key, &[10, 20]);
        queues.update_lock_wait(vec![durable_view]);
        let refresh_count = lock_mgr.update_wait_for_event_count();

        queues.apply_lock_state_updates(vec![lazy_shared_update(key, &[10, 40])]);

        assert_shared_lock_holders(queues.current_lock(key), &[10, 40]);
        assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
        assert!(
            waiter
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_shared_lock_upgrade_pending_upgrader_gets_directed_retry_when_only_holder_remains() {
        let lock_mgr = MockLockManager::new();
        let queues = LockWaitQueues::new(lock_mgr.clone());
        let upgrader = queues.mock_upgrade_wait(b"k-ready", 10, 5);
        let waiter = queues.mock_lock_wait(b"k-ready", 20, 5, false);
        let refresh_count = lock_mgr.update_wait_for_event_count();

        queues.apply_lock_state_updates(vec![lazy_shared_update(b"k-ready", &[10])]);

        let err = upgrader
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("pending upgrader did not complete")
            .unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
        assert_eq!(queues.get_queue_length_of_key(b"k-ready"), 1);
        assert_eq!(
            queues.must_pop(b"k-ready", 30, 40).lock_wait_token,
            waiter.token
        );
    }

    #[test]
    fn test_pending_upgrader_reports_shared_lock_lost_on_wrapper_delete() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-delete", 10, 5);
        let waiter = queues.mock_lock_wait(b"k-delete", 20, 5, false);

        queues.apply_lock_state_updates(vec![lazy_deleted_update(b"k-delete")]);

        let err = upgrader
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("pending upgrader should be completed")
            .unwrap_err();
        expect_shared_lock_lost(&err.0, 10, b"k-delete");

        assert_eq!(queues.get_queue_length_of_key(b"k-delete"), 1);
        let popped = queues.must_pop(b"k-delete", 30, 40);
        assert_eq!(popped.lock_wait_token, waiter.token);
    }

    #[test]
    fn test_pending_upgrader_reports_shared_lock_lost_on_holder_removal() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-holder-removed", 10, 5);
        queues.apply_lock_state_updates(vec![lazy_shared_update(b"k-holder-removed", &[20])]);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_shared_lock_lost(&err.0, 10, b"k-holder-removed");
        assert!(queues.pending_upgrader(b"k-holder-removed").is_none());
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_pending_upgrader_reports_shared_lock_lost_on_non_shared_replacement() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-replaced", 10, 5);
        queues.apply_lock_state_updates(vec![lazy_exclusive_update(b"k-replaced", 20)]);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_shared_lock_lost(&err.0, 10, b"k-replaced");
        assert!(queues.pending_upgrader(b"k-replaced").is_none());
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_undetermined_lock_update_preserves_waiter_view_until_confirmed_update() {
        let lock_mgr = MockLockManager::new();
        let queues = LockWaitQueues::new(lock_mgr.clone());
        let upgrader = queues.mock_upgrade_wait(b"k-uncertain-present", 10, 5);
        let waiter = queues.mock_lock_wait(b"k-uncertain-present", 30, 5, false);

        let durable_view = queues.make_shared_wrapper(b"k-uncertain-present", &[10, 20]);
        queues.update_lock_wait(vec![durable_view.clone()]);
        let refresh_count = lock_mgr.update_wait_for_event_count();

        queues.retry_pending_upgraders(vec![lazy_shared_update(b"k-uncertain-present", &[10])]);

        let err = upgrader
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("pending upgrader should be retried")
            .unwrap_err();
        expect_write_conflict(&err.0, 0, 0);

        // An undetermined outcome only retries the transaction that can safely
        // re-read storage. It must leave the ordinary waiter's current-lock and
        // wait-for metadata on the last confirmed durable view, and must not
        // wake that waiter from an unconfirmed holder shrink.
        assert_eq!(queues.current_lock(b"k-uncertain-present"), durable_view);
        assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
        assert!(queues.pending_upgrader(b"k-uncertain-present").is_none());
        assert_eq!(queues.get_queue_length_of_key(b"k-uncertain-present"), 1);
        assert!(
            waiter
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );

        // A later confirmed event converges queue state and can drive a pending
        // upgrader. It must not replace the ordinary waiter's original detector and
        // cleanup snapshot.
        queues.apply_lock_state_updates(vec![lazy_shared_update(b"k-uncertain-present", &[10])]);
        assert_shared_lock_holders(queues.current_lock(b"k-uncertain-present"), &[10]);
        assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
        assert!(
            waiter
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
        assert_eq!(
            queues
                .must_pop(b"k-uncertain-present", 40, 0)
                .lock_wait_token,
            waiter.token
        );
    }

    #[test]
    fn test_undetermined_delete_retries_instead_of_returning_shared_lock_lost() {
        let lock_mgr = MockLockManager::new();
        let queues = LockWaitQueues::new(lock_mgr.clone());
        let upgrader = queues.mock_upgrade_wait(b"k-uncertain-delete", 10, 5);
        let waiter = queues.mock_lock_wait(b"k-uncertain-delete", 30, 5, false);
        let durable_view = queues.make_shared_wrapper(b"k-uncertain-delete", &[10, 20]);
        queues.update_lock_wait(vec![durable_view.clone()]);
        let refresh_count = lock_mgr.update_wait_for_event_count();

        queues.retry_pending_upgraders(vec![lazy_deleted_update(b"k-uncertain-delete")]);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert_eq!(queues.current_lock(b"k-uncertain-delete"), durable_view);
        assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
        assert_eq!(
            queues
                .must_pop(b"k-uncertain-delete", 40, 0)
                .lock_wait_token,
            waiter.token
        );
    }

    #[test]
    fn test_undetermined_outcome_retries_upgrader_without_materializing() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"k-undetermined-malformed";
        let upgrader = queues.mock_upgrade_wait(key, 10, 5);
        let ordinary_waiter = queues.mock_lock_wait(key, 30, 5, false);
        let durable_view = queues.make_shared_wrapper(key, &[10, 20]);
        queues.update_lock_wait(vec![durable_view.clone()]);
        let old_view = queues.current_lock(key);

        queues.retry_pending_upgraders(vec![malformed_lazy_shared_update(key)]);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert_eq!(queues.current_lock(key), old_view);
        assert_eq!(queues.current_lock(key), durable_view);
        assert_eq!(queues.entry_count(), 1);
        assert!(
            ordinary_waiter
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_malformed_holder_panics_before_mutating_waiter_state() {
        let unrelated_queues = LockWaitQueues::new(MockLockManager::new());
        let _unrelated_waiter = unrelated_queues.mock_lock_wait(b"unrelated", 20, 5, false);
        let mut unrelated_updates = vec![malformed_lazy_shared_update(b"malformed-unrelated")];
        unrelated_queues.retain_final_updates_for_waiting_keys(&mut unrelated_updates);
        assert!(unrelated_updates.is_empty());
        unrelated_queues.apply_lock_state_updates(unrelated_updates);

        let queues = LockWaitQueues::new(MockLockManager::new());
        let key = b"malformed-live";
        let waiter = queues.mock_lock_wait(key, 20, 5, false);
        let old_view = queues.current_lock(key);

        let panic = catch_unwind(AssertUnwindSafe(|| {
            queues.apply_lock_state_updates(vec![malformed_lazy_shared_update(key)]);
        }))
        .expect_err("live same-key waiter must expose malformed holder state");
        let message = panic_message(panic);
        assert!(
            message.contains(&format!("{:?}", key.to_vec())),
            "panic must identify the affected key: {}",
            message
        );
        assert_eq!(queues.current_lock(key), old_view);
        assert!(
            waiter
                .wait_for_result_timeout(Duration::from_millis(100))
                .is_none()
        );
    }

    #[test]
    fn test_undetermined_update_ignores_upgrader_removed_by_early_release() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-early-release", 10, 5);
        let popped = queues.must_pop(b"k-early-release", 20, 0);
        assert_eq!(popped.lock_wait_token, upgrader.token);

        queues.retry_pending_upgraders(vec![lazy_deleted_update(b"k-early-release")]);

        LockWaitQueues::<MockLockManager>::finish_pending_upgrader(
            popped,
            PendingUpgraderWakeupKind::Retry,
        );
        let err = upgrader.wait_for_result().unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert_eq!(queues.entry_count(), 0);
    }

    #[test]
    fn test_duplicate_undetermined_updates_retry_pending_upgrader_once() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"k-duplicate-uncertain", 10, 5);
        queues.retry_pending_upgraders(vec![
            lazy_shared_update(b"k-duplicate-uncertain", &[10]),
            lazy_shared_update(b"k-duplicate-uncertain", &[10]),
        ]);

        let err = upgrader.wait_for_result().unwrap_err();
        expect_write_conflict(&err.0, 0, 0);
        assert_eq!(queues.entry_count(), 0);
        queues.must_not_contain_key(b"k-duplicate-uncertain");
    }

    #[test]
    fn test_final_update_filter_drops_all_and_capacity_when_global_queue_empty() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let mut updates = Vec::with_capacity(4);
        updates.push(lazy_shared_update(b"key", &[10]));

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert!(updates.is_empty());
        assert_eq!(updates.capacity(), 0);
    }

    #[test]
    fn test_final_update_filter_drops_key_with_only_unrelated_waiter() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _waiter = queues.mock_lock_wait(b"unrelated", 20, 5, false);
        let mut updates = vec![lazy_shared_update(b"updated", &[10])];

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert!(updates.is_empty());
        assert_eq!(updates.capacity(), 0);
    }

    #[test]
    fn test_final_update_filter_retains_same_key_ordinary_waiter() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _waiter = queues.mock_lock_wait(b"key", 20, 5, false);
        let mut updates = vec![lazy_shared_update(b"key", &[10])];

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(update_keys(&updates), vec![b"key".to_vec()]);
    }

    #[test]
    fn test_final_update_filter_retains_same_key_pending_upgrader() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _upgrader = queues.mock_upgrade_wait(b"key", 10, 5);
        let mut updates = vec![lazy_shared_update(b"key", &[10])];

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(update_keys(&updates), vec![b"key".to_vec()]);
    }

    #[test]
    fn test_final_update_filter_retains_once_for_ordinary_and_upgrade_waiters() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _ordinary_waiter = queues.mock_lock_wait(b"key", 20, 5, false);
        let _upgrader = queues.mock_upgrade_wait(b"key", 10, 5);
        let mut updates = vec![lazy_shared_update(b"key", &[10, 20])];

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(queues.entry_count(), 2);
        assert_eq!(update_keys(&updates), vec![b"key".to_vec()]);
    }

    #[test]
    fn test_final_update_filter_drops_key_canceled_before_filtering() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let waiter = queues.mock_lock_wait(b"key", 20, 5, false);
        waiter.cancel();
        let mut updates = vec![lazy_shared_update(b"key", &[10])];

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(queues.entry_count(), 0);
        assert!(updates.is_empty());
        assert_eq!(updates.capacity(), 0);
    }

    #[test]
    fn test_final_update_filter_preserves_multi_key_final_occurrence_order() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _a_waiter = queues.mock_lock_wait(b"a", 20, 5, false);
        let _b_waiter = queues.mock_lock_wait(b"b", 20, 5, false);
        let mut updates = vec![
            lazy_shared_update(b"a", &[10]),
            lazy_shared_update(b"b", &[10]),
            lazy_shared_update(b"a", &[20]),
        ];

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(update_keys(&updates), vec![b"b".to_vec(), b"a".to_vec()]);
    }

    #[test]
    fn test_final_update_filter_keeps_only_final_deleted_then_present_state() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"key", 10, 5);
        let mut updates = vec![
            lazy_deleted_update(b"key"),
            lazy_shared_update(b"key", &[10]),
        ];

        queues.retain_final_updates_for_waiting_keys(&mut updates);
        assert_eq!(updates.len(), 1);
        queues.apply_lock_state_updates(updates);

        let result = upgrader
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("pending upgrader should receive the final present state")
            .unwrap_err();
        expect_write_conflict(&result.0, 0, 0);
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.pending_upgrader(b"key").is_none());
    }

    #[test]
    fn test_final_update_filter_keeps_only_final_present_then_deleted_state() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let upgrader = queues.mock_upgrade_wait(b"key", 10, 5);
        let mut updates = vec![
            lazy_shared_update(b"key", &[10]),
            lazy_deleted_update(b"key"),
        ];

        queues.retain_final_updates_for_waiting_keys(&mut updates);
        assert_eq!(updates.len(), 1);
        queues.apply_lock_state_updates(updates);

        let result = upgrader
            .wait_for_result_timeout(Duration::from_secs(1))
            .expect("pending upgrader should receive the final deleted state")
            .unwrap_err();
        expect_shared_lock_lost(&result.0, 10, b"key");
        assert_eq!(queues.entry_count(), 0);
        assert!(queues.pending_upgrader(b"key").is_none());
    }

    #[test]
    fn test_final_update_filter_nonadjacent_duplicates_check_interest_once() {
        let mut updates = vec![
            lazy_shared_update(b"a", &[10]),
            lazy_shared_update(b"b", &[10]),
            lazy_shared_update(b"a", &[20]),
        ];
        let mut calls = HashMap::new();

        LockWaitQueues::<MockLockManager>::retain_final_updates(&mut updates, |key| {
            *calls.entry(key.clone()).or_insert(0) += 1;
            true
        });

        assert_eq!(calls.get(&Key::from_raw(b"a")), Some(&1));
        assert_eq!(calls.get(&Key::from_raw(b"b")), Some(&1));
        assert_eq!(update_keys(&updates), vec![b"b".to_vec(), b"a".to_vec()]);
    }

    #[test]
    fn test_final_update_filter_rebuilds_sparse_result_with_retained_capacity() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _waiter = queues.mock_lock_wait(b"retained", 20, 5, false);
        let mut updates = Vec::with_capacity(16);
        updates.push(lazy_shared_update(b"dropped-1", &[10]));
        updates.push(lazy_shared_update(b"retained", &[10]));
        updates.push(lazy_shared_update(b"dropped-2", &[10]));
        updates.push(lazy_shared_update(b"dropped-3", &[10]));
        let original_capacity = updates.capacity();

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(update_keys(&updates), vec![b"retained".to_vec()]);
        assert_eq!(updates.capacity(), 1);
        assert!(updates.capacity() < original_capacity);
    }

    #[test]
    fn test_final_update_filter_keeps_original_allocation_when_every_update_is_retained() {
        let queues = LockWaitQueues::new(MockLockManager::new());
        let _a_waiter = queues.mock_lock_wait(b"a", 20, 5, false);
        let _b_waiter = queues.mock_lock_wait(b"b", 20, 5, false);
        let _c_waiter = queues.mock_lock_wait(b"c", 20, 5, false);
        let mut updates = Vec::with_capacity(4);
        updates.push(lazy_shared_update(b"a", &[10]));
        updates.push(lazy_shared_update(b"b", &[10]));
        updates.push(lazy_shared_update(b"c", &[10]));
        let original_ptr = updates.as_ptr();
        let original_capacity = updates.capacity();

        queues.retain_final_updates_for_waiting_keys(&mut updates);

        assert_eq!(updates.as_ptr(), original_ptr);
        assert_eq!(updates.capacity(), original_capacity);
        assert_eq!(
            update_keys(&updates),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
        );
    }
}
