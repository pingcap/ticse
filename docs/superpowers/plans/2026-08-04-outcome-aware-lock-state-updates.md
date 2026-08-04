# Outcome-aware lock state updates implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use
> superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Apply existing shared-wrapper state changes only after a successful
engine write, while safely retrying affected pending upgraders after an
undetermined result.

**Architecture:** `MvccTxn` emits mutually exclusive new-lock and
existing-wrapper notifications. The scheduler carries `lock_updates` to the
`WriteEvent::Finished` boundary and dispatches them by write outcome. The lock
waiting queue applies confirmed state, drops determined failures, and converts
undetermined state into a key-and-token-scoped `PessimisticRetry` without
installing untrusted metadata.

**Tech Stack:** Rust, TiKV transaction scheduler and MVCC types, DashMap-based
lock waiting queues, RaftKV write events, the `fail` crate, and cloud-engine
integration tests.

## Global constraints

Every task in this plan must preserve the following repository and design
requirements.

- Do not change the existing behavior or ordering of `released_locks`.
- Do not change the existing outcome handling of `new_acquired_locks`.
- Do not apply `lock_updates` at `Proposed` or `Committed`; only
  `WriteEvent::Finished` and the two explicit synthetic-success paths are
  completion boundaries.
- Treat a closed write event stream without `Finished` as unresolved: do not
  apply updates, retry pending upgraders, or release the latch.
- On an undetermined result, never install staged `current_lock`, never call
  `update_wait_for`, and never return `PessimisticLockNotFound`.
- Treat one `EngineResult` as the outcome of the entire `lock_updates` vector;
  do not infer or query a separate outcome for an individual key.
- The uncertainty callback must remove the waiter by both key and token, and no
  external callback may run while a DashMap guard is held.
- Add clear comments at every non-obvious boundary. Comments must explain the
  durability or ordering reason, not merely restate the code.
- Preserve all unrelated worktree changes. Never use Git to discard changes
  not created by this implementation.
- Add global-failpoint tests only under `tests/cloud_engine_failpoints/`.
- Run Cargo commands sequentially; never run more than one Cargo command at a
  time.
- Use signed-off commits (`git commit -s`).
- Run `make format`, `make clippy`, and `git diff --check` before completion.
  Treat every clippy warning as a failure.

---

## File map

The change stays within existing responsibilities and does not introduce a new
production module.

- Modify `src/storage/mvcc/txn.rs`: make new shared-wrapper notification and
  existing-wrapper mutation notification mutually exclusive; add focused unit
  tests.
- Modify `src/storage/lock_manager/mod.rs`: let `MockLockManager` count
  `UpdateWaitForEvent` values so the uncertainty path can prove it emits none.
- Modify `src/storage/lock_manager/lock_waiting_queue.rs`: add the
  key-and-token uncertainty retry API and its unit tests.
- Modify `src/storage/txn/scheduler.rs`: carry `lock_updates` through the write
  lifecycle and finalize them by the `EngineResult` while the key latch remains
  held.
- Modify `tests/cloud_engine_failpoints/cases/test_transaction.rs`: add real
  determined-failure and undetermined-result coverage using raw rollback RPCs.
- Do not modify `MAINTAINER_GUIDE.md`: the repository-wide cloud-engine guide
  does not currently describe transaction scheduler notification internals;
  the approved design document is the durable source for this local invariant.

---

### Task 1: Separate new-wrapper and mutation notifications

This task makes `MvccTxn` the single source of truth for which notification
channel represents a shared-lock write.

**Files:**

- Modify: `src/storage/mvcc/txn.rs:189-200`
- Test: `src/storage/mvcc/txn.rs` test module near the existing shared-lock
  lifecycle tests

**Interfaces:**

- Consumes: `MvccTxn::new`, `MvccTxn::put_shared_locks`,
  `MvccTxn::take_new_locks`, and `MvccTxn::take_lock_updates`.
- Produces: the invariant that `is_new == true` emits exactly one `new_locks`
  entry and no `LockStateUpdate`, while `is_new == false` emits exactly one
  `LockStateUpdate::Present` and no new-lock entry.

- [ ] **Step 1: Add a small shared-wrapper test fixture**

Add this helper inside the existing `txn.rs` test module, near the shared-lock
tests:

```rust
fn shared_locks_for_notification_test(start_ts: u64) -> SharedLocks {
    let mut shared_locks = SharedLocks::new();
    shared_locks
        .insert_lock(Lock::new(
            LockType::Pessimistic,
            format!("primary-{start_ts}").into_bytes(),
            start_ts.into(),
            3000,
            None,
            start_ts.into(),
            1,
            TimeStamp::zero(),
        ))
        .unwrap();
    shared_locks
}
```

- [ ] **Step 2: Write the failing new-wrapper routing test**

Add the following behavior test:

```rust
#[test]
fn test_new_shared_wrapper_uses_only_new_lock_notification() {
    let mut txn = MvccTxn::new(60.into(), ConcurrencyManager::new(TimeStamp::zero()));
    let shared_locks = shared_locks_for_notification_test(60);

    txn.put_shared_locks(Key::from_raw(b"k-new-shared-wrapper"), &shared_locks, true);

    assert!(txn.has_shared_lock_lifecycle());
    let new_locks = txn.take_new_locks();
    assert_eq!(new_locks.len(), 1);
    assert!(new_locks[0].is_shared_lock());
    assert!(txn.take_lock_updates().is_empty());
}
```

- [ ] **Step 3: Strengthen the existing-wrapper routing test**

Rename or split the existing `test_mvcc_txn_shared_lock_wrapper_updates` test
so that the `Present` behavior has this explicit shape:

```rust
#[test]
fn test_existing_shared_wrapper_uses_only_lock_state_update() {
    let mut txn = MvccTxn::new(60.into(), ConcurrencyManager::new(TimeStamp::zero()));
    let shared_locks = shared_locks_for_notification_test(60);

    txn.put_shared_locks(
        Key::from_raw(b"k-existing-shared-wrapper"),
        &shared_locks,
        false,
    );

    assert!(txn.has_shared_lock_lifecycle());
    assert!(txn.take_new_locks().is_empty());
    let updates = txn.take_lock_updates();
    assert_eq!(updates.len(), 1);
    assert!(matches!(&updates[0], LockStateUpdate::Present(info) if info.is_shared_lock()));
}
```

Keep the existing `put_pessimistic_lock_with_shared_lifecycle` test and the
`Deleted` assertion. They cover conversion to an ordinary wrapper and full
deletion, respectively.

- [ ] **Step 4: Run the two tests and confirm the new-wrapper test fails**

Run these commands sequentially:

```bash
cargo test --package tikv \
  storage::mvcc::txn::tests::test_new_shared_wrapper_uses_only_new_lock_notification
cargo test --package tikv \
  storage::mvcc::txn::tests::test_existing_shared_wrapper_uses_only_lock_state_update
```

Expected result before implementation: the new-wrapper test fails because
`put_shared_locks(..., true)` also appends `LockStateUpdate::Present`. The
existing-wrapper test should already pass or require only the planned rename.

- [ ] **Step 5: Route one constructed `LockInfo` to exactly one channel**

Replace the notification portion of `put_shared_locks` with:

```rust
pub(crate) fn put_shared_locks(
    &mut self,
    key: Key,
    shared_locks: &SharedLocks,
    is_new: bool,
) {
    self.mark_shared_lock_lifecycle();
    let lock_info = shared_locks
        .clone()
        .into_lock_info(key.to_raw().unwrap());

    // A newly created wrapper uses the existing new-lock notification. Only a
    // mutation of an already visible wrapper is an outcome-aware state update;
    // emitting both would give one write two conflicting completion contracts.
    if is_new {
        self.new_locks.push(lock_info);
    } else {
        self.lock_updates
            .push(LockStateUpdate::Present(lock_info));
    }

    let write = Modify::Put(CF_LOCK, key, shared_locks.to_bytes());
    self.write_size += write.size();
    self.modifies.push(write);
}
```

Retain the comment's explanation of why the branches are mutually exclusive.
Do not shorten it to a description such as “record the update.”

- [ ] **Step 6: Run all `MvccTxn` shared-lifecycle tests**

Run:

```bash
cargo test --package tikv storage::mvcc::txn::tests::test_mvcc_txn_
cargo test --package tikv \
  storage::mvcc::txn::tests::test_new_shared_wrapper_uses_only_new_lock_notification
cargo test --package tikv \
  storage::mvcc::txn::tests::test_existing_shared_wrapper_uses_only_lock_state_update
```

Expected result: all selected tests pass, including ordinary-lock conversion
and deletion coverage.

- [ ] **Step 7: Commit the notification invariant**

```bash
git add src/storage/mvcc/txn.rs
git commit -s -m "txn: separate shared lock state notifications"
```

---

### Task 2: Retry pending upgraders without applying uncertain state

This task gives the waiting queue one narrow operation for an undetermined
write result and proves that it does not mutate waiter metadata.

**Files:**

- Modify: `src/storage/lock_manager/mod.rs:175-225`
- Modify: `src/storage/lock_manager/lock_waiting_queue.rs:781-855`
- Test: `src/storage/lock_manager/lock_waiting_queue.rs` test module near the
  existing pending-upgrader tests

**Interfaces:**

- Consumes: `LockStateUpdate`, `PendingUpgrader`,
  `LockWaitQueues::remove_by_token`, and
  `LockWaitQueues::finish_pending_upgrader`.
- Produces:
  `pub fn retry_pending_upgraders(&self, updates: Vec<LockStateUpdate>)`, which
  uses updates only to identify keys and returns matching pending entries with
  `PendingUpgraderWakeupKind::Retry`.
- Produces test-only
  `MockLockManager::update_wait_for_event_count(&self) -> usize`.

- [ ] **Step 1: Make `MockLockManager` count waiter refresh events**

Extend the atomic import and the mock fields as follows:

```rust
atomic::{AtomicU64, AtomicUsize, Ordering},
```

```rust
pub struct MockLockManager {
    allocated_token: Arc<AtomicU64>,
    waiters: Arc<Mutex<HashMap<LockWaitToken, (KeyLockWaitInfo, CancellationCallback)>>>,
    update_wait_for_event_count: Arc<AtomicUsize>,
}
```

Initialize the field in `MockLockManager::new`:

```rust
update_wait_for_event_count: Arc::new(AtomicUsize::new(0)),
```

Record and expose the count:

```rust
fn update_wait_for(&self, updated_items: Vec<UpdateWaitForEvent>) {
    self.update_wait_for_event_count
        .fetch_add(updated_items.len(), Ordering::Relaxed);
}
```

```rust
pub fn update_wait_for_event_count(&self) -> usize {
    self.update_wait_for_event_count.load(Ordering::Relaxed)
}
```

This is test instrumentation only; do not add production metrics.

- [ ] **Step 2: Add lock-info inspection helpers to the queue test module**

Add these helpers to the existing test-only `impl LockWaitQueues<L>`:

```rust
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
```

- [ ] **Step 3: Write the failing `Present` uncertainty test**

Add:

```rust
#[test]
fn test_undetermined_lock_update_retries_without_installing_staged_state() {
    let lock_mgr = MockLockManager::new();
    let queues = LockWaitQueues::new(lock_mgr.clone());
    let upgrader = queues.mock_upgrade_wait(b"k-uncertain-present", 10, 5);
    let waiter = queues.mock_lock_wait(b"k-uncertain-present", 30, 5, false);

    let durable_view = queues.make_shared_wrapper(b"k-uncertain-present", &[10, 20]);
    queues.update_lock_wait(vec![durable_view.clone()]);
    let refresh_count = lock_mgr.update_wait_for_event_count();

    let staged = queues.make_shared_wrapper(b"k-uncertain-present", &[10]);
    queues.retry_pending_upgraders(vec![LockStateUpdate::Present(staged)]);

    let err = upgrader
        .wait_for_result_timeout(Duration::from_secs(1))
        .expect("pending upgrader should be retried")
        .unwrap_err();
    expect_write_conflict(&err.0, 0, 0);
    assert_eq!(queues.current_lock(b"k-uncertain-present"), durable_view);
    assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
    assert!(queues.pending_upgrader(b"k-uncertain-present").is_none());
    assert_eq!(queues.get_queue_length_of_key(b"k-uncertain-present"), 1);
    assert_eq!(
        queues.must_pop(b"k-uncertain-present", 40, 0).lock_wait_token,
        waiter.token
    );
}
```

The ordinary waiter intentionally keeps the per-key state alive after the
upgrader is removed so the test can inspect `current_lock`.

- [ ] **Step 4: Write the failing `Deleted`, token-miss, and duplicate tests**

Add these three focused tests:

```rust
#[test]
fn test_undetermined_delete_retries_instead_of_returning_not_found() {
    let lock_mgr = MockLockManager::new();
    let queues = LockWaitQueues::new(lock_mgr.clone());
    let upgrader = queues.mock_upgrade_wait(b"k-uncertain-delete", 10, 5);
    let waiter = queues.mock_lock_wait(b"k-uncertain-delete", 30, 5, false);
    let durable_view = queues.make_shared_wrapper(b"k-uncertain-delete", &[10, 20]);
    queues.update_lock_wait(vec![durable_view.clone()]);
    let refresh_count = lock_mgr.update_wait_for_event_count();

    queues.retry_pending_upgraders(vec![LockStateUpdate::Deleted(Key::from_raw(
        b"k-uncertain-delete",
    ))]);

    let err = upgrader.wait_for_result().unwrap_err();
    expect_write_conflict(&err.0, 0, 0);
    assert_eq!(queues.current_lock(b"k-uncertain-delete"), durable_view);
    assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
    assert_eq!(
        queues.must_pop(b"k-uncertain-delete", 40, 0).lock_wait_token,
        waiter.token
    );
}

#[test]
fn test_undetermined_update_ignores_upgrader_removed_by_early_release() {
    let queues = LockWaitQueues::new(MockLockManager::new());
    let upgrader = queues.mock_upgrade_wait(b"k-early-release", 10, 5);
    let popped = queues.must_pop(b"k-early-release", 20, 0);
    assert_eq!(popped.lock_wait_token, upgrader.token);

    queues.retry_pending_upgraders(vec![LockStateUpdate::Deleted(Key::from_raw(
        b"k-early-release",
    ))]);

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
    let staged = queues.make_shared_wrapper(b"k-duplicate-uncertain", &[10]);

    queues.retry_pending_upgraders(vec![
        LockStateUpdate::Present(staged.clone()),
        LockStateUpdate::Present(staged),
    ]);

    let err = upgrader.wait_for_result().unwrap_err();
    expect_write_conflict(&err.0, 0, 0);
    assert_eq!(queues.entry_count(), 0);
    queues.must_not_contain_key(b"k-duplicate-uncertain");
}
```

- [ ] **Step 5: Run the four tests and confirm the API is missing**

Run one filtered command:

```bash
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_undetermined
```

Then run the duplicate case separately:

```bash
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_duplicate_undetermined_updates_retry_pending_upgrader_once
```

Expected result before implementation: compilation fails because
`retry_pending_upgraders` does not exist.

- [ ] **Step 6: Implement the narrow uncertainty API**

Add this public method next to `apply_lock_state_updates`:

```rust
/// Retries pending lock upgraders affected by an undetermined engine write.
///
/// The staged holder state is deliberately ignored because the write may or
/// may not have reached storage. The scheduler still holds the writer's
/// same-key latch, so a returned `PessimisticRetry` cannot re-read the key until
/// that write has finished. Missing tokens are expected when an earlier
/// release, cancellation, timeout, or queue replacement consumed the entry.
pub fn retry_pending_upgraders(&self, updates: Vec<LockStateUpdate>) {
    let mut pending_retries = Vec::new();

    for update in updates {
        let key = match update {
            LockStateUpdate::Present(lock_info) => Key::from_raw(lock_info.get_key()),
            LockStateUpdate::Deleted(key) => key,
        };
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
```

Keep both comment blocks. They document the uncertainty rule, latch guarantee,
token race, and external-callback locking constraint.

- [ ] **Step 7: Run the new queue tests**

Run sequentially:

```bash
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_undetermined
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_duplicate_undetermined_updates_retry_pending_upgrader_once
```

Expected result: all new cases pass; the `Present` and `Deleted` cases observe
no additional `UpdateWaitForEvent` values.

- [ ] **Step 8: Run the existing successful-outcome queue tests**

Run:

```bash
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_shared_lock_upgrade_pending_upgrader_gets_directed_retry_when_only_holder_remains
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_shared_lock_upgrade_pending_upgrader_gets_not_found_before_wrapper_release
```

Expected result: both pass, proving that confirmed state still performs the
targeted retry and confirmed not-found completion.

- [ ] **Step 9: Commit the queue operation and test instrumentation**

```bash
git add src/storage/lock_manager/mod.rs \
  src/storage/lock_manager/lock_waiting_queue.rs
git commit -s -m "txn: retry lock upgrader on uncertain state"
```

---

### Task 3: Finalize lock state updates from the engine result

This task moves the authoritative update from the pre-write phase to the
completion boundary and validates the behavior against real determined and
undetermined RaftKV results.

**Files:**

- Modify: `src/storage/txn/scheduler.rs:1305-1407`
- Modify: `src/storage/txn/scheduler.rs:1557-1564`
- Modify: `src/storage/txn/scheduler.rs:1733-2165`
- Test: `tests/cloud_engine_failpoints/cases/test_transaction.rs`

**Interfaces:**

- Consumes:
  `LockWaitQueues::apply_lock_state_updates(Vec<LockStateUpdate>)`,
  `LockWaitQueues::retry_pending_upgraders(Vec<LockStateUpdate>)`, and
  `Scheduler::is_undetermined_error(&tikv_kv::Error) -> bool`.
- Produces:
  `Scheduler::on_lock_state_updates_finished(Vec<LockStateUpdate>,
  &EngineResult<()>)`.
- Changes the private `Scheduler::on_write_finished` signature to carry
  `lock_updates: Vec<LockStateUpdate>` immediately after
  `new_acquired_locks`.

- [ ] **Step 1: Add the failpoint test imports**

Extend the imports in `test_transaction.rs` with the exact types used by the
new helpers:

```rust
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, TryRecvError},
    },
    thread,
    time::Duration,
};

use kvproto::{
    deadlock::WaitForEntry,
    kvrpcpb::{
        self, ApiVersion, Context, GetLockWaitInfoRequest, Op,
        PessimisticRollbackRequest, WriteConflictReason,
    },
    tikvpb::TikvClient,
};
use txn_types::TimeStamp;
```

Merge these imports with the file's existing `std` and `kvproto` imports rather
than adding duplicate `use` statements.

- [ ] **Step 2: Add reusable shared-lock and raw-RPC helpers**

Add the following helpers after `scan_locks_in_range`:

```rust
fn new_shared_lock_test_cluster() -> (ServerCluster, ClusterClient) {
    let cluster = ServerCluster::new(alloc_node_id_vec(1), |_, cfg| {
        cfg.pessimistic_txn.pipelined = false;
    });
    cluster.wait_region_replicated(&[], 1);
    let mut client = cluster.new_client();
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&i_to_key(0)).unwrap();
    client.split_keyspace(keyspace_id);
    (cluster, client)
}

fn acquire_shared_secondary(
    client: &mut ClusterClient,
    primary: &[u8],
    shared_key: &[u8],
    start_ts: TimeStamp,
    for_update_ts: TimeStamp,
) {
    let (_, primary_errors) = client
        .kv_pessimistic_lock(
            primary.to_vec().into(),
            vec![primary.to_vec().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(primary_errors.is_empty(), "{primary_errors:?}");
    let (_, shared_errors) = client
        .kv_shared_pessimistic_lock(
            primary.to_vec().into(),
            vec![shared_key.to_vec().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert!(shared_errors.is_empty(), "{shared_errors:?}");
}

fn mark_shared_wrapper_shrink_only(
    client: &mut ClusterClient,
    primary: &[u8],
    shared_key: &[u8],
    start_ts: TimeStamp,
    for_update_ts: TimeStamp,
) {
    let (_, errors) = client
        .kv_pessimistic_lock(
            primary.to_vec().into(),
            vec![shared_key.to_vec().into()],
            start_ts,
            3000,
            for_update_ts,
            None,
        )
        .unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].has_conflict(), "{errors:?}");
    assert_eq!(
        errors[0].get_conflict().get_reason(),
        WriteConflictReason::PessimisticRetry
    );
}

fn raw_pessimistic_rollback(
    client: &mut ClusterClient,
    key: &[u8],
    start_ts: TimeStamp,
    for_update_ts: TimeStamp,
) -> kvrpcpb::PessimisticRollbackResponse {
    let region_id = client.get_region_id(key);
    let ctx = client.new_rpc_ctx(region_id, key).unwrap();
    let kv_client = client.get_kv_client(ctx.get_peer().get_store_id());
    let mut req = PessimisticRollbackRequest::default();
    req.set_context(ctx);
    req.set_keys(vec![key.to_vec()].into());
    req.set_start_version(start_ts.into_inner());
    req.set_for_update_ts(for_update_ts.into_inner());
    kv_client.kv_pessimistic_rollback(&req).unwrap()
}
```

The raw rollback helper is mandatory: `ClusterClient` retries region errors and
would hide the single failed write outcome that the test must observe.

- [ ] **Step 3: Add durable-holder and wait-entry observation helpers**

Add:

```rust
fn must_shared_lock_holders(
    client: &mut ClusterClient,
    key: &[u8],
    end_key: &[u8],
    expected: &[TimeStamp],
) {
    let max_ts = client.get_ts().into_inner();
    let locks = scan_locks_in_range(client, key, end_key, max_ts, 10);
    assert_eq!(locks.len(), 1, "locks {locks:?}");
    assert_eq!(locks[0].get_lock_type(), Op::SharedLock);
    let mut actual = locks[0]
        .get_shared_lock_infos()
        .iter()
        .map(|holder| holder.get_lock_version())
        .collect::<Vec<_>>();
    actual.sort_unstable();
    let mut expected = expected
        .iter()
        .map(|ts| ts.into_inner())
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

fn get_lock_wait_info_entries(
    client: &ClusterClient,
    store_id: u64,
    keyspace_id: u32,
) -> Vec<WaitForEntry> {
    let kv_client = client.get_kv_client(store_id);
    let mut ctx = Context::default();
    ctx.set_api_version(ApiVersion::V2);
    ctx.set_keyspace_id(keyspace_id);
    let mut req = GetLockWaitInfoRequest::default();
    req.set_context(ctx);
    kv_client
        .get_lock_wait_info(&req)
        .unwrap()
        .take_entries()
        .into_vec()
}

fn wait_for_lock_wait_entry(
    client: &ClusterClient,
    store_id: u64,
    keyspace_id: u32,
    key: &[u8],
    should_exist: bool,
) {
    let mut last_entries = Vec::new();
    for _ in 0..50 {
        last_entries = get_lock_wait_info_entries(client, store_id, keyspace_id);
        let exists = last_entries.iter().any(|entry| entry.key == key);
        if exists == should_exist {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "wait-entry state did not become {should_exist} for {key:?}: {last_entries:?}"
    );
}

fn assert_pessimistic_retry(errors: &[kvrpcpb::KeyError]) {
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].has_conflict(), "{errors:?}");
    assert_eq!(
        errors[0].get_conflict().get_reason(),
        WriteConflictReason::PessimisticRetry
    );
}

fn assert_pessimistic_lock_not_found(errors: &[kvrpcpb::KeyError]) {
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(
        errors[0].get_abort().contains("PessimisticLockNotFound"),
        "{errors:?}"
    );
}
```

- [ ] **Step 4: Write the determined-failure test before scheduler changes**

Add
`test_shared_lock_upgrade_waits_for_partial_shrink_write_success`. Its complete
control flow should be:

```rust
#[test]
fn test_shared_lock_upgrade_waits_for_partial_shrink_write_success() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_shared_lock_test_cluster();
    let shared_key = i_to_key(600);
    let shared_key_end = i_to_key(601);
    let primary_u = i_to_key(610);
    let primary_h = i_to_key(611);
    let start_u = client.get_ts();
    let for_update_u = client.get_ts();
    let start_h = client.get_ts();
    let for_update_h = client.get_ts();

    // Create two real shared holders, including valid normal primary locks.
    acquire_shared_secondary(
        &mut client,
        &primary_u,
        &shared_key,
        start_u,
        for_update_u,
    );
    acquire_shared_secondary(
        &mut client,
        &primary_h,
        &shared_key,
        start_h,
        for_update_h,
    );
    mark_shared_wrapper_shrink_only(
        &mut client,
        &primary_u,
        &shared_key,
        start_u,
        for_update_u,
    );

    // The second U upgrade installs the pending upgrader instead of returning
    // the first shrink-only retry again.
    let mut upgrade_client = client.clone();
    let upgrade_key = shared_key.clone();
    let upgrade_primary = primary_u.clone();
    let (upgrade_tx, upgrade_rx) = mpsc::sync_channel(1);
    let upgrade_task = thread::spawn(move || {
        let result = upgrade_client.kv_pessimistic_lock(
            upgrade_primary.into(),
            vec![upgrade_key.into()],
            start_u,
            3000,
            for_update_u,
            Some(30_000),
        );
        upgrade_tx.send(result).unwrap();
    });
    let store_id = client.get_stores()[0];
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&shared_key).unwrap();
    wait_for_lock_wait_entry(&client, store_id, keyspace_id, &shared_key, true);

    // A determined RaftKV failure must leave both durable and in-memory holder
    // views unchanged; in particular, it must not consume the pending U.
    let failure = FailpointGuard::new().cfg("raftkv_early_error_report", "return");
    let failed = raw_pessimistic_rollback(
        &mut client,
        &shared_key,
        start_h,
        for_update_h,
    );
    assert!(failed.has_region_error(), "{failed:?}");
    assert!(
        failed.get_region_error().has_region_not_found(),
        "{failed:?}"
    );
    must_shared_lock_holders(
        &mut client,
        &shared_key,
        &shared_key_end,
        &[start_u, start_h],
    );
    assert_matches!(upgrade_rx.try_recv(), Err(TryRecvError::Empty));
    wait_for_lock_wait_entry(&client, store_id, keyspace_id, &shared_key, true);

    // Once the retry succeeds, the confirmed holder shrink is allowed to issue
    // the targeted retry and remove the wait entry.
    drop(failure);
    let succeeded = raw_pessimistic_rollback(
        &mut client,
        &shared_key,
        start_h,
        for_update_h,
    );
    assert!(!succeeded.has_region_error(), "{succeeded:?}");
    assert!(succeeded.get_errors().is_empty(), "{succeeded:?}");
    must_shared_lock_holders(
        &mut client,
        &shared_key,
        &shared_key_end,
        &[start_u],
    );
    let (_, errors) = upgrade_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("pending upgrade should finish after successful shrink")
        .unwrap();
    assert_pessimistic_retry(&errors);
    upgrade_task.join().unwrap();
    wait_for_lock_wait_entry(&client, store_id, keyspace_id, &shared_key, false);
    cluster.stop();
}
```

- [ ] **Step 5: Write the undetermined-result test before scheduler changes**

Add
`test_undetermined_holder_removal_retries_pending_upgrader`. Reuse the same
setup with distinct keys and then execute this outcome-specific body:

```rust
#[test]
fn test_undetermined_holder_removal_retries_pending_upgrader() {
    test_util::init_log_for_test();
    let (mut cluster, mut client) = new_shared_lock_test_cluster();
    let shared_key = i_to_key(620);
    let shared_key_end = i_to_key(621);
    let primary_u = i_to_key(630);
    let primary_h = i_to_key(631);
    let start_u = client.get_ts();
    let for_update_u = client.get_ts();
    let start_h = client.get_ts();
    let for_update_h = client.get_ts();

    // Create the durable wrapper, mark it shrink-only, and install pending U.
    acquire_shared_secondary(
        &mut client,
        &primary_u,
        &shared_key,
        start_u,
        for_update_u,
    );
    acquire_shared_secondary(
        &mut client,
        &primary_h,
        &shared_key,
        start_h,
        for_update_h,
    );
    mark_shared_wrapper_shrink_only(
        &mut client,
        &primary_u,
        &shared_key,
        start_u,
        for_update_u,
    );
    let mut upgrade_client = client.clone();
    let upgrade_key = shared_key.clone();
    let upgrade_primary = primary_u.clone();
    let (upgrade_tx, upgrade_rx) = mpsc::sync_channel(1);
    let upgrade_task = thread::spawn(move || {
        let result = upgrade_client.kv_pessimistic_lock(
            upgrade_primary.into(),
            vec![upgrade_key.into()],
            start_u,
            3000,
            for_update_u,
            Some(30_000),
        );
        upgrade_tx.send(result).unwrap();
    });
    let store_id = client.get_stores()[0];
    let keyspace_id = api_version::ApiV2::get_u32_keyspace_id_by_key(&shared_key).unwrap();
    wait_for_lock_wait_entry(&client, store_id, keyspace_id, &shared_key, true);

    // The apply succeeds but its callback reports uncertainty. The staged {H}
    // state must not directly turn pending U into a transaction-fatal result.
    let failure =
        FailpointGuard::new().cfg("applied_cb_return_undetermined_err", "return()");
    let response = raw_pessimistic_rollback(
        &mut client,
        &shared_key,
        start_u,
        for_update_u,
    );
    assert!(response.has_region_error(), "{response:?}");
    assert!(
        response.get_region_error().has_undetermined_result(),
        "{response:?}"
    );
    assert_eq!(
        response
            .get_region_error()
            .get_undetermined_result()
            .get_message(),
        ASYNC_WRITE_CALLBACK_DROPPED_ERR_MSG
    );
    drop(failure);
    must_shared_lock_holders(
        &mut client,
        &shared_key,
        &shared_key_end,
        &[start_h],
    );

    let (_, errors) = upgrade_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("undetermined write should retry pending upgrader")
        .unwrap();
    assert_pessimistic_retry(&errors);
    upgrade_task.join().unwrap();
    wait_for_lock_wait_entry(&client, store_id, keyspace_id, &shared_key, false);

    // The retry runs after the writer releases the same-key latch and now
    // derives the accurate not-found result from durable state.
    let (_, errors) = client
        .kv_pessimistic_lock(
            primary_u.clone().into(),
            vec![shared_key.clone().into()],
            start_u,
            3000,
            for_update_u,
            None,
        )
        .unwrap();
    assert_pessimistic_lock_not_found(&errors);
    cluster.stop();
}
```

- [ ] **Step 6: Run both failpoint tests and confirm the old ordering fails**

Run sequentially:

```bash
cargo test --package tests --test cloud_engine_failpoints \
  --features failpoints,testexport \
  test_shared_lock_upgrade_waits_for_partial_shrink_write_success -- --nocapture
cargo test --package tests --test cloud_engine_failpoints \
  --features failpoints,testexport \
  test_undetermined_holder_removal_retries_pending_upgrader -- --nocapture
```

Expected result before scheduler implementation:

- The determined test observes the pending upgrade complete too early because
  `{U}` is applied before the failed write.
- The undetermined test receives a not-found error based on staged `{H}` rather
  than `PessimisticRetry`.

- [ ] **Step 7: Import `LockStateUpdate` and extend `on_write_finished`**

Change the scheduler MVCC import to include `LockStateUpdate`:

```rust
mvcc::{
    Error as MvccError, ErrorInner as MvccErrorInner, LockStateUpdate,
    ReleasedLock,
},
```

Add this argument immediately after `new_acquired_locks`:

```rust
lock_updates: Vec<LockStateUpdate>,
```

After `let tctx = self.inner.dequeue_task_context(cid);`, add:

```rust
// Dequeuing removes scheduler bookkeeping but does not release `tctx.lock`.
// Finalize wrapper state while that same-key latch is still held, before any
// callback can cause a retry or the normal latch-release path can run.
self.on_lock_state_updates_finished(lock_updates, &result);
```

This call must remain outside `if let Some(cb) = tctx.cb`, because pipelined or
async-apply responses may already have consumed the writer callback.

- [ ] **Step 8: Replace the pre-write helper with outcome dispatch**

Replace `on_lock_state_updates` with:

```rust
fn on_lock_state_updates_finished(
    &self,
    lock_updates: Vec<LockStateUpdate>,
    write_result: &EngineResult<()>,
) {
    if lock_updates.is_empty() || self.inner.lock_wait_queues.is_empty() {
        return;
    }

    match write_result {
        Ok(()) => self
            .inner
            .lock_wait_queues
            .apply_lock_state_updates(lock_updates),
        Err(err) if Self::is_undetermined_error(err) => {
            // Either the old or new wrapper may be durable. Do not install the
            // staged holder set or infer lock loss; retry only the affected
            // pending upgrader so its next MVCC read determines the truth.
            self.inner
                .lock_wait_queues
                .retry_pending_upgraders(lock_updates);
        }
        Err(_) => {
            // A determined failure did not make the staged wrapper mutation
            // durable, so retaining the waiting queue's previous view is the
            // only state transition required.
        }
    }
}
```

Do not log keys or add a metric on the token-miss path.

- [ ] **Step 9: Carry the owned vector to every completion call**

Delete this pre-write application:

```rust
if !lock_updates.is_empty() {
    scheduler.on_lock_state_updates(lock_updates);
}
```

Immediately before the unchanged early `released_locks` handling, add:

```rust
// `released_locks` are retry hints: the same-key latch prevents a retried
// command from reading until this writer finishes, so a failed release simply
// re-reads the old lock. `lock_updates` are stronger because they can install
// holder metadata or complete a pending upgrader; keep them owned until the
// engine supplies a `Finished` outcome.
```

Pass `lock_updates` immediately after `new_acquired_locks` in all three calls:

```rust
scheduler.on_write_finished(
    cid,
    pr,
    Ok(()),
    lock_guards,
    false,
    false,
    new_acquired_locks,
    lock_updates,
    known_txn_status,
    tag,
);
```

Apply the same argument position to the in-memory synthetic-success call and
the `WriteEvent::Finished(res)` call. Move the vector; do not clone it and do
not add it to `TaskContext`.

Keep `on_acquired_locks_finished(new_acquired_locks)` in its existing position
after the writer callback. Its behavior on write errors is explicitly outside
this change.

- [ ] **Step 10: Expand the closed-stream invariant comment**

Replace the comment after the write-event loop with:

```rust
// A closed stream without `Finished` leaves the write outcome unknown. Keep
// the task context and its latches in place: applying staged lock state could
// publish a write that never happened, while retrying a pending upgrader and
// releasing the latch could let it read before an in-flight write settles.
```

Do not add cleanup code after this comment.

- [ ] **Step 11: Run the new failpoint tests after implementation**

Run the two commands from Step 6 sequentially.

Expected result: both pass. The determined failure keeps the pending upgrader
installed, and the undetermined result returns retry before the subsequent
MVCC read returns accurate not-found.

- [ ] **Step 12: Run focused unit and integration regressions**

Run sequentially:

```bash
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_shared_lock_upgrade_
cargo test --package tests --test cloud_engine --features testexport \
  test_shared_lock_upgrade_fast_path_and_first_retry -- --nocapture
cargo test --package tests --test cloud_engine_failpoints \
  --features failpoints,testexport test_undetermined_write_err -- --nocapture
cargo test --package tests --test cloud_engine_failpoints \
  --features failpoints,testexport test_raftkv_early_error_report -- --nocapture
```

Expected result: all pass. The first command retains confirmed retry/not-found
behavior, the cloud-engine test preserves the successful upgrade path, and the
existing failpoint tests preserve generic error mapping.

- [ ] **Step 13: Review the critical comments as part of correctness**

Before committing, inspect the diff and confirm that all five explanations are
present and accurate:

- `put_shared_locks`: why new and existing wrappers use mutually exclusive
  channels.
- pre-write `released_locks`: why retry hints remain early while
  `lock_updates` wait.
- `on_write_finished`: why dequeue is not latch release and why finalization
  precedes callbacks.
- outcome helper and queue API: why undetermined state is not applied and why
  key + token retry is safe.
- closed event stream: why neither latch release nor uncertainty retry is
  allowed without `Finished`.

Do not replace these comments with shorter comments that only describe the
next statement.

- [ ] **Step 14: Commit scheduler wiring and failpoint coverage**

```bash
git add src/storage/txn/scheduler.rs \
  tests/cloud_engine_failpoints/cases/test_transaction.rs
git commit -s -m "txn: finalize lock state after write outcome"
```

---

### Task 4: Run the final quality gate

This task verifies the complete change as one unit and ensures formatting or
lint corrections do not weaken the documented invariants.

**Files:**

- Verify: all five modified Rust files from Tasks 1-3
- Verify: `docs/superpowers/specs/2026-08-04-lock-state-update-write-outcome-design.md`
- Verify: this implementation plan

**Interfaces:**

- Consumes: the three signed-off implementation commits from Tasks 1-3.
- Produces: a formatted, warning-free, targeted-test-verified branch with no
  unrelated changes.

- [ ] **Step 1: Run all newly added unit tests sequentially**

```bash
cargo test --package tikv \
  storage::mvcc::txn::tests::test_new_shared_wrapper_uses_only_new_lock_notification
cargo test --package tikv \
  storage::mvcc::txn::tests::test_existing_shared_wrapper_uses_only_lock_state_update
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_undetermined
cargo test --package tikv \
  storage::lock_manager::lock_waiting_queue::tests::test_duplicate_undetermined_updates_retry_pending_upgrader_once
```

Expected result: every command passes.

- [ ] **Step 2: Run both new failpoint tests sequentially**

```bash
cargo test --package tests --test cloud_engine_failpoints \
  --features failpoints,testexport \
  test_shared_lock_upgrade_waits_for_partial_shrink_write_success -- --nocapture
cargo test --package tests --test cloud_engine_failpoints \
  --features failpoints,testexport \
  test_undetermined_holder_removal_retries_pending_upgrader -- --nocapture
```

Expected result: both commands pass without relying on unbounded sleeps or
transparent client retries.

- [ ] **Step 3: Run the existing shared-lock regression**

```bash
cargo test --package tests --test cloud_engine --features testexport \
  test_shared_lock_upgrade_fast_path_and_first_retry -- --nocapture
```

Expected result: the successful fast path and first shrink-only retry still
pass for both pipelined settings.

- [ ] **Step 4: Format the repository**

```bash
make format
```

Expected result: the command exits successfully. Inspect `git status --short`
afterward and keep only formatting changes in the files touched by this plan.
Do not discard unrelated user changes.

- [ ] **Step 5: Run clippy**

```bash
make clippy
```

Expected result: the command exits successfully with no warnings. Fix every
warning introduced by these changes and rerun `make format` followed by
`make clippy` if a fix changes Rust code.

- [ ] **Step 6: Check whitespace, scope, and final comments**

```bash
git diff --check
git status --short
git diff -- src/storage/mvcc/txn.rs \
  src/storage/lock_manager/mod.rs \
  src/storage/lock_manager/lock_waiting_queue.rs \
  src/storage/txn/scheduler.rs \
  tests/cloud_engine_failpoints/cases/test_transaction.rs
```

Expected result: `git diff --check` prints nothing; status contains no
unexpected path; the diff retains all five critical rationale comments from
Task 3 Step 13.

- [ ] **Step 7: Commit only quality-gate corrections, if any were needed**

If formatting or clippy required changes, stage only the files changed by this
plan and create one signed-off correction commit:

```bash
git add src/storage/mvcc/txn.rs \
  src/storage/lock_manager/mod.rs \
  src/storage/lock_manager/lock_waiting_queue.rs \
  src/storage/txn/scheduler.rs \
  tests/cloud_engine_failpoints/cases/test_transaction.rs
git commit -s -m "txn: address lock state update checks"
```

If the worktree is already clean after the quality gate, do not create an empty
commit.

- [ ] **Step 8: Record the handoff evidence**

Capture the final commit list and concise change summary:

```bash
git log --oneline -5
git status --short
```

The implementation handoff must report each targeted test command, formatting
result, clippy result, final commit hashes, and any check that could not run.
