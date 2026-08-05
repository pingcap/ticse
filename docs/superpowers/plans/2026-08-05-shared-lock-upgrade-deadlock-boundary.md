# Shared-lock upgrade deadlock boundary Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use
> superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use
> checkbox (`- [ ]`) syntax for tracking.

**Goal:** Prevent shared-lock upgrade from creating orphan or self-referential
deadlock edges while preserving the deadlock behavior that ordinary waiters
had before upgrade support.

**Architecture:** Pass the existing `is_lock_upgrade` classification from the
transaction scheduler to the server lock manager, register every upgrade
waiter with the waiter manager, and omit detector registration for that waiter.
Keep confirmed shared-wrapper state inside `LockWaitQueues` so it can drive
pending-upgrader completion without replacing ordinary waiter snapshots.

**Tech Stack:** Rust, TiKV storage and server lock managers, futures workers,
`DashMap`, Cargo unit and integration tests, and failpoints.

## Global constraints

The implementation must satisfy these constraints in every task.

- Treat `WriteResultLockInfo::is_lock_upgrade` as the only source of upgrade
  classification at the server boundary.
- Register upgrade waits with the waiter manager so timeout, cancellation,
  diagnostics, accounting, and directed completion continue to work.
- Do not register any deadlock-detector edge for an upgrade waiter.
- Preserve detector registration and cleanup for ordinary non-first waiters.
- Keep confirmed `LockStateUpdate` values authoritative for queue state and
  pending-upgrader completion.
- Do not publish confirmed shared-wrapper mutations as
  `UpdateWaitForEvent` values.
- Keep the generic `new_acquired_locks -> update_lock_wait` path unchanged.
- Do not change detector algorithms, `LockInfoExt`, RPCs, protobufs, or
  persisted formats.
- Do not invoke callbacks or lock-manager schedulers while holding a
  `DashMap` guard.
- Preserve key-and-token removal for directed pending-upgrader completion.
- Run Cargo commands sequentially. Do not run the complete workspace test
  suite.
- Use `git commit -s` for every implementation commit.
- Run `make format` before every implementation commit and run `make clippy`
  before final handoff.

The approved design is
[Shared-lock upgrade deadlock-detection boundary][spec].

## File map

The implementation modifies existing files only. Keep each file's current
responsibility.

- `src/storage/lock_manager/mod.rs`: Extend the storage lock-manager trait and
  test mock with the upgrade classification.
- `src/storage/txn/scheduler.rs`: Forward the classification after a queue
  entry is accepted, and unit-test the true upgrade path.
- `src/storage/mod.rs`: Extend storage test proxies and verify that ordinary
  waits forward `false`.
- `src/server/lock_manager/mod.rs`: Consume the classification, skip detector
  registration for upgrades, and add end-to-end worker regressions.
- `src/storage/lock_manager/lock_waiting_queue.rs`: Stop broadcasting
  confirmed shared-holder state and test both blocked and ready upgraders.
- `src/server/lock_manager/waiter_manager.rs`: Correct the maintenance comment
  without changing wait-table behavior.

Do not modify these files:

- `src/server/lock_manager/deadlock.rs`
- `components/txn_types/src/lock.rs`
- Any protobuf definition or generated protobuf source
- `src/storage/mvcc/txn.rs`

---

### Task 1: Propagate the upgrade classification to the server boundary

This task makes the already-computed classification available to the server
lock manager. The server implementation accepts the value as
`_is_lock_upgrade` in this task so behavior remains unchanged until Task 2.

**Files:**

- Modify: `src/storage/lock_manager/mod.rs:141-264`
- Modify: `src/storage/txn/scheduler.rs:1427-1490`
- Test: `src/storage/txn/scheduler.rs:2630-2840`
- Modify: `src/storage/mod.rs:6458-6582`
- Test: `src/storage/mod.rs:6730-6825`
- Modify: `src/server/lock_manager/mod.rs:248-292`
- Modify direct test calls: `src/server/lock_manager/mod.rs:380-570`

**Interfaces:**

- Consumes:
  `WriteResultLockInfo { is_lock_upgrade: bool, .. }` from
  `src/storage/txn/commands/mod.rs`.
- Produces:
  `LockManager::wait_for(..., is_first_lock: bool,
  is_lock_upgrade: bool, timeout: Option<WaitTimeout>, ...)`.
- Produces for Task 2: The server implementation receives an explicit Boolean
  and no longer needs to infer upgrade status from `LockInfo`.

- [ ] **Step 1: Add a failing scheduler propagation test**

Add this test next to the existing scheduler tests that install a pending
upgrader. It constructs `WriteResultLockInfo` through its production
constructor, invokes `on_wait_for_lock`, and checks the value recorded by
`MockLockManager`.

```rust
#[test]
fn test_on_wait_for_lock_forwards_upgrade_classification() {
    let (scheduler, _engine) = new_test_scheduler();
    let key = Key::from_raw(b"upgrade-wait-classification");
    let start_ts = TimeStamp::new(10);

    let cid = scheduler.inner.gen_id();
    let cmd =
        commands::Pause::new(vec![key.clone()], 0, Context::default()).cmd;
    let tctx = scheduler.inner.new_task_context(
        Task::new(
            cid,
            TrackerToken::default(),
            TraceContext::default(),
            cmd,
        ),
        SchedulerTaskCallback::NormalRequestCallback(
            StorageCallback::PessimisticLock(Box::new(|_| ())),
        ),
        None,
    );
    assert!(
        scheduler
            .inner
            .get_task_slot(cid)
            .insert(cid, tctx)
            .is_none()
    );

    let mut holder = kvrpcpb::LockInfo::default();
    holder.set_key(key.to_raw().unwrap());
    holder.set_lock_version(start_ts.into_inner());
    holder.set_lock_type(kvrpcpb::Op::PessimisticLock);

    let mut wrapper = kvrpcpb::LockInfo::default();
    wrapper.set_key(key.to_raw().unwrap());
    wrapper.set_lock_type(kvrpcpb::Op::SharedLock);
    wrapper.set_shared_lock_infos(vec![holder].into());

    let parameters = PessimisticLockParameters {
        primary: b"upgrade-primary".to_vec(),
        start_ts,
        for_update_ts: 11.into(),
        wait_timeout: Some(WaitTimeout::Default),
        ..Default::default()
    };
    let lock_info = WriteResultLockInfo::new(
        wrapper,
        parameters,
        key,
        false,
        false,
    );
    assert!(lock_info.is_lock_upgrade);

    scheduler.on_wait_for_lock(
        &Context::default(),
        cid,
        lock_info,
        TrackerToken::default(),
    );

    let tokens = scheduler.inner.lock_mgr.get_all_tokens();
    assert_eq!(tokens.len(), 1);
    let token = *tokens.iter().next().unwrap();
    assert_eq!(scheduler.inner.lock_mgr.is_lock_upgrade(token), Some(true));
    scheduler.inner.lock_mgr.simulate_timeout_all();
}
```

- [ ] **Step 2: Run the new test and verify that it fails**

Run:

```bash
cargo test --package tikv --lib \
  test_on_wait_for_lock_forwards_upgrade_classification
```

Expected: compilation fails because `MockLockManager` has no
`is_lock_upgrade` accessor and the trait boundary does not carry the new
argument.

- [ ] **Step 3: Extend the storage lock-manager interface and test mock**

Insert `is_lock_upgrade` immediately after `is_first_lock` in the trait. Keep
the argument order identical in every implementation.

```rust
fn wait_for(
    &self,
    token: LockWaitToken,
    region_id: u64,
    region_epoch: RegionEpoch,
    term: u64,
    start_ts: TimeStamp,
    wait_info: KeyLockWaitInfo,
    is_first_lock: bool,
    is_lock_upgrade: bool,
    timeout: Option<WaitTimeout>,
    cancel_callback: CancellationCallback,
    diag_ctx: DiagnosticContext,
);
```

Update the trait documentation with this policy:

```rust
/// If this wait is a shared-lock upgrade, it remains visible to the waiter
/// manager but does not participate in deadlock detection.
```

Change the mock waiter value to a private named structure so the Boolean is
not hidden in a tuple.

```rust
struct MockWaiter {
    wait_info: KeyLockWaitInfo,
    is_lock_upgrade: bool,
    cancel_callback: CancellationCallback,
}

#[derive(Clone)]
pub struct MockLockManager {
    allocated_token: Arc<AtomicU64>,
    waiters: Arc<Mutex<HashMap<LockWaitToken, MockWaiter>>>,
    update_wait_for_event_count: Arc<AtomicUsize>,
}
```

Record the value in `MockLockManager::wait_for`:

```rust
self.waiters
    .lock()
    .insert(
        token,
        MockWaiter {
            wait_info,
            is_lock_upgrade,
            cancel_callback,
        },
    );
```

Update timeout destructuring to ignore the middle Boolean:

```rust
for (_, waiter) in map.drain() {
    let error = MvccError::from(MvccErrorInner::KeyIsLocked(
        waiter.wait_info.lock_info,
    ));
    (waiter.cancel_callback)(StorageError::from(TxnError::from(error)));
}
```

```rust
if let Some(waiter) = self.waiters.lock().remove(&token) {
    let error = MvccError::from(MvccErrorInner::KeyIsLocked(
        waiter.wait_info.lock_info,
    ));
    (waiter.cancel_callback)(StorageError::from(TxnError::from(error)));
}
```

Add this test-only accessor:

```rust
#[cfg(test)]
pub fn is_lock_upgrade(&self, token: LockWaitToken) -> Option<bool> {
    self.waiters
        .lock()
        .get(&token)
        .map(|waiter| waiter.is_lock_upgrade)
}
```

- [ ] **Step 4: Forward the value from the scheduler**

Capture the Boolean before `make_lock_waiting` consumes `lock_info`:

```rust
let is_first_lock = lock_info.parameters.is_first_lock;
let is_lock_upgrade = lock_info.is_lock_upgrade;
let wait_timeout = lock_info.parameters.wait_timeout;
```

Pass it only after `push_lock_wait` returns `true`:

```rust
self.inner.lock_mgr.wait_for(
    wait_token,
    ctx.get_region_id(),
    ctx.get_region_epoch().clone(),
    ctx.get_term(),
    start_ts,
    wait_info,
    is_first_lock,
    is_lock_upgrade,
    wait_timeout,
    lock_req_ctx.get_callback_for_cancellation(),
    diag_ctx,
);
```

Do not move registration above `push_lock_wait`. A synchronously rejected
second upgrader must never reach either manager.

- [ ] **Step 5: Update every remaining trait implementation and direct call**

Add `is_lock_upgrade: bool` to `ProxyLockMgr::wait_for` and its `Msg::WaitFor`
variant, then forward it in the message:

```rust
WaitFor {
    token: LockWaitToken,
    region_id: u64,
    region_epoch: RegionEpoch,
    term: u64,
    start_ts: TimeStamp,
    wait_info: KeyLockWaitInfo,
    is_first_lock: bool,
    is_lock_upgrade: bool,
    timeout: Option<WaitTimeout>,
    cancel_callback: CancellationCallback,
    diag_ctx: DiagnosticContext,
},
```

Add `_is_lock_upgrade: bool` to
`DumpWaitForEntriesLockMgr::wait_for`. Add `_is_lock_upgrade: bool` to the
server `LockManager` implementation for this task. Insert `false` after the
`is_first_lock` argument in every direct server test call.

Extend `validate_wait_for_lock_msg` to destructure and verify the ordinary
classification:

```rust
assert!(is_first_lock);
assert!(!is_lock_upgrade);
assert_eq!(timeout, Some(WaitTimeout::Millis(100)));
```

- [ ] **Step 6: Run the propagation tests**

Run these commands sequentially:

```bash
cargo test --package tikv --lib \
  test_on_wait_for_lock_forwards_upgrade_classification
cargo test --package tikv --lib validate_wait_for_lock_msg
```

Expected: both tests pass. The first observes `true`, and the existing storage
message test observes `false`.

- [ ] **Step 7: Format and commit the interface change**

Run:

```bash
make format
git diff --check
git add src/storage/lock_manager/mod.rs \
  src/storage/txn/scheduler.rs \
  src/storage/mod.rs \
  src/server/lock_manager/mod.rs
git commit -s -m "feat(lock-manager): propagate lock upgrade wait flag"
```

Expected: formatting and diff checks pass, and the commit contains only the
interface propagation and its tests.

---

### Task 2: Keep upgrade waits out of the deadlock detector

This task changes server behavior and proves both sides of the boundary. An
upgrade waiter remains registered and removable, while an ordinary waiter
still detects a real cycle. A second regression proves that removing an
ordinary shared waiter cleans every edge from its original holder snapshot.

**Files:**

- Modify: `src/server/lock_manager/mod.rs:248-292`
- Test: `src/server/lock_manager/mod.rs:329-575`

**Interfaces:**

- Consumes from Task 1: `is_lock_upgrade: bool` in
  `LockManager::wait_for`.
- Produces: `should_detect_deadlock = !is_first_lock && !is_lock_upgrade`.
- Preserves: Unconditional waiter-manager registration for every accepted
  request with a timeout.

- [ ] **Step 1: Add deterministic worker barriers and a shared-waiter helper**

Add these helpers to the server lock-manager test module. They avoid negative
assertions based on sleeps.

```rust
fn wait_for_detector(lock_mgr: &LockManager) {
    let (tx, rx) = std::sync::mpsc::channel();
    lock_mgr
        .detector_scheduler
        .validate(Box::new(move |_| tx.send(()).unwrap()));
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
}

fn wait_for_waiter_manager(lock_mgr: &LockManager) {
    let (tx, rx) = std::sync::mpsc::channel();
    lock_mgr
        .waiter_mgr_scheduler
        .validate(Box::new(move |_| tx.send(()).unwrap()));
    rx.recv_timeout(Duration::from_secs(1)).unwrap();
}

fn new_shared_test_waiter(
    waiter_ts: TimeStamp,
    holder_tss: &[u64],
    key: &[u8],
) -> WaiterCtx {
    let (mut waiter, mut wrapper, future) =
        new_test_waiter_with_key(waiter_ts, TimeStamp::zero(), key);
    wrapper.set_lock_type(kvproto::kvrpcpb::Op::SharedLock);
    wrapper.set_shared_lock_infos(
        holder_tss
            .iter()
            .map(|holder_ts| {
                let mut holder = kvproto::kvrpcpb::LockInfo::default();
                holder.set_key(key.to_vec());
                holder.set_primary_lock(key.to_vec());
                holder.set_lock_version(*holder_ts);
                holder.set_lock_type(kvproto::kvrpcpb::Op::PessimisticLock);
                holder
            })
            .collect::<Vec<_>>()
            .into(),
    );
    waiter.wait_info.lock_info = wrapper.clone();
    (waiter, wrapper, future)
}
```

- [ ] **Step 2: Add the failing upgrade-cycle regression**

Register `H -> U`, then register `U` as an upgrade waiter on a wrapper that
contains both `U` and `H`. Synchronize both workers before removing the
upgrade waiter. With the current implementation, `upgrade_future` receives a
deadlock error instead of closing without a value.

```rust
#[test]
fn test_lock_upgrade_skips_deadlock_detection() {
    let lock_mgr = start_lock_manager();

    let (holder_waiter, _, holder_future) =
        new_test_waiter_with_key(20.into(), 10.into(), b"other-key");
    let holder_token = lock_mgr.allocate_token();
    lock_mgr.wait_for(
        holder_token,
        1,
        RegionEpoch::default(),
        1,
        holder_waiter.start_ts,
        holder_waiter.wait_info,
        false,
        false,
        Some(WaitTimeout::Default),
        holder_waiter.cancel_callback,
        DiagnosticContext::default(),
    );
    wait_for_detector(&lock_mgr);

    let (upgrade_waiter, _, upgrade_future) =
        new_shared_test_waiter(10.into(), &[10, 20], b"shared-key");
    let upgrade_token = lock_mgr.allocate_token();
    lock_mgr.wait_for(
        upgrade_token,
        1,
        RegionEpoch::default(),
        1,
        upgrade_waiter.start_ts,
        upgrade_waiter.wait_info,
        false,
        true,
        Some(WaitTimeout::Default),
        upgrade_waiter.cancel_callback,
        DiagnosticContext::default(),
    );
    wait_for_detector(&lock_mgr);
    wait_for_waiter_manager(&lock_mgr);

    lock_mgr.remove_lock_wait(upgrade_token);
    assert!(block_on(upgrade_future).is_err());

    lock_mgr.remove_lock_wait(holder_token);
    assert!(block_on(holder_future).is_err());
    assert!(!lock_mgr.has_waiter());
}
```

- [ ] **Step 3: Add the ordinary shared-snapshot cleanup regression**

Register `W -> {A, B}`, remove `W`, and then try `A -> W` and `B -> W`.
Neither candidate wait can form a cycle after cleanup.

```rust
#[test]
fn test_removing_shared_waiter_cleans_all_original_holder_edges() {
    let lock_mgr = start_lock_manager();

    let (shared_waiter, _, shared_future) =
        new_shared_test_waiter(30.into(), &[10, 20], b"shared-key");
    let shared_token = lock_mgr.allocate_token();
    lock_mgr.wait_for(
        shared_token,
        1,
        RegionEpoch::default(),
        1,
        shared_waiter.start_ts,
        shared_waiter.wait_info,
        false,
        false,
        Some(WaitTimeout::Default),
        shared_waiter.cancel_callback,
        DiagnosticContext::default(),
    );
    wait_for_detector(&lock_mgr);

    lock_mgr.remove_lock_wait(shared_token);
    assert!(block_on(shared_future).is_err());
    wait_for_waiter_manager(&lock_mgr);
    wait_for_detector(&lock_mgr);

    for holder_ts in [10, 20] {
        let (candidate, _, candidate_future) = new_test_waiter_with_key(
            holder_ts.into(),
            30.into(),
            b"cycle-probe",
        );
        let token = lock_mgr.allocate_token();
        lock_mgr.wait_for(
            token,
            1,
            RegionEpoch::default(),
            1,
            candidate.start_ts,
            candidate.wait_info,
            false,
            false,
            Some(WaitTimeout::Default),
            candidate.cancel_callback,
            DiagnosticContext::default(),
        );
        wait_for_detector(&lock_mgr);
        wait_for_waiter_manager(&lock_mgr);

        lock_mgr.remove_lock_wait(token);
        assert!(block_on(candidate_future).is_err());
        wait_for_waiter_manager(&lock_mgr);
        wait_for_detector(&lock_mgr);
    }

    assert!(!lock_mgr.has_waiter());
}
```

- [ ] **Step 4: Run the regressions before changing behavior**

Run:

```bash
cargo test --package tikv --lib \
  test_lock_upgrade_skips_deadlock_detection
cargo test --package tikv --lib \
  test_removing_shared_waiter_cleans_all_original_holder_edges
```

Expected: the upgrade test fails because the detector processes `U -> U` or
the `U -> H -> U` cycle. The ordinary cleanup characterization test passes.

- [ ] **Step 5: Gate detector registration with the explicit flag**

Rename `_is_lock_upgrade` to `is_lock_upgrade` and keep waiter-manager
registration before the detector decision:

```rust
self.waiter_mgr_scheduler.wait_for(
    token,
    region_id,
    region_epoch,
    term,
    start_ts,
    wait_info.clone(),
    timeout,
    cancel_callback,
    diag_ctx.clone(),
);

// Complete maintenance of an upgrade waiter's dynamic shared-holder graph is
// outside the version-1 scope. Keep it in the waiter manager for progress and
// diagnostics, but omit detector registration to avoid self and stale edges.
let should_detect_deadlock = !is_first_lock && !is_lock_upgrade;
if should_detect_deadlock {
    self.detector_scheduler
        .detect(start_ts, wait_info, diag_ctx);
}
```

Do not add the flag to `Waiter`, waiter-manager tasks, or
`UpdateWaitForEvent`.

- [ ] **Step 6: Run the server lock-manager tests**

Run these commands sequentially:

```bash
cargo test --package tikv --lib \
  test_lock_upgrade_skips_deadlock_detection
cargo test --package tikv --lib \
  test_removing_shared_waiter_cleans_all_original_holder_edges
cargo test --package tikv --lib test_single_lock_manager
```

Expected: all tests pass. `test_single_lock_manager` confirms that ordinary
non-first waits still detect cycles and first-lock waits still skip detection.

- [ ] **Step 7: Format and commit the detector-boundary change**

Run:

```bash
make format
git diff --check
git add src/server/lock_manager/mod.rs
git commit -s -m "fix(lock-manager): skip deadlock detection for upgrades"
```

Expected: the commit contains the one production condition, deterministic
worker helpers, the upgrade regression, and the original-snapshot cleanup
regression.

---

### Task 3: Keep confirmed shared-wrapper updates queue-local

This task removes the state broadcast that can split an ordinary waiter's
cleanup snapshot from its registered detector edges. Confirmed state continues
to update `current_lock` and complete only the matching pending upgrader.

**Files:**

- Modify: `src/storage/lock_manager/lock_waiting_queue.rs:781-855`
- Test: `src/storage/lock_manager/lock_waiting_queue.rs:1700-1810`
- Modify comment: `src/server/lock_manager/waiter_manager.rs:352-381`

**Interfaces:**

- Consumes: `Vec<LockStateUpdate>` finalized by the scheduler's existing
  outcome-aware path.
- Produces: Updated `current_lock` plus zero or more
  `(Key, LockWaitToken, PendingUpgraderWakeupKind)` completions.
- Removes: `LockStateUpdate -> UpdateWaitForEvent` publication.
- Preserves: `update_lock_wait(Vec<LockInfo>)` for generic
  `new_acquired_locks` events.

- [ ] **Step 1: Add the failing three-holder partial-shrink test**

Add this test next to the existing pending-upgrader outcome tests. It verifies
that `{U, H1, H2} -> {U, H2}` updates queue state, leaves both requests
pending, and emits no waiter refresh.

```rust
#[test]
fn test_confirmed_partial_shrink_updates_queue_without_refreshing_waiters() {
    let lock_mgr = MockLockManager::new();
    let queues = LockWaitQueues::new(lock_mgr.clone());
    let upgrader = queues.mock_upgrade_wait(b"k-partial-shrink", 10, 5);
    let waiter = queues.mock_lock_wait(b"k-partial-shrink", 30, 5, false);

    let durable_view =
        queues.make_shared_wrapper(b"k-partial-shrink", &[10, 20, 40]);
    queues.update_lock_wait(vec![durable_view]);
    let refresh_count = lock_mgr.update_wait_for_event_count();

    let confirmed_view =
        queues.make_shared_wrapper(b"k-partial-shrink", &[10, 40]);
    queues.apply_lock_state_updates(vec![LockStateUpdate::Present(
        confirmed_view.clone(),
    )]);

    assert_eq!(queues.current_lock(b"k-partial-shrink"), confirmed_view);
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
```

- [ ] **Step 2: Make ready and uncertain confirmations retain snapshots**

Extend the existing sole-holder directed-retry test with an ordinary waiter
and a refresh-count assertion. Replace its setup and final queue assertion
with this form:

```rust
let lock_mgr = MockLockManager::new();
let queues = LockWaitQueues::new(lock_mgr.clone());
let upgrader = queues.mock_upgrade_wait(b"k-ready", 10, 5);
let waiter = queues.mock_lock_wait(b"k-ready", 20, 5, false);
let refresh_count = lock_mgr.update_wait_for_event_count();

let mut lock_info = queues.make_lock_info_pb(b"k-ready", 0);
lock_info.set_lock_type(kvrpcpb::Op::SharedLock);
let mut holder = queues.make_lock_info_pb(b"k-ready", 10);
holder.set_lock_type(kvrpcpb::Op::PessimisticLock);
lock_info.set_shared_lock_infos(vec![holder].into());

queues.apply_lock_state_updates(vec![LockStateUpdate::Present(lock_info)]);

let err = upgrader
    .wait_for_result_timeout(Duration::from_secs(1))
    .expect("pending upgrader did not complete")
    .unwrap_err();
expect_write_conflict(&err.0, 0, 0);
assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
assert_eq!(queues.get_queue_length_of_key(b"k-ready"), 1);
assert_eq!(queues.must_pop(b"k-ready", 30, 40).lock_wait_token, waiter.token);
```

In
`test_undetermined_lock_update_preserves_waiter_view_until_confirmed_update`,
replace the confirmed-update comment and count assertion with:

```rust
// A later confirmed event converges queue state and can drive a pending
// upgrader. It must not replace the ordinary waiter's original detector and
// cleanup snapshot.
queues.apply_lock_state_updates(vec![LockStateUpdate::Present(staged.clone())]);
assert_eq!(queues.current_lock(b"k-uncertain-present"), staged);
assert_eq!(lock_mgr.update_wait_for_event_count(), refresh_count);
```

Keep the assertions that the ordinary waiter remains queued and incomplete.

- [ ] **Step 3: Run all three tests and verify that they fail**

Run these commands sequentially:

```bash
cargo test --package tikv --lib \
  test_confirmed_partial_shrink_updates_queue_without_refreshing_waiters
cargo test --package tikv --lib \
  pending_upgrader_gets_directed_retry_when_only_holder_remains
cargo test --package tikv --lib \
  test_undetermined_lock_update_preserves_waiter_view_until_confirmed_update
```

Expected: all three tests fail because `apply_lock_state_updates` emits one
refresh for each ordinary waiter that remains in the queue.

- [ ] **Step 4: Remove waiter refresh publication from confirmed updates**

Replace `apply_lock_state_updates` with this queue-only implementation:

```rust
pub fn apply_lock_state_updates(&self, updates: Vec<LockStateUpdate>) {
    let mut pending_wakeups = vec![];

    for update in updates {
        match update {
            LockStateUpdate::Present(lock_info) => {
                let key = Key::from_raw(lock_info.get_key());
                if let Some(mut key_state) =
                    self.inner.queue_map.get_mut(&key)
                {
                    key_state.current_lock = lock_info;
                    if let Some(pending_upgrader) = key_state.pending_upgrader {
                        if let Some(wakeup_kind) =
                            Self::pending_upgrader_wakeup_kind(
                                &key_state.current_lock,
                                pending_upgrader.start_ts,
                            )
                        {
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
            LockStateUpdate::Deleted(key) => {
                if let Some(mut key_state) =
                    self.inner.queue_map.get_mut(&key)
                {
                    if let Some(pending_upgrader) =
                        key_state.pending_upgrader.take()
                    {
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
```

This removes `update_events`, queue iteration, `LockInfo` cloning, the
`token_to_wake` exception, and the final `lock_mgr.update_wait_for` call. It
retains callback execution after all map guards leave scope.

- [ ] **Step 5: Correct the wait-table maintenance comment**

Do not change `WaitTable::update_waiter` behavior. Replace the current note
above `maybe_shared_lock_shrink` with:

```rust
// This path is fed by `new_acquired_locks` through
// `LockWaitQueues::update_lock_wait`. Existing shared-wrapper mutations use
// `LockStateUpdate` and intentionally do not emit `UpdateWaitForEvent` because
// replacing a waiter's holder snapshot without reconciling detector edges can
// leave stale edges after cleanup. Any future holder-set refresh must update
// the detector graph before replacing `wait_info`.
```

Keep `maybe_shared_lock_shrink`, the same-timestamp exception,
`last_updated_time`, and `handle_update_wait_for` unchanged.

- [ ] **Step 6: Run the queue outcome regressions**

Run these commands sequentially:

```bash
cargo test --package tikv --lib \
  test_confirmed_partial_shrink_updates_queue_without_refreshing_waiters
cargo test --package tikv --lib \
  test_undetermined_lock_update_preserves_waiter_view_until_confirmed_update
cargo test --package tikv --lib \
  pending_upgrader_gets_directed_retry_when_only_holder_remains
cargo test --package tikv --lib \
  pending_upgrader_gets_not_found_before_wrapper_release
cargo test --package tikv --lib \
  test_undetermined_delete_retries_instead_of_returning_not_found
```

Expected: every test passes. Confirmed partial shrink emits no refresh,
confirmed sole-holder and deletion outcomes still complete the upgrader, and
undetermined outcomes retain their retry semantics.

- [ ] **Step 7: Format and commit the queue-local state change**

Run:

```bash
make format
git diff --check
git add src/storage/lock_manager/lock_waiting_queue.rs \
  src/server/lock_manager/waiter_manager.rs
git commit -s -m "fix(lock-manager): keep shared shrink updates queue-local"
```

Expected: the commit contains no detector, protocol, or persistence change.

---

### Task 4: Verify the complete compatibility boundary

This task validates the three commits together. It runs focused unit tests,
the existing upgrade integration tests, formatting, and the repository-wide
Rust lint required by `AGENTS.md`.

**Files:**

- Verify only: all files modified by Tasks 1 through 3
- Verify existing integration test:
  `tests/cloud_engine/transaction/pessimistic.rs:1264`
- Verify existing failpoint test:
  `tests/cloud_engine_failpoints/cases/test_transaction.rs:363`

**Interfaces:**

- Consumes: The explicit server-boundary classification from Task 1.
- Consumes: Detector-inert upgrade registration from Task 2.
- Consumes: Queue-local confirmed state from Task 3.
- Produces: A clean, formatted, linted branch with targeted regression
  evidence.

- [ ] **Step 1: Run the focused unit regression set**

Run each Cargo command only after the previous command exits:

```bash
cargo test --package tikv --lib \
  test_on_wait_for_lock_forwards_upgrade_classification
cargo test --package tikv --lib \
  test_lock_upgrade_skips_deadlock_detection
cargo test --package tikv --lib \
  test_removing_shared_waiter_cleans_all_original_holder_edges
cargo test --package tikv --lib \
  test_confirmed_partial_shrink_updates_queue_without_refreshing_waiters
cargo test --package tikv --lib \
  test_undetermined_lock_update_preserves_waiter_view_until_confirmed_update
```

Expected: all five commands pass without retries.

- [ ] **Step 2: Run the existing cloud-engine upgrade integration test**

Run:

```bash
cargo test --package tests --test cloud_engine --features testexport \
  test_shared_lock_upgrade_fast_path_and_first_retry
```

Expected: the test passes in both pipelined and non-pipelined modes.

- [ ] **Step 3: Run the existing outcome-aware failpoint regression**

Run:

```bash
cargo test --package tests --test cloud_engine_failpoints \
  --features testexport,failpoints \
  test_shared_lock_upgrade_waits_for_partial_shrink_write_success
```

Expected: the test proves that a determined shrink failure leaves the
upgrader waiting and a later confirmed shrink returns directed retry.

- [ ] **Step 4: Run final formatting and static verification**

Run these commands sequentially:

```bash
make format
git diff --check
make clippy
git status --short
```

Expected:

- `make format` exits successfully and leaves no new diff.
- `git diff --check` reports no whitespace error.
- `make clippy` exits successfully with no warning.
- `git status --short` reports no uncommitted implementation change.

- [ ] **Step 5: Inspect the final commit range**

Run:

```bash
git log --oneline --decorate -4
git diff 53f257701f..HEAD --stat
git diff 53f257701f..HEAD -- \
  src/storage/lock_manager/mod.rs \
  src/storage/txn/scheduler.rs \
  src/storage/mod.rs \
  src/server/lock_manager/mod.rs \
  src/storage/lock_manager/lock_waiting_queue.rs \
  src/server/lock_manager/waiter_manager.rs
```

Expected: the range contains the plan/spec baseline plus exactly three signed
implementation commits. The production diff has no changes in detector
algorithms, shared-lock iteration, protobufs, or persistence.

## Next steps

Choose one execution workflow after reviewing this plan:

1. Use `superpowers:subagent-driven-development` to execute one task per fresh
   worker with review gates between tasks.
2. Use `superpowers:executing-plans` to execute the tasks inline in this
   session with batch checkpoints.

[spec]: ../specs/2026-08-05-shared-lock-upgrade-deadlock-boundary-design.md
