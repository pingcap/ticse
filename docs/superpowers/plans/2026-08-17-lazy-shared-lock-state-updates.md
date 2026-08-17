# Lazy Shared-Lock State Updates Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Avoid eagerly building full shared-wrapper `LockInfo` protobufs when no same-key waiter needs them, while preserving outcome-aware waiter behavior and publishing only each key's final durable `lock_updates` post-state.

**Architecture:** MVCC producers serialize `CF_LOCK` first and move their already-owned `SharedLocks` or `Lock` into a lazy, key-bound `LockStateUpdate`. The scheduler, while holding every affected per-key latch, normalizes repeated updates and drops keys without queue interest before starting the asynchronous write. Only `WriteEvent::Finished(Ok(()))` may materialize a retained snapshot, and the lock-wait queue performs a second same-key interest check before and after materialization; determined errors drop staged state and undetermined errors consume only routing keys to retry pending upgraders.

**Tech Stack:** Rust, TiKV MVCC transaction code, `txn_types`, `DashMap`, scheduler key latches, fail-rs failpoints, Cargo unit/integration tests.

## Global Constraints

- Treat [the approved design](../specs/2026-08-13-lazy-shared-lock-state-updates-design.md) as authoritative. If implementation pressure suggests changing an invariant or API contract, stop and revise the design before changing code.
- Preserve `new_locks` routing and eager outcome timing for newly created shared wrappers. The at-most-one-final-state guarantee applies only to `lock_updates`.
- Retain updates for ordinary waiters and shared-lock upgraders alike. Queue-map membership, not `pending_upgrader`, is the interest predicate.
- Do not add `SELECT ... FOR SHARE`, complete shared-lock deadlock detection, holder deltas, recoverable corruption handling, metrics, or a performance benchmark in this iteration.
- Keep `MvccTxn::lock_updates` and the generic record helper private. Online shared-wrapper deletion must go through the narrow semantic API; ordinary unlock, native BR, 1PC, and txn-file paths must continue to use their existing generic mechanisms.
- Never materialize a present snapshot before `WriteEvent::Finished(Ok(()))`. `Proposed`, `Committed`, determined errors, undetermined errors, and a stream close without `Finished` must not parse holders or install staged state.
- Do not hold a `DashMap` guard while parsing holders or constructing protobufs.
- Do not run Cargo commands concurrently. Run only the targeted commands listed below, followed by the final repository-required checks.
- Put failpoint-dependent tests in `tests/cloud_engine_failpoints/`, not in ordinary unit-test modules.
- Preserve the existing untracked `tags` file and any unrelated user changes. Stage only files named by the current task.

---

## Task 1: Consume shared-holder storage when constructing `LockInfo`

**Files:**

- Modify: `components/txn_types/src/lock.rs`
- Test: `components/txn_types/src/lock.rs`

**Interfaces:**

- Keep the existing external signature `pub fn SharedLocks::into_lock_info(self, raw_key: Vec<u8>) -> LockInfo`.
- Change only its ownership behavior: consume `txn_info_segments` with `into_values()`, parse `Either::Left`, and move `Either::Right(Lock)` directly.
- Preserve every protobuf field and fail-fast behavior; include the affected raw key in a full-holder parse panic.

- [ ] Add a mixed-representation characterization test named `test_shared_locks_into_lock_info_preserves_fields_for_encoded_and_parsed_holders`.

Construct two holders, serialize and parse the wrapper so both begin as `Either::Left`, call `get_lock` for one timestamp so that holder becomes `Either::Right`, then consume the wrapper. Assert the outer key/type and all holder fields, including lock type, primary, start timestamp, TTL, `for_update_ts`, `min_commit_ts`, async-commit flag, and secondaries.

```rust
let parsed = parse_lock(&shared_locks.to_bytes()).unwrap();
let mut parsed = match parsed {
    Either::Right(shared_locks) => shared_locks,
    Either::Left(_) => panic!("expected shared wrapper"),
};
assert!(parsed.get_lock(&10.into()).unwrap().is_some());

let info = parsed.into_lock_info(b"mixed-key".to_vec());
assert_eq!(info.get_lock_type(), Op::SharedLock);
assert_eq!(info.get_key(), b"mixed-key");
assert_eq!(info.get_shared_lock_infos().len(), 2);
```

- [ ] Run the characterization test before changing the implementation.

Run: `cargo test -p txn_types lock::tests::test_shared_locks_into_lock_info_preserves_fields_for_encoded_and_parsed_holders -- --nocapture`

Expected: PASS. This is a performance/ownership refactor, so the test characterizes behavior rather than creating a behavioral failure.

- [ ] Replace the borrowed traversal and clone with a consuming traversal.

```rust
pub fn into_lock_info(self, raw_key: Vec<u8>) -> LockInfo {
    let mut info = LockInfo::default();
    info.set_lock_type(Op::SharedLock);
    let holders = self
        .txn_info_segments
        .into_values()
        .map(|holder| match holder {
            Either::Left(encoded) => Lock::parse(&encoded).unwrap_or_else(|err| {
                panic!(
                    "failed to materialize shared-lock holder for key {:?}: {:?}",
                    raw_key, err
                )
            }),
            Either::Right(lock) => lock,
        })
        .map(|lock| lock.into_lock_info(raw_key.clone()))
        .collect::<Vec<_>>();
    info.set_shared_lock_infos(holders.into());
    info.set_key(raw_key);
    info
}
```

Do not add a second validation pass. A malformed holder must abort before the completed `LockInfo` escapes the function; the partially built local vector is dropped.

- [ ] Re-run the focused `txn_types` lock tests.

Run: `cargo test -p txn_types lock::tests::test_shared_locks_into_lock_info_preserves_fields_for_encoded_and_parsed_holders -- --nocapture`

Run: `cargo test -p txn_types lock::tests::test_parse_lock_shared_locks -- --nocapture`

Expected: PASS.

- [ ] Commit the consuming conversion.

```bash
git add components/txn_types/src/lock.rs
git commit -s -m "perf(txn): consume shared holders for lock info"
```

## Task 2: Install the final lazy update model and explicit MVCC producer semantics

**Files:**

- Modify: `src/storage/mvcc/txn.rs`
- Modify: `src/storage/mvcc/mod.rs`
- Modify: `src/storage/txn/actions/acquire_pessimistic_lock.rs`
- Modify: `src/storage/txn/actions/prewrite.rs`
- Modify: `src/storage/txn/actions/commit.rs`
- Modify: `src/storage/txn/actions/check_txn_status.rs`
- Modify: `src/storage/txn/commands/acquire_pessimistic_lock.rs`
- Modify: `src/storage/txn/commands/pessimistic_rollback.rs`
- Modify: `src/storage/lock_manager/lock_waiting_queue.rs`
- Modify: `src/storage/txn/scheduler.rs` only to update existing unit-test fixtures to the new update representation; do not add filtering yet.
- Test: `src/storage/mvcc/txn.rs`
- Test: `src/storage/lock_manager/lock_waiting_queue.rs`
- Test: `src/storage/txn/scheduler.rs`

**Interfaces:**

```rust
pub struct LockStateUpdate {
    key: Key,
    post_state: LockPostState,
}

enum LockPostState {
    Present(LockStateSnapshot),
    Deleted,
}

enum LockStateSnapshot {
    Shared(SharedLocks),
    Exclusive(Lock),
}

pub(crate) enum MaterializedLockState {
    Present { key: Key, lock_info: LockInfo },
    Deleted(Key),
}

pub(crate) enum SharedLockWriteKind {
    NewWrapper,
    ExistingHolderStateChanged,
}
```

`LockStateUpdate` exposes only `pub(crate) fn key(&self) -> &Key`, `pub(crate) fn materialize(self) -> MaterializedLockState`, and `pub(crate) fn into_key(self) -> Key`. Snapshot constructors and `MvccTxn::record_lock_state_update` remain private to `storage::mvcc::txn`. Do not derive `Clone` for the lazy update types.

- [ ] Add `test_lazy_lock_state_new_wrapper_uses_only_new_locks` and `test_lazy_lock_state_existing_wrapper_owns_shared_snapshot`.

- [ ] Add `test_lazy_lock_state_shared_to_exclusive_owns_lock_snapshot`.

- [ ] Add `test_lazy_lock_state_flags_only_write_emits_no_update`.

- [ ] Add `test_lazy_lock_state_delete_shared_wrapper_groups_all_effects`.

- [ ] Add `test_lazy_lock_state_adjacent_updates_replace_previous_snapshot` and `test_lazy_lock_state_nonadjacent_updates_remain_for_scheduler`.

- [ ] Add `test_lazy_lock_state_serialized_bytes_match_original_state` and `test_lazy_lock_state_clear_drops_owned_snapshots`.

The tests are in the same module as the private enums, so inspect `post_state` directly instead of adding production getters. For the flags-only case, compute the expected bytes before the call, borrow the wrapper for serialization, then consume that same wrapper into the `NonHolderExclusive` `LockInfo` assertion after the call.

```rust
let expected_bytes = shared_locks.to_bytes();
txn.put_shared_lock_flags(key.clone(), &shared_locks);
assert!(txn.take_lock_updates().is_empty());
let client_lock = shared_locks.into_lock_info(key.to_raw().unwrap());
assert!(client_lock.is_shared_lock());
assert_lock_put_bytes(&txn.modifies, &key, &expected_bytes);
```

For semantic deletion, assert all four effects together: shared lifecycle is marked, exactly one key-only `Deleted` is recorded, exactly one matching `Modify::Delete(CF_LOCK, key)` is appended, and the returned `ReleasedLock` is pessimistic with the transaction start timestamp and supplied commit timestamp.

- [ ] Run the producer group and confirm it fails against the eager enum/boolean API.

Run: `cargo test -p tikv --lib storage::mvcc::txn::tests::test_lazy_lock_state_ -- --nocapture`

Expected: FAIL to compile because the lazy types and explicit producer APIs do not exist yet.

- [ ] Replace the eager enum with the key-bound lazy representation and add consuming conversion methods.

```rust
impl LockStateUpdate {
    fn present(key: Key, snapshot: LockStateSnapshot) -> Self {
        Self {
            key,
            post_state: LockPostState::Present(snapshot),
        }
    }

    fn deleted(key: Key) -> Self {
        Self {
            key,
            post_state: LockPostState::Deleted,
        }
    }

    pub(crate) fn key(&self) -> &Key {
        &self.key
    }

    pub(crate) fn into_key(self) -> Key {
        self.key
    }

    pub(crate) fn materialize(self) -> MaterializedLockState {
        match self.post_state {
            LockPostState::Deleted => MaterializedLockState::Deleted(self.key),
            LockPostState::Present(snapshot) => {
                let raw_key = self.key.to_raw().unwrap_or_else(|err| {
                    panic!(
                        "failed to decode lazy lock-state key {:?}: {:?}",
                        self.key, err
                    )
                });
                let lock_info = match snapshot {
                    LockStateSnapshot::Shared(shared_locks) => {
                        shared_locks.into_lock_info(raw_key)
                    }
                    LockStateSnapshot::Exclusive(lock) => lock.into_lock_info(raw_key),
                };
                MaterializedLockState::Present {
                    key: self.key,
                    lock_info,
                }
            }
        }
    }
}
```

Keep `LockPostState` and `LockStateSnapshot` private. Re-export only the types needed by sibling storage modules from `src/storage/mvcc/mod.rs`.

- [ ] Add private adjacent replacement and the narrow semantic deletion API.

```rust
fn record_lock_state_update(&mut self, update: LockStateUpdate) {
    if self
        .lock_updates
        .last()
        .is_some_and(|previous| previous.key() == update.key())
    {
        *self.lock_updates.last_mut().unwrap() = update;
    } else {
        self.lock_updates.push(update);
    }
}

pub(in crate::storage) fn delete_shared_lock_wrapper(
    &mut self,
    key: Key,
    commit_ts: TimeStamp,
) -> Option<ReleasedLock> {
    self.mark_shared_lock_lifecycle();
    self.record_lock_state_update(LockStateUpdate::deleted(key.clone()));
    self.unlock_key(key, true, commit_ts)
}
```

Make the `lock_updates` field private. Keep `take_lock_updates` as the consuming boundary. The helper does not inspect the prior value and does not change `unlock_key`.

- [ ] Replace `put_shared_locks(..., &SharedLocks, is_new: bool)` with explicit owned and borrowed semantics.

```rust
pub(crate) fn put_shared_locks(
    &mut self,
    key: Key,
    shared_locks: SharedLocks,
    kind: SharedLockWriteKind,
) {
    self.mark_shared_lock_lifecycle();
    let value = shared_locks.to_bytes();
    match kind {
        SharedLockWriteKind::NewWrapper => {
            self.new_locks
                .push(shared_locks.into_lock_info(key.to_raw().unwrap()));
        }
        SharedLockWriteKind::ExistingHolderStateChanged => {
            self.record_lock_state_update(LockStateUpdate::present(
                key.clone(),
                LockStateSnapshot::Shared(shared_locks),
            ));
        }
    }
    self.put_serialized_lock(key, value);
}

pub(crate) fn put_shared_lock_flags(&mut self, key: Key, shared_locks: &SharedLocks) {
    self.mark_shared_lock_lifecycle();
    self.put_serialized_lock(key, shared_locks.to_bytes());
}
```

Add one private `put_serialized_lock(key: Key, value: Vec<u8>)` helper containing the existing `Modify::Put(CF_LOCK, ...)` and write-size bookkeeping. Both owned and flags-only APIs call it only after serialization; flags-only writes never call `record_lock_state_update`.

- [ ] Convert the shared-to-exclusive producer exactly once.

```rust
let lock = lock.into_lock();
let value = lock.to_bytes();
self.record_lock_state_update(LockStateUpdate::present(
    key.clone(),
    LockStateSnapshot::Exclusive(lock),
));
self.put_serialized_lock(key, value);
```

There must be no `PessimisticLock::clone`, `Lock::clone`, or eager `into_lock_info` in this path.

- [ ] Update acquisition and prewrite callers to owned semantic writes.

Use `NewWrapper` only in the `current_shared_locks == None` acquisition branch. Use `ExistingHolderStateChanged` for existing-holder acquisition refresh and prewrite. Pass each already-owned `SharedLocks` by value.

- [ ] Update the shrink-only command branch to the borrowed flags-only API.

Use `put_shared_lock_flags` only in the `SharedLocksNeedShrink` command branch. Keep `locked_raw_key` computed before the write, then consume `shared_locks` into `KeyIsLocked` only for `NonHolderExclusive`; `MultiHolderUpgrade` may drop it.

- [ ] Update partial commit/rollback callers to owned semantic writes.

Use `ExistingHolderStateChanged` for every non-empty shared wrapper in commit, check-txn-status rollback, and pessimistic rollback.

- [ ] Replace only the online empty-wrapper sequences with `delete_shared_lock_wrapper`.

Change exactly these call sites:

- Both empty-wrapper branches in `src/storage/txn/actions/commit.rs`.
- Both empty-wrapper branches in `rollback_shared_lock` in `src/storage/txn/actions/check_txn_status.rs`.
- The empty-wrapper branch in `src/storage/txn/commands/pessimistic_rollback.rs`.

Remove direct `LockStateUpdate` imports from those callers. Verify with `rg -n 'lock_updates|LockStateUpdate::Deleted' src/storage/txn/actions src/storage/txn/commands` that no producer writes the vector directly. Do not alter native BR `unlock_key` calls.

- [ ] Adapt the lock-wait queue and scheduler unit-test fixtures so the repository compiles with lazy updates.

At this stage, `apply_lock_state_updates` may materialize each present update immediately on entry, but it must do so only from the existing `Finished(Ok)` call path. Replace enum pattern matching in `retry_pending_upgraders` with `update.into_key()`. Build queue/scheduler test updates through the final `MvccTxn` semantic APIs or a test-local helper; do not expose generic production constructors just for tests.

- [ ] Run the producer and directly affected unit-test modules.

Run: `cargo test -p tikv --lib storage::mvcc::txn::tests::test_lazy_lock_state_ -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_pipelined_determined_finish_preserves_deleted_upgrader_and_releases_latch -- --nocapture`

Expected: PASS.

- [ ] Re-run the existing skipped-prewrite regression now that snapshots are owned.

Run: `cargo test -p tikv --lib storage::txn::commands::prewrite::tests::test_prewrite_discards_staged_lock_updates_when_write_is_skipped -- --nocapture`

Expected: PASS; the returned batch contains no modifies and no `lock_updates`.

- [ ] Commit the final producer/data-model boundary.

```bash
git add src/storage/mvcc/txn.rs src/storage/mvcc/mod.rs src/storage/txn/actions/acquire_pessimistic_lock.rs src/storage/txn/actions/prewrite.rs src/storage/txn/actions/commit.rs src/storage/txn/actions/check_txn_status.rs src/storage/txn/commands/acquire_pessimistic_lock.rs src/storage/txn/commands/pessimistic_rollback.rs src/storage/lock_manager/lock_waiting_queue.rs src/storage/txn/scheduler.rs
git commit -s -m "perf(txn): defer shared lock state materialization"
```

## Task 3: Normalize final states and discard uninterested keys in the wait queue

**Files:**

- Modify: `src/storage/lock_manager/lock_waiting_queue.rs`
- Test: `src/storage/lock_manager/lock_waiting_queue.rs`

**Interfaces:**

```rust
/// Retains only the final update for each key that currently has an active waiter.
///
/// For every update, the hash produced by `txn::latch::Lock::hash(update.key())`
/// must be present in the caller's acquired `TaskContext::lock.required_hashes`.
/// The caller keeps those latches through `WriteEvent::Finished` handling.
pub fn retain_final_updates_for_waiting_keys(
    &self,
    updates: &mut Vec<LockStateUpdate>,
);
```

The production method uses `entries_count` for the global fast path and `queue_map.contains_key` for same-key interest. Implement the ordering/deduplication mechanics in a private helper that accepts `FnMut(&Key) -> bool`; unit tests use that helper to count membership calls without adding hot-path instrumentation.

- [ ] Add the global-empty, unrelated-waiter, and same-key ordinary-waiter filter tests.

Use test-local update builders backed by `MvccTxn` semantic methods. Add `test_final_update_filter_drops_all_and_capacity_when_global_queue_empty`, `test_final_update_filter_drops_key_with_only_unrelated_waiter`, and `test_final_update_filter_retains_same_key_ordinary_waiter`.

- [ ] Add upgrader, mixed-waiter, and cancellation-before-filter tests.

Add `test_final_update_filter_retains_same_key_pending_upgrader`, `test_final_update_filter_retains_once_for_ordinary_and_upgrade_waiters`, and `test_final_update_filter_drops_key_canceled_before_filtering`.

- [ ] Add final-occurrence order and duplicate-state tests.

Add `test_final_update_filter_preserves_multi_key_final_occurrence_order`, `test_final_update_filter_keeps_only_final_deleted_then_present_state`, and `test_final_update_filter_keeps_only_final_present_then_deleted_state`.

- [ ] Add membership-count and allocation-retention tests.

Add `test_final_update_filter_nonadjacent_duplicates_check_interest_once`, `test_final_update_filter_rebuilds_sparse_result_with_retained_capacity`, and `test_final_update_filter_keeps_original_allocation_when_every_update_is_retained`.

For `A1, B1, A2`, expect `[B1, A2]`, and use the private predicate-based helper with a `HashMap<Key, usize>` or scalar counter to assert exactly one interest lookup for A's final occurrence. The count refers to queue membership calls, not temporary-set hash operations.

For zero retained updates, assert both `updates.is_empty()` and `updates.capacity() == 0`. For a large input retaining one update, capture the original capacity and assert the rebuilt capacity is based on the retained count and is smaller than the original allocation. For all unique/interested keys, capture `updates.as_ptr()` and `capacity()` and assert both stay unchanged. In the `Deleted -> Present` and `Present -> Deleted` cases, apply the normalized vector to a pending upgrader and assert exactly one callback whose result matches the final state; this proves an intermediate irreversible decision never occurs.

- [ ] Run the new filter group and confirm it fails because the method does not exist.

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_final_update_filter_ -- --nocapture`

Expected: FAIL to compile.

- [ ] Implement empty and single-update fast paths.

```rust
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
```

Inside the private helper, a one-element vector performs one predicate call and either keeps the original vector or replaces it with `Vec::new()`. It must not allocate a set or keep-bit vector.

- [ ] Implement one reverse normalization/membership pass for longer vectors.

```rust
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
```

If `retained == updates.len()`, keep the original vector and allocation. If `retained == 0`, assign `Vec::new()`. Otherwise, take the original vector and move only marked updates, in forward order, into `Vec::with_capacity(retained)`. Drop `keep`, dropped snapshots, and the original allocation before returning.

Do not filter every occurrence before deduplication. Interest is sampled only for each key's final occurrence, which prevents an intermediate state from surviving when queue membership disappears during the pass.

- [ ] Run the filter group and the existing queue state-update tests.

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_final_update_filter_ -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_shared_lock_upgrade_pending_upgrader_gets_directed_retry_when_only_holder_remains -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_pending_upgrader_reports_shared_lock_lost_on_wrapper_delete -- --nocapture`

Expected: PASS.

- [ ] Commit queue normalization independently of scheduler wiring.

```bash
git add src/storage/lock_manager/lock_waiting_queue.rs
git commit -s -m "perf(txn): normalize lazy lock state updates"
```

## Task 4: Wire early filtering under the scheduler latch contract and reject txn-file updates

**Files:**

- Modify: `src/storage/txn/scheduler.rs`
- Modify: `src/storage/txn/commands/txn_file.rs`
- Test: `src/storage/txn/scheduler.rs`
- Test: `src/storage/txn/commands/txn_file.rs`

**Interfaces:**

- Add a debug/test-only scheduler assertion that every update hash, computed with `txn::latch::Lock::hash`, appears in the current `TaskContext::lock.required_hashes`, and that the lock is fully acquired.
- Add a private txn-file validation helper returning the normal storage/txn internal error when a non-empty update vector is supplied. `TxnFileCommand::process_write` invokes it immediately after `txn.take_lock_updates()`.
- Do not change `WriteResult.lock_updates`, `TxnFileCommand::gen_lock`, or latch hashing.

- [ ] Add scheduler tests for latch coverage and current-command waiter visibility.

Add `test_lock_state_updates_require_acquired_same_key_latches`, using a matching `Pause` command lock and a deliberately missing-key update. Test a pure predicate/helper so the negative case can be asserted without deliberately crashing the test process.

Add `test_current_command_waiter_is_visible_before_lock_update_filtering` by extending the existing `on_wait_for_lock` scheduler seam: enqueue the command-local waiter, then call `retain_final_updates_for_waiting_keys` and assert the same-key update remains. Finish and clean up the synthetic scheduler task exactly as the existing upgrade-classification test does.

- [ ] Add the txn-file release-check test before implementation.

Add `test_txn_file_rejects_lock_state_updates_without_per_key_latches`. Build one deleted update through `MvccTxn::delete_shared_lock_wrapper`, call the private validation helper directly, and assert the returned internal error text names txn-file and missing per-key latch coverage. Also assert `TxnFileCommand::gen_lock().required_hashes.is_empty()` in the fixture.

- [ ] Run the new tests and confirm they fail before wiring.

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_lock_state_updates_require_acquired_same_key_latches -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_current_command_waiter_is_visible_before_lock_update_filtering -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::commands::txn_file::tests::test_txn_file_rejects_lock_state_updates_without_per_key_latches -- --nocapture`

Expected: FAIL because the helpers/wiring do not exist.

- [ ] Make `lock_updates` mutable when destructuring `WriteResult`, assert latch coverage, and normalize at the exact scheduler boundary.

The order in `process_write` must be:

```rust
// All lock_info branches, including on_wait_for_lock and resumed reinsertion, are done.
scheduler.debug_assert_lock_state_updates_latched(cid, &lock_updates);
scheduler
    .inner
    .lock_wait_queues
    .retain_final_updates_for_waiting_keys(&mut lock_updates);
fail_point!("after_lock_state_update_filter");

// Only now may released_locks pop or transfer queue entries.
let woken_up_resumable_entries = scheduler.on_release_locks(released_locks);
```

Keep the call before the empty-write and in-memory-pessimistic-lock fast paths so all routes into `on_write_finished` receive normalized updates. Do not touch `queue_map` from the scheduler.

The assertion helper should inspect the current `TaskContext` while it is still in the task slot:

```rust
let slot = self.inner.get_task_slot(cid);
let task = slot.get(&cid).expect("write task must remain registered");
debug_assert!(task.lock.acquired());
debug_assert!(updates.iter().all(|update| {
    task.lock
        .required_hashes
        .binary_search(&Lock::hash(update.key()))
        .is_ok()
}));
```

Gate the call/body with `#[cfg(any(test, debug_assertions))]` as appropriate so release builds do not take the task-slot lock or hash update keys solely for assertion.

- [ ] Enforce the txn-file prohibition in release and debug builds.

```rust
fn ensure_no_lock_state_updates(lock_updates: &[LockStateUpdate]) -> Result<()> {
    if !lock_updates.is_empty() {
        return Err(box_err!(
            "txn-file command emitted lock state updates without per-key latches"
        ));
    }
    Ok(())
}

let lock_updates = txn.take_lock_updates();
let update_check = Self::ensure_no_lock_state_updates(&lock_updates);
debug_assert!(update_check.is_ok(), "txn-file lock update invariant violated");
update_check?;
```

The helper test validates the release-path `Err`; the `debug_assert!` makes an unexpected production violation loud in debug/test executions of `process_write`. Return an empty vector in the successful `WriteResult` after the check. Do not attempt to derive per-key hashes from txn-file contents.

- [ ] Run the new scheduler/txn-file tests and the existing prewrite regression.

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_lock_state_updates_require_acquired_same_key_latches -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_current_command_waiter_is_visible_before_lock_update_filtering -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::commands::txn_file::tests::test_txn_file_rejects_lock_state_updates_without_per_key_latches -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::commands::prewrite::tests::test_prewrite_discards_staged_lock_updates_when_write_is_skipped -- --nocapture`

Expected: PASS.

- [ ] Commit scheduler routing and txn-file enforcement.

```bash
git add src/storage/txn/scheduler.rs src/storage/txn/commands/txn_file.rs
git commit -s -m "perf(txn): discard unobserved lock state updates early"
```

## Task 5: Make successful application lazy, race-safe, and outcome-aware

**Files:**

- Modify: `src/storage/lock_manager/lock_waiting_queue.rs`
- Modify: `src/storage/txn/scheduler.rs` to update lazy outcome fixtures and add the scripted early-event test described below; preserve the existing `Finished`-only call site.
- Test: `src/storage/lock_manager/lock_waiting_queue.rs`
- Test: `src/storage/txn/scheduler.rs`

**Interfaces:**

- `LockWaitQueues::apply_lock_state_updates(Vec<LockStateUpdate>)` may consume normalized updates only after successful `Finished`.
- `LockWaitQueues::retry_pending_upgraders(Vec<LockStateUpdate>)` consumes only keys and never calls `materialize`.
- No new public API is required.

- [ ] Add `test_success_skips_materialization_after_last_waiter_cancels`.

- [ ] Add `test_success_materializes_shared_state_and_refreshes_ordinary_waiter`.

- [ ] Add scheduler test `test_determined_outcome_drops_lazy_state_without_materializing` and queue/scheduler test `test_undetermined_outcome_retries_upgrader_without_materializing`.

- [ ] Add `test_malformed_holder_panics_before_mutating_waiter_state`.

Build a malformed `SharedLocks` that passes `SharedLocks::parse`/`decode_lock_start_ts` but fails full `Lock::parse`: create a valid holder, find the shortest prefix accepted by `decode_lock_start_ts` and rejected by `Lock::parse`, and embed that compact byte slice in an otherwise valid shared wrapper. This avoids exposing private `SharedLocks` fields.

Use the malformed snapshot as a structural probe:

- With only an unrelated waiter present, same-key filtering must drop it without panic.
- If a waiter existed at filtering but is canceled before successful application, it must be skipped without panic.
- On an undetermined outcome, it must retry the pending upgrader without panic.
- With a live waiter on successful application, catch the expected panic, assert its message includes the affected key, and verify `current_lock` is still the old value.

For the recheck-after-materialization race, add a failpoint named `before_lock_state_update_materialize` after the first `contains_key` check and immediately before `update.materialize()`. Task 6 exercises the real concurrent removal and final `get_mut`; do not add callbacks or test hooks to the production data model.

- [ ] Run the new outcome group and confirm at least the cancellation/malformed cases fail against unconditional materialization.

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_success_ -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_malformed_holder_panics_before_mutating_waiter_state -- --nocapture`

Expected: FAIL because successful application currently materializes without both interest checks and malformed diagnostics are not fully asserted.

- [ ] Refactor successful application into a two-check sequence with no guard held during materialization.

```rust
for update in updates {
    if !self.inner.queue_map.contains_key(update.key()) {
        continue;
    }

    fail_point!("before_lock_state_update_materialize");
    match update.materialize() {
        MaterializedLockState::Present { key, lock_info } => {
            if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
                key_state.current_lock = lock_info;
                // Reuse the existing pending-upgrader decision and stage wakeups.
            }
        }
        MaterializedLockState::Deleted(key) => {
            if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
                // Reuse the existing SharedLockLost decision and stage wakeups.
            }
        }
    }
}
```

The first membership lookup avoids unnecessary protobuf work after cancellation. `materialize` owns no map guard. The second `get_mut` prevents stale installation or callbacks if the key disappears during conversion. Keep external callbacks in the existing post-loop phase after all guards have been released.

- [ ] Make the undetermined path key-only.

```rust
for update in updates {
    let key = update.into_key();
    if let Some(mut key_state) = self.inner.queue_map.get_mut(&key) {
        if let Some(pending) = key_state.pending_upgrader.take() {
            pending_retries.push((key, pending.token));
        }
    }
}
```

Do not inspect `post_state`, parse a holder, or update `current_lock`. Determined errors remain a scheduler-side drop with no queue call.

- [ ] Preserve the `Finished` event boundary explicitly in scheduler tests.

Update the scheduler outcome matrix to create real lazy snapshots rather than protobuf updates. Assert:

- `Finished(Ok)` applies a retained final state.
- A determined `Finished(Err)` leaves the previous queue view and pending callback untouched.
- An undetermined `Finished(Err)` retries only the pending upgrader.
- A pipelined `Proposed` response does not consume or materialize the snapshot; only its later `Finished` decides the update.

Add `test_proposed_and_committed_events_do_not_finalize_lazy_lock_state`. Define a test-local `ScriptedWriteEngine` that delegates snapshots to an inner `BTreeEngine` and returns a stream containing `WriteEvent::Proposed` followed by `WriteEvent::Committed`, then closes without `Finished`. Initialize an existing shared wrapper, enqueue a same-key waiter, schedule a holder refresh that carries a lazy update, and assert the queue's old `current_lock` remains unchanged while the task context and its same-key latch remain registered. This directly covers both early event variants without introducing a production event-classification abstraction.

Keep the current ordering in `on_write_finished`: dequeue bookkeeping, apply/drop/retry while the owned `tctx.lock` is still held, then invoke callbacks and release latches.

- [ ] Run focused queue and scheduler outcome tests.

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_success_ -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_undetermined_ -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests::test_malformed_holder_panics_before_mutating_waiter_state -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_new_acquired_locks_publish_only_after_confirmed_write -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_pipelined_determined_finish_preserves_deleted_upgrader_and_releases_latch -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests::test_proposed_and_committed_events_do_not_finalize_lazy_lock_state -- --nocapture`

Expected: PASS.

- [ ] Commit race-safe materialization and outcome handling.

```bash
git add src/storage/lock_manager/lock_waiting_queue.rs src/storage/txn/scheduler.rs
git commit -s -m "fix(txn): apply lazy lock state only after confirmed writes"
```

## Task 6: Verify latch-window and write-event races with failpoints

**Files:**

- Modify: `src/storage/txn/scheduler.rs` to add the `scheduler_drop_write_event_stream` failpoint seam. The other two seams are added in Tasks 4 and 5 at their specified production boundaries.
- Modify: `tests/cloud_engine_failpoints/cases/test_transaction.rs`
- Test: `tests/cloud_engine_failpoints/cases/test_transaction.rs`

**Interfaces:**

- `after_lock_state_update_filter`: pauses after command-local wait insertion, latch assertion, and final-state filtering, but before `on_release_locks` and async write submission.
- `before_lock_state_update_materialize`: pauses after the successful consumer's first queue-interest check and before holder parsing.
- `scheduler_drop_write_event_stream`: test-only failpoint that drops/returns from the write-event consumer after the engine stream is created but before a `Finished` event is handled, modeling a stream close without final outcome.

Keep failpoint bodies allocation-free when disabled and avoid changing production ordering.

- [ ] Add `test_same_key_waiter_cannot_enqueue_between_update_filter_and_finish`.

Use a one-node shared-lock cluster and the existing `cfg_block_once_with_timeout` helper:

- Create a valid shared wrapper and mark it shrink-only.
- Start a holder refresh that produces `Present(Shared)` and block it at `after_lock_state_update_filter` while no waiter exists, so the update is discarded.
- Start the previously prepared external exclusive request that would enqueue on its next attempt.
- While the writer is paused, assert the request has not returned and no wait entry exists for the key; it is blocked on the same-key scheduler latch.
- Release the writer, wait for its successful completion, then assert the external request can enter the wait queue only after the writer's `Finished`/latch release.
- Roll back the last holder or cancel the request, join all threads, and stop the cluster.

This test proves that queue membership for a filtered key cannot change from absent to present during the retained-latch window.

- [ ] Add `test_canceling_last_waiter_during_materialization_skips_stale_install`.

Create an ordinary waiter with a 500 ms wait timeout and trigger an existing-holder refresh. Pause at `before_lock_state_update_materialize`, wait for the waiter to return its timeout result, assert its queue entry disappears, then resume. Verify the write completes, no additional waiter callback is fired from the stale snapshot, and a later request reads the durable state normally. This covers the real concurrent gap between the first membership check and final `get_mut`.

- [ ] Add `test_write_stream_close_keeps_task_and_same_key_latch`.

Enable `scheduler_drop_write_event_stream` for a shared-wrapper mutation carrying a lazy update. Start the mutation and wait until the failpoint confirms the stream consumer exited without `Finished`. Start a second same-key request and assert it cannot finish or enqueue because the first task's latch remains held. Stop the isolated test cluster to clean up the intentionally conservative stuck task, then join the RPC threads. Do not expect the lazy state to be applied or the pending upgrader to be retried.

- [ ] Adapt the existing proposed/undetermined integration coverage to the final lazy producers.

Update `test_pipelined_undetermined_shared_update_retries_after_proposed_response` to construct its refresh through the final owned producer path and retain its current assertions: the upgrader remains pending at `Proposed`, the response may return, and the later undetermined `Finished` performs a key-only retry without installing staged state.

- [ ] Run each failpoint test separately.

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_same_key_waiter_cannot_enqueue_between_update_filter_and_finish -- --nocapture`

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_canceling_last_waiter_during_materialization_skips_stale_install -- --nocapture`

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_write_stream_close_keeps_task_and_same_key_latch -- --nocapture`

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_pipelined_undetermined_shared_update_retries_after_proposed_response -- --nocapture`

Expected: PASS. Run sequentially because failpoints are global.

- [ ] Re-run existing shared-wrapper determined/undetermined integration tests.

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_shared_lock_upgrade_waits_for_partial_shrink_write_success -- --nocapture`

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_determined_full_shared_wrapper_delete_preserves_durable_lock -- --nocapture`

Run: `cargo test -p tests --test cloud_engine_failpoints --features failpoints,testexport test_undetermined_holder_removal_retries_pending_upgrader -- --nocapture`

Expected: PASS.

- [ ] Commit the concurrency verification and failpoint seams.

```bash
git add src/storage/txn/scheduler.rs tests/cloud_engine_failpoints/cases/test_transaction.rs
git commit -s -m "test(txn): cover lazy lock update race windows"
```

## Task 7: Record the durable latch invariant and run final verification

**Files:**

- Modify: `MAINTAINER_GUIDE.md`
- Verify: all Rust files changed in Tasks 1-6

**Interfaces:**

- No code API changes in this task.
- Add one concise durable invariant under the transaction-related change-management guidance; preserve that file's existing hard-wrapped prose style.

- [ ] Update `MAINTAINER_GUIDE.md` with the lasting scheduler contract.

Document that outcome-aware `lock_updates` are normalized and filtered only while every update key's normal scheduler latch is held; the same latches remain held through `WriteEvent::Finished`; and txn-file commands cannot emit these updates because their txn-file latch does not provide per-key coverage. Link to the approved design instead of copying its complete algorithm.

- [ ] Verify the producer and queue modules as focused suites.

Run: `cargo test -p txn_types lock::tests::test_shared_locks_into_lock_info_preserves_fields_for_encoded_and_parsed_holders -- --nocapture`

Run: `cargo test -p tikv --lib storage::mvcc::txn::tests::test_lazy_lock_state_ -- --nocapture`

Run: `cargo test -p tikv --lib storage::lock_manager::lock_waiting_queue::tests -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::scheduler::tests -- --nocapture`

Run: `cargo test -p tikv --lib storage::txn::commands::txn_file::tests::test_txn_file_rejects_lock_state_updates_without_per_key_latches -- --nocapture`

Expected: PASS with no warnings introduced by the change.

- [ ] Verify the command-level regression and the complete focused failpoint set.

Run: `cargo test -p tikv --lib storage::txn::commands::prewrite::tests::test_prewrite_discards_staged_lock_updates_when_write_is_skipped -- --nocapture`

Run the seven failpoint commands listed in Task 6 sequentially. Do not replace them with all workspace tests.

Expected: PASS.

- [ ] Run repository-required formatting and lint checks.

Run: `make format`

Expected: exit 0 and no unintended files changed.

Run: `make clippy`

Expected: exit 0 with no warnings. Treat warnings as failures and fix them before proceeding.

- [ ] Inspect the final diff for the performance invariants.

Run: `rg -n 'shared_locks\.clone\(\)\.into_lock_info|lock\.clone\(\).*into_lock|put_shared_locks\([^\n]*true|put_shared_locks\([^\n]*false' src components/txn_types/src/lock.rs`

Expected: no matches for the removed eager/boolean patterns.

Run: `rg -n 'lock_updates\.push|LockStateUpdate::deleted|LockStateUpdate::present' src/storage`

Expected: generic construction appears only inside `storage::mvcc::txn`; sibling producers use semantic methods.

Run: `git diff --check`

Expected: no whitespace errors.

Run: `git status --short`

Expected: only intended implementation/documentation files plus the pre-existing untracked `tags` file.

- [ ] Commit the maintainer-guide update.

```bash
git add MAINTAINER_GUIDE.md
git commit -s -m "docs(txn): document lock update latch invariant"
```

- [ ] Perform a final commit-range review without adding a benchmark gate.

Run: `git diff --stat 64ce2121ba..HEAD`

Run: `git log --oneline --decorate -12`

Confirm that the implementation covers all approved producer, normalization, latch, outcome, corruption, and failpoint cases; that `new_locks` behavior is unchanged; that native BR and ordinary unlock remain untouched; and that no Criterion benchmark or numeric performance threshold was added.
