# Design: Reject New Txn-File Prewrites When a Region Has Too Many Txn-File Locks

## Summary

Add a per-region admission limit for **new txn-file prewrite locks**.

- New config: `storage.max-txn-file-locks-per-region`
- Default: `32`
- Fast-path check: `src/storage/txn/scheduler.rs:2133`
- Authoritative check: `src/storage/txn/commands/txn_file.rs:357`
- Hot path: no new persistent state; avoid cloning `TxnFile` and avoid extra allocations where possible
- Scope: reject only **new** txn-file `Prewrite` requests that would increase the number of live txn-file locks in the region

The limit reduces how long a hot region can remain unsplittable because of accumulated txn-file locks, while keeping the change local to the storage txn path.

---

## Background

Txn-file writes are handled differently from normal MVCC writes:

1. The scheduler converts a txn-file request into `TxnFileCommand` in `build_and_schedule_txn_file_cmd()` (`src/storage/txn/scheduler.rs:2133`).
2. `TxnFileCommand::process_prewrite()` validates conflicts and, if needed, produces a `TxnFileRef` write (`src/storage/txn/commands/txn_file.rs:357`).
3. Raft preprocess merges the lock into in-memory shard metadata in `preprocess_txn_file_ref()` (`components/rfstore/src/store/peer.rs:2961`).
4. `ShardMeta::merge_txn_file_ref()` updates `ShardMeta::txn_file_locks` (`components/kvengine/src/meta.rs:1903`).
5. Split validation rejects the region while txn-file locks exist:
   - `validate_split_region()` (`components/rfstore/src/store/peer_fsm.rs:1623`)
   - `preprocess_pending_splits()` (`components/rfstore/src/store/peer.rs:2585`)

The scheduler can read the applied lock set from the region snapshot through:

- `SnapAccess::get_lock_txn_file()` (`components/kvengine/src/read.rs:1588`)
- `SnapAccess::get_lock_txn_files()` (`components/kvengine/src/read.rs:1597`)

`TxnFileCommand::process_prewrite()` already supports the important “same transaction, same region, more chunks” case by merging an incoming request with an existing txn-file lock of the same `start_ts` in `try_merge_txn_file_locks()` (`src/storage/txn/commands/txn_file.rs:312`).

That same behavior is exercised today by `test_txn_file_merge()` (`tests/cloud_engine/transaction/txn_file.rs:1097`).

---

## Problem

Today, there is no admission control on how many live txn-file locks a region may accumulate.

This creates three operational problems:

1. **Split starvation**
   - A region cannot split while `ShardMeta::txn_file_locks` is non-empty.
   - Many concurrent txn-file locks increase the chance that the region stays unsplittable for a long time.

2. **Longer hotspot lifetime**
   - The region keeps growing while split is blocked.
   - The hotspot therefore stays larger and more contended than necessary.

3. **Linear split-rejection cost**
   - Split rejection materializes one `KeyError` per txn-file lock.
   - A large live-lock set makes the rejection path noisier and more expensive.

The desired behavior is not to remove the existing split blocker; it is to **bound how many live txn-file locks may accumulate in the first place**.

---

## Goals

- Bound the number of live txn-file locks per region.
- Reject only requests that would **increase** that count.
- Keep the change localized and simple.
- Reject obvious over-limit requests before expensive txn-chunk preparation.
- Preserve existing same-transaction merge behavior.
- Never block cleanup commands (`Commit`, `Rollback`, `ResolveLock`, `CheckTxnStatus`, `TxnHeartBeat`).

## Non-Goals

- Changing split/merge semantics in rfstore.
- Adding new persisted metadata.
- Making the new knob an online config in the first version.
- Replacing the existing split blocker in rfstore.

---

## Proposed Design

### 1. New Storage Config Knob

Add a new field to `src/storage/config.rs:59`:

- Rust field: `max_txn_file_locks_per_region: usize`
- Config name: `storage.max-txn-file-locks-per-region`
- Default: `32`
- Online config: `skip`

Behavior:

- `0` means “reject all new txn-file prewrites”.
- Existing txn-file cleanup commands are still allowed.

This knob belongs in `storage` because both checks live in the storage txn path, not rfstore.

### 2. Enforce Only for `Command::Prewrite`

`build_and_schedule_txn_file_cmd()` is used for all commands with `can_build_txn_file() == true`, not only prewrite.

The new limit must apply only when:

- `cmd` is `Command::Prewrite`
- the request is a *txn-file prewrite* (i.e. `txn_file_chunks` is non-empty, and `mutations` is empty as required by `TxnFileCommand::try_build_txn_file_ref()` in `src/storage/txn/commands/txn_file.rs:170`)
- the request is about to create a **new** live txn-file lock for this region

It must not apply to commit/rollback/resolve paths, because those paths drain or update existing locks.

### 3. Fast-Path Admission Check in `build_and_schedule_txn_file_cmd()`

After the snapshot is acquired in `src/storage/txn/scheduler.rs:2156`, add an admission check before txn-chunk preparation.

Pseudo-flow:

```ascii
snapshot(region)
  |
  +-- locks = snap.get_lock_txn_files()
  +-- visible = locks.len()
  |
  +-- if visible < threshold:
  |      allow (no extra work)
  |
  +-- else if locks contain start_ts:
  |      allow (existing txn-file lock update/duplicate)
  |
  +-- else:
         reject
```

Implementation notes:

- Implement “locks contain start_ts” by scanning `locks` (e.g. `locks.iter().any(|t| t.start_ts() == start_ts)`), not by calling `SnapAccess::get_lock_txn_file()`, because `get_lock_txn_file()` clones the full `TxnFile` (`components/kvengine/src/read.rs:1588`).
- The fast-path check must return a region `ServerIsBusy` without constructing the `TxnFileCommand` or preparing txn chunks.

Why this location is correct:

- It is the earliest point that already has a region snapshot.
- It runs before `prepare_txn_chunks()`, so rejected requests avoid DFS/local-chunk work.
- It stays within the preferred implementation boundary.
- It is only a fast path. Concurrent requests can still race here before the txn-file command acquires the region latch.

### 4. Authoritative Admission Check in `process_prewrite()`

The scheduler fast path is not sufficient by itself.

Two concurrent new txn-file prewrites can both observe the same visible count in `build_and_schedule_txn_file_cmd()` and both pass the fast path.

To close that race, add the same admission check in `TxnFileCommand::process_prewrite()` (`src/storage/txn/commands/txn_file.rs:357`).

Placement inside `process_prewrite()`:

- Run `try_merge_txn_file_locks()` first.
- If a lock with the same `start_ts` already exists in this region, allow the request to proceed as today (duplicate prewrite and same-transaction “more chunks” merge must not be rejected).
- Only when there is no existing lock for `start_ts` (i.e. this prewrite would create a new live txn-file lock), read the current visible txn-file lock count from the snapshot.
- If `visible_lock_count >= threshold`, reject with `ServerIsBusy`.
- Otherwise continue with the existing prewrite validation and write path.

Important implementation detail (required for correctness):

- Today `try_merge_txn_file_locks()` returns only `is_existed_and_equal` (`src/storage/txn/commands/txn_file.rs:312`), which is `true` only for an exactly-equal duplicate. It returns `false` both when:
  - no lock exists for `start_ts`, and
  - a lock exists but differs (and is merged/updated), which is the normal “same transaction, more chunks” case (`test_txn_file_merge()`).
- The authoritative admission check therefore must be able to distinguish “lock exists (equal or merged)” from “lock does not exist”. The simplest localized change is to make `try_merge_txn_file_locks()` return an enum (or a `(found, is_equal)` tuple) so `process_prewrite()` can skip the admission check when it is updating an existing lock.

Why this is sufficient:

- `TxnFileCommand` is re-scheduled through the normal scheduler path after build (`src/storage/txn/scheduler.rs:2215`).
- The txn-file command then acquires the region latch before execution (`src/storage/txn/scheduler.rs:810`).
- `RegionTxnLatch` allows only one executing txn-file command per region at a time (`src/storage/txn/region_latch.rs:193`).
- `process_prewrite()` runs on the later scheduler snapshot, not the build snapshot.

As a result, two concurrent new txn-file prewrites cannot both pass the authoritative check on the same visible count under steady leadership.

### 5. Rejection Result

Reject by returning a **region error**:

- `errorpb::ServerIsBusy`

Reason:

- This limit is admission control, not a data conflict.
- The rejection can happen either in the scheduler fast path or in `process_prewrite()`.
- Clients already treat `server_is_busy` as retryable.

Suggested reason string:

`"txn file lock limit reached"`

Error construction (both stages):

- Construct a region error (`kvproto::errorpb::Error`) with `server_is_busy.reason = "txn file lock limit reached"`, and return it as `tikv_kv::ErrorInner::Request(...)` so it is surfaced to clients as a *region error* (not a key error).
- Do not reuse `StorageErrorInner::SchedTooBusy`, because it sets the reason to `"scheduler is busy"` and would conflate this new admission control signal with existing scheduler overload.

Observability:

- Add a counter metric (e.g. `tikv_txn_file_prewrite_reject_by_lock_limit_total{stage="build_fast_path|process_prewrite"}`) so the condition is visible without relying on logs.
- Avoid emitting an unthrottled warning log on every rejected request. Rejections can be high-frequency on a hot region and will otherwise spam logs. Prefer:
  - a rate-limited `info!`/`warn!`, or
  - a `debug!` log plus the counter metric.

If a log is emitted, include:

- `region_id`
- `start_ts`
- `visible_lock_count`
- `threshold`
- `check_stage` (`build_fast_path` or `process_prewrite`)

This makes the condition diagnosable even though the existing store metric `kv_engine_txn_file_locks` is only store-wide, not per-region.

---

## Why Two Checks Are Needed

`TxnFileCommand::process_prewrite()` already handles:

- duplicate same-lock requests
- same-transaction chunk merge
- conflict detection
- commit-record detection
- write-conflict detection

The new feature adds **admission** of additional live txn-file locks into a region.

The scheduler-side check is still useful because it rejects many over-limit requests before txn-chunk preparation.

The `process_prewrite()` check is also needed because the scheduler fast path is not exact under concurrency.

Together they preserve the existing txn-file semantics while closing the concurrent-admission race without scheduler-local reservation bookkeeping.

---

## Detailed Behavior

### Accepted

- A txn-file prewrite when current region lock count is below the threshold.
- A repeated prewrite for the same `start_ts` in the same region.
- A same-transaction merge/continuation request.
- Any txn-file cleanup/update command that does not create a new lock.

### Rejected

- A txn-file `Prewrite` for a new `start_ts` when:

```text
visible_lock_count >= max_txn_file_locks_per_region
```

The request may be rejected either by the scheduler fast path or by the authoritative `process_prewrite()` check.

### Not Changed

- Split and merge rejection logic in rfstore.
- How txn-file locks are persisted or reconstructed.
- How `TxnFileRef` is proposed or applied.

---

## Correctness Notes

### Exactness Under Steady Leadership

Under steady leadership, the design gives an exact cap for newly admitted txn-file locks:

- `process_prewrite()` executes one txn-file command at a time per region because of `RegionTxnLatch`
- the authoritative check runs on the scheduler snapshot used by that command

This exactness also relies on txn-file commands holding the region txn latch until the write is applied. Today this is true because `TxnFileCommand::process_write()` uses `ResponsePolicy::OnApplied` (`src/storage/txn/commands/txn_file.rs:1044`) and the scheduler releases latches on `WriteEvent::Finished` (apply/abort).

This closes the race that a snapshot-only scheduler check would leave open.

### Remaining Short Window After Leader Transfer

This design intentionally does **not** thread rfstore’s preprocessed `ShardMeta::txn_file_locks` into the storage scheduler.

As a result, the admission check counts only *applied* txn-file locks that are visible in the kvengine snapshot (`SnapAccess::get_lock_txn_files()`), and it does not account for txn-file refs that are already committed in Raft but not yet applied to kvengine.

This can happen after leader transfer:

```ascii
old leader:  propose prewrite A  (committed, not yet applied on new leader)
     |
     +-- leader transfer
              |
new leader:  snapshot sees 0 locks, admits prewrite B
              |
apply catches up: A and B become visible -> lock count can temporarily exceed the threshold
```

In practice, the overshoot is bounded by Raft apply lag and the frequency of leadership changes, and the steady-state cap remains exact under stable leadership.

That tradeoff is intentional:

- it keeps the feature inside the preferred implementation scope
- it avoids adding new cross-layer state plumbing between rfstore and storage

The steady-state protection remains exact, which is the main operational need.

---

## Code Changes

### `src/storage/config.rs`

- Add `max_txn_file_locks_per_region`
- Set default to `32`
- Mark as restart-required (`online_config(skip)`)

### `src/storage/txn/scheduler.rs`

- Store the configured threshold in `SchedulerInner`
- Add a helper to:
  - inspect visible locks from `SnapAccess`
  - ignore same-`start_ts` updates
- Call the helper inside `build_and_schedule_txn_file_cmd()`
- Return `ServerIsBusy` on fast-path rejection
- Ensure the helper:
  - avoids calling `SnapAccess::get_lock_txn_file()` (to avoid cloning `TxnFile`),
  - only scans the lock list when `visible >= threshold`, and
  - only applies to valid txn-file prewrite requests (skip the check if `mutations` is non-empty so the existing “invalid txn file prewrite” error remains unchanged).

### `src/storage/txn/commands/txn_file.rs`

- Update `try_merge_txn_file_locks()` to return richer information (e.g. `NotFound | FoundEqual | FoundUpdated`) so `process_prewrite()` can reliably tell whether the request would create a new lock.
- Add the authoritative admission check to `TxnFileCommand::process_prewrite()`
- Keep same-transaction merge/duplicate handling unchanged
- Return `ServerIsBusy` when a new lock would exceed the limit

### `src/storage/metrics.rs`

- Add a counter for lock-limit rejections (with a `stage` label) and increment it in both check sites.

### Config Surface

- Update `etc/config-template.toml`
- Update config serde/round-trip tests:
  - `tests/integrations/config/mod.rs`
  - `tests/integrations/config/test-custom.toml`

### Tests

- Add scheduler/unit coverage for the fast-path admission helper
- Add txn-file/unit or integration coverage for the authoritative `process_prewrite()` check
- Add txn-file integration coverage in `tests/cloud_engine/transaction/txn_file.rs`

---

## Test Plan

### 1. Config Tests

- Default config contains `max_txn_file_locks_per_region = 32`
- Custom TOML parses the new field
- `0` is accepted

### 2. Single-Region Rejection

Cluster test with:

- `storage.max-txn-file-locks-per-region = 1`

Steps:

1. Prewrite one txn-file txn and keep it uncommitted.
2. Prewrite another txn-file txn in the same region.
3. Expect `region_error.server_is_busy`.
4. Commit or rollback the first txn.
5. Retry the second prewrite and expect success.

### 3. Same-Transaction Merge Still Works

Reuse the multi-request same-transaction scenario from `test_txn_file_merge()` (`tests/cloud_engine/transaction/txn_file.rs:1097`) with the limit set to `1`.

Expected result:

- all requests for the same `start_ts` still succeed
- the transaction still commits successfully

### 4. Concurrent New Prewrites Are Capped

With the limit set to `1`, start two different txn-file prewrites concurrently against the same region.

Expected result:

- exactly one request commits its prewrite successfully
- the other request is rejected with `server_is_busy`

This test is important because it distinguishes the proposed design from a naive scheduler snapshot-only check.

### 5. Cleanup Paths Are Never Blocked

When the region is already at or above the threshold:

- `Commit`
- `Rollback`
- `ResolveLock`
- `CheckTxnStatus`
- `TxnHeartBeat`

must still succeed for existing txn-file locks.

---

## Operational Impact

- Regions still cannot split while any txn-file lock exists.
- The new feature reduces the worst-case number of simultaneous blockers from “unbounded” to a configured maximum.
- `server_is_busy` causes retry/backoff rather than turning this condition into a false write conflict.
- The default of `32` also bounds the size of split-rejection key-error materialization.
- If a region already has `visible_lock_count >= max_txn_file_locks_per_region` at rollout time (e.g. from pre-existing workload), it will immediately start rejecting *new* txn-file prewrites for new `start_ts` until enough existing txn-file locks are committed/rolled back.

---

## Final Recommendation

Implement the feature as a **two-stage admission limit in the storage txn path** with:

- a restart-required config knob in `storage`
- a fast-path check in `build_and_schedule_txn_file_cmd()`
- an authoritative check in `TxnFileCommand::process_prewrite()`
- `ServerIsBusy` rejection for new-lock admission failures

This keeps the design local, preserves existing txn-file semantics, rejects many requests before txn-chunk preparation, and gives an exact cap during steady leadership without introducing scheduler-local reservation bookkeeping or new cross-layer abstractions.
