# Design: Detect Stale Txn-File Lock Metadata Between Scheduler Build and Write Processing

## Background

File-based transactions store large transaction lock/data payloads in txn chunks and reference them through `TxnFileRef`. A live txn-file lock is also materialized as a `TxnFile` in `SnapAccess::get_lock_txn_file(start_ts)` so transaction commands can check conflicts, update lock metadata, commit, roll back, or resolve the lock without scanning ordinary per-key lock records.

Txn-file commands currently have a two-phase scheduler path:

```text
client request
  |
  v
Scheduler::schedule_command
  |
  |-- if cmd.can_build_txn_file()
  v
Scheduler::build_and_schedule_txn_file_cmd
  |  snapshot A
  |  prepare txn chunks if needed
  |  build TxnFileCommand { txn_file_ref, txn_file }
  v
Scheduler::schedule_command(TxnFileCommand)
  |  latch by TxnFileCommand::gen_lock() using txn_file from snapshot A
  v
Scheduler::execute
  |  snapshot B
  v
TxnFileCommand::process_write(snapshot B)
  |  transaction logic and final TxnFileRef persistence
  v
raft / apply / kvengine
```

Relevant code locations:

- `src/storage/txn/scheduler.rs::Scheduler::build_and_schedule_txn_file_cmd` takes snapshot A, prepares txn chunks, and builds `TxnFileCommand`.
- `src/storage/txn/scheduler.rs::Scheduler::execute` takes snapshot B before processing.
- `src/storage/txn/commands/txn_file.rs::TxnFileCommand::try_from` builds `txn_file_ref` and `txn_file`.
- `src/storage/txn/commands/txn_file.rs::TxnFileCommand::gen_lock` latches using `self.txn_file`.
- `src/storage/txn/commands/txn_file.rs::TxnFileCommand::process_write` executes transaction logic using snapshot B and emits `WriteData.txn_file` only when `self.modified` is true.
- `src/storage/txn/latch.rs::Lock::is_write_lock` treats a non-empty key latch or a txn-file latch as a write lock.
- `src/storage/txn/region_latch.rs::GlobalLatches` and `RegionTxnLatch` serialize txn-file commands and normal key commands in the same region.
- `components/cloud_server/src/raftkv.rs::modifies_to_requests` converts `WriteData.txn_file` into a txn-file custom raft request.
- `components/rfstore/src/store/peer.rs::Peer::preprocess_txn_file_ref` merges txn-file metadata into preprocessed shard metadata before apply.
- `components/rfstore/src/store/apply.rs::Applier::exec_txn_file_ref` applies the final txn-file reference and attaches a prepared `TxnFile` when available.
- `components/kvengine/src/write.rs::Engine::write_txn_file_ref` applies persisted `TxnFileRef` into shard state.

## Problem

The txn-file lock observed while building the command can differ from the txn-file lock observed while processing the command.

For normal transaction commands, the scheduler latches concrete keys from the request (`gen_lock!(keys)` or `gen_lock!(primary_key)`), and the same logical key set is used by the later write processing. Region/term stale cases are handled by existing raft and in-memory pessimistic-lock checks.

Txn-file commands are different: non-prewrite commands derive the latch coverage and persistence metadata from a txn-file lock found in snapshot A, while the command-specific transaction logic reads the txn-file lock from snapshot B. If the txn-file lock changes between those snapshots, the command can be serialized against stale coverage or can persist stale metadata.

The existing fallback in `build_txn_file_ref_from_region` makes the problem harder to reason about: when snapshot A does not contain the txn-file lock, it synthesizes a `TxnFileRef` from the whole region bounds. That value does not mean “the lock exists”; it only hides a missing-lock state behind a normal-looking reference. For a non-prewrite command, it can also produce a `TxnFile` with no chunks and region-wide bounds, which is suitable neither as persistence metadata nor as evidence that the live lock exists.

Therefore the issue is real.

## Goals

- Preserve txn-file transaction correctness when the build snapshot and process snapshot observe different txn-file lock state.
- Make “txn-file lock missing in the build snapshot” explicit.
- Return a retryable region error before any write is proposed when the command was built from stale txn-file lock metadata.
- Keep prewrite and pessimistic prewrite behavior unchanged except for type adaptations.
- Keep the design minimal and local to txn-file command building/processing.

## Non-Goals

- Do not change the txn-file protocol or persisted protobuf format.
- Do not change client retry semantics.
- Do not add a new transaction error type.
- Do not rewrite normal transaction command processing.

## Proposed Design

### 1. Represent the build-time txn-file lock as one optional value

Change `TxnFileCommand` to store the build-time txn-file lock as a single optional value. A small wrapper is preferred over `Option<(TxnFileRef, TxnFile)>` because it names the invariant that the reference and loaded file are one consistent snapshot observation.

```rust
struct TxnFileSnapshot {
    txn_file_ref: TxnFileRef,
    txn_file: TxnFile,
}

pub struct TxnFileCommand {
    start_ts: u64,
    txn_file_snapshot: Option<TxnFileSnapshot>,
    // existing command fields...
}
```

The meaning is:

- `Some(snapshot)`: snapshot A observed a txn-file lock, or a prewrite request built a new txn-file lock.
- `None`: snapshot A did not observe the txn-file lock for a non-prewrite txn-file command.

Keeping the pair inside one wrapper removes impossible states such as `Some(TxnFileRef)` with `None` `TxnFile`, and makes stale validation a comparison between two optional txn-file snapshots.

`TxnFileCommand` must keep a stable `start_ts` independent of `txn_file_snapshot`. `CommandExt::ts()`, logging, metrics, latch metadata, process-time lookups, and user-meta construction must read this field instead of `txn_file_ref.start_ts`, because missing-lock commands no longer have a build-time `TxnFileRef`.

For prewrite builders, continue to construct a new `TxnFileRef` from the request chunks and region bounds, load the prepared chunks, and store `Some(TxnFileSnapshot { ... })`. This preserves the existing creation/merge path.

For non-prewrite builders, replace `build_txn_file_ref_from_region` with a helper that returns `Option<TxnFileSnapshot>`:

```rust
fn build_txn_file_snapshot(
    snap: &SnapAccess,
    start_ts: u64,
    user_meta: Option<UserMeta>,
) -> Option<TxnFileSnapshot> {
    let txn_file = snap.get_lock_txn_file(start_ts)?;

    let mut txn_file_ref = TxnFileRef::new();
    txn_file_ref.set_start_ts(start_ts);
    txn_file_ref.set_shard_ver(snap.get_version());
    txn_file_ref.set_chunk_ids(txn_file.chunk_ids());
    txn_file_ref.set_inner_lower_bound(Self::prepend_keyspace(txn_file.lower_bound(), snap));
    txn_file_ref.set_inner_upper_bound(Self::prepend_keyspace(txn_file.upper_bound(), snap));
    txn_file_ref.set_lock_val_prefix(txn_file.get_lock_val_prefix().to_vec());
    if let Some(user_meta) = user_meta {
        txn_file_ref.set_user_meta(user_meta.to_array().to_vec());
    }

    Some(TxnFileSnapshot { txn_file_ref, txn_file })
}
```

The implementation may avoid the `txn_file.chunk_ids()` allocation by adding a small iterator/slice helper to `TxnFile` if needed. The design requirement is equality with the current chunk sequence, not a specific allocation pattern.

When the helper returns `None`, the command must carry no synthetic `TxnFileRef`, no loaded empty `TxnFile`, and no whole-region metadata. Command-specific fields such as commit timestamp, resolve status, keys, and primary key remain in `inner_cmd` and continue to drive existing missing-lock logic.

### 2. Keep prewrite paths as creation/merge paths

`Prewrite` and `PrewritePessimistic` are not stale-rejected by the new check. They intentionally create a txn-file lock or merge with an existing same-transaction txn-file lock.

For these commands:

- `txn_file_snapshot` remains `Some` after building from request chunks.
- Existing `process_prewrite` / `process_pessimistic_prewrite` logic remains authoritative.
- Existing `try_merge_txn_file_locks` behavior remains unchanged, including use of an existing lock prefix when a same-transaction lock is merged.
- Existing duplicate prewrite, region-merge, and `storage.max-txn-file-locks-per-region` handling remains unchanged.
- Shared-lock prewrite rejection remains unchanged.

Prewrite continues to be the only path that may create or merge live txn-file lock coverage without returning `StaleCommand` for build/process differences.

### 3. Validate build-time txn-file snapshot against process-time txn-file snapshot

At the beginning of `TxnFileCommand::process_write`, after taking the process snapshot but before command-specific logic and before `self.modified` can generate `WriteData`, non-prewrite txn-file commands build the process-time txn-file snapshot from `snap.get_lock_txn_file(self.start_ts)` and compare it with the build-time optional txn-file snapshot:

```text
build-time snapshot:   self.txn_file_snapshot.as_ref()
process-time snapshot: current_txn_file_snapshot(snap, self.start_ts).as_ref()
```

If the two optional txn-file snapshots are not equal, classify the mismatch before returning. A shard-version mismatch means the command was built against stale shard metadata, so return `EpochNotMatch`; other lock-state mismatches return `StaleCommand`:

```rust
match compare_optional_txn_file_snapshot(self.txn_file_snapshot.as_ref(), current_snapshot.as_ref()) {
    TxnFileSnapshotCompare::Same => {}
    TxnFileSnapshotCompare::ShardVersionMismatch => return Err(epoch_not_match_region_error()),
    TxnFileSnapshotCompare::Mismatch => return Err(stale_command_region_error()),
}
```

This avoids separate command logic for `None` vs `Some` and `Some` vs `None`; both are simply optional-snapshot inequality. When both sides are `None`, equality succeeds and the command continues with existing missing-lock behavior. In that case the command must not emit `WriteData.txn_file`, because there is no live txn-file reference to persist.

This check must run for:

- `Commit`
- `Rollback`
- `TxnHeartBeat`
- `CheckTxnStatus`
- `ResolveLockLite`
- `ResolveLock`

It must not run for:

- `Prewrite`
- `PrewritePessimistic`

After equality passes for `Some(snapshot)` on both sides, refresh `self.txn_file_snapshot` from the process snapshot before executing command-specific logic. This keeps persistence based on snapshot B while proving the build-time latch coverage was still valid. Existing methods that currently read or mutate `self.txn_file_ref` and `self.txn_file` should read or mutate the refreshed `TxnFileSnapshot` instead.

### 4. Define equality using txn-file lock identity and current metadata

Two `TxnFileSnapshot` values are equal when all of the following match:

- `start_ts`
- `TxnFileId.shard_id`
- `TxnFileId.shard_ver` / `TxnFile::shard_ver()`
- chunk id sequence
- `TxnFile::lower_bound()`
- `TxnFile::upper_bound()`
- `TxnFile::get_lock_val_prefix()`

The identity and coverage fields ensure the command latches and processes the same key coverage. `lock_val_prefix` is included because heartbeat and `check_txn_status` can update TTL or `min_commit_ts`; using an older prefix can overwrite or ignore a newer lock state.

`shard_ver` is a special mismatch reason: if both snapshots contain a txn-file lock and their shard versions differ, return `EpochNotMatch` instead of `StaleCommand`. This matches the existing region-epoch semantics and lets the client refresh region metadata instead of treating the command as only a stale transaction command.

Compare `TxnFile` inner bounds, not `TxnFileRef.inner_lower_bound` / `inner_upper_bound`, because `TxnFileRef` stores outer/keyspace-prepended bounds for raft persistence while `TxnFile` stores inner bounds for in-memory lookup. Both snapshots are available as `TxnFile`, so comparing inner bounds avoids false mismatches across API v2 keyspace encoding.

The equality helper should be allocation-light:

- compare scalar fields directly;
- compare bounds and lock prefix by borrowed slices;
- compare chunk ids without materializing multiple temporary vectors where practical.

### 5. Preserve scheduler latch invariants with a concrete missing-lock marker

`TaskContext::new` requires every write command to produce a write lock. Today `TxnFileCommand::gen_lock` achieves that by setting `Lock.txn_file = Some(self.txn_file.clone())`.

After `TxnFileCommand::txn_file_snapshot` becomes optional, a missing-lock command must not accidentally become a read/no-op latch. The implementation should keep a txn-file write-latch marker for missing-lock commands while keeping persistence metadata as `None`.

Use a scheduler-only latch target instead of fabricating a dummy `TxnFile`:

```rust
#[derive(Clone, Debug)]
pub enum TxnFileLatchTarget {
    Present(TxnFile),
    Missing { start_ts: u64 },
}

impl TxnFileLatchTarget {
    fn key_hash_exists(&self, key_hashes: &[u64]) -> bool {
        match self {
            TxnFileLatchTarget::Present(txn_file) => txn_file.key_hash_exists(key_hashes),
            TxnFileLatchTarget::Missing { .. } => false,
        }
    }

    fn is_txn_file_command(&self) -> bool {
        true
    }
}

pub struct Lock {
    // existing fields...
    pub txn_file_latch: Option<TxnFileLatchTarget>,
}
```

The behavior is:

- `TxnFileCommand::txn_file_snapshot: Option<TxnFileSnapshot>` remains the build-time observed lock and persistence/process comparison input.
- `TxnFileCommand::gen_lock` uses:
- `Some(TxnFileLatchTarget::Present(snapshot.txn_file.clone()))` when `self.txn_file_snapshot` is `Some(snapshot)`;
  - `Some(TxnFileLatchTarget::Missing { start_ts: self.start_ts })` when `self.txn_file_snapshot` is `None`.
- `Lock::is_write_lock()` treats `txn_file_latch.is_some()` as a write lock.
- `GlobalLatches::acquire` and `GlobalLatches::release` treat `txn_file_latch.is_some()` as the txn-file latch path.
- `RegionTxnLatch::acquire_txn_lock` treats both `Present` and `Missing` as txn-file commands, so txn-file commands still serialize with one another.
- `RegionTxnLatch::conflict_with_txn_latch` calls `TxnFileLatchTarget::key_hash_exists`; a missing-lock marker never conflicts with normal per-key commands because it has no known key coverage.
- `RegionTxnLatch::release_txn_lock` must compare `start_ts` and `cid` as it does today and must not require a `Present(TxnFile)` target.

The missing-lock latch marker exists only for scheduler serialization. It must not be written to `TxnFileRef`, must not be exposed through `TxnFileCommand::txn_file_snapshot`, must not be used by transaction logic, and must not hide the `None` state from the process-time stale check.

This preserves region txn-latch ordering between txn-file commands and prevents a missing-lock command from racing with a txn-file prewrite after its process snapshot is taken. It intentionally does not block normal per-key commands, because no build-time txn-file coverage exists to compare against their key hashes.

### 6. Return retryable region errors only before any write is emitted

The stale check runs before the command produces `WriteResult`, before `WriteData.txn_file` is set, before `components/cloud_server/src/raftkv.rs::modifies_to_requests` can build a txn-file custom raft request, and before raft proposal. Therefore the server can safely return a region error:

```rust
fn stale_command_region_error() -> crate::storage::txn::Error {
    let mut err = errorpb::Error::default();
    err.set_stale_command(errorpb::StaleCommand::default());
    kv::ErrorInner::Request(err).into()
}

fn epoch_not_match_region_error() -> crate::storage::txn::Error {
    let mut err = errorpb::Error::default();
    err.set_epoch_not_match(errorpb::EpochNotMatch::default());
    kv::ErrorInner::Request(err).into()
}
```

`storage::errors::extract_region_error_from_error` already extracts `kv::ErrorInner::Request(errorpb::Error)` through the storage/txn/mvcc error chain, so no new error type is required.

Do not return `StaleCommand` or `EpochNotMatch` from this validation after `WriteData` is generated, after an async write is submitted, after `WriteEvent::Proposed`, or after the result could be applied. If the command may have been proposed or applied, it must use the existing undetermined-result path instead.

### 7. Keep final persistence explicit

Txn-file persistence is all-or-nothing through `WriteData.txn_file`:

```text
TxnFileCommand::process_write
  -> WriteData.txn_file = Some(TxnFileWriteData { txn_file_ref, ... })
  -> cloud_server::raftkv::modifies_to_requests
  -> CustomRequest::set_txn_file
  -> rfstore preprocess / apply
  -> kvengine TXN_FILE_REF property
```

For non-prewrite commands:

- If stale validation fails because `shard_ver` changed, return `EpochNotMatch` and emit no `WriteData`.
- If stale validation fails for any other lock-state mismatch, return `StaleCommand` and emit no `WriteData`.
- If both build and process snapshots are `None`, preserve existing missing-lock command behavior and emit no txn-file metadata.
- If validation passes with `Some`, any final commit/rollback/heartbeat/check-status/resolve update must be built from the refreshed process-time `TxnFileSnapshot`.

This prevents the old whole-region synthetic reference from reaching `Peer::preprocess_txn_file_ref`, `Applier::exec_txn_file_ref`, or `Engine::write_txn_file_ref`.

## Correctness Argument

### Comparison with normal transaction commands

Normal commands latch concrete request keys:

- `Commit` latches `keys` in `src/storage/txn/commands/commit.rs`.
- `Rollback` latches `keys` in `src/storage/txn/commands/rollback.rs`.
- `CheckTxnStatus` latches `primary_key` in `src/storage/txn/commands/check_txn_status.rs`.

The later write processing reads the same keys from the process snapshot. If leadership or region epoch is stale, existing raft/in-memory-lock checks produce region errors such as `StaleCommand` or `EpochNotMatch`.

Txn-file commands cannot latch every key directly from the request. They latch by `TxnFile` key coverage. Therefore stale txn-file metadata means stale latch coverage. The proposed check restores the normal-command invariant: the key coverage used for latching must still match the state used for transaction logic.

### Missing-lock state

When both build and process snapshots see no txn-file lock, there is no stale metadata mismatch. The command should keep existing missing-lock behavior:

- `Commit` may use request keys to detect already-committed state or return `TxnLockNotFound`.
- `Rollback` may check request keys and return success when appropriate.
- `CheckTxnStatus` may inspect the primary key and commit/rollback record.
- `ResolveLock` and `ResolveLockLite` may ignore missing locks according to current resolve semantics.

The important change is that no synthetic whole-region `TxnFileRef` is persisted.

### Retry safety

Returning `StaleCommand` or `EpochNotMatch` is correct because the check happens before any mutation is proposed. A retry will rebuild the command from a newer snapshot and either:

- observe the new txn-file lock and latch the right coverage;
- observe that the lock is gone and follow the existing missing-lock path;
- observe the same lock and proceed normally.

Client behavior was verified in `/data/nvme0n1/home/pingyu/workspace/client-go`:

- `internal/locate/region_request.go::sendReqState.next` retries retriable region errors.
- `internal/locate/region_request.go::RegionRequestSender.onRegionError` treats `StaleCommand` as retryable.
- `config/retry/config.go` defines `BoStaleCmd`.
- `txnkv/transaction/prewrite.go` and `txnkv/transaction/commit.go` route region errors through retry/backoff/relocate logic.
- `txnkv/transaction/commit.go` only escalates `UndeterminedResult` for primary commit; `StaleCommand` remains a retryable region error.

Therefore these retryable region errors are safe only because this design returns them before proposal/apply.

## Edge Cases

- **Heartbeat updates TTL or min_commit_ts between snapshots**: `lock_val_prefix` differs, so the command returns `StaleCommand` and retries with fresh metadata.
- **CheckTxnStatus updates lock metadata between snapshots**: same as heartbeat; retry avoids overwriting newer metadata.
- **Region merge expands same transaction lock coverage**: differing chunk IDs or bounds returns `StaleCommand` for non-prewrite commands. Prewrite still uses `try_merge_txn_file_locks`.
- **Lock disappears between snapshots**: return `StaleCommand`, retry, then process the new missing-lock state.
- **Lock appears between snapshots**: return `StaleCommand`, retry, then latch/process the real txn-file lock.
- **Both snapshots miss the lock**: optional txn-file snapshots are equal; preserve existing command semantics and emit no synthetic txn-file metadata.
- **Build snapshot has a lock but process snapshot has the same chunks with a newer lock prefix**: return `StaleCommand`, because TTL/min-commit-ts updates must not be lost.
- **Process snapshot has the same lock but a different shard version**: return `EpochNotMatch`; retry will refresh region metadata and rebuild against the current shard metadata, avoiding `Peer::preprocess_txn_file_ref` epoch mismatch caused by stale command metadata.
- **Missing-lock latch marker is first in `RegionTxnLatch`**: normal per-key commands do not conflict with it, but later txn-file commands still queue behind it. This is intentional because no missing-lock coverage can be matched against normal key hashes.

## Test Plan

Add targeted coverage near existing txn-file tests rather than creating a new suite.

### Unit tests in `src/storage/txn/commands/txn_file.rs`

- `test_optional_txn_file_snapshot_equality`: one table-driven test for the full optional equality matrix:
  - `None` vs `None` is equal.
  - `None` vs `Some` is not equal.
  - `Some` vs `None` is not equal.
  - `Some` vs identical `Some` is equal.
  - `Some` vs `Some` with different `chunk_ids` is not equal.
  - `Some` vs `Some` with different `lower_bound` or `upper_bound` is not equal.
  - `Some` vs `Some` with different `lock_val_prefix` is not equal.
  - `Some` vs `Some` with different `shard_id` is not equal and returns the non-epoch mismatch result.
  - `Some` vs `Some` with different `shard_ver` returns the epoch mismatch result.
- `test_missing_txn_file_snapshot_build_state`: non-prewrite builder returns `None` instead of synthesized whole-region metadata.
- `test_missing_txn_file_snapshot_does_not_emit_txn_file_ref`: when build and process snapshots both miss the lock, `process_write` preserves the command result but leaves `WriteData.txn_file` as `None`.

### Unit tests in `src/storage/txn/region_latch.rs`

- `test_missing_txn_file_latch_target_behavior`: one combined test that verifies `TxnFileCommand::gen_lock` returns `TxnFileLatchTarget::Missing`, `Lock::is_write_lock()` is true, the marker enters the txn-file latch path, normal per-key commands are not blocked because `key_hash_exists` returns false, and later txn-file commands still queue behind the missing-marker txn-file command.

### Integration/failpoint tests

Use existing failpoints and test locations:

- `src/storage/txn/scheduler.rs::txn_before_process_write`
- `src/storage/txn/scheduler.rs::scheduler_async_snapshot_finish`
- `src/storage/txn/commands/txn_file.rs::txn::txn_file_process_commit_finish`
- `tests/cloud_engine/transaction/txn_file.rs`
- `tests/cloud_engine_failpoints/test_txn_file.rs`
- `tests/cloud_engine_failpoints/cases/test_transaction.rs` if a reusable region-error assertion helper is needed

Required scenarios:

1. Build snapshot misses the txn-file lock, process snapshot sees it: command returns region error `StaleCommand` and emits no txn-file write.
2. Build snapshot sees the txn-file lock, process snapshot misses it: command returns `StaleCommand` instead of `TxnLockNotFound` on the first attempt.
3. Both snapshots see the same `start_ts` but different chunks, bounds, shard id, or lock prefix: command returns `StaleCommand`; if only the shard version differs, command returns `EpochNotMatch`.
4. Both snapshots miss the lock: existing missing-lock behavior is preserved and no synthetic txn-file metadata is persisted.
5. `Prewrite` and `PrewritePessimistic` still pass existing duplicate/merge tests, including `test_txn_file_lock_limit_merge_same_start_ts`.

Relevant existing tests to extend or mirror:

- `tests/cloud_engine/transaction/txn_file.rs::test_commit_primary_region_after_merge_reprewrite`
- `tests/cloud_engine/transaction/txn_file.rs::test_commit_primary_region_after_merge_reprewrite_with_source_rollback`
- `tests/cloud_engine/transaction/txn_file.rs::test_txn_file_lock_rejects_normal_rpc_then_commits`
- `tests/cloud_engine/transaction/txn_file.rs::test_txn_file_split_active_resolve_uses_heartbeat_updated_ttl`
- `tests/cloud_engine/transaction/txn_file.rs::test_txn_file_lock_limit_merge_same_start_ts`
- `tests/cloud_engine_failpoints/cases/test_in_memory_pessimistic_lock.rs` stale-command response patterns

## Rollout Notes

- Keep logs at `debug` or `info` with `start_ts`, region id, and a compact mismatch reason; avoid logging raw keys or large chunk lists at high severity.
- Add a metric counter only if existing txn-file stale/retry metrics are insufficient.
- Update `doc/features/txn_file.md` after implementation to describe explicit missing-lock state and stale retry behavior.
- Update maintainer guidance only if the implementation changes scheduler latch invariants beyond the local `TxnFileLatchTarget` adaptation.

## Summary

The issue exists because txn-file commands latch and carry persistence metadata from snapshot A but execute transaction logic on snapshot B. The fix is to make missing txn-file locks explicit with one optional build-time txn-file snapshot, validate that optional value against the process-time txn-file snapshot for non-prewrite commands, and return a retryable region error before any write is proposed when they differ: `EpochNotMatch` for shard-version mismatch, otherwise `StaleCommand`. Prewrite remains the creation/merge path, and scheduler latch invariants must be preserved with a non-persisted missing-lock latch marker.
