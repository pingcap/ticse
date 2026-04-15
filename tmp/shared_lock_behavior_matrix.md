# Shared Lock Cloud-vs-Upstream Behavior Matrix

Last updated: 2026-04-15

## Scope / Assumptions

- This matrix is for the cloud-engine fork in
  `/home/ywxk/src/cloud-storage-engine`.
- For cloud engine, the active transaction-status / commit-record lookup path is
  the cloud reader (`src/storage/mvcc/reader/cloud_reader.rs`).
- The non-cloud reader / overlapped-write path is treated as deprecated code
  for cloud engine and is not part of the supported runtime surface here.
- Cloud engine has no default CF in normal operation.
- Cloud engine stores rollback records and committed `WriteType::Lock` records
  in `EXTRA_CF`, not `WRITE_CF`.
- Pipelined DML / `generation > 0` is currently unsupported in cloud engine, so
  upstream generation-specific protection rules are intentionally out of scope.
- Shared-lock transactions are not allowed to:
  - use async commit
  - use 1PC
  - use fair-locking / `allow_lock_with_conflict`
  - use a shared-lock key as the transaction primary key

## Logical Compatibility Summary

| Path | Upstream logical result | Cloud-engine result | Cloud-specific difference | Risk |
| --- | --- | --- | --- | --- |
| `Prewrite` shared lock | Writes/updates `SharedLocks`; rejects async commit / 1PC | Same | Rejection is enforced earlier at command layer too | Low |
| `Commit` shared lock | Removes holder, writes `WriteType::Lock`, updates/removes `SharedLocks` | Same | Cloud writes committed `LOCK` status into `EXTRA_CF`; mixed long-value `Put` replay falls back through `commit_lock(...)` | Low |
| `Cleanup` / rollback shared lock | Removes holder, writes rollback if needed | Same | Cloud rollback record lands in `EXTRA_CF`; no rollback collapse | Low |
| `ResolveLock` on shared holders | Per-holder commit / rollback with pending-lock awareness | Same | Same logical per-holder flow, but physical write layout differs | Low |
| `PessimisticRollback` on shared holder | Removes only matching shared pessimistic holder | Same | Uses batch `shared_lock_lifecycle` to force custom-log path | Low |
| `CheckTxnStatus` on shared-locked key | Rejects as primary mismatch | Same | Shared locks cannot be primaries in both designs | Low |
| `TxnHeartBeat` on shared-locked key | Rejects as primary mismatch | Same | Same invariant; cloud also skips unsupported pipelined-DML min-commit-ts behavior | Low |
| `CheckSecondaryLocks` on shared lock | Upstream checks commit record directly because async-commit txns never write shared locks | Cloud explicitly errors if the target txn is found in `SharedLocks` | Defensive divergence for invalid input only | Low |
| Apply replay | Replays committed state-machine result | Same | Cloud replays `LOCK` / rollback via `EXTRA_CF` and uses `SharedLockModifies` for holder-level lock-CF updates | Low |

## Important Physical Differences

### 1. Commit-record lookup source

- Upstream `get_txn_commit_record(...)` scans `WRITE_CF` and can return
  `OverlappedRollback` / `overlapped_write`.
- Cloud `get_txn_commit_record(...)` checks `WRITE_CF` first, then synthesizes
  rollback / `WriteType::Lock` status from `EXTRA_CF`.
- Cloud therefore returns the same logical transaction status, but from a
  different physical layout.

### 2. Rollback storage

- Upstream may collapse unprotected rollback records in `WRITE_CF`.
- Cloud keeps rollback metadata in `EXTRA_CF`, so rollback collapse is a no-op.
- This changes storage shape, not the logical txn-status result.

### 3. Committed `LOCK` record storage

- Upstream stores committed `WriteType::Lock` records in `WRITE_CF`.
- Cloud stores the equivalent commit-status record in `EXTRA_CF`.
- Readers and status checks stay correct as long as they go through the cloud
  reader path.

### 4. No default CF

- Upstream may read value bytes from default CF when replaying commits.
- Cloud commit/apply relies on lock-carried short value or lock-based fallback
  replay, so no default-CF round trip is needed in the normal cloud path.

## Intentional Defensive Divergences

### `CheckSecondaryLocks` on shared-lock txn

- Upstream accepts the shape and infers status from the commit record because a
  valid async-commit txn never writes shared locks anyway.
- Cloud explicitly returns an error if the requested `start_ts` is still present
  inside `SharedLocks`.
- This is stricter, but only for an already-invalid caller pattern.

### `allow_lock_with_conflict`

- Upstream fair-locking supports resumable pessimistic-lock behavior.
- Cloud engine rejects `allow_lock_with_conflict`.
- This is intentionally out of scope until fair-locking is supported in cloud
  engine.

## Current Risk Assessment

### Safe under current cloud-engine invariants

- The behavior matrix matches upstream at the logical MVCC level for the
  supported cloud-engine surface.
- The major differences are storage-layout differences (`EXTRA_CF` vs
  `WRITE_CF`) and stricter rejection of unsupported request shapes.

### Main future risks

1. Any future cloud-engine code that bypasses the cloud reader and inspects only
   `WRITE_CF` / `seek_write(...)` would miss rollback or committed `LOCK` status
   records that live in `EXTRA_CF`.
2. If cloud engine later enables pipelined DML, the current omission of
   upstream `generation`-based rollback protection must be revisited.
3. If the shared-lock custom-log builder ever starts emitting
   `Delete(CF_WRITE)` inside `SharedLockModifies`, the current behavior is:
   - `debug_assert!` in debug builds
   - `error!` log in release builds
   - ignore the delete because current cloud-engine semantics keep rollback
     metadata in `EXTRA_CF`

## Recommendation on `Delete(CF_WRITE)` in `SharedLockModifies`

- Keep it non-fatal for now.
- Use `debug_assert!` + `error!`, not `assert!`.
- Reason: under current cloud-engine invariants, ignoring the delete is still
  safe, so crashing the process would be stronger than the actual correctness
  requirement.
- If a future feature makes `Delete(CF_WRITE)` semantically meaningful in that
  path, revisit the builder/apply design together and upgrade it deliberately.
