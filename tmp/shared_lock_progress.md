# Shared Lock Backport Progress

Last updated: 2026-04-13

## Scope Decisions

- Target repo: `/home/ywxk/src/cloud-storage-engine`
- Upstream references:
  - `/home/ywxk/src/tikv_master`
  - `/home/ywxk/src/tidb`
  - `/home/ywxk/src/client-go`
  - `/home/ywxk/src/kvproto`
- This backport currently treats txn-file-related shared-lock work as out of
  scope.
- `allow_lock_with_conflict` remains unsupported in cloud engine.

## Current Status

- Plan document is recorded in `tmp/shared_lock.md`.
- Phase 1 is completed.
- Phase 2 is completed.
- Later phases are not started yet:
  - normal transaction lifecycle
  - lock wait / deadlock / scheduler
  - rfstore shared-lock apply semantics
  - broader cloud-engine integration coverage beyond Phase 2 scan-lock tests

## Phase 1 Completed

### 1. kvproto wiring

- Verified local `kvproto` already contains:
  - `kvrpcpb::Op::SharedLock`
  - `kvrpcpb::Op::SharedPessimisticLock`
  - `LockInfo.shared_lock_infos`
- Switched this repo to use the local shared-lock-capable `kvproto` checkout by
  enabling:
  - `[patch.'https://github.com/pingcap/kvproto']`
  - `kvproto = { path = "../kvproto" }`
- `Cargo.lock` now resolves `kvproto` via the local path override instead of the
  old pinned git commit.

### 2. txn_types shared-lock foundation

Implemented in:

- `components/txn_types/src/lib.rs`
- `components/txn_types/src/types.rs`
- `components/txn_types/src/lock.rs`
- `components/txn_types/src/write.rs`

Added:

- `MutationType::SharedLock`
- `Mutation::SharedLock`
- `Mutation::make_shared_lock`
- protobuf mapping from `kvrpcpb::Op::SharedLock`
- `LockType::Shared`
- `LockOrSharedLocks`
- `SharedLocks`
- `parse_lock`
- `decode_lock_type`
- `decode_lock_start_ts`
- shared-lock `LockInfo` export using `shared_lock_infos`
- shrink-only support
- insert / update / remove / filter / truncate helpers for shared-lock holders

Important encoding choice:

- Existing cloud lock encoding for normal non-shared locks was preserved.
- Shared locks were added as a new lock payload shape on top of the current
  cloud fork encoding.
- No txn-file-specific shared-lock behavior was introduced.

### 3. Minimal compile-surface updates

Updated the immediate dependent matches and wrappers so the new enums/types
compile cleanly:

- `src/storage/types.rs`
- `src/storage/txn/commands/prewrite.rs`
- `components/cdc/src/old_value.rs`
- `src/storage/mvcc/mod.rs`
- `components/test_cloud_server/src/client.rs`
- `components/rfstore/src/store/apply.rs`

Current temporary boundary:

- `components/rfstore/src/store/apply.rs` still contains a temporary
  `unreachable!()` branch for `LockType::Shared`.
- This is intentional for Phase 1. Real shared-lock apply behavior is deferred
  to the rfstore phase.

## Tests And Validation Already Run

- `cargo test -p txn_types --lib`
- `cargo check -p tikv -p rfstore -p cdc -p test_cloud_server --lib`
- `make format`
- `make clippy`

All of the above passed after the Phase 1 changes.

## Notes From Implementation

- Adding `InvalidOperation(String)` to `txn_types::ErrorInner` was necessary for
  `SharedLocks` holder-level update APIs.
- `src/storage/mvcc/mod.rs` was updated to map that new txn-types error into
  `ErrorInner::Other(...)` for now.
- A pre-existing debug-format test in `txn_types` needed adjustment because this
  cloud fork already includes `is_txn_file` in `Lock` debug output and relies on
  global redact state.

## Phase 2 Completed

### 1. Cloud reader / MVCC read surface

Implemented in:

- `src/storage/mvcc/reader/cloud_reader.rs`
- `src/storage/mvcc/reader/reader.rs`
- `src/storage/mvcc/mod.rs`
- `src/storage/mod.rs`
- `src/storage/mvcc/txn.rs`

Changed:

- `CloudReader::load_lock[_with_raw_key]` now returns
  `Option<LockOrSharedLocks>`.
- `SnapshotReader::load_lock` and `MvccReader::load_lock` now return
  `Option<LockOrSharedLocks>`.
- `CloudReader::scan_locks` and `MvccReader::scan_locks` now return shared-lock
  wrappers when the lock CF entry contains shared-lock bytes.
- Shared-lock scan hard-limit semantics now count inner holders, not wrapper
  keys.
- `Storage::scan_lock` now exports shared-lock wrappers as protobuf
  `LockInfo { lock_type = SharedLock, shared_lock_infos = ... }`.

### 2. Read-path consumer updates

Adjusted the lock-reading consumers that were affected by the new return type:

- normal storage transaction command/actions under `src/storage/txn/...`
- `components/resolved_ts/src/scanner.rs`
- `components/cdc/src/initializer.rs`
- `components/replication_worker/src/lib.rs`
- `components/native_br/src/lock.rs`

Current boundary:

- write/apply semantics for shared locks are still intentionally deferred to the
  later transaction lifecycle and rfstore phases.
- read-side callers that are outside Phase 2 but could now encounter shared-lock
  bytes were updated to avoid parse panics and to either ignore shared locks
  when they are irrelevant (`resolved_ts`, CDC resolver, replication worker
  scan-lock) or fail conservatively (`native_br` lock resolver).

### 3. Phase 2 tests

Added:

- `tests/cloud_engine/transaction/shared_lock_scan.rs`

Coverage:

- cloud reader scan-lock exports one shared wrapper with
  `Op::SharedLock` and `shared_lock_infos`
- hard limit truncates by inner shared-holder count

## Tests And Validation For Phase 2

- `cargo test --package tests --test cloud_engine --features testexport shared_lock`
- `make format`
- `make clippy`

All of the above passed after the Phase 2 changes.

## Next Recommended Step

Start Phase 3 from `tmp/shared_lock.md`:

- implement normal transaction lifecycle semantics for shared locks on the
  lock-CF path
- keep txn-file-specific shared-lock behavior deferred unless requirements
  change

## PR / Cleanup Reminder

Before opening a final upstreamable PR, revisit whether the local `kvproto`
path patch should remain or be replaced by the final merged git revision.
