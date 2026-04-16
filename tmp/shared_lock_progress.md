# Shared Lock Backport Progress

Last updated: 2026-04-16

## Scope Decisions

- Target repo: `/home/ywxk/src/cloud-storage-engine`
- Upstream references:
  - `/home/ywxk/src/tikv_master`
  - `/home/ywxk/src/tidb`
  - `/home/ywxk/src/client-go`
  - `/home/ywxk/src/kvproto`
- This backport keeps shared-lock txn-file lifecycle support out of scope.
  Txn-file conflict/read paths still need to tolerate shared-lock wrappers
  written by other transactions in `LOCK_CF`.
- `allow_lock_with_conflict` remains unsupported in cloud engine.
- Non-negotiable shared-lock assumptions:
  - shared-lock transactions must not use async commit; the command path
    rejects this shape, and 1PC remains rejected too
  - shared-lock transactions must not use fair locking /
    `allow_lock_with_conflict`
  - shared-lock keys must stay secondary-only; do not choose a shared-lock key
    as the transaction primary key
  - txn-file transactions must remain non-shared; do not encode shared-lock
    state into txn-file lock prefixes or commit it via txn-file metadata
  - shared-lock traffic must remain disabled during rolling upgrade; the
    cluster-version / feature-gate mechanism may only enable it after every
    store is upgraded

## Current Status

- Plan document is recorded in `tmp/shared_lock.md`.
- Phase 1 is completed and committed.
- Phase 2 is completed and committed.
- Phase 3 is committed locally and on the remote backup branch.
- Phase 4 is now committed locally:
  - commit: `7f73a6f30`
  - message: `storage: backport shared lock phase 4 wait semantics`
- The Phase 4 commit also carries the Phase 3 follow-ups from the later
  reviews:
  - versioned compact `Commit` log support for delete-only stale pessimistic
    unlocks
  - mixed-batch cloud-engine test coverage for that stale-pessimistic commit
    case
  - restored upstream NOTE for `maybe_shared_lock_shrink`
  - corrected `LockWaitEntry::is_shared_lock` doc comment
  - explicit v0 compact-commit comment documenting that `commit_lock(...)`
    still deletes the lock as an apply side effect
- A minimal cloud apply/custom-log fallback was implemented together with Phase
  3 because cloud-engine shared-lock commits and rollbacks cannot work without
  updating `rfstore` apply semantics for holder-level lock-CF mutations.
- Phase 5 / 6 are now finished on this branch:
  - Phase 5: finished the remaining `rfstore` apply/preprocess audit
  - Phase 5: hardened legacy compact-commit replay so unexpected shared-lock
    bytes panic with an explicit invariant message instead of being parsed as a
    normal lock
  - Phase 5: added a targeted `rfstore` unit test for that legacy replay
    invariant
  - Phase 6: added restart coverage for persisted shared-lock state
  - Phase 6: added rfengine compaction/restart failpoint coverage proving the
    shared-lock-related custom-log payloads survive WAL rotation and replay
  - Phase 6 audit conclusion: no direct `rfengine` code changes are needed for
    this backport
- Post-Phase-6 defensive follow-up is committed locally:
  - shared-lock prewrite now has explicit command-level rejection for
    async-commit and 1PC
  - valid shared-lock pessimistic prewrite is covered to ensure it sets
    `shared_lock_lifecycle`
  - `allow_lock_with_conflict` rejection is covered for shared-lock acquire on
    cloud engine
  - `CheckSecondaryLocks`, `TxnHeartBeat`, cleanup, pessimistic rollback,
    shared-lock custom-log replay, and mixed delete-primary + shared-secondary
    cloud paths all have targeted regression coverage
- Added a cloud-vs-upstream reference matrix in
  `tmp/shared_lock_behavior_matrix.md`:
  - confirms the logical MVCC behavior still matches upstream for the supported
    cloud-engine surface
  - documents the intentional physical-layout differences (`EXTRA_CF` for
    rollback / committed `LOCK` status, no default CF in normal cloud flow)
  - records that cloud reader is the only supported status/commit-record lookup
    path for cloud engine; non-cloud reader paths are deprecated here
  - records that `generation`-specific upstream behavior stays out of scope
    until pipelined DML is supported on cloud engine
  - records the current policy for unexpected
    `SharedLockModifies::Delete(CF_WRITE)`: keep `debug_assert!`, add release
    `error!`, do not upgrade to `assert!` yet
- Phase 7 secondary-consumer follow-up is finished on this branch:
  - `resolved_ts` / `cdc` now match upstream shared-lock filtering semantics
  - cloud-only `native_br` now drops stale shared-lock wrappers during restore
    lock resolution instead of erroring
  - the Phase 7 review / polish follow-ups are also applied:
    - comprehensive comments for all intentional cloud-engine
      shared-lock/non-shared non-distinction paths
    - native-BR note documenting why `shared_lock_lifecycle` remains sticky for
      the whole in-memory batch after seeing shared-lock work
    - native-BR note documenting that `locks_cnt` counts shared holders, not
      just physical `LOCK_CF` keys
    - explicit txn-file note that shared-lock txn-file lifecycle stays out of
      scope even though txn-file conflict/read paths now tolerate
      shared-lock wrappers from other transactions in `LOCK_CF`
- The accepted code-review regressions are fixed and committed locally:
  - commit: `050fb0327`
  - message: `storage: fix shared-lock review regressions`
  - CloudStore point/range reads now use shared-lock-aware lock parsing
  - CloudDeltaScanner skips shared-lock wrappers
  - new shared-lock holders are rejected on shrink-only wrappers
  - shared-lock commits now pass through the common backup-ts /
    `min_commit_ts` validation
  - legacy waiter updates avoid unnecessary deadlock re-detection because cloud
    engine rejects fair locking
- Phase 8 transaction-command matrix coverage is now committed locally:
  - commit: `14b79374b`
  - message: `tests: expand shared-lock command matrix coverage`
  - added direct cloud-engine KV-RPC tests for shared-lock command behavior
    that was still only covered at lower layers
  - new cloud tests now cover:
    - prewrite rejection for shared-lock async-commit / 1PC requests
    - cleanup removing only the matching shared holder
    - pessimistic rollback removing only the matching shared holder
    - resolve-lock preserving a pending shared holder after another holder
      commits
    - txn-heartbeat rejecting a shared-lock key as invalid primary
    - check-secondary-locks rejecting the invalid shared-lock target shape
  - shared wait-manager refresh coverage now includes the
    `waiter_manager.rs::test_wait_table_update_shared_waiter_when_lock_ts_is_unchanged`
    unit test for shared wait-info updates when the lock ts stays the same
- The shared-lock parser/API hardening follow-up is now committed locally on
  top of Phase 8:
  - `txn_types::parse_non_shared_lock(...)` is the explicit public parser for
    invariant-based non-shared lock bytes
  - low-level `Lock::parse(...)` / `SharedLocks::parse(...)` are now internal
    to `txn_types`, so future non-test callers cannot accidentally bypass the
    shared-lock-aware parsing APIs
  - txn-file conflict/read paths now tolerate shared-lock wrappers from other
    transactions while still enforcing the invariant that txn-file
    transactions themselves remain non-shared
  - parser-sensitive lock-CF readers / scanners / diagnostics now use either
    `parse_lock(...)` or `parse_non_shared_lock(...)` based on their invariant
  - there are no remaining non-test direct `Lock::parse(...)` call sites
    outside `txn_types`, and `Lock::parse_ts()` is gone from the external API
- The core cloud-engine shared-lock backport is now code-complete under the
  agreed invariants. Remaining work, if any, is E2E validation, performance
  comparison, and production feature-gate / rollout wiring rather than more
  MVCC behavior backporting.

## Fresh Session TL;DR

- The current Phase 3 design is settled on the simpler cloud-engine approach:
  - keep only batch-level `shared_lock_lifecycle`
  - do not use `shared_lock_keys`
  - do not split mixed batches per key
  - do not emit mixed top-level `ResolveLock` containers from commit/rollback
- Cloud custom-log rule:
  - no shared-lock lifecycle in batch -> keep the original compact custom-log
    path untouched
  - any shared-lock lifecycle work in batch -> emit the whole batch as
    `SharedLockModifies`
- `rfstore::apply` was hardened so mixed batches are still safe:
  - an ordinary long-value `WriteType::Put` replayed through
    `SharedLockModifies` falls back to normal `commit_lock(...)` behavior
  - legacy compact `Commit` replay now preserves the existing fatal apply
    invariant handling and panics if shared-lock bytes ever leak into the
    non-shared path
- Non-shared compact `Commit` now has one cloud-specific extension:
  - when a `Commit` batch contains a delete-only stale pessimistic unlock, it
    emits a versioned compact commit payload so apply can replay the lock
    removal instead of silently dropping it
  - ordinary non-shared compact commit batches still keep the legacy v0 stream
- Mixed-version rollout note:
  - the versioned compact `Commit` payload is not backward compatible with old
    binaries that only understand the legacy v0 stream
  - shared-lock rollout therefore depends on a cluster-version / feature-gate
    mechanism and must stay disabled until every store in the cluster is
    upgraded
  - inline code comments now mark the version-1 compact-commit builder /
    decoder sites so this constraint is visible without reading only the handoff
    notes
- Non-negotiable assumptions for this branch:
  - shared-lock transactions do not use async commit
  - shared-lock transactions do not use fair locking /
    `allow_lock_with_conflict`
  - shared-lock keys stay secondary-only and are not chosen as transaction
    primaries
  - txn-file transactions remain non-shared; shared-lock state is not encoded
    into txn-file lock prefixes or committed through txn-file metadata
  - shared-lock traffic stays behind the feature gate until rolling upgrade is
    complete and all stores can decode the new shared-lock-related log shapes
- Fair-locking / `allow_lock_with_conflict` / resumed pessimistic-lock handling
  remains out of scope on cloud engine.
- For cloud engine, treat `src/storage/mvcc/reader/cloud_reader.rs` as the
  only supported transaction-status / commit-record lookup path. The non-cloud
  reader / overlapped-write path is deprecated code for this fork.
- The parser/API hardening follow-up now narrows the public parse surface:
  - `parse_lock(...)` is the shared-lock-aware public parser for lock-CF bytes
  - `parse_non_shared_lock(...)` is the explicit invariant-based public parser
    when shared-lock wrappers are impossible by design
  - low-level `Lock::parse(...)` / `SharedLocks::parse(...)` stay inside
    `txn_types`
  - non-test callers outside `txn_types` no longer use `Lock::parse(...)`
    directly, and `Lock::parse_ts()` no longer has external callers
- Current targeted tests, restart/recovery coverage, `make format`, and
  `make clippy` all pass on the current worktree state, including the latest
  parser-hardening tests.

## Current Checkpoint

- Current working branch: `cfzjywxk/shared_lock`
- Current HEAD contains the parser/API hardening follow-up on top of the
  Phase 8 test expansion.
- Current Phase 8 commit: `14b79374b`
  - message: `tests: expand shared-lock command matrix coverage`
- Current max-lock-ts compatibility fix: `ba90ccfac`
  - message: `txn_types, kvengine: preserve max_lock_ts for shared lock SSTs`
- Previous review-regression fix: `050fb0327`
  - message: `storage: fix shared-lock review regressions`
- Current Phase 4 commit: `7f73a6f30`
  - message: `storage: backport shared lock phase 4 wait semantics`
- Previous Phase 3 commit: `1b39e4d81`
  - message: `storage: backport shared lock phase 3 cloud lifecycle`
- Remote backup branch:
  - `origin/cfzjywxk/shared_lock`
- `dev` still points at the Phase 2 commit:
  - `9e6639699` (`storage: backport shared-lock phase 2 read path`)
- Phase 1 commit in history: `15724ed51`
- Phase 2 commit in history: `9e6639699`
- `tmp/shared_lock_handoff.md` records the important discussion conclusions and
  the reasoning behind the cloud-specific Phase 3 design.
- `tmp/shared_lock_behavior_matrix.md` records the current upstream-vs-cloud
  behavior matrix and the remaining future-risk boundaries.
- Phase 5 / Phase 6 are complete on this branch.
- Phase 7 secondary consumers are complete on this branch.
- If we continue, the next substantive work is E2E validation, performance
  comparison, and production feature-gate / rollout wiring.

## Next Agent Start Here

Before changing code, keep these boundaries in mind:

- Do not revisit shared-lock txn-file lifecycle support.
- Do not allow shared-lock transactions to use async commit.
- Do not enable `allow_lock_with_conflict`.
- Do not enable fair locking for shared-lock transactions.
- Do not choose a shared-lock key as the transaction primary key.
- Do not encode shared-lock state into txn-file lock prefixes or txn-file
  commits.
- Do not enable shared-lock traffic during rolling upgrade; keep it behind the
  feature gate until all stores are upgraded.
- Do not migrate upstream RocksDB/raftstore/raftstore-v2-only tests.
- Do not redo the cloud apply/custom-log fallback from Phase 3. That part is
  already implemented in the current worktree.
- Do not route cloud-engine status checks back through the non-cloud reader
  path; cloud reader is the supported source of truth for this fork.
- Do not treat upstream `generation`-specific rollback behavior as missing work
  unless pipelined DML is first enabled on cloud engine.

Before continuing after the Phase 4 commit:

- start from `cfzjywxk/shared_lock` / `origin/cfzjywxk/shared_lock`
- do not restart from `dev` unless you intentionally want the pre-Phase-3
  baseline

Phase 5 / Phase 6 are now closed. Only reopen them if a new apply/recovery bug
is found.

If Phase 5 / Phase 6 need to be revisited, use these entry points:

- `components/rfstore/src/store/apply.rs`
- `components/rfstore/src/store/rlog/mod.rs`
- `tests/cloud_engine/transaction/pessimistic.rs`
- `tests/cloud_engine_failpoints/cases/test_rfengine.rs`

Phase 5 / 6 completion notes:

- `components/rfstore/src/store/apply.rs::commit_lock(...)` now uses
  shared-lock-aware parsing and panics with explicit messages if shared-lock
  bytes or `LockType::Shared` reach the legacy compact `Commit` replay path
- top-level shared-lock lifecycle batches still replay through
  `SharedLockModifies`
- `tests/cloud_engine/transaction/pessimistic.rs` covers restart persistence
- `tests/cloud_engine_failpoints/cases/test_rfengine.rs` covers compaction +
  restart recovery

Recommended validation if Phase 5 / 6 are revisited:

- `cargo test --package tests --test cloud_engine --features testexport test_shared_lock_survives_restart -- --nocapture`
- `cargo test --package tests --test cloud_engine_failpoints test_shared_lock_logs_survive_compaction_and_restart -- --nocapture`

## Recent Validation

- `cargo test -p tikv test_shared_lock_commit_respects_min_commit_ts --lib -- --nocapture`
- `cargo test -p tikv test_shared_lock_acquire_on_shrink_only_wrapper_returns_locked --lib -- --nocapture`
- `cargo test -p tikv test_waiter_notify --lib -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_cloud_store_shared_lock_wrapper_is_read_compatible -- --nocapture`
- `cargo test --package txn_types --lib parse_non_shared_lock -- --nocapture`
- `cargo test --package kvengine --lib test_txn_file -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport delta_scanner -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_cloud_delta_scanner_skips_shared_lock_wrapper -- --nocapture`
- `cargo test -p cloud_server test_non_shared_commit_keeps_compact_commit_log -- --nocapture`
- `cargo test -p cloud_server test_stale_pessimistic_commit_uses_versioned_commit_log -- --nocapture`
- `cargo test -p cloud_server test_mixed_commit_with_stale_pessimistic_lock_uses_versioned_commit_log -- --nocapture`
- `cargo test -p tikv test_pop_shared_group --lib -- --nocapture`
- `cargo test -p tikv test_has_shared_lock_cf_update --lib -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_lock_waiting -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_deadlock_detection -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_commit_mixed_put_and_stale_pessimistic_lock -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_shared_lock_survives_restart -- --nocapture`
- `cargo test --package tests --test cloud_engine_failpoints test_shared_lock_logs_survive_compaction_and_restart -- --nocapture`
- `make format`
- `make clippy`

## Phase 5 / 6 Completed

### 1. `rfstore` apply hardening

Implemented in:

- `components/rfstore/src/store/apply.rs`

Changed:

- `commit_lock(...)` now uses shared-lock-aware parsing on legacy compact
  `Commit` replay and panics with an explicit invariant message if shared-lock
  bytes reach that non-shared path
- `apply_txn_write(...)`, `apply_shared_lock_modify(...)`, and the relevant
  `exec_custom_log(...)` branches keep the existing panic-style committed-log
  replay error handling instead of turning invariant violations into recoverable
  apply errors
- added `test_legacy_commit_replay_rejects_shared_lock_bytes` so the legacy
  compact-commit invariant stays covered

Phase 5 exit criteria status:

- `rfstore` keeps the existing fatal behavior for committed-log replay
  invariant violations, with clearer messages if shared-lock bytes
  accidentally reach the legacy compact-commit apply path

### 2. `rfengine` recovery verification

Implemented in:

- `tests/cloud_engine/transaction/pessimistic.rs`
- `tests/cloud_engine_failpoints/cases/test_rfengine.rs`

Added / verified:

- `test_shared_lock_survives_restart`
- `test_shared_lock_logs_survive_compaction_and_restart`

Phase 6 audit conclusion:

- no direct `rfengine` code changes are needed for shared-lock support in this
  backport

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

Later update:

- Phase 7 revisits the cloud-only `native_br` path and changes it from "fail
  conservatively" to "drop shared-lock wrappers during restore lock
  resolution", because shared locks carry no user data and native BR only needs
  to remove invalid in-flight lock-CF state from the restored keyspace.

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

## Phase 3 Completed

### 1. Normal transaction lifecycle on the cloud lock-CF path

Implemented in:

- `src/storage/mvcc/txn.rs`
- `src/storage/txn/actions/acquire_pessimistic_lock.rs`
- `src/storage/txn/actions/prewrite.rs`
- `src/storage/txn/actions/commit.rs`
- `src/storage/txn/actions/cleanup.rs`
- `src/storage/txn/actions/check_txn_status.rs`
- `src/storage/txn/commands/acquire_pessimistic_lock.rs`
- `src/storage/txn/commands/check_txn_status.rs`
- `src/storage/txn/commands/pessimistic_rollback.rs`
- `src/storage/txn/commands/txn_heart_beat.rs`
- `src/storage/txn/commands/mod.rs`
- `src/storage/mod.rs`
- `src/storage/mvcc/reader/reader.rs`

Changed:

- `AcquirePessimisticLock` now carries `(Key, should_not_exist, is_shared_lock)`.
- Shared pessimistic lock requests are propagated from protobuf mutation op
  `SharedPessimisticLock`.
- `MvccTxn` now supports writing shared-lock sets back to lock CF and reading
  pending lock bytes before commit/cleanup resolves against the snapshot.
- Shared pessimistic locks can coexist with shared holders of different
  transactions, while exclusive/shared conflicts now return the correct
  `KeyIsLocked` shared-lock wrapper.
- Prewrite now accepts `Mutation::SharedLock` on the normal cloud lock-CF path.
- Commit, cleanup, check-txn-status, heartbeat, and pessimistic rollback now
  operate on one holder inside `SharedLocks` instead of treating the key as a
  single opaque lock.
- Shared secondary locks are rejected in `check_txn_status` / heartbeat with the
  same primary-mismatch-style boundary expected by the upstream behavior.

### 2. Cloud apply/custom-log support pulled forward

Implemented in:

- `components/cloud_server/src/raftkv.rs`
- `components/rfstore/src/store/rlog/mod.rs`
- `components/rfstore/src/store/apply.rs`

Why this landed in Phase 3:

- The cloud engine does not apply normal RocksDB raft commands directly.
- Shared-lock lifecycle operations can leave a key with:
  - an updated shared-lock blob in lock CF, or
  - a write CF update without deleting lock CF immediately
- The existing custom-log fast paths assumed only whole-key lock deletion or
  ordinary commit write shapes, which is insufficient for shared-lock holder
  updates.

What changed:

- Added shared-lock-specific custom log entries for:
  - `SharedLockModifies`
  - `SharedLockWritePut`
  - `SharedLockLockPut`
  - `SharedLockLockDelete`
- `TxnExtra` / `WriteData.extra` now carries only one explicit provenance bit:
  `shared_lock_lifecycle`.
- `cloud_server::raftkv` uses a simple batch-level rule:
  - pure non-shared batches still use the original compact top-level
    `Commit` / `Rollback` / `PessimisticRollback` / `ResolveLock` custom logs
  - if a batch contains shared-lock lifecycle work, the whole batch uses
    `SharedLockModifies`
- `rfstore::apply` now applies shared-lock replay entries by writing or deleting
  lock/write CF values directly, instead of assuming every lock update is a
  full delete.
- `rfstore::apply` also preserves the existing normal commit behavior for
  ordinary long-value `WriteType::Put` entries replayed through
  `SharedLockModifies`, so a mixed batch can safely carry both an exclusive
  primary commit and shared secondary holder updates.
- `build_check_txn_status` / `build_heartbeat` now hard-fail if shared-lock
  bytes reach the non-shared builder path without shared-lock provenance, so a
  missing marker is surfaced as a clear precondition violation.
- `allow_lock_with_conflict` remains unsupported on cloud engine, so the
  fair-locking / resumed pessimistic-lock path is not part of the shared-lock
  backport scope here.

Important handoff note:

- The Phase 5 plan in `tmp/shared_lock.md` predates the actual implementation.
- Part of that phase is already done by `aa01b89b4`:
  - custom raft log fallback for shared-lock-related holder updates
  - apply-side `SharedLockModifies` / `SharedLockWritePut` /
    `SharedLockLockPut` / `SharedLockLockDelete` handling
- Future rfstore work should therefore be treated as follow-up audit/coverage,
  not as a fresh reimplementation of the holder-update path.

### 3. Cloud-engine test/client coverage

Implemented in:

- `components/test_cloud_server/src/client.rs`
- `tests/cloud_engine/transaction/helper.rs`
- `tests/cloud_engine/transaction/pessimistic.rs`
- `tests/cloud_engine/transaction/resolve_lock.rs`
- `tests/cloud_engine/transaction/check_txn_status.rs`

Added:

- shared pessimistic lock client helper
- batched resolve-lock client helper
- shared-lock mutation test helper
- cloud transaction tests covering:
  - multi-holder shared-lock lifecycle
  - shared/exclusive pessimistic conflict
  - mixed `Put` primary + shared secondary commit
  - resolve-lock over multiple shared holders on one key
  - mixed `Put` primary + shared secondary resolve-lock
  - check-txn-status rejecting a shared secondary lock

### 4. Tests And Validation For Phase 3

- `cargo test --package tests --test cloud_engine --features testexport test_shared_lock_lifecycle_with_multiple_holders`
- `cargo test --package tests --test cloud_engine --features testexport test_resolve_lock_batch_handles_multiple_shared_holders_on_same_key`
- `cargo test --package tests --test cloud_engine --features testexport test_shared_and_exclusive_pessimistic_locks_conflict`
- `cargo test --package tests --test cloud_engine --features testexport test_commit_mixed_put_primary_and_shared_secondary`
- `cargo test --package tests --test cloud_engine --features testexport test_resolve_lock_mixed_put_primary_and_shared_secondary`
- `cargo test --package tests --test cloud_engine --features testexport test_check_txn_status_rejects_shared_secondary_lock`
- `cargo test --package tests --test cloud_engine --features testexport cloud_reader_scan_lock`
- `make format`
- `make clippy`

All of the above passed after the Phase 3 changes.

### 5. Phase 3 review follow-up

- Added an explicit safety assertion in `rollback_shared_lock` that the shared
  sub-lock being rolled back is not the transaction primary key.
- Added a Phase 4 TODO on `MvccTxn::put_shared_locks` to align the helper with
  upstream `is_new` / `new_locks` lock-manager notification plumbing when the
  cloud lock-wait scheduler work is backported.
- Replaced the earlier shape-gated cloud custom-log fallback with explicit
  shared-lock provenance so non-shared `WriteType::Lock` commits stay on the
  compact `Commit` encoding.
- Simplified the earlier per-key provenance experiment back to the intended
  cloud-engine design: batch-level `shared_lock_lifecycle`, no
  `shared_lock_keys`, and no mixed `ResolveLock` container emission.
- Added mixed-batch regression coverage to prove a long-value `Put` primary and
  shared secondary can commit or resolve-lock in one request while still
  applying correctly through `SharedLockModifies`.

### 6. Scheduler shared-lock fast-path cleanup

- Replaced the scheduler-side `CF_LOCK` value scan / `parse_lock` decode with
  the existing `WriteData.extra.shared_lock_lifecycle` provenance bit.
- Propagated `MvccTxn::has_shared_lock_lifecycle()` through
  `AcquirePessimisticLock` and `AcquirePessimisticLockResumed` write results so
  shared-lock acquires and shrink-only shared-lock updates bypass the
  in-memory pessimistic-lock fast path without re-iterating modifies.
- Added focused unit coverage for:
  - shared-lock acquire marking `shared_lock_lifecycle`
  - exclusive acquire converting an existing shared-lock blob to shrink-only and
    marking `shared_lock_lifecycle`
- Updated maintainer docs to clarify that pessimistic-lock acquire uses the
  provenance bit for scheduler fast-path selection while still replaying through
  the normal pessimistic-lock custom log.
- Validation:
  - `cargo test -p tikv test_shared_lock_acquire_marks_lifecycle --lib -- --nocapture`
  - `cargo test -p tikv shared_lock_lifecycle --lib -- --nocapture`
- `make format`
- `make clippy`

### 7. Phase 7 secondary consumers

Implemented in:

- `components/resolved_ts/src/cmd.rs`
- `components/cdc/src/delegate.rs`
- `components/native_br/src/lock.rs`
- `tests/cloud_engine/native_backup/restore_keyspace.rs`

Upstream references used:

- `~/src/tikv_master/components/resolved_ts/src/cmd.rs`
- `~/src/tikv_master/components/resolved_ts/src/scanner.rs`
- `~/src/tikv_master/components/cdc/src/delegate.rs`
- `~/src/tikv_master/components/cdc/src/initializer.rs`
- `~/src/tikv_master/components/backup/src/endpoint.rs`

Changed:

- `resolved_ts::cmd::decode_lock(...)` now follows upstream's
  `decode_lock_type(...)` + `parse_lock(...)` shape instead of assuming every
  lock-CF value parses as a plain `Lock`.
- `resolved_ts` change-log encoding now skips shared-lock prewrite wrappers
  instead of panicking on them; added a focused unit test for that path.
- `cdc::delegate` now follows upstream's typed lock filtering in both
  incremental scan event conversion and apply-side sink handling:
  - only `Put` / `Delete` prewrite locks are converted into CDC rows
  - shared-lock wrappers and other non-data lock types are skipped
  - added focused unit coverage for both code paths
- `components/cdc/src/initializer.rs` and `components/resolved_ts/src/scanner.rs`
  already matched the intended "ignore shared locks for resolver tracking"
  behavior, so no semantic change was needed there.
- `components/backup/src/endpoint.rs` did not need a code change in this cloud
  fork; the shared-lock-sensitive parsing is already handled by the cloud scan /
  reader path instead of direct `Lock::parse(...)` call sites inside the
  endpoint.
- Cloud-only `native_br` lock resolution now tolerates shared-lock wrappers:
  - during restore lock resolution, shared-lock wrappers are deleted from
    `LOCK_CF` instead of erroring
  - txn-status reconstruction ignores unrelated shared-lock wrappers
  - it still errors if a shared-lock wrapper appears to be the target txn's
    primary or async-commit secondary, because those shapes remain invalid
    under current shared-lock invariants
- Important cloud-specific nuance found during validation:
  - deleting a shared-lock wrapper from native BR must force
    `WriteData.extra.shared_lock_lifecycle = true`
  - otherwise the batch goes through the legacy compact rollback replay path and
    hits the old "delete_lock-only" invariant in `rfstore::apply`
  - the final implementation keeps the old replay rules unchanged and only
    marks native-BR batches that actually delete shared-lock wrappers
- Extended the native-BR restore integration test to leave one shared-lock
  transaction in prewrite state during backup and verify restore still
  succeeds. The injected shared-lock keys live outside the existing delete
  ranges so the test covers restore semantics instead of unrelated write
  conflicts.

Validation:

- `cargo test -p resolved_ts shared_lock --lib -- --nocapture`
- `cargo test -p cdc shared_lock --lib -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_restore_keyspace_with_resolve_locks -- --nocapture`
- `make format`
- `make clippy`

All of the above passed after the Phase 7 changes.

## Operational Notes For Future Sessions

- `tmp/shared_lock_progress.md` and `tmp/shared_lock.md` are the intended
  handoff docs for future Codex/Claude sessions.
- If updating tracked files under `tmp/`, remember this directory is ignored by
  git rules and tracked files may still need `git add -f` when staging changes.
- Phase 4 should preserve the current cloud-engine-only scope:
  - cloud reader / storage txn / lock manager / scheduler / cloud-engine tests
  - no txn-file shared-lock semantics
  - no RocksDB-only test migration

## Next Recommended Step

Phase 7 secondary-consumer work is now complete and ready on
`cfzjywxk/shared_lock`.

If work continues, move to the Phase 8 cloud-only test-plan / cleanup stage:

- extend the shared-lock test matrix where coverage is still thin
- consider a targeted cleanup for the harmless duplicate `LOCK_CF` delete on
  mixed shared/non-shared replay batches
- keep txn-file shared-lock behavior out of scope unless requirements change

## PR / Cleanup Reminder

Before opening a final upstreamable PR, revisit whether the local `kvproto`
path patch should remain or be replaced by the final merged git revision.
