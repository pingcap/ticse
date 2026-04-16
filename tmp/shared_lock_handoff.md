# Shared Lock Handoff

Last updated: 2026-04-16

This file is the short restart note for a fresh Codex or Claude session.
Read this first, then use `tmp/shared_lock_progress.md` for the full log and
`tmp/shared_lock.md` for the older implementation plan.

## Current Checkpoint

- Repo: `/home/ywxk/src/cloud-storage-engine`
- Branch: `cfzjywxk/shared_lock`
- `HEAD` now contains the parser/API hardening follow-up on top of the Phase
  8 test expansion.
- Remote backup branch:
  - `origin/cfzjywxk/shared_lock`
- `dev` still points at:
  - `9e6639699` `storage: backport shared-lock phase 2 read path`
- Phase 1 commit in history:
  - `15724ed51` `txn_types: backport shared-lock phase 1 foundation`
- Phase 2 commit in history:
  - `9e6639699` `storage: backport shared-lock phase 2 read path`
- The Phase 3 implementation is now preserved as a local commit and a remote
  backup branch.
- Phase 4 is now also committed locally:
  - `7f73a6f30` `storage: backport shared lock phase 4 wait semantics`
- Phase 5 / 6 closeout is now also committed locally:
  - `670cfba76` `storage: finish shared lock phases 5 and 6`
- Phase 7 secondary-consumer work is now finished on this branch together with
  the follow-up review polish for cloud-only `native_br` comments and handoff
  docs.
- The accepted review-regression fixes are also committed locally:
  - `050fb0327` `storage: fix shared-lock review regressions`
- Phase 8 command-matrix test expansion is now committed locally:
  - `14b79374b` `tests: expand shared-lock command matrix coverage`
  - direct cloud-engine KV-RPC tests now cover shared-lock prewrite rejection,
    cleanup, pessimistic rollback, resolve-lock pending-holder preservation,
    txn-heartbeat primary-mismatch, and check-secondary-locks invalid-target
    rejection
  - shared wait-manager coverage now includes a unit test for refreshing a
    shared waiter when the shared-lock wrapper changes but the lock ts stays
    unchanged
- The parser/API hardening follow-up is now committed locally:
  - adds `txn_types::parse_non_shared_lock(...)` as the explicit public parser
    for invariant-based non-shared lock bytes
  - makes low-level `Lock::parse(...)` / `SharedLocks::parse(...)` internal to
    `txn_types`
  - updates parser-sensitive lock-CF readers / scanners / diagnostics to use
    `parse_lock(...)` or `parse_non_shared_lock(...)`
  - keeps txn-file transactions non-shared while making txn-file
    conflict/read paths tolerate shared-lock wrappers from other transactions
  - removes the last non-test direct `Lock::parse(...)` call sites outside
    `txn_types`

## What Is Already Implemented

- Phase 1 foundation is committed.
- Phase 2 read-path support is committed.
- Phase 3 is now committed and already includes:
  - shared pessimistic-lock lifecycle on the normal cloud lock-CF path
  - shared-lock prewrite / commit / cleanup / check-txn-status /
    pessimistic-rollback / heartbeat handling
  - cloud custom-log fallback for holder-level lock-CF rewrites
  - `rfstore` apply support for the shared-lock custom-log fallback
  - cloud-engine tests for lifecycle / resolve-lock / check-txn-status
- Phase 4 is committed and includes:
  - shared vs exclusive waiter tagging in the lock-wait queue
  - shared-head wakeup grouping
  - deadlock wait-for edge expansion per shared holder
  - scheduler lock-wait updates from newly acquired shared locks
  - shrink-only handling for exclusive requests blocked by shared holders
  - guardrails that keep in-memory pessimistic-lock fast-path off batches that
    rewrite shared-lock blobs
- Phase 5 closeout on the current worktree includes:
  - explicit invariant panics if shared-lock bytes ever reach legacy compact
    `Commit` replay, preserving the existing committed-log replay error
    handling strategy
  - shared-lock-aware parsing on that legacy replay path
  - an `rfstore` unit test covering rejection of shared-lock bytes on that
    non-shared path
- Phase 6 closeout on the current worktree includes:
  - restart coverage for persisted shared-lock state
  - rfengine compaction/restart failpoint coverage for shared-lock-related
    custom-log replay
  - the audit conclusion that no direct `rfengine` code change is needed
- Phase 7 secondary-consumer work on this branch includes:
  - upstream-aligned shared-lock skipping in `resolved_ts::cmd`
  - upstream-aligned CDC delegate filtering for shared-lock wrappers
  - cloud-only `native_br` restore lock-resolution support that drops
    shared-lock wrappers instead of erroring
  - native-BR restore coverage proving backup/restore tolerates an in-flight
    shared-lock wrapper
  - follow-up clarification comments for every intentional cloud-engine
    shared-lock/non-shared non-distinction path in `cdc`, `resolved_ts`, and
    `native_br`
  - native-BR notes documenting:
    - why `shared_lock_lifecycle` stays sticky until the batch flushes
    - why shared-wrapper cleanup counts per holder in `locks_cnt`
    - why shared-lock txn-file lifecycle remains out of scope even though
      txn-file conflict/read paths now tolerate shared-lock wrappers from
      other transactions in `LOCK_CF`
- Post-Phase-6 defensive follow-up on the current worktree includes:
  - command-level rejection for shared-lock prewrite with async-commit or 1PC
  - regression coverage that valid shared-lock pessimistic prewrite marks
    `shared_lock_lifecycle`
  - regression coverage for shared-lock acquire rejecting
    `allow_lock_with_conflict`
  - targeted command/apply/cloud tests covering `CheckSecondaryLocks`,
    `TxnHeartBeat`, cleanup, pessimistic rollback, shared-lock custom-log
    replay, and mixed delete-primary + shared-secondary commit/resolve flows
- Review-regression fix `050fb0327` includes:
  - shared-lock-aware parsing for CloudStore point gets and range lock scans
  - CloudDeltaScanner filtering for shared-lock wrappers
  - shrink-only rejection when a new holder tries to join a draining shared
    lock wrapper
  - common backup-ts / `min_commit_ts` validation for shared-lock commits
  - no extra deadlock re-detection churn for legacy waiter updates, because
    cloud engine rejects fair locking
  - code comments at version-1 compact-commit builder / decoder sites for the
    no-rolling-upgrade-use requirement
- The parser/API hardening follow-up on this branch now includes:
  - `txn_types::parse_non_shared_lock(...)` as the explicit public parser for
    invariant-based non-shared lock bytes
  - internalized low-level `Lock::parse(...)` / `SharedLocks::parse(...)` so
    new non-test callers must go through the shared-lock-aware APIs
  - shared-lock-aware parsing for parser-sensitive lock-CF readers, scanners,
    diagnostics, and txn-file conflict/read paths
  - removal of the last non-test direct `Lock::parse(...)` call sites outside
    `txn_types`

## Settled Phase 3 Design

These points are the current design, not open questions:

- Keep shared-lock txn-file lifecycle support out of scope.
- Keep `allow_lock_with_conflict` unsupported on cloud engine.
- Do not involve fair-locking or resumed pessimistic-lock handling in the
  current shared-lock backport scope.
- Shared-lock provenance is batch-level only:
  - `WriteData.extra.shared_lock_lifecycle`
- Do not use per-key provenance.
- Do not reintroduce `shared_lock_keys`.
- Do not route mixed batches through a top-level mixed `ResolveLock` container.

Cloud custom-log rule:

- if a batch has no shared-lock lifecycle work, keep the original compact
  custom-log path untouched
- if a batch has any shared-lock lifecycle work, emit the whole batch as
  `SharedLockModifies`
- one non-shared cloud-specific exception exists:
  - stale pessimistic commit cleanup can emit a versioned compact `Commit`
    payload so apply can replay a delete-only lock removal

Why this is acceptable:

- shared-lock holder updates need explicit lock-CF rewrite support in cloud
  apply
- mixed batches are allowed under the current design
- `rfstore::apply` now preserves normal commit behavior for an ordinary
  long-value `WriteType::Put` replayed through `SharedLockModifies`
- ordinary non-shared compact commit batches still keep the legacy v0 payload;
  only delete-only stale pessimistic cleanup switches to the versioned form

Current naming / ownership expectation:

- `SharedLockModifies`
- `SharedLockWritePut`
- `SharedLockLockPut`
- `SharedLockLockDelete`

These types are intentionally tied to the shared-lock feature. They are not a
generic "txn modifies" escape hatch.

## Non-Negotiable Assumptions

- Shared-lock transactions must not use async commit; the command path rejects
  this shape, and 1PC remains rejected too.
- Shared-lock transactions must not use fair locking /
  `allow_lock_with_conflict`.
- Shared-lock keys must stay secondary-only and must not be chosen as
  transaction primaries.
- Txn-file transactions must remain non-shared. Shared-lock state must not be
  encoded into txn-file lock prefixes or committed via txn-file metadata.
  Read/conflict paths must still tolerate shared-lock wrappers from other
  transactions in `LOCK_CF`.
- Shared-lock traffic must not be used during rolling upgrade. A
  cluster-version / feature-gate mechanism must keep it disabled until every
  store is upgraded and can decode the new shared-lock-related log shapes.

## Important Semantic Notes

- Cloud engine needed `rfstore` changes in Phase 3 because the old compact
  custom-log formats assumed whole-key lock deletion on commit/rollback.
- The versioned compact `Commit` payload is not safe for mixed-version peers.
  Shared-lock rollout therefore depends on a cluster-version / feature-gate
  mechanism and must stay disabled until the cluster upgrade is complete.
- The code now also carries inline comments at the version-1 compact-commit
  builder / decoder sites to reinforce that rolling upgrade remains unsupported
  until the feature gate is allowed to turn on cluster-wide.
- Shared lock lifecycle is holder-based:
  - commit or rollback only the holder for the current `start_ts`
  - keep the remaining holders on the key
- A shared-lock key itself is secondary-only and lock-only.
- A request batch can still be mixed:
  - an ordinary exclusive primary `Put` on one key
  - shared secondary holder updates on other keys
- The current implementation intentionally handles that mixed batch by replaying
  the whole batch through `SharedLockModifies`.
- Cloud-only native BR now relies on the same shared-lock-aware replay path
  when it deletes shared-lock wrappers during restore lock resolution. The
  batch must force `WriteData.extra.shared_lock_lifecycle = true`; otherwise it
  falls back to the legacy compact rollback replay path and trips the old
  delete-lock-only invariant in `rfstore::apply`.

## Validation Already Run On The Current Worktree

- `cargo test -p cloud_server mixed_ -- --nocapture`
- `cargo test -p cloud_server \"shared_lock_\" -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_commit_mixed_put_primary_and_shared_secondary -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_resolve_lock_mixed_put_primary_and_shared_secondary -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_shared_lock_lifecycle_with_multiple_holders -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_resolve_lock_batch_handles_multiple_shared_holders_on_same_key -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_check_txn_status_rejects_shared_secondary_lock -- --nocapture`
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
- `cargo test -p resolved_ts shared_lock --lib -- --nocapture`
- `cargo test -p cdc shared_lock --lib -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_restore_keyspace_with_resolve_locks -- --nocapture`
- `cargo test -p tikv test_shared_lock_commit_respects_min_commit_ts --lib -- --nocapture`
- `cargo test -p tikv test_shared_lock_acquire_on_shrink_only_wrapper_returns_locked --lib -- --nocapture`
- `cargo test -p tikv test_waiter_notify --lib -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_cloud_store_shared_lock_wrapper_is_read_compatible -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport test_cloud_delta_scanner_skips_shared_lock_wrapper -- --nocapture`
- `cargo test --package txn_types --lib parse_non_shared_lock -- --nocapture`
- `cargo test --package kvengine --lib test_txn_file -- --nocapture`
- `cargo test --package tests --test cloud_engine --features testexport delta_scanner -- --nocapture`
- `make format`
- `make clippy`

These all passed on the current branch state.

## Fresh Session Start Order

1. Read:
   - `tmp/shared_lock_handoff.md`
   - `tmp/shared_lock_progress.md`
   - `tmp/shared_lock.md`
2. Run `git status --short`.
3. Start from `cfzjywxk/shared_lock` / `origin/cfzjywxk/shared_lock`.
4. Treat Phase 5 / Phase 6 as done unless a new apply/recovery bug is found.
5. Treat Phase 7 and review-regression fixes as committed locally on
   `cfzjywxk/shared_lock`.
6. If work continues, start from E2E validation, performance comparison, and
   production feature-gate / rollout wiring.

## Upstream Files Referenced For Phase 7

- `~/src/tikv_master/components/resolved_ts/src/cmd.rs`
- `~/src/tikv_master/components/resolved_ts/src/scanner.rs`
- `~/src/tikv_master/components/cdc/src/delegate.rs`
- `~/src/tikv_master/components/cdc/src/initializer.rs`
- `~/src/tikv_master/components/backup/src/endpoint.rs`

## Phase 5 / 6 Closeout Summary

Final scope/result:

- keep txn-file shared-lock support out of scope
- finish the remaining `rfstore` apply audit
- add enough restart / rfengine recovery coverage to justify "no rfengine code
  changes needed"

Current useful entry points:

- `components/rfstore/src/store/apply.rs`
- `components/rfstore/src/store/rlog/mod.rs`
- `tests/cloud_engine/transaction/pessimistic.rs`
- `tests/cloud_engine_failpoints/cases/test_rfengine.rs`

Current closeout conclusion:

- `components/rfstore/src/store/apply.rs::commit_lock(...)` now uses
  shared-lock-aware parsing and panics with explicit messages if shared-lock
  bytes or `LockType::Shared` reach the legacy compact `Commit` replay path
- top-level shared-lock lifecycle batches still replay through
  `SharedLockModifies`
- mixed-batch long-value `Put` replay still only calls `commit_lock(...)` for
  the ordinary exclusive primary
- the remaining txn-file parsing sites stay outside scope unless the backport
  later decides to support txn-file shared locks
- `tests/cloud_engine/transaction/pessimistic.rs` and
  `tests/cloud_engine_failpoints/cases/test_rfengine.rs` now provide the Phase
  6 restart / compaction coverage

Do not reopen Phase 4 wait/scheduler work unless a new bug is found there.
