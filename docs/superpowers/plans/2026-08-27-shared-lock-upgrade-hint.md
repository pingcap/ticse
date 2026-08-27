# Compact Shared-Lock Upgrade Hint Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace CSE's generic `LockStateUpdate` pipeline with a compact speculative hint that resolves a pending shared-lock upgrader only when holder removal leaves one holder, while preserving safe client behavior for delivered and unknown results.

**Architecture:** `MvccTxn` emits `SharedLockUpgradeHint { key, sole_holder_start_ts }` only for `HolderRemoved` rewrites whose resulting wrapper has length one. The scheduler consumes hints under the originating command's key latches, before ordinary `ReleasedLocks` and before engine submission; the queue returns `PessimisticRetry` for a matching pending upgrader and `SharedLockLost` for a mismatch. The hint never reaches write-finished outcome handling. Client-go treats delivered typed loss as transaction-fatal, retains shared ownership state on unknown responses, and relies on the next server operation to reconcile durable ownership.

**Tech Stack:** Rust/CSE MVCC and scheduler, CSE in-process and failpoint integration tests, Go/client-go transaction integration tests, Go/TiDB error translation, Cargo, Go test, repository lint/format tooling.

**Spec:** `docs/superpowers/specs/2026-08-27-shared-lock-upgrade-hint-design.md`

## Global Constraints

- Work on the same-named `feat/shared-lock-upgrade-next-gen` branches in all three repositories:
  - CSE: `/home/wenxuan/dev/pingcap/cloud-storage-engine/.wt/feat/shared-lock-upgrade-next-gen`, starting from `29c77622ca4255a5591f4215f945d6a58e34742a`.
  - client-go: `/home/wenxuan/dev/tikv/client-go/.wt/feat/shared-lock-upgrade-next-gen`, starting from `1069594690b948bb10fcefd07aa0dcbe0e423d12`.
  - TiDB: `/home/wenxuan/dev/pingcap/tidb/.wt/feat/shared-lock-upgrade-next-gen`, starting from `a4e871c7f577591a975b7dd1e40c198a6429756e`.
- Never modify or stage CSE's untracked `shared-lock-upgrade-review-report.md` or `tags`, or client-go's untracked `docs/` directory.
- Tests must describe the final compact-hint contract. Delete tests whose only subject is `LockStateUpdate` materialization, final-update filtering, ordinary waiter snapshot refresh, deleted/exclusive post-state delivery, or write-finished outcome dispatch. Do not replace them with tests whose only purpose is proving that those abandoned PR mechanisms no longer exist.
- When an existing test still exercises a final observable contract, rename or rewrite it around that contract and remove assertions about superseded internals. In particular, determined and undetermined write tests must expect speculative hint behavior, not preserve the previous outcome-aware policy.
- Do not add protobuf fields, change the persisted shared-lock wrapper format, refresh ordinary waiter holder snapshots, or add new metrics or per-event warnings.
- Do not run multiple Cargo commands concurrently. Use `git commit -s` in CSE and client-go.
- Keep the tasks below as three complete behavior slices. Checklist items are execution steps, not separate delegation units.

---

## Task 1: Replace the CSE lock-state pipeline with the final compact-hint path

**Files:**

- Modify: `src/storage/mvcc/txn.rs`
- Modify: `src/storage/mvcc/mod.rs`
- Modify: `src/storage/txn/commands/mod.rs`
- Modify: `src/storage/txn/commands/acquire_pessimistic_lock.rs`
- Modify: `src/storage/txn/commands/acquire_pessimistic_lock_resumed.rs`
- Modify: `src/storage/txn/commands/check_secondary_locks.rs`
- Modify: `src/storage/txn/commands/check_txn_status.rs`
- Modify: `src/storage/txn/commands/cleanup.rs`
- Modify: `src/storage/txn/commands/commit.rs`
- Modify: `src/storage/txn/commands/pause.rs`
- Modify: `src/storage/txn/commands/pessimistic_rollback.rs`
- Modify: `src/storage/txn/commands/prewrite.rs`
- Modify: `src/storage/txn/commands/resolve_lock.rs`
- Modify: `src/storage/txn/commands/resolve_lock_lite.rs`
- Modify: `src/storage/txn/commands/rollback.rs`
- Modify: `src/storage/txn/commands/txn_heart_beat.rs`
- Modify: `src/storage/txn/commands/txn_file.rs`
- Modify: `src/storage/txn/actions/commit.rs`
- Modify: `src/storage/txn/actions/check_txn_status.rs`
- Modify: `src/storage/lock_manager/lock_waiting_queue.rs`
- Modify: `src/storage/txn/scheduler.rs`
- Modify: `src/server/lock_manager/waiter_manager.rs`

- [ ] **Write final producer, queue, and scheduler contract tests before changing production code.**

  In `src/storage/mvcc/txn.rs`, replace the `test_lazy_lock_state_*` group with final tests named around the new behavior:

  - `test_shared_lock_upgrade_hints_only_at_one_holder_boundary`: in one table, cover new wrapper, holder addition, metadata update, `3 -> 2`, `2 -> 1`, and final deletion. Assert only the `HolderRemoved` `2 -> 1` rewrite emits `{ key, sole_holder_start_ts }`.
  - `test_shared_lock_upgrade_hints_keep_intermediate_boundary`: perform `3 -> 2 -> 1 -> 0` on one `MvccTxn` and assert the vector retains exactly the hint emitted at `2 -> 1`, even though the final lock modification deletes the wrapper.
  - `test_clear_discards_shared_lock_upgrade_hints`: emit a hint, call `MvccTxn::clear`, and assert neither that batch nor a subsequent no-hint write can return the old hint.

  In `src/storage/lock_manager/lock_waiting_queue.rs`, keep the existing enqueue, timeout, cancellation, duplicate-upgrader, and metric tests that remain valid. Replace update-pipeline-specific tests with:

  - `test_upgrade_hint_retries_matching_pending_upgrader`.
  - `test_upgrade_hint_aborts_mismatching_pending_upgrader`.
  - `test_upgrade_hints_are_idempotent_and_preserve_other_waiters`.
  - `test_upgrade_hint_races_with_cancellation_by_exact_token`.
  - `test_upgrade_hint_callback_runs_without_queue_guard`, whose callback re-enters a read-only queue method for the same key so invoking it under the DashMap guard would deadlock the test.

  In `src/storage/txn/scheduler.rs`, replace the lazy-update outcome tests with:

  - `test_shared_lock_upgrade_hints_require_acquired_same_key_latches`.
  - `test_shared_lock_upgrade_hints_run_before_released_locks`, using a pending upgrader plus an ordinary waiter on the same key and asserting the hint consumes the upgrader's exact token before release processing chooses another waiter.
  - `test_speculative_upgrade_hint_keeps_retry_behind_writer_latch`, using the scripted write engine to pause completion and proving a callback-triggered retry cannot acquire the same-key latch until `WriteEvent::Finished`.

  Add focused final-contract action tests named `test_commit_shared_lock_emits_upgrade_hint_for_remaining_holder`, `test_check_txn_status_shared_lock_rollback_emits_upgrade_hint_for_remaining_holder`, and `test_pessimistic_rollback_shared_lock_emits_upgrade_hint_for_remaining_holder`. Each test starts with `{U, H}`, removes one real holder through that action, and asserts the resulting hint names the actual sole holder. Existing shared acquisition, repeat-acquisition, and prewrite tests should assert their returned `MvccTxn` has no hint only where they already inspect the write result; do not create separate integration tests solely to memorialize the removed generic update path.

  Update `src/storage/txn/commands/txn_file.rs`'s invariant test to construct a real non-empty hint vector and verify txn-file rejects it because its latch does not cover individual keys. This is a final safety invariant, not a tombstone test.

- [ ] **Run the focused tests and confirm the new API is red.**

  ```bash
  cargo test -p tikv --lib shared_lock_upgrade_hint -- --nocapture
  ```

  Expected before implementation: compilation fails because `SharedLockUpgradeHint`, `SharedLockMutation::HolderRemoved`, `take_shared_lock_upgrade_hints`, and the queue consumer do not exist. If the filter misses a newly named test, run its full module path instead of broadening to the workspace.

- [ ] **Implement the compact producer and migrate every `WriteResult` constructor.**

  In `src/storage/mvcc/txn.rs`, use the final internal data shape:

  ```rust
  #[derive(Debug, PartialEq, Eq)]
  pub struct SharedLockUpgradeHint {
      pub key: Key,
      pub sole_holder_start_ts: TimeStamp,
  }

  #[derive(Debug)]
  /// Describes the mutation that produced a non-empty shared-lock wrapper write.
  pub(crate) enum SharedLockMutation {
      /// Creates a wrapper containing its first holder.
      NewWrapper,
      /// Adds a holder or updates an existing holder.
      HolderUpserted,
      /// Removes a holder while leaving the wrapper non-empty.
      HolderRemoved,
  }
  ```

  Replace `MvccTxn::lock_updates` with `shared_lock_upgrade_hints`, add `take_shared_lock_upgrade_hints`, and clear this vector in `MvccTxn::clear`. Change `put_shared_locks` to accept `mutation: SharedLockMutation`. Record a hint only in the `HolderRemoved` arm when `shared_locks.len() == 1`; obtain the timestamp with `*shared_locks.iter_ts().next().unwrap()` before consuming or serializing the wrapper. Preserve `new_locks` only for `NewWrapper`. `HolderUpserted` and `HolderRemoved` otherwise serialize the wrapper identically. Final wrapper deletion continues through `delete_shared_lock_wrapper` and does not use this enum.

  Remove `LockStateUpdate`, `LockPostState`, `LockStateSnapshot`, `MaterializedLockState`, `record_lock_state_update`, and all update recording from exclusive replacement and wrapper deletion. Export `SharedLockUpgradeHint` from `src/storage/mvcc/mod.rs` and replace `WriteResult.lock_updates` with `shared_lock_upgrade_hints` in `src/storage/txn/commands/mod.rs`.

  Update every `WriteResult` producer listed above to take or initialize the new vector. There must be no compatibility alias and no command carrying both channels.

- [ ] **Classify only actual holder-removal rewrites as `HolderRemoved`.**

  Change the non-empty wrapper rewrite after `remove_lock` in both branches of `src/storage/txn/actions/commit.rs`, both branches of `rollback_shared_lock` in `src/storage/txn/actions/check_txn_status.rs`, and `src/storage/txn/commands/pessimistic_rollback.rs` to `SharedLockMutation::HolderRemoved`. `cleanup`, `ResolveLock`, and `ResolveLockLite` inherit the classification through these actions.

  Use `SharedLockMutation::NewWrapper` for new wrapper creation and `SharedLockMutation::HolderUpserted` for shared acquisition into an existing wrapper, repeat acquisition/metadata refresh, and prewrite. Shrink-only flag changes continue through `put_shared_lock_flags`. These paths must not emit hints. Final wrapper deletion and shared-to-exclusive replacement must not emit hints.

- [ ] **Implement speculative queue consumption and scheduler ordering, then delete the generic mechanisms.**

  Add this queue surface in `src/storage/lock_manager/lock_waiting_queue.rs`:

  ```rust
  pub fn consume_shared_lock_upgrade_hints(
      &self,
      hints: Vec<SharedLockUpgradeHint>,
  )
  ```

  For each hint, copy the current `PendingUpgrader` while holding the key-state guard, compare its `start_ts` with `sole_holder_start_ts`, drop the guard, then call `remove_by_token(&key, pending.token)`. Finish a found entry with `Retry` on equality or `SharedLockLost` on mismatch. A missing key, missing pending upgrader, missing exact token, or duplicate hint is a no-op. Do not mutate `current_lock` and do not invoke callbacks while holding the DashMap guard.

  Remove `pending_upgrader_wakeup_kind`, `retain_final_updates_for_waiting_keys`, `retain_final_updates`, `apply_lock_state_updates`, `retry_pending_upgraders`, lazy materialization helpers, and test-only current-lock snapshot helpers that become unused.

  In `src/storage/txn/scheduler.rs`, rename the latch assertion helpers for `SharedLockUpgradeHint`, consume the vector immediately after all `lock_info` handling and before `on_release_locks`, and then submit the write. Do not pass hints to `on_write_finished`, `WriteEvent::Finished`, the no-write fast path, the in-memory pessimistic-lock fast path, or any outcome-specific helper. Remove the `after_lock_state_update_filter` and `before_lock_state_update_materialize` failpoints if no final test uses them.

  Rename txn-file's guard to `ensure_no_shared_lock_upgrade_hints` and make its error text say `shared-lock upgrade hints without per-key latches`. Update `src/server/lock_manager/waiter_manager.rs` to state that subsequent holder shrink no longer refreshes ordinary waiter metadata; remove references to `LockStateUpdate`.

- [ ] **Run the final CSE unit slice and structural checks.**

  ```bash
  cargo test -p tikv --lib shared_lock_upgrade_hint -- --nocapture
  cargo test -p tikv --lib upgrade_hint -- --nocapture
  rg -n 'LockStateUpdate|MaterializedLockState|lock_updates|after_lock_state_update_filter|before_lock_state_update_materialize' src tests
  ```

  Expected: focused tests pass; `rg` returns no references to the removed pipeline or its failpoints. A harmless phrase in the design/plan documents is outside this structural check because the command is limited to `src tests`.

- [ ] **Commit the coherent CSE core migration.**

  ```bash
  git add src/storage/mvcc/txn.rs src/storage/mvcc/mod.rs src/storage/txn/commands src/storage/txn/actions/commit.rs src/storage/txn/actions/check_txn_status.rs src/storage/lock_manager/lock_waiting_queue.rs src/storage/txn/scheduler.rs src/server/lock_manager/waiter_manager.rs
  git commit -s -m "txn: replace lock state updates with upgrade hints"
  ```

---

## Task 2: Prove the final server behavior under success, failure, and ResolveLock batches

**Files:**

- Modify: `tests/cloud_engine/transaction/pessimistic.rs`
- Modify: `tests/cloud_engine/transaction/resolve_lock.rs`
- Modify: `tests/cloud_engine_failpoints/cases/test_transaction.rs`
- Modify: `MAINTAINER_GUIDE.md`

- [ ] **Rewrite integration tests around final externally observable behavior.**

  In `tests/cloud_engine/transaction/pessimistic.rs`, retain the successful upgrade and second-upgrader coverage. Rename `test_confirmed_holder_removal_returns_shared_lock_lost` to `test_removed_pending_holder_returns_shared_lock_lost` and remove wording that defines the error as proof of durable/confirmed loss. The test should continue to prove that removing U from `{U, H}` produces a typed `SharedLockLost { start_ts: U, key }` and leaves H as the durable holder.

  In `tests/cloud_engine/transaction/resolve_lock.rs`, extend the existing same-key multi-holder batch setup into `test_resolve_lock_batch_handles_upgrade_hint_before_final_release`: create at least three shared holders, install one pending upgrader, and resolve all relevant terminal statuses in one batch so the wrapper passes through `... -> 1 -> 0`. Assert the pending token is completed at most once, other waiters retain their ordinary release behavior, the wrapper is deleted, and the pending transaction's terminal status prevents any later commit based on its old shared ownership. Do not assert which terminal transaction happens to be the intermediate sole holder if the scan order is not part of the command contract.

- [ ] **Rewrite failpoint coverage for speculative rather than outcome-aware notification.**

  In `tests/cloud_engine_failpoints/cases/test_transaction.rs`:

  - Rewrite `test_shared_lock_upgrade_waits_for_partial_shrink_write_success` as `test_matching_upgrade_hint_retries_before_determined_write_failure`. Configure `raftkv_early_error_report` for the holder-removal write and pause `scheduler_async_write_finish` before it releases the latch. Observe U's directed retry, issue a fresh same-key RPC, and prove that RPC remains behind the writer latch. Release the finish pause; the retry must re-read the old `{U, H}` wrapper and wait again rather than assuming the shrink was durable.
  - Rewrite `test_undetermined_holder_removal_retries_pending_upgrader` as `test_undetermined_mismatching_upgrade_hint_returns_shared_lock_lost`. Remove U from `{U, H}` under `applied_cb_return_undetermined_err`, assert the pending U receives typed `SharedLockLost`, and verify the durable wrapper contains only H. Transaction-level fencing after delivery is covered in client-go, not reimplemented in this raw-RPC test.
  - Add `test_mismatching_upgrade_hint_can_abort_on_determined_write_failure`: inject `raftkv_early_error_report` on U's removal, assert speculative `SharedLockLost` can arrive even though the durable wrapper remains `{U, H}`, then roll back the already-fenced transaction. This records the accepted availability tradeoff without testing the removed finished-outcome mechanism.
  - Delete `test_pipelined_undetermined_shared_update_retries_after_proposed_response` and any materialization/filter failpoint tests whose only stimulus is a metadata refresh or old `LockStateUpdate` outcome. Do not add replacement tests saying that metadata refresh emits nothing; Task 1's producer matrix already specifies the final classification.

- [ ] **Run the rewritten tests red against any incomplete server migration, then green after Task 1.**

  Run sequentially:

  ```bash
  cargo test --package tests --test cloud_engine --features testexport test_removed_pending_holder_returns_shared_lock_lost -- --nocapture
  cargo test --package tests --test cloud_engine --features testexport test_resolve_lock_batch_handles_upgrade_hint_before_final_release -- --nocapture
  cargo test --package tests --test cloud_engine_failpoints --features failpoints,testexport matching_upgrade_hint -- --nocapture --test-threads=1
  cargo test --package tests --test cloud_engine_failpoints --features failpoints,testexport mismatching_upgrade_hint -- --nocapture --test-threads=1
  ```

  Expected before the relevant production behavior: matching hints are delayed until write success or mismatching undetermined/determined failures produce retry/no callback. Expected after Task 1: all tests pass with speculative callback ordering and same-key latch serialization.

- [ ] **Replace the durable scheduler invariant in `MAINTAINER_GUIDE.md`.**

  Replace the `outcome-aware lock_updates` bullet near the txn-file/scheduler guidance with one concise durable invariant: holder removal emits a compact hint only at one remaining holder; the normal scheduler consumes it before `ReleasedLocks` and engine submission while holding every key latch; matching hints retry, mismatches conservatively fence; callbacks cannot re-read until write completion; txn-file must reject hints. State that ordinary waiter holder snapshots are not refreshed. Do not append change history or duplicate the full design spec.

- [ ] **Format, lint, and commit the final CSE server slice.**

  ```bash
  make format
  make clippy
  git diff --check
  git status --short
  git add tests/cloud_engine/transaction/pessimistic.rs tests/cloud_engine/transaction/resolve_lock.rs tests/cloud_engine_failpoints/cases/test_transaction.rs MAINTAINER_GUIDE.md
  git commit -s -m "txn: cover speculative shared lock upgrade hints"
  ```

  Inspect `git status --short` before committing and leave `shared-lock-upgrade-review-report.md` and `tags` untracked.

---

## Task 3: Align client-go and TiDB with delivered-versus-unknown upgrade results

**Files:**

- Modify in client-go: `error/error.go`
- Modify in client-go: `txnkv/transaction/txn_test.go`
- Modify in client-go: `integration_tests/shared_lock_test.go`
- Modify in TiDB: `pkg/kv/error.go`

- [ ] **Add client-go tests for the final response-loss boundary without changing unknown-error policy.**

  In `txnkv/transaction/txn_test.go`, retain `SharedLockLostAbortsTransactionButKeepsRollbackAvailable` and `MissingResponseBodyUpgradeFailureLeavesTransactionUsable`. Extend the missing-body case only as needed to assert the upgrade key keeps both `HasLocked` and `HasLockedInShareMode`, later `LockKeys` is still sent, and rollback remains possible. Do not add a test that generic transport errors are fatal; policy B intentionally keeps them non-fatal.

  In `integration_tests/shared_lock_test.go`, generalize `dropSuccessfulUpgradeResponseClient` to `dropUpgradeResponseClient` with an immutable predicate over the real `PessimisticLockResponse`. It must still match the exact transaction start TS, key, and `PessimisticLock` upgrade mutation, and must signal when the matching request has been sent before waiting for the inner response. Keep `TestUpgradeAppliedWithMissingResponseCanCommit` using a success predicate.

  Add `TestSharedLockLostWithMissingResponseReconcilesDurableState` as a table of complete server states, with a fresh `{U, H}` setup per case. Start U's upgrade, use a direct `CmdPessimisticRollback` request to revoke U's shared holder and cause a real mismatching hint, drop the returned `SharedLockLost` response into an empty body, and assert `LockKeys` returns `ErrBodyMissing` while U's local shared flag remains. Then cover these durable states through normal commit/lock processing:

  - H remains as the different shared holder: U must not commit through H's wrapper.
  - H is rolled back so the wrapper is deleted after U's key-scoped rollback: a lock-only stale shared mutation must not commit as though U still owned it.
  - Another transaction acquires an exclusive lock after deletion: U must conflict or fail ownership validation rather than commit through the replacement.

  Keep the existing successful-upgrade/missing-response case as the positive reconciliation case. The determined-unapplied mismatch is covered on the server by Task 2 and the client-side missing-response state retention is covered by the transaction unit test; do not duplicate server failpoint history in a client mock.

- [ ] **Run client-go unit tests, then the matching-CSE integration tests.**

  ```bash
  go test ./txnkv/transaction -run 'TestSharedLockUpgrade/(SharedLockLostAbortsTransactionButKeepsRollbackAvailable|MissingResponseBodyUpgradeFailureLeavesTransactionUsable)$' -count=1
  ```

  With PD and the newly built matching CSE branch running for the next-gen integration module:

  ```bash
  cd integration_tests
  go test -tags=nextgen -run 'TestSharedLock/Test(UpgradeAppliedWithMissingResponseCanCommit|SharedLockLostWithMissingResponseReconcilesDurableState)$' -count=1 --with-tikv
  cd ..
  ```

  Expected: typed `SharedLockLost` still becomes the transaction's first fatal shared-lock error; missing response remains non-undetermined and non-fatal locally; subsequent server reconciliation never permits an unsafe commit.

- [ ] **Update error semantics comments, with no client behavior or dependency-pin change.**

  In client-go `error/error.go`, replace “deterministically lost” with wording that `ErrSharedLockLost` is a transaction-fatal indication that shared-lock ownership may have been lost during upgrade. In TiDB `pkg/kv/error.go`, replace “confirmed lost” with the same possible-loss fencing semantics.

  No production client-go logic change is expected: the branch already records delivered `ErrSharedLockLost`, keeps the shared flag on `ErrBodyMissing`, and lets generic unknown errors remain non-fatal. Because the client-go production dependency is unchanged, do not update TiDB's `go.mod`/`go.sum` pin merely to consume tests or comments.

- [ ] **Validate client-go formatting and race-sensitive transaction state.**

  ```bash
  gofmt -w error/error.go txnkv/transaction/txn_test.go integration_tests/shared_lock_test.go
  go test -race ./txnkv/transaction -run 'TestSharedLockUpgrade' -count=1
  golangci-lint run ./error/... ./txnkv/transaction/...
  (cd integration_tests && golangci-lint run ./...)
  git diff --check
  ```

  If this step exposes a production behavior gap, make the smallest client-go change needed to preserve the specified delivered-versus-unknown distinction, rerun the same commands, and then update TiDB's client-go pin in a separate explicit dependency commit. Do not preemptively poison all transport or cancellation errors.

- [ ] **Validate the TiDB comment and existing error mapping under repository gates.**

  From the TiDB worktree, first run the `tidb-bazel-prepare-gate` evidence commands:

  ```bash
  git status --short
  git diff --name-status
  git diff --name-status --cached
  git ls-files --others --exclude-standard
  git diff -U0 -- '*.go'
  git diff -U0 --cached -- '*.go'
  ```

  Expected for the planned TiDB diff: only a comment changes in `pkg/kv/error.go`; no import, Go file, top-level test, Bazel, or module trigger is present, so skip `make bazel_prepare` and record that evidence.

  Both target packages use failpoints, so use the repository wrapper rather than raw package-wide `go test`:

  ```bash
  ./tools/check/failpoint-go-test.sh pkg/kv -run '^TestError$' -count=1
  ./tools/check/failpoint-go-test.sh pkg/store/driver/txn -run '^TestSharedLockLostErrorMapping$' -count=1
  make lint
  git diff --check
  ```

  This is the TiDB `Ready` profile: targeted mapping tests plus `make lint` for the changed Go source. Do not run RealTiKV or `make bazel_lint_changed`; no TiDB runtime behavior or RealTiKV test changed.

- [ ] **Commit client-go and TiDB independently.**

  In client-go:

  ```bash
  git status --short
  git add error/error.go txnkv/transaction/txn_test.go integration_tests/shared_lock_test.go
  git commit -s -m "txnkv: cover unknown shared lock loss responses"
  ```

  Leave the unrelated untracked `docs/` directory untouched.

  In TiDB:

  ```bash
  git status --short
  git add pkg/kv/error.go
  git commit -s -m "kv: clarify speculative shared lock loss"
  ```

---

## Final Cross-Repository Review

- [ ] Confirm CSE has no generic channel left:

  ```bash
  rg -n 'LockStateUpdate|MaterializedLockState|lock_updates' src tests MAINTAINER_GUIDE.md
  ```

  Expected: no matches.

- [ ] Confirm producer classifications are narrow:

  ```bash
  rg -n 'SharedLockMutation::HolderRemoved' src/storage
  rg -n 'SharedLockMutation::HolderUpserted' src/storage/txn/actions src/storage/txn/commands
  ```

  Manually verify `HolderRemoved` appears only after a successful holder removal and that acquisition/prewrite/metadata paths remain non-removal.

- [ ] Review all three diffs against the approved spec and current branch behavior, not against abandoned intermediate PR code. Check specifically:

  - Every hint key is latched.
  - Hints are consumed before `ReleasedLocks` and before engine submission.
  - No hint is retained to `WriteEvent::Finished`.
  - Queue removal uses the current pending upgrader's exact token and callbacks run outside the map guard.
  - Wrapper deletion and exclusive replacement emit no hint.
  - Ordinary waiter `current_lock` is not refreshed by holder shrink.
  - Delivered typed loss fences; unknown response retains shared state and reaches server reconciliation.
  - `shared-lock-upgrade-review-report.md`, CSE `tags`, and client-go `docs/` remain untouched.

- [ ] Record the exact validation commands, skipped checks, and remaining environment limitations in the final handoff. For CSE report format/clippy and targeted unit/integration/failpoint runs; for client-go report unit/race/lint and whether matching-server integration ran; for TiDB report `Ready`, the bazel-prepare decision evidence, failpoint-wrapper tests, and `make lint`.
