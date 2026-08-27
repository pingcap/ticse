# Compact shared-lock upgrade hint design

## Summary

This design replaces the generic `LockStateUpdate` pipeline with a compact, upgrade-specific notification. The new pipeline emits `SharedLockUpgradeHint { key, sole_holder_start_ts }` only when removing a shared-lock holder leaves exactly one holder in the wrapper. The scheduler consumes the hint speculatively while it still owns the affected key latch, before it processes ordinary `ReleasedLock` notifications and before it submits the engine write.

The remaining holder determines the pending upgrader's result. If the remaining holder is the pending upgrader, the waiter receives `PessimisticRetry`. Otherwise, the waiter receives `SharedLockLost`. When that typed error reaches client-go, it fences the transaction even if the engine write later fails. When the RPC result is unknown, client-go retains its local shared-lock state and later lock or prewrite processing revalidates ownership against durable storage. Both paths prevent an unsafe commit, while the delivered typed error intentionally accepts false-positive transaction aborts.

This design serves only the current shared-lock upgrade requirement. It does not preserve a generic shared-holder state channel for possible future shared-lock deadlock detection.

## Context

The current implementation propagates a full post-write lock state from `MvccTxn` through `WriteResult` and the scheduler to `LockWaitQueues`. It represents present shared wrappers, present exclusive locks, and deleted wrappers through `LockStateUpdate`. Shared wrappers retain complete `SharedLocks` state and are later materialized into `LockInfo`.

That mechanism supports more state synchronization than shared-lock upgrade needs. A pending upgrader only needs notification when holder removal makes an upgrade actionable or proves that the upgrader is no longer the remaining holder. The `cloud-engine` baseline does not publish shared-holder additions or removals to existing ordinary waiters, and this design retains that behavior.

The generic mechanism also introduces outcome-aware retention, lazy materialization, same-key update normalization, queue filtering, and separate success and undetermined-write paths. Those mechanisms exist to transport full lock state, not to satisfy the minimal upgrade contract.

## Goals

This design has the following goals:

- Notify a pending shared-lock upgrader when holder removal leaves one shared holder.
- Return `PessimisticRetry` when that holder is the pending upgrader.
- Return `SharedLockLost` when that holder is not the pending upgrader.
- Preserve safety when the notification is consumed before the engine write outcome is known.
- Preserve safe server-side reconciliation when an upgrade RPC result is unknown to client-go.
- Preserve timeout, cancellation, ordinary waiter, and second-upgrader behavior.
- Remove full `LockInfo` and shared-holder materialization from the update channel.
- Keep the implementation and runtime cost proportional to the upgrade requirement.

## Non-goals

This design does not provide:

- Shared-lock deadlock detection.
- A current in-memory view of every shared-lock holder transition.
- Immediate upgrade-specific handling when a wrapper is deleted or replaced by an exclusive lock.
- Freedom from false-positive `SharedLockLost` errors after determined or undetermined engine write failures.
- Recovery of in-memory pending upgraders after a server restart.
- Changes to the initial `LockInfo` used when registering a lock wait.
- Changes to the persistent shared-lock wrapper format or the client protocol.
- Making every transport, cancellation, or missing-response error during upgrade transaction-fatal.
- Supporting concurrent `Commit` and `LockKeys` calls on one client-go transaction.
- Protecting raw protocol clients that omit previously acquired shared-lock keys from commit processing.

Future shared-lock deadlock detection must define and transport its own required state. It must not rely on widening this hint into a generic lock-state channel.

## Correctness model

The design relies on three invariants.

First, a valid pending upgrader continues to own its shared-lock holder until another transaction's holder removal leaves it as the sole holder. If a holder-removal transition leaves a different sole holder, the pending upgrader's shared-lock ownership has been removed by a terminal transaction operation or by key-level pessimistic rollback. The original upgrade must not continue.

Second, the scheduler consumes every hint while the originating command still owns the affected key latch. A retry or rollback request triggered by the waiter callback cannot read or mutate that key until the originating write reaches its finished event and releases the latch.

Third, an unknown upgrade RPC result does not clear client-go's local `HasLockedInShareMode` flag. A later commit includes every locally shared-locked key: a lock-only key remains a `SharedLock` mutation, while a value mutation retains its pessimistic prewrite checks. A later upgrade also re-enters normal server-side lock acquisition and changes the local flag to exclusive only after success. Durable lock state therefore decides whether the transaction can safely proceed.

Under these invariants, a delivered `SharedLockLost` is a conservative fencing result. It means that the pending upgrade can no longer be allowed to continue safely. It does not prove that the holder-removal write has already become durable. If delivery is unknown, the transaction is not considered fenced, but it cannot commit without server-side ownership or conflict revalidation.

## Data model

The MVCC layer introduces a compact internal type with this logical shape:

```rust
pub struct SharedLockUpgradeHint {
    pub key: Key,
    pub sole_holder_start_ts: TimeStamp,
}
```

`MvccTxn` stores a vector of these hints and exposes a take method for command construction. `WriteResult` carries the vector as `shared_lock_upgrade_hints`.

The hint intentionally excludes:

- The removed holder.
- The complete remaining holder list.
- Holder `Lock` fields.
- Materialized `LockInfo`.
- Wrapper deletion or exclusive replacement state.
- The pending upgrader's token.
- The engine write outcome.

The queue supplies the current pending upgrader and token when it consumes the hint. The scheduler's key latch prevents a new upgrade command from registering a replacement pending upgrader before the originating command finishes.

## Hint production

`SharedLockMutation` describes the mutation that produced a non-empty shared-lock wrapper write:

```rust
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

Holder-removal call sites use `HolderRemoved` when they rewrite a non-empty shared wrapper after removing one holder. Shared-lock acquisition and holder metadata changes use `HolderUpserted`, while new wrapper creation uses `NewWrapper`. Final wrapper deletion bypasses this enum and continues through `delete_shared_lock_wrapper`.

`MvccTxn::put_shared_locks` records a hint only when both conditions hold:

- The mutation is `HolderRemoved`.
- The resulting wrapper contains exactly one holder.

The hint contains the key and the remaining holder's start timestamp. No other transition emits a hint.

| Transition | Mutation | Result |
| --- | --- | --- |
| New wrapper | `NewWrapper` | No hint |
| Add a holder | `HolderUpserted` | No hint |
| Change an existing holder's state or metadata | `HolderUpserted` | No hint |
| Remove a holder and retain more than one holder | `HolderRemoved` | No hint |
| Remove a holder and retain one holder | `HolderRemoved` | One hint for the remaining holder |
| Delete the final holder and wrapper | Wrapper deletion path | No hint |
| Replace shared state with an exclusive lock | Exclusive write path | No hint |

Commit, cleanup, pessimistic rollback, and check-txn-status must classify non-empty shared-wrapper rewrites after removal as `HolderRemoved`. ResolveLock reaches the same logic through commit and cleanup while processing its batch. Prewrite and shared pessimistic-lock acquisition must not use `HolderRemoved`.

The hint vector is not a final-state map. If a ResolveLock batch changes the same wrapper through `3 -> 2 -> 1 -> 0`, the transition to one holder emits a hint even though a later mutation in the same batch deletes the wrapper. This preserves the chosen speculative ordering. A duplicate or later stale hint is harmless because the consumer is idempotent.

## Scheduler flow

After a write command returns `WriteResult`, the scheduler performs the following operations while retaining all command latches:

1. Assert in debug builds that every hint key is covered by the command's acquired latches.
2. Consume `shared_lock_upgrade_hints` through `LockWaitQueues`.
3. Process ordinary `ReleasedLocks` through the existing release path.
4. Submit the write to the engine.
5. Retain the latches until the engine reports the write's finished event.

Hints must be consumed before ordinary releases. A batch can produce a hint when a wrapper reaches one holder and then produce a `ReleasedLock` when the wrapper reaches zero. Processing the hint first consumes the pending upgrader's exact token; the ordinary release path can then handle other waiters without accidentally consuming the upgrader first.

The scheduler must not retain hints in `WriteEvent::Finished` or dispatch them based on success, determined failure, or undetermined failure. The notification is deliberately speculative, like the existing early `ReleasedLock` retry behavior.

If command processing fails before it returns `WriteResult`, no hint is available to consume. If engine submission or completion fails after the scheduler consumes a hint, the speculative error semantics apply.

## Queue consumption

`LockWaitQueues` exposes one operation that consumes upgrade hints. For each hint, it finds the key state and reads the current pending upgrader's start timestamp and token.

The consumer applies the following rules:

- If the key has no pending upgrader, ignore the hint.
- If `sole_holder_start_ts` equals the pending upgrader's start timestamp, remove the exact waiter by token and finish it with `PessimisticRetry`.
- If the timestamps differ, remove the exact waiter by token and finish it with `SharedLockLost` for the pending upgrader's timestamp and key.
- If the exact token is already absent, treat the hint as a no-op.

The consumer clears the pending marker only when it matches the token being removed. It releases the DashMap entry guard before invoking the external callback. These rules preserve existing timeout and cancellation behavior and prevent a delayed action from removing a later waiter.

Hint consumption does not change an ordinary waiter's `current_lock`, refresh wait-for metadata, or reconstruct a `LockInfo`. Other waiters remain in their existing priority order.

## Engine outcome semantics

Because the scheduler consumes hints before the engine outcome is known, the server-side waiter result has the following meaning:

| Engine outcome | Remaining holder is the pending upgrader | Remaining holder differs from the pending upgrader |
| --- | --- | --- |
| Success | Retry and complete the upgrade | Return `SharedLockLost` |
| Determined failure | Retry, re-read the old multi-holder wrapper, and wait again if needed | Conservatively return `SharedLockLost` even if ownership remains durable |
| Undetermined failure | Retry and continue according to the observed stored state | Conservatively return `SharedLockLost` |

Any retry or rollback RPC waits behind the originating command's same-key latch, so it cannot interleave with the unresolved write. Client behavior then depends on whether it receives the typed waiter result.

### Delivered typed result

When client-go receives `SharedLockLost`, it records the error before returning from `LockKeys`. Later `LockKeys` and `Commit` calls return the stored fatal error, rollback remains available, and TiDB rolls back an explicit transaction after translating the error. A determined or undetermined engine failure can therefore abort a transaction whose shared holder remains durable. This availability tradeoff is intentional.

### Unknown RPC result

Transport errors, cancellation, and missing responses do not currently poison client-go, and this design preserves that policy. The transaction may continue, but client-go retains the shared-lock flag and the next server operation reconciles against the actual durable state.

| Durable state after the unknown result | Required reconciliation |
| --- | --- |
| The holder-removal write did not apply and the wrapper still contains the transaction | A retry or commit observes valid existing ownership and proceeds through the normal path |
| A shared wrapper remains but no longer contains the transaction | A retry is treated as non-holder exclusive acquisition; a commit cannot validate the stale shared mutation while another wrapper remains |
| The wrapper was deleted | A lock-only `SharedLock` mutation fails ownership validation; a value mutation can proceed only through pessimistic-lock amendment and its extra-CF and Write-CF conflict checks |
| Another transaction replaced the wrapper with an exclusive lock | Lock acquisition or prewrite conflicts with that lock, and a later committed replacement is covered by version-conflict checks |
| The transaction's upgrade actually succeeded but its success response was lost | Existing missing-response behavior reconciles the stale local shared flag with the transaction's durable exclusive lock |

The safety claim for an unknown result is narrower than transaction fencing: the transaction can retry or continue, but it cannot commit based on stale shared-lock ownership without reacquiring a valid lock or passing the existing conflict checks. This contract assumes client-go's transaction API usage, where `Commit` does not run concurrently with an in-flight `LockKeys`; TiDB serializes statements accordingly.

## Timeout, cancellation, and duplicate delivery

Timeout and cancellation can race with hint consumption through the existing waiter token mechanism.

- If timeout or cancellation removes the waiter first, hint consumption cannot find the exact token and does nothing.
- If hint consumption removes the waiter first, the later timeout or cancellation cannot find it and does nothing.
- If the same hint is delivered more than once, the first delivery consumes the pending token and later deliveries do nothing.
- If a batch contains hints for multiple keys, each key is processed independently.

The hint does not carry a token because the originating command's latch prevents another upgrade command for the same key from executing and registering a new pending upgrader before write completion. The queue still uses the current token for exact removal because timeout and cancellation do not require a new command to execute under that latch.

## Wrapper deletion and replacement

Wrapper deletion and exclusive replacement do not emit upgrade hints. They retain baseline ordinary waiter behavior through `ReleasedLock` and the existing wait queue.

Under the supported client flow, deleting a pending upgrader's holder means that its transaction is terminal or that its ownership of the key has been explicitly revoked. The implementation does not need a separate immediate `SharedLockLost` notification for a deleted wrapper. If an intermediate transition reaches one holder, its hint can still resolve the pending upgrader before the final deletion.

This decision also avoids extending the hint into a general state notification. The pending upgrader's initial `LockInfo` remains complete, but the waiter queue does not receive subsequent full shared-holder snapshots.

## ResolveLock batch behavior

ResolveLock can remove several holders from the same wrapper in one write batch. A transition through one holder emits a hint before a later deletion in the same command.

- If the intermediate sole holder is the pending upgrader, it receives `PessimisticRetry`. If the same batch later removes it, its transaction status is already terminal, so the early retry only changes the error observed by an invalid transaction.
- If the intermediate sole holder is another transaction, the pending upgrader receives `SharedLockLost`.
- A later `ReleasedLock` is processed after the hint and cannot finish the same pending token again.

No warning is required for this ordering because terminal transaction cleanup can produce it during normal operation.

## Txn-file restriction

The txn-file command path lacks the per-key scheduler latch guarantee required by speculative hints. It must reject a non-empty `shared_lock_upgrade_hints` vector, as it currently rejects lock-state updates. The guard and error text must be renamed to describe upgrade hints rather than generic lock state.

## Removed mechanisms

The implementation removes the generic state pipeline rather than leaving compatibility adapters. The removed surface includes:

- `LockStateUpdate`.
- `LockPostState`.
- `LockStateSnapshot`.
- `MaterializedLockState`.
- Full shared-lock and exclusive-lock materialization for waiter updates.
- Same-key lock-state normalization and replacement.
- Filtering final updates by keys with waiters.
- Applying confirmed lock-state updates after engine success.
- Retrying pending upgraders from retained updates after an undetermined result.
- Carrying lock updates in the engine finished event.
- Refreshing ordinary waiter `current_lock` from shared-holder shrink events.
- Upgrade-specific reactions to generic wrapper deletion or exclusive replacement.

All internal command constructors and `WriteResult` producers migrate atomically to the new field. The final code does not retain deprecated aliases or dual notification paths.

## Compatibility and performance

This change does not modify protobuf schemas, the persistent lock format, or the initial wait registration format. `LockUpgradeConflict`, `PessimisticRetry`, second-upgrader rejection, timeout cleanup, and detector-inert upgrade waiting retain their external meanings. The observable change is that a mismatched speculative hint can return the existing `SharedLockLost` error even if the engine write later fails. Client-go and TiDB documentation must therefore define it as a transaction-fatal indication of possible shared-lock loss, not as proof of deterministic or durable loss.

The compact hint contains one key and one timestamp and is produced only at the one-holder boundary. It removes retaining, materializing, and converting full shared-holder lists for waiter notification. The maximum hint vector size is proportional to the number of keys that reach one holder in the write batch.

No new warning or metric is part of this change. Mismatch is a valid outcome of normal transaction cleanup, so per-event warnings would be noisy. Existing storage errors and transaction logs expose `SharedLockLost`. A dedicated outcome metric can be designed later if production evidence shows that speculative false aborts need separate measurement.

## Test strategy

The test suite verifies the new contract at four layers.

### MVCC producer tests

Producer tests cover new wrapper creation, holder addition, holder metadata changes, removal that retains multiple holders, removal that leaves either the upgrader or another holder, final wrapper deletion, and a same-batch `3 -> 2 -> 1 -> 0` sequence. They also verify that `MvccTxn::clear` and skipped or no-write command paths cannot leak a hint detached from its write. Existing command tests add focused assertions that every holder-removal path uses `HolderRemoved`, while acquisition and prewrite paths do not emit hints.

### Queue consumer tests

Queue tests cover matching and mismatching sole holders, missing pending upgraders, duplicate hints, timeout or cancellation before consumption, exact-token removal, a pending upgrader that is not the ordinary queue head, preservation of other waiter order, and callback invocation outside the DashMap guard.

Tests that assert full lock-state materialization, deleted-wrapper notification, exclusive-replacement notification, or outcome-aware update application are removed or rewritten because those behaviors are outside the new contract.

### Scheduler tests

Scheduler tests verify that every hint key is latched, hints run before ordinary `ReleasedLock` processing, and latches remain held until write completion. A delayed engine completion test must show that a retry or rollback triggered by a speculative callback cannot read the key before the originating write finishes. Immediate engine submission failure and deadline expiry after hint consumption but before submission must preserve the same latch and callback ordering.

### Cloud-engine and failpoint tests

Integration coverage includes successful removal of another holder followed by upgrade, removal of the upgrader followed by delivered `SharedLockLost`, a determined write failure with a matching hint followed by a re-read of the old wrapper, an undetermined write with a mismatching hint followed by conservative transaction abort, and ResolveLock passing through `... -> 1 -> 0` in one batch. The ResolveLock test must prove that an intermediate matching holder removed later in the batch has terminal status and cannot commit using its old ownership.

Cross-repository coverage must drop or cancel the client response after a speculative mismatch and verify reconciliation for an unapplied write, a different remaining shared holder, a deleted wrapper after terminal cleanup, a deleted wrapper after key-scoped rollback, and exclusive replacement. The tests must retain client-go's existing successful-upgrade missing-response behavior. They verify that unknown delivery can preserve transaction usability without permitting an unsafe commit.

The existing `test_undetermined_holder_removal_retries_pending_upgrader` encodes the old outcome-aware policy for a mismatching remaining holder. It must be rewritten to expect `SharedLockLost` and to verify that the transaction cannot continue.

## Implementation scope

The primary implementation touches these areas:

- `src/storage/mvcc/txn.rs` and MVCC exports.
- `src/storage/txn/commands/mod.rs` and write-command result construction.
- Holder-removal command and action call sites.
- `src/storage/txn/scheduler.rs`.
- `src/storage/lock_manager/lock_waiting_queue.rs`.
- `src/storage/txn/commands/txn_file.rs`.
- MVCC, lock-wait queue, scheduler, cloud-engine, and failpoint tests.
- CSE `MAINTAINER_GUIDE.md`, replacing its outcome-aware `lock_updates` invariant with the speculative hint, latch, ordering, false-positive fencing, and txn-file rules.
- Comments that currently describe `LockStateUpdate` as the upgrade notification mechanism.
- client-go's `ErrSharedLockLost` documentation and response-loss integration tests on `feat/shared-lock-upgrade-next-gen`.
- TiDB's `ErrSharedLockLost` documentation on `feat/shared-lock-upgrade-next-gen`.

The implementation must not modify `shared-lock-upgrade-review-report.md`.

## Next steps

After this design is approved, create an implementation plan that sequences test-first changes, the compact hint migration, deletion of the generic pipeline, targeted validation, and final self-review.
