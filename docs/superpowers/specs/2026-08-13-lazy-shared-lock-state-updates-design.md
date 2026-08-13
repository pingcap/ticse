# Lazy shared-lock state updates

This design removes eager `LockInfo` construction from updates to existing shared-lock wrappers. It keeps the durable lock state in an owned internal form, discards updates for keys without active waiters before the asynchronous write, and materializes protobuf lock metadata only after a successful write when a waiter on the same key still needs it.

## Context

Shared-lock wrapper mutations currently call `SharedLocks::into_lock_info` while the MVCC command is being prepared. For a wrapper with `H` holders, that conversion walks all holders, parses encoded holders, clones already parsed holders, allocates one nested protobuf per holder, and retains the resulting object until the engine reports the write outcome.

The write path already serializes the same `SharedLocks` value for `CF_LOCK`, so eager notification construction adds a second `O(H)` traversal. Most wrapper mutations have no waiter on the affected key, which makes that work unnecessary. Filtering only on `pending_upgrader` is not sufficient because future complete shared-lock deadlock detection also needs current holder information for ordinary waiters.

The current branch already discards `lock_updates` when a prewrite batch is skipped because another mutation is locked. The regression test added by commit `e501b76c07` is a prerequisite that this design must preserve.

## Goals

The change has the following goals:

- Avoid constructing a full nested `LockInfo` for an existing shared-lock wrapper when no active waiter exists on that key.
- Avoid duplicating or cloning the holder collection while preparing a wrapper mutation.
- Preserve outcome-aware behavior: a staged lock view becomes visible to the waiter subsystem only after a successful engine write.
- Preserve updates for both ordinary waiters and lock upgraders so the event path can support complete shared-lock deadlock detection later.
- Keep the no-waiter path close to the original shared-lock path: serialization remains unchanged, and the added routing work is constant per updated key.
- Keep the change localized to MVCC update production, scheduler routing, and lock-wait queue consumption.

## Non-goals

The change deliberately excludes the following work:

- Implementing complete shared-lock deadlock detection or changing detector edges.
- Adding `SELECT ... FOR SHARE` support.
- Replacing full post-state updates with semantic holder deltas.
- Optimizing the existing `new_locks` notification for a newly created shared wrapper.
- Coalescing multiple updates for the same key within one command.
- Adding a Criterion benchmark or numeric performance gate in this iteration.

## Data model

`LockStateUpdate` stores an owned internal post-state instead of a protobuf for a wrapper that still exists. Use the following representation:

```rust
pub enum LockStateUpdate {
    Present {
        key: Key,
        state: LockStateSnapshot,
    },
    Deleted(Key),
}

pub enum LockStateSnapshot {
    Shared(SharedLocks),
    Exclusive(Lock),
}
```

`Shared` represents the post-write holder set of an existing shared wrapper. `Exclusive` represents the sole-holder shared-to-exclusive conversion produced by `put_pessimistic_lock_with_shared_lifecycle`. `Deleted` remains key-only because deletion never needs holder metadata.

`LockStateUpdate::key(&self)` exposes the key for routing, and `LockStateSnapshot::into_lock_info(self, raw_key)` performs owned materialization for the successful-write consumer. Neither type stores closures, trait objects, borrowed state, or protobuf objects. Visibility must remain no broader than required by the existing MVCC, scheduler, and lock-wait queue consumers.

## Producing lazy updates

The producer serializes the durable value first and then moves the already-owned lock state into its notification path. This avoids both a holder-set clone and a second full holder traversal during command preparation.

`MvccTxn::put_shared_locks` changes from borrowing `&SharedLocks` to owning `SharedLocks`. Its callers already own their local post-state and do not use it after the call. The method performs these operations:

1. Serialize `shared_locks.to_bytes()` by reference for the `CF_LOCK` modify.
2. For a newly created wrapper, consume `SharedLocks` into the existing eager `new_locks` notification. This path remains unchanged semantically and does not also emit `lock_updates`.
3. For an existing wrapper, clone only the key needed by the modify and move `SharedLocks` into `LockStateUpdate::Present` without constructing `LockInfo`.
4. Append the `CF_LOCK` modify using the serialized bytes and the original key.

`MvccTxn::put_pessimistic_lock_with_shared_lifecycle` follows the same ownership pattern. It converts the `PessimisticLock` into `Lock` once, serializes the lock, and then moves it into `LockStateSnapshot::Exclusive`; it no longer clones the lock to create `LockInfo` eagerly.

When materialization is required, `SharedLocks::into_lock_info` consumes `txn_info_segments` with `into_values()`. It parses `Either::Left` values and moves `Either::Right(Lock)` values directly instead of cloning them. This keeps the unavoidable successful-write conversion to one holder traversal.

## Waiter-aware early filtering

The scheduler filters `lock_updates` after all waiter insertions caused by the current command and before `on_release_locks`. At that point, the scheduler still owns all latches for the command's keys.

`LockWaitQueues` provides `retain_updates_for_waiting_keys(&mut Vec<LockStateUpdate>)`; the scheduler does not access `queue_map` directly. The API applies these rules:

- If `lock_updates` is empty, return immediately.
- If the global `entries_count` is zero, replace the vector with `Vec::new()` so its elements and backing allocation are released before the asynchronous write.
- Otherwise, keep an update only when `queue_map` contains that update's key.
- If no update remains, replace the vector with `Vec::new()` rather than leaving capacity allocated across the asynchronous write.
- Preserve the relative order of retained updates and do not coalesce duplicate keys.

The per-key decision intentionally does not distinguish an upgrader from an ordinary waiter. A `KeyLockWaitState` exists in `queue_map` exactly while its queue contains at least one active entry, and `pending_upgrader` is metadata for one of those entries. Therefore, `queue_map.contains_key(key)` covers both current upgrade handling and future ordinary-waiter deadlock detection.

The global empty check is an atomic `O(1)` fast path. A per-key `DashMap` lookup is expected `O(1)`, with hashing proportional to the encoded key length; it is independent of the number of waiters and shared-lock holders. When a waiter exists only on an unrelated key, each update pays this lookup but does not materialize holder metadata.

The API documentation must state that the caller holds the affected scheduler latches. That condition is required for the membership result to be a safe discard decision.

## Concurrency invariant

The scheduler call order is part of the design:

```text
process write command
  -> enqueue command-local lock waits
  -> filter lazy lock-state updates
  -> process released-lock wakeups
  -> start asynchronous engine write
  -> handle Finished outcome
  -> release the same-key latches
```

All production paths that insert or reinsert a `LockWaitEntry` for a key run through the scheduler while holding that key's latch. These paths include initial waiting, waiting again after a resumed command, reinsertion after a determined write failure, and a resumable entry returned by delayed wakeup. Timeout, cancellation, deadlock cleanup, and wakeup paths can remove or transfer entries without the latch, but they do not create a new same-key waiter.

Consequently, after filtering and until latch release, active queue membership for an affected key can only remain present or disappear; it cannot transition from absent to present. A request that reaches the key after latch release reads the durable post-write state itself and does not depend on the discarded update.

An entry that `on_release_locks` has popped and transferred into scheduler task state is no longer active queue interest for materializing `current_lock`. Its retry remains protected by the same-key latch and reads storage after the write outcome. The early filter still runs before release processing to keep the ordering rule simple and to avoid making correctness depend on temporary queue removal during release handling.

## Applying an update after the write

Only `WriteEvent::Finished` resolves a lazy update. `Proposed` and `Committed` events can return an early client response, but they do not materialize or publish the staged lock state.

The outcome handling is as follows:

| Engine outcome | Lazy update behavior |
| --- | --- |
| `Finished(Ok(()))` | Check same-key queue interest again. If it still exists, materialize `LockInfo` outside the `DashMap` guard, reacquire the key state, and install the current lock view. Then run the existing pending-upgrader decision. |
| Determined `Finished(Err(_))` | Drop the lazy post-state. The old durable state and the wait queue's old view remain authoritative. |
| Undetermined `Finished(Err(_))` | Read only the update key and retry an affected pending upgrader. Do not materialize or install the staged post-state because either the old or new value may be durable. |
| `Proposed` or `Committed` | Keep the lazy state owned by the write future and take no waiter action. |
| Stream closes without `Finished` | Drop the unapplied lazy state, but keep the task context and latches in place, preserving the current conservative unknown-outcome behavior. |

The second interest check on successful completion avoids materialization when the last waiter was canceled or timed out while the write was in flight. `LockInfo` construction must happen outside a `DashMap` guard because a large shared holder set can make it expensive. After construction, `get_mut` performs the final existence check and update. A concurrent removal during materialization can make the conversion unnecessary, but it cannot cause stale state to be installed, and a new same-key queue cannot appear while the scheduler latch is held.

For an ordinary waiter, successful application refreshes `KeyLockWaitState::current_lock` exactly as it does today. The future full deadlock detector can extend the same successful-update consumer to reconcile waiter edges from the materialized holder set. The early filter requires no change for that extension because it already retains updates for every active same-key waiter.

## Memory and CPU behavior

For an existing wrapper with no active waiter anywhere, command preparation performs the existing `CF_LOCK` serialization, one key clone, and a vector push. The global filter then drops the moved internal state and releases the update vector before the engine write. It does not clone `SharedLocks`, parse every holder for notification, allocate nested protobuf messages, or retain a holder snapshot across the asynchronous write.

Moving `SharedLocks` into the lazy update does not create a second holder collection. The action already owns that value and would otherwise drop it after `put_shared_locks`; this design only transfers its lifetime until the scheduler's early filter. Dropping the moved collection still destroys its holders, but that destruction is not an additional holder traversal introduced by the design.

If an ordinary waiter or upgrader exists on the same key, the scheduler retains the internal snapshot through the engine write and materializes it after success. This retains the work needed for correct waiter state, but it avoids the eager clone and defers protobuf allocation until the result is usable. A waiter on another key adds only a per-key hash lookup for the affected update.

The design does not introduce new counters or instrumentation in the hot path. Performance benchmarks are deferred for this iteration; structural behavior and targeted correctness tests are the acceptance gates.

## Error handling

Lazy materialization preserves the current assumptions of the eager conversion. Raw-key conversion and parsing of encoded holder segments use the same validity invariants and error behavior as the existing `into_lock_info` path. The ownership change must not add a fallback that silently drops a malformed state or publishes a partial holder list.

An update discarded by the early filter is not replayed. This is safe only under the latch invariant above, so the filtering API must not be called from an arbitrary asynchronous context or after releasing the command's latches.

## Verification

Targeted tests must establish behavior without relying on a performance benchmark. Test names must describe the behavior and expectation.

### MVCC producer tests

Producer tests verify the following properties:

- A newly created shared wrapper emits only the existing `new_locks` notification.
- An existing shared wrapper emits a `Shared` internal snapshot and no eager `LockInfo`.
- A sole-holder shared-to-exclusive conversion emits an `Exclusive` internal snapshot.
- A deleted wrapper remains a key-only `Deleted` update.
- Serialized `CF_LOCK` bytes remain identical to the bytes produced before the ownership change.
- Consuming `SharedLocks::into_lock_info` produces the same protobuf fields while moving already parsed `Lock` values.

### Filtering tests

Filtering tests verify the following properties:

- No global waiter drops all updates and leaves the vector with zero capacity.
- A waiter on an unrelated key drops the update for the mutated key.
- An ordinary waiter on the same key retains the update.
- A pending upgrader on the same key retains the update.
- Ordinary and upgrade waiters together retain one key update without duplicate routing.
- Cancellation before filtering drops the update.
- Cancellation after filtering but before successful completion causes the successful consumer to skip materialization.
- A multi-key update retains only interested keys and preserves their relative order.

### Scheduler and outcome tests

Scheduler tests verify the following properties:

- A waiter enqueued by the current command is visible to filtering.
- Filtering occurs while the affected key latches are held and before released-lock processing.
- A successful write refreshes `current_lock` for a remaining ordinary waiter.
- A successful shared-wrapper update preserves the existing pending-upgrader retry, wait, and shared-lock-lost decisions.
- A determined failure does not publish the staged post-state.
- An undetermined failure retries the pending upgrader by key without materializing the post-state.
- `Proposed` and `Committed` do not apply or materialize an update.
- A stream that closes without `Finished` preserves the task context and latches.
- A prewrite batch skipped because another key is locked returns no `lock_updates`, preserving the existing regression test.

Failpoint-dependent scheduler cases belong in `tests/cloud_engine_failpoints/`. Ordinary deterministic producer and queue-routing cases remain unit tests near their implementations.

## Alternatives considered

Three approaches were considered before choosing this design.

### Compact full-holder snapshot

A compact snapshot could store only the key and holder timestamps. It would reduce retained memory compared with nested protobufs, but it would still traverse every holder eagerly and would not contain enough lock metadata for future ordinary-waiter detector refresh or diagnostics without another read. It does not meet the primary CPU goal.

### Semantic holder delta

A semantic update such as `HolderAdded`, `HolderRemoved`, or `WrapperDeleted` can make routing and pending-upgrader decisions constant-time and is the strongest long-term model. Complete deadlock detection would also need precise detector-edge reconciliation and robust ordering or deduplication semantics across all mutation paths. That is a larger protocol change and is deferred until the detector requirements are finalized.

### Upgrader-only filtering

Filtering only when `pending_upgrader` exists minimizes current work but discards information required by ordinary waiters. It would force another event redesign when complete shared-lock deadlock detection is added, so it is not compatible with the stated roadmap.

## Rollout constraints

The implementation must preserve current behavior for newly created wrappers, wrapper deletion, write-result handling, and waiter wakeup ordering. It must not widen public APIs unnecessarily or add cross-component protocol fields. The focused Rust tests, `make format`, and `make clippy` are required before implementation completion; the Criterion benchmark remains optional follow-up work.

## Next steps

After this design is approved, create an implementation plan that splits the ownership conversion, scheduler filtering, successful-write materialization, and targeted tests into reviewable steps. Complete shared-lock deadlock detection and semantic holder deltas require separate designs.
