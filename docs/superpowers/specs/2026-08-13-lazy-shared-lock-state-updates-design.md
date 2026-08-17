# Lazy shared-lock state updates

This design removes eager `LockInfo` construction from updates to existing shared-lock wrappers. It keeps the durable lock state in an owned internal form, normalizes repeated updates to each key's final post-state, discards final states for keys without active waiters before the asynchronous write, and materializes protobuf lock metadata only after a successful write when a waiter on the same key still needs it.

## Context

Shared-lock wrapper mutations currently call `SharedLocks::into_lock_info` while the MVCC command is being prepared. For a wrapper with `H` holders, that conversion walks all holders, parses encoded holders, clones already parsed holders, allocates one nested protobuf per holder, and retains the resulting object until the engine reports the write outcome.

The write path already performs the holder traversals required to serialize the same `SharedLocks` value for `CF_LOCK`, so eager notification construction adds another notification-specific `O(H)` traversal together with holder parsing or cloning and nested protobuf allocation. Most wrapper mutations have no waiter on the affected key, which makes that work unnecessary. Filtering only on `pending_upgrader` is not sufficient because future complete shared-lock deadlock detection also needs current holder information for ordinary waiters.

The current branch already discards `lock_updates` when a prewrite batch is skipped because another mutation is locked. The regression test added by commit `e501b76c07` is a prerequisite that this design must preserve.

## Goals

The change has the following goals:

- Avoid constructing a full nested `LockInfo` for an existing shared-lock wrapper when no active waiter exists on that key.
- Avoid duplicating or cloning the holder collection while preparing a wrapper mutation.
- Preserve outcome-aware behavior: a staged lock view becomes visible to the waiter subsystem only after a successful engine write.
- Preserve updates for both ordinary waiters and lock upgraders so the event path can support complete shared-lock deadlock detection later.
- Keep the no-waiter path close to the original shared-lock path: serialization remains unchanged, and the added routing work is constant per updated key.
- Publish at most one final post-state per key through `lock_updates`, so lock-state-update callbacks never observe an intermediate state that differs from the final `CF_LOCK` value.
- Keep the change localized to MVCC update production, scheduler routing, and lock-wait queue consumption.

## Non-goals

The change deliberately excludes the following work:

- Implementing complete shared-lock deadlock detection or changing detector edges.
- Adding `SELECT ... FOR SHARE` support.
- Replacing full post-state updates with semantic holder deltas.
- Changing the routing or outcome timing of the existing `new_locks` notification for a newly created shared wrapper; owned conversion may still remove its current holder clone.
- Adding a Criterion benchmark or numeric performance gate in this iteration.

## Data model

`LockStateUpdate` bundles one routing key with one owned internal post-state instead of storing a protobuf for a wrapper that still exists. Use the following representation:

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

enum MaterializedLockState {
    Present { key: Key, lock_info: LockInfo },
    Deleted(Key),
}
```

`Shared` represents the post-write holder set of an existing shared wrapper. `Exclusive` represents the sole-holder shared-to-exclusive conversion produced by `put_pessimistic_lock_with_shared_lifecycle`. `Deleted` carries no snapshot because deletion never needs holder metadata.

`LockStateUpdate::key(&self)` exposes the bundled key for routing. `LockStateUpdate::materialize(self)` uses that same key to produce `MaterializedLockState`, and `LockStateUpdate::into_key(self)` consumes an undetermined or failed update without parsing its snapshot. Callers never provide a second raw key. `MaterializedLockState::Present` keeps the encoded `Key` needed to reacquire `queue_map` together with the `LockInfo` containing its derived raw key. This makes the scheduler routing key, the durable-state identity, and `LockInfo.key` one source of truth. These types store no closures, trait objects, or borrowed state, and the lazy types store no protobuf objects. Visibility must remain no broader than required by the existing MVCC, scheduler, and lock-wait queue consumers.

## Producing lazy updates

The producer serializes the durable value first and then moves an already-owned holder state into its notification path when holder visibility changed. It uses separate APIs for three write semantics so the shrink-only path does not need to clone or surrender the state used to construct its client result:

- `NewWrapper` owns `SharedLocks`, serializes it by reference, and consumes it into the existing eager `new_locks` notification. It does not emit a `lock_update`.
- `ExistingHolderStateChanged` owns `SharedLocks`, serializes it by reference, and moves it into a lazy `Present(Shared)` update.
- `FlagsOnlyChanged` borrows `&SharedLocks` for serialization, marks the transaction as having a shared-lock lifecycle, and emits no `lock_update`.

The implementation may express `NewWrapper` and `ExistingHolderStateChanged` as an internal enum passed to one owned `put_shared_locks` method. `FlagsOnlyChanged` uses a separate borrowed method. It must not retain the current `is_new: bool`, because the boolean does not make the ownership and notification differences explicit.

The shrink-only path is `FlagsOnlyChanged`. `SHRINK_ONLY` changes wrapper admission behavior but does not change the holder set represented by `LockInfo`, and current waiter and pending-upgrader decisions do not inspect the flag. The path can therefore serialize by reference and then consume the same `SharedLocks` to construct `KeyIsLocked` for `NonHolderExclusive`, without an `O(H)` clone. It must still mark the shared-lock lifecycle so existing response-policy and routing behavior remains unchanged. If a future detector needs wrapper flags, that work requires an explicit notification semantic instead of treating a flags-only write as a holder-state update.

`MvccTxn::put_pessimistic_lock_with_shared_lifecycle` follows the same ownership pattern. It converts the `PessimisticLock` into `Lock` once, serializes the lock, and then moves it into `LockStateSnapshot::Exclusive`; it no longer clones the lock to create `LockInfo` eagerly.

When materialization is required, `SharedLocks::into_lock_info` consumes `txn_info_segments` with `into_values()`. It parses `Either::Left` values and moves `Either::Right(Lock)` values directly instead of cloning them. This keeps the unavoidable successful-write conversion to one holder traversal.

Every state update is recorded through a private `MvccTxn::record_lock_state_update` helper. If the last recorded update has the same key, the helper replaces it in `O(1)` and immediately drops the intermediate snapshot. Resolve-lock commonly mutates several holders from one wrapper consecutively, so this adjacent-key fast path prevents those intermediate holder collections from accumulating during command preparation. It is only a memory and CPU optimization: non-adjacent sequences such as `A1, B1, A2` remain possible, and scheduler normalization is still the correctness boundary.

Present-state producers call the private helper from semantic methods defined in `storage::mvcc::txn`. Online shared-wrapper deletion also needs to record a `Deleted` state, but its current producers are sibling modules that must not receive access to the generic helper or the underlying `lock_updates` vector. `MvccTxn` therefore provides one narrow semantic API:

```rust
pub(in crate::storage) fn delete_shared_lock_wrapper(
    &mut self,
    key: Key,
    commit_ts: TimeStamp,
) -> Option<ReleasedLock>
```

One invocation marks the shared-lock lifecycle, records the final `Deleted` post-state through `record_lock_state_update`, appends `Modify::Delete(CF_LOCK, key)`, and returns the matching pessimistic `ReleasedLock`. The method performs the same key clones as the current explicit sequence and adds no work proportional to the holder count; it does not add a holder traversal or snapshot allocation. `MvccTxn::lock_updates` and `record_lock_state_update` remain private, while the existing consuming `take_lock_updates` accessor remains the scheduler boundary.

Only online paths that have already identified and emptied a shared wrapper use `delete_shared_lock_wrapper`: commit, shared-lock rollback from check-txn-status, and pessimistic rollback. Ordinary lock deletion, native BR restore, 1PC, txn-file processing, and other generic unlock paths continue to use `unlock_key` without emitting a shared-lock state update. The semantic method does not prove that the prior value was a shared wrapper, force the caller to consume the returned release hint, or prevent future code from incorrectly using `unlock_key`; it only keeps the four required effects together at the intended call sites.

## Final-state normalization and early filtering

The scheduler normalizes and filters `lock_updates` after all waiter insertions caused by the current command and before `on_release_locks`. At that point, the scheduler still owns all latches for the command's keys.

`LockWaitQueues` provides `retain_final_updates_for_waiting_keys(&mut Vec<LockStateUpdate>)`; the scheduler does not access `queue_map` directly. The API applies these rules in this order:

- If `lock_updates` is empty, return immediately.
- If the global `entries_count` is zero, replace the vector with `Vec::new()` so its elements and backing allocation are released before the asynchronous write.
- If the vector contains one update, perform one same-key membership lookup and either retain the update in place or replace the vector with `Vec::new()`.
- Otherwise, inspect the vector from back to front, mark only the last occurrence of each key, and read `queue_map` membership exactly once for that final occurrence. Retain the occurrence only when the queue contains the key.
- Restore the retained final occurrences to the relative order of their positions in the original vector. Ordering between different keys is preserved; intermediate occurrences of the same key are discarded.
- If no update remains, replace the vector with `Vec::new()` rather than leaving capacity allocated across the asynchronous write.
- If any update was discarded, rebuild the vector with capacity based on the retained count instead of carrying the original batch allocation across the asynchronous write. If every update is retained, keep the original vector to avoid an unnecessary allocation and move.

The normalization and membership pass can share one reverse traversal, but the semantic order is important: membership is evaluated only for the final post-state of each distinct key. The implementation must not first filter every occurrence independently and then coalesce the retained vector. Queue interest can disappear during filtering. In a sequence such as `Present(A-old), Deleted(A)`, an earlier occurrence could observe a waiter while the final occurrence observes no waiter; retaining only the earlier occurrence would publish an intermediate state that is not durable.

The reverse traversal can borrow keys into a temporary set, store a keep bit per original vector position, and then move retained updates into a compact vector. This avoids cloning keys solely for deduplication. The temporary set and keep bits do not cross the asynchronous write.

The per-key decision intentionally does not distinguish an upgrader from an ordinary waiter. A `KeyLockWaitState` exists in `queue_map` exactly while its queue contains at least one active entry, and `pending_upgrader` is metadata for one of those entries. Therefore, `queue_map.contains_key(key)` covers both current upgrade handling and future ordinary-waiter deadlock detection.

The global empty check is an atomic `O(1)` fast path. A per-key `DashMap` lookup is expected `O(1)`, with hashing proportional to the encoded key length; it is independent of the number of waiters and shared-lock holders. A single-update command does not allocate a deduplication structure. When a waiter exists only on an unrelated key, each distinct update key pays one lookup but does not materialize holder metadata.

The API documentation must state that the caller holds every affected scheduler latch. More precisely, each update key's hash, computed by the same `Lock::hash` function used by the latch manager, must appear in `TaskContext::lock.required_hashes`, and those latches must remain held through `WriteEvent::Finished` handling. The scheduler performs a debug/test assertion over all update keys immediately before normalization. A hash collision is safe because the latch manager uses the same hash as its mutual-exclusion identity.

`TxnFileCommand::gen_lock` deliberately has no per-key `required_hashes`, so a txn-file command must not return any `lock_updates`. `TxnFileCommand::process_write` enforces this in release builds with an internal error in addition to a debug assertion. The restriction can be removed only after txn-file processing establishes an equivalent per-key latch guarantee; its txn-file latch is not a substitute for raw-key latch coverage.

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

All production paths that insert or reinsert a `LockWaitEntry` for a key run through the scheduler while holding that key's latch. These paths include initial waiting, waiting again after a resumed command, reinsertion after a determined write failure, and a resumable entry returned by delayed wakeup. Timeout, cancellation, deadlock cleanup, and wakeup paths can remove or transfer entries without the latch, but they do not create a new same-key waiter. The latch-coverage assertion and the txn-file prohibition make this claim executable for every routed update instead of relying only on call-site convention.

Consequently, after filtering and until latch release, active queue membership for an affected key can only remain present or disappear; it cannot transition from absent to present. A request that reaches the key after latch release reads the durable post-write state itself and does not depend on the discarded update.

An entry that `on_release_locks` has popped and transferred into scheduler task state is no longer active queue interest for materializing `current_lock`. Its retry remains protected by the same-key latch and reads storage after the write outcome. The early filter still runs before release processing to keep the ordering rule simple and to avoid making correctness depend on temporary queue removal during release handling.

## Applying an update after the write

Only `WriteEvent::Finished` resolves a lazy update. `Proposed` and `Committed` events can return an early client response, but they do not materialize or publish the staged lock state.

The outcome handling is as follows:

| Engine outcome | Lazy update behavior |
| --- | --- |
| `Finished(Ok(()))` | For each normalized final update, check same-key queue interest again. For a present state, materialize `LockInfo` outside the `DashMap` guard, reacquire the key state, install the current lock view, and run the existing pending-upgrader decision. For a deletion, run the existing shared-lock-lost decision without materialization. |
| Determined `Finished(Err(_))` | Drop the lazy post-state. The old durable state and the wait queue's old view remain authoritative. |
| Undetermined `Finished(Err(_))` | Read only the update key and retry an affected pending upgrader. Do not materialize or install the staged post-state because either the old or new value may be durable. |
| `Proposed` or `Committed` | Keep the lazy state owned by the write future and take no waiter action. |
| Stream closes without `Finished` | Drop the unapplied lazy state, but keep the task context and latches in place, preserving the current conservative unknown-outcome behavior. |

The second interest check on successful completion avoids materialization when the last waiter was canceled or timed out while the write was in flight. `LockInfo` construction must happen outside a `DashMap` guard because a large shared holder set can make it expensive. After construction, `get_mut` performs the final existence check and update. A concurrent removal during materialization can make the conversion unnecessary, but it cannot cause stale state to be installed, and a new same-key queue cannot appear while the scheduler latch is held.

Normalization must occur before any update reaches `apply_lock_state_updates`. That consumer performs irreversible side effects, including retry and `SharedLockLost` callbacks for a pending upgrader. Applying two same-key states sequentially could complete a callback from an intermediate state, and a later final update could not undo it. The consumer can therefore rely on the invariant that it receives at most one final post-state per key.

For an ordinary waiter, successful application refreshes `KeyLockWaitState::current_lock` exactly as it does today. The future full deadlock detector can extend the same successful-update consumer to reconcile waiter edges from the materialized holder set. The early filter requires no change for that extension because it already retains updates for every active same-key waiter.

## Memory and CPU behavior

For an existing wrapper with no active waiter anywhere, command preparation performs the existing `CF_LOCK` serialization, one key clone, and a vector update. The global-empty fast path then drops the moved internal state and releases the update vector before the engine write. It does not clone `SharedLocks`, parse every holder for notification, allocate nested protobuf messages, construct a deduplication set, or retain a holder snapshot across the asynchronous write.

Moving `SharedLocks` into the lazy update does not create a second holder collection. The action already owns that value and would otherwise drop it after `put_shared_locks`; this design only transfers its lifetime until the scheduler's early filter. Dropping the moved collection still destroys its holders, but that destruction is not an additional holder traversal introduced by the design.

If an ordinary waiter or upgrader exists on the same key, the scheduler retains only the key's final internal snapshot through the engine write and materializes it after success. This retains the work needed for correct waiter state, but it avoids the eager clone and defers protobuf allocation until the result is usable. A waiter on another key adds only one hash lookup per distinct affected key.

For `N` same-key wrapper transitions within one command, sequential eager materialization can process and retain every intermediate holder set. In holder-removal paths this can approach the sum of all intermediate set sizes and, when `N` scales with the holder count, `O(H^2)` notification work. Producer-side adjacent replacement drops the common consecutive intermediates during command preparation. Scheduler normalization handles non-adjacent duplicates and reduces cross-write retained state and successful materialization to the final holder set, `O(H_final)`.

When a large multi-key vector retains only a few final updates, the filtering pass rebuilds it according to the retained count. Dropped snapshots, the original backing allocation, the temporary deduplication set, and keep bits are all released before the asynchronous write. The implementation does not use `shrink_to_fit` or a benchmark-tuned threshold.

The design does not introduce new counters or instrumentation in the hot path. Performance benchmarks are deferred for this iteration; structural behavior and targeted correctness tests are the acceptance gates.

## Error handling

Valid raw-key decoding and fully parsable encoded holder segments are persisted-storage invariants, but lazy materialization changes when those invariants are checked. `SharedLocks::parse` validates enough of each segment to recover its timestamp; it does not prove that a later full `Lock::parse` will succeed. The current eager path performs raw-key conversion and full holder parsing before issuing the write, while the lazy path skips them when no waiter exists and can discover malformed state only after `Finished(Ok)` when a same-key waiter exists.

This design accepts that failure-timing change to avoid restoring an `O(H)` validation traversal to the no-waiter hot path. Materialization remains fail-fast for malformed stored state, includes the affected key in its diagnostic context, constructs the complete `LockInfo` before changing that update's same-key waiter state, and never skips a malformed holder or publishes a partial holder list. This is an invariant-violation path rather than a recoverable write error. If the project later requires online recovery from malformed shared-lock holders, that work needs a separate corruption-handling design covering durable state repair, waiter completion, and latch release.

An update discarded by the early filter is not replayed. This is safe only under the latch invariant above, so the filtering API must not be called from an arbitrary asynchronous context or after releasing the command's latches.

## Verification

Targeted tests must establish behavior without relying on a performance benchmark. Test names must describe the behavior and expectation.

### MVCC producer tests

Producer tests verify the following properties:

- A newly created shared wrapper emits only the existing `new_locks` notification.
- An existing shared wrapper emits a `Shared` internal snapshot and no eager `LockInfo`.
- A sole-holder shared-to-exclusive conversion emits an `Exclusive` internal snapshot.
- Deleting an online shared wrapper through the semantic API marks the shared-lock lifecycle, records a key-only final `Deleted` update, appends exactly one matching `CF_LOCK` delete, and returns a pessimistic `ReleasedLock` with the same key, transaction start timestamp, and supplied commit timestamp.
- A shrink-only flags write emits no state update, retains shared-lock lifecycle routing, produces identical durable bytes, and lets `NonHolderExclusive` consume the same un-cloned wrapper for its client error.
- Consecutive updates to the same key replace the previous recorded update, while non-adjacent duplicate keys remain for scheduler normalization.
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
- `Deleted -> Present` and `Present -> Deleted` for one key publish only the final post-state and make the pending-upgrader decision only once.
- Non-adjacent `A1, B1, A2` keeps only `A2` for key A, preserves the final-occurrence order relative to B, and performs one membership lookup for A.
- A large vector with few retained updates does not carry the original backing allocation across the asynchronous write.

### Scheduler and outcome tests

Scheduler tests verify the following properties:

- A waiter enqueued by the current command is visible to filtering.
- Every update key hash is covered by `TaskContext::lock.required_hashes`, and normalization occurs while those latches are held and before released-lock processing.
- A txn-file command that lacks per-key latches cannot return lock-state updates; the release-build check returns an internal error rather than silently routing them.
- A waiter cannot complete same-key enqueue between filtering and `Finished`/latch release.
- A successful write refreshes `current_lock` for a remaining ordinary waiter.
- A successful shared-wrapper update preserves the existing pending-upgrader retry, wait, and shared-lock-lost decisions.
- Removing the last waiter during materialization prevents stale state installation and callbacks.
- A determined failure does not publish the staged post-state.
- An undetermined failure retries the pending upgrader by key without materializing the post-state.
- `Proposed` and `Committed` do not apply or materialize an update.
- A stream that closes without `Finished` preserves the task context and latches.
- A prewrite batch skipped because another key is locked returns no `lock_updates`, preserving the existing regression test.
- A malformed encoded holder is ignored by the no-waiter routing path and triggers the documented fail-fast invariant violation, before any waiter mutation, when successful materialization is required.

The filter-to-`Finished` latch-window test and other failpoint-dependent scheduler cases belong in `tests/cloud_engine_failpoints/`. Ordinary deterministic producer and queue-routing cases remain unit tests near their implementations. Performance benchmarks remain deferred by scope; the tests verify the structural absence of eager protobuf materialization, holder clones, intermediate same-key snapshots, and oversized retained update vectors.

## Alternatives considered

Four approaches were considered before choosing this design.

### Compact full-holder snapshot

A compact snapshot could store only the key and holder timestamps. It would reduce retained memory compared with nested protobufs, but it would still traverse every holder eagerly and would not contain enough lock metadata for future ordinary-waiter detector refresh or diagnostics without another read. It does not meet the primary CPU goal.

### Semantic holder delta

A semantic update such as `HolderAdded`, `HolderRemoved`, or `WrapperDeleted` can make routing and pending-upgrader decisions constant-time and is the strongest long-term model. Complete deadlock detection would also need precise detector-edge reconciliation and robust ordering or deduplication semantics across all mutation paths. That is a larger protocol change and is deferred until the detector requirements are finalized.

### Upgrader-only filtering

Filtering only when `pending_upgrader` exists minimizes current work but discards information required by ordinary waiters. It would force another event redesign when complete shared-lock deadlock detection is added, so it is not compatible with the stated roadmap.

### Sequential duplicate delivery or a producer-only assertion

Delivering repeated same-key updates in generation order appears simple, but the waiter consumer performs irreversible retry and shared-lock-lost callbacks. An intermediate update can therefore complete a pending upgrader differently from the final durable state. Asserting that producers emit at most one update per key is also insufficient because resolve-lock can process several holders from one shared wrapper in one `MvccTxn`, and its pending-lock reads deliberately observe the latest same-key modify. Scheduler final-state normalization is required. The adjacent producer replacement remains an optional fast path within that correctness boundary.

## Rollout constraints

The implementation must preserve current behavior for newly created wrappers, wrapper deletion, shrink-only client errors, shared-lock lifecycle routing, write-result handling, and waiter wakeup ordering. It must not widen public APIs unnecessarily or add cross-component protocol fields. The focused Rust tests, `make format`, and `make clippy` are required before implementation completion; the Criterion benchmark remains optional follow-up work and is not an acceptance gate for this iteration.

## Next steps

After this revised design is approved, create an implementation plan that splits explicit write semantics and ownership conversion, semantic shared-wrapper deletion, producer adjacent replacement, scheduler final-state normalization and latch enforcement, successful-write materialization, and targeted tests into reviewable steps. Complete shared-lock deadlock detection, semantic holder deltas, recoverable malformed-holder handling, and performance benchmarking require separate work.
