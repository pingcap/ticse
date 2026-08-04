# Outcome-aware shared lock state updates

Status: Draft for review

Date: 2026-08-04

This design makes mutations of an existing shared lock wrapper visible through
`lock_updates` only after the storage engine reports a successful write. A
determined write failure discards the staged update. An undetermined write
result also discards the untrusted state, but it returns any affected pending
upgrader with `PessimisticRetry` so that the client can re-read durable state
after the writer releases the same-key latch.

The change is deliberately narrow. Existing early wakeups from
`released_locks` and existing handling of `new_acquired_locks` keep their
current behavior. The implementation adds no read-back, rollback journal, or
versioned in-memory state.

## Context and problem

`MvccTxn` produces `LockStateUpdate` values for mutations to an existing
shared lock wrapper. The scheduler currently applies these updates before it
submits the corresponding write to the engine. The relevant code is in
[`scheduler.rs`](../../../src/storage/txn/scheduler.rs) and
[`lock_waiting_queue.rs`](../../../src/storage/lock_manager/lock_waiting_queue.rs).

Applying a `LockStateUpdate` is more than an advisory wakeup. A `Present`
update can replace `current_lock`, refresh waiter metadata, clear a pending
upgrader, and return that upgrader with `PessimisticRetry`. A `Deleted` update
can clear a pending upgrader and return `PessimisticLockNotFound`. These side
effects cannot be reconstructed or rolled back reliably if the engine later
reports that the write failed.

The same-key latch prevents a retried request from executing before the writer
finishes. It does not make an uncommitted `current_lock` value true, restore a
consumed callback, or recover a pending-upgrader token. Therefore, applying
the full update before the write result is a real correctness issue.

The original review report slightly overstates one detail. Updating waiter
metadata does not necessarily rebuild all deadlock-detector edges immediately.
That does not remove the bug: replacing the local holder view can still cause
later refresh or cleanup to use state that was never persisted.

## Goals

The design protects the relationship between persisted lock state and the
lock waiting queue while preserving the current hot-path structure.

- Apply a shared wrapper mutation to `current_lock` only when its write result
  is known to be successful.
- Never return `PessimisticLockNotFound` based on an undetermined write result.
- Let a pending upgrader escape an indeterminate wait without guessing which
  lock state reached storage.
- Preserve the same-key latch as the ordering boundary between the writer and
  a retried upgrader.
- Keep changes localized to `MvccTxn`, the transaction scheduler, the lock
  waiting queue, and targeted tests.
- Add comments that state the durability and ordering invariants at every
  non-obvious handoff.

## Non-goals

This fix does not redesign the generic pessimistic-lock wakeup protocol.

- Do not delay ordinary `released_locks` wakeups until write completion.
- Do not change the existing outcome handling of `new_acquired_locks`.
- Do not read lock state back from the engine after an undetermined result.
- Do not add a rollback journal, state version, or compensating transaction for
  the in-memory queue.
- Do not add a new public metric or log raw keys.
- Do not release a latch when the engine event stream closes without a
  `WriteEvent::Finished` event.

## Why ordinary release wakeups remain early

`released_locks` and `lock_updates` have different contracts even though both
can affect blocked transactions.

An ordinary release wakeup is a retry hint. A legacy waiter receives
`PessimisticRetry`; a resumable waiter is retained by the scheduler so it can
be put back when a determined write failure occurs. In both cases, the same-key
latch prevents the waiter from acquiring the lock until the writer finishes,
and the next attempt re-reads lock state.

The legacy callback itself is not recoverable, so the current implementation
does not provide complete rollback for every `released_locks` side effect.
That remains safe because the callback makes no durable-state assertion. A
spurious retry after a failed release observes the old lock and waits again.

A lock state update has a stronger meaning. It can install a new holder set
and make a targeted, potentially transaction-fatal decision. In particular,
`PessimisticLockNotFound` claims that the upgrader's shared wrapper no longer
exists. Such a claim cannot be made before the corresponding deletion is known
to have succeeded.

The scheduler must retain comments beside the early release path explaining
this distinction. Future changes must not infer that both notification types
are interchangeable merely because both are produced by one `WriteResult`.

## Event production in `MvccTxn`

The two notification channels must be mutually exclusive for a newly created
shared wrapper. The implementation belongs in
[`txn.rs`](../../../src/storage/mvcc/txn.rs).

`put_shared_locks` should construct one `LockInfo` and route it according to
whether the wrapper is new:

```rust
let lock_info = shared_locks
    .clone()
    .into_lock_info(key.to_raw().unwrap());
if is_new {
    self.new_locks.push(lock_info);
} else {
    self.lock_updates
        .push(LockStateUpdate::Present(lock_info));
}
```

This routing has the following meanings:

- `is_new == true` means no previous shared wrapper is being mutated. The
  existing `new_locks` notification is sufficient.
- `is_new == false` means an existing wrapper's holder set changed. A
  `LockStateUpdate::Present` is required and must be outcome-aware.
- Converting an existing shared wrapper into an ordinary pessimistic lock also
  produces `LockStateUpdate::Present` with the resulting non-shared lock.
- Deleting an existing shared wrapper produces `LockStateUpdate::Deleted`.

A new shared wrapper currently appears in both `new_locks` and `lock_updates`.
That overlap is unnecessary and makes the two scheduler contracts conflict.
Removing the duplicate update is part of this fix.

The behavior of `new_acquired_locks` itself remains unchanged. It is an
existing generic acquisition notification, and a new wrapper cannot satisfy a
pending upgrade of an existing holder because no prior wrapper contained that
holder. Redefining that broader contract would increase the scope and risk of
this fix without being necessary for the targeted pending-upgrader guarantee.

The code must include a concise comment at this branch explaining that new
wrapper creation and existing-wrapper mutation intentionally use different,
non-overlapping notification channels.

## Carrying updates through the write lifecycle

The scheduler must stop applying `lock_updates` immediately after command
processing. Instead, the produced vector travels with the local write future
until the scheduler reaches an explicit completion boundary.

The vector does not need to be cloned or stored in `TaskContext`. The
`process_write` future already owns it and can move it into each call to
`on_write_finished`:

- The empty-write path passes it with the synthetic `Ok(())` result.
- The in-memory pessimistic-lock path passes it with its synthetic `Ok(())`
  result.
- `WriteEvent::Finished(result)` passes it with the engine result.

The in-memory fast path is normally excluded for commands marked with
`shared_lock_lifecycle`. Passing the vector there still keeps the API total and
prevents a future fast-path eligibility change from silently dropping updates.

A failure before `async_write` submission, such as deadline expiry during flow
control, drops the locally owned vector. The engine did not receive the write,
so no queue update or pending-upgrader retry is needed.

If the engine event stream closes without `WriteEvent::Finished`, the scheduler
retains its current conservative behavior: it neither finalizes updates nor
releases the latch. There is no trustworthy completion boundary on which to
base either an update or a retry.

The stream-close comment must explicitly mention both consequences. This is
important because a future change that frees the vector is harmless, while a
change that releases the latch without resolving the write outcome is not.

## Finalizing by write outcome

The scheduler should replace the pre-write helper with an outcome-aware helper
whose name makes the completion boundary explicit:

```rust
fn on_lock_state_updates_finished(
    &self,
    lock_updates: Vec<LockStateUpdate>,
    write_result: &EngineResult<()>,
)
```

The helper has exactly three behaviors:

- `Ok(())`: call `apply_lock_state_updates(lock_updates)`.
- `Err` classified by `is_undetermined_error`: do not apply the staged state;
  call `retry_pending_upgraders(lock_updates)` instead.
- Any other `Err`: drop the staged updates without changing the waiting queue.

A determined error is authoritative that the proposed state should not be
installed. An undetermined error means the write may or may not have applied,
so neither the old nor the staged holder set can be asserted from the callback
alone. Retrying only the affected pending upgrader defers that decision to a
fresh read.

The helper must be called from `on_write_finished` after the task context is
dequeued but before the writer callback, `new_acquired_locks` handling, and
latch release. At that point the `TaskContext` has left the scheduler map, but
its local `tctx.lock` still owns the key latch.

The call must not be nested under `if let Some(cb) = tctx.cb`. Pipelined and
async-apply commands can consume the writer callback at `Proposed` or
`Committed`, but lock state still must be finalized at `Finished`.

`WriteEvent::Proposed` and `WriteEvent::Committed` never apply lock updates.
They are response-policy milestones, not durable-state completion results. A
pipelined response can therefore reach the client before finalization, while
the latch remains held until `Finished`.

The code around `on_write_finished` must explain that local dequeue does not
release the latch and that outcome handling deliberately occurs before any
callback or latch release.

## Retrying after an undetermined result

The lock waiting queue needs a narrow API for uncertainty handling:

```rust
pub fn retry_pending_upgraders(&self, updates: Vec<LockStateUpdate>)
```

The API uses each update only to identify an affected key:

- `Present(lock_info)` derives the key from `lock_info.key`.
- `Deleted(key)` uses the contained key.

For each key, the implementation takes the current pending upgrader, if any,
while holding the corresponding `DashMap` guard. It records the key and token,
releases all map guards, then calls `remove_by_token(key, token)`. If removal
returns an entry, the existing pending-upgrader completion helper returns it
with `PessimisticRetry`.

This API must never:

- replace `current_lock`;
- call `update_wait_for`;
- inspect the staged holder set;
- infer that a shared wrapper was deleted; or
- return `PessimisticLockNotFound`.

The key-and-token removal is essential. A start timestamp is not enough to
identify one queue entry, and a stale completion must not remove a newly
installed request for the same transaction. A token miss is an expected no-op:
an earlier `released_locks` wakeup, cancellation, timeout, or queue recreation
may already have consumed the old entry.

Duplicate updates for one key are safe. The first iteration takes the pending
upgrader; later iterations find none, so at most one callback is produced.

No external callback may execute while a `DashMap` guard is held. Separating
collection from `remove_by_token` and completion preserves that locking rule.

The public API needs a doc comment explaining why it does not apply the staged
state, why token misses are expected, and why retry is safe under the writer's
same-key latch.

## Callback and latch ordering

The correctness argument relies on a specific event order for each write task.

```text
command holds key latch
        |
        v
produce durable writes and staged notifications
        |
        +--> released_locks may issue an early retry hint
        |
        v
submit write and wait for WriteEvent::Finished
        |
        v
dequeue TaskContext, while local tctx.lock still holds the latch
        |
        v
finalize lock_updates from the write outcome
        |
        v
run writer callback and existing new_acquired_locks handling
        |
        v
release or transfer latches
        |
        v
retried upgrader re-reads durable lock state
```

For `Finished(Ok)`, a `Present` update can safely refresh `current_lock` and
decide whether the pending upgrader is now the sole holder. A `Deleted` update
can safely return `PessimisticLockNotFound`.

For `Finished(Err(Determined))`, no new durable state exists. Dropping the
update preserves the queue's prior view. If an early ordinary release already
returned the pending upgrader with `PessimisticRetry`, that request re-reads the
old lock and waits again.

For `Finished(Err(Undetermined))`, storage may contain either state. Returning
`PessimisticRetry` while the latch is still held is safe because the retry
cannot inspect the key until the writer releases the latch. Its subsequent
MVCC read establishes the actual state.

If a full-wrapper deletion also emits an ordinary release, that release can
consume the pending upgrader before outcome finalization. On success, the
retried request observes that the wrapper is absent and returns the accurate
not-found result. On a determined failure, it observes the old wrapper and
waits again. On an undetermined result, the uncertainty handler sees a token
miss and does not issue a second callback.

## Outcome matrix

The implementation and tests should follow this matrix.

`Finished(Ok)`:

- Apply `Present` or `Deleted` to the waiting queue.
- Refresh normal waiter metadata as the existing apply path does.
- Return a ready pending upgrader with `PessimisticRetry`.
- Return a pending upgrader with `PessimisticLockNotFound` only for a confirmed
  deletion or confirmed state proving its shared lock is gone.

`Finished(Err(Determined))`:

- Do not install the staged `current_lock`.
- Do not refresh wait-for metadata from the staged state.
- Do not consume a pending upgrader because of `lock_updates`.
- Preserve existing `released_locks` compensation behavior.

`Finished(Err(Undetermined))`:

- Do not install the staged `current_lock`.
- Do not refresh wait-for metadata from the staged state.
- Remove each affected pending upgrader by key and token.
- Return only `PessimisticRetry`.
- Treat an absent or replaced token as an expected no-op.

No `Finished` event:

- Do not apply a staged update.
- Do not retry a pending upgrader from this write.
- Do not release the task's latch.

## Special paths and failure boundaries

Several scheduler paths need explicit treatment so that the invariant does not
depend on today's command mix.

### Empty writes

An empty `WriteData` reaches `on_write_finished` with `Ok(())`. Applying any
carried update is consistent with that explicit successful completion. The
code should not add a panic asserting that the vector is empty, even though
normal commands are expected to couple an update with a lock-CF mutation.

### In-memory pessimistic locks

Commands with `shared_lock_lifecycle` currently bypass the in-memory fast path.
The path should still pass `lock_updates` to the common successful finalizer so
that this safety property survives later eligibility changes.

### Pipelined and async-apply responses

The client callback may already have run before `Finished`. Outcome handling
therefore must be independent of callback ownership. The key latch, not the
presence of `tctx.cb`, is the ordering mechanism.

### Callback panics

This design does not add compensation for a user callback that panics. Outcome
finalization runs before the writer callback, which avoids letting such a panic
skip the queue update, but panic containment remains governed by the existing
scheduler contract.

### Multi-key writes

One `WriteEvent::Finished` result applies to the whole `WriteData`. The vector
is finalized as a unit according to that result. No per-key outcome is inferred.

## Alternatives considered

The selected design favors a small, explicit completion rule over speculative
state management.

### Apply only on success and do nothing on all errors

This is safe for staged metadata but can leave a pending upgrader waiting after
an undetermined write actually removed a holder or deleted the wrapper. It may
wait until timeout without another state-change notification. Returning a retry
on the affected key gives the request a bounded way to rediscover reality.

### Apply the staged update on an undetermined result

This is incorrect because either the old or new state may be durable. Applying
`Deleted` can create a false `PessimisticLockNotFound`; applying `Present` can
install nonexistent holders or remove holders that still exist.

### Read durable state after an undetermined result

A read-back could derive an exact answer, but it introduces another async
operation into completion handling and must define snapshot, leadership,
region-error, and retry semantics. The rare error path does not justify this
complexity when `PessimisticRetry` already forces an ordered MVCC re-read.

### Roll back or version in-memory state

A compensation journal would need to restore `current_lock`, waiter metadata,
pending-upgrader ownership, and callbacks that might already have escaped. It
is substantially more complex than delaying the authoritative update and still
cannot reliably retract an external callback.

### Delay ordinary release wakeups too

This would widen the behavioral and latency impact. Ordinary wakeups are retry
hints whose execution is serialized by the latch; they do not install an
authoritative holder set or directly claim that an upgrader's transaction has
lost its lock. They remain outside this change.

### Change `new_acquired_locks` outcome handling

The generic new-lock notification predates this feature and does not drive the
pending-upgrader completion added for shared wrapper mutation. Separating new
wrapper creation from `lock_updates` removes the accidental overlap. Changing
the broader notification contract should be evaluated separately if evidence
shows an independent issue.

## Testing strategy

Tests cover event production, queue behavior, scheduler ordering, and real
engine failure results. Global failpoints belong in
[`tests/cloud_engine_failpoints`](../../../tests/cloud_engine_failpoints/), as
required by the repository guidelines.

### `MvccTxn` unit tests

The transaction tests establish the mutually exclusive notification contract.

- `test_new_shared_wrapper_uses_only_new_lock_notification` verifies that a
  new wrapper produces one `new_locks` entry and no `lock_updates` entry.
- `test_existing_shared_wrapper_uses_only_lock_state_update` verifies that an
  existing wrapper produces no `new_locks` entry and one `Present` update.
- Existing conversion and deletion tests continue to verify non-shared
  `Present` and `Deleted` events.

### Lock waiting queue unit tests

Queue tests exercise uncertainty without relying on Raft timing.

- `test_undetermined_lock_update_retries_without_installing_staged_state`
  starts with durable-view holders `{U, H}`, stages `{U}`, and installs pending
  upgrader `U`. The result must be `PessimisticRetry`; `current_lock` must
  remain `{U, H}`; no not-found result or wait-for refresh may occur.
- A staged `Deleted` update returns `PessimisticRetry`, never
  `PessimisticLockNotFound`, and does not delete `current_lock`.
- If an early release already removed the pending upgrader, uncertainty
  handling is a no-op and does not call the callback twice.
- Duplicate updates for one key produce at most one callback.
- Existing successful directed-retry and confirmed-deletion tests remain and
  continue to validate `apply_lock_state_updates`.

The mock lock manager should assert that the uncertainty path does not produce
`UpdateWaitForEvent` values.

### Determined-failure failpoint test

Add
`test_shared_lock_upgrade_waits_for_partial_shrink_write_success` to
[`test_transaction.rs`](../../../tests/cloud_engine_failpoints/cases/test_transaction.rs).
The test should disable pipelined pessimistic locking and use shared holders
`U` and `H`, each with a valid normal primary lock.

The first exclusive request by `U` establishes the shrink-only retry state. A
second request by `U` runs in the background and becomes the pending upgrader.
The test should poll `GetLockWaitInfo` until that entry exists rather than rely
only on a sleep.

With `raftkv_early_error_report` enabled through an RAII `FailpointGuard`, send
one raw `PessimisticRollbackRequest` for `H`. A raw request avoids transparent
client retry. Assert that it returns the expected determined region error, the
durable holder set remains `{U, H}`, the pending request has not completed, and
the wait entry still exists.

After removing the failpoint, repeat the rollback successfully. The durable
holder set becomes `{U}`, the background upgrade returns
`PessimisticRetry`, and the wait entry disappears.

### Undetermined-result failpoint test

Add `test_undetermined_holder_removal_retries_pending_upgrader` in the same
failpoint suite. Begin with shared holders `{U, H}` and a pending upgrader for
`U`.

Enable `applied_cb_return_undetermined_err` and send one raw rollback for `U`.
The engine applies the change but reports an undetermined result. Assert that
the durable wrapper now contains `{H}`, the writer receives the expected
undetermined region error, and the pending upgrader receives
`PessimisticRetry`, not `PessimisticLockNotFound`.

After the writer releases the latch, retry the upgrade for `U`. The fresh MVCC
read now returns the accurate `PessimisticLockNotFound` result.

A natural integration setup for `Deleted` with a still-pending upgrader is
difficult because ordinary release can consume the upgrader first. Direct unit
coverage for `Deleted`, combined with the real undetermined `Present` case that
removes `U` from the holder set, covers the same transaction-fatal branch.

Long integration tests should contain short comments before each major phase,
without ordered step numbers. All failpoints must use RAII guards, background
receivers must use bounded waits, and state transitions should be observed by
polling instead of timing assumptions.

## Verification

Implementation verification must be targeted and sequential because concurrent
Cargo commands contend on package-cache locks.

- Run the affected `MvccTxn` and lock-waiting-queue unit tests.
- Run the two new `cloud_engine_failpoints` cases with `testexport` and the
  required failpoint features.
- Run existing shared-lock upgrade regression tests, including the fast-path
  and first-retry case.
- Run `make format`.
- Run `make clippy` and treat every warning as a failure.
- Run `git diff --check` and inspect the final diff for unrelated changes.

## Observability and compatibility

The change does not require a public metric or protocol change. It may extend
the existing undetermined-error warning with a `lock_updates_count` field if
that materially helps diagnosis, but it must not log raw keys. Expected token
misses should not produce warning-level logs.

Successful writes preserve the intended targeted-wakeup behavior. Determined
failures stop exposing unpersisted existing-wrapper mutations from
`lock_updates`. Undetermined failures may add one `PessimisticRetry` in an
extreme path, which the client already understands and which the user has
accepted as the complexity-reducing tradeoff.

## Acceptance criteria

The implementation is complete when the following externally observable
properties hold.

- A failed partial holder shrink cannot make `current_lock` advertise the
  unpersisted holder set.
- A determined failure cannot consume a pending upgrader through
  `lock_updates`.
- An undetermined result cannot produce `PessimisticLockNotFound` from staged
  state.
- An affected pending upgrader receives at most one uncertainty retry and
  re-reads state only after the writer's latch is released.
- A successful partial shrink still performs the targeted retry.
- A successful full deletion still produces the accurate not-found outcome
  when the pending upgrader has not already been retried by ordinary release.
- New shared wrappers no longer appear in both `new_acquired_locks` and
  `lock_updates`.
- Existing `released_locks` and `new_acquired_locks` behavior is unchanged.
- Targeted tests, formatting, clippy, and diff checks pass.

## Implementation handoff

After this specification is approved, the next phase should produce a concrete
implementation plan with exact symbols, test placement, and verification
commands. Rust changes should not begin until that plan is reviewed.
