# Shared-lock upgrade deadlock-detection boundary

Status: Draft for final review

Date: August 5, 2026

This design prevents shared-lock upgrade from introducing stale deadlock edges
that outlive their waiter. It deliberately does not implement complete
cross-key deadlock detection for upgrade waiters. Instead, it preserves the
pre-upgrade behavior of ordinary waiters, keeps existing-wrapper state updates
private to the lock waiting queue, and makes upgrade waiters invisible to the
deadlock detector.

The result favors a small, explicit correctness boundary over best-effort
coverage. Ordinary shared-lock waiters retain the detector behavior that
existed before upgrade support. Upgrade waiters make progress through directed
retry, timeout, and cancellation.

## Context

The deadlock detector expands a shared-wrapper `LockInfo` into one wait-for
edge per holder. A waiter for a wrapper with holders `{A, B}` therefore
registers `W -> A` and `W -> B`.

Before shared-lock upgrade support, an existing wrapper could shrink, but the
shrink did not produce an `UpdateWaitForEvent`. The durable wrapper could move
from `{A, B}` to `{B}` while both the registered waiter and the detector kept
the original `{A, B}` snapshot. That behavior could retain a transient stale
edge while the waiter remained active, but waiter removal used the same old
snapshot and cleaned up both original edges.

Upgrade support introduced confirmed `LockStateUpdate` events so the lock
waiting queue can tell when a pending upgrader becomes the sole holder or loses
its shared lock. The current implementation also broadcasts the resulting
holder view to every waiter on the key. The waiter manager replaces its local
`wait_info`, but its CSE-specific update handler does not reconcile deadlock
edges. This creates a split state:

```text
durable wrapper       = {B}
Waiter.wait_info      = {B}
deadlock-detector     = {W -> A, W -> B}
```

When the waiter exits, cleanup uses `{B}` and misses `W -> A`. The stale edge
can then outlive the waiter until transaction cleanup or detector expiration.

An upgrade waiter introduces a second risk. The upgrader is itself one holder
of the shared wrapper. Generic shared-holder expansion can register a self edge
such as `U -> U` in addition to edges from `U` to the other holders.

The write-outcome rules for `LockStateUpdate` are defined separately in
[Outcome-aware shared lock state updates][outcome-design].
This design preserves those rules and changes only what a confirmed state
update can publish to registered waiters and the detector.

## Goals

This design restores a conservative correctness boundary without claiming
complete shared-lock deadlock support.

- Prevent the new `LockStateUpdate` channel from replacing a registered
  waiter's blocker snapshot without replacing its detector edges.
- Prevent an upgrade waiter from registering self or non-self deadlock edges.
- Preserve pre-upgrade deadlock detection for ordinary external waiters on a
  shared wrapper.
- Preserve timeout, cancellation, diagnostics, and directed completion for an
  upgrade waiter.
- Preserve the existing outcome-aware ordering of confirmed, determined,
  undetermined, and unfinished writes.
- Keep the implementation local to waiter registration, lock-state event
  publication, and targeted tests.
- Remove the per-waiter allocation and cloning cost currently caused by every
  confirmed shared-wrapper mutation.

## Non-goals

This change does not close every stale-edge window that existed before upgrade
support.

- Do not implement cross-key deadlock detection for an upgrade waiter.
- Do not reconcile a registered ordinary waiter's detector graph after each
  shared-holder shrink.
- Do not make `GetLockWaitInfo` reflect every partial shared-holder shrink.
- Do not redesign the generic `new_acquired_locks` waiter-refresh protocol.
- Do not change deadlock-detector graph algorithms, RPCs, or protobufs.
- Do not add a read-back, detector generation, graph transaction, or
  compensating cleanup journal.
- Do not change shared-wrapper encoding or any persisted format.
- Do not add public metrics or warning logs for expected token races.

## Compatibility baseline

The compatibility target is the behavior before shared-lock upgrade, not an
idealized complete detector.

For an ordinary external waiter `W` on shared holders `{A, B}`, the baseline
is:

```text
enqueue:
    Waiter.wait_info = {A, B}
    detector edges   = {W -> A, W -> B}

A shrinks out:
    durable wrapper  = {B}
    Waiter.wait_info = {A, B}
    detector edges   = {W -> A, W -> B}

W exits:
    cleanup uses {A, B}
    both original edges are removed
```

This baseline accepts temporarily stale diagnostics and detector edges. It
does not accept an edge that survives waiter cleanup because the waiter and
detector used different holder snapshots.

There is no pre-upgrade equivalent for a pending upgrader. This design gives
that new role a detector-inert policy. It therefore adds upgrade progress
without expanding the old graph-consistency obligation.

| Waiter | Initial detection | Shrink refresh | Exit cleanup |
| --- | --- | --- | --- |
| Ordinary | Unchanged | Generic path | Unchanged |
| Shared external | Per-holder edges | None | Original snapshot |
| Pending upgrader | None | Queue state only | Not scheduled |

## Selected design

The implementation separates authoritative queue state from a registered
waiter's detector snapshot.

### Confirmed queue state

`LockWaitQueues.current_lock` remains the latest confirmed state known to the
lock waiting queue. A successful `LockStateUpdate::Present` can replace it so
the queue can decide whether a pending upgrader is still blocked, is now the
sole holder, or has lost its shared lock.

A confirmed state update can perform only these side effects:

- Replace `current_lock` for a `Present` event.
- Inspect, retain, or take `pending_upgrader`.
- Remove a taken pending upgrader by key and token.
- Return `PessimisticRetry` when the upgrader becomes the sole holder.
- Return `PessimisticLockNotFound` when confirmed state proves that the
  upgrader lost its shared lock.

A confirmed state update must not perform these side effects:

- Generate an `UpdateWaitForEvent`.
- Replace an existing ordinary waiter's `wait_info`.
- Clean up or re-detect any deadlock edge.
- Change the timeout or cancellation contract of an ordinary waiter.

### Registered waiter snapshot

An ordinary waiter's initial `wait_info` remains the shared source for initial
deadlock detection and eventual edge cleanup. An existing shared-wrapper
mutation must not change that snapshot.

This rule applies specifically to the `LockStateUpdate` channel introduced for
shared-wrapper mutations. The older generic channel remains unchanged:

```text
new_acquired_locks
    -> LockWaitQueues::update_lock_wait
    -> UpdateWaitForEvent
    -> WaiterManager::handle_update_wait_for
```

The generic channel continues to rely on the existing CSE legacy-waiter
assumptions. This design does not claim that the generic channel provides
strict graph reconciliation.

### Detector eligibility

The existing `WriteResultLockInfo::is_lock_upgrade` value is the source of
truth for detector eligibility. The scheduler must pass it explicitly to
`LockManager::wait_for`.

The server lock manager uses this rule:

```rust
let should_detect_deadlock = !is_first_lock && !is_lock_upgrade;
```

An upgrade waiter still enters the waiter manager. It retains timeout,
cancellation, diagnostics, and lock-wait accounting. It does not call
`DetectorScheduler::detect`. The derived Boolean is stored with the waiter so
its removal paths also know whether detector cleanup is valid.

Detector cleanup identity contains the waiter timestamp, holder timestamp, and
key hash, but not `LockWaitToken`. Cleanup from a detector-inert waiter could
therefore remove a later ordinary waiter's edge that reused the same identity.
Timeout, directed removal, and shared-waiter deadlock handling enqueue cleanup
only when deadlock detection was enabled for that waiter.

The implementation must not infer upgrade status from the shape of
`LockInfo.shared_lock_infos` at the server boundary. The storage command has
already classified the request, and passing that decision explicitly avoids
turning protobuf contents into hidden control semantics.

## Component changes

The change stays within existing module responsibilities and does not add a
new production module.

### Storage lock-manager interface

Extend [`LockManager::wait_for`](../../../src/storage/lock_manager/mod.rs) with
an `is_lock_upgrade: bool` parameter next to `is_first_lock`:

```rust
fn wait_for(
    &self,
    token: LockWaitToken,
    region_id: u64,
    region_epoch: RegionEpoch,
    term: u64,
    start_ts: TimeStamp,
    wait_info: KeyLockWaitInfo,
    is_first_lock: bool,
    is_lock_upgrade: bool,
    timeout: Option<WaitTimeout>,
    cancel_callback: CancellationCallback,
    diag_ctx: DiagnosticContext,
);
```

Update the production implementation, `MockLockManager`, storage test mocks,
and direct test call sites mechanically. Do not persist or serialize the new
parameter.

### Transaction scheduler

In [`Scheduler::on_wait_for_lock`](../../../src/storage/txn/scheduler.rs),
capture `lock_info.is_lock_upgrade` before moving `lock_info` into
`make_lock_waiting`. Pass the captured flag to `LockManager::wait_for`.

The scheduler must preserve the existing registration order:

1. Construct the lock-wait context and queue entry.
2. Push the entry into `LockWaitQueues`.
3. Return immediately if enqueueing completed or rejected the request.
4. Register the successful queue entry with `LockManager::wait_for`.

The change must not register a waiter when `push_lock_wait` returns `false`.

### Server lock manager

In [`LockManager::wait_for`](../../../src/server/lock_manager/mod.rs), register
every accepted request with the waiter manager as before. Call the detector
only when the request is neither a first-lock wait nor an upgrade wait.
Pass the derived `should_detect_deadlock` value to the waiter manager as
internal `deadlock_detection_enabled` state. Do not pass the upgrade
classification itself beyond this boundary.

Add a concise comment that states the policy reason: complete maintenance of
an upgrade waiter's dynamic shared-holder graph is outside the version-1
scope, and skipping registration prevents self and stale-holder edges while
directed retry and timeout preserve progress.

Do not add detector eligibility to `UpdateWaitForEvent`. Generic waiter refresh
behavior remains unchanged.

### Lock waiting queue

Simplify [`LockWaitQueues::apply_lock_state_updates`][lock-waiting-queue]
so it updates queue state and collects pending-upgrader wakeups only.

Remove these elements from the function:

- The `update_events` vector.
- Capacity reservation based on queue length.
- Iteration over every queued entry.
- The special skip for the pending upgrader selected for directed wakeup.
- The final `lock_mgr.update_wait_for(update_events)` call.

Retain the current rule that no external callback runs while a `DashMap` guard
is held. The function must collect `(key, token, wakeup_kind)` values, release
all guards, and then call `remove_by_token` and
`finish_pending_upgrader`.

### Wait table

Keep the existing shared/shared same-timestamp behavior in
[`WaitTable::update_waiter`][waiter-manager]. It predates upgrade support, is
not exercised by the existing-wrapper shrink path, and is outside this
change's compatibility boundary.

Update only its explanatory comment. Existing shared-wrapper mutations
intentionally do not use `UpdateWaitForEvent`. If a future producer starts
publishing holder-set changes through that event, it must reconcile the
detector graph before replacing the registered waiter's blocker snapshot.

Do not change `last_updated_time`, digest comparison, or replacement behavior
in this function.

### Deadlock detector and lock iteration

Do not modify [`deadlock.rs`](../../../src/server/lock_manager/deadlock.rs) or
[`LockInfoExt`](../../../components/txn_types/src/lock.rs).

An ordinary external waiter must continue to expand a shared wrapper into one
edge per holder. Its cleanup must continue to iterate the original shared
snapshot defensively. There is no global self-holder filter because an upgrade
waiter never calls `detect`. Detector-inert waiters do not enqueue cleanup;
cleanup without their own registration is unsafe when a later waiter has
reused the same detector identity.

## Data flow

The selected flow keeps confirmed shared state in the queue and does not
publish it as a new detector snapshot.

```text
shared-wrapper write reaches WriteEvent::Finished
        |
        v
outcome-aware lock-update finalization
        |
        +-- success ----------> apply_lock_state_updates
        |                           |
        |                           +-- update current_lock
        |                           +-- inspect pending upgrader
        |                           +-- directed retry/not-found if ready
        |                           `-- no UpdateWaitForEvent
        |
        +-- determined error -> drop staged state
        |
        +-- undetermined -----> retry pending upgrader by key and token
        |
        `-- no Finished ------> retain latch and take no action
```

Waiter registration follows a separate flow:

```text
successful queue insertion
        |
        v
register waiter-manager timeout/cancel state
        |
        +-- ordinary non-first wait -> enable cleanup; register detector edges
        |
        +-- first-lock wait --------> disable cleanup; no detector edges
        |
        `-- upgrade wait -----------> disable cleanup; no detector edges
```

## Concurrency and failure semantics

The following rules preserve current callback and latch ownership.

### Successful partial shrink

For holders `{U, H1, H2}` with pending upgrader `U`, a successful shrink to
`{U, H2}` updates `current_lock` and leaves `U` pending. It does not refresh
any registered waiter.

A later successful shrink to `{U}` takes the pending upgrader and returns
`PessimisticRetry`. The waiter manager removes the upgrader normally but does
not enqueue detector cleanup because detection was disabled for that request.

### Successful lost-holder or deletion result

A confirmed `Present` state that excludes `U`, or a confirmed `Deleted` state,
can return `PessimisticLockNotFound` to the pending upgrader.

An ordinary `released_locks` wakeup can consume the queue entry before
confirmed update finalization. The later key-and-token removal then returns
`None` and must not invoke a second callback.

### Determined write failure

A determined failure must not apply the staged state, replace `current_lock`,
refresh waiter metadata, or consume a pending upgrader through
`LockStateUpdate`.

Existing early `released_locks` behavior remains unchanged. If that path has
already returned a retry hint, the retried request reads the durable old state
after the same-key latch is released.

### Undetermined write result

An undetermined result must not install staged state or inspect the staged
holder set. `retry_pending_upgraders` uses each update only to identify the
affected key, removes the current pending entry by key and token, and returns
only `PessimisticRetry`.

The writer still owns the same-key latch when it schedules the retry. The new
request cannot read the key until the writer releases that latch, so its MVCC
read establishes which state reached storage.

Ordinary waiters receive no uncertainty callback and no staged metadata.

### Missing `WriteEvent::Finished`

If the engine event stream closes without `Finished`, the scheduler must not
apply the update, retry the pending upgrader, or release the writer latch. This
rule is inherited from the outcome-aware lock-state design.

### Timeout, cancellation, and directed wakeup races

The pending-upgrader completion path must continue to remove by both key and
token after releasing the `DashMap` guard.

- If timeout or cancellation removes the entry first, directed removal is an
  expected no-op.
- If directed removal wins, later timeout or cancellation observes that the
  entry has already been consumed.
- If the transaction installs a later waiter, its new token prevents an old
  completion from removing it.
- If multiple updates race, only the first successful `take` of
  `pending_upgrader` can produce a callback.
- A waiter enqueues detector cleanup only when its initial deadlock detection
  was enabled. An old detector-inert waiter's timeout or directed removal
  cannot remove a later edge that reused its detector identity.

Expected token misses must not produce warning-level logs.

### Generic waiter refresh

The older `new_acquired_locks` refresh remains outside this design. It retains
the current CSE assumption that all supported requests are legacy waiters and
that release and retry re-establish the relevant relationship.

An unexpected generic refresh that reaches an upgrade waiter cannot create an
orphan detector edge because that waiter never registered one. This provides a
final safety backstop without redefining the generic channel.

## Outcome matrix

This matrix defines the externally relevant state transitions.

| Outcome | Queue state | Waiter snapshot | Upgrader | Detector |
| --- | --- | --- | --- | --- |
| Success: blocked | Apply | Unchanged | Keep waiting | Unchanged |
| Success: sole holder | Apply | Unchanged | Retry | Unchanged |
| Success: holder lost | Apply | Unchanged | Not found | Unchanged |
| Success: deleted | Release flow | No refresh | Finish once | Unchanged |
| Determined error | Do not apply | Unchanged | No change | Unchanged |
| Undetermined error | Do not apply | Unchanged | Retry | Unchanged |
| No `Finished` | Do not apply | Unchanged | No change | Unchanged |

## Alternatives considered

The selected design is the narrowest option that preserves the pre-upgrade
detector boundary.

### Reconcile ordinary waiters but skip upgrade waiters

This option would refresh an ordinary waiter's `wait_info`, clean up its old
holder edges, and detect against the new holder set. It would improve
diagnostic freshness and close the pre-upgrade transient stale-edge window.

It also requires ordering and failure guarantees for local and remote detector
cleanup and re-detection. It adds detector traffic for shared-holder metadata
changes and makes the feature look more complete than its version-1 contract.
Those costs are unnecessary for the accepted compatibility target.

### Detect non-self holders for upgrade waiters

This option would skip `U -> U` but retain edges such as `U -> H1` and
`U -> H2`. Each holder shrink would require exact graph reconciliation.

It detects more true cross-key deadlocks, but it takes responsibility for
partial shrink, sole-holder transitions, lost-holder transitions, directed
wakeup races, remote detector ordering, and stale callbacks. A best-effort
graph must still guarantee that it never reports a false deadlock. That proof
burden is outside the stated scope.

### Disable all shared-wrapper deadlock detection

This option would skip detector registration for both upgrade and ordinary
external waiters. It is simple, but it removes behavior that existed before
upgrade support and therefore creates a larger compatibility gap. The design
rejects it.

## Testing strategy

Tests prove the selected boundary rather than complete shared-lock deadlock
coverage.

### Server lock-manager tests

Extend the existing real waiter-manager and detector test to cover this
matrix:

| `is_first_lock` | `is_lock_upgrade` | Expected detector behavior |
| --- | --- | --- |
| `true` | `false` | Skip detection |
| `false` | `false` | Preserve current detection |
| `false` | `true` | Skip detection |

Build a potential cycle in which `H` already waits for `U`, then register `U`
as an upgrade waiter on a wrapper containing `H`. `U` must remain a normal
waiter rather than receiving a deadlock error. Remove it explicitly and verify
normal waiter removal. An ordinary non-upgrade control case must still detect
the equivalent cycle.

Also register a later ordinary waiter with the same waiter timestamp, holder
timestamp, and key hash as a detector-inert upgrade waiter. After directed
removal and, separately, timeout of the upgrade waiter, detect the reverse edge
and verify that it still completes a real cycle. These tests exercise the real
waiter-manager and detector workers and fail if either inert cleanup path is
unconditional.

Use existing worker validation or task barriers when available. Do not base a
negative deadlock assertion only on an arbitrary sleep.

### Lock waiting queue tests

Change the confirmed-update expectation in the existing outcome tests. A
successful `apply_lock_state_updates` must update `current_lock` without
incrementing `MockLockManager::update_wait_for_event_count`.

Cover both confirmed partial-shrink states:

- `{U, H1, H2}` to `{U, H2}` keeps the upgrader pending, keeps the ordinary
  waiter queued, and emits no refresh.
- `{U, H}` to `{U}` returns `PessimisticRetry` to the upgrader, keeps any
  ordinary waiter queued, and emits no refresh.

Retain and strengthen the existing tests for pending-upgrader uniqueness,
duplicate conflicts, confirmed not-found, undetermined retry, early-release
token misses, and duplicate uncertainty updates. Both
`apply_lock_state_updates` and `retry_pending_upgraders` must emit zero
`UpdateWaitForEvent` values.

### Wait-table tests

Retain `test_wait_table_update_shared_waiter_when_lock_ts_is_unchanged` and
its current expectation. The production change only updates the nearby
comment, so this design introduces no new wait-table behavior to test.

### Shared snapshot cleanup test

Add a focused regression that registers an ordinary waiter against a shared
snapshot with multiple holders, removes that waiter using the original
snapshot, and verifies that all original holder edges are gone.

If the public worker API makes this test disproportionately complex, place it
in the `deadlock.rs` test module and exercise shared `LockInfo` cleanup there.
Do not add a production graph-inspection API only for the test.

### Corrected three-holder regression

Cover the reachable form of the review scenario:

```text
U, H1, and H2 hold S(K)
U starts a pending upgrade
H1 shrinks out, leaving {U, H2}
U later receives directed retry or cancellation
H1 waits for U on another key
```

Two deterministic unit guarantees are sufficient:

1. The server lock-manager test proves that an upgrade waiter registers no
   detector edge.
2. The queue test proves that a confirmed three-holder shrink emits no waiter
   refresh.

Together, these guarantees remove the source of `U -> H1` and do not rely on
edge expiration.

### Existing integration and failpoint tests

Run the targeted shared-lock upgrade tests that cover fast-path upgrade,
shrink-only handoff, successful partial shrink, determined shrink failure, and
undetermined holder removal.

The outcome-aware failpoint tests remain authoritative for write completion
ordering. Add assertions about ordinary waiter refresh only where the existing
test already exposes that state. Do not add a new global failpoint test when a
deterministic unit test covers the boundary.

Global failpoint tests, if required, must remain under
`tests/cloud_engine_failpoints/`.

## Performance impact

The production change reduces work on confirmed shared-wrapper mutations.

It removes:

- One full iteration over the key's waiting queue.
- Capacity growth for a vector of update events.
- One `LockInfo` clone per waiter.
- One waiter-manager task containing the update batch.

The added hot-path cost is one existing boolean read in the scheduler, one
boolean argument, and one boolean condition in the server lock manager. No
new benchmark is required, but final review must confirm that
`apply_lock_state_updates` no longer iterates ordinary waiters.

## Observability and compatibility

The change requires no protocol, storage-format, metric, or configuration
change. Existing clients already handle `PessimisticRetry`, timeout, and
cancellation.

`GetLockWaitInfo` and timeout errors can retain holders that have already
shrunk from the durable wrapper. This is the accepted pre-upgrade behavior and
must be documented as a deliberate tradeoff, not described as a current view.

Rolling restart requires no state migration because waiters and detector edges
are in memory. Existing remote detector entries from interrupted processes
continue to rely on the detector's current cleanup and expiration behavior;
this design does not add a new rolling-upgrade protocol.

## Acceptance criteria

The implementation is complete when all of these properties hold:

- A non-first ordinary waiter retains its existing deadlock detection
  behavior.
- An `is_lock_upgrade` waiter never calls detector registration.
- First-lock and upgrade waiters never enqueue per-wait detector cleanup.
- An upgrade waiter still enters the waiter manager and retains timeout,
  cancellation, diagnostics, and accounting.
- A successful `LockStateUpdate` still updates confirmed queue state.
- Confirmed state still produces the correct directed retry or not-found
  result for a pending upgrader.
- Determined, undetermined, and unfinished write outcomes retain the existing
  outcome-aware behavior.
- `apply_lock_state_updates` emits no `UpdateWaitForEvent`.
- A confirmed `LockStateUpdate` cannot replace a registered waiter snapshot.
- Removing an ordinary shared waiter cleans every edge from its original
  holder snapshot.
- The reachable three-holder sequence cannot report a false cycle caused by
  an upgrade-wait edge.
- Generic `new_acquired_locks` behavior remains unchanged.
- Deadlock-detector algorithms, RPCs, protobufs, and persisted formats remain
  unchanged.
- Targeted tests, `make format`, `make clippy`, and `git diff --check` pass.

## Next steps

After final review, create an implementation plan with exact call sites, test
names, and sequential verification commands. Do not modify Rust code until
that plan is approved.

[lock-waiting-queue]: ../../../src/storage/lock_manager/lock_waiting_queue.rs
[outcome-design]: 2026-08-04-lock-state-update-write-outcome-design.md
[waiter-manager]: ../../../src/server/lock_manager/waiter_manager.rs
