# Design: Restart-safe apply-pool shutdown for node-stop stall

## Background
`test_random_all` can fail with:
- `node stop did not finish in time`
- then `broadcast schema file timeout`

Confirmed stop path today:
- `TikvServer::force_stop(force)` calls `servers.node.stop()` (force flag is currently not propagated)
- `Node::stop()` calls `RaftBatchSystem::shutdown()`
- `RaftBatchSystem` still owns `apply_pool: Option<tokio::runtime::Runtime>`
- drop of tokio runtime can block forever until spawned work stops

Also important for real shutdown ordering:
- `TikvServer::force_stop(...)` currently calls `kv_engine.close()` **after** `servers.node.stop()`
  but **before** dropping `servers.node`. If apply-pool tasks are still running after
  `Node::stop()`, they can race with engine shutdown and prolong/lock up the later
  `apply_pool` drop. So apply-pool quiescence must be completed inside
  `RaftBatchSystem::shutdown(...)`, not deferred to struct drop.

In this branch, restart is in-process. `force=true` must still be restart-safe:
no old apply thread/task can survive into the next node lifecycle.

## Goals
- Remove stop stalls caused by apply runtime teardown.
- Keep restart safety for both graceful and force stop.
- Keep changes localized to rfstore shutdown and apply scheduling.
- Keep the design simple and production-ready.

## Non-goals
- Redesign rfstore apply architecture.
- Change raft/apply correctness model.
- Fix schema broadcast panic behavior in this PR.

## Core requirement
No timeout-based leak path is allowed for apply runtime shutdown.

Specifically:
- do not rely on `shutdown_timeout`/`shutdown_background` for apply runtime
- `shutdown(force)` may accelerate cancellation, but must wait for full apply quiescence before return

Practical implication:
- after `Node::stop(force)` returns, there must be no live `apply-*` task/thread left from the
  previous lifecycle (so later `kv_engine.close()` and the next `spawn()` are restart-safe).

## Revised design

### 1) Shared apply-shutdown controller
Add one shared controller owned by `RaftBatchSystem` and passed to apply scheduling and apply futures.

```rust
enum ApplyShutdownMode { Running, GracefulStopping, HardStopping }

struct ApplyShutdownState {
    mode: AtomicU8,          // ApplyShutdownMode
    inflight_futures: AtomicUsize, // for logs/metrics only
    // Quiescence barrier for ApplyFuture(s). Each spawned ApplyFuture owns a clone.
    // `shutdown()` takes the root WaitGroup and calls `wait()` once.
    inflight_wg: crossbeam::sync::WaitGroup,
}
```

Invariants:
- `mode != Running` means no new apply future should be scheduled.
- `inflight_futures == 0` (best-effort) and `inflight_wg.wait()` completed means apply runtime can be dropped safely.
- mode transition is monotonic: `Running -> GracefulStopping -> HardStopping`.

### 2) Gate apply scheduling with deterministic callback handling
Update `maybe_send_apply(...)`:
- if `mode == Running`: keep current behavior
- else: reject enqueue/spawn and drain callbacks explicitly

Important:
- The mode check must happen before enqueue and before `MEMTRACE_APPLY_INFLIGHT += ...`.
- Do **not** invoke callbacks while holding `ApplyTaskState`/`Applier` mutexes; extract first, then
  notify outside locks to avoid stop-time lock inversions.

Callback handling when rejected:
- `ApplyMsg::Apply(MsgApply)`: stale all proposal callbacks (`notify_stale_req(..., "store stopping")`)
- `ApplyMsg::Change { cb, .. }`: stale callback explicitly
- callback-free apply internal messages: drop with debug log

This removes silent callback loss during shutdown gating.

### 3) Accurate lifecycle accounting for apply futures
When spawning a new per-region apply future (only on `is_running == false`):
- increment `inflight_futures` before spawn
- clone `inflight_wg` and move it into the future

On future end (normal return, panic unwind, or cancellation):
- decrement `inflight_futures`
- drop the `WaitGroup` clone

Implementation detail:
- use a wrapper future with `Drop`-based accounting (not per-poll decrement).
- ensure `ApplyTaskState.is_running` is reset on **all** exit paths (normal, hard-stop early exit,
  panic unwind), otherwise apply scheduling can get stuck and shutdown can wait forever.

### 4) Cooperative hard-stop checkpoints
Add hard-stop checks in two places:
- before popping next `ApplyTask` in `ApplyFuture::poll` (to drop queued work fast)
- between `ApplyMsg`s (so non-entry work like change-set handling can stop quickly)
- in `Applier` committed-entry loop, between entry boundaries (never mid-entry)

Hard-stop behavior:
- stop taking new state-machine work at checkpoint
- stale/drop remaining callbacks in:
  - current queued `ApplyTask`s
  - `Applier::pending_cmds`
  - paused apply queue (`paused_apply_queue`)
- when dropping queued `ApplyTask`s, subtract their `estimated_size` from `MEMTRACE_APPLY_INFLIGHT`
- exit future quickly after cleanup

Safety note:
- checkpoints are entry boundaries only; never interrupt a single entry mid-mutation.
- if currently inside a blocking engine operation, stop takes effect at the next checkpoint.

### 5) Two-step policy: graceful then hard, with no leak
Policy by mode:

- graceful stop (`force=false`):
  1. set mode = `GracefulStopping`
  2. wait up to `APPLY_SHUTDOWN_GRACE_PERIOD` (polling `inflight_futures` for progress only)
  3. if timed out, set mode = `HardStopping`, continue waiting until zero
  4. take `inflight_wg` and call `wait()` to form the final quiescence barrier

- force stop (`force=true`):
  1. set mode = `HardStopping` immediately
  2. take `inflight_wg` and call `wait()` until all ApplyFutures exit

Important:
- both paths guarantee full quiescence before return
- only acceleration policy differs

### 6) Make apply shutdown explicit in `RaftBatchSystem::shutdown(force)`
Shutdown order:

1. set apply-shutdown mode (`GracefulStopping` or `HardStopping`)
2. send `StoreMsg::Stop`
3. join raft/io worker threads (`join_handles`)
4. wait for apply quiescence (graceful escalation if needed, final barrier via `inflight_wg.wait()`)
5. take + drop `apply_pool` by normal drop (set field to `None` so later struct drop cannot stall)
6. stop gc/pd/schema/read workers
7. shutdown coprocessor host

Why this order:
- after step 3, no new apply scheduling path remains
- step 4 gives an explicit quiescence barrier
- step 5 can no longer block on live apply tasks

### 7) Propagate stop mode end-to-end
API changes:
- `RaftBatchSystem::shutdown(force: bool)`
- `Node::stop(force: bool)` and `stop_store(force: bool)`
- `TikvServer::force_stop(force)` calls `servers.node.stop(force)`
- `TikvServer::stop()` remains `force=false`

This aligns behavior with existing force-stop semantics in tests.

## Correctness and restart safety
- unapplied in-memory work is replayable from raft log after restart
- scheduling gate prevents new apply work during teardown
- hard-stop cleanup prevents callback/resource leaks in pending queues
- no timeout-leak path means old apply runtime work cannot survive across restarts

## Observability
Add logs:
- apply shutdown start (`force`, `mode`, `inflight`)
- graceful timeout and escalation to hard-stop
- periodic wait progress (`inflight`, elapsed)
- apply shutdown done (duration)
- slow `apply_pool` drop warning

Add metrics:
- `tikv_rfstore_apply_shutdown_inflight`
- `tikv_rfstore_apply_shutdown_wait_seconds`
- `tikv_rfstore_apply_shutdown_escalate_total`
- `tikv_rfstore_apply_shutdown_force_total`

## Validation plan
1. Unit/failpoint
- inject long apply processing and verify:
  - graceful path escalates and finishes
  - force path finishes without leaked apply futures
- assert callback drain on rejected/drained apply messages

2. Integration
- random restart loops with mixed `force` values
- verify watchdog warnings disappear for this root cause

3. Restart safety
- verify no `apply-*` activity from old lifecycle after restart
- verify no cross-lifecycle callback execution

4. Regression
- no shutdown panic
- no thread growth across repeated restarts

## Follow-up (separate PR)
Make schema-file broadcast timeout retryable (instead of panic) to reduce flake amplification during transient restart windows.
