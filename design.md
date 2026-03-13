# Design: Explicit apply-pool teardown to prevent node-stop stall

## Background
`test_random_all` can flake with:
- `node stop did not finish in time`
- then `broadcast schema file timeout`

The shutdown path today is:
- `TikvServer::force_stop(force)` stops services, then calls `servers.node.stop()`, and later calls
  `kv_engine.close()` (kvengine background workers are stopped and joined at this point).
- `Node::stop()` calls `RaftBatchSystem::shutdown()` and then stops the node background worker.
- `RaftBatchSystem::shutdown()` stops raft workers and other rfstore workers, but does **not**
  explicitly drop `apply_pool: Option<tokio::runtime::Runtime>`.

Because `apply_pool` is not dropped in `shutdown()`, it is dropped later when `RaftBatchSystem`/`Node`
is dropped (today this is effectively when `TikvServer::force_stop` drops `servers` at function end).
Tokio runtime drop can block indefinitely waiting for spawned tasks to stop.

This interacts poorly with `force_stop` ordering:
- `kv_engine.close()` happens after `Node::stop()` returns, but before `servers.node` is dropped.
- If apply tasks are still running after `Node::stop()`, they can overlap with (and be impacted by)
  kvengine shutdown, and the later `apply_pool` drop can stall long enough to hit the watchdog.

## Goals
- Ensure `Node::stop()` does not return until the apply runtime is fully torn down.
- Ensure apply runtime teardown happens before `kv_engine.close()` in `force_stop`, so apply work can
  finish while kvengine is still fully running.
- Keep the fix minimal and localized to rfstore shutdown (no apply-pipeline redesign).
- Keep restart safety for in-process restarts: no old `apply-*` tasks/threads can survive into the
  next node lifecycle.

## Non-goals
- Introduce new shutdown coordination abstractions inside the apply pipeline.
- Add timeout-based shutdown that could leak old apply work across lifecycles.
- Fix schema broadcast timeout behavior in this PR (follow-up).

## Design

### 1) Drop `apply_pool` explicitly inside `RaftBatchSystem::shutdown()`
Make apply runtime teardown explicit and deterministic by dropping the runtime inside `shutdown()`.

Proposed shutdown order:
1. send `StoreMsg::Stop` to request raft worker exit
2. join raft/io worker threads (`join_handles`)
3. take and drop `self.apply_pool` (e.g. `drop(self.apply_pool.take())`)
4. stop gc/pd/schema/read workers
5. shutdown coprocessor host

Why this order:
- Joining raft/io workers ensures no new `ApplyFuture` can be spawned after shutdown begins.
- Dropping the Tokio runtime is the quiescence barrier for apply: runtime drop blocks until all
  spawned apply tasks complete and runtime threads stop. This provides the needed restart-safety
  without introducing new apply cancellation logic.
- In `TikvServer::force_stop`, `servers.node.stop()` runs before `kv_engine.close()`, so apply work
  can finish while kvengine is still open, avoiding shutdown races.

No timeout-based shutdown is used (`shutdown_timeout`/`shutdown_background`) to avoid leak paths.
If runtime drop takes unbounded time, that indicates apply work is genuinely stuck and should be
debugged rather than silently leaked.

### 2) Observability
Add logs around apply runtime teardown:
- `rfstore shutdown: drop apply_pool start`
- `rfstore shutdown: drop apply_pool done` (include elapsed time)
- warn if the drop duration exceeds a reasonable threshold (e.g. 5s) to surface regressions

If you want to include `store_id` in these logs, the simplest options are:
- rely on the existing `Node::stop_store` log (it includes `store_id`) as a nearby anchor, or
- stash `store_id` inside `RaftBatchSystem` at `spawn()` time so `shutdown()` can log it directly.

## Correctness and restart safety
- After `RaftBatchSystem::shutdown()` returns, the apply runtime is fully dropped, so no old apply
  tasks/threads can survive into the next lifecycle.
- Unapplied in-memory work remains replayable from raft logs on restart; this design does not add
  new behavior that discards committed state-machine work mid-entry.

## Validation plan
1. Integration
- Run `cargo test --package tests --test random --features failpoints,testexport test_random_all`
  and verify the node-stop watchdog warnings and schema-broadcast timeout panic disappear for this
  root cause.
- Verify log ordering: `rfstore shutdown: drop apply_pool done` happens before `Close kvengine ...`.

2. Targeted stress/failpoint (optional)
- Inject slow apply processing and verify shutdown still completes and the apply-pool drop logs are
  emitted with reasonable latency.

## Follow-up (separate PR)
Make schema-file broadcast timeout retryable (instead of panic) to reduce flake amplification during
transient restart windows.
