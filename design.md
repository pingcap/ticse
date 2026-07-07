# Random CDC Chaos Design

## Problem

`test_random_cdc` currently verifies a steady-state CDC replication path: it starts CSE, upstream TiDB, one downstream TiDB, one TiCDC server, creates one changefeed per keyspace, runs TPCC workloads, waits for checkpoint catch-up, verifies downstream consistency with sync-diff, then tears everything down. The test does not currently exercise CDC control-plane and process failures while workloads are running.

The goal is to add random chaos to `test_random_cdc` while preserving the existing test shape and making the CDC chaos reusable by future tests. The chaos must cover TiKV restart, TiCDC scale-out/scale-in/restart, downstream TiDB restart, and changefeed pause/resume. CDC chaos must run in waves; each wave selects at most two chaos actions randomly, performs them during workload execution, and calls `SyncDiffer::skip_until(resume_ts)` before resuming any chaos that can create a temporary replay window.

## Existing Behavior and Code Map

### Current CDC random test

`tests/random/test_cdc.rs:34` defines `test_random_cdc`. Its current flow is:

```text
prepare DFS/PD/TiKV/upstream TiDB
        |
start downstream LocalTidb
        |
start one CdcServer
        |
create keyspace changefeeds
        |
run TPCC workloads
        |
stop workloads and verify upstream TPCC
        |
wait changefeed checkpoint >= verify_ts
        |
sync-diff final consistency
        |
delete changefeeds and stop processes
```

Important existing locations:

- `tests/random/test_cdc.rs:103` starts the single `CdcServer`.
- `tests/random/test_cdc.rs:131` creates per-keyspace changefeeds.
- `tests/random/test_cdc.rs:159` starts TPCC workloads.
- `tests/random/test_cdc.rs:193` waits for each changefeed checkpoint before final sync-diff.
- `tests/random/test_cdc.rs:241` prints the final `TEST SUCCEED` summary.

### Existing restart and process helpers

- `tests/random/mod.rs:717` provides `random_node_restart`, matching the shape used by other random tests.
- `tests/random/mod.rs:727` provides `random_node_restart_with_schedule_lock` for restart composition with other chaos.
- `components/test_cloud_server/src/cluster.rs:384` implements `ServerCluster::restart_node` as stop, sleep, and start.
- `components/test_cloud_server/src/ticdc.rs:119` defines the supervised `CdcServer` process wrapper.
- `components/test_cloud_server/src/ticdc.rs:197` creates keyspace-scoped `CdcCli` helpers.
- `components/test_cloud_server/src/tidb.rs:754` defines the supervised downstream `LocalTidb` process wrapper.
- `components/tikv_util/src/sys/process.rs:301` exposes `ChildSupervisorHandle::request_stop`, `request_restart`, and `stop_and_join` for graceful process control.

### Existing resume and sync-diff protection

`tests/random/test_replication.rs:448` captures `resume_ts`, then `tests/random/test_replication.rs:449` calls `sync_differ.skip_until(resume_ts)` before resuming the paused replication path. This is necessary because TiCDC may resume from its persisted checkpoint and replay changes until the last sync point; during that window sync-diff snapshots can be temporarily inconsistent.

`components/test_cloud_server/src/sync_diff_inspector.rs:363` exposes `SyncDiffer::skip_until`. Internally, `components/test_cloud_server/src/sync_diff_inspector.rs:486` skips compare results until the upstream snapshot passes the configured boundary.

### TiCDC API semantics

The stable TiCDC v2 API supports all required changefeed actions:

- `POST /api/v2/changefeeds/{id}/pause?keyspace=...` is implemented by `api/v2/changefeed.go::PauseChangefeed` in the TiCDC repo.
- `POST /api/v2/changefeeds/{id}/resume?keyspace=...` is implemented by `api/v2/changefeed.go::ResumeChangefeed` in the TiCDC repo.
- The OpenAPI query parameter is `keyspace`, not `keyspace_id`. Existing local helper code in `components/test_cloud_server/src/ticdc.rs:491` already follows this convention for create, query, and delete URLs.
- Resume is accepted only for stopped, failed, or finished feeds by `coordinator/controller.go::ResumeChangefeed`. The chaos driver should rely on this external behavior instead of depending on a specific internal helper name.
- The running-like transient states are `pending` and `warning`. A failed changefeed is a terminal state that can be manually resumed; pending and warning changefeeds are still owned by TiCDC's scheduling or retry path and should be observed, not manually resumed by the chaos driver.
- Resume with `{}` or an empty body preserves the persisted checkpoint. `overwrite_checkpoint_ts` should not be used in this test because this design only wants to exercise ordinary recovery from the persisted checkpoint.
- `GET /api/v2/captures` is implemented by `api/v2/capture.go::ListCaptures` in the TiCDC repo and returns alive TiCDC nodes. It can verify scale-out/scale-in topology by count, but it is not a substitute for per-changefeed `normal` checks after restarts.

## Design Review Summary

This design is feasible and matches the existing random-test shape. Its main strengths are that it keeps TiKV restart logic in the random test crate, keeps CDC-specific process/API logic in `components/test_cloud_server`, and uses the existing `SyncDiffer::skip_until` mechanism instead of changing sync-diff semantics. The chaos execution model is two-phase for actions that have deterministic restore: first inject active chaos, then restore it after a bounded overlap window.

Production readiness depends on several implementation-level constraints:

- TiCDC API state handling must use current `pending`/`warning`/`failed` semantics and should not depend on internal helper names from a particular TiCDC revision.
- Brute TiCDC restart must be implemented inside the supervisor or `CdcServer`; killing the child process externally would be reported as an unexpected process failure by `ChildSupervisor`.
- Downstream TiDB restart must preserve the MySQL port. Otherwise every existing changefeed sink URI would point to the old port and recovery would fail for the wrong reason.
- Wave execution must not sleep past the intended test duration by a large interval. The caller should pass remaining workload time to the chaos driver, and the driver should cap the wave sleep by that remaining time.
- Every two-phase action must be restored before final validation. Actions that can create a replay window must suppress periodic sync-diff while active, set `skip_until` at the restore boundary, and wait for a concrete recovery condition before the wave returns.

## Design Goals

- Keep the test simple: `test_random_cdc` should compose a reusable chaos driver instead of owning TiCDC lifecycle logic directly.
- Reuse existing restart helpers for TiKV chaos.
- Keep CDC chaos modular under `components/test_cloud_server` so other tests can reuse process, API, wave, and counter logic.
- Make every chaos action observable through structured logs and final counters.
- Keep sync-diff correctness by setting `skip_until` before each resume or restart recovery that can produce a CDC replay window.
- Avoid broad abstractions. The initial reusable module should model only the chaos needed by `test_random_cdc`.

## Proposed Components

Add a new reusable module:

```text
components/test_cloud_server/src/cdc_chaos.rs
```

Export it from `components/test_cloud_server/src/lib.rs` as `pub mod cdc_chaos;`.

The module should provide six small public types:

```text
CdcChaosController
CdcChaosContext
CdcChaosConfig
CdcChaosStats
CdcChangefeedRef
ActiveTikvChaos
```

The module is reusable test infrastructure, not a generic chaos framework. Public methods should be limited to the operations needed by `test_random_cdc`: start/stop, create `CdcCli`, run one bounded wave, restore outstanding chaos during cleanup, expose downstream connection parameters, and return stats.

Internally, the module should also use a small non-public `ActiveChaos` enum to represent chaos that has been started but not yet restored. `ActiveChaos` must stay implementation detail so callers cannot restore resources out of order.

### CdcChaosController

Owns mutable CDC-side processes and runs chaos waves.

Responsibilities:

- Own the TiCDC process set, not just one `CdcServer`.
- Own the downstream `LocalTidb` instance so downstream restart can preserve the same MySQL port and data directory.
- Provide the current TiCDC API endpoint for changefeed operations.
- Provide scale-out and scale-in operations with min/max bounds.
- Provide graceful and brute TiCDC restart operations.
- Provide downstream TiDB restart.
- Run one wave at a time, with at most two active chaos effects overlapping inside that wave.
- Restore every active chaos effect before a wave returns and before test teardown.
- Print per-action logs and expose counters through `CdcChaosStats`.

### CdcChaosContext

Borrowed inputs for one wave:

```text
runtime: &tokio::runtime::Runtime
client: &ClusterClient
changefeeds: &[CdcChangefeedRef]
sync_differs: &[SyncDiffer]
start_tikv_chaos: &mut dyn FnMut(Duration) -> Option<ActiveTikvChaos>
remaining_workload_time: Duration
```

The exact case type should stay in `tests/random/test_cdc.rs`. `CdcChaosContext` should accept this reusable metadata instead:

```text
CdcChangefeedRef {
    keyspace_name: String,
    changefeed_id: String,
}
```

This avoids moving test-only TPCC fields into `components/test_cloud_server`.
It also avoids a dependency from `components/test_cloud_server` back to `tests/random`; TiKV stop/start stays a test-provided callback that can call `ServerCluster::stop_node_force` and later `ServerCluster::start_node`.

`remaining_workload_time` lets the chaos driver cap its random sleep interval. If the remaining time is zero, `run_one_wave` should return without selecting actions. This keeps the existing `TEST_DURATION` contract understandable even when the configured wave interval range is large.

`start_tikv_chaos` is test-provided because `components/test_cloud_server` must not import `tests/random` helpers or own `ServerCluster`. It starts the TiKV half of the chaos and returns a restore token only when the node was actually stopped:

```text
ActiveTikvChaos {
    node_id: u16,
    restore: Box<dyn FnOnce()>,
}
```

The callback receives the remaining workload time and should return `None` when there is not enough time to stop and later restore a node safely.

### CdcChaosConfig

Configuration values:

```text
max_cdc_servers: usize = 3
min_cdc_servers: usize = 1
wave_interval_range: 3s..17s
max_actions_per_wave: usize = 2
cdc_healthy_timeout: Duration = 60s
downstream_healthy_timeout: Duration = 60s
changefeed_state_timeout: Duration = 60s
capture_count_timeout: Duration = 60s
active_chaos_duration_range: 3s..17s
max_active_chaos_per_wave: usize = 2
```

The defaults should match existing random-test timing: `random_node_restart` already sleeps 3 to 17 seconds before restarting a TiKV node.

Validate config at controller start:

- `min_cdc_servers >= 1`.
- `max_cdc_servers >= min_cdc_servers`.
- `max_actions_per_wave >= 1`.
- `max_active_chaos_per_wave >= 1` and `max_active_chaos_per_wave <= max_actions_per_wave`.
- `wave_interval_range` must be non-empty.
- `active_chaos_duration_range` must be non-empty.

Invalid config should panic before any child process is spawned so setup failures do not leave partially started processes.

### CdcChaosStats

Counters should be local to the chaos driver and printable with `Debug`:

```text
tikv_restart_count
cdc_scale_out_count
cdc_scale_in_count
cdc_graceful_restart_count
cdc_brute_restart_count
downstream_tidb_restart_count
changefeed_pause_resume_count
tikv_two_phase_count
changefeed_two_phase_count
wave_count
```

Each counter is incremented only after the action completes successfully. Failed actions should log the selected action, target, and current topology before panicking.

`wave_count` is incremented after a wave finishes, including a no-op wave caused by an empty eligible action set. No-op waves should log the reason and must not increment any action counter.

For two-phase actions, increment the action counter only after restore and recovery checks succeed. A chaos start that is later restored by cleanup after an intermediate failure should be logged as restored but should not be counted as a successful action.

### ActiveChaos

`ActiveChaos` is an internal per-wave restore token. It models only chaos that can be restored deterministically and safely:

```text
ActiveChaos::TikvNodeStopped {
    node_id,
    force_stop,
    started_at,
    restore_deadline,
    restore,
}

ActiveChaos::ChangefeedsPaused {
    changefeeds,
    started_at,
    restore_deadline,
}
```

The first implementation should only make TiKV stop/start and changefeed pause/resume two-phase. TiCDC restart, TiCDC scale-out/scale-in, and downstream TiDB restart remain complete actions until their lifecycle ownership is safe enough for deterministic restore.

Active chaos constraints:

- No two active entries may use the same resource key.
- A resource key is one TiKV node ID, one changefeed ID within one keyspace, the TiCDC topology, or the downstream TiDB sink.
- Every active entry must have a bounded `restore_deadline`.
- `run_one_wave` must restore every active entry before returning, even if a later chaos start fails.
- `CdcChaosController::stop()` must best-effort restore any still-active entry before stopping TiCDC or downstream TiDB.

## Process Ownership

### TiCDC process set

Replace the single `CdcServer` usage in `test_random_cdc` with `CdcChaosController::start(...)` that initially starts one TiCDC server.

Internally, model TiCDC instances as:

```text
CdcInstance {
    id: usize,
    server: CdcServer,
    data_dir: PathBuf,
    log_file: PathBuf,
}
```

`CdcServer::start` already chooses a unique local `--addr`, writes a config, runs `cdc server --newarch`, and waits through `/api/v2/status`. Scale-out can call the same constructor with a new `data_dir` and `log_file`.

The controller also needs to keep immutable start metadata once, outside each instance:

```text
cdc_bin: String
pd_endpoints: Vec<String>
log_level: String
config: CdcServerConfig
artifact_dir: PathBuf
next_instance_id: usize
active_api_index: usize
```

`CdcServerConfig` should derive `Clone` so each scale-out can reuse the same effective TiCDC config without reconstructing it from test switches. The process hot path is outside request handling, so cloning these small strings during rare chaos actions is acceptable.

Scale-in should randomly choose one instance only when the instance count is greater than `min_cdc_servers`. It should stop the selected instance and then wait until `/api/v2/captures` reports the expected count. If the stopped instance was the one used for API calls, the controller should switch `active_api_index` to a remaining healthy instance.

The active API endpoint must be selected before the stopped instance is removed from the vector, or the implementation must use `swap_remove` carefully and recompute `active_api_index`. The controller should always route `CdcCli` creation through the active healthy instance.

### Graceful TiCDC restart

Graceful restart should use the supervisor restart path with an explicit recovery-boundary hook:

```text
CdcServer::restart_gracefully_with_boundary(on_stopped)
    -> ChildSupervisorHandle::request_restart_with_boundary_for_test(on_stopped)
    -> wait_healthy()
```

This requires adding a method to `CdcServer` rather than exposing the raw supervisor handle. The method should log instance ID, address, data dir, and duration.

The existing `ChildSupervisorHandle::request_restart` proves that the supervisor can restart a child from its original `ProcessSpawnSpec`, preserving the same TiCDC address and command-line arguments. The CDC chaos implementation needs the same behavior plus a boundary hook after the old child exits and before the new child is spawned. Implement this as one supervisor command handled entirely by the watcher thread:

```text
SupervisorCmd::RestartWithBoundary { on_stopped, reply }
    -> stop_child(StopReason::Restart)
    -> on_stopped()
    -> spawn_child(existing ProcessSpawnSpec)
    -> set state Running and update pid
```

After the restart request returns, `CdcServer::restart_gracefully_with_boundary` must call `wait_healthy` and the chaos controller must wait for all affected changefeeds to become `normal`.

The restart must reuse the original TiCDC `--addr`; it must not allocate a replacement API port. Reusing the address can still hit a short OS-level rebind race if the old process has exited but the listener is not immediately reusable by the replacement process. The restart helper should treat an early child exit caused by address binding failure as a retryable restart failure inside a bounded retry window, then respawn with the same `ProcessSpawnSpec`. It must never silently switch to a new address, because callers may already hold `CdcCli` instances for the original endpoint. If the retry window expires, fail with the preserved address, instance ID, pid history, log file, last spawn/exit error, and elapsed retry duration.

### Brute TiCDC restart

The current `ChildSupervisorHandle` does not expose a direct force-kill restart. Add an explicit test-only brute restart method to `CdcServer` by storing enough spawn metadata to recreate the process:

```text
CdcServer::restart_brutally()
    -> request an expected SIGKILL restart through a supervisor-supported helper
    -> reap the expected signal exit without reporting unexpected child death
    -> spawn a replacement child with the same ProcessSpawnSpec
    -> wait_healthy()
```

The implementation should stay encapsulated in `components/test_cloud_server/src/ticdc.rs`. Avoid making tests manipulate process IDs directly.

Extending `ChildSupervisorHandle` is necessary for this behavior. Add a narrowly scoped test helper such as `request_force_restart_for_test`. It should send a new supervisor command to the watcher thread, send `SIGKILL` from inside the watcher, accept the resulting signal exit as caller-initiated, and then spawn a replacement child from the existing `ProcessSpawnSpec`. Do not kill the child from outside the supervisor watcher, because the current watcher treats unexpected child exit as a process failure.

The force-restart command should use the same boundary shape as graceful restart:

```text
SupervisorCmd::ForceRestartForTest { on_stopped, reply }
    -> send SIGKILL from the watcher
    -> wait/reap and validate the expected signal exit
    -> on_stopped()
    -> spawn_child(existing ProcessSpawnSpec)
    -> set state Running and update pid
```

This helper should not weaken normal supervision. Unexpected child exits must still fail fast in ordinary `Running` state, and graceful stop/restart should keep validating exit status as it does today.

The brute restart path has the same port-reuse requirement as graceful restart. After the expected `SIGKILL` is reaped and before the replacement process is considered running, the supervisor-owned helper should retry only the same original address on transient bind failures. It must not fall back to a fresh TiCDC port, and timeout diagnostics must include the original address, data dir, log file, and last observed child exit or bind error.

### Downstream TiDB restart

`LocalTidb` currently owns a supervised process and exposes `start`, `wait_healthy`, `init_gc_safe_point`, `conn_params`, and `stop`. Add a reusable restart-capable wrapper in `cdc_chaos.rs` instead of changing the public `LocalTidb` API broadly:

```text
RestartableLocalTidb {
    bin_path
    data_dir
    artifact_dir
    log_level
    current: LocalTidb
}
```

The implementation must preserve the downstream port across restart. Add `LocalTidb::start_with_ports` and keep `LocalTidb::start` as the convenience wrapper. Preserving the port avoids updating every changefeed sink URI after a downstream restart.

After restart, call `wait_healthy` and `init_gc_safe_point` again.

Port preservation is required, not optional. `LocalTidb::start` currently allocates a fresh MySQL port and status port, so `LocalTidb::start_with_ports` should be added as the minimal public API change. `RestartableLocalTidb` should allocate the two ports once during initial start, then reuse them for every restart. Reusing the status port also keeps logs and health checks easy to correlate.

The restart wrapper should stop the current process before starting the replacement and should never expose a half-restarted `LocalTidb` to callers. If the replacement fails to become healthy, the action should panic with the preserved ports, data dir, artifact dir, and log file in the message.

`LocalTidb::start_with_ports` must not fall back to fresh ports when the preserved MySQL or status port cannot be rebound immediately. Existing changefeeds embed the downstream MySQL endpoint in their sink URI, so switching ports would test a stale-sink failure instead of downstream recovery. The restart wrapper should use a bounded retry/backoff loop for the same preserved MySQL and status ports, covering both immediate spawn failures and early child exits caused by `address already in use`. If the retry window expires, panic with both preserved ports, the data dir, artifact dir, log file, last error, and elapsed retry duration.

## Wave Execution

The CDC chaos loop should run while TPCC workloads are running:

```text
start TPCC workloads
        |
while elapsed < test_duration:
    remaining = test_duration - elapsed
    chaos.run_one_wave(..., remaining)
        |
stop TPCC workloads
        |
final checkpoint wait and sync-diff
```

Each wave:

```text
sleep min(random wave interval, remaining workload time)
return without action if no workload time remains after the wave delay
select 1 or 2 distinct eligible chaos actions
log wave_id, selected actions, topology, keyspaces
if any selected action will open active chaos:
    suppress periodic sync-diff with skip_until(u64::MAX)
for each selected action:
    if action supports two-phase:
        start chaos and store ActiveChaos
    else:
        perform the complete action and wait recovery condition
if any ActiveChaos exists:
    sleep min(random active chaos duration, remaining workload time)
    restore all ActiveChaos entries
    capture release_ts after restore; for resume actions capture it immediately before resume
    call skip_until(max_release_ts) for every sync-diff worker
    wait recovery condition for each restored action
log wave completion and stats snapshot
```

Chaos starts are issued sequentially, but two-phase actions remain active together until the bounded overlap window ends. This simulates concurrent failures without running process-management code from multiple threads. Restore also runs sequentially so recovery boundaries, logs, and `skip_until` ordering stay deterministic.

The selected action count is random in `1..=min(max_actions_per_wave, eligible_action_count)`, so the default selects one or two actions. Use `choose_multiple` or shuffle a small stack-allocated action list. Do not allocate per-keyspace action objects on the hot TPCC path; all chaos selection happens in the control thread between workload batches.

Periodic sync-diff must not assert while active chaos is intentionally breaking the replication path. Use the existing `SyncDiffer::skip_until` API as a pause mechanism: call `skip_until(u64::MAX)` before the first disruptive `chaos_start`, then overwrite it with a real release timestamp after all active chaos has been restored. For changefeed resume, the release timestamp must be captured immediately before resume so replay-window compares stay suppressed. For TiKV-only active chaos, capture the release timestamp after the stopped node has been started again. This preserves the non-goal of not changing sync-diff semantics while preventing a background compare from racing the active outage.

If a complete action that normally calls `skip_until` runs while active chaos is open, it must not lower the `u64::MAX` suppression. Instead, record that action's recovery boundary locally and release sync-diff only once, after all active chaos has been restored, using the maximum recorded release timestamp. This keeps overlapping chaos from re-enabling periodic compares too early.

TiKV two-phase chaos is special because the existing `random_node_restart` helper combines delay, stop, and restart. Do not use that helper directly for two-phase mode. The test-provided `start_tikv_chaos` callback should instead choose a node, call `ServerCluster::stop_node_force`, and return an `ActiveTikvChaos` restore token that calls `ServerCluster::start_node` for the same node. A skipped TiKV start is logged but does not increment `tikv_two_phase_count`.

The wave must select only eligible actions:

- Scale out is eligible when TiCDC instance count is less than 3.
- Scale in is eligible when TiCDC instance count is greater than 1.
- TiKV stop/start is eligible while at least one TiKV node exists and no TiKV node is already active in the same wave.
- TiCDC restart is eligible while at least one TiCDC instance exists.
- Downstream TiDB restart is always eligible.
- Pause/resume changefeed is eligible when at least one changefeed exists.

## Chaos Actions

### Two-phase TiKV stop/start

Use the existing random restart behavior as the model, but split it into explicit start and restore phases:

```text
chaos_start:
    choose one TiKV node
    choose graceful or force stop
    stop_node_force(node_id, force)
    return ActiveTikvChaos { node_id, restore }

restore:
    start_node(node_id, |_, _| {})
    wait until helper returns
```

This preserves the current random-test restart shape from `tests/random/mod.rs:717` and `components/test_cloud_server/src/cluster.rs:384`, but avoids calling `random_node_restart` directly because that helper already combines delay, stop, and start. The CDC chaos driver must call a callback supplied by `test_random_cdc`; `components/test_cloud_server` must not import `tests/random` helpers or own `ServerCluster`.

Recovery condition: the restore callback returns after `ServerCluster::start_node` starts the node. Existing workload retry behavior and final `verify_cluster` remain the correctness checks.

If the start phase cannot choose a node or there is not enough remaining workload time to restore it safely, the callback should return `None`. A skipped TiKV chaos is logged but not counted.

### Scale out TiCDC

Start one new `CdcServer` instance with:

- new instance ID,
- new data directory,
- new log file,
- same CDC binary,
- same PD endpoints,
- same log level,
- same `CdcServerConfig`.

Wait for `/api/v2/status`, then query `/api/v2/captures` from any healthy instance until the number of captures reaches the instance count.

### Scale in TiCDC

Pick a non-required TiCDC instance randomly when more than one instance is alive. Stop it gracefully, remove it from the controller, then wait for `/api/v2/captures` to report the reduced count.

If capture drain is slow, fail with logs containing:

- removed instance ID and address,
- remaining instance addresses,
- last `/captures` response,
- elapsed time.

### Restart TiCDC gracefully

Pick one TiCDC instance randomly. Call `restart_gracefully`, wait for `/api/v2/status`, then wait for all keyspace changefeeds to return to `normal`.

This action should set `skip_until` before restart because the restarted capture may lose in-memory scheduling state and replay from persisted checkpoint.
Capture `resume_ts` after the instance is stopped and immediately before the restart begins its recovery wait, then call `skip_until(resume_ts)` for every sync-diff worker.

For graceful restart, `request_restart` currently stops and starts inside one supervisor call. To place the skip boundary correctly, `CdcServer::restart_gracefully_with_boundary` should accept a callback that runs after the old child exits and before the new child is spawned. The callback gets `resume_ts` from `ClusterClient::get_ts()` and calls `skip_until` on every `SyncDiffer` before the new process can serve recovery traffic.

This remains a complete action in the initial implementation. Do not expose a TiCDC process as `ActiveChaos` until the supervisor has a safe two-phase stop/restore API owned by the watcher thread.

### Restart TiCDC brutally

Pick one TiCDC instance randomly. Force kill and recreate it using the same data directory, log file, and command spec. Wait for `/api/v2/status`, then wait for all keyspace changefeeds to return to `normal`.

This action should set `skip_until` before restart for the same reason as graceful restart.
Capture `resume_ts` after the instance is force-stopped and immediately before recreating the process, then call `skip_until(resume_ts)` for every sync-diff worker.

The same boundary hook requirement applies here. The force-restart helper must run the skip callback after the expected `SIGKILL` is reaped and before the replacement child is spawned.

This remains a complete action in the initial implementation for the same reason as graceful restart. It can overlap with another two-phase action only if it is selected in the same wave after active chaos has already started, and the wave still restores all active chaos before returning.

### Restart downstream TiDB

Stop and restart the downstream `LocalTidb` with the same port and data directory. Wait for `/health`, then initialize the GC safe point again.

This action should set `skip_until` before the restart. Even though the changefeed is not explicitly paused, the MySQL sink can stall and then replay buffered events, so periodic sync-diff should ignore snapshots until after the restart boundary.
Capture `resume_ts` after the downstream process is stopped and immediately before starting it again, then call `skip_until(resume_ts)` for every sync-diff worker.

After downstream recovery, wait for every changefeed to be `normal`. A healthy TiDB process only proves the sink is reachable; it does not prove TiCDC has retried and cleared sink errors.

This remains a complete action in the initial implementation. Do not expose downstream TiDB as `ActiveChaos` until `LocalTidb::start_with_ports` exists and the restart owner can preserve the MySQL sink endpoint throughout stop and restore.

### Two-phase pause and resume changefeed

Pick one or all keyspace changefeeds. The simplest first implementation should pause and resume all changefeeds to keep the skip boundary uniform across all sync-diff workers:

```text
chaos_start:
    for each changefeed: POST pause
    wait each changefeed state == stopped
    return ActiveChaos::ChangefeedsPaused

restore:
    resume_ts = get_ts
    for each sync_differ: skip_until(resume_ts)
    for each changefeed: POST resume with {}
    wait each changefeed state == normal, pending, or warning
    wait each changefeed state == normal
```

The initial design should not use `overwrite_checkpoint_ts`. Resume should rely on TiCDC's persisted checkpoint behavior, matching `test_random_replication`. The `resume_ts` must be captured after all selected changefeeds are confirmed stopped and immediately before resume, not at the beginning of the wave.

The intermediate `pending` state can appear while TiCDC schedules work, and `warning` can appear while TiCDC retries recoverable errors. The helper should log pending/warning details from the query response, keep waiting until `normal`, and fail only when the state becomes `failed` or the timeout expires.

Pause and resume helpers should be added to `CdcCli` beside the existing create/query/delete helpers:

```text
pause_changefeed(changefeed_id)
resume_changefeed(changefeed_id)
wait_changefeed_stopped(changefeed_id)
wait_changefeed_normal_pending_or_warning(changefeed_id)
```

These helpers must use the same `changefeed_query_url` builder so changefeed IDs and keyspace names are URL-escaped consistently.

## Logging

Every chaos action must log both start and finish.

Minimum fields:

```text
wave_id
action
phase: chaos_start | restore | complete
target instance/node/keyspace/changefeed
cdc_instance_count
resume_ts, if set
restore_deadline, if active chaos
duration
counter value after success
last error or response body on timeout
```

Examples:

```text
info!("cdc chaos action start"; "wave" => wave_id, "action" => "cdc_scale_out", "count" => instance_count);
info!("cdc chaos action finished"; "wave" => wave_id, "action" => "cdc_scale_out", "counter" => stats.cdc_scale_out_count);
```

Two-phase actions should log both phase boundaries:

```text
info!("cdc chaos phase start"; "wave" => wave_id, "action" => "tikv_stop_start", "phase" => "chaos_start", "target" => node_id);
info!("cdc chaos phase finished"; "wave" => wave_id, "action" => "tikv_stop_start", "phase" => "restore", "target" => node_id, "counter" => stats.tikv_two_phase_count);
```

At the end of `test_random_cdc`, include CDC chaos stats in the existing success line:

```text
{} TEST SUCCEED: elapsed {:?},{:?}, keyspace_count {}, region_number {}, {:?}, cdc_chaos {:?}
```

This keeps the existing `WorkloadStats::collect()` output and adds explicit CDC chaos counters beside it.

## Test Integration Plan

### Setup changes

In `test_random_cdc`:

1. Replace `let cdc = CdcServer::start(...)` with `let mut cdc_chaos = CdcChaosController::start(...)`.
2. Use `cdc_chaos.cdc_cli(keyspace_name)` for create/query/delete operations.
3. Keep changefeed creation and sync-diff setup unchanged.
4. Build `Vec<CdcChangefeedRef>` from `cases` after changefeeds are created.

### Workload loop changes

Replace the passive sleep loop:

```text
while start_time.saturating_elapsed() < test_duration {
    sleep(1s)
}
```

with:

```text
while start_time.saturating_elapsed() < test_duration {
    let remaining = test_duration.saturating_sub(start_time.saturating_elapsed());
    cdc_chaos.run_one_wave(CdcChaosContext { ..., remaining_workload_time: remaining });
}
```

`run_one_wave` owns its sleep interval, matching existing random restart behavior.
The caller passes the remaining workload time so the driver can cap the sleep interval and return promptly when the test duration expires.

### Teardown changes

1. Stop sync-diff workers before deleting changefeeds, as today.
2. Restore any active chaos entries if the workload loop exits during an active wave.
3. Delete changefeeds through `cdc_chaos.cdc_cli(...)`.
4. Stop all TiCDC instances through `cdc_chaos.stop()`.
5. Stop downstream TiDB through the controller.
6. Print `cdc_chaos.stats()` in the `TEST SUCCEED` line.

## Recovery and Validation Rules

Each action must have a binary recovery condition:

```text
TiKV stop/start         stop observed before overlap; start_node returned during restore; final verify_cluster passes
TiCDC scale out         /status healthy and /captures count increased
TiCDC scale in          /captures count decreased and active API endpoint valid
TiCDC graceful restart  /status healthy and all changefeeds normal
TiCDC brute restart     /status healthy and all changefeeds normal
Downstream restart      /health healthy, GC safe point initialized, all changefeeds normal
Pause/resume            stopped observed before resume, normal observed after resume
```

For any wave with active chaos, restore is part of the wave's recovery condition. A wave is not complete until all active entries are restored or cleanup has attempted best-effort restore and reported the failure.

Timeout failures should include the last observed state:

- TiCDC `/status` or `/captures` response body for TiCDC topology failures.
- changefeed ID, keyspace, state, checkpoint, and error payload for changefeed waits.
- downstream MySQL/status ports and health URL for downstream restart failures.
- selected action list and wave ID for wave failures.
- active chaos resource key and restore deadline for two-phase failures.

All waits should use bounded timeouts from `CdcChaosConfig`; no action should wait indefinitely.

Final test validation remains:

- every TPCC workload exits cleanly,
- upstream TPCC checks pass,
- no active chaos remains,
- every changefeed checkpoint reaches `verify_ts`,
- every `SyncDiffer::must_wait_sync_to` passes,
- changefeeds are deleted,
- `verify_cluster` passes,
- success output includes both workload stats and CDC chaos stats.

## Acceptance Criteria

- `test_random_cdc` can run with CDC chaos enabled during the TPCC workload phase.
- No wave selects more than two chaos actions.
- No wave has more than two active chaos entries.
- Two-phase TiKV chaos stops a node in `chaos_start` and starts the same node in `restore`.
- Two-phase changefeed chaos pauses selected changefeeds in `chaos_start` and resumes the same changefeeds in `restore`.
- Every active chaos entry has a resource key, restore deadline, and deterministic restore path.
- TiCDC scale-out never exceeds three instances.
- TiCDC scale-in never goes below one instance.
- TiKV stop/start reuses the current random restart helper shape without calling the combined helper directly.
- Changefeed pause/resume calls `skip_until` before resume.
- Periodic sync-diff is suppressed while active chaos is intentionally open, then released with the real restore timestamp.
- TiCDC restart and downstream TiDB restart call `skip_until` before allowing periodic sync-diff to assert again.
- TiCDC restart and downstream TiDB restart retry transient same-port rebind failures inside a bounded window and never fall back to a fresh port.
- Every chaos action has an incrementing counter and logs target, wave, duration, and counter value.
- Final `TEST SUCCEED` output prints CDC chaos counters.
- The CDC chaos module lives under `components/test_cloud_server` and can be reused by other tests.

## Non-goals

- Do not add new workload types.
- Do not change sync-diff semantics beyond using the existing `skip_until` API.
- Do not add TiCDC API features.
- Do not test every TiCDC drain edge case; rely on final checkpoint and sync-diff validation for correctness.
- Do not introduce a generic chaos framework beyond the CDC chaos driver needed here.

## Implementation Order

1. Add pause/resume helpers to `CdcCli` with state waiters for `stopped`, `pending`, `warning`, and `normal`, because the current local helper only has create/query/delete/normal/checkpoint/remove operations.
2. Add `ActiveTikvChaos` and the internal `ActiveChaos` enum under `components/test_cloud_server/src/cdc_chaos.rs`.
3. Add `CdcChaosController` config, stats, resource-key checks, active-chaos duration handling, and best-effort restore-on-cleanup.
4. Wire `test_random_cdc` to provide `start_tikv_chaos`, using `ServerCluster::stop_node_force` for start and `ServerCluster::start_node` for restore.
5. Wire changefeed pause/resume into the two-phase wave path.
6. Keep TiCDC scale/restart and downstream TiDB restart as complete actions, reusing the previously described recovery checks.
7. Update the success summary to include CDC chaos stats.
8. Add targeted unit tests for config validation, resource-key conflict checks, wave action eligibility, counter increments, URL construction for pause/resume, and restore-on-cleanup behavior that does not require external binaries.
9. Run the targeted CDC random test with required binaries and inspect logs for phase/counter output.

## Resolved Implementation Details

Two implementation choices are fixed by the current codebase constraints:

- Brute TiCDC restart should extend `ChildSupervisorHandle` with a narrowly scoped expected-kill restart command. Keeping force-kill logic fully inside `CdcServer` would require killing the child outside the watcher and would be reported as an unexpected process failure.
- Downstream `LocalTidb` should gain `start_with_ports`, while `LocalTidb::start` remains the existing convenience wrapper. A lower-level duplicate spawn path in `RestartableLocalTidb` would copy TiDB launch logic and risk configuration drift.

Both choices preserve the public test helper surface and avoid exposing raw process management to `test_random_cdc`.
