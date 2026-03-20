# LocalProvider Process Watcher Design

## Summary

`LocalProvider` in `components/replication_worker/src/provisioned.rs` starts three
local test processes:

- `rep-pd`
- `rep-cdc`
- `rep-tidb`

The current implementation has no runtime watcher. It only notices process
problems during startup health checks, `restart_local_pd()`, or `destroy()`. It
also cannot reliably distinguish:

- a child that was already dead before a stop request, from
- a child that exited because of the stop request

That can hide real failures and can misclassify exits.

The preferred design is:

- one supervisor thread for one child
- install `tikv_util::set_panic_hook(false, ...)` before starting `LocalProvider`
- immediate process-wide termination for unexpected exits
- immediate process-wide termination for stop-time errors as well
- no special-case acceptance of TiCDC exit code `1`

Compared with the first draft, this version keeps the same high-level direction
but tightens the implementation in five places that matter for correctness:

1. stop/restart is bounded by a timeout instead of blocking forever in `wait()`
2. `destroy()` can fail fast without orphaning sibling children
3. supervisor failures are modeled explicitly instead of only as exit-status
   mismatches
4. helper boundaries are designed so the logic can be unit-tested without
   killing the whole test process
5. the remaining kernel-level race around `try_wait()` + `SIGTERM` is documented
   explicitly instead of being presented as fully eliminated

## Background

`LocalProvider` is test-only code behind `testexport`. It is exported from
`components/replication_worker/src/lib.rs:51-55` and is currently used only by
`tests/random/test_replication.rs`.

Key call sites:

- startup: `tests/random/test_replication.rs:78-94`
- use PD/CDC endpoints: `tests/random/test_replication.rs:223-229`
- restart local PD once: `tests/random/test_replication.rs:414-416`
- destroy provider during teardown: `tests/random/test_replication.rs:612-615`

Provisioned mode in replication worker expects external PD and CDC addresses and
therefore treats the local PD/CDC/TiDB processes as test harness
infrastructure, not as part of the replication worker core:

- keyspace service creation: `components/replication_worker/src/worker.rs:1960-1969`
- explicit CDC HTTP check happens later in add-keyspace flow:
  `components/replication_worker/src/worker.rs:1982-1990`

That late CDC check is exactly why runtime exit watching matters: `LocalProvider`
currently starts CDC at provider startup, but the first explicit CDC readiness
probe may happen much later.

## Current Behavior

`LocalProvider` currently stores raw `Child` handles directly:

- `components/replication_worker/src/provisioned.rs:97-111`

Startup:

- spawns PD, CDC, TiDB: `components/replication_worker/src/provisioned.rs:139-214`
- waits only for PD and TiDB health: `components/replication_worker/src/provisioned.rs:144-152`

Shutdown and restart:

- `kill_process()` sends `SIGTERM`, then blocks in `wait()`:
  `components/replication_worker/src/provisioned.rs:257-272`
- `destroy()` stops `cdc -> pd -> tidb`:
  `components/replication_worker/src/provisioned.rs:275-286`
- `restart_local_pd()` stops PD, spawns a new PD, then sleeps one second:
  `components/replication_worker/src/provisioned.rs:289-295`

TiCDC still has a stop-time exception today:

- `components/replication_worker/src/provisioned.rs:264-267`

That exception is obsolete for the new requirement. TiCDC exit code `1` is no
longer allowed on intentional stop.

## Problems In The Current Code

### No runtime detection

After `start()` succeeds, `LocalProvider` does not watch any child. If
`rep-pd`, `rep-cdc`, or `rep-tidb` exits unexpectedly, the failure is invisible
until some later API call touches that child.

This is most visible for CDC:

- `LocalProvider::start()` does not wait for CDC readiness:
  `components/replication_worker/src/provisioned.rs:139-152`
- the first explicit CDC status check is much later in add-keyspace flow:
  `components/replication_worker/src/worker.rs:1987-1990`

### Stop-time misclassification

`kill_process()` sends `SIGTERM` before checking whether the child has already
exited:

- `components/replication_worker/src/provisioned.rs:257-272`

That loses the only fact that matters for correct classification: whether the
process was still running when the stop request began.

As a result:

- an already-dead child can be mistaken for a clean intentional stop
- the current CDC exit-code exception can suppress a real earlier failure

### Stop can block forever

`kill_process()` uses `child.wait()` directly after `SIGTERM`.

If one child ignores `SIGTERM`, is stuck in an uninterruptible state, or never
reaches its graceful shutdown path, `destroy()` or `restart_local_pd()` can hang
forever instead of failing fast.

For this design, an unbounded stop wait is not acceptable. Stop-time failures
must surface as fatal errors.

### Incomplete failure model

`ProcessFailure` in the first draft only covered exit status. That is too narrow
for the actual implementation needs.

The watcher and public API also need to report:

- `SIGTERM` delivery failures
- `wait()` / `try_wait()` failures
- stop timeout followed by forced kill
- spawn failure during PD restart
- command-channel or watcher-join failures

Without an explicit failure taxonomy, error handling becomes ad hoc and the
panic messages become inconsistent.

### Wrong ownership model for a watcher

The current public child fields:

- `components/replication_worker/src/provisioned.rs:107-109`

are incompatible with a correct watcher design. `wait()`, `try_wait()`, restart,
and signal delivery must have a single owner per child, otherwise teardown and
restart races become unavoidable.

### Parent exit can orphan remaining children

The panic hook used by TiKV terminates the process with `abort()` or `libc::_exit(1)`:

- `components/tikv_util/src/lib.rs:616-675`

That is the correct fail-fast behavior, but `_exit(1)` skips normal Rust drop
logic. If the parent exits immediately after one child failure, any still-running
sibling child processes can be orphaned unless process creation adds an explicit
parent-death safeguard.

## Goals

- Treat any unexpected child exit as fatal, even if the exit code is `0`.
- Treat any intentional stop with non-zero exit status as fatal.
- Remove the TiCDC exit-code `1` exception.
- Install the global panic hook before starting `LocalProvider`.
- Prefer immediate process-wide termination once a fatal unexpected exit is confirmed.
- Prefer immediate process-wide termination for stop-time errors as well.
- Avoid false positives during `destroy()` and `restart_local_pd()`.
- Keep the implementation local and simple.

## Non-Goals

- Changing how tests call `LocalProvider`.
- Adding async process supervision.
- Turning `LocalProvider` into a reusable process-management framework.
- Adding stronger CDC readiness logic beyond exit watching.

## Feasibility And Constraints

This design is feasible in the current repository for four reasons.

1. `LocalProvider` is test-only (`#[cfg(feature = "testexport")]`), so Unix-only
   process control is acceptable.
2. The current public control surface is synchronous and uses `&mut self`
   (`start`, `destroy`, `restart_local_pd`), so there is no need to support
   concurrent external commands.
3. The number of supervised children is fixed at three. One OS thread per child
   is operationally cheap and much simpler than a shared event loop.
4. This code is off the replication worker hot path. Steady-state supervision is
   one `try_wait()` per child per poll interval and does not add meaningful CPU,
   allocation, or copying overhead to the actual data path.

## Design

### High-level structure

Use one supervisor thread per child process.

```text
+-----------------------------+
| LocalProvider               |
| - pd handle                 |
| - cdc handle                |
| - tidb handle               |
+-----------------------------+
      |              |              |
      v              v              v
+-------------+ +-------------+ +-------------+
| Pd watcher  | | Cdc watcher | | Tidb watcher|
| owns Child  | | owns Child  | | owns Child  |
+-------------+ +-------------+ +-------------+
```

Properties:

- each watcher owns exactly one `Child`
- only that watcher may call `try_wait()`, `wait()`, or send signals for that child
- `LocalProvider` communicates with watchers through command channels
- fatal paths use `panic!()` with a fully formatted string message
- process-wide termination relies on the panic hook being installed before provider startup

This keeps ownership obvious and avoids central cross-child state machines.

### Ownership and invariants

`LocalProvider` must stop owning raw `Child` values after startup. The child
should be moved into the watcher thread immediately after spawn.

Required invariants:

- `LocalProvider` stores `Option<ChildSupervisorHandle>`, not `Option<Child>`
- a watcher thread is created immediately for each spawned child; there is no
  post-spawn period where a long-lived child exists without an owner
- `restart_local_pd()` is only valid while a PD supervisor handle exists
- `start()` is one-shot for a fresh provider instance; calling it twice is a
  programming error
- `destroy()` remains best-effort idempotent only when all handles are already
  absent; otherwise it consumes the existing handles

These invariants match current usage in `tests/random/test_replication.rs` and
keep the implementation simple.

### Panic hook must be installed before provider startup

The workspace test profile uses unwind panic:

- `Cargo.toml:446-472`

A panic in a detached watcher thread does not reliably terminate the whole test
process immediately unless the global panic hook has already been installed.

The preferred approach is to install the hook in
`tests/random/test_replication.rs` before `LocalProvider` is started.
`tests/random/test_upgrade.rs:49-54` already follows that pattern.

Recommended order in `test_random_replication`:

1. call `init_logger()`
2. create `rep_dir`
3. call `tikv_util::set_panic_hook(false, rep_dir.to_str().unwrap())`
4. start the tokio runtime
5. then start `LocalProvider`

Rationale:

- `LocalProvider` is started before cluster startup in
  `tests/random/test_replication.rs:78-110`
- TiKV server setup installs its own panic hook later in
  `components/cloud_server/src/tikv_server.rs:558-573`
- the early hook closes the timing window where local provider watchers already
  exist but the later TiKV hook has not yet been installed

Later TiKV server setup may overwrite the hook, and that is fine. The only
requirement here is that the early window is already fail-fast.

### Add parent-death hardening when spawning child processes

Each spawned child should set a parent-death signal in `pre_exec` on Unix:

- `PR_SET_PDEATHSIG = SIGKILL`

Purpose:

- watcher-triggered panic terminates the parent process via `_exit(1)`
- `_exit(1)` skips normal Rust cleanup
- `PR_SET_PDEATHSIG` ensures that any still-running local PD/CDC/TiDB child is
  killed automatically when the parent dies abruptly

This is not the primary supervision mechanism. It is only a safety net to avoid
orphaned test helper processes when fail-fast termination happens before
`destroy()` can stop the remaining siblings.

### Data model

#### `LocalProvider`

`LocalProvider` should keep:

- immutable config, paths, ports, and `SecurityManager`
- `pd: Option<ChildSupervisorHandle>`
- `cdc: Option<ChildSupervisorHandle>`
- `tidb: Option<ChildSupervisorHandle>`

The raw child fields should no longer be public and should no longer exist as
direct struct members.

#### `ChildSupervisorHandle`

Each handle should contain:

- `kind: ProcessKind`
- `tx: std::sync::mpsc::Sender<SupervisorCmd>`
- `join: std::thread::JoinHandle<()>`
- `log_file: PathBuf`

The handle should expose small synchronous helpers such as:

- `request_stop(reason) -> Result<(), ProcessFailure>`
- `request_restart() -> Result<(), ProcessFailure>`
- `join(self) -> Result<(), ProcessFailure>`

`LocalProvider` stays thin and does not manipulate channels directly.

#### `ChildSupervisor`

Each watcher thread should own:

- `kind: ProcessKind`
- `child: Child`
- `state: ChildState`
- immutable process-specific spawn config
- `log_file: PathBuf`
- `poll_interval: Duration`
- `stop_timeout: Duration`

A separate immutable `ProcessSpawnSpec` is preferable to storing a raw `Command`
because restart only needs reproducible spawn inputs, not a previously mutated
builder.

#### Enums

```text
ProcessKind = Pd | Cdc | Tidb

ChildState =
  Running
  Stopping { reason: StopReason }

StopReason = Destroy | Restart

SupervisorCmd =
  Stop { reason: StopReason, reply: SyncSender<Result<(), ProcessFailure>> }
  Restart { reply: SyncSender<Result<(), ProcessFailure>> }   // PD only
```

#### Failure model

Use a structured error type instead of ad hoc strings.

```text
ProcessFailure {
  kind: ProcessKind,
  pid: Option<u32>,
  log_file: PathBuf,
  failure: ProcessFailureKind,
}

ProcessFailureKind =
  UnexpectedExit { status: ObservedExit }
  BadStopExit { reason: StopReason, status: ObservedExit }
  StopTimeout { reason: StopReason, timeout: Duration }
  SpawnFailed { error: String, command: String }
  SignalFailed { reason: StopReason, signal: String, error: String }
  WaitFailed { op: &'static str, error: String }
  ChannelClosed { op: &'static str }
  JoinFailed { op: &'static str }

ObservedExit =
  Code(i32)
  Signal(i32)
  Unknown
```

Notes:

- `pid` is optional because spawn failure has no child PID yet.
- `ObservedExit` should be derived with `ExitStatus::code()` and
  `std::os::unix::process::ExitStatusExt::signal()`.
- `panic!()` must format this as a `String`. Do not use `panic_any`, because the
  current panic hook logs non-string payloads only as `Box<Any>`.

### Exit classification rules

Classification depends on the watcher state and on whether `SIGTERM` was
successfully issued.

```text
             +----------------------+
             |      Running         |
             +----------------------+
                  |           |
     unexpected   |           | stop requested
       exit       |           v
                  |    +----------------------+
                  |    |      Stopping        |
                  |    +----------------------+
                  |           |
                  v           v
          +----------------+  +--------------------+
          | Failed         |  | validate exit code |
          | UnexpectedExit |  +--------------------+
          +----------------+      |          |
                                  | ok       | bad
                                  v          v
                            +-----------+  +------------------+
                            | Stopped   |  | Failed           |
                            | expected  |  | BadStopExit      |
                            +-----------+  +------------------+
```

Rules:

1. Any exit observed while state is `Running` is fatal.
2. This includes exit code `0`.
3. A stop or restart request must check `try_wait()` before sending `SIGTERM`.
4. If that pre-stop `try_wait()` returns `Some(status)`, the child already exited
   before the stop path took ownership of the transition. That is fatal
   `UnexpectedExit`, not a successful stop.
5. The watcher may transition to `Stopping { ... }` only after `SIGTERM` is
   sent successfully.
6. Any exit observed while state is `Stopping` is validated as an intentional
   stop and must satisfy `status.success()`.
7. TiCDC exit code `1` is not allowed. There is no exception.
8. Stop wait is bounded. If the child does not exit before `stop_timeout`, the
   watcher sends `SIGKILL`, reaps the child, and reports `StopTimeout` as fatal.
9. `SIGKILL` after timeout is cleanup only. It does not convert the failure into
   success.

Allowed intentional-stop policy:

- `rep-pd`: `status.success()`
- `rep-cdc`: `status.success()`
- `rep-tidb`: `status.success()`

#### Residual race that is intentionally accepted

With portable `std::process::Child` plus `kill(2)`, one narrow race remains:

1. `try_wait()` returns `None`
2. the child exits immediately after that check
3. the child becomes a zombie before `SIGTERM` is issued
4. on Linux, `kill(pid, SIGTERM)` can still succeed against that zombie

In that window, a later successful exit status can be observationally
indistinguishable from a graceful signal-driven exit. Fully removing that race
would require Linux-specific pidfd-based supervision or a more invasive process
wrapper.

This design does **not** add pidfd-specific machinery. The reason is deliberate:
`LocalProvider` is test-only, the child count is fixed at three, and the simpler
watcher design is preferred. The design still closes the much larger and more
common misclassification gap for children that are already dead before stop-time
handling begins.

### Startup sequence

`start(timeout)` should proceed in this order:

1. assert that no supervisor handles are already present
2. spawn PD and immediately create the PD watcher thread
3. spawn CDC and immediately create the CDC watcher thread
4. spawn TiDB and immediately create the TiDB watcher thread
5. keep the current PD and TiDB health waits

Important details:

- keep the existing start order `pd -> cdc -> tidb`
- create each watcher immediately after its child is spawned; do not first store
  the raw child in `LocalProvider`
- each watcher should call `poll_child()` once before entering the main timeout
  loop so very short-lived failures are noticed without an initial full poll delay
- startup health wait behavior remains unchanged: PD and TiDB are checked here,
  CDC still relies on later HTTP probing in add-keyspace flow

If any child exits unexpectedly during startup, its watcher panics immediately.
Because the global panic hook is already installed, the process terminates
without waiting for a later API boundary.

### Watcher loop

Each watcher uses `std::sync::mpsc` plus `recv_timeout()`.

Recommended constants:

- `POLL_INTERVAL`: `100ms`
- `STOP_POLL_INTERVAL`: `50ms`
- `STOP_TIMEOUT`: fixed small value such as `10s`

The exact values can be constants in `provisioned.rs`. They are cold-path test
infrastructure settings, not end-user config.

Loop shape:

1. `poll_child()`
2. `recv_timeout(POLL_INTERVAL)` for one command
3. on timeout, continue
4. on command, handle it synchronously
5. on channel disconnect while still `Running`, panic because the owner vanished
   without an explicit stop

The watcher thread should be named, for example:

- `rep-proc-pd`
- `rep-proc-cdc`
- `rep-proc-tidb`

That makes panic-hook logs much easier to read because the hook logs the current
thread name.

### Stop command algorithm

`stop_child(reason)` should be implemented inside the watcher thread, because the
watcher is the only owner of the `Child`.

Algorithm:

1. call `child.try_wait()`
2. if it returns `Some(status)`, return `UnexpectedExit`
3. if it returns `None`, continue
4. send `SIGTERM`
5. if `SIGTERM` returns an error:
   - `ESRCH`: attempt to reap with `wait()` and report `UnexpectedExit`
   - any other error: report `SignalFailed`
6. set `state = Stopping { reason }`
7. loop on `try_wait()` with `STOP_POLL_INTERVAL` until deadline
8. if exit is observed, validate `status.success()`
9. if the deadline expires:
   - send `SIGKILL` best-effort
   - reap best-effort with `wait()`
   - return `StopTimeout`
10. if stop succeeds, return `Ok(())`

Two key points:

- never use blocking `child.wait()` as the normal stop path
- timeout is a fatal error even if the later forced kill succeeds

### Restart command algorithm

Only PD supports restart.

Algorithm:

1. run the stop algorithm with `StopReason::Restart`
2. if stop fails, return the failure and do not spawn a replacement
3. spawn a fresh PD child from the stored immutable spawn spec
4. on spawn failure, return `SpawnFailed`
5. replace `self.child` with the new child
6. set `state = Running`
7. return success

Properties:

- the old PD is fully reaped before the new PD is spawned
- there is never more than one live PD `Child` for the watcher
- `restart_local_pd()` preserves the current one-second sleep after successful
  restart, so test timing does not change unexpectedly

### Public API behavior

#### `start(timeout)`

Behavior:

- spawn all three children under supervisors
- keep the existing PD and TiDB health waits
- panic immediately on any fatal startup failure

This closes the gap where CDC dies immediately after spawn but before add-keyspace
reaches its CDC HTTP status check.

#### `restart_local_pd()`

`restart_local_pd()` talks only to the PD watcher.

Behavior:

1. require that the PD supervisor handle exists
2. send `Restart` to the PD watcher
3. if the watcher returns a fatal `ProcessFailure`, panic immediately with the
   formatted message
4. otherwise sleep one second, as today, and return `Ok(())`

The method should keep its existing public signature so test call sites do not
change.

#### `destroy()`

Keep the existing stop order `cdc -> pd -> tidb`, but execute it through the
supervisor handles.

Behavior:

1. take the CDC handle, request `Stop { Destroy }`, then join that watcher
2. take the PD handle, request `Stop { Destroy }`, then join that watcher
3. take the TiDB handle, request `Stop { Destroy }`, then join that watcher
4. return `Ok(())` if all three succeed

On the first fatal reply or join failure:

- format the `ProcessFailure`
- panic immediately
- rely on `PR_SET_PDEATHSIG` to kill any remaining sibling child processes when
  the parent exits

This sequential stop order is intentionally simpler than a fan-out/fan-in
teardown protocol, and with parent-death hardening it is sufficient.

### Error message format

Suggested message shape:

```text
local provider process failure:
- process: rep-cdc
- pid: 12345
- failure: unexpected exit with code 1
- log_file: /tmp/.../cdc-1.log
```

For stop-time failures:

```text
local provider process failure:
- process: rep-pd
- pid: 12345
- failure: destroy timed out after 10s; forced SIGKILL
- log_file: /tmp/.../rep-pd-1.log
```

Requirements:

- distinguish unexpected exit from bad exit during destroy or restart
- show signal form when available
- include stop reason when relevant
- include log file path
- include command text for spawn failures
- use stable process names: `rep-cdc`, `rep-pd`, `rep-tidb`

Because the design is intentionally fail-fast, error reporting is optimized for
one decisive failure, not full multi-error aggregation.

### Implementation notes

#### Keep the code local

This logic should stay in `components/replication_worker/src/provisioned.rs`. It
is test-only and should not become a generic process-management utility.

#### Remove the obsolete CDC exception

Delete the current special case:

- `components/replication_worker/src/provisioned.rs:264-267`

Intentional stop validation for CDC should become the same as PD and TiDB:

- success only

#### Factor helpers for testability

The thread wrapper should be thin. Put the actual logic in helpers that return
`Result<_, ProcessFailure>`.

Recommended helpers:

- `spawn_pd_supervisor() -> ChildSupervisorHandle`
- `spawn_cdc_supervisor() -> ChildSupervisorHandle`
- `spawn_tidb_supervisor() -> ChildSupervisorHandle`
- `spawn_child(spec) -> Result<Child, ProcessFailure>`
- `poll_child(&mut self) -> Result<(), ProcessFailure>`
- `stop_child(&mut self, reason) -> Result<(), ProcessFailure>`
- `restart_child(&mut self) -> Result<(), ProcessFailure>`
- `observe_exit(status) -> ObservedExit`
- `format_failure(&ProcessFailure) -> String`

This separation matters for unit tests: the helpers can be tested directly
without installing the global panic hook or letting a background thread call
`_exit(1)`.

## Test Plan

The supervision logic should have focused unit tests that do not require real
PD, CDC, or TiDB binaries.

### Test style

Use small Unix shell commands such as `sh -c 'exit 0'` or
`sh -c 'trap "exit 0" TERM; sleep 60'` as stand-ins. This code already depends
on Unix signals through `nix`, so Unix-only process tests are acceptable here.

### Unit-test the helper layer, not the panic hook

Most tests should exercise helper methods that return `ProcessFailure`, for
example `poll_child()` and `stop_child()`. That avoids killing the whole cargo
process.

### Required helper-level cases

1. Unexpected exit with code `0` is fatal.
2. Unexpected exit with code `1` is fatal for CDC.
3. Intentional stop with code `0` is accepted.
4. Intentional stop with code `1` is rejected for CDC.
5. Intentional stop with code `1` is rejected for PD.
6. Intentional stop with code `1` is rejected for TiDB.
7. Child already exited before `destroy()` is still reported as unexpected.
8. Stop timeout reports fatal failure and performs best-effort `SIGKILL`.
9. `restart_local_pd()` stop phase does not report a false error for the normal
   PD stop/restart path.
10. Restart spawn failure is reported as `SpawnFailed`.
11. Channel disconnect / join failure is treated as fatal.
12. `test_random_replication` installs `set_panic_hook(false, ...)` before
    starting `LocalProvider`.

### One subprocess integration test is still valuable

To verify the true fail-fast path, add one subprocess-style integration test
that runs in a separate process:

1. install the panic hook
2. start `LocalProvider`
3. kill `rep-cdc` out of band
4. assert that the subprocess exits immediately with the watcher failure summary

This should be a subprocess test, not an ordinary in-process unit test, because
successful behavior intentionally terminates the process.

## Performance And Complexity

This change does not affect the replication worker data path.

Steady-state supervision cost is:

- three OS threads total
- one `try_wait()` per child per poll interval
- no per-iteration heap allocation on the success path
- no additional copies of WAL or CDC data

That is acceptable for test-only infrastructure and is much simpler than adding
an async runtime or shared supervisor state machine.

## Rollout

Recommended order:

1. install `set_panic_hook(false, ...)` early in `test_random_replication`
2. hide the raw child fields from `LocalProvider`
3. add child spawn hardening (`PR_SET_PDEATHSIG`) and immutable spawn specs
4. add one watcher thread per child plus helper-layer failure modeling
5. rewrite `destroy()` and `restart_local_pd()` to use supervisor commands
6. remove the obsolete CDC exit-code `1` exception
7. add focused unit tests and one subprocess fail-fast test

## Expected Outcome

After this change:

- any unexpected child exit becomes a fatal test failure
- the installed panic hook guarantees watcher-thread panic becomes immediate
  process exit
- stop-time failures also terminate the process immediately
- TiCDC exit code `1` is no longer treated as expected
- `destroy()` and `restart_local_pd()` no longer misclassify already-dead
  children in the common case
- stop and restart no longer block forever on a non-exiting child
- abrupt parent termination no longer leaves local PD/CDC/TiDB helper processes
  running in the background
- the remaining narrow kernel race is documented explicitly rather than hidden
