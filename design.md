# Parallel Design for `TxnFileLockResolverRunner`

## Background

Active txn-file lock resolve is a best-effort background action triggered by
leader-local split paths in `peer_fsm` when an old txn-file lock blocks
progress.

That split-side behavior already exists today:

- Ask-split path:
  - `components/rfstore/src/store/peer_fsm.rs:1551-1569`
- Validate-split path:
  - `components/rfstore/src/store/peer_fsm.rs:1760-1787`
- Threshold gating, lock reconstruction, and scheduling:
  - `components/rfstore/src/store/peer_fsm.rs:3206-3399`

Region-level dedup also already exists today:

- `TxnFileLockResolveScheduler` inserts the region into `inflight_regions`
  before handing the task to the worker, and removes it on `finish()`:
  - `components/rfstore/src/store/worker/txn_file_lock_resolve.rs:59-135`

The worker queue is already bounded, which is important for memory safety under
burst scheduling:

- Worker creation:
  - `components/cloud_server/src/tikv_server.rs:774-788`

The current runner reuses the normal online resolve-lock path:

- It lazily builds a Tokio runtime and a `tikv_client::TransactionClient`:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:62-76`
- It resolves locks inline by calling `runtime.block_on(txn_client.resolve_locks(...))`:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:79-98`
- It uses `caller_start_ts = 0`, matching the existing server-side precedent in
  replication worker:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:88-96`
  - `components/replication_worker/src/lib.rs:656-663`

The `tikv_client::resolve_locks` path is the correct behavior to reuse here.
It checks transaction status for each encountered lock and then issues normal
`ResolveLock` requests with region retry/backoff. That means active resolve does
not need to reimplement lock resolution logic; it only needs to feed the lock
set into the existing client flow.

One more repo detail matters for the execution model:

- `LazyWorker` only decrements its pending-task gauge after
  `Runnable::run()` returns:
  - `components/tikv_util/src/worker/pool.rs:544-552`
- The generic worker metric is explicitly defined as
  "pending + running tasks":
  - `components/tikv_util/src/worker/metrics.rs:7-18`

This means where the concurrency wait happens changes both observability and
buffering semantics.

## Current Limitation

`TxnFileLockResolverRunner` is fully serialized today:

- It builds a `current_thread` Tokio runtime:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:62-65`
- It runs `TransactionClient::resolve_locks` via `runtime.block_on(...)`
  inside the worker thread:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:79-98`
- The region in-flight guard is scoped to `Runnable::run()`:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:105-106`

This means:

1. Only one resolve task executes at a time for the whole store.
2. The worker thread is occupied for the full resolve duration.
3. The current `finish_guard` placement becomes incorrect if the task body is
   moved to `runtime.spawn`, because `run()` would return before the spawned
   future finishes.

There are also two repo constraints that the implementation must respect:

1. The resolver runner is created before `RfstoreConfigManager` exists:
   - runner construction:
     - `components/cloud_server/src/tikv_server.rs:774-788`
   - node start:
     - `components/cloud_server/src/tikv_server.rs:1064-1077`
   - config manager registration:
     - `components/cloud_server/src/tikv_server.rs:1114-1119`
2. `RfstoreConfigManager` currently calls `self.config.update(...)` directly and
   does not perform semantic validation for new online fields:
   - `components/rfstore/src/store/config_manager.rs:39-67`

## Goals

- Resolve locks in parallel across regions.
- Keep concurrency hard-limited.
- Make the concurrency limit online configurable.
- Preserve existing region-level dedup semantics.
- Reuse the existing bounded worker queue and best-effort error handling.

## Non-Goals

- No per-region parallelism. Region dedup stays unchanged.
- No new retry policy beyond the existing `tikv_client::resolve_locks` backoff.
- No extra task queue beyond the existing `LazyWorker`.

## Key Constraints

The implementation should keep the following invariants:

1. `TxnFileLockResolveScheduler::schedule()` remains the only place that marks a
   region in flight, and each scheduled region must be finished exactly once.
2. `LazyWorker` remains the only intentional buffering layer. Tasks should not
   be moved into an unbounded second queue owned by the Tokio runtime.
3. Online limit decreases must not swap out the semaphore instance and must not
   cancel already-running resolves.
4. The hot path should avoid unnecessary allocations and copies. Task lock
   vectors should be moved into the spawned future and converted in place.

## Proposed Design

### 1. Add a New Online Config

Add a new `raftstore` config field:

- Name: `txn_file_lock_active_resolve_concurrency`
- Online config key: `raftstore.txn-file-lock-active-resolve-concurrency`
- Type: `usize`
- Default: `1`
- Validation: must be `>= 1`

Reason for default `1`:

- It preserves current behavior after upgrade.
- Parallelism becomes an explicit operational choice.
- Active resolve can already be disabled with the existing threshold set to `0`,
  so concurrency does not need a special `0 = disabled` meaning.

The existing threshold remains unchanged and keeps its current meaning:

- `threshold` decides whether a task should be scheduled.
- `concurrency` decides how many scheduled tasks may execute at once.

Validation must happen in two places:

1. Startup validation in `components/rfstore/src/store/config.rs:699-960`.
   Add an explicit `>= 1` check there so invalid static config is rejected
   before boot.
2. Online validation in `RfstoreConfigManager::dispatch()`
   (`components/rfstore/src/store/config_manager.rs:39-67`).
   The current manager does not call `Config::validate()`, so the new field must
   be checked explicitly before side effects are applied.

### 2. Introduce a Shared Limiter Object

Add a small shared type in
`components/rfstore/src/store/worker/txn_file_lock_resolve.rs` and re-export it
through `store::worker` / `store`:

```text
TxnFileLockResolveLimiter
  - semaphore: Arc<tokio::sync::Semaphore>
  - state: Mutex<LimiterState>

LimiterState
  - configured_limit: usize
  - shrink_debt: usize

TxnFileLockResolvePermit
  - permit: Option<OwnedSemaphorePermit>
  - limiter: TxnFileLockResolveLimiter
```

`LimiterState` is the single source of truth for the target concurrency:

- `configured_limit` is the current target value exposed by config.
- `shrink_debt` is the number of permits that still need to be retired after a
  limit decrease.

`update_limit()` and permit-drop both touch `shrink_debt`, so they must share
the same mutex-protected state. Without that shared state, concurrent config
updates and permit releases can overshoot the target limit.

#### Why one long-lived semaphore

Do not replace the semaphore instance on config change.

If the semaphore were swapped:

- already-running tasks would still hold permits on the old semaphore,
- new waiters would wait on the new semaphore,
- releases from old tasks would not wake new waiters.

That would make decreases and increases incorrect under load.

Keeping one semaphore for the whole runner lifetime avoids this class of bugs.

#### Acquire path

`acquire()` should be:

```text
semaphore.clone().acquire_owned().await -> TxnFileLockResolvePermit
```

No extra bookkeeping is needed on acquire itself. All resize logic lives in
`update_limit()` and in the permit wrapper's `Drop`.

#### Update behavior

The update algorithm should be exact and monotonic.

Increase (`new_limit > old_limit`):

1. Let `delta = new_limit - old_limit`.
2. Cancel as much pending `shrink_debt` as possible.
3. If `delta` is larger than the canceled debt, add the remainder with
   `semaphore.add_permits(...)`.
4. Set `configured_limit = new_limit`.

Decrease (`new_limit < old_limit`):

1. Let `delta = old_limit - new_limit`.
2. Retire immediately idle permits first by repeatedly calling
   `try_acquire_owned()` and `forget()`.
3. If `delta` is still non-zero after all idle permits are retired, add the
   remainder to `shrink_debt`.
4. Set `configured_limit = new_limit`.

Use repeated single-permit retirement instead of `try_acquire_many_owned()`.
The resize path is not hot, and the single-permit loop is simpler and avoids
partial-acquire complexity.

#### Permit drop behavior

When a task finishes, the permit wrapper decides whether the permit should be
returned or retired:

```text
drop permit wrapper:
    lock limiter.state
    if shrink_debt > 0:
        shrink_debt -= 1
        permit.forget()
    else:
        drop(permit)   // normal semaphore release
```

This is what makes decreases correct while tasks are already running.

#### Metrics owned by the limiter

The limiter should update:

- `tikv_rfstore_txn_file_active_resolve_concurrency_limit`
  - current configured target

That gauge should be initialized at construction time and updated inside
`update_limit()` while holding the same state lock that updates
`configured_limit`.

### 3. Change the Runner Execution Model

`TxnFileLockResolverRunner` should switch from "resolve inline" to
"ensure init, acquire permit, then spawn".

#### Runtime

Replace `new_current_thread()` with a lazily created fixed-size
multi-thread Tokio runtime.

Recommended runtime setup:

- `Builder::new_multi_thread()`
- `worker_threads(2)`
- `thread_name("txn-file-lock-resolve")`
- `enable_all()`

Why fixed size and not tied to the config limit:

- the task body is mostly async gRPC + timer work, not CPU-bound work,
- the semaphore, not the runtime, defines the correctness contract,
- online config changes should not require rebuilding the runtime.

Two threads are enough to avoid the old "no background driver" problem while
keeping the runtime small and operationally boring.

#### Client lifetime

Keep one lazily initialized `TransactionClient` in the runner, as today:

- current init logic:
  - `components/cloud_server/src/txn_file_lock_resolver.rs:62-76`

Each spawned task should capture a cheap `txn_client.clone()` rather than
borrowing `self.txn_client`. The client already shares its internal PD state, so
an extra `Arc<TransactionClient>` wrapper is unnecessary.

If runtime creation succeeds but client creation fails, keep the runtime and
leave `txn_client = None`. The next task retries client creation instead of
rebuilding the runtime.

#### `run()` flow

`run()` stays synchronous on purpose.

The permit wait should happen inside `run()`, before `runtime.spawn(...)`.
This keeps `LazyWorker` as the only buffering layer, which is important for the
non-goal of not introducing another task queue. Because
`components/tikv_util/src/worker/pool.rs:544-552` only decrements the worker
counter after `run()` returns, a task waiting for a permit remains visible in
`tikv_worker_pending_task_total{name="txn-file-lock-resolve-worker"}` instead
of disappearing into a second runtime-owned wait queue.

That also means:

- at most one dequeued task waits on the semaphore outside the worker queue,
  because this worker is single-threaded,
- all remaining backlog stays in the existing bounded worker queue.

Use this control flow:

```ascii
peer_fsm
   |
   v
scheduler.schedule(task)
   |
   | inflight_regions.insert(region_id)
   v
bounded LazyWorker queue
   |
   v
TxnFileLockResolverRunner::run(task)
   |
   | compute cheap task metadata
   | ensure runtime + client
   | wait for limiter permit
   v
runtime.spawn(async move {
    let _finish = scheduler.finish_guard(region_id);
    let _running = RunningTaskGuard;
    let _permit = permit;
    resolve_task(task, txn_client, metadata).await;
})
```

Detailed behavior:

1. If `task.locks` is empty, call `scheduler.finish(task.region_id)` and
   return. The scheduler rejects empty tasks today
   (`components/rfstore/src/store/worker/txn_file_lock_resolve.rs:97-123`), but
   the runner should stay defensive.
2. Compute cheap task metadata in `run()` without cloning the lock vector:
   - `tag`
   - `source`
   - `total_locks`
   - `min_age_ms`
   - `max_age_ms`
3. Start `Instant::now_coarse()` before permit acquisition so semaphore wait is
   included in the duration histogram.
4. Lazily initialize runtime and client.
5. Acquire a limiter permit synchronously with `runtime.block_on(limiter.acquire())`.
6. Clone the `TransactionClient`, move the task into the spawned future, and
   return immediately after `runtime.spawn(...)`.

#### Guard placement

Move `finish_guard` into the spawned future.

Current placement:

- `components/cloud_server/src/txn_file_lock_resolver.rs:105-106`

New placement:

- the first line of the spawned async task

That is the key correctness fix. The region must stay in-flight until the async
resolve is fully complete, not merely until the worker finishes spawning it.

If any failure happens before spawn, `run()` must finish the region
synchronously because no async guard exists yet.

#### Spawned task body

Inside the spawned future:

1. Create `finish_guard`.
2. Create a small `RunningTaskGuard` that increments
   `tikv_rfstore_txn_file_active_resolve_running_tasks` on creation and
   decrements it on drop.
3. Convert `task.locks` to client lock infos by moving fields with
   `take_*` accessors. This should allocate exactly one `Vec<ProtoLockInfo>` for
   the outer container and should not clone lock payloads.
4. Call:

```text
txn_client.resolve_locks(client_locks, Timestamp::from_version(0), OPTIMISTIC_BACKOFF).await
```

5. Log success / live-lock / error exactly once and update the existing lock
   counters exactly as today:
   - `components/cloud_server/src/txn_file_lock_resolver.rs:127-170`
6. Observe the duration histogram exactly once at task completion.

The histogram update must move into the spawned future together with the
`Instant`. If it stays in `run()`, it only measures "dequeue to spawn" time,
which is no longer meaningful.

#### Panic handling

Detached Tokio tasks do not automatically surface panics in logs when their
`JoinHandle` is dropped. Because this runner intentionally does not await the
handle, panic handling must be explicit.

Wrap the spawned task body with `catch_unwind()`:

- on panic:
  - log at `error!`,
  - increment `TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL{result="error"}` by
    `total_locks`,
  - observe the duration histogram,
  - do **not** resume unwinding.

This keeps the failure domain best-effort, which matches the current behavior:
active resolve failure should not crash the store, but it must be visible.

#### Failures before spawn

If runtime/client initialization fails or permit acquisition fails:

- increment `TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL{result="error"}` by
  `total_locks`,
- log the error with the same metadata used by the spawned path,
- observe the duration histogram,
- call `scheduler.finish(region_id)` synchronously.

`acquire()` should only fail if the limiter is explicitly closed during
shutdown. Normal operation should treat it as infallible.

#### Shutdown behavior

No special cancellation path is introduced for active resolve tasks. This keeps
shutdown semantics close to current behavior:

- today, `run()` blocks for the whole resolve;
- after this change, `run()` may block only until it gets a permit, and the
  actual resolve runs on the Tokio runtime.

After the worker loop exits, implement `Runnable::shutdown()` on the runner to:

1. drop `txn_client`,
2. `take()` the runtime out of the runner,
3. call `runtime.shutdown_timeout(...)` with a small fixed timeout.

This gives runtime teardown a bounded end-of-life behavior without adding more
cross-component machinery.

### 4. Startup and Online Config Plumbing

Startup wiring can stay simple.

The server startup code already owns both construction points:

- resolver runner creation:
  - `components/cloud_server/src/tikv_server.rs:774-788`
- rfstore config manager registration after node start:
  - `components/cloud_server/src/tikv_server.rs:1114-1119`

There is no need to thread the limiter through `Node`, `RaftBatchSystem`, or
global rfstore state just to bridge startup order.

Use this wiring:

1. In `TikvServer`, create `TxnFileLockResolveLimiter` from
   `self.config.raft_store.txn_file_lock_active_resolve_concurrency`.
2. Pass one clone to `TxnFileLockResolverRunner::new(...)`.
3. Keep another clone in the same startup function.
4. After `node.start(...)` succeeds, pass that clone into
   `get_rfstore_config_manager(...)`.

That requires only a small signature change:

- `components/rfstore/src/store/store_fsm.rs:411-418`

Recommended API change:

```text
get_rfstore_config_manager(&mut self, limiter: TxnFileLockResolveLimiter)
```

`RfstoreConfigManager` should then store the limiter handle next to the current
config and apply-pool handles.

#### Config manager dispatch order

For the new field, the dispatch logic should be:

1. Read `txn_file_lock_active_resolve_concurrency` from `change`, if present.
2. If the new value is `0`, return an error immediately without applying any
   side effect.
3. Run the existing unrelated side effects exactly as today.
4. Call `self.config.update(|c| c.update(change.clone()))`.
5. If and only if step 4 succeeds, call `limiter.update_limit(new_value)`.

This keeps the persisted/in-memory config and the live concurrency limit aligned.

### 5. Metrics and Logging

Keep the existing metrics unchanged:

- schedule outcomes:
  - `components/rfstore/src/store/metrics.rs:181-187`
- task duration histogram:
  - `components/rfstore/src/store/metrics.rs:189-195`
- resolved/live/error lock counters:
  - `components/rfstore/src/store/metrics.rs:197-203`

Add exactly two new gauges:

- `tikv_rfstore_txn_file_active_resolve_running_tasks`
  - number of permit-holding spawned tasks currently in progress
- `tikv_rfstore_txn_file_active_resolve_concurrency_limit`
  - current configured target

Do not add a new backlog metric.

The existing generic worker metric already covers the queueing side:

- `tikv_worker_pending_task_total{name="txn-file-lock-resolve-worker"}`
  from `components/tikv_util/src/worker/metrics.rs:7-18`

With the "acquire before spawn" model, that existing metric continues to mean:

- queued tasks in the bounded worker channel, plus
- the currently dequeued task if it is still waiting for a permit or still in
  `run()`.

This is enough to answer the operational questions:

- Is the worker queue backing up?
- Is the runtime saturated at the configured limit?
- Did an online config change take effect?

### 6. Correctness and Edge Conditions

#### Region dedup lifetime

The lifetime of a region's in-flight bit is:

```text
schedule() accepted the task
    -> region is inflight
pre-spawn failure
    -> run() calls finish(region_id)
spawn succeeded
    -> spawned future owns finish_guard
future completes / errors / panics / is dropped
    -> finish_guard drops and removes region_id
```

This preserves the existing "at most one active resolve per region" rule even
when the actual resolve work is asynchronous.

#### Limit decrease while tasks are already running

Running tasks are never canceled. A decrease only affects:

- immediately idle permits, which are retired at once,
- future permit releases, which are consumed by `shrink_debt`.

Therefore:

- the number of already-running tasks can temporarily remain above the new
  limit,
- the number of **newly started** tasks will not exceed the new limit after the
  decrease is observed.

That is the correct tradeoff for a best-effort background task.

#### Repeated config flaps

Increase-after-decrease is safe because the limiter never swaps semaphore
instances. Canceling `shrink_debt` before adding permits is required; otherwise
the effective concurrency can stay artificially low after an increase.

#### PD unavailable / client init failure

If PD is unavailable when the runner first needs a client:

- the task fails,
- the region is finished,
- the next task retries client creation.

The runtime itself is kept and reused, so repeated failures do not rebuild the
runtime.

#### Live locks

The runner does not change live-lock semantics.

If `tikv_client::resolve_locks` returns a non-empty live-lock set, the task:

- counts resolved locks under `result="resolved"`,
- counts remaining live locks under `result="live"`,
- logs a warning.

No extra retry layer is added on top of the existing client backoff.

#### Performance

The design keeps the hot path simple:

- no new global queue,
- one shared client,
- one shared semaphore,
- one outer `Vec<ProtoLockInfo>` allocation per task,
- lock fields moved with `take_*` instead of cloned,
- no extra copies of the original `Vec<LockInfo>` once the task is scheduled.

### 7. Test Plan

Add targeted tests for the new behavior.

#### Limiter unit tests

In `components/rfstore/src/store/worker/txn_file_lock_resolve.rs` tests:

- increase from `1 -> 4` adds permits correctly,
- decrease from `4 -> 1` retires idle permits immediately,
- decrease under load records `shrink_debt` and retires permits on later drops,
- increase after a decrease cancels debt before adding permits,
- repeated updates preserve the target limit exactly.

#### Runner unit tests

In `components/cloud_server/src/txn_file_lock_resolver.rs` tests:

- `run()` finishes the region synchronously on init failure,
- `finish_guard` is held until the spawned future completes, not until `run()`
  returns,
- running-task gauge increments and decrements correctly,
- panic inside the spawned task is logged and counted as `error`, and still
  releases the region and semaphore permit.

#### Config manager tests

In `components/rfstore/src/store/config_manager.rs` or
`components/rfstore/src/store/tests`:

- online update to `0` is rejected,
- successful online update changes both the stored config and the live limiter,
- unrelated config changes continue to behave exactly as before.

#### Existing split-side tests

The current split-side scheduling tests should continue to pass unchanged:

- empty-task scheduler behavior:
  - `components/rfstore/src/store/tests/test_peer_fsm.rs:132-160`
- threshold / split-trigger scheduling behavior:
  - `components/rfstore/src/store/tests/test_peer_fsm.rs:510-870`

Those tests already verify the part of the behavior that must remain unchanged:
eligibility, threshold semantics, and region-level dedup at scheduling time.
