# Maintenance-Tick Driven Txn-File Lock Active Resolve

## Background

`ShardMeta::txn_file_locks` tracks live txn-file locks and is part of the split
and merge safety model.

- Split requests are rejected when txn-file locks exist in
  `components/rfstore/src/store/peer_fsm.rs::schedule_ask_split`,
  `components/rfstore/src/store/peer_fsm.rs::validate_split_region`, and
  `components/rfstore/src/store/peer.rs::preprocess_pending_splits`.
- Merge preparation is rejected when txn-file locks exist in
  `components/rfstore/src/store/peer_fsm.rs`.
- Split preprocess is intentionally side-effect free and remains the final
  safety gate in `components/rfstore/src/store/peer.rs::preprocess_pending_splits`.
- Today, best-effort background active resolve is scheduled only from
  `PeerMsgHandler::on_split_region_check_tick` in
  `components/rfstore/src/store/peer_fsm.rs`.
- The current scheduler in
  `components/rfstore/src/store/worker/txn_file_lock_resolve.rs`
  deduplicates by region while a task is in flight and also applies a
  post-attempt cooldown.

The proposal is to:

1. remove `ResolveSource`, because there is only one active-resolve source,
2. move periodic scheduling from split-check tick to maintenance tick,
3. remove the per-region rate-limit/cooldown.

The design below applies those changes without weakening correctness.

## Goals

- Keep all split and merge safety invariants unchanged.
- Make maintenance tick the only periodic active-resolve trigger.
- Remove cooldown logic while preserving bounded worker load.
- Keep the code path simple and easy to reason about.

## Non-Goals

- Changing split/merge denial behavior.
- Reintroducing active resolve from split request paths.
- Removing concurrency limiting or worker admission control.
- Changing how `LockInfo` is reconstructed from `ShardMeta::txn_file_locks`.

## Current Constraints That Must Stay True

1. Active resolve must remain leader-only.
2. Follower maintenance must continue to run.
   `PeerMsgHandler::on_maintenance_tick` always sends
   `ApplyMsg::Maintenance` in
   `components/rfstore/src/store/peer_fsm.rs`.
   A top-level `if !is_leader { return; }` here would be incorrect.
3. Active resolve must not run before the shard is initial flushed.
   The current split-check path is gated by `shard.get_initial_flushed()` in
   `components/rfstore/src/store/peer_fsm.rs::on_split_region_check_tick`.
4. Worker load must remain bounded.
   This is currently enforced by:
   - the worker pending-capacity limit in
     `components/cloud_server/src/tikv_server.rs`,
   - the admission semaphore in
     `components/cloud_server/src/txn_file_lock_resolver.rs`,
   - the shared execution concurrency limiter in
     `components/rfstore/src/store/worker/txn_file_lock_resolve.rs`.
5. Split request paths must remain side-effect free.
6. For every live txn-file lock keyed by `start_ts`,
   `ShardMeta::txn_file_locks` must keep the latest applied
   `lock_val_prefix`, so active resolve reconstructs current TTL and
   `min_commit_ts`.
   This invariant is maintained in
   `components/kvengine/src/meta.rs::merge_txn_file_ref` and
   `components/kvengine/src/util.rs::TxnFileLocks::insert`.

## High-Level Design

The design replaces the current "split-check tick + in-flight + cooldown"
model with "maintenance tick + in-flight".

```text
Leader maintenance tick
    |
    v
Check leader / shard exists / initial_flushed / threshold enabled
    |
    v
Per-region in-flight dedupe
    |
    v
Single pass over ShardMeta::txn_file_locks to collect eligible start_ts
    |
    v
Reconstruct LockInfo with preprocessed region start key
    |
    v
Enqueue resolve task
    |
    v
Resolver worker
    |
    +--> admission semaphore
    |
    +--> concurrency limiter
    |
    `--> resolve_locks() and clear in-flight state on exit
```

The core retry rule after the change is:

- while one attempt for a region is pending or running, later maintenance ticks
  dedupe,
- once that attempt fully exits, the region becomes `Ready` immediately,
- if the lock is still present and still old enough, the next maintenance tick
  can schedule another attempt.

There is no separate cooldown state.

## Detailed Design

### 1. Move periodic scheduling to maintenance tick

Remove active-resolve scheduling from
`PeerMsgHandler::on_split_region_check_tick` in
`components/rfstore/src/store/peer_fsm.rs`.

Add a leader-only helper to
`PeerMsgHandler::on_maintenance_tick` in the same file.

The maintenance tick flow becomes:

```rust
fn on_maintenance_tick(&mut self) {
    self.ticker.schedule(PEER_TICK_MAINTENANCE);

    self.maybe_schedule_txn_file_lock_active_resolve_on_maintenance_tick();

    let region_id = self.region_id();
    self.ctx.apply_msgs.msgs.push(ApplyMsg::Maintenance { region_id });
    self.check_gc_tombstones();
}
```

Important:

- the helper must not return from `on_maintenance_tick`,
- follower maintenance behavior must stay unchanged,
- import mode must not disable maintenance-tick scheduling,
- split-size heuristics and active resolve remain independent.

### 2. Exact maintenance-tick scheduling algorithm

The helper should use the following order.
This keeps the path simple, avoids unnecessary lock reconstruction, and
preserves all existing correctness gates.

```text
1. if !leader: return
2. get shard by region id; if missing: return
3. if !shard.initial_flushed: return
4. get shard_meta; if missing: return
5. if threshold == 0: return
6. if txn_file_locks is empty: return
7. if scheduler says Inflight: record "deduped" and return
8. single pass over txn_file_locks keys:
     collect start_ts whose age >= threshold
9. if no eligible start_ts: record "no_eligible_lock" and return
10. reconstruct LockInfo with raw_start_key(preprocessed_region)
11. schedule task
```

Notes:

- Step 2 must read the live shard from
  `self.ctx.global.engines.kv.get_shard(self.region_id())`, because
  `initial_flushed` belongs to the live shard, not to `ShardMeta`.
- Step 7 should happen before lock reconstruction. Once a region already has a
  pending or running attempt, reconstructing `LockInfo` again only burns CPU
  and allocates a new `Vec<LockInfo>` for work that will be dropped.
- Step 8 should be a single pass that both checks eligibility and collects the
  eligible `start_ts` values. There is no need for a first `any(...)` scan and
  a second collection scan.
- The helper should allocate only one temporary `Vec<u64>` for eligible
  `start_ts`. This is acceptable because txn-file locks per region are already
  bounded on the write path by
  `storage.max_txn_file_locks_per_region` (default `32`).

### 3. Keep lock reconstruction and lock-age semantics unchanged

Lock reconstruction continues to use the preprocessed region start key exactly
as it does today.

- Use `util::raw_start_key(self.peer.get_preprocessed_region())` in
  `components/rfstore/src/store/peer_fsm.rs`.
- `TxnFileLocks::get_lock_infos_by_start_tss` in
  `components/kvengine/src/util.rs` remains the reconstruction API.
- The reconstructed key is only a region-routing hint. It does not need to be a
  real key from the txn file.

Lock age semantics also stay unchanged:

- eligibility is based only on `LockInfo.lock_version` / `start_ts`,
- heartbeat and `check_txn_status` updates refresh the stored
  `lock_val_prefix`, not the lock age,
- a lock can therefore be "old enough to try" while still being live because
  the reconstructed TTL or `min_commit_ts` was refreshed.

This behavior is intentional and already covered by the existing lock metadata
model and by tests such as
`tests/cloud_engine/transaction/txn_file.rs::test_txn_file_split_active_resolve_uses_heartbeat_updated_ttl`.

### 4. Remove cooldown; keep only per-region in-flight dedupe

Simplify `TxnFileLockResolveScheduler` in
`components/rfstore/src/store/worker/txn_file_lock_resolve.rs`.

Replace the current state machine:

```text
Ready -> Inflight -> CoolingDown -> Ready
```

with:

```text
Ready <-> Inflight
```

Implementation shape:

- replace `RegionResolveState` with a plain per-region in-flight set,
  for example `HashSet<u64>`,
- remove `SCHEDULER_GC_INTERVAL`,
- remove all timestamp-based scheduler state,
- remove `RateLimited` from `ResolveScheduleCheck`,
- remove `RateLimited` from `ResolveScheduleOutcome`,
- remove the `rate_limit: Duration` argument from `schedule(...)`.

The scheduler API becomes:

- `check(region_id) -> Ready | Inflight`
- `schedule(task) -> Scheduled | Deduped | Empty`
- `clear(region_id)`
- `attempt_guard(region_id)`

There is no longer any time-based state to garbage-collect.

### 5. Simplify the attempt guard and failure cleanup

Without cooldown, the scheduler does not need to distinguish:

- "accepted but not started yet"
- "started and finished"

Both states should return the region to `Ready` when the attempt exits.

Therefore:

- remove `GuardStatus`,
- remove `mark_started()`,
- make `TxnFileLockResolveGuard::drop()` always clear the region from the
  in-flight set.

This is correct for all exit paths:

- worker queue `Full` or `Stopped`: `schedule(...)` clears the region before
  returning the error,
- runtime creation failure in
  `TxnFileLockResolverRunner::run`: clear explicitly and record an error,
- admission overflow in `run`: clear explicitly and record `"dropped"`,
- lazy client init failure: guard drop clears the region,
- waiting on the concurrency limiter when shutdown happens: guard drop clears
  the region,
- success: guard drop clears the region,
- panic: unwind drops the guard and clears the region.

The resolver runner in
`components/cloud_server/src/txn_file_lock_resolver.rs` should keep its current
execution structure:

```text
run(task)
  -> ensure runtime
  -> try_acquire admission
  -> create attempt guard
  -> spawn async attempt

async attempt
  -> lazy init / fetch TransactionClient
  -> acquire shared concurrency permit
  -> increment running-task gauge
  -> resolve_locks()
  -> drop guard => region Ready
```

`TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS` must continue to count only started
tasks, not tasks merely accepted into the worker queue. That metric is owned by
the resolver runner, not by the scheduler state machine, so removing
`mark_started()` from the scheduler does not require changing the gauge
definition.

### 6. Keep bounded execution exactly as it is

Removing cooldown must not remove backpressure.

The following mechanisms remain unchanged:

- worker pending-capacity bound in
  `components/cloud_server/src/tikv_server.rs`,
- resolver admission semaphore in
  `components/cloud_server/src/txn_file_lock_resolver.rs`,
- store-wide active-resolve concurrency limiter in
  `components/rfstore/src/store/worker/txn_file_lock_resolve.rs`.

The resulting load model is:

- at most one attempt per region can be pending or running at a time,
- once that attempt exits, the same region can be retried only on a later
  maintenance tick,
- global outstanding work is still bounded by worker capacity, admission
  capacity, and concurrency permits,
- there is no unbounded accumulation of pending attempts for a single region.

This change does remove the old "do not retry this region for N seconds after a
finished attempt" behavior.
After the change, the periodic retry cadence is the maintenance tick itself.

### 7. Remove `ResolveSource`

Delete `ResolveSource` and remove `source` from
`ResolveTxnFileLocksTask` in
`components/rfstore/src/store/worker/txn_file_lock_resolve.rs`.

There is only one remaining periodic source after this change, so carrying an
enum and storing it in every task is no longer useful.

For observability:

- define one shared constant source label string, for example
  `ACTIVE_RESOLVE_SOURCE_LABEL: &str = "maintenance_tick"`,
- put the constant in a shared location under
  `components/rfstore/src/store/worker/txn_file_lock_resolve.rs`,
- use that constant in rfstore scheduling metrics and in cloud_server logs,
- keep the metric shape of
  `TXN_FILE_ACTIVE_RESOLVE_SCHEDULE_TOTAL{source,result}` unchanged.

Result label changes:

- keep: `scheduled`, `deduped`, `no_eligible_lock`, `parse_error`, `full`,
  `stopped`,
- remove: `rate_limited`.

### 8. Configuration behavior

Active resolve remains controlled at runtime by:

- `txn_file_lock_active_resolve.threshold`
- `txn_file_lock_active_resolve.concurrency`

`threshold` behavior:

- `0` disables scheduling entirely,
- non-zero takes effect on the next maintenance tick.

`concurrency` behavior:

- continues to update the shared semaphore through
  `TxnFileLockResolveLimiter`,
- decreasing the limit still does not cancel already running tasks,
- increasing the limit still makes new permits immediately available.

To avoid needless configuration breakage, keep accepting
`txn_file_lock_active_resolve.rate-limit` for one compatibility window, but
treat it as a deprecated no-op:

- static config files that still contain `rate-limit` continue to load,
- online config updates to `rate-limit` continue to succeed,
- the value may remain stored in the config snapshot for compatibility,
- no runtime code reads it after this change,
- docs and examples stop describing it as active behavior.

In practice this means:

- keep the field in `TxnFileLockActiveResolveConfig` for now,
- update the field comment in
  `components/rfstore/src/store/config.rs` to say it is deprecated and ignored,
- keep validation only for `concurrency >= 1`,
- keep `RfstoreConfigManager` behavior unchanged for `rate_limit` updates: the
  config view updates, but the limiter and scheduler do not.

### 9. Behavior change

The first background active-resolve attempt is no longer aligned with
`split_region_check_tick_interval`; it is aligned with
`maintenance_tick_interval`.

With current defaults in `components/rfstore/src/store/config.rs`:

- split-check tick: `3s`
- maintenance tick: `1m`
- active-resolve threshold: `30s`

This changes the first-attempt timing from roughly:

- current design: first attempt when lock age is in `[30s, 33s)`

to:

- new design: first attempt when lock age is in `[30s, 90s)`

No correctness invariant changes:

- split and merge remain blocked by existing safety checks,
- split request paths still return lock errors immediately,
- no split or merge path becomes side-effectful,
- the active resolve RPC still uses reconstructed `LockInfo` with current TTL
  and `min_commit_ts`.

Operationally, `maintenance_tick_interval` becomes the only periodic retry
cadence knob for this feature.

### 10. Code changes by area

#### `components/rfstore/src/store/peer_fsm.rs`

- remove scheduling from `on_split_region_check_tick`,
- add leader-only active-resolve scheduling to `on_maintenance_tick`,
- keep follower maintenance behavior intact,
- replace split-check-specific helper names with maintenance-tick-specific ones,
- remove `rate_limit` handling and `ResolveSource` plumbing.

#### `components/rfstore/src/store/worker/txn_file_lock_resolve.rs`

- remove `ResolveSource`,
- remove cooldown state and time-based GC,
- store only per-region in-flight state,
- simplify guard lifetime handling,
- keep concurrency limiter unchanged.

#### `components/cloud_server/src/txn_file_lock_resolver.rs`

- remove task/source plumbing,
- stop depending on "started vs finished" scheduler state,
- keep admission and limiter behavior unchanged,
- keep completion, error, dropped, and panic accounting unchanged apart from
  the constant source label.

#### `components/rfstore/src/store/config.rs`

- keep `threshold` and `concurrency`,
- keep `rate_limit` only as a deprecated compatibility field,
- update comments so they describe maintenance-tick-driven scheduling and
  ignored cooldown.

#### Documentation

Update the active-resolve descriptions in:

- `doc/features/txn_file.md`
- `components/rfstore/MAINTAINER_GUIDE.md`
- `components/cloud_server/MAINTAINER_GUIDE.md`

The new documentation must say:

- maintenance tick is now the only periodic scheduling path,
- split request paths remain side-effect free,
- cooldown no longer exists,
- the retry cadence is now maintenance-tick-based,
- concurrency limiting and admission control still exist.

## Testing Plan

Update targeted tests instead of widening coverage indiscriminately.

### rfstore scheduler tests

Replace cooldown-oriented tests with:

- empty task is rejected,
- repeated scheduling while in flight is deduped,
- dropping the guard returns the region to `Ready`,
- explicit `clear/cancel` returns the region to `Ready`,
- `ScheduleError::Full` and `ScheduleError::Stopped` both roll the region back
  to `Ready`.

### peer FSM tests

Rename split-check-oriented active-resolve tests to maintenance-tick-oriented
tests and cover:

- leader maintenance tick schedules eligible old locks,
- follower maintenance tick does not schedule active resolve,
- follower maintenance tick still emits `ApplyMsg::Maintenance`,
- empty and young-lock cases still do not schedule,
- import mode does not block maintenance-tick scheduling,
- empty region start key still works,
- active resolve is skipped before initial flush,
- split validation still returns `KeyErrors` and never schedules active resolve.

### resolver runner tests

Replace cooldown assertions with ready-state assertions:

- successful completion returns the region to `Ready`,
- runtime init failure returns the region to `Ready`,
- lazy client init failure returns the region to `Ready`,
- shutdown while pending or running returns the region to `Ready`,
- panic returns the region to `Ready`,
- running-task gauge still counts only limiter-acquired tasks,
- admission-capacity shedding still drops excess work quickly,
- concurrency permits are always returned.

### config tests

Update config and config-manager tests to cover:

- `rate_limit` still deserializes from static config,
- online updates to `rate_limit` still succeed,
- changing `rate_limit` has no effect on scheduler behavior,
- `concurrency == 0` is still rejected.

### integration tests

Update the active-resolve integration tests under
`tests/cloud_engine/transaction/txn_file.rs`.

Because scheduling moves to maintenance tick, tests that currently lower only
`txn_file_lock_active_resolve.threshold` must also lower
`maintenance_tick_interval`. Otherwise they may wait close to one minute for the
first retry.

At minimum, keep targeted coverage for:

- an old txn-file lock is eventually actively resolved and split proceeds,
- a heartbeat-refreshed live lock is not incorrectly rolled back by active
  resolve,
- split denial remains immediate while the lock is still live.

## Rollout Notes

- The metric result label `rate_limited` disappears.
- If dashboards or alerts filter `source="split_check_tick"`, they must be
  updated to `source="maintenance_tick"`.
- `maintenance_tick_interval` now directly affects how often active resolve can
  retry a still-live old lock.
- No split or merge protocol change is required.

## Summary

This design applies the proposal with the smallest safe change set:

- periodic scheduling moves from split-check tick to maintenance tick,
- `ResolveSource` is removed,
- cooldown is removed,
- per-region in-flight dedupe remains,
- queue, admission, and concurrency bounds remain,
- follower maintenance behavior and split/merge safety remain unchanged.
