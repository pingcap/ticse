# Ensure Pinned (TiDB Meta) Shards Stay Loaded Without Periodic Scans

## Summary

This document proposes removing the periodic pinned-shard “ensure” loop:

- `ReplicationWorker::maybe_ensure_pinned_regions_loaded`
- `LazyLoadState::last_pinned_regions_ensure`

and replacing it with two event-driven mechanisms:

1. **Retry pinned shard loads on failure/timeout** from inside
   `ReplicationWorker::handle_load_region_shard`, using **per-region backoff**.
2. **Make `kv_get` / `kv_scan` trigger shard loading for TiDB meta ranges** when the target shard
   is missing, reusing the same lazy shard-load pipeline used by TiCDC `Register`.
3. **Unify pinned policy and remove pinned-membership state** by:
   - replacing `PinnedShardRangesProvider` with a trait that also answers “should this region be
     pinned?”,
   - pushing the pin decision into `PinnedRegionObserver` (only emit load messages for pinned
     regions),
   - and deriving “still pinned?” from rfengine region state at retry time instead of maintaining
     `LazyLoadState::{pinned_regions,pinned_regions_by_keyspace}`.

The goal is to reduce steady-state CPU overhead and simplify the main loop, while preserving the
key correctness property: **TiDB meta reads via `kv_get`/`kv_scan` remain available in lazy shard
mode, independent of TiCDC `Register`.**

## Background (current behavior)

In lazy shard loading mode (`replication_worker.lazy_load.lazy_load_shards = true`):

- Merged engine is initialized with `LoadShardsMode::Lazy { pinned_provider: Some(...) }` so pinned
  shards (currently TiDB meta shards) are loaded on startup.
  - Code: `components/replication_worker/src/worker.rs` (`ReplicationWorker::new`)
  - Pinned range provider: `tidb_meta_key_range_raw` / `TIDB_META_KEY_PREFIX = b'm'`
- Pinned shard membership is maintained incrementally via a region-change observer:
  - Observer: `components/replication_worker/src/pinned_shards.rs` (`PinnedRegionObserver`)
  - Handler: `components/replication_worker/src/worker/lazy_load.rs` (`handle_region_changed`)
- Runtime pinned shards are loaded via the same per-region lazy loader as CDC register:
  - `ensure_region_shard_load_scheduled` → `schedule_region_shard_load_attempt` →
    `CdcMsg::LoadRegionShard` → `handle_load_region_shard`
- To avoid “pinned but still unloaded forever” after transient failures, the worker periodically
  scans `pinned_regions` and schedules loads again:
  - `ReplicationWorker::maybe_ensure_pinned_regions_loaded`
  - Called in the main loop: `components/replication_worker/src/worker.rs`

## Motivation

### Problems with periodic ensure

- **Steady-state overhead:** every loop tick it may evaluate timers and (on interval) iterate
  `pinned_regions`, call `kv.get_shard`, consult `in_flight_shard_loads`, and call
  `validate_region_without_shard` (rfengine reads). Even if the pinned set is small, this is still
  an always-on activity in the hottest loop.
- **Control-flow complexity:** the worker loop contains a “background maintenance” action unrelated
  to message processing; this complicates reasoning about when shard loads can happen.

### What must not regress

- In lazy mode, TiCDC schema/meta reads must succeed eventually, even after:
  - transient DFS failures,
  - `ShardMetaNotReady`,
  - timeouts/backpressure.

The periodic ensure loop currently provides that eventual retry.

## Goals / Non-goals

### Goals

- Remove the periodic pinned-shard ensure loop from `ReplicationWorker::run`.
- Preserve eventual loading of pinned (TiDB meta) shards after failures.
- Allow `kv_get` / `kv_scan` to “self-heal” by triggering shard load for meta ranges when a shard is
  missing.
- Reuse existing lazy shard-load machinery (concurrency limit, timeout, prepare+load stages).

### Non-goals

- Loading arbitrary user/table shards via `kv_get` / `kv_scan` in lazy mode.
- Introducing shard eviction/unloading.
- Changing TiCDC register semantics.

## Proposed design

### A) Retry pinned shard loads from `handle_load_region_shard`

#### Key idea

Treat pinned shard loading as an **eventually successful background obligation**:

- For non-pinned loads (CDC register-driven), failure is reported to clients (`server_is_busy`) and
  the in-flight state can be dropped; the client retry triggers a new attempt.
- For pinned loads, a failure/timeout should schedule a **delayed retry** automatically, without a
  periodic global scan.

#### State and backoff

Reuse the existing per-region state:

```rust
struct InFlightShardLoadState {
    started_at: Instant,
    retry_backoff: Duration,
}
```

with the following semantics:

- `started_at`: start time for the *current attempt* (used for timeout and duration metrics).
- `retry_backoff`: exponential backoff delay for the next attempt (per region).

Implementation note (code alignment):

- In current code, `schedule_region_shard_load_attempt` computes a timeout budget and then applies an
  optional `delay` before starting the prepare stage
  (`components/replication_worker/src/worker/lazy_load.rs`: `schedule_region_shard_load_attempt`).
  For the “per-attempt” `started_at` semantics above to hold (especially with long pinned backoffs),
  the prepare-stage timeout budget must be computed **after** the delay, using the captured
  `started_at`. Otherwise, a long `delay` is not accounted for and the prepare stage can run past
  the attempt budget, causing `handle_load_region_shard` to report a timeout even though the prepare
  path still had time remaining.

Backoff policy (suggested):

- Initial delay: `100ms` (current behavior).
- Multiply by 2 on each terminal failure (prepare error / load error / timeout).
- Cap:
  - `ShardMetaNotReady`: keep existing cap `<= 1s` (fast retry while meta becomes ready).
  - Other errors/timeouts: cap at `30s` (reduce DFS thrash and log volume).
- Optional: add small jitter (±10%) to avoid herd effects if many regions fail together.

Implementation note (shared backoff field):

- Today `retry_backoff` is only used for the `ShardMetaNotReady` retry path and is capped at `<= 1s`
  (`components/replication_worker/src/worker/lazy_load.rs`: `handle_load_region_shard`).
- With pinned retry extended to cover other error classes (cap `30s`), `retry_backoff` may become
  larger than `1s`. The `ShardMetaNotReady` handler must therefore clamp the **scheduled delay**
  to `<= 1s` (not just the updated `retry_backoff`), otherwise a previous large backoff can
  accidentally turn “meta not ready” into a very slow retry.

#### Retry points

Extend `ReplicationWorker::handle_load_region_shard` to schedule a retry when **all** conditions
hold:

- `lazy_load_shards` is enabled,
- the region is still pinned (by checking the pinned policy against the latest rfengine region
  state; see “C) Unify pinned policy and remove pinned-membership state”),
- the region is still valid (`validate_region_without_shard(region_id).is_some()`),
- the shard is still not loaded (`kv.get_shard(region_id).is_none()`),
- there is no in-flight attempt already scheduled other than the current one (true in this handler).

Retry triggers:

- `timed_out == true` for the attempt.
- `prepare_res` is error.
- `merged_engine.load_region_shard(region_id)` returns error (except the existing `ShardMetaNotReady`
  path, which already retries with backoff).

For pinned retry:

- Do **not** drop the in-flight state entry.
- Record per-attempt metrics (see “Observability”).
- If there were pending CDC registers for this region, keep existing behavior: respond to those
  callers (typically `server_is_busy`) and drop the pending queue, but still keep the pinned retry
  loop alive in the background.
- Set:
  - `state.started_at = Instant::now_coarse()` (reset timeout budget per attempt).
  - `state.retry_backoff = next_backoff(state.retry_backoff, error_class)`
- Schedule:
  - `schedule_region_shard_load_attempt(region_id, state.retry_backoff)`

This removes the need for an external periodic ensure loop: pinned failures become
**self-sustaining retries**.

#### Cancellation / stopping retries

Retries should stop automatically when the region is no longer relevant:

- If the region is destroyed/unpinned:
  - future retries should not be scheduled (pin check fails).
  - any already-scheduled attempt will eventually run and `handle_load_region_shard` will exit early
    because `pending_registers` is empty and the region is not pinned.
- If the keyspace is removed:
  - `validate_region_without_shard` returns `None` (keyspace not present), so retries stop.

This relies on existing guards; no additional periodic scan is needed.

### B) Allow `kv_get` / `kv_scan` to trigger pinned shard loading (TiDB meta)

#### Why

The pinned meta shard guarantee exists primarily to keep TiCDC schema/meta reads working even when
no CDC `Register` has happened yet. The most direct signal that a meta shard is missing is:

- a `kv_get` / `kv_scan` request for keys in the TiDB meta prefix (`[m, n)`), where
- `kv.get_shard(region_id)` returns `None` (region shard not materialized in kvengine).

Instead of relying on a background periodic scan, we can make these RPCs **schedule the shard load
the moment a missing-shard read is observed**.

#### Trigger conditions (strict to avoid loading non-meta shards)

Only trigger loading when:

- Lazy shard mode is enabled (`lazy_load_shards == true`).
- The request targets the **TiDB meta key range**:
  - `kv_get`: `req.key` (inner key) is in `[b"m", b"n")` (prefix `b'm'`).
  - `kv_scan`: `[req.start_key, req.end_key)` intersects `[b"m", b"n")`.
- The kvengine shard is missing (`kv.get_shard(region_id).is_none()`).

This prevents accidental loading from arbitrary scans and ensures we only schedule loads for shards
that are pinned under the current policy.
The worker re-validates pinnedness using rfengine region state + pinned policy before scheduling a
load (see below).

Implementation note (current code):

- `ReplicationService::{kv_get, kv_scan}` currently use `kv.get_shard_with_ver(region_id,
  region_epoch.version)` (`components/replication_worker/src/lib.rs`). This returns
  `kvengine::Error::ShardNotFound` when the shard is missing and `kvengine::Error::ShardNotMatch`
  when the shard is present but epoch mismatches (`components/kvengine/src/engine.rs`:
  `Engine::get_shard_with_ver`).
- The ensure-on-read path must only trigger on “missing shard” (`ShardNotFound` / `get_shard ==
  None`). It should **not** trigger on epoch mismatch, because the caller needs to refresh region
  metadata instead of forcing a load of a likely-stale shard.

#### Scheduling mechanism (reuse lazy loader)

`ReplicationService` already has a `scheduler: Sender<CdcMsg>`. Add a lightweight “ensure” message
that is shared by both:

- `kv_get` / `kv_scan` “ensure-on-read”, and
- `PinnedRegionObserver` “ensure-on-topology-change”.

```rust
// components/replication_worker/src/lib.rs
pub enum CdcMsg {
    // ...
    EnsurePinnedShardLoaded {
        region_id: u64,
        trigger: PinnedLoadTrigger, // kv_get | kv_scan | region_change (optional)
    },
}
```

Worker handling (`ReplicationWorker`):

1. If shard already exists in kvengine: no-op.
2. If a shard load is already in-flight for this region: no-op.
3. Load the latest rfengine region state (`load_last_peer_state`) and validate:
   - the keyspace is currently enabled,
   - the region is not tombstone/skippable,
   - and `PinnedShardPolicy::should_pin_region_encoded(...)` is true for the region’s encoded
     `[start_key, end_key)`.
4. Ensure the shard-load pipeline will not early-exit when there are no pending CDC registers by
   using the same pinned-policy check in `handle_load_region_shard` keep-alive/retry logic (see
   “C) Unify pinned policy and remove pinned-membership state”).
5. Call `ensure_region_shard_load_scheduled(region_id)` to kick off the prepare+load pipeline.

RPC behavior:

- `kv_get` / `kv_scan` should still return a region error immediately (today this code path returns
  `epoch_not_match` on shard miss), because shard loading is asynchronous.
- TiCDC/test callers already retry meta reads; the next retry should succeed once the shard loads.

This reuses the exact same shard-load machinery as TiCDC register, but without introducing a
separate “pending kv_get” queue.

#### RPC implementation sketch (localized, no new queues)

In `components/replication_worker/src/lib.rs` (`impl Tikv for ReplicationService`):

- `kv_get`:
  - If `!lazy_load_shards`: unchanged.
  - If `context.api_version != ApiVersion::V2`: unchanged.
  - If `key` is not in `[m, n)`: unchanged.
  - If `kv.get_shard_with_ver(region_id, region_ver)` returns `ShardNotFound`:
    - best-effort `scheduler.send(CdcMsg::EnsurePinnedShardLoaded { region_id, trigger: kv_get })`
      (ignore send errors; the worker may already be stopping).
    - return the existing region error (server is busy) immediately.
  - If it returns `ShardNotMatch`: return the existing region error; do **not** schedule ensure.
- `kv_scan`:
  - Same, but guard by range intersection with `[m, n)` in inner keys before sending ensure.

Important: keep the RPC side “dumb” and cheap:

- Do **not** read rfengine or consult pinned policy in the gRPC handler thread.
- Do **not** store pending read requests; shard loading remains asynchronous and driven by retries.

#### Interaction with the pinned-region observer

This “ensure-on-read” path makes pinned meta availability **self-healing**:

- If region-change notifications are delayed or missed, the first failing meta read will still
  schedule loading of the correct shard (after verifying the region truly covers the meta range).
- The observer remains valuable to proactively pin/load on topology changes, but the system no
  longer depends on a periodic scan to recover from transient failures.

## Code-level changes (planned)

This document is a proposal; implementation details will follow existing patterns and keep changes
localized.

1. Replace `PinnedShardRangesProvider` with a pinned-policy trait and wire it through:
   - merged_engine startup/add-keyspace pinned loading
   - region-change observer “should pin?” checks
   - replication_worker lazy-load keep-alive / retry decisions
2. Update `PinnedRegionObserver` to only emit load messages for pinned regions, gated by enabled
   keyspaces (see C.3).
3. Remove:
   - `ReplicationWorker::maybe_ensure_pinned_regions_loaded`
   - call site in `ReplicationWorker::run`
   - `LazyLoadState::last_pinned_regions_ensure`
   - `LazyLoadState::{pinned_regions,pinned_regions_by_keyspace}` (replaced by policy + rfengine checks)
4. Add worker-side pinned retry logic in `handle_load_region_shard`:
   - On pinned failure/timeout: re-check “still pinned?” via rfengine + policy, then schedule delayed retry.
5. Add a lightweight ensure message (`CdcMsg::EnsurePinnedShardLoaded`) and handler:
   - Used by both `kv_get`/`kv_scan` and `PinnedRegionObserver`.
   - Worker schedules shard load only when the region is a true pinned shard under the current policy.
6. Update `ReplicationService::{kv_get, kv_scan}`:
   - When shard is missing and request intersects meta range: send the ensure message.
   - Return region error immediately.

## C) Unify pinned policy and remove pinned-membership state

This section is required: it defines how pinnedness is determined and removes pinned-membership
state from replication_worker. It is the foundation that makes (A) and (B) fully event-driven (no
periodic scans and no pinned-region sets).

### C.1 Replace `PinnedShardRangesProvider` with a policy trait

Today `MergedEngine` takes a `PinnedShardRangesProvider = Fn(u32) -> Vec<(start,end)>` for startup
pinned loading. Replication worker independently re-derives “is this region pinned?” by hardcoding
TiDB meta ranges and maintaining `pinned_regions` sets.

Proposal: replace `PinnedShardRangesProvider` with a trait that can answer both:

1. **What raw ranges should be pinned for a keyspace?** (used by merged_engine startup pinned load;
   matched against snapshot `outer_start` / `outer_end`).
2. **Should this region be pinned?** (used by `PinnedRegionObserver` and by retry logic in
   `handle_load_region_shard`).

Suggested API shape (naming can follow existing conventions):

```rust
// components/merged_engine/src/lib.rs
pub trait PinnedShardPolicy: Send + Sync {
    /// Raw outer-key ranges: matched against `kvenginepb::Snapshot.outer_{start,end}`.
    fn pinned_ranges(&self, keyspace_id: u32) -> PinnedShardRanges;

    /// Returns whether the region (encoded `[start_key, end_key)`) should be pinned.
    ///
    /// Use encoded keys because region boundaries in region-change events and rfengine peer state
    /// are already encoded (memcomparable).
    ///
    /// The encoded keys here are **outer encoded keys** (including the keyspace prefix), matching
    /// what is stored in `metapb::Region::{start_key,end_key}` and in rfengine peer state.
    fn should_pin_region_encoded(
        &self,
        keyspace_id: u32,
        region_start_key: &[u8],
        region_end_key: &[u8],
    ) -> bool;
}
```

Correctness notes:

- `should_pin_region_encoded` must use the same pinned policy as `pinned_ranges` (it can be a
  cheaper check, but must be logically consistent).
- Use encoded key intersections (`ranges_intersect`) and treat empty end key as “infinite upper
  bound”.
- Keep the policy as the single source of truth for “what is pinned”.

Sharing the policy:

- Replication worker constructs an `Arc<dyn PinnedShardPolicy>` implementation (e.g. “TiDB meta
  shards only”).
- The same `Arc` is:
  - passed into `MergedEngineInitOpts` so merged_engine can load pinned shards on startup/add-keyspace,
  - cloned into `PinnedRegionObserver` for topology-driven pin loads,
  - and used by replication worker’s lazy-load path to decide keep-alive/retry (C.4).

### C.2 Push the pin decision into `PinnedRegionObserver`

Current observer behavior is “send every create/update/destroy as `CdcMsg::RegionChanged`”, then
the worker decides whether the region is pinned and whether to schedule a load.

Proposal: for `Create` / `Update`, the observer checks `should_pin_region_encoded(...)`. If true,
send a load message directly. This avoids worker-side pin bookkeeping and avoids emitting events for
non-pinned regions.

Performance note (observer hot path):

- The current observer forwards `start_key`/`end_key` by cloning into `Vec<u8>`
  (`components/replication_worker/src/pinned_shards.rs`: `PinnedRegionObserver::on_region_changed`).
  With the new design, the observer should compute the pin predicate using the borrowed key slices
  from `context.region()` and send **only** `region_id` (plus an optional trigger enum). The worker
  already re-reads `RegionLocalState` as the source of truth before scheduling a load, so including
  keys in the message is unnecessary overhead.

Suggested message:

```rust
// components/replication_worker/src/lib.rs
pub enum CdcMsg {
    // ...
    EnsurePinnedShardLoaded {
        region_id: u64,
        trigger: PinnedLoadTrigger, // region_change (optional)
        // optional: keyspace_id, start/end keys for logging/debug
    },
}
```

Worker handling should remain idempotent:

- if shard already loaded: no-op
- if an in-flight load exists: no-op
- otherwise: schedule `ensure_region_shard_load_scheduled(region_id)`

Destroy events do not need to be forwarded for correctness in this model: pinned retries will
re-check current rfengine region state (C.4) and stop when the region is removed or no longer
pinned.

### C.3 Gate observer emissions by enabled keyspaces (keep keyspace set in observer)

The observer should not emit loads for keyspaces that replication_worker does not currently serve.
To do this without bouncing every event through the worker, maintain an “enabled keyspaces” set
inside the observer.

Design:

- Create a shared, thread-safe set `enabled_keyspaces: Arc<DashSet<u32>>` (or `Arc<RwLock<HashSet<u32>>>`).
- Populate it during `ReplicationWorker::new` with keyspaces reconstructed from the manifest.
- Update it on keyspace lifecycle transitions:
  - on successful keyspace add (after the worker inserts the keyspace service), insert `keyspace_id`
  - on keyspace removal start, remove `keyspace_id`
- `PinnedRegionObserver::on_region_changed`:
  - derive `keyspace_id` from the region start key (encoded keys contain the keyspace prefix bytes)
    - note: this works today because the memcomparable encoding preserves the initial key bytes;
      the codebase already uses `ApiV2::get_u32_keyspace_id_by_key` on encoded region keys in
      `PinnedRegionObserver` today (`components/replication_worker/src/pinned_shards.rs`).
    - for the default keyspace, `get_u32_keyspace_id_by_key` returns `None`; treat it as
      `DEFAULT_KEYSPACE_ID` (0) consistently on both observer and worker sides.
  - return early if `!enabled_keyspaces.contains(keyspace_id)`
  - call `policy.should_pin_region_encoded(keyspace_id, start_key, end_key)`
  - if true: send `EnsurePinnedShardLoaded { region_id }`

Correctness / race notes:

- There can still be races around add/remove; keep worker-side validation (`validate_region_without_shard`)
  as a final guard. The observer-side keyspace set is primarily a message-volume optimization.

### C.4 Remove pinned-membership state; derive “still pinned?” from rfengine on retry/keep-alive

With C.2/C.3, the worker no longer needs to maintain:

- `LazyLoadState::pinned_regions`
- `LazyLoadState::pinned_regions_by_keyspace`

Instead, treat “pinned” as a pure predicate evaluated against the latest rfengine region state using
the shared pinned policy.

Key places this is required:

1. **Load keep-alive when no pending CDC registers**
   - In `handle_load_region_shard`, the early-exit condition currently checks the pinned set to
     decide whether to drop `in_flight_shard_loads` when there are no pending registers.
   - Replace this with:
     - if no pending registers: load latest `RegionLocalState` via `load_last_peer_state`
     - compute `should_pin_region_encoded(...)`
     - if false: drop in-flight state and return
     - if true: continue the pinned load path

2. **Retry on pinned failure/timeout**
   - Before scheduling a delayed retry for a pinned load:
     - load latest `RegionLocalState` from rfengine (`load_last_peer_state`)
     - if state is missing, tombstone/skippable, keyspace disabled, or `should_pin_region_encoded` is false:
       stop retrying and drop in-flight state
     - otherwise schedule retry with backoff

This matches the intended correctness behavior: pinned retries stop automatically when the region is
no longer pinned, without needing explicit unpin messages or pinned-region sets.

Implementation note (avoid duplicated rfengine reads):

- Today, `validate_region_without_shard` already loads `RegionLocalState` and checks tombstone /
  uninitialized (`components/replication_worker/src/worker/lazy_load.rs`:
  `validate_region_without_shard`, `merged_engine::peer_is_skippable`).
- The new keep-alive / retry logic also needs `RegionLocalState` to compute
  `should_pin_region_encoded`.
- Prefer a single helper that loads `RegionLocalState` once and returns the pieces needed by both
  validation and pin checks (e.g. `keyspace_id`, encoded `[start_key,end_key)`, and “skippable”),
  so `handle_load_region_shard` does not perform multiple rfengine reads for the same decision.

### C.5 Move `pinned_shards.rs` into `worker/lazy_load.rs` (code organization)

As part of this simplification, move the TiDB meta pinned policy implementation and the observer
glue closer to the lazy load pipeline:

- Move `PinnedRegionObserver` and TiDB meta range helpers into
  `components/replication_worker/src/worker/lazy_load.rs` (or a small submodule under
  `worker/lazy_load/`).
- Remove `components/replication_worker/src/pinned_shards.rs`.

Pros:

- fewer modules and less cross-file jumping for the lazy-loading/pinning behavior
- policy and load pipeline live together

Cons:

- `lazy_load.rs` is already large; a dedicated `worker/lazy_load/pinned.rs` submodule can keep it
  readable without changing behavior.

### C.6 Pros / cons (of the simplification)

Pros:

- Removes `LazyLoadState::{pinned_regions,pinned_regions_by_keyspace}` and the associated mutation
  logic (including keyspace-remove cleanup).
- Reduces message volume: observer only emits work for pinned regions instead of forwarding all
  topology changes.
- Centralizes pinned policy (single source of truth) and reduces “policy drift” across startup/add
  and runtime checks.

Cons / risks:

- API churn: merged_engine public surface changes (`PinnedShardRangesProvider` → trait object).
- Extra rfengine reads at load completion/retry time to derive “still pinned?”.
- Per-keyspace pinned membership metrics likely need to be dropped or redesigned (see
  Observability).
- Observer becomes stateful (needs policy + enabled keyspaces), which requires careful lifecycle
  wiring on add/remove.

## Observability

### Metrics

Keep existing shard-load metrics, but ensure they remain meaningful with retries:

- `REP_SHARD_LOAD_TOTAL{result=...}`: increment for each attempt (including pinned retries).
- `REP_SHARD_LOAD_DURATION`: observe per-attempt duration (reset `started_at` per attempt).

Implementation note (metrics without dropping in-flight state):

- Today `finish_in_flight_shard_load(region_id, result)` both records metrics and removes the
  in-flight state (`components/replication_worker/src/worker/lazy_load.rs`).
- Pinned retries must record per-attempt metrics **without** removing the in-flight entry. Add a
  small helper (e.g. `record_shard_load_attempt_result`) that observes
  `now - state.started_at` and increments `REP_SHARD_LOAD_TOTAL`, but keeps the entry so the retry
  scheduler can update `started_at`/`retry_backoff` and re-arm the next attempt.

Optional additions (nice-to-have, not required):

- Counter: `REP_PINNED_SHARD_RETRY_TOTAL{reason=...}` (prepare_error/load_error/timeout).
- Gauge: `REP_PINNED_SHARD_RETRYING` = number of pinned regions currently retrying.

### Logs

- `INFO` once when scheduling a pinned retry (include region_id, keyspace_id, delay, error).
- `WARN` if a pinned shard has failed many times (attempt count) or if backoff reaches the cap.

Because this design removes pinned-membership state (`LazyLoadState::{pinned_regions,pinned_regions_by_keyspace}`),
the existing per-keyspace pinned membership gauges (`REP_PINNED_REGIONS`, `REP_PINNED_LOADED_REGIONS`) cannot be
computed exactly without reintroducing membership tracking.

Recommended adjustment:

- Drop these two gauges and replace them with counters that reflect pinned shard load behavior (e.g.
  “pinned load attempts/ok/timeout/error”, optionally labeled by keyspace).

## Correctness discussion

### Why this remains correct without periodic ensure

- Pinned shards are initially loaded at startup/add-keyspace through merged_engine’s pinned-provider
  path.
- Topology changes still pin/unpin via the observer, and schedule initial loads.
- If a pinned shard load attempt fails, **the retry loop is now driven by the failure itself** and
  continues with backoff until success or until the shard is no longer relevant.
- If reads occur before pinned loading completes (or if observer updates are delayed), `kv_get`/`kv_scan`
  triggers the same load pipeline, after the worker verifies the region is pinned under the current
  policy (using rfengine region state as source of truth).

### Avoiding accidental non-meta loads

The ensure-on-read path must not load arbitrary shards. This is enforced by:

1. Only triggering on meta-key requests (`[m, n)` in inner keys).
2. Having the worker validate pinnedness using `PinnedShardPolicy::should_pin_region_encoded(...)`
   against the latest rfengine region state before scheduling a load.

### Key encoding (important)

Region boundaries carried by region-change events and stored in rfengine peer state are encoded
(memcomparable). Any “should pin?” logic should therefore operate on encoded keys (and use
`ranges_intersect`), rather than decoding and re-encoding in multiple places.

## Testing plan

Targeted integration tests under `tests/cloud_engine` (similar to existing tests):

1. **Pinned retry works**
   - Inject a transient shard-load failure (e.g. failpoint around DFS read/prepare/load).
   - Confirm meta shard eventually loads without restarting, and `kv_get` succeeds after retries.
2. **`kv_get`/`kv_scan` triggers load**
   - Start in lazy mode with meta shard deliberately not loaded (test-only hook / failpoint to skip
     pinned-provider load).
   - Issue `kv_get` for a meta key and ensure it returns region error but schedules load.
   - Retry until success.
3. **No non-meta auto-load**
   - Issue `kv_get`/`kv_scan` for non-meta keys in lazy mode; assert it does not schedule shard loads
     (can be validated via metrics/logs or a test-only counter).
