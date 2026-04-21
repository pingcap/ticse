# Unsafe Recover Clear for Replication Worker

## Summary

Add `POST /unsafe_recover/clear` to the replication worker admin surface so operators can remove stale local regions from the merged replay store when those regions are no longer supposed to be replayed. Add an optional `dry_run` mode so operators can run the full validation path, including dependency checks, without mutating local state.

This feature is intentionally different from the normal TiKV status-server `unsafe_recover` flow in `components/cloud_server/src/status_server/mod.rs:1307`. On a normal TiKV node, `unsafe_recover` rewrites the local peer into an empty snapshot and keeps the peer alive. In replication worker, the local store is a synthetic replay store (`merged_engine`), so the correct behavior is to **destroy local replay state** for the target regions, not to synthesize a new empty peer.

After a successful clear, the local merged rfengine peer is truncated to `TRUNCATE_ALL_INDEX` and the downstream kvengine shard (and related in-memory replay state) is removed. This is intentionally a destructive, local cleanup operation: cleared regions are expected to remain permanently absent from this replication worker instance under the current store-filtering configuration. Replaying those regions again requires rebuilding the local state (for example, by bootstrapping a fresh replication worker state from backup).

The destroy path must be guarded by two checks:

1. Every upstream peer store of every target region must already be skipped by replication-worker WAL selection.
2. Every dependent of every requested region must also be in the requested region set, or the request must fail with a detailed reason.

The implementation should reuse the existing merged-engine destroy semantics as much as possible, but it must not modify the safe path in `destroy_regions()`.

## Background

Relevant existing code:

- Replication-worker HTTP entry:
  - `components/cloud_worker/src/server.rs:179`
  - `components/replication_worker/src/scheduler.rs:119`
- Scheduler to worker message dispatch:
  - `components/replication_worker/src/lib.rs:237`
  - `components/replication_worker/src/worker.rs:490`
- Store skip logic:
  - `components/replication_worker/src/wal.rs:696`
- Safe region destroy in merged engine:
  - `components/merged_engine/src/lib.rs:1989`
  - startup variant: `components/merged_engine/src/lib.rs:2037`
- Dependency tracking in rfengine:
  - `components/rfengine/src/engine.rs:419`
- Existing status-server unsafe recover:
  - `components/cloud_server/src/status_server/mod.rs:1312`

### Existing behavior that matters

1. Replication worker already serializes all engine mutations on its main thread.
   `ReplicationWorker::handle_msg()` and `maybe_update_merged_engine()` run in the same loop (`components/replication_worker/src/worker.rs:426-490`), so a new admin clear operation can stay single-threaded with no extra locking.

2. `merged_engine::destroy_regions()` already contains the correct local-destroy body.
   The current logic clears peer states, truncates raft log to `TRUNCATE_ALL_INDEX`, removes the shard, removes preprocessors, clears cached bootstrap state, and tombstones persist progress (`components/merged_engine/src/lib.rs:1989-2029`).

3. Safe destroy is intentionally dependency-aware but incomplete for this feature.
   The current path only checks `self.raft.has_dependents(region_id)` and delays destroy into `delay_destroy_regions` (`components/merged_engine/src/lib.rs:1993-1995`).
   That is correct for the normal replay path, but it is not enough for an admin request because:
   - it does not distinguish internal dependents from external dependents;
   - it can silently leave regions in delayed-destroy state instead of clearing them immediately;
   - it assumes the child will later clear the dependency through normal replay.

4. Dependency bookkeeping lives in rfengine, not in merged engine.
   `RfEngine::add_dependent`, `remove_dependent`, `with_dependents`, and `has_dependents` are the authoritative API (`components/rfengine/src/engine.rs:419-463`).

5. The current cloud-worker HTTP router does not expose `/unsafe_recover/...` to replication worker.
   It only forwards paths beginning with `/cdc` (`components/cloud_worker/src/server.rs:179`).

6. Delayed-destroy is driven by dependency removal, not by time.
   In normal replay, when a dependent edge is removed, `MergedEngine::remove_dependents()` may move a previously delayed tombstone parent from `delay_destroy_regions` back into the destroy set (`components/merged_engine/src/lib.rs:1904-1912`). Unsafe clear must replicate this behavior when it removes dependency edges; otherwise delayed tombstone parents can remain stuck forever.

## Problem Statement

Replication worker can legitimately retain stale local regions after the upstream region has moved onto stores that replication worker intentionally skips via `skip_store_addr_keywords` or `include_only_store_addr_keywords`.

In that situation:

- WAL replay will never advance that region again, because the relevant upstream stores are intentionally excluded.
- The stale local region still exists in merged-engine state and can still be visible to CDC/read paths.
- There is no operator-facing way to remove just those stale local regions.

The feature must therefore provide an explicit local clear operation with the following properties:

- it is reachable from replication worker HTTP;
- it resolves targets by local merged-engine state;
- it verifies replay will not resume from upstream;
- it preserves rfengine dependency invariants;
- it supports a validation-only dry run for the requested clear set;
- it cleans both durable state and in-memory replay state.

## Goals

- Support `POST /unsafe_recover/clear`.
- Support exactly one selector:
  - `region_id=<id>`
  - `keyspace_id=<id>`
- Support optional `dry_run=<bool>` with default `false`.
- Add a scheduler -> worker interface through `ReplicationScheduler`.
- Reuse the existing merged-engine destroy semantics without changing the safe replay path.
- Reject unsafe requests before any destructive action.
- Keep the implementation simple and synchronous; this is a low-frequency admin operation.

## Non-Goals

- Do not change the status-server `unsafe_recover` implementation.
- Do not change the normal merged-engine `destroy_regions()` or `destroy_regions_on_startup()` logic.
- Do not add a new asynchronous job system for this operation.
- Do not introduce a separate persistent dependency index.
- Do not add a separate dry-run-only endpoint.

## High-Level Flow

```text
POST /unsafe_recover/clear[?dry_run=true]
  -> cloud_worker HTTP router
  -> ReplicationScheduler
  -> CdcMsg::UnsafeRecoverClear
  -> ReplicationWorker main loop
     1. resolve local target regions
     2. refresh skipped stores from upstream PD
     3. precheck upstream peer stores
     4. merged_engine.unsafe_recover_check_clear_regions(...)
     5. if dry_run: return requested regions
     6. flush observer buffers for requested regions
     7. merged_engine.unsafe_recover_execute_clear_regions(...)
     8. notify CDC delegates with region_not_found
     9. return success
```

## Proposed Design

### 1. HTTP and scheduler surface

#### Route exposure

Update `components/cloud_worker/src/server.rs` so that replication worker handles both:

- `/cdc...`
- `/unsafe_recover...`

This is required because `ReplicationScheduler::handle_http_request()` is currently unreachable for `/unsafe_recover/clear`.

#### Request format

Add a new scheduler route:

- Method: `POST`
- Path: `/unsafe_recover/clear`
- Query:
  - exactly one of `region_id` or `keyspace_id`
  - optional `dry_run=<bool>`

Differences from status-server unsafe recover:

- no `cluster_id`
- no request body
- no `table_id`

This endpoint is local to replication worker and operates only on the replay store.

`dry_run` should reuse the same boolean parsing style already used by scheduler helpers:

- omitted / `0` / `false` => `false`
- `1` / `true` => `true`

#### Scheduler parsing

Extend `ReplicationScheduler::handle_http_request()` in `components/replication_worker/src/scheduler.rs:119`:

- Handle `/unsafe_recover/clear` before the current unconditional `keyspace_id` parsing for `/cdc...`.
- Validate:
  - method is `POST`
  - path is exactly `/unsafe_recover/clear`
  - one and only one selector is present
  - selector parses successfully
  - `dry_run` parses successfully if present

Add a new scheduler-to-worker message:

```rust
enum UnsafeRecoverClearTarget {
    Region(u64),
    Keyspace(u32),
}

CdcMsg::UnsafeRecoverClear {
    target: UnsafeRecoverClearTarget,
    dry_run: bool,
    cb: Box<dyn FnOnce(Result<Vec<u64>>) + Send>,
}
```

`Vec<u64>` in the callback is the explicit operator target region set after local resolution, sorting, and validation. In dry-run mode it is the validated target set. In live mode it is the same explicit target set (operators should not be surprised by additional regions in the response).

The scheduler should always return JSON with `success` and `dry_run`.

On success, it should return JSON such as:

```json
{
  "success": true,
  "dry_run": false,
  "region_ids": [101, 102]
}
```

Dry-run should return the same JSON shape, with the validated request set:

```json
{
  "success": true,
  "dry_run": true,
  "region_ids": [101, 102]
}
```

On failure, it should return JSON such as:

```json
{
  "success": false,
  "dry_run": false,
  "reason": "region 101 still has an upstream peer on non-skipped store 7"
}
```

### 2. Worker-side request handling

Add a new branch in `ReplicationWorker::handle_msg()` (`components/replication_worker/src/worker.rs:490`) and implement:

```rust
fn handle_unsafe_recover_clear(
    &mut self,
    target: UnsafeRecoverClearTarget,
    dry_run: bool,
) -> Result<Vec<u64>>
```

The worker is the right place for this logic because it already owns:

- the upstream PD client (`self.ctx.pd`)
- merged-engine mutable state
- CDC delegate cleanup
- the single-threaded serialization point for destructive operations

The handler can use `self.runtime.block_on(...)` for upstream-PD lookups because:

- replication worker runs on its own dedicated thread;
- the operation is low-frequency and operator-triggered;
- keeping the flow synchronous avoids introducing a second admin-task pipeline.

Operational note: this handler runs on the replication worker main loop thread, so it will temporarily stall CDC event handling and resolved-ts emission while it runs. Keyspace-wide requests (many regions) can also be slow due to upstream-PD lookups and observer flush, so operators should prefer `region_id` over `keyspace_id` when possible.

The handler flow should be:

1. resolve local requested regions;
2. run upstream store-skip precheck;
3. call `merged_engine.unsafe_recover_check_clear_regions(&requested_regions)`;
4. if `dry_run`, return `requested_regions` immediately;
5. flush observer buffers for every region in `requested_regions`;
6. call `merged_engine.unsafe_recover_execute_clear_regions(&requested_regions)`;
7. remove CDC delegates and local caches for every region actually destroyed by execute;
8. return `requested_regions`.

Note: execute may destroy additional delayed tombstone parents as an internal side effect when the last dependency edge is removed. This should be logged at `info!` level, but it should not change the HTTP response shape or the returned `region_ids`.

The handler should also emit `info!` logs for troubleshooting at every major step in this flow.
That includes:

- request start with selector and `dry_run`;
- resolved `requested_regions`;
- skipped-store refresh / upstream precheck start and success;
- merged-engine dependency check start and success;
- dry-run early return;
- observer-buffer flush start and success;
- execute-clear start and success, including the returned destroyed region ids;
- CDC cleanup start and success;
- request completion and any error return.

Each log line should include enough context to correlate the request in production logs:

- selector (`region_id` or `keyspace_id`);
- `dry_run`;
- `requested_regions`;
- `destroyed_regions` when available;
- the failing region id / offending store ids / missing dependent ids on error.

### 3. Target resolution

Target selection should use **local merged-engine state**, not upstream PD.

Why:

- the request is removing stale local replay state;
- upstream PD may already have removed or replaced the original region;
- merged-engine is the authoritative source for what exists locally.

#### `region_id` selector

Resolve one live local region:

- require `merged_engine.get_region_progress(region_id)` to exist;
- require the region to still be locally live, not already tombstoned.

Use the same notion of liveness already used by replication worker:

- `ReplicationWorker::get_region_for_rep(&raft, region_id)` returns `None` when the region is already truncated to `TRUNCATE_ALL_INDEX` (`components/replication_worker/src/worker.rs:1837-1858`).

If the region is not locally live, return `404` / "region not found".

#### `keyspace_id` selector

Collect all locally live regions in that keyspace:

- start from `merged_engine.get_keyspace_regions(keyspace_id)` (`components/merged_engine/src/lib.rs:1325`);
- filter to live regions using `get_region_for_rep`.

If the filtered set is empty, return `404` / "no live regions in keyspace".

#### Ordering

Sort and deduplicate the requested region ids before destructive work.
Deterministic ordering simplifies logs, tests, and response formatting.

### 4. Precheck: upstream peer stores must already be skipped

This precheck must use **upstream PD**, not merged-engine region metadata.

Why:

- merged engine rewrites all regions into a synthetic single peer on `merged_store_id`;
- only upstream PD still knows the real source peers and their stores.

#### Store-skip source

Reuse `SkippedStores` from `components/replication_worker/src/wal.rs:696`.

The simplest approach is:

- make `SkippedStores` and its `new/refresh/contains` methods `pub(crate)`;
- create a fresh instance per admin request;
- call `refresh()` exactly once.

This matches the requirement that low frequency is preferred over adding caching complexity.

Use:

- PD client: `self.ctx.pd`
- keywords:
  - `self.config.skip_store_addr_keywords`
  - `self.config.include_only_store_addr_keywords`

#### Region-by-region validation

For each target region:

1. Query upstream PD with `self.ctx.pd.get_region_by_id(region_id)`.
2. If upstream PD returns `None`, treat the region as already gone upstream and allow the check to pass.
3. If upstream PD returns a region:
   - inspect every peer's `store_id`;
   - require `skipped_stores.contains(store_id)` for every peer store.

If any store fails the check:

- reject the whole request;
- do not partially clear anything;
- return an error that includes:
  - target region id
  - offending store ids

This is intentionally strict. The operation is only safe when replay for the target region is already permanently excluded by current replication-worker configuration.

### 5. Merged-engine API

Add a new `components/merged_engine/src/unsafe_recover.rs` module and keep the
unsafe-recover clear implementation there.

`components/merged_engine/src/lib.rs` should only wire the module with
`mod unsafe_recover;`. The new public methods and any private helpers dedicated
to unsafe-recover clear should live in an `impl MergedEngine` block inside
`unsafe_recover.rs`:

```rust
pub fn unsafe_recover_check_clear_regions(
    &self,
    requested_regions: &[u64],
) -> Result<()>;

pub fn unsafe_recover_execute_clear_regions(
    &mut self,
    requested_regions: &[u64],
) -> Result<Vec<u64>>;
```

The split is intentional:

- check is read-only and can be reused by both live mode and dry-run;
- dry-run only needs the validation result for the requested region set;
- execution can stay narrowly focused on state mutation, persistence, and reporting the actual destroyed regions.
- keeping these methods in `unsafe_recover.rs` avoids growing `lib.rs` with
  admin-only logic and keeps the unsafe path visually separate from the normal
  replay path.

The execution method must not call or modify the existing `destroy_regions()` path.

### 6. Dependency handling

This is the most important correctness rule in the design.

#### Why the current safe destroy path is insufficient

`destroy_regions()` only checks `has_dependents(region_id)` and delays the destroy.
That is acceptable in normal replay because later replay of the child region will call `remove_dependent`.

It is not acceptable for admin clear because:

- the request should not silently succeed while leaving target regions uncleared;
- targeted children may never replay again;
- dry-run should stop after validation instead of trying to predict follow-up destroys.

#### Required rule

For every requested region:

- read its current dependents with `self.raft.with_dependents(region_id, ...)`;
- ignore dependents that are already tombstoned locally (`self.raft.get_truncated_index(dependent_id) == Some(TRUNCATE_ALL_INDEX)`), since they are already destroyed and no longer require parent logs;
- require every remaining dependent to also be present in `requested_regions`;
- otherwise fail the whole request and return the missing dependent ids to the operator.

Note: in merged_engine the merged peer ID equals the region ID (peer_id == region_id), so `get_truncated_index(dependent_id)` is the correct tombstone check for a dependent region.

#### Check algorithm

The dependency check is intentionally simple and local to the explicit operator request.

1. Start from sorted, deduplicated `requested_regions`.
2. Build `requested_set` from that list.
3. For each region in `requested_regions`:
   - read its current dependents with `self.raft.with_dependents(region_id, ...)`;
   - compute `missing_dependents = { d in current_dependents | d not in requested_set and d not tombstoned }`;
   - if `missing_dependents` is non-empty, fail with a reason that includes:
     - the requested region id
     - the missing dependent region ids
4. If every requested region passes the check, validation succeeds.

When `dry_run=true`, this check is the entire dependency-handling behavior.
No destroy work, parent requeue, or delayed-parent cleanup should run in dry-run mode.

#### No dependency planning pass

No extra planning pass is needed.
In particular, dry-run does not try to predict which delayed parents may later become destroyable.

This keeps the contract clear:

- validation only answers whether the operator's explicit request is self-contained;
- actual parent follow-up happens only in the live destroy path.

### 7. Destroy body inside merged engine

`unsafe_recover_execute_clear_regions()` should execute a copied destroy flow derived from `destroy_regions()` (`components/merged_engine/src/lib.rs:1989-2029`) over the requested region set.
It should return the region ids that were actually destroyed by this call.

This copied destroy flow should be implemented in
`components/merged_engine/src/unsafe_recover.rs`, alongside the validation
method, so all admin-only clear behavior stays in one place.

Unlike `destroy_regions()`, this admin execute path must **not** delay requested
regions into `delay_destroy_regions` based on `has_dependents()`. The explicit
dependency check already ensures the operator request is self-contained, so the
requested set must be cleared synchronously in this call (and optionally
additional delayed tombstone parents that become destroyable while removing
dependency edges).

Destroy ordering should be dependents-first (children before parents) to avoid
transient broken states if the process exits partway through a multi-region
clear. The simplest implementation is to process a work queue and postpone any
region that still has a non-tombstoned dependent in the requested set that has
not been cleared yet; repeat until the queue drains (or return an error if no
progress is possible, which should not happen after validation).

Parent identification: use the current merged shard meta (engine meta) for the region to read `ShardMeta.parent.id` (if any). This is the reverse edge needed to clean rfengine dependents (`parent -> child`) when the child is forcibly cleared.

Write-batch keyspace ID: the rfengine write-batch APIs require a `keyspace_id` for state keys and log truncation. For each region being destroyed, derive `keyspace_id` from local merged state:

- if the region is being destroyed because it was previously delayed (`delay_destroy_regions`), reuse and remove the stored `keyspace_id` from `delay_destroy_regions`;
- otherwise, use `RegionProgress.keyspace_id` (populated from region start key in `update_wal`).

If `keyspace_id` cannot be determined for a region, the operation must fail before writing any destructive rfengine batch for that region.

For each region being destroyed:

1. If the region has a parent, call `remaining = self.raft.remove_dependent(parent_id, region_id)`.
2. If `remaining == 0` and the parent is currently in `delay_destroy_regions` (already tombstoned, previously delayed), remove it from `delay_destroy_regions` and insert it into the local destroy queue (`ctx.destroyed_regions`) so the same destroy loop can clear it in this operation. Emit an `info!` log that includes the parent id and the cleared child id. This matches the existing `MergedEngine::remove_dependents()` behavior (`components/merged_engine/src/lib.rs:1904-1912`), but keeps the side effect operator-transparent.
3. Do not destroy parents that are not already in `delay_destroy_regions`. Removing the edge is sufficient to re-enable normal truncation, and destroying a live parent would be incorrect.
4. Remove any `delay_destroy_regions` entry for the region.
5. Clear all peer-state keys in rfengine.
6. Truncate raft log to `TRUNCATE_ALL_INDEX`.
7. Remove the shard from kvengine.
8. Remove the applier.
9. Notify `RegionInfoAccessor` of `RegionChangeEvent::Destroy` if a preprocessor exists.
10. Remove the preprocessor.
11. Clear cached live bootstrap state.
12. Remove any `pending_merge_states` entry keyed by this region.
13. Tombstone persist progress with `progress.persist_progress.truncate_all()`.

#### Additional manual-clear cleanup

The admin path also needs cleanup that the normal safe path does not need, because it can run outside `sync_merged()`:

1. Remove the region from `updated_regions`.
2. Clear `RegionProgress.entries`.
3. Reset replay-only in-memory fields:
   - `synced_index`
   - `commit_index`
   - `last_index`
   - `safe_target_ts`
   - `pending_targets`

Why this extra cleanup is needed:

- `destroy_regions()` is only called from `sync_merged()` after the current update set has already been drained;
- admin clear can happen while stale replay state still exists in memory;
- if that stale replay state is left behind, later sync cycles can continue to process a region that has just been manually cleared.

After per-region cleanup:

- rebuild manifest uncommitted entries with `manifest.update_region_progresses(&self.region_progresses)`;
- write the rfengine batch;
- persist the manifest.

This keeps restart state consistent with the in-memory tombstone.

Dry-run must skip this entire execution stage and return immediately after the dependency check succeeds.

### 8. Worker-side CDC cleanup

The worker must also clean the CDC-facing view of cleared regions.

#### Flush observer buffers around execute

After validation succeeds and only for live mode:

- call `self.apply_ctx.flush_observer_region(region_id)` for every requested region before execute;
- if execute reports additional destroyed parents, flush those region ids before delegate cleanup as well.

Why:

- `CdcApplyObserver` keeps per-region async join handles (`components/replication_worker/src/apply_observer.rs:28-86`);
- flushing releases those buffers instead of leaking them after the region disappears.

The flushed `CdcMsg::Applied` messages are safe:

- they are enqueued behind the current admin message;
- after a successful clear the delegate will already be removed, so those stale `Applied` messages will be ignored.

#### Remove delegates after successful clear

After `unsafe_recover_execute_clear_regions()` succeeds, for every actually destroyed region:

- send `region_not_found` to active requests;
- remove the delegate with existing helper logic similar to merge-source cleanup in `handle_applied_admin()` (`components/replication_worker/src/worker.rs:2206-2250`);
- remove region caches with `remove_region(region_id)` (`components/replication_worker/src/worker.rs:2333`).

This ensures:

- CDC clients do not continue to wait on a region that no longer exists locally;
- resolver and request state is dropped immediately.

Dry-run must skip both observer flushing and delegate removal.

### 9. Region reporting behavior

No dedicated rep-PD delete RPC is needed in this design.

Reason:

- merged-engine destroy already emits `RegionChangeEvent::Destroy`;
- replication worker's `RegionInfoAccessor` will stop exposing the cleared region;
- the existing periodic `report_regions_loop()` will converge to the new local region set.

This matches the current local region-lifecycle model and avoids introducing a new PD delete contract.

## Error Handling and Atomicity

### Validation stage

The following errors must abort the request before any destructive change:

- invalid selector
- invalid `dry_run` value
- no local target regions
- upstream peer stores not fully skipped
- requested region still has dependents outside the request

These failures are all-or-nothing.

If validation succeeds and `dry_run=true`, return success with the validated request set and do nothing else.

### Destructive stage

After validation succeeds and `dry_run=false`, the operation follows the same failure model as existing merged-engine mutation paths:

- in-memory state is updated first;
- rfengine write and manifest persistence happen at the end.

`unsafe_recover_execute_clear_regions()` should return `Result<Vec<u64>>` instead of panicking on write/persist failure, because this is an operator-triggered admin API and the caller should receive a direct failure.

Rollback is not required.
That is consistent with current merged-engine expectations and avoids adding a complex compensating path for a low-frequency unsafe operation.

## Detailed Implementation Checklist

### `components/cloud_worker`

- Extend the HTTP router to forward `/unsafe_recover...` into replication worker.

### `components/replication_worker/src/scheduler.rs`

- Parse `/unsafe_recover/clear`.
- Add request validation for exactly one selector.
- Parse optional `dry_run` with the existing boolean helper style.
- Add `UnsafeRecoverClearTarget`.
- Add scheduling of `CdcMsg::UnsafeRecoverClear`.
- Format JSON responses so `success` and `dry_run` are always present, `region_ids` is present on success, and `reason` is present on failure.

### `components/replication_worker/src/lib.rs`

- Add the new `CdcMsg` variant.

### `components/replication_worker/src/wal.rs`

- Expose `SkippedStores` as a low-level `pub(crate)` utility for the worker.

### `components/replication_worker/src/worker.rs`

- Add `handle_unsafe_recover_clear`.
- Add step-by-step `info!` logs in `handle_unsafe_recover_clear` for troubleshooting.
- Resolve targets from local merged-engine state.
- Run upstream-PD store precheck using fresh `SkippedStores`.
- Run the dependency check through merged-engine.
- Return immediately on `dry_run`.
- Flush apply-observer region buffers before execute.
- Execute merged-engine clear.
- Remove CDC delegates and region caches after success.

### `components/merged_engine/src/lib.rs`

- Add `mod unsafe_recover;`.

### `components/merged_engine/src/unsafe_recover.rs`

- Add `unsafe_recover_check_clear_regions`.
- Add `unsafe_recover_execute_clear_regions`.
- Implement the requested-region dependency check.
- Copy destroy body from `destroy_regions()` into the execute step instead of changing the safe path.
- Add admin-only replay-state cleanup.
- Persist manifest immediately.

## Test Plan

### Scheduler unit tests

Add tests in `components/replication_worker/src/scheduler.rs` for:

- `POST /unsafe_recover/clear?region_id=1` -> schedules successfully
- `POST /unsafe_recover/clear?keyspace_id=42` -> schedules successfully
- `POST /unsafe_recover/clear?region_id=1&dry_run=true` -> schedules successfully
- both selectors present -> `400`
- no selector present -> `400`
- parse failure -> `400`
- invalid `dry_run` -> `400`

### Merged-engine unit tests

Add focused tests in `components/merged_engine/src/unsafe_recover.rs` for:

1. Parent clear is rejected when a dependent is outside the requested region set.
2. Parent and child clear together passes the dependency check.
3. The dependency check is read-only and does not mutate replay state or manifest contents.
4. Executing a clear removes the dependency edge from the parent.
5. Executing a clear destroys an unblocked delayed tombstone parent (present in `delay_destroy_regions`) when its last dependent is cleared, and does not destroy a parent that is not in `delay_destroy_regions`.
6. Execute removes stale replay state:
   - region removed from `updated_regions`
   - region has no uncommitted entries in the manifest (entry count is 0)
   - persist progress is `TRUNCATE_ALL_INDEX`

### Replication-worker integration tests

Reuse the existing store-filter test style from
`tests/cloud_engine/cdc/include_only_store_move_peer.rs`, but add all new
unsafe-recover-clear integration cases to
`tests/cloud_engine/cdc/unsafe_recover_clear.rs`.

Recommended cases:

1. `region_id` clear success
   - move a region onto stores selected by skip/include filtering
   - verify precheck passes
   - call `/unsafe_recover/clear?region_id=...`
   - verify downstream shard is gone
   - verify unrelated downstream regions remain

2. `keyspace_id` clear success
   - clear one keyspace
   - verify only that keyspace's downstream regions are removed

3. `dry_run` success
   - run `/unsafe_recover/clear?...&dry_run=true`
   - verify the JSON response returns the validated requested region set
   - verify downstream shards and CDC delegates are unchanged

4. Precheck rejection
   - keep one peer on a non-skipped store
   - verify request fails and local shard remains

5. Active CDC request cleanup
   - subscribe to a target region
   - clear it
   - verify the delegate is removed and the client receives `region_not_found`

6. Dependency closure
   - construct a parent/child dependency
   - clear only the parent -> reject
   - clear both -> succeed

7. Keyspace clear atomicity
    - choose a keyspace with multiple regions (split)
    - move some regions fully onto skipped stores, but keep at least one region with an upstream peer on a non-skipped store
    - call `/unsafe_recover/clear?keyspace_id=...`
    - verify the request fails and no local shards are removed (all-or-nothing)

8. Keyspace clear after moving all peers outside the included store group
   - start 6 nodes and split them into group 0 (nodes 0-2) and group 1 (nodes 3-5)
   - move all regions to group 0
   - create a keyspace and write initial data
   - take backup and start replication worker with include-only filtering for group 0
   - verify upstream and downstream are initially consistent
   - move all peers of that keyspace to group 1
   - write more data
   - verify upstream and downstream become inconsistent because the worker no longer replays that keyspace
   - call `/unsafe_recover/clear?keyspace_id=...`
   - move all peers of the keyspace back to group 0
   - verify upstream and downstream become consistent again after the worker reloads and replays the keyspace

## Rationale for the chosen shape

This design deliberately keeps all destructive work inside the replication-worker main loop and inside merged-engine, because that is where the existing invariants already live:

- scheduler remains a thin HTTP front end;
- worker owns upstream-PD precheck and CDC cleanup;
- merged engine owns dependency validation and replay-state destruction.

Splitting merged-engine into explicit check and execute phases keeps dry-run simple without adding a new planning pass or changing the existing safe replay path.
Placing those admin-only phases in `components/merged_engine/src/unsafe_recover.rs`
also keeps the merged-engine file layout aligned with the design: normal replay
logic remains in `lib.rs`, while unsafe clear logic is isolated in a dedicated
module.
