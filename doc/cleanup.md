# Delegate Cleanup via Topology-Change Signals (Replace Per-Sync Full Scan)

## Background

`replication_worker` serves TiCDC-compatible changefeeds by replaying upstream Raft WAL into a
local `merged_engine` instance and streaming apply events to CDC clients.

Key concepts:

- **Region delegate**: `ReplicationWorker` maintains a `RegionDelegate` per subscribed region
  (`components/replication_worker/src/worker.rs`, `region_delegates`). Delegates own per-region
  request state, buffering, and a resolved-ts resolver.
- **merged_engine**: replays upstream raft logs into a synthetic store (single peer per region)
  and exposes a `CoprocessorHost` so observers can consume **region topology change** signals
  (`components/merged_engine/src/lib.rs`, `CoprocessorHost` + `register_region_change_observer`).
- **Lazy shard loading**: when `replication_worker.lazy_load.enabled = true`, kvengine shards are
  loaded on-demand (typically on CDC `Register`), so merge **targets** may remain unloaded while
  merge **sources** are actively replicated (`components/replication_worker/src/worker/lazy_load.rs`).

## Problem Statement

`ReplicationWorker::cleanup_stale_delegates_after_sync` currently scans *all* delegates on every
successful `sync_merged` loop:

- Location: `components/replication_worker/src/worker.rs` (`maybe_update_merged_engine` calls
  `cleanup_stale_delegates_after_sync`).
- Behavior: for each `region_id` in `region_delegates`, it checks rfengine state
  (`get_truncated_index` and `rfstore::store::load_last_peer_state`) to detect tombstone /
  uninitialized / truncate-all peers, then calls `remove_stale_delegate` (broadcasts CDC errors,
  clears internal region bookkeeping).

This is **O(number_of_delegates)** per sync tick and becomes expensive when many regions are
subscribed. The scan is primarily a correctness workaround for lazy shard mode:

> If a region is merged into a target region whose kvengine shard is *not loaded*, the CDC apply
> observer never sees the target’s `commit_merge` admin apply, so the merge source delegate would
> otherwise remain alive. The scan detects the source peer state as tombstone and cleans it up.

There is an existing integration test that demonstrates this scenario:
`tests/cloud_engine/cdc/lazy_register.rs` (`test_replication_worker_lazy_register_loads_shard_and_cleans_merge_source_delegate`).

## Goals and Non-goals

### Goals

- Remove the per-sync full delegate scan (or reduce it to a rare safety mechanism).
- Preserve correctness: merged / destroyed regions must promptly stop emitting resolved-ts and must
  send TiCDC an error that triggers re-registration (`region_not_found` for the merge source).
- Keep the design simple and event-driven by reusing existing topology-change signal plumbing.
- Reduce duplicated “remove delegate” logic across cleanup paths.

### Non-goals

- Change merge mechanics, kvengine merge semantics, or WAL replay correctness.
- Introduce new complex abstractions or new background polling loops.

## Current Behavior (Why the Scan Exists)

### Normal topology change path (when kvengine shard is loaded)

When the relevant kvengine shard is loaded, rfstore apply runs and `CdcApplyObserver` emits
`CdcMsg::AppliedAdmin` for topology-changing admin commands:

- Location: `components/replication_worker/src/apply_observer.rs` (`on_apply_admin`).
- Worker handling: `ReplicationWorker::handle_applied_admin` removes delegates and reports region
  metadata to rep-pd (`components/replication_worker/src/worker.rs`).

### Lazy mode merge corner case (target shard not loaded)

In lazy mode, the merge target shard may not be loaded (no CDC register, not pinned). Then:

1. `merged_engine::sync_merged` still preprocesses the target’s `commit_merge` entry (it does not
   require kvengine shard presence to preprocess raft state).
2. Apply to kvengine is skipped for the target region (`kv.get_shard(updated_region)` is `None`),
   so `CdcApplyObserver::on_apply_admin` is never triggered.
3. The merge source region becomes tombstone / truncate-all in rfengine (or is scheduled for
   destruction), but the worker has no message-driven signal to drop the source delegate.
4. The post-sync full scan detects the tombstone / truncate-all state and removes the delegate.

This is correct but expensive.

#### Where the tombstone comes from (important for correctness)

The scan works because the merge source peer is marked tombstone during **preprocessing** of the
target region’s `commit_merge`, before any kvengine apply:

- Location: `components/rfstore/src/store/peer.rs`,
  `PreprocessRef::preprocess_commit_merge`.
- Behavior: it calls `write_peer_state(..., PeerState::Tombstone, ...)` for the **source** region
  into the same rfengine write batch as the `commit_merge` preprocessing.

This happens even when the merge target shard is unloaded, because merged_engine always runs rfstore
preprocessing and persists the rfengine write batch regardless of whether kvengine apply is skipped
(`components/merged_engine/src/lib.rs`, `MergedEngine::sync_region`).

### Other existing delegate/region removal paths (for completeness)

The scan is *not* the only way delegates/regions are removed today. Other important paths that must
remain correct after this change:

- **Client disconnect / deregister**: `Deregister::{Conn,Request,Region}` ultimately calls
  `RegionDelegate::unsubscribe` and/or `ReplicationWorker::remove_region`
  (`components/replication_worker/src/worker.rs`).
- **Topology changes when shard is loaded**: `CdcApplyObserver::on_apply_admin` emits
  `CdcMsg::AppliedAdmin`, which is handled by `ReplicationWorker::handle_applied_admin` and removes
  delegates via `remove_stale_delegate` (`components/replication_worker/src/apply_observer.rs`,
  `components/replication_worker/src/worker.rs`).
- **Keyspace removal**: `handle_remove_keyspace_service` iterates keyspace regions and calls
  `remove_region` (`components/replication_worker/src/worker.rs`).
- **Lazy-load shard failures**: pending register requests are drained and failed in
  `handle_load_region_shard` / `handle_region_shard_load_failure`
  (`components/replication_worker/src/worker/lazy_load.rs`).

## Proposed Design

Replace the full scan with **explicit topology-change signals** that directly identify the merge
source region to remove, even when the merge target shard is unloaded.

At a high level:

```
Upstream WAL
   |
   v
merged_engine.update_wal + sync_merged()
   |
   | (preprocess commit_merge on target region)
   v
Emit topology-change signal: Destroy(source_region)
   |
   v
replication_worker observer -> enqueue CdcMsg::RegionDestroyed(source_region)
   |
   v
worker loop handles message -> remove delegate -> send region_not_found to TiCDC
```

### 1) Emit “source region destroyed” as part of merge topology changes

`merged_engine` already has a `CoprocessorHost` and calls `notify_region_change` for create/update,
and currently calls `notify_region_change(..., Destroy)` during physical destruction:

- Current destroy notification: `MergedEngine::destroy_regions`
  (`components/merged_engine/src/lib.rs`, `MergedEngine::destroy_regions`).

However, for lazy mode correctness, the desired signal is the **logical topology change**:
when a `commit_merge` is accepted (preprocessed successfully), the source region is no longer valid
for CDC subscriptions immediately, regardless of whether its physical destruction is delayed by
dependents (`raft.has_dependents`).

Design change (recommended):

- Location: `components/merged_engine/src/lib.rs`, `MergedEngine::sync_region`.
- Behavior today: after successful preprocessing of a `commit_merge` entry on the target region, it
  inserts `commit_merge.source_region_id` into `ctx.destroyed_regions` for later physical cleanup.

- Change: immediately after that insert, emit a `RegionChangeEvent::Destroy` for the **merge source
  region** (using `commit_merge.get_source()` from the admin request).
  - This signal represents the **logical topology change** (“source region is no longer valid for
    subscriptions”) and must be emitted even when the merge target shard is unloaded.
  - Rationale: `MergedEngine::destroy_regions` can be invoked again for the same region when
    physical destruction is delayed by dependents (`delay_destroy_regions` + `remove_dependents`).
    Emitting the destroy signal at the `commit_merge` insertion point avoids duplicate logical
    destroy notifications in the delayed-destroy case.

Notes:

- The source region meta observed by replication_worker must match merged-store semantics (single
  peer, store_id = merged_store_id). This is already true for the source region stored in rfengine
  because rfstore preprocessing (`preprocess_commit_merge`) persists the tombstone state using the
  rewritten `commit_merge.source` produced by `update_entry` (`components/merged_engine/src/lib.rs`,
  `update_entry` + `merged_region_meta`).

Why this works:

- `commit_merge` preprocessing happens even when the target kvengine shard is unloaded (apply is
  skipped later), so the destroy signal is always available.
- This aligns the destroy signal with **topology correctness** rather than physical cleanup timing.

### 2) Consume destroy signals in replication_worker to remove delegates

Add a small `RegionChangeObserver` in replication_worker that listens for destroy events and
enqueues a worker message.

Implementation sketch:

- New observer type (location suggestion): `components/replication_worker/src/worker/topology.rs`
  (or keep near `lazy_load.rs` if preferred), implementing:
  - `raftstore::coprocessor::Coprocessor`
  - `raftstore::coprocessor::RegionChangeObserver`
- Register it in `ReplicationWorker::new` via
  `merged_engine.register_region_change_observer(...)` (same mechanism as the pinned-region observer).

Observer behavior:

- On `RegionChangeEvent::Destroy`, extract:
  - `region_id = context.region().get_id()`
  - `region_version = context.region().get_region_epoch().get_version()`
- Send `CdcMsg::RegionDestroyed { region_id, region_version }` to the worker’s `tx`.

Worker handling:

- Add `CdcMsg::RegionDestroyed { region_id, region_version }` variant
  (`components/replication_worker/src/lib.rs`).
- Handle it in `ReplicationWorker::handle_msg` (`components/replication_worker/src/worker.rs`):
  - First, fail any lazy-load pending registers for this region (if lazy mode is enabled):
    - Drain `LazyLoadState::pending_registers[region_id]` and send `region_not_found` for each
      pending request (`components/replication_worker/src/worker/lazy_load.rs`,
      `take_pending_registers` + `send_region_not_found`).
    - Cancel in-flight shard loads for this region by removing
      `LazyLoadState::in_flight_shard_loads[region_id]`. Any late `CdcMsg::LoadRegionShard` results
      become no-ops because `handle_load_region_shard` checks `in_flight_shard_loads` first.
    - Rationale: `remove_region` today drops pending registers silently
      (`LazyLoadState::remove_region`), which can otherwise leave TiCDC waiting until client-side
      timeouts.
  - Then, if a delegate exists, broadcast `region_not_found(region_id)` to all its active requests
    and remove the delegate via `remove_stale_delegate`.
  - If no delegate exists, still call `remove_region(region_id)` to clear bookkeeping and ensure
    lazy-load state is consistent.

The error choice (`region_not_found`) matches existing behavior in both:

- `cleanup_stale_delegates_after_sync` (always sends `region_not_found`), and
- the existing lazy-merge integration test expectation for the merge source subscription
  (`tests/cloud_engine/cdc/lazy_register.rs`,
  `test_replication_worker_lazy_register_loads_shard_and_cleans_merge_source_delegate`).

### 3) Remove the per-sync full scan

After destroy signals are in place:

- Remove the unconditional per-sync call from `maybe_update_merged_engine`:
  `self.cleanup_stale_delegates_after_sync();`
- Prefer deleting `cleanup_stale_delegates_after_sync` entirely once the destroy-signal path is
  validated.

Optional (safety-only) fallback:

- If a safety net is still desired, keep a **very low frequency** stale-delegate scan (e.g. on a
  long timer) and add a counter for “fallback removed stale delegate” that is expected to stay at
  zero. This preserves debuggability without reintroducing hot-path O(N delegates) work.

This eliminates the O(N delegates) rfengine lookups on every successful sync.

### 4) Reduce duplicate delegate-removal code paths

With the new destroy-signal-driven cleanup:

- Remove the `admin.has_commit_merge()` block in `ReplicationWorker::handle_applied_admin` that
  explicitly removes the merge source delegate, and rely on the destroy signal for all modes.

Separately, avoid introducing multiple bespoke “remove region” helpers. Keep using:

- `remove_stale_delegate(...)` for “broadcast error + remove delegate + clear bookkeeping”.
- `remove_region(...)` for “no broadcast, just clear bookkeeping”.

If additional cleanup is needed for pending registers, implement it as a small helper that is
called from both:

- the new `RegionDestroyed` handler, and
- existing delegate removal paths (where appropriate),
so lazy-mode bookkeeping is always consistent.

## Correctness and Ordering

### Worker loop ordering

The worker loop processes messages before emitting resolved-ts:

- Location: `ReplicationWorker::run` (`components/replication_worker/src/worker.rs`).
- Order per iteration:
  1) drain `CdcMsg`s
  2) `send_resolved_ts()` (if `has_msg || should_sync`)
  3) `maybe_update_merged_engine()` (if `should_sync`)

Destroy signals are emitted during `merged_engine.sync_merged()` (step 3). The observer enqueues a
`CdcMsg::RegionDestroyed`, which is processed at the beginning of the *next* loop iteration (step 1),
before any further `send_resolved_ts()` calls. This preserves the invariant:

> After a merge commit is observed, the merge source region stops contributing to resolved-ts and
> stops streaming events.

### Delayed physical destruction (dependents)

`merged_engine` may delay physical destruction when `raft.has_dependents(source_region_id)` is true
(`MergedEngine::destroy_regions`). The proposed design emits the destroy signal when the merge
source is **logically destroyed** (scheduled for destruction after successful preprocessing),
so the CDC delegate is removed promptly even if the storage cleanup is delayed.

### Idempotency

Duplicate destroy signals (e.g. if a physical-destroy notify is kept, or if observers see repeated
events) are safe because:

- `remove_stale_delegate` removes from `region_delegates` and no-ops on subsequent calls.
- Pending lazy-load state cleanup can be written to be tolerant of repeated removal.

## Impact on `MergedEngine::destroy_regions` notify

Once the destroy signal is emitted immediately when `commit_merge` is accepted (in
`MergedEngine::sync_region`), the existing `notify_region_change(..., Destroy)` at physical
destruction time becomes redundant for merge sources and can cause duplicate destroy notifications,
especially when physical destruction is delayed and retried.

Rationale:

- The logical topology change (“source region is gone”) is what observers should track.
- Physical destruction can be delayed; notifying at physical destruction time is both later than
  needed and can produce duplicate signals if an earlier logical destroy signal is introduced.

Recommendation:

- Remove the destroy notify in `MergedEngine::destroy_regions` and rely on the `commit_merge`-time
  destroy signal for merge sources.
- If the physical destroy notify is kept for other reasons, observer-side handling must be
  idempotent (duplicate destroy events are expected).

## Testing Plan

1. Keep the existing merge/lazy-mode integration test and update its comment to reflect the new
   mechanism:
   - `tests/cloud_engine/cdc/lazy_register.rs`
     `test_replication_worker_lazy_register_loads_shard_and_cleans_merge_source_delegate`
   - Expected behavior remains: source subscription receives `region_not_found` after merge when
     the target shard is not loaded.

2. Add a focused unit or integration test for the new destroy observer path (if feasible):
   - Inject a synthetic `RegionChangeEvent::Destroy` into the coprocessor host and assert that:
     - `CdcMsg::RegionDestroyed` is queued
     - delegate removal sends `region_not_found`
     - lazy-mode pending registers are cleared promptly.

3. (Optional) Add a failpoint-driven test that forces `raft.has_dependents(source)` to stay true
   for a period to ensure delegate removal happens at commit-merge time, not only after physical
   destruction.

Targeted test invocation:

- `cargo test --package tests --test cloud_engine --features testexport test_replication_worker_lazy_register_loads_shard_and_cleans_merge_source_delegate`

## Rollout / Safety

To reduce risk in production, consider keeping the optional low-frequency fallback scan initially
and adding an explicit metric/log when it removes a delegate (expected to be zero). Remove the
fallback once confidence is established.

Also update documentation:

- `components/replication_worker/MAINTAINER_GUIDE.md` currently references the “post-sync delegate
  liveness check”; update it to describe the new signal-driven cleanup.
