# Always Load TiDB Meta Shards (for `kv_get` / `kv_scan` in lazy shard mode)

## Background

`replication_worker` replays upstream WAL into `merged_engine` (rfengine + kvengine) and exposes:

- TiCDC gRPC (`ChangeData`) for event streaming.
- A small subset of TiKV gRPC (`Tikv`) including `kv_get` / `kv_scan`.

In this codebase, a **shard** is the kvengine representation of a **region** (region ID == shard ID).

When `replication_worker.lazy_load_shards = true`, kvengine starts with a minimal pinned shard set
(TiDB meta shards) and materializes other region shards on-demand when TiCDC registers the region:

- `components/replication_worker/src/worker.rs`: `ReplicationWorker::new` passes
  `MergedEngineInitOpts { startup_shard_load_mode: StartupShardLoadMode::Lazy { pinned_provider: Some(...) } }`
  to `MergedEngine::new` when `lazy_load_shards` is enabled.
- `components/replication_worker/src/worker.rs`: `ReplicationWorker::handle_add_keyspace` skips the
  eager “prepare metas + load all shards” path when `lazy_load_shards` is enabled, but still loads
  pinned shards for the keyspace before returning success.
- `components/replication_worker/src/worker.rs`: lazy shard loading is driven by CDC register:
  `handle_register` → `handle_register_lazy_missing_shard` → `ensure_region_shard_load_scheduled`.

Meanwhile, `kv_get` / `kv_scan` in replication_worker currently read from **local** kvengine
snapshots and therefore require the target shard to be loaded:

- `components/replication_worker/src/lib.rs`: `impl Tikv for ReplicationService::{kv_get, kv_scan}`
  calls `kv.get_shard_with_ver(...)` and reads via `Shard::new_snap_access()`.

## Problem

TiCDC uses `kv_get` / `kv_scan` to read **TiDB metadata** (schema version, schema diffs, table
metadata, etc.). These keys are under the TiDB “meta” prefix:

- `components/api_version/src/api_v2.rs`: `TIDB_META_KEY_PREFIX = b'm'`
- Example encoding in this repo:
  `components/schema/src/sync.rs` builds keys as:
  `ApiV2::get_keyspace_prefix_by_id(keyspace_id) + [b'm'] + ...`

With `lazy_load_shards` enabled, `kv_get` / `kv_scan` still require the target shard to be loaded,
but they do not themselves trigger shard loading. This means TiDB meta reads require proactive meta
shard loading independent of CDC `Register`.

## Goals

- Make `kv_get` / `kv_scan` usable for TiDB meta reads regardless of whether
  `replication_worker.lazy_load_shards` is enabled.
- Keep lazy mode’s main benefit: do **not** eagerly load all shards of a keyspace.
- Keep the change localized and easy to reason about (reuse existing shard-load machinery).

## Non-goals

- Guarantee `kv_get` / `kv_scan` for arbitrary user/table keys in lazy mode.
  Only TiDB meta keys (the `m` prefix) are in scope.
- Introduce shard eviction/unloading.
- Change WAL target selection, replication progress, or CDC ordering semantics.

## Design

### 1) Define the “meta key range” per keyspace

For a given `keyspace_id`, define the (raw) outer key range that contains all TiDB meta keys:

```
meta_start_raw = ApiV2::get_keyspace_prefix_by_id(keyspace_id) + [TIDB_META_KEY_PREFIX]
meta_end_raw   = ApiV2::get_keyspace_prefix_by_id(keyspace_id) + [TIDB_META_KEY_PREFIX + 1]
```

This corresponds to all keys whose first byte **after the keyspace prefix** is `b'm'`
(lexicographic prefix range `[m, n)`).

Notes:

- For the default keyspace (`keyspace_id == 0`), `get_keyspace_prefix_by_id(0)` is empty, so the
  meta range is simply `[b"m", b"n")`.
- This matches existing key construction in `components/schema/src/sync.rs`.

### 2) Find shards that cover the meta key range

Do **not** use `RegionInfoAccessor` for meta-shard discovery: it is eventually consistent by design
and can be temporarily stale during rapid split/merge or around restarts. A stale range index can
miss the current meta shard(s), leaving `kv_get` / `kv_scan` unavailable in lazy mode.

Instead, discover meta shards from **persisted shard meta** in rfengine using
`RecoverHandler::iterate`, following the same pattern as `MergedEngine::load_shard_metas_impl`.

Algorithm (single pass, O(number of regions)):

1. Build `meta_range_by_keyspace` for all enabled keyspaces (from §1):
   `keyspace_id -> (meta_start_raw, meta_end_raw)`.
2. Clone and run the merged_engine recover iterator:
   - `components/rfstore/src/store/recover.rs`: `RecoverHandler::iterate`
3. For each `ChangeSet` (has snapshot) produced by the iterator:
   - `snap = cs.get_snapshot()`
   - `keyspace_id = ApiV2::get_u32_keyspace_id_by_key(snap.get_outer_start()).unwrap_or_default()`
     (same as `components/merged_engine/src/lib.rs`: `get_keyspace_id_of_snapshot`).
   - If `keyspace_id` is enabled:
     - Let shard range be `[snap.outer_start, snap.outer_end)` (exclusive end; empty end means
       “infinite”).
     - If shard range intersects the meta range `[meta_start_raw, meta_end_raw)`, record
       `cs.shard_id` as a meta shard for that keyspace.
4. Filter out candidates that are already removed/merged/tombstone (to avoid repeatedly scheduling
   loads for dead regions). Reuse the same checks as
   `components/replication_worker/src/worker.rs`: `ReplicationWorker::validate_region_without_shard`
   (notably `raft.get_truncated_index(region_id) != TRUNCATE_ALL_INDEX` and
   `merged_engine::peer_is_skippable(...) == false`).

Intersection condition for `[a, b)` and `[c, d)`:

- `a < d` and (`b` is empty or `c < b`)

Code references:

- `components/merged_engine/src/lib.rs`: `MergedEngine::load_shard_metas_impl` (RecoverHandler-based
  meta scan pattern).
- `components/rfstore/src/store/recover.rs`: `RecoverHandler::iterate` (source of truth for
  persisted `ChangeSet` snapshots).

The result is a small set of “meta shards” per keyspace (typically 1, but can be >1 if the meta
range is split).

### 3) Pin and load meta shards even in lazy mode

Introduce the concept of **pinned meta shards**: region shards that must be materialized in kvengine
even when `lazy_load_shards` is enabled.

High-level flow (lazy mode):

```
startup / add-keyspace
  -> compute meta regions (keyspace_prefix + 'm' .. 'n')
  -> pin meta region IDs
  -> load pinned shards into kvengine  [prepare + ingest+recover]

TiCDC schema/meta read
  -> kv_get / kv_scan (meta keys)
  -> served from local kvengine shards (no CDC register dependency)
```

High-level behavior:

- When `lazy_load_shards == false`: unchanged (all shards already loaded).
- When `lazy_load_shards == true`:
  - For every enabled keyspace, compute pinned shard ranges (currently the TiDB meta prefix range
    `[m, n)` under the keyspace prefix).
  - At startup and add-keyspace, load pinned shards using the same bulk shard-load path as eager
    mode, but filtered by the pinned ranges (`StartupShardLoadMode::Lazy { pinned_provider: Some(...) }`
    and `MergedEngine::load_pinned_shards`).
  - For topology changes (split/merge), keep using the region-change observer to maintain pinned
    membership and schedule per-region loads as needed.

Implementation approach (reuse existing machinery):

- Add a small in-memory membership check (e.g., `pinned_regions`) to mark pinned region IDs.
- Reuse the existing lazy loader entrypoint `ensure_region_shard_load_scheduled(region_id)` to start
  the two-stage load with concurrency limiting and timeout/backoff.
- Adjust `handle_load_region_shard` so it **does not early-return** when a load finishes but there
  are no pending CDC register requests, as long as the region is pinned.
  - Today it exits early when `pending_registers` is empty; pinned meta loads must bypass that gate.

Key code locations for the shard-load pipeline:

- `components/replication_worker/src/worker.rs`:
  `ensure_region_shard_load_scheduled` / `schedule_region_shard_load_attempt` /
  `handle_load_region_shard`
- `components/merged_engine/src/lib.rs`: `MergedEngine::load_region_shard`

### 4) When to (re)compute pinned meta shards

Pinned meta shards must remain correct across topology changes (split/merge) in the meta key range.

Trigger points:

1. **Startup (lazy mode only)**: initialize merged_engine with a pinned-range provider so pinned
   shards are loaded during merged_engine startup (before replication_worker begins serving gRPC).
   - Location: `ReplicationWorker::new` passes `StartupShardLoadMode::Lazy { pinned_provider: Some(...) }`
     (`components/replication_worker/src/worker.rs`).
2. **Keyspace add (lazy mode only)**: load pinned shards as part of add-keyspace so the keyspace is
   only considered added after pinned shard loading completes.
   - Location: `handle_add_keyspace` prepares pinned metas, and `handle_load_keyspace_shards`
     calls `MergedEngine::load_pinned_shards` (`components/replication_worker/src/worker.rs`).
3. **Topology changes (split/merge) in the meta key range**: register a `RegionChangeObserver` on
   `MergedEngine`'s `CoprocessorHost` and update pinned regions incrementally on region
   `Create`/`Update`/`Destroy`.
   - This is independent of whether a kvengine shard is loaded (unlike `AppliedAdmin`, which is
     emitted only for loaded shards).
   - Location:
     - Observer wiring: `ReplicationWorker::new` (`components/replication_worker/src/worker.rs`)
     - Handler: `handle_region_changed` (`components/replication_worker/src/worker.rs`)
4. **Periodic ensure (lazy mode only)**: retry/ensure pinned meta shards stay loaded even if a
   previous attempt timed out.
   - Location: the replication_worker main loop (`run` / `handle_msg` paths in
     `components/replication_worker/src/worker.rs`), gated by a coarse interval (e.g. reuse
     `report_region_interval`).
   - Behavior:
     - Iterate the current pinned set (maintained by the observer).
     - Call `ensure_region_shard_load_scheduled` for any pinned meta region that is not loaded.

Recompute logic should be idempotent:

- If a region is already loaded, do nothing.
- If a region is pinned but no longer in the meta range (merge/split moved boundaries), it can be
  unpinned. Unloading is not required; merged_engine will remove shards when regions are destroyed.

### 5) Failure handling and retries

Pinned meta shard loading has two modes:

- **Startup / add-keyspace (fail-fast)**:
  pinned shards are loaded via the bulk shard-load path filtered by pinned ranges
  (`StartupShardLoadMode::Lazy { pinned_provider: Some(...) }` / `MergedEngine::load_pinned_shards`).
  It is acceptable for pinned ranges to have no persisted shard meta yet (e.g. empty/new keyspaces),
  in which case the pinned load is a no-op. Startup / add-keyspace should fail only if shard loading
  itself fails.
- **Runtime topology changes (retryable)**:
  meta splits/merges are handled incrementally by the region-change observer, which pins/unpins
  regions and schedules per-region loads via the existing lazy load pipeline.
  This path may hit transient errors (e.g. `RegionShardMetaNotReady` or DFS failures); keep the
  region pinned and periodically re-schedule loads for pinned-but-unloaded regions (see “Periodic
  ensure” above).

## Observability

Reuse existing shard-load metrics where possible, and add minimal additional visibility:

- Existing (already present):
  - `REP_LOADED_SHARDS` gauge
  - `REP_SHARD_LOAD_IN_FLIGHT` gauge
  - `REP_SHARD_LOAD_DURATION` histogram
  - `REP_SHARD_LOAD_TOTAL{result=...}` counter
- Add (recommended):
  - `tikv_cdc_rep_pinned_regions{keyspace=...}` gauge: number of pinned regions per keyspace.
  - `tikv_cdc_rep_pinned_loaded_regions{keyspace=...}` gauge: number of pinned regions currently
    loaded in kvengine.

Logs:

- Info log when (re)computing meta regions for a keyspace and when scheduling loads.
- Warn log when a keyspace has no discovered meta regions (unexpected) or when repeated failures
  occur.

## Testing plan

Add focused integration tests under `tests/cloud_engine`:

1. **Lazy meta read works without CDC register**
   - Enable `replication_worker.lazy_load_shards = true`.
   - Add/enable a non-default keyspace.
   - Without sending any CDC `Register`, issue `kv_get` / `kv_scan` for a known TiDB meta key in that
     keyspace (e.g., schema version key as constructed in `components/schema/src/sync.rs`).
   - Expect: no `region_error` once meta shard load completes (retry with backoff if needed).

2. **Meta split still readable**
   - With lazy mode enabled and meta shards pinned, split the meta key range in upstream (force a
     region split at a key within `[m, n)`).
   - Ensure pinned set recomputation schedules loading of the new meta region(s).
   - Expect: `kv_scan` over the meta prefix continues to work after the split.

3. **Non-meta shards remain lazy**
   - In lazy mode, verify that a table-data region shard is not loaded unless CDC registers it,
     while meta shard(s) are loaded.

## Rollout

1. Implement pin + load only when `lazy_load_shards` is enabled (no behavior change for default).
2. Run targeted integration tests with lazy mode enabled.
3. Stage rollout:
   - Monitor shard-load metrics and memory.
   - Monitor TiCDC schema initialization reliability (reduced region errors / retries for meta reads).
