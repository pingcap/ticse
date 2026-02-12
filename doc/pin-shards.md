# Always Load TiDB Meta Shards (for `kv_get` / `kv_scan` in lazy shard mode)

## Background

`replication_worker` replays upstream WAL into `merged_engine` (rfengine + kvengine) and exposes:

- TiCDC gRPC (`ChangeData`) for event streaming.
- A small subset of TiKV gRPC (`Tikv`) including `kv_get` / `kv_scan`.

In this codebase, a **shard** is the kvengine representation of a **region** (region ID == shard ID).

When `replication_worker.lazy_load_shards = true`, kvengine starts with an empty shard set and
materializes a region shard only when TiCDC registers the region:

- `components/replication_worker/src/worker.rs`: `ReplicationWorker::new` passes
  `MergedEngineInitOpts { load_shards_on_startup: !lazy_load_shards }` to `MergedEngine::new`.
- `components/replication_worker/src/worker.rs`: `ReplicationWorker::handle_add_keyspace` skips the
  eager “prepare metas + load all shards” path when `lazy_load_shards` is enabled.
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

With `lazy_load_shards` enabled, the meta-region shard(s) may not be loaded yet (because they are
not loaded on startup / keyspace add, and `kv_get` / `kv_scan` do not trigger shard loading).
This makes `kv_get` / `kv_scan` unusable for TiDB meta reads until some other operation happens to
load those shards.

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
  -> load_region_shard(meta regions)   [prepare + ingest+recover]

TiCDC schema/meta read
  -> kv_get / kv_scan (meta keys)
  -> served from local kvengine shards (no CDC register dependency)
```

High-level behavior:

- When `lazy_load_shards == false`: unchanged (all shards already loaded).
- When `lazy_load_shards == true`:
  - For every enabled keyspace, compute meta region IDs as described above.
  - Ensure those region shards are loaded via the existing per-region shard load pipeline:
    - prepare stage: `kv.prepare_shards(...)` (DFS prefetch)
    - load stage: `merged_engine.load_region_shard(region_id)` (ingest + recover)

Implementation approach (reuse existing machinery):

- Add a small in-memory membership check (e.g., `meta_pinned_regions`) to mark pinned region IDs.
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

1. **Startup (lazy mode only)**: after keyspaces are reconstructed from the manifest, compute and
   pin meta regions for each keyspace and schedule loads.
   - Location: `ReplicationWorker::new` (`components/replication_worker/src/worker.rs`) after
     `keyspaces` is populated.
2. **Keyspace add (lazy mode only)**: after the keyspace is inserted and persisted, compute/pin the
   meta regions and schedule loads.
   - Location: `handle_load_keyspace_shards` (`components/replication_worker/src/worker.rs`) in the
     `lazy_load_shards` path.
3. **Topology changes in pinned regions**: when a pinned region applies a split/merge admin command,
   recompute/pin meta regions for that keyspace and schedule loads for any newly covering regions.
   - Source of topology events: `CdcApplyObserver::on_apply_admin` emits `CdcMsg::AppliedAdmin`
     only for **loaded** shards; pinned meta shards are loaded, so this catches meta splits/merges.
   - Location: `handle_applied_admin` (`components/replication_worker/src/worker.rs`).
4. **Periodic upkeep (lazy mode only)**: retry/ensure pinned meta shards stay loaded even if a
   previous attempt timed out or the initial schedule happened before the worker loop started.
   - Location: the replication_worker main loop (`run` / `handle_msg` paths in
     `components/replication_worker/src/worker.rs`), gated by a coarse interval (e.g. reuse
     `report_region_interval` or a dedicated `meta_shard_refresh_interval`).
   - Behavior:
     - Re-run the meta-shard discovery scan described in §2 (single pass over persisted metas).
     - Update the pinned set per keyspace.
     - Call `ensure_region_shard_load_scheduled` for any pinned meta region that is not loaded.

Recompute logic should be idempotent:

- If a region is already loaded, do nothing.
- If a region is pinned but no longer in the meta range (merge/split moved boundaries), it can be
  unpinned. Unloading is not required; merged_engine will remove shards when regions are destroyed.

### 5) Failure handling and retries

Meta shard loading uses the same failure modes as lazy register-driven loads:

- Region meta not ready yet:
  `MergedEngine::load_region_shard` can return `Error::RegionShardMetaNotReady`.
  The existing backoff loop in `handle_load_region_shard` should be reused.
- DFS / IO failures during prepare/load:
  retry is appropriate; failures should be surfaced via logs/metrics.

Because pinned loads may occur without any CDC register requests to “naturally” retrigger them, the
design must ensure retries still happen. Recommended approach:

- Keep the region pinned after a failed attempt.
- Periodically re-run the meta-region computation and re-schedule loads for pinned-but-unloaded
  meta regions (see “Periodic upkeep” above).

## Observability

Reuse existing shard-load metrics where possible, and add minimal additional visibility:

- Existing (already present):
  - `REP_LOADED_SHARDS` gauge
  - `REP_SHARD_LOAD_IN_FLIGHT` gauge
  - `REP_SHARD_LOAD_DURATION` histogram
  - `REP_SHARD_LOAD_TOTAL{result=...}` counter
- Add (recommended):
  - `rep_meta_pinned_regions{keyspace_id=...}` gauge: number of pinned meta regions per keyspace.
  - `rep_meta_loaded_regions{keyspace_id=...}` gauge: number of pinned meta regions currently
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
