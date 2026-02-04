# RegionInfoAccessor Integration for Replication Worker

## Goal

Decouple `ReplicationWorker::report_regions_loop` from `kvengine::Engine` by
reusing `RegionInfoAccessor`. Region metadata should be sourced from
`CoprocessorHost::on_region_changed` events emitted by merged_engine, and the
report loop should iterate regions via `RegionInfoAccessor::seek_region`.

Key decisions:
- Always report merged_engine regions as `StateRole::Leader`.
- `keyspace_id == 0` is not used by replication_worker.

## Background and Current Behavior (for context)

`report_regions_loop` currently:
- Pulls shard IDs from `kvengine::Engine::get_keyspace_shards`, then loads
  per-region metadata from rfengine via `rfstore::store::load_last_peer_state`.
  This couples the report loop to kvengine/rfengine metadata paths and incurs
  per-region engine reads. (`components/replication_worker/src/worker.rs`,
  `report_regions_loop`)
- Uses `peer_is_skippable` (tombstone/uninitialized) to filter. The helper is
  in `components/merged_engine/src/lib.rs`.
- Treats `get_keyspace_shards(None)` as keyspace removal and exits the loop.

The refactor keeps the semantics but switches the source of region metadata to
RegionInfoAccessor.

## High-level Design

### Ownership and Wiring

**MergedEngine owns the RegionInfoAccessor and its CoprocessorHost**
- Create a `CoprocessorHost` and a `RegionInfoAccessor` in `MergedEngine::new`.
- Store both inside `MergedEngine`; expose `get_region_info_accessor()` that
  returns a clone for replication_worker.
- `RegionInfoAccessor::new` registers a region-change observer into the host.
- Call `region_info_accessor.stop()` in `MergedEngine::close` so the worker
  thread is stopped before shutdown completes.

This keeps the RegionInfoAccessor lifecycle tied to merged_engine and allows
replication_worker to query region metadata without touching kvengine.

```
MergedEngine (sync_region / destroy_regions)
        |
        v
CoprocessorHost::on_region_changed
        |
        v
RegionInfoAccessor (skiplist by end_key)
        |
        v
ReplicationWorker::report_regions_loop
```

### Event Emission Points

MergedEngine is responsible for notifying region changes via
`CoprocessorHost::on_region_changed`:

1. **Create**
   - When a preprocessor is inserted into `MergedEngine::preprocessors`.
     - Includes startup preload in `MergedEngine::new`.
     - Includes the first time a region is seen in `sync_region`.
   - Event: `RegionChangeEvent::Create`, role: `StateRole::Leader`.
   - Only emit if the region has peers (should always hold for merged_engine).

2. **Update**
   - When `Preprocessor::sync_region` applies a `preprocessed_region`.
   - Change `Preprocessor::sync_region` to return a boolean (or `Option`) so
     callers can emit **Update** only when metadata actually changed.
   - Event: `RegionChangeEvent::Update(RegionChangeReason::ChangePeer)`,
     role: `StateRole::Leader`.
   - Reason is not used by `RegionInfoAccessor`, but we still send a stable
     value to keep semantics consistent with raftstore.

3. **Destroy**
   - When a preprocessor is removed in `MergedEngine::destroy_regions`.
   - Event: `RegionChangeEvent::Destroy`, role: `StateRole::Leader`.
   - Emit **before** removing the preprocessor so we still have the region
     metadata to pass to observers.

**Leader ID note**
- We do **not** emit `UpdateLeader`. `RegionInfoAccessor` will keep `leader_id`
  at 0, which is fine because replication_worker always reports
  `region.get_peers()[0]` as leader and does not use `leader_id`.

**Rationale:** these are the only points where region metadata changes in
merged_engine. Emitting events here preserves correctness while keeping the
hot path lean (no per-entry notifications).

### Reporting Loop (kv-free)

`report_regions_loop` switches from `kv.get_keyspace_shards` to
`RegionInfoAccessor::seek_region`:

1. Compute the keyspace range:
   - `start_raw = ApiV2::get_keyspace_prefix_by_id(keyspace_id)`
   - `end_raw = ApiV2::get_keyspace_prefix_by_id(keyspace_id + 1)`
2. Encode both with `codec::bytes::encode_bytes`, because region keys are
   stored in encoded (outer) key format.
3. Call `region_info_accessor.seek_region(&start_enc, callback)` and collect
   regions inside the callback. The callback is synchronous and **cannot
   `await`**, so cloning into a local `Vec<Region>` is required to use the
   async PD heartbeat API after the callback returns.
   - For each `RegionInfo`, stop when `region.start_key >= end_enc`.
   - Skip any region with empty peers (defensive).
4. For each collected region:
   - Trim keyspace prefix using `ReplicationWorker::trim_keyspace_prefix`.
   - Validate that the decoded raw keyspace prefix matches `keyspace_id`.
     If it does not, skip the region and log once per loop (stale overlap).
   - Always report leader as `region.get_peers()[0].clone()` (single peer).
5. Sleep for `interval` between rounds.

Important: do **not** treat “no regions found” as keyspace removal. The report
loop is stopped by keyspace teardown (abort/join) instead.

## Correctness Notes

- RegionInfoAccessor is eventually consistent; periodic reporting tolerates
  temporary lag.
- Always reporting leader avoids leader-only filters in PD/TiCDC paths.
- Update is emitted only when metadata changes, not on every log entry.
- Destroy is sent before removing preprocessors to avoid dropping metadata
  without notification.
- Keyspace 0 is not used, so a non-empty keyspace prefix is always expected.
- If `seek_region` yields a region whose decoded keyspace prefix does not match
  `keyspace_id`, skip it to avoid cross-keyspace misreporting during
  transient overlap.

## Performance Notes

- `seek_region` uses a skiplist; range iteration is O(log N + K).
- Avoids `kv.get_keyspace_shards` and per-region `load_last_peer_state`.
- No extra allocations on the hot path beyond the periodic report loop.
- Event emission is bounded by metadata changes (split/merge/conf change),
  not by the number of applied entries.

## Planned Code Touch Points

- `components/merged_engine/src/lib.rs`
  - Add `CoprocessorHost` + `RegionInfoAccessor` fields.
  - Emit Create/Destroy events at preprocessor insert/remove.
  - Expose `get_region_info_accessor()`.
  - Stop `RegionInfoAccessor` in `MergedEngine::close`.
- `components/merged_engine/src/preprocessor.rs`
  - Make `sync_region` surface whether the region actually changed.
- `components/replication_worker/src/worker.rs`
  - Replace kvengine-based discovery with `RegionInfoAccessor::seek_region`.
  - Collect regions inside the `seek_region` callback, then `await` heartbeats.
  - Add a keyspace-prefix validation path when trimming keys.

## Testing Suggestions

- Unit test: inject a fake region through `RegionInfoAccessor` and verify
  `report_regions_loop` trims keyspace prefix and filters by keyspace range.
- Unit test: a region whose raw keyspace prefix mismatches should be skipped.
- Integration test: add/remove keyspace and ensure report loop is aborted
  without relying on kvengine shard maps.
