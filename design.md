# Design: `include_only_store_addr_keywords` Peer-Move Test

## Goal

Add an integration test that covers this replication-worker scenario:

1. The upstream cluster has 6 TiKV nodes, split into two logical groups:
   - group `G0 = nodes[..3]`
   - group `G1 = nodes[3..]`
2. Start the 6 TiKV nodes and move the initial region layout to `G0`.
3. Add keyspace `A` and write test data into keyspace `A`.
4. Move all regions of keyspace `A` from `G0` to `G1`.
5. Fresh-start a replication worker with
   `ReplicationWorkerConfig::include_only_store_addr_keywords` configured to observe only `G1`.
6. Add keyspace `A` to the replication worker to trigger eager shard loading.
7. Wait for sync and verify shard-stats consistency for keyspace `A`.
8. Add keyspace `B`, write test data into keyspace `B`, and verify that all of its regions are
   still on `G0`.
9. Move all regions of keyspace `B` from `G0` to `G1`.
10. Add keyspace `B` to the replication worker to trigger eager shard loading.
11. Wait for sync and verify shard-stats consistency for keyspace `B`.

The patch must keep the current behavior that fresh bootstrap ignores the store filter. The test
should work with that behavior instead of changing it.

The test should verify upstream and downstream consistency by shard identity and stable
`ShardStats` fields:

- `id`
- `ver`
- `kv_size`
- `entries`
- `max_ts`

This is intentionally shard-based verification from `components/kvengine/src/stats.rs`, not
rep-PD region heartbeat stats.

`total_size` must not be used as an oracle here. In practice, equivalent logical shards can report
different `total_size` values across upstream and downstream because that field includes
layout-dependent size accounting that is not stable enough for this scenario.

## Scope

The test should live in `tests/cloud_engine/cdc/`, not in the failpoint suite:

- no failpoints are required
- the scenario is an ordinary integration flow
- `AGENTS.md` explicitly says failpoint tests belong in `tests/cloud_engine_failpoints/`

The comparison scope should be all regions in the full keyspace range for keyspace `A` and
keyspace `B`.

The test should intentionally include every region in that keyspace range:

- table-data regions
- mixed table/meta regions
- metadata-only regions

`LoadKeyspaceShardMetas(KeyspaceShardMetaScope::All)` should therefore be checked against the exact
upstream whole-keyspace `{region_id -> version}` map, not a table-range subset.

## Why This Test Exists

This scenario exercises a combination that is not covered today:

- keyspace isolation
- store-address filtering
- fresh worker startup before any `add keyspace`
- region movement across the include-only boundary
- eager `add keyspace` shard loading after peer movement

The interesting boundary is a keyspace whose regions are initially invisible to the worker because
all peers are on excluded stores, then later become visible after peer movement onto included
stores.

## Current Repository Behavior

### Store filtering exists only in WAL target selection

`ReplicationWorkerConfig` already exposes both filter knobs. The actual filtering predicate lives in
`components/replication_worker/src/wal.rs:637-694`.

Important behavior:

- `include_only_store_addr_keywords` has higher priority than `skip_store_addr_keywords`
- matching is substring-based against PD store `address`
- PD store `address` comes from `server.addr`, while `status_address` comes from
  `server.status_addr` (`components/cloud_server/src/node.rs:101-112`)

For a deterministic test, the include-only list must use the exact
`cluster.get_node_config(node_id).server.addr` values. Using `status_addr` would be incorrect.

### Fresh bootstrap ignores the store filter

`ReplicationWorker::new` still constructs `MergedEngine::new(ctx.clone(), None, ...)`
(`components/replication_worker/src/worker.rs:213-219`).

Passing `None` means bootstrap discovers the latest backup itself, and
`MergedEngine::recover_from_backup` restores all stores recorded in that backup meta
(`components/merged_engine/src/lib.rs:1067-1316`).

This behavior remains unchanged. The test is designed around it.

### Eager `AddKeyspace` is already the correct path under test

The eager add path is implemented in
`components/replication_worker/src/worker.rs:1935-2192`.

Its relevant properties are:

1. start keyspace service
2. verify TiCDC liveness
3. prepare shard metas twice
4. load keyspace shards
5. persist keyspace state and start rep-PD reporting

This path is suitable for the test. The missing piece is not in `AddKeyspace` itself. The missing
piece is the repository state that `LoadKeyspaceShardMetas` depends on.

### `LoadKeyspaceShardMetas` reads merged rfengine state, not rep-PD

The worker-side request path is:

- `CdcMsg::LoadKeyspaceShardMetas` in `components/replication_worker/src/lib.rs:253-268`
- handled by `ReplicationWorker::handle_load_keyspace_shard_metas`
  (`components/replication_worker/src/worker.rs:2195-2199`)
- forwarded to `MergedEngine::load_keyspace_shard_metas_for_load_mode`
  (`components/merged_engine/src/lib.rs:1016-1031`)

In eager mode, the scope is always `KeyspaceShardMetaScope::All`.

This is the correct readiness oracle for the test, because it directly answers whether merged
rfengine already contains the shard metadata that eager loading needs.

### Rep-PD region stats are still placeholders

Both reporting paths still use fixed placeholder values:

- `approximate_kv_size = 100 * 1024 * 1024`
- `approximate_keys = 1000000`
- `approximate_size = 100 * 1024 * 1024`

See:

- `components/replication_worker/src/worker.rs:1802-1808`
- `components/replication_worker/src/worker.rs:1894-1899`

rep-PD is therefore not a correctness oracle for this scenario.

### Fresh bootstrap and live first-seen replay are not equivalent today

Fresh bootstrap copies persistent region state into merged rfengine:

- engine meta via `write_engine_meta(...)`
- non-engine-meta peer state via `update_peer_state_without_engine_meta(...)`
- truncated state via `truncate_raft_log(...)`
- progress derived from the recovered raft state

See `components/merged_engine/src/lib.rs:1205-1256` and `:1272-1297`.

The live path does not do that. `MergedEngine::update_wal` only creates `RegionProgress` and
records commit/log progress for a first-seen region (`components/merged_engine/src/lib.rs:1610-1704`).

Later, `sync_region` immediately postpones any region that still has no truncated index in merged
rfengine (`components/merged_engine/src/lib.rs:1846-1860`).

That is sufficient for keyspace `A` once `A` is already represented in the backup baseline. It is
not sufficient for keyspace `B`, which becomes visible only after peer movement onto included
stores while the worker is already running.

### The repository already writes installable live-bootstrap state into WAL on the relevant paths

The proposed product change is feasible because the upstream WAL already carries installable state
on the important first-visible paths:

- Snapshot apply writes region state, engine meta, updates raft state, and truncates raft log
  (`components/rfstore/src/store/peer_storage.rs:727-765` and `:787-836`).
- Split-created peers write peer state, engine meta, and initial raft state into the same write
  batch (`components/rfstore/src/store/peer.rs:2655-2722` and
  `components/rfstore/src/store/peer_storage.rs:1001-1024`).

However, include-only filtering can cut region history mid-stream. The first batch visible to the
worker on an included store is not guaranteed to be the batch that first wrote that peer's full
bootstrap image. A later visible batch may carry the installable state. The design must therefore
defer first admission until such a batch appears, rather than assuming the first visible batch is
complete.

## Design Summary

The work is split into four pieces:

1. Add a narrow test-only replication-worker inspection handle.
2. Extract the existing peer-move helper into reusable test support.
3. Add a rare-path live bootstrap for regions that are first seen through filtered WAL.
4. Add a new CDC integration test that uses scheduler-side readiness gates and shard-stat
   verification.

## 1. Narrow Test-Only Inspection Handle

### Why this is needed

The test needs direct access to downstream shard stats through
`Engine::get_shard_stat_opt(region_id)`.

`ReplicationWorker::scheduler()` is already public
(`components/replication_worker/src/worker.rs:468-475`), so no new scheduler API is needed.

What is missing is only a narrow way to inspect the worker's downstream kvengine.

### API

Add a `#[cfg(feature = "testexport")]` getter on `ReplicationWorker`:

```rust
#[cfg(feature = "testexport")]
pub fn test_kv_engine(&self) -> kvengine::Engine
```

This is enough for:

- downstream shard-stat collection
- explicit absence checks before `AddKeyspace`

No broader `MergedEngine` exposure is needed.

### Suggested code location

- `components/replication_worker/src/worker.rs`

## 2. Extract The Existing Peer-Move Helper

### Why reuse is correct

The existing helper already contains the exact sequencing and waiting logic needed by this test:

- add target voters
- wait until target peers apply the region
- wait until pending peers clear
- transfer leader
- remove old voters
- verify final peer set, leader, local shard presence, and local `RegionInfoAccessor` publication

That behavior lives in `components/test_cloud_server/src/tests.rs:1159-1427`.

Copying that logic into a new CDC test would create another manual peer-move implementation with
slightly different waits and failure messages. That is unnecessary risk.

### Recommended extraction

Move these into reusable test support under `components/test_cloud_server/src/` and export them:

- `move_region_to_voter_stores`
- `wait_region_state`

The signatures can stay essentially the same.

## 3. Live Bootstrap For First-Seen Regions

### Problem statement

Keyspace `A` is covered by existing bootstrap behavior once the backup baseline already contains the
regions of interest.

Keyspace `B` is different:

```ascii
keyspace B exists only on G0
        |
        |  move peers to G1
        v
included stores (G1) become the first stores visible to replication_worker
        |
        |  update_wal() sees the region, but only records RegionProgress today
        v
merged rfengine still has no engine meta / peer state / truncated index
        |
        |  sync_region() postpones
        v
LoadKeyspaceShardMetas(B) never becomes ready
```

The worker needs a small repository-side addition: when a region is first seen through filtered
live WAL, merged-engine must materialize the same persistent merged rfengine state that fresh
bootstrap would have created for that region.

### Design requirements

The implementation must satisfy the following constraints:

- Do not change steady-state replay for regions that already exist in merged rfengine.
- Do not write merged rfengine directly inside `update_wal`.
- Preserve the current "decode each WAL write batch first, then mutate in-memory progress, then
  persist in `sync_merged`" structure.
- Keep the hot path cheap. Extra work is acceptable only on the rare first-seen-region path.
- Do not guess missing state. A new region must not be admitted into merged-engine on incomplete
  metadata.

### 3.1 Add a small helper to decode engine meta from a `WriteBatch`

`rfstore::store::peer_storage::load_engine_meta(...)` decodes:

- `KV_ENGINE_META_KEY`
- `KV_ENGINE_META_DIFF_KEY`
- `KV_ENGINE_META_SNAP_DIFF_KEY`

from rfengine and merges the diffs (`components/rfstore/src/store/peer_storage.rs:1146-1237`).

The live path needs the same decoding logic, but sourced from `rfengine::WriteBatch`.

Add a sibling helper in the same file:

```rust
pub fn load_engine_meta_from_wb(
    wb: &rfengine::WriteBatch,
    store_id: u64,
    peer_id: u64,
) -> Option<kvengine::ShardMeta>
```

Keep this local to `peer_storage.rs`. Do not introduce a generic abstraction for "something that
can read peer state"; a small sibling helper is enough and keeps the code obvious.

### 3.2 Track pending live bootstrap state in memory

Add a rare-path structure in merged-engine:

```rust
struct PendingRegionBootstrap {
    region_state: RegionLocalState,
    raft_state: RaftState,
    truncated_index: u64,
    shard_meta: ShardMeta,
    peer_states: Vec<(Bytes, Bytes)>,
}
```

and a field:

```rust
pending_region_bootstraps: HashMap<u64 /* region_id */, PendingRegionBootstrap>
```

Why each field is needed:

- `region_state`: skip/tombstone checks and installation validation
- `raft_state`: candidate ordering plus `RegionProgress` initialization
- `truncated_index`: this is not stored as a normal peer-state key; it must be captured explicitly
- `shard_meta`: required by `LoadKeyspaceShardMetas` and later `Preprocessor::new`
- `peer_states`: replayed through `update_peer_state_without_engine_meta(...)` so the live path
  persists the same non-engine-meta state family as bootstrap

Use `Bytes` clones from the `WriteBatch` state map. That keeps the rare-path storage cheap and
avoids deep-copying state payloads.

### 3.3 Capture a bootstrap candidate when live WAL first exposes enough state

Extend `MergedEngine::update_wal` (`components/merged_engine/src/lib.rs:1610-1704`) as follows.

When `region_progresses.entry(region_id)` is vacant:

1. Read `RegionLocalState` from the current write batch.
2. Keep the existing skip rules for tombstone and otherwise skippable peers.
3. Attempt to collect an installable bootstrap candidate from the same write batch:
   - latest `RaftState`
   - installable `ShardMeta`
   - truncated index from `WriteBatch::get_truncated_idx(peer_id)`, falling back to
     `RAFT_INIT_LOG_INDEX` when the write batch has no explicit truncated-state entry
   - the peer-state key/value list from `WriteBatch::iterate_peer_states(peer_id, ...)`
4. If merged rfengine still has no truncated index for the region and the current batch does not
   yield an installable candidate, defer admission:
   - do not create `RegionProgress`
   - do not error
   - do not record raft-log progress for that region from this batch
5. Only when an installable candidate is available:
   - insert `RegionProgress::new(keyspace_id, region_id)`
   - record the pending bootstrap candidate for later installation
6. Continue recording commit index and raft log entries exactly as today for regions that were
   admitted.

This keeps the hot path structure unchanged while ensuring that every newly admitted region has a
corresponding installable bootstrap candidate. Store progress still advances at the end of
`update_wal`; the deferred region simply remains invisible until a later batch carries enough state.

### 3.4 Candidate ordering must reuse the existing raft-progress ordering

Before `sync_merged` installs the candidate, another included store may expose the same region in a
newer state.

When replacing a pending candidate, use the same ordering already used by
`RegionsRaftProgress::update(...)` (`components/merged_engine/src/lib.rs:2621-2662`):

1. larger `raft_state.last_preprocessed_index`
2. then larger `raft_state.last_index`
3. then larger `raft_state.term`

Do not introduce a second ordering rule based on `commit` or region version. The repository
already has a chosen definition of "newer raft state"; the live path should follow it.

### 3.5 Incomplete first-visible bootstrap is a deferred admission, not a fatal error

For a region that is being admitted into merged-engine for the first time through filtered live
WAL, missing bootstrap state is expected in some real flows.

Typical sequence:

```ascii
region active on excluded stores
        |
        |  peer move / snapshot to included stores
        v
worker sees first included-store WAL batch
        |
        |  batch may contain ordinary log progress only
        |  full bootstrap image may arrive in later visible batch
        v
region must stay deferred until installable batch appears
```

Therefore:

- missing `RaftState` or `ShardMeta` in a first-visible batch means "not installable yet", not
  fatal
- missing truncated-state metadata does not block installation; use
  `max(get_truncated_idx(peer_id).unwrap_or_default(), RAFT_INIT_LOG_INDEX)`
- do not create `RegionProgress` until an installable candidate exists
- keep the deferred state rare-path only; already-known regions still follow the steady-state path

This keeps restart behavior correct enough for the filtered scenario: merged-engine does not admit a
new region on incomplete state, but it also does not assume the first visible batch must contain the
full bootstrap image.

Verified conclusion for deferred-region raft entries:

- the design should make `update_wal` skip raft-log ingestion for a deferred first-seen region;
  the batch must not create `RegionProgress` or record commit/log progress for that region
- this is locally safe for split-created peers because the child region's bootstrap batch is its
  genesis state: peer state, engine meta, and initial raft state are written together with
  `RAFT_INIT_LOG_INDEX`
- this is safe for snapshot-apply as long as the later visible snapshot batch covers all skipped
  logs up to the snapshot boundary; merged-engine installs bootstrap at
  `raft_state.last_preprocessed_index` and continues replay from the next index
- merged-engine itself does not backfill skipped deferred logs; if a later installable batch does
  not subsume the skipped logs, `sync_region` will hit missing raft logs
- therefore this design relies on the proven snapshot-apply and split-created-peer paths for the
  "skip while deferred" behavior; other future installable-first-visible patterns should be treated
  as unproven until checked separately

### 3.6 Install the pending bootstrap inside `sync_region`, before the truncated-index guard

Extend `MergedEngine::sync_region` (`components/merged_engine/src/lib.rs:1846-2077`) before the
current `get_truncated_index(updated_region).is_none()` check.

If merged rfengine has no truncated index for `updated_region`, and
`pending_region_bootstraps` contains a candidate:

1. Persist `shard_meta` with `write_engine_meta(...)`.
2. Replay every captured peer-state key/value pair with
   `update_peer_state_without_engine_meta(...)`
   (`components/merged_engine/src/lib.rs:2446-2470`).
3. Persist truncated state with `truncate_raft_log(updated_region, updated_region, keyspace_id,
   truncated_index)`.
4. Update the in-memory `RegionProgress`:
   - `progress.synced_index = max(progress.synced_index, raft_state.last_preprocessed_index)`
   - `progress.update_commit_index(raft_state.commit)`
   - `progress.update_last_index(raft_state.last_index)`
5. Remove the pending candidate.
6. Continue the same `sync_region` call instead of returning `Postponed`.

This is the missing equivalence with fresh bootstrap.

Why this shape is correct:

- `LoadKeyspaceShardMetas` only needs engine meta; it becomes available immediately after install.
- `Preprocessor::new` reconstructs its view from engine meta plus region state
  (`components/merged_engine/src/preprocessor.rs:37-104`), so the copied peer-state family is
  sufficient.
- The parent-first postpone behavior still remains as the defensive fallback when no candidate is
  available. The new path only bypasses that postpone when upstream WAL has already supplied a full
  installable region image.

### 3.7 Cleanup rules

When a region is destroyed, remove any stale pending bootstrap together with the other per-region
merged-engine state. The obvious hook is `destroy_regions`
(`components/merged_engine/src/lib.rs:2277-2309`).

If a later visible batch marks the region skippable before installation, also drop the pending
bootstrap for that region.

Pending bootstrap state remains in-memory only. It does not need manifest persistence because:

- only complete candidates are stored
- deferred first-visible batches do not create merged-engine region state
- once installed, the region is recoverable from merged rfengine like any other region

### Performance notes

This path stays off the steady-state hot path:

- already-known regions still follow the current fast path
- the extra decode work happens only on first admission of a new region
- candidate storage uses `Bytes` clones, not deep copies
- merged rfengine is still written only in `sync_merged`
- no new engine-wide scans are introduced

## 4. New Integration Test

### File layout

- new file: `tests/cloud_engine/cdc/include_only_store_move_peer.rs`
- update module list: `tests/cloud_engine/cdc/mod.rs`

### Why use `ReplicationWorker` directly

This test needs all of the following at the same time:

- direct `ReplicationWorker::scheduler()` access
- direct downstream kvengine access through the new `test_kv_engine()` getter
- precise control over worker startup relative to backup timing, peer movement, readiness polling,
  and `AddKeyspace`

`CloudWorker` adds an HTTP layer that this test does not need.

### Test setup rules

1. Use a 6-node cluster with DFS and `rfengine.lightweight_backup = true`.
2. Use the upstream PD client for manual peer movement.
3. Disable PD default operators before any manual movement.
4. Derive topology from the running cluster:
   - node list from `ServerCluster::get_nodes()` (`components/test_cloud_server/src/cluster.rs:315`)
   - store IDs from `get_store_id(node_id)` (`:287`)
   - exact include-only store addresses from `get_node_config(node_id).server.addr` (`:319`)
5. Do not hardcode keyspace IDs or table IDs.

### Keyspace creation approach

Do not use `ServerCluster::create_keyspace()` for this test. It auto-splits table boundaries
(`components/test_cloud_server/src/cluster.rs:1206-1239`), which is stronger than this scenario
needs and changes the region layout.

Instead:

1. allocate a new keyspace ID from `KeyspaceManager::new_keyspace_id(1)`
   (`components/test_cloud_server/src/keyspace.rs:119-124`)
2. create it with `create_single_keyspace(...)`
   (`components/test_cloud_server/src/keyspace.rs:81-102`)
3. use `CreateKeyspaceOptions { table_count: 1, schema_enable_ratio: 0.0, .. }`
   (`components/test_cloud_server/src/keyspace.rs:329-342`)
4. discover the only table ID from `get_all_available_tables()`
   (`components/test_cloud_server/src/keyspace.rs:496-505`)
5. call `client.split_keyspace(keyspace_id)` to split only keyspace boundaries
   (`components/test_cloud_server/src/client.rs:2020-2032`)
6. split the table range at two row keys created with `make_row_key(...)`
   (`components/test_cloud_server/src/keyspace.rs:793-796`)
7. after each split, use `cluster.wait_region_replicated(split_key, 3)`
   (`components/test_cloud_server/src/cluster.rs:515-545`)

This layout intentionally does not split at table boundaries. Whole-keyspace verification is
therefore the correct oracle: every region in the keyspace range participates, regardless of
whether it contains table data, TiDB metadata, or both.

### Using `KeyspaceTestService` without changing the path under test

`ReplicationWorker::handle_add_keyspace` constructs the normal provisioned service from
`pd_url` and `cdc_addr` (`components/replication_worker/src/worker.rs:1948-1970`).

The test should still exercise that path.

`KeyspaceTestService` from `components/test_cloud_server/src/ticdc.rs:131-251` is used only as:

- a provider of a disposable test PD endpoint
- a provider of a mock TiCDC endpoint
- a handle for later assertions against that keyspace PD

The actual add flow remains the normal worker path:

```rust
CdcMsg::AddKeyspace {
    keyspace_id,
    pd_url: keyspace_svc.pd_url().to_owned(),
    cdc_addr: keyspace_svc.cdc_addr().to_owned(),
    cb,
}
```

### Detailed test flow

#### Phase 0: cluster setup

1. Build the 6-node cluster.
2. Wait for the initial region to stabilize.
3. Disable PD default operators.
4. Derive:
   - `group0_nodes = nodes[..3]`
   - `group1_nodes = nodes[3..]`
   - `group0_store_ids`
   - `group1_store_ids`
   - `group1_store_addrs = cluster.get_node_config(node_id).server.addr.clone()`

#### Phase 1: force the baseline layout to `G0`

Move every existing upstream region to `group0_store_ids` using the extracted
`move_region_to_voter_stores(...)` helper.

This ensures that later splits inherit `G0` placement unless the test moves them explicitly.

#### Phase 2: create keyspace `A` on `G0`

1. Create keyspace `A` with one table and no schema files.
2. Split keyspace boundaries and then split the table at two row keys.
3. Write a small deterministic batch with `ClusterKeyspaceClient::keyspace_put_kv(...)`
   (`components/test_cloud_server/src/keyspace.rs:643-669`).
4. Enumerate the full upstream keyspace region set with:
   - `(start, end) = ApiV2::get_keyspace_range_by_id(keyspace_a_id)`
   - `regions_a = client.scan_regions(start, end)`
     (`components/test_cloud_server/src/client.rs:1576-1615`)
5. Assert that every region in `regions_a` is still on `group0_store_ids`.

Do not hardcode the region count. Use whatever `scan_regions` returns.

#### Phase 3: move keyspace `A` to `G1`

Move every region in `regions_a` to `group1_store_ids`, forcing leadership onto `G1`.

Record the final upstream map:

- key: `region_id`
- value: `region_epoch.version`

This map is the authoritative expected shard set for the later readiness gate and stat comparison.

#### Phase 4: take the backup used by fresh worker bootstrap

Take a lightweight backup only after keyspace `A` has already been:

- created
- written
- fully moved to `G1`

This keeps bootstrap behavior unchanged while guaranteeing that `A` is already recoverable from the
backup baseline.

#### Phase 5: fresh-start the replication worker

Construct `ReplicationWorkerConfig` with:

- `enabled = true`
- fresh `grpc_addr` and `advertise_addr`
- `sync_interval = 1s`
- `report_region_interval = 1s`
- `enable_resolve_lock = true`
- `lazy_load.enabled = false`
- `include_only_store_addr_keywords = group1_store_addrs`
- `merged_engine.mem_table_size = cluster.get_mem_table_size()`

Then:

1. create `ReplicationWorker` directly
2. obtain:
   - `scheduler = worker.scheduler()`
   - `rep_kv = worker.test_kv_engine()`
3. spawn `worker.run()` on a dedicated thread
4. register cleanup that:
   - sends `CdcMsg::Stop`
   - joins the worker thread

#### Phase 6: wait until keyspace `A` metas are ready, then add `A`

Before `AddKeyspace(A)`:

1. assert that downstream shards for `regions_a` are still absent in `rep_kv`
2. poll `LoadKeyspaceShardMetas(A)` through the scheduler
3. require:
   - `scope == KeyspaceShardMetaScope::All`
   - returned `{region_id -> meta.ver}` exactly matches the recorded upstream `A` map

Only after that readiness check succeeds:

1. create `KeyspaceTestService` for `A`
2. send `CdcMsg::AddKeyspace` with paired callback
3. wait for `Ok(())`
4. optionally wait until the merged worker store appears in the keyspace-`A` test PD

This removes the race between `AddKeyspace` and shard-meta visibility.

#### Phase 7: verify shard stats for keyspace `A`

Compare upstream and downstream normalized shard-stat maps for the expected `A` region IDs.

Use retry loops, not sleeps.

#### Phase 8: create keyspace `B` on `G0` while the worker is already running

Repeat the same manual creation pattern for keyspace `B`:

1. create keyspace `B` with one table and no schema files
2. split keyspace boundaries and two row keys
3. write a small deterministic batch
4. enumerate `regions_b` from the full keyspace range
5. assert that every region in `regions_b` is still on `group0_store_ids`

At this point keyspace `B` exists upstream, but the worker has not received `AddKeyspace(B)`.

#### Phase 9: move keyspace `B` to `G1`

Move every region in `regions_b` to `group1_store_ids`, again forcing leadership onto `G1`.

Record the final upstream `{region_id -> version}` map for `B`.

This is the phase that exercises the live first-seen bootstrap path.

#### Phase 10: wait until keyspace `B` metas are ready, then add `B`

Again, do not call `AddKeyspace(B)` immediately after the move.

Instead:

1. assert downstream shards for `regions_b` are still absent before `AddKeyspace`
2. poll `LoadKeyspaceShardMetas(B)`
3. require:
   - `scope == KeyspaceShardMetaScope::All`
   - returned `{region_id -> meta.ver}` exactly matches the recorded upstream `B` map

That readiness condition means:

- included stores have emitted the moved regions into worker-visible WAL
- merged-engine has installed live bootstrap state for those first-seen regions
- eager `AddKeyspace(B)` can prepare and load shards deterministically

Only then:

1. create `KeyspaceTestService` for `B`
2. send `CdcMsg::AddKeyspace`
3. wait for `Ok(())`
4. optionally wait for merged-store registration in the keyspace-`B` test PD

#### Phase 11: verify shard stats for keyspace `B`

Compare upstream and downstream normalized shard-stat maps for the expected `B` region IDs.

This is the end-to-end assertion that a keyspace initially outside the include-only boundary can
become visible later and still be loaded eagerly and correctly.

## Verification Strategy

The primary oracle is shard consistency.

### Upstream region map

For each keyspace under verification:

1. enumerate whole-keyspace regions with:
   - `(start, end) = ApiV2::get_keyspace_range_by_id(keyspace_id)`
   - `client.scan_regions(start, end)`
2. build a map:
   - key: `region_id`
   - value: `region_epoch.version`

This map is used twice:

- as the readiness gate for `LoadKeyspaceShardMetas`
- as the expected region set for shard-stat comparison

### Upstream shard stats

For each expected region ID:

1. query the region leader from PD
2. map leader store ID to node ID
3. read upstream stats from that leader's local kvengine through `get_shard_stat_opt(region_id)`

Normalize each result to:

- `id`
- `ver`
- `kv_size`
- `entries`
- `max_ts`

The field definitions are in `components/kvengine/src/stats.rs:436-475`.

### Downstream shard stats

For the same expected region IDs:

1. call `rep_kv.get_shard_stat_opt(region_id)`
2. require presence only after the matching `AddKeyspace`
3. normalize to the same field set

### Comparison rule

Use retry loops and assert that:

- the downstream map has exactly the expected region IDs
- the normalized upstream and downstream maps are equal on that expected region set

The retry error should include:

- missing downstream region IDs
- unexpected downstream region IDs
- differing normalized stats

## Local Test Helpers

Keep the test file small by introducing a few local helpers:

- `create_keyspace_with_one_table(...)`
- `split_table_rows(...)`
- `scan_keyspace_regions_upstream(...)`
- `assert_regions_on_store_group(...)`
- `load_keyspace_shard_metas_via_scheduler(...)`
- `wait_keyspace_shard_metas_ready(...)`
- `add_keyspace_via_scheduler(...)`
- `collect_upstream_shard_stats(...)`
- `collect_downstream_shard_stats(...)`
- `assert_shard_stats_eventually_match(...)`

Only the peer-move helper should be shared outside the test.

## Expected File Changes

- `components/replication_worker/src/worker.rs`
  - add `test_kv_engine()` under `testexport`
- `components/test_cloud_server/src/...`
  - extract and export the region peer-move helper
- `components/rfstore/src/store/peer_storage.rs`
  - add `load_engine_meta_from_wb(...)`
- `components/merged_engine/src/lib.rs`
  - add the rare-path live bootstrap support for first-seen filtered regions
- `components/merged_engine/MAINTAINER_GUIDE.md`
  - document the new live-bootstrap behavior if it is implemented
- `tests/cloud_engine/cdc/include_only_store_move_peer.rs`
  - new integration test
- `tests/cloud_engine/cdc/mod.rs`
  - register the new module

## Non-Goals

- changing the current behavior that fresh bootstrap ignores the store filter
- changing rep-PD heartbeat stats in this patch
- using lazy mode or CDC-register-based shard loading in this patch
- adding a generic shard-inspection framework beyond the one narrow test-export getter
- broad refactors in `components/`

## Risks And Mitigations

### Risk: backup timing accidentally hides the scenario

Mitigation:

- take the backup only after keyspace `A` has already moved to `G1`
- do not add any store filtering into bootstrap

### Risk: the test uses the wrong address field for store filtering

Mitigation:

- derive include-only values from `server.addr`
- do not use `status_addr` for the filter

### Risk: `AddKeyspace` races shard-meta visibility

Mitigation:

- never call `AddKeyspace` directly after peer movement
- first wait until `LoadKeyspaceShardMetas` returns `scope == All` and exactly matches the
  upstream whole-keyspace `{region_id -> version}` map

### Risk: whole-keyspace verification accidentally checks regions that never crossed the include-only boundary

Mitigation:

- move all regions in the keyspace range to `G1`, not only a user-data subset
- derive the expected region set from the upstream whole-keyspace range before readiness/stat
  checks
- use the same upstream whole-keyspace set for movement, readiness, downstream absence, and
  shard-stat comparison

### Risk: dynamic IDs make the test nondeterministic

Mitigation:

- allocate keyspaces dynamically
- discover table IDs from keyspace metadata
- never hardcode table IDs or store IDs

### Risk: `ServerCluster::create_keyspace()` changes the region layout

Mitigation:

- create the keyspace manually with `create_single_keyspace(...)`
- split only keyspace boundaries and explicit row keys

### Risk: live bootstrap adds hot-path cost

Mitigation:

- keep the new logic on the rare first-seen-region path only
- store only `Bytes` clones for the candidate
- keep all merged rfengine writes in `sync_merged`

### Risk: first visible filtered WAL batch is incomplete

Mitigation:

- do not assume the first visible batch contains a full bootstrap image
- defer first admission until a later visible batch carries installable state
- use `RAFT_INIT_LOG_INDEX` when truncated-state metadata is absent but the rest of the bootstrap
  image is installable

### Risk: `total_size` is not a stable cross-cluster oracle

Mitigation:

- compare only `id`, `ver`, `kv_size`, `entries`, and `max_ts`
- exclude `total_size` from the normalized assertion set

## Recommended Implementation Order

1. Extract the peer-move helper into reusable `test_cloud_server` support.
2. Add `load_engine_meta_from_wb(...)` plus the merged-engine live-bootstrap path.
3. Add `test_kv_engine()` under `testexport`.
4. Add the new CDC integration test with scheduler-side readiness gating.

This order keeps the correctness-critical repository change reviewed before the end-to-end test that
depends on it.
