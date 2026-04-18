# Design: Separate Installable Bootstrap From Deferred Split-Child State In `merged_engine`

## Goal

Fix the replay bug described in [rca-1-0.md](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/rca-1-0.md) without changing online rfstore or kvengine behavior.

The design must:

- keep ordinary first-seen live bootstrap for non-split peers
- keep the existing missing-shard skip path for intentionally unloaded regions
- avoid any new rfstore requirement such as forcing `initial_flush` to rewrite full meta
- remain correct across replication-worker restart

## Terms

- `origin bootstrap payload`: first-seen peer state decoded directly from upstream WAL by `collect_pending_region_bootstrap()` in [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:3005)
- `merged bootstrap`: child peer state, child `engine_meta`, and initial raft state written into merged rfengine by parent split preprocessing in [components/rfstore/src/store/peer.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer.rs:2679)
- `installable bootstrap`: replay-local state derived from the origin bootstrap payload and used only for ordinary first-seen peers
- `deferred split child`: replay-local state for a split-created peer whose replay must wait for parent-authored merged bootstrap

The central rule is:

- ordinary first-seen peers may enter replay from installable bootstrap
- split-created peers may enter replay only after merged bootstrap exists

## Problem

### 1. Current replay uses one bootstrap concept for two different situations

`update_wal()` collects `PendingRegionBootstrap` for an uninstalled peer as soon as the batch contains `RegionLocalState`, `RaftState`, and decodable `engine_meta`:

- collection: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1695)
- decode helper: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:3005)
- WAL-meta decode also applies same-batch meta diffs: [components/rfstore/src/store/peer_storage.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer_storage.rs:1273)

Later `sync_region()` installs that payload immediately when merged rfengine does not yet contain the region:

- gate and install call: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1915)
- install body: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:2471)

That single path is valid for ordinary first-seen peers and invalid for split-created children.

### 2. Split-created child meta is parent-dependent by construction

`ShardMeta::new_split()` always creates a child with `parent: Some(parent)`:

- [components/kvengine/src/meta.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/kvengine/src/meta.rs:261)

`initial_flushed()` is simply `parent.is_none()`:

- [components/kvengine/src/meta.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/kvengine/src/meta.rs:257)

`apply_initial_flush()` replaces that parented meta with a fresh standalone meta:

- [components/kvengine/src/meta.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/kvengine/src/meta.rs:863)

This means:

- split child meta seen in origin WAL may be syntactically complete
- but correct local replay still depends on parent split replay

The existing backup-recovery path already follows that dependency. When recovering from backup, merged_engine explicitly copies parent-version state keys for children whose `parent.id != region_id`:

- [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1281)

Replay should follow the same dependency boundary.

### 3. Parent split replay already writes the authoritative child bootstrap

During split preprocessing, the parent region writes bootstrap data for every new child into merged rfengine:

- child peer state: [components/rfstore/src/store/peer.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer.rs:2701)
- child full `engine_meta`: [components/rfstore/src/store/peer.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer.rs:2708)
- child initial raft state: [components/rfstore/src/store/peer.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer.rs:2712), [components/rfstore/src/store/peer_storage.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer_storage.rs:1001)

That write already clears diff keys because full `engine_meta` is written through the ordinary rfstore helper:

- [components/rfstore/src/store/peer_storage.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer_storage.rs:1054)

`Preprocessor::new()` later reconstructs replay state from those merged-side keys:

- [components/merged_engine/src/preprocessor.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/preprocessor.rs:37)

So merged_engine already has a correct bootstrap writer for split children. The bug is not missing metadata emission. The bug is admitting split-child replay from the wrong source.

### 4. The current failure crosses the missing-shard branch after replay progress already advanced

After preprocessing entries, `sync_region()` persists rewritten raft state, advances `progress.synced_index`, flushes the raft write batch, and only then checks whether the kv shard exists:

- preprocessing and progress advance: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1930)
- missing-shard skip branch: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:2115)

That branch is correct for intentionally unloaded regions. It is not correct for an active split child whose parent split has not yet materialized the child locally.

### 5. Persisted restart state only covers installed peers today

Manifest currently persists:

- store progress
- keyspace state
- `uncommitted_entries` cloned from `region_progresses.entries`

Relevant code:

- manifest payload build: [components/merged_engine/src/manifest.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/manifest.rs:163)
- `uncommitted_entries` payload: [components/merged_engine/src/manifest.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/manifest.rs:180)

Restart recovery reconstructs `RegionProgress` only for peers already present in merged rfengine:

- [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1378)

That means `uncommitted_entries` alone is not enough for an uninstalled deferred split child.

If `sync_merged()` persists a checkpoint after `update_wal()` has already advanced `store_progress`
past child WAL, but before parent replay has installed the child into merged rfengine, then restart
will not reread that earlier WAL and the existing recovery path will not rebuild the child either.

So "process-local only" is not restart-safe once a successful checkpoint may exist with:

- persisted `store_progress` already beyond the buffered child WAL
- buffered child log counters present only in manifest or memory
- no installed child peer yet present in merged rfengine

Ordinary installable bootstrap is different: it is consumed before any successful checkpoint can be
persisted without the region becoming installed. Deferred split-child state is not.

## Design Summary

Keep the direct live-bootstrap path for ordinary first-seen peers.

Treat split-created peers as a different replay state:

1. detect a split-created child from the first origin bootstrap payload that still carries `parent.id != region_id`
2. store that fact as deferred split-child state rather than as installable bootstrap
3. keep buffering the child WAL in `RegionProgress`
4. in `sync_region()`, postpone while merged bootstrap is still absent
5. begin replay only after parent split preprocessing has written merged bootstrap
6. persist deferred split-child state together with manifest progress so restart preserves buffered child WAL
7. keep ordinary installable bootstrap process-local and unchanged

The key structural change is to separate the two concepts instead of attaching a flag to one shared bootstrap object.

## Proposed Design

### 1. Split replay-local bootstrap state into two explicit structures

Replace the single replay-local bootstrap concept with two separate states.

`installable bootstrap` is for ordinary first-seen peers only:

```rust
struct InstallableRegionBootstrap {
    region_state: RegionLocalState,
    raft_state: RaftState,
    truncated_index: u64,
    shard_meta: ShardMeta,
    peer_states: Vec<(Bytes, Bytes)>,
}
```

`deferred split child` is for split-created peers only:

```rust
struct DeferredSplitRegion {
    keyspace_id: u32,
}
```

In memory:

- `installable_region_bootstraps: HashMap<u64, InstallableRegionBootstrap>`
- `deferred_split_regions: HashMap<u64, DeferredSplitRegion>`
- `region_progresses: HashMap<u64, RegionProgress>` continues to hold the buffered log counters for both installed peers and deferred split children

For split-created peers, the origin bootstrap payload is used only to classify the region. It is not kept as future installation data.

This is the main consequence of splitting the concepts:

- ordinary peers keep the origin-derived install path
- split-created peers keep only the wait-for-parent state

### 2. Detect split-created children from the first usable origin bootstrap payload

When `collect_pending_region_bootstrap()` succeeds for an uninstalled peer, classify the peer from decoded `shard_meta`:

- split-created child if `bootstrap.shard_meta.parent.is_some()`
- and `bootstrap.shard_meta.parent.as_ref().unwrap().id != region_id`

If classified as a split-created child:

- insert `region_id` into `deferred_split_regions`
- remove any stale `installable_region_bootstrap` for that region
- do not store the full origin bootstrap payload

If not classified as a split-created child:

- keep the ordinary installable bootstrap path

This classification must remain sticky until merged bootstrap exists for the region or the region is dropped. Once a region enters `deferred_split_regions`, later origin batches must not move it back into the installable-bootstrap path.

Reason:

- `load_engine_meta_from_wb()` already applies same-batch meta diffs
- a later origin batch may therefore decode to parentless meta
- that later decode does not change the replay dependency for a peer that was first seen as split-created

The predicate must stay `parent.id != region_id`, not merely `parent.is_some()`.

Reason:

- merge target metadata can carry `parent.id == region_id` and is not a split-created child dependency:
  [components/kvengine/src/meta.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/kvengine/src/meta.rs:1638)
- rfstore does not generate snapshots for `!initial_flushed` peers before `initial_flush` commits, so a first-seen live peer whose full meta still carries a different parent is the local split-time child state, not an ordinary snapshot-restored standalone peer:
  [components/rfstore/src/store/peer_storage.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer_storage.rs:189)

If the first usable origin bootstrap payload is already parentless, merged_engine no longer has reliable replay-local evidence that the peer on this store was born from a local split rather than from another mechanism such as move-peer or snapshot restore. In that case the design keeps the ordinary installable-bootstrap path.

Across restart, this classification must remain sticky until either:

- merged bootstrap exists for the region
- or the region is dropped before installation

### 3. Keep ordinary live bootstrap unchanged

For regions not present in `deferred_split_regions`, keep the current behavior:

- `update_wal()` may collect installable bootstrap
- `sync_region()` may install it immediately when merged bootstrap is absent

That path is still required for ordinary first-seen peers such as move-peer or snapshot-like arrivals where no parent replay will write bootstrap data into merged rfengine.

Across restart, `installable_region_bootstraps` is intentionally forgotten. It is not restored from manifest. It is reconstructed only when restart re-reads origin WAL before any durable checkpoint has been persisted past that WAL.

### 4. Create `RegionProgress` for either explicit state, not only for installable bootstrap

Today a first-seen region enters `region_progresses` only when either:

- merged rfengine already contains the region
- or `PendingRegionBootstrap` was collected

After splitting the concepts, a first-seen region should enter `region_progresses` when either:

- merged rfengine already contains the region
- installable bootstrap exists
- deferred split-child state exists

That allows merged_engine to buffer child WAL immediately while still refusing to install child bootstrap from origin payload.

### 5. Change the `sync_region()` gate to match the real dependency

Replace the current bootstrap gate with explicit state selection:

```text
if merged bootstrap exists:
    drop stale installable bootstrap
    drop deferred split-child state
    continue normal replay
else if region is a deferred split child:
    postpone
else if installable bootstrap exists:
    install installable bootstrap
    continue normal replay
else:
    postpone
```

The readiness check should express merged-side bootstrap presence, not "truncated index was explicitly written".

The current `self.raft.get_truncated_index(region_id).is_some()` check in `sync_region()` is still usable as the implementation detail for "peer exists in merged rfengine":

- [components/rfengine/src/peers.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfengine/src/peers.rs:142)

The important subtlety is that parent split preprocessing writes child `RegionLocalState`, full
`engine_meta`, and initial `RaftState` in one merged rfengine batch, but it does not write an
explicit truncate record:

- [components/rfstore/src/store/peer.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer.rs:2701)
- [components/rfstore/src/store/peer_storage.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/rfstore/src/store/peer_storage.rs:1001)

So the helper must be named after the real dependency, for example `merged_bootstrap_exists()`,
even if the fast path continues using `get_truncated_index(...).is_some()` under the hood.

No extra "child shard must already exist in kvengine" gate is required. `sync_region(parent)`
writes the child merged bootstrap during preprocessing and then applies the parent split to kvengine
before the child region can run again in the queue. If the parent shard is intentionally unloaded,
the child should still proceed through the existing installed-but-unloaded path.

### 6. Split-created peers drop origin bootstrap after classification

For a deferred split child, the origin bootstrap payload has no replay authority after classification.

Replay for that child will begin from merged bootstrap written by the parent split path. The child therefore does not need:

- stored origin `peer_states`
- stored origin `shard_meta`
- stored origin `raft_state`
- stored origin `truncated_index`

for future installation.

Those fields remain necessary for ordinary installable bootstrap. They are unnecessary for deferred split children.

This is narrower and clearer than carrying serialized origin bootstrap that replay will never install.

### 7. Parent split replay remains the only bootstrap authority for split children

For a split-created child, replay may begin only after parent replay has already written:

- child peer state
- child full `engine_meta`
- child initial raft state

into merged rfengine.

That merged bootstrap is the correct source of truth because:

- it is produced by the same replay path that also applies `BatchSplit` to kvengine
- it preserves the existing split dependency ordering in merged replay
- it avoids admitting split-child replay from origin state that has no corresponding local shard yet

No rfstore behavior change is required.

In particular, this design intentionally does not require:

- forcing `initial_flush` to emit a full meta rewrite
- disabling meta diff
- changing `write_engine_meta_diff()` thresholds

### 8. Persist deferred split-child state in manifest

Keep `installable_region_bootstraps` purely in memory. Do not keep `deferred_split_regions`
process-local only.

Add a manifest v2 section for deferred split children.

The persisted deferred record must be narrow and explicit:

- `region_id`
- `keyspace_id`
- `commit_index`
- `last_index`

The buffered log payload itself should continue to reuse the existing `uncommitted_entries`
encoding. Do not add a second copy of the same raft-entry map.

Persist the deferred record even when the entry map is empty.

Reason:

- the sticky split-child classification still matters after restart
- later child WAL may arrive without another `RegionLocalState` or `engine_meta` image
- restoring an empty `RegionProgress` is still needed so those later batches attach to the deferred child instead of being ignored as a never-seen region

This manifest section requires a format bump. `CHANGESET_VERSION` must move from `1` to `2`
because the current v1 parser consumes the tail of the file as `synced_target_ts`:

- [components/merged_engine/src/manifest.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/manifest.rs:41)
- [components/merged_engine/src/manifest.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/manifest.rs:84)

Compatibility rules:

- v1 manifest: no deferred split section
- v2 manifest: parse deferred split section, then `synced_target_ts`

`installable_region_bootstraps` are not persisted because:

- installable bootstrap is consumed immediately by `sync_region()` when merged bootstrap is absent
- `update_wal()` collects installable bootstrap and advances `store_progress` only in memory:
  - bootstrap collection: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1696)
  - in-memory `store_progress` advance: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1760)
- `sync_region()` then consumes that in-memory bootstrap and writes merged-side bootstrap before the manifest is persisted:
  - install gate: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1914)
  - install body: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:2471)
- manifest persistence: [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1840)
- therefore restart re-enters in exactly two safe ways:
  1. crash before `manifest.persist()`: durable `store_progress` is still behind, so restart re-reads the same origin WAL and reconstructs installable bootstrap
  2. crash after `manifest.persist()`: merged rfengine already contains the installed bootstrap, so recovery proceeds from merged rfengine instead of from a persisted installable-bootstrap object

The required invariant is:

- no successful persisted checkpoint may exist with an unconsumed `InstallableRegionBootstrap`

### 9. Recover deferred split children on restart

After the existing installed-peer recovery path finishes:

- restore persisted deferred split-child records from the manifest
- for each deferred child whose region is still not installed in merged rfengine:
  - recreate `RegionProgress` with restored `keyspace_id`, `commit_index`, and `last_index`
  - restore its buffered `entries` from `uncommitted_entries`
  - restore the in-memory `deferred_split_regions` marker
  - insert the region into `updated_regions` so startup immediately re-enters the ordinary postpone/retry loop

If merged rfengine already contains the child peer at recovery time, the installed-peer path wins and
the deferred manifest record is ignored as stale.

Two restart cases matter:

1. if merged rfengine does not yet contain child bootstrap, the restored deferred child keeps postponing until later parent split replay writes the child bootstrap, then the already-buffered child WAL is replayed
2. if merged rfengine already contains child bootstrap, installed-peer recovery reconstructs the child directly from merged rfengine, the stale deferred manifest record is dropped, and replay continues through the ordinary installed-peer path

So restart does not re-enter from later causal WAL alone. It re-enters from:

- persisted deferred child state when the child is still uninstalled
- or merged rfengine state when the child was already installed before the crash

### 10. Keep the missing-shard skip path unchanged

The existing `kv.get_shard(updated_region).is_none()` branch in `sync_region()` should remain unchanged.

That branch is still correct for:

- out-of-keyspace regions
- intentionally unloaded lazy-load regions

The split-child fix works by preventing an active split child from reaching that branch before parent split replay has had the chance to materialize the child locally.

If the parent shard itself is intentionally unloaded, parent split replay will not create a local child shard either. In that case the child remains on the ordinary unloaded-region path, which is safe because there is no locally applied parent split creating a stale child shard behind replay's back.

### 11. Clean up stale replay-local state once merged bootstrap exists or the region is dropped

If parent replay has already written merged bootstrap for a region:

- remove any stale `installable_region_bootstrap`
- remove any `deferred_split_region`

This applies both:

- in normal replay when `sync_region()` sees merged bootstrap
- during restart recovery when the installed-peer path already reconstructed the region from merged rfengine

If an uninstalled region becomes skippable or is explicitly dropped before installation:

- remove `installable_region_bootstrap`
- remove `deferred_split_region`
- remove `RegionProgress`
- remove `updated_regions`

That cleanup must flow through the same `drop_uninstalled_region()` path that already handles the
ordinary live-bootstrap case:

- [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:2465)

`destroy_regions()` should also drop any stale deferred split marker for the region so the next
manifest persist removes the deferred record:

- [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:2360)

### 12. Performance and memory considerations

This fix stays off the installed-peer hot path:

- already-installed regions still use the current replay path
- split-created peers do not retain copied origin bootstrap payloads after classification
- deferred child buffering reuses the existing `RegionProgress.entries` and `uncommitted_entries` path instead of introducing a second entry buffer
- the new manifest section stores only a small per-region header for unresolved deferred children

So the design preserves the current high-throughput behavior while making the rare split-child path restart-safe.

## Detailed Flow

### Current failing flow

```ascii
update_wal(child)
  -> collect origin bootstrap payload
  -> create RegionProgress for child

sync_region(child)
  -> install origin-derived bootstrap into merged rfengine
  -> preprocess child entries
  -> advance synced_index / persisted replay progress
  -> child shard still missing
  -> skip apply

sync_region(parent)
  -> apply BatchSplit
  -> kvengine creates child shard from split-time parent state

sync_region(child later flush)
  -> replay runs on stale local child shard
  -> invariant panic
```

### New flow

```ascii
update_wal(child)
  -> decode origin bootstrap payload
  -> classify as split-created child
  -> record deferred split-child state
  -> buffer child WAL in RegionProgress

sync_region(child)
  -> merged bootstrap missing
  -> deferred split-child state present
  -> postpone

sync_merged checkpoint
  -> persist store progress
  -> persist buffered child entries in uncommitted_entries
  -> persist deferred split-child manifest record

sync_region(parent)
  -> preprocess BatchSplit
  -> write child peer state + engine_meta + initial raft state into merged rfengine
  -> apply parent split to kvengine

sync_region(child again)
  -> merged bootstrap now exists
  -> drop deferred split-child state
  -> create Preprocessor from merged rfengine
  -> replay buffered child WAL normally
```

### Restart while child is still waiting

```ascii
before restart:
  child replay has not resumed yet
  manifest may already persist store progress past child WAL
  manifest also persists buffered child entries + deferred split-child record

after restart, if parent split had not replayed:
  installed-peer recovery still cannot see the child
  deferred split-child state is restored from manifest
  child is requeued and keeps postponing
  later parent replay writes child bootstrap
  buffered child WAL replays normally

after restart, if parent split had already replayed:
  installed-peer recovery reconstructs the child from merged rfengine
  stale deferred manifest record is ignored
  buffered child WAL continues through the ordinary installed-peer path
```

## Why This Fixes The RCA

For the RCA timeline:

1. child `9257` is first observed from WAL
2. replay recognizes it as split-created because its first usable bootstrap payload still carries `parent.id != 9257`
3. child WAL is buffered, but the child is stored as deferred split-child state instead of as installable bootstrap
4. parent `9251` replays `BatchSplit` and writes child bootstrap into merged rfengine before child replay begins
5. parent split also materializes child shard locally in kvengine in the active-shard case
6. child replay starts from parent-authored merged bootstrap and replays buffered child WAL
7. if a checkpoint happens before step 4, the earlier child `initial_flush/flush` history is preserved in manifest and restored on restart
8. later child flush `seq=53` no longer hits the memtable/L0 mismatch

The important change is not a global parent-first rule.

The change is:

- ordinary first-seen peers still use installable bootstrap
- split-created peers are held in deferred split-child state until merged bootstrap exists
- that deferred state survives restart together with the persisted WAL progress that depends on it

## Testing Plan

### 1. Deterministic split-child ordering test

Add a merged-engine component test that:

- creates a parent/child split
- buffers child WAL before parent replay
- verifies child `sync_region()` returns `Postponed`
- verifies parent replay writes merged bootstrap
- verifies child replay succeeds afterward without entering the state-loss path

The test should invoke the region replay helpers directly instead of relying on `HashSet` iteration order.

### 2. Manifest roundtrip and compatibility

Add a test that:

- roundtrips a v2 manifest that contains deferred split-child records
- verifies deferred records and `uncommitted_entries` remain aligned
- verifies an empty-entry deferred child is still restored
- verifies v1 manifest remains readable and restores with no deferred section

### 3. Restart before parent split replay after manifest persistence

Add a test that:

- buffers a split-created child
- persists manifest after `store_progress` has advanced past that child WAL
- restarts before parent replay
- verifies deferred split-child state is restored from manifest and requeued
- replays parent split
- verifies child catch-up succeeds from parent-authored merged bootstrap without rereading earlier child WAL from the source store

### 4. Restart after parent split replay but before child catches up

Add a test that:

- lets parent replay write child bootstrap into merged rfengine
- restarts before child replay resumes
- verifies the installed-peer recovery path wins
- verifies any stale deferred manifest record is ignored and removed on the next persist
- verifies child catch-up succeeds

### 5. Ordinary live-bootstrap regression

Add a test that covers a non-split first-seen peer and verifies:

- installable bootstrap is still used
- no parent wait is introduced
- crash/restart before manifest persistence re-reads origin WAL and reconstructs installable bootstrap
- no installable-bootstrap manifest state is required

The existing include-only-store move-peer coverage is the right behavior class to protect.

### 6. Lazy/unloaded regression

Add a test where the parent shard is intentionally unloaded and verify:

- split-created child does not enter replay from origin bootstrap payload
- the existing missing-shard skip path remains unchanged
- later explicit shard loading reconstructs state from merged rfengine rather than from a stale local split artifact
- deferred split-child manifest restore still preserves buffered replay state before the shard is explicitly loaded

### 7. Drop-before-install regression

Add a test where a deferred split child becomes tombstone or otherwise skippable before installation and verify:

- `drop_uninstalled_region()` removes the deferred split-child marker
- `RegionProgress` and `updated_regions` are removed
- the next manifest persist drops the deferred record and its buffered entries

## Rejected Alternatives

### 1. Keep one bootstrap object and attach a sticky split-child flag

Rejected.

That still conflates two different replay states:

- installable live bootstrap for ordinary peers
- wait-for-parent state for split-created peers

It also keeps serialized origin bootstrap data around for split-created peers even though replay will never install from it.

### 2. Force rfstore to emit a full-meta rewrite when `initial_flush` removes the parent

Rejected.

This changes online behavior for a replay-only problem. Parent split preprocessing already emits the bootstrap data that merged replay needs.

### 3. Install a later parentless origin bootstrap payload directly

Rejected for split-created peers.

Even if a later origin bootstrap payload decodes to parentless meta, the replay dependency is unchanged: local child replay must not start until parent split replay has written merged bootstrap and had the chance to materialize the child locally.

### 4. Materialize the child in the missing-shard branch

Rejected.

That acts only after replay progress has already advanced and broadens lazy-load behavior more than necessary. The selected design fixes the ordering boundary earlier and keeps the ordinary skip path unchanged.

### 5. Keep deferred split-child state process-local only

Rejected.

That conflicts with the current manifest contract:

- `sync_merged()` can persist `store_progress` after child WAL has been buffered but before the child is installed:
  [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1824)
- restart recovery reconstructs regions only from merged rfengine peers:
  [components/merged_engine/src/lib.rs](/data/nvme0n1/home/pingyu/workspace/cloud-storage-engine/.trees/rep-move-peer/components/merged_engine/src/lib.rs:1346)

So a process-local-only deferred child would allow a durable checkpoint to outlive the buffered child WAL needed to continue replay.

## Summary

The fix stays inside merged-engine replay and its manifest.

The production-ready shape is:

- keep ordinary live bootstrap for non-split first-seen peers
- classify split-created children from the first usable origin bootstrap payload
- store them as deferred split-child state rather than as installable bootstrap
- postpone them in `sync_region()` until parent replay has written merged bootstrap
- persist deferred split-child state and buffered WAL across checkpoints
- restore deferred split-child state and requeue it on restart when the child is still uninstalled
- keep ordinary installable bootstrap process-local
- keep all online rfstore and kvengine behavior unchanged
