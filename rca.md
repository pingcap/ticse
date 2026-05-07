# RCA for `test_random_replication` Failure

## Summary

The test did **not** fail because region `616` itself became inconsistent on disk. The direct crash happened because replication worker still held a stale CDC delegate for **`1024:616:153`** after the merged engine had already advanced the same region to **version `154`**. When applied events for version `154` arrived, `ReplicationWorker::handle_applied` hit its version-mismatch assertion and aborted.

The stale delegate survived because two things happened in the same run:

1. The test chose the **remove-keyspace** branch, then restarted `rep-pd`.
2. A **target-side commit-merge into region `616`** was replayed while keyspace `1` was removed from merged-engine KV state, so merged engine updated persisted meta to `616:154` but took the **`skip apply`** path. That bypassed the normal replication-worker cleanup path (`AppliedAdmin`) for the target region.

There is also an important worker-side ordering bug before that:

- `remove_keyspace` ran **before** the deferred register work for region `616` finished.
- So `remove_keyspace` cleaned existing regions, but the queued `SpawnScanLocks` / `SpawnRegisterHandler` messages later recreated a stale delegate for `616:153` after the keyspace had already been removed.

The eventual panic is therefore the result of:

- deferred registration recreating `616:153` after keyspace removal, and
- missing stale-delegate cleanup when target `616` advanced to `154` through merged-engine `skip apply`.

## Failure Symptom

The fatal log is:

- `tikv.log:327448-327449`

```text
[2026/04/06 01:09:41.078 +00:00] [WARN] [worker.rs:2303] ["1024:616:153 handle_applied: version not match"] [events.version=154]
[2026/04/06 01:09:41.078 +00:00] [FATAL] [lib.rs:631] ["1024:616:153 version not match ..."] [location=components/replication_worker/src/worker.rs:2304]
```

The crashing code is `components/replication_worker/src/worker.rs:2289-2308`:

- `handle_applied` loads the delegate for `region_id`.
- It compares `region_events.region_version` with `delegate.region_ver`.
- If they differ, it logs a warning and immediately `debug_assert!(false, ...)`.

So the immediate failure condition is fully explicit: replication worker held delegate version `153`, but the incoming applied events were version `154`.

## Test Path Taken

This run took the **remove-keyspace** branch in `tests/random/test_replication.rs`, not the pause/resume branch.

Relevant test logic:

- `tests/random/test_replication.rs:395-420`
  - random choice between pause and remove-keyspace
  - this branch removes task, then removes keyspace
- `tests/random/test_replication.rs:423-425`
  - restart `rep-pd`
- `tests/random/test_replication.rs:468-478`
  - later add the keyspace back

Observed logs match that path:

- `tikv.log:240352` `remove_keyspace`
- `tikv.log:240510` `restart rep-pd`
- `tikv.log:295622` `add_keyspace: Ok(())`

## Timeline

### 1. Keyspace `1` is initially loaded with region `616:153`

- `tikv.log:137441`
  - `load and ingest shard 1024:616:153`
- `tikv.log:141641`
  - first `add_keyspace: Ok(())`

So replication worker starts with region `616` loaded at version `153`.

### 2. CDC register for `616:153` starts just before keyspace removal

- `tikv.log:240197`
  - `1024:616:153 cdc register`
- `tikv.log:240352`
  - `remove_keyspace`
- `tikv.log:240515`
  - `1024:616:153 cdc register: spawn scan locks`
- `tikv.log:240521`
  - `1024:616:153 cdc register: blocked`

This order is important.

`handle_register_with_shard` in `components/replication_worker/src/worker.rs:863-944` does **not** create the delegate immediately. It only enqueues:

- `CdcMsg::SpawnScanLocks`
- `CdcMsg::SpawnRegisterHandler`

The delegate is created later in:

- `handler_spawn_register_handler` at `components/replication_worker/src/worker.rs:947-1035`
- `handle_spawn_scan_locks` at `components/replication_worker/src/worker.rs:1134-1162`

At the same time, top-level worker messages are processed serially by `handle_msg` in `components/replication_worker/src/worker.rs:541-665`.

That means the observed ordering is:

1. `Register` for region `616` was handled.
2. It queued deferred follow-up work.
3. `RemoveKeyspace` ran.
4. The deferred register messages for `616` ran afterward and recreated delegate state for `616:153`.

### 3. `remove_keyspace` unloads KV shards, but misses the future `616` delegate

`handle_remove_keyspace_service` in `components/replication_worker/src/worker.rs:2224-2268`:

- collects region ids with `merged_engine.get_keyspace_regions(keyspace_id)`
- calls `self.remove_region(region_id)` for each
- then calls `self.merged_engine.remove_keyspace(keyspace_id)`

`merged_engine.remove_keyspace` in `components/merged_engine/src/lib.rs:798-804` removes keyspace shards from KV engine, and `kvengine::Engine::remove_keyspace_shards` in `components/kvengine/src/engine.rs:740-749` removes all loaded shards for that keyspace.

But at `01:09:24.546`, region `616` had **not yet been re-materialized as a delegate by the deferred register work**. So keyspace removal cleaned only the state that already existed at that moment. It did not prevent the queued register messages from recreating `616:153` afterward.

This explains why the stale delegate exists at all after keyspace removal.

### 4. While keyspace `1` is removed, target region `616` commits a merge and advances to version `154`

Critical log sequence:

- `tikv.log:266306`
  - `[1024:616:0] sync_merged: [13, 15)`
- `tikv.log:266307`
  - `[1024:616:153] sync_region: commit merge at 13 [source=11]`
- `tikv.log:266309`
  - `[1024:616:154] write peer state`
- `tikv.log:266314`
  - `shard meta apply change set shard_id: 616 shard_ver: 154`
- `tikv.log:266321`
  - `[1024:616:153] sync_merged_for_regions: skip apply`

The code path is:

- `components/rfstore/src/store/peer.rs:2867-2917`
  - `preprocess_commit_merge`
- `components/rfstore/src/store/peer.rs:2715-2748`
  - `update_meta_on_version_change`

This preprocessing updates peer state / engine meta / raft state to the new version first.

After the raft write batch is applied, merged engine checks whether the target shard is currently loaded:

- `components/merged_engine/src/lib.rs:2017-2029`

If `self.kv.get_shard(updated_region)` is `None`, it logs `skip apply`, emits only `RegionChangeEvent::Update(...)`, calls `ctx.skip_apply()`, and returns.

In this run, that is exactly what happened for target region `616`.

The reason `get_shard(616)` was `None` is already explained by the earlier keyspace removal: the keyspace had been unloaded from KV state at `01:09:24.546`, and the keyspace was not re-added until later.

### 5. Target `616` does not get stale-delegate cleanup

Normally, version-changing admin applies are forwarded to replication worker through:

- `components/replication_worker/src/apply_observer.rs:170-193`
  - sends `CdcMsg::AppliedAdmin` for split / prepare-merge / commit-merge / rollback-merge
- `components/rfstore/src/store/apply.rs:784-800`
  - calls `observer.on_apply_admin(...)` after normal admin apply

Replication worker handles that in:

- `components/replication_worker/src/worker.rs:2375-2428`
  - `handle_applied_admin`
  - always ends with `remove_stale_delegate(...)`

But target region `616` took merged-engine `skip apply`, so this normal admin-apply path was bypassed for the target shard. There is no corresponding log for:

- `1024:616:* handle_applied_admin`
- `1024:616:* remove_stale_delegate`
- `1024:616:* handle_region_destroyed`

That absence is expected from the code path above.

### 6. Merge source region `11` does get cleanup

In contrast, merge source `11` was cleaned up correctly:

- `tikv.log:268817`
  - `1024:11:152 handle_region_destroyed`
- `tikv.log:268818`
  - `1024:11:152 remove_stale_delegate: send error to requests`

This is consistent with merged-engine observer semantics:

- `components/merged_engine/src/lib.rs:1544-1549`
  - `RegionChangeEvent::Destroy` is emitted for merge-source logical destroy
- `components/replication_worker/src/worker/lazy_load.rs:134-149`
  - replication worker forwards only `RegionChangeEvent::Destroy` as `CdcMsg::RegionDestroyed`

So merge source `11` gets explicit destroy cleanup, but merge target `616` depends on the `AppliedAdmin` path, which was skipped here.

### 7. Keyspace is added back and region `616` is reloaded at version `154`

Relevant logs:

- `tikv.log:285176`
  - second `load_shards: start`
- `tikv.log:290280`
  - `load and ingest shard 1024:616:154`
- `tikv.log:295622`
  - second `add_keyspace: Ok(())`

So after re-add, KV engine now has `616` loaded at version `154`.

### 8. Replication worker already has stale `616:153`, and warnings start

Repeated warnings begin immediately after the re-add:

- `tikv.log:295678`
  - `shard 1024:616:154 version not match, request 153`
- repeated through `tikv.log:315499`

These come from `kvengine::Engine::get_shard_with_ver` in `components/kvengine/src/engine.rs:709-719`.

The caller is the resolved-ts path in `components/replication_worker/src/worker.rs:1418-1446`, which explicitly says:

> If region not found / version not match, the delegate will be removed later.

In other words, this path only notices the mismatch; it does not repair it. It relies on a later `AppliedAdmin` or destroy event to remove the stale delegate. For region `616`, that cleanup never came.

### 9. Applied events for `616:154` finally arrive and hit the assertion

Shortly before the crash:

- `tikv.log:324655`
  - `1024:616:154 report_region`
- `tikv.log:327448-327449`
  - `handle_applied: version not match`, then fatal assert

At that point, the system state is:

- KV engine / merged engine: region `616` is version `154`
- replication worker delegate: still version `153`

So the fatal assertion is the inevitable outcome.

## Root Cause

The root cause is a **cross-component stale-delegate lifecycle hole** triggered by the `remove keyspace -> restart rep-pd -> add keyspace` test sequence:

1. Region `616` begins CDC registration at version `153`.
2. `remove_keyspace` runs before the deferred register messages complete.
3. The deferred register messages recreate a blocked delegate for `616:153` after keyspace removal.
4. While keyspace `1` is unloaded, merged engine replays a target-side commit-merge for region `616`, persists version `154`, and takes `skip apply` because the shard is absent from KV engine.
5. Because the target merge went through `skip apply`, replication worker never receives the normal `AppliedAdmin(CommitMerge)` cleanup for region `616`.
6. Keyspace `1` is added back, which reloads region `616` from persisted meta as version `154`.
7. Replication worker still holds the stale delegate `616:153`.
8. When applied events for `616:154` arrive, `handle_applied` asserts and the test aborts.

## Why This Explanation Fits All Evidence

### It explains why `616:153` survived `remove_keyspace`

Without the deferred-register detail, `handle_remove_keyspace_service` looks like it should have removed region `616`. But logs show:

- register started first
- `remove_keyspace` ran
- then `spawn scan locks` / `blocked` happened for `616:153`

That only makes sense because registration is split into deferred worker messages.

### It explains why version mismatch warnings started only after keyspace re-add

Before re-add, shard `616` was unloaded, so KV engine had no live `616` shard to compare against. After re-add, `616:154` was loaded again, and the stale delegate `616:153` started colliding with it in `get_shard_with_ver`.

### It explains why merge source `11` was cleaned but merge target `616` was not

The logs show source region cleanup for `11`, and code comments explicitly say destroy notifications are for merge-source logical destroy, not every target-side cleanup path.

### It explains why `sync_diff` did not finish

`sync_diff` starts at:

- `sync_diff/output/sync_diff.log:1`
  - `2026/04/06 01:09:40.978`

The worker panics at:

- `01:09:41.078`

`sync_diff.log` has only 10 lines and stops during initial table discovery, so it was interrupted by the replication-worker crash rather than reporting a logical data diff.

## Conclusion

This failure is a **replication-worker stale delegate bug** exposed by the random test's remove-keyspace flow:

- deferred CDC registration recreated region `616:153` after keyspace removal,
- target commit-merge to `616:154` happened while the keyspace was unloaded,
- merged-engine `skip apply` bypassed the normal stale-delegate cleanup for the target region,
- keyspace re-add reloaded `616` at version `154`,
- and the next applied events for `616:154` crashed against the stale `616:153` delegate.

No fix is proposed here, per request.
