# Load Shards On Region Demand (CDC Register)

## Background

`replication_worker` provides:

- A TiCDC-compatible gRPC endpoint (`ChangeData`) for event streaming.
- A subset of TiKV gRPC (`Tikv`) RPCs used by TiCDC / test tooling.

Internally it:

- Replays upstream WAL into `merged_engine` (rfengine + kvengine).
- Uses kvengine shards as the materialized view for CDC (and for local lock scanning).
- Reports region metadata to keyspace PD (“rep-pd”) so TiCDC can locate regions.

In this codebase, a **shard** is the kvengine representation of a **region** (1 shard per region ID/version). Each loaded shard carries memtables, file metadata, caches, and other in-memory state.

## Problem

Today, adding a keyspace eagerly loads **all shards of that keyspace** into kvengine. In production, keyspaces can contain many regions, while TiCDC only needs shards for regions it actually subscribes/registers.

This makes replication_worker memory usage proportional to total regions in the keyspace rather than proportional to actively replicated regions.

## Current behavior (key code locations)

- **Add keyspace loads all shards**
  - `components/replication_worker/src/worker.rs`: `ReplicationWorker::handle_add_keyspace`
  - `components/replication_worker/src/worker.rs`: `ReplicationWorker::handle_load_keyspace_shards`
  - `components/merged_engine/src/lib.rs`: `MergedEngine::load_shards`

- **Startup also loads all shards for persisted keyspaces**
  - `components/merged_engine/src/lib.rs`: `MergedEngine::new` calls `load_shards_impl(..., &manifest.keyspace_states, ...)`

- **CDC register requires shard to exist**
  - `components/replication_worker/src/worker.rs`: `ReplicationWorker::handle_register` uses `kv.get_shard(region_id)` and returns a CDC `region_not_found` error event if missing.

- **`kv_get` / `kv_scan` currently require local shard**
  - `components/replication_worker/src/lib.rs`: `ReplicationService::{kv_get, kv_scan}` reads from local kvengine snapshots via `kv.get_shard_with_ver(...)`.
  - `kv_scan_lock` is intentionally unchanged in this design (see below).

## Goals

- Reduce steady-state memory by only loading kvengine shards that are required for CDC streaming:
  - Regions registered by TiCDC.
  - (Optional, bounded) prefetch for topology changes to reduce latency.
- Keep the design localized and low-risk.
- Preserve CDC correctness and ordering guarantees.
- Improve the CDC register path so shard-loading does **not** cause immediate `server_is_busy` errors.

## Non-goals

- Aggressive shard eviction/unloading (can be a follow-up).
- Changing WAL target selection or store WAL fetching logic.
- Changing `kv_scan_lock` behavior/protocol.

## Key observations and constraints

### 1) merged_engine already tolerates “unloaded region”

`components/merged_engine/src/lib.rs`: `MergedEngine::sync_region` checks `self.kv.get_shard(updated_region)`; if `None`, it **skips kvengine apply** for that region while still maintaining rfengine state and region progress.

This enables WAL ingestion and merged rfengine progress tracking without materializing every region in kvengine.

### 2) rfengine dependent graph must remain correct even if shards are not loaded

Merged_engine uses rfengine’s dependency tracking (`RfEngine::has_dependents`) to:

- Block truncation for regions that still have dependents (`truncate_region_raft_log`).
- Delay-destroy tombstone regions until dependents are removed (startup destroy and normal destroy).

Today, dependencies are established during shard-meta iteration (recover handler) and/or when regions are recovered, before tombstone destroy proceeds.

Lazy loading must not break this dependency setup, otherwise parent logs may be truncated too early and later on-demand recovery can fail.

Relevant code:

- `components/merged_engine/src/lib.rs`: `truncate_region_raft_log` (checks `raft.has_dependents`)
- `components/merged_engine/src/lib.rs`: `destroy_regions_on_startup` / `destroy_regions`
- `components/rfstore/src/store/recover.rs`: `RecoverHandler::iterate` (adds `rf_engine.add_dependent(parent, child)`)

## Proposed design: load shards on CDC register

### High-level changes

1. Add a config gate: `replication_worker.lazy_load_shards` (default `false`).
2. In lazy mode:
   - **Do not load all shards on keyspace add.**
   - **Do not auto-load all shards on merged_engine startup.**
   - **Load per-region shard on-demand when TiCDC registers that region.**
3. Decouple region reporting from “loaded shards” so TiCDC can still locate regions even when nothing is loaded yet.
4. Proxy `kv_get` / `kv_scan` to upstream using `ReplicationService::txn_client` so these RPCs no longer require local shards.

### Flow overview (ASCII)

Current:

```
POST /cdc/keyspace
  -> handle_add_keyspace
     -> prepare metas (all regions in keyspace)
     -> load_shards(keyspace)      [loads ALL shards]
     -> start report_regions_loop  [kv-based listing]
```

Proposed (lazy mode):

```
POST /cdc/keyspace
  -> start keyspace service + persist states
  -> start report_regions_loop  [raft/merged_engine based listing]

TiCDC Register(region X)
  -> if shard loaded: proceed
  -> else: enqueue load(X) + record pending register
     -> when load finishes: resume register => scan locks + incremental scan
```

## Detailed design

### 1) Keyspace add: stop eager shard load (lazy mode)

Update `components/replication_worker/src/worker.rs`:

- Keep:
  - keyspace service startup (`KeyspaceKubeService` / `KeyspaceProvisionedService`)
  - TiCDC readiness check (`get_cdc_status`)
  - persisting keyspace states (`MergedEngine::set_keyspace_states`)
  - safepoint manager registration
  - region reporting loop start

- Change in lazy mode:
  - Do **not** call `MergedEngine::load_shards` for the entire keyspace.
  - Do **not** depend on `kv.get_keyspace_shards(keyspace_id)` to decide whether keyspace exists.

Implementation note:

- The lowest-risk refactor is to keep the existing `CdcMsg::LoadKeyspaceShards` message and make `ReplicationWorker::handle_load_keyspace_shards` conditionally skip the `self.merged_engine.load_shards(&states)` call when `lazy_load_shards` is enabled, while still persisting keyspace states and starting the report loop.

Optional (future optimization, gated separately if needed):

- Avoid the current keyspace-wide “prepare shard metas twice” as the default in lazy mode:
  - It effectively prefetches remote files for **all** regions in the keyspace, which can be large and defeats the “optional, bounded prefetch” requirement.
- If prefetch is desired, add a separate config and keep it **bounded**:
  - e.g., prefetch only for a small number of regions (top-N recent/active), or only for regions discovered from merge/split events (§9), and enforce a byte/region budget.

### 2) Startup: keep kvengine empty, but keep rfengine dependency graph correct

Update `components/merged_engine/src/lib.rs` (`MergedEngine::new`):

In lazy mode:

1. Skip `Self::load_shards_impl(..., &manifest.keyspace_states, ...)` to avoid loading all shards.
2. Still call `kv.set_loaded()` so kvengine is usable.
3. **Still run a dependency-setup pass before destroying tombstones**, to preserve truncation/destroy correctness.

Minimal implementation approach:

- Add an internal helper that iterates rfengine shard metas via the recover handler with a no-op callback (or reuse an existing meta-loading path) to ensure `RfEngine::dependants` is populated, then proceed with `destroy_regions_on_startup`.
  - Note: `RecoverHandler::iterate` is not a pure iterator. It also performs stale-peer cleanup (may mark peers tombstone and truncate logs) and is already executed today as part of eager shard loading, so lazy startup must preserve that side effect for correctness parity.
    - Dependency setup happens inside `components/rfstore/src/store/recover.rs`: `RecoverHandler::iterate` where it calls `rf_engine.add_dependent(parent, child)` when `ChangeSet` has a parent.

Why required:

- `destroy_regions_on_startup` must respect `raft.has_dependents(region_id)`, which requires dependants to be populated even when shards are not loaded.
- `truncate_region_raft_log` must also respect dependencies to avoid truncating parent logs needed by later on-demand loads.

### 3) Region reporting loop: decouple from loaded shards

Update `components/replication_worker/src/worker.rs` `report_regions_loop`:

Note: the loop is started both on keyspace add (`ReplicationWorker::handle_load_keyspace_shards`) and on restart for persisted keyspaces (`ReplicationWorker::new`).

Current implementation is kv-based:

- `kv.get_keyspace_shards(keyspace_id)` only contains loaded shards.
- In lazy mode, this would often be empty and the loop would exit, preventing TiCDC from locating regions.

Proposed:

- Drive reporting from merged_engine / raft metadata:
  - Enumerate region IDs for the keyspace.
    - Baseline: `MergedEngine::get_keyspace_regions(keyspace_id)` (currently scans `region_progresses`).
    - Performance note: per-keyspace report loops should not do an O(all regions) scan each tick. Consider adding a small internal index in merged_engine (keyspace -> region IDs) so this becomes O(regions in keyspace).
  - For each region ID, load region local state from rfengine:
    - `rfstore::store::load_last_peer_state(&raft, region_id)` (merged_engine uses `peer_id == region_id`).
    - Skip `peer_is_skippable(...)` as today (see `components/merged_engine/src/lib.rs`: `peer_is_skippable`).
  - Trim keyspace prefixes as today (`trim_keyspace_prefix`).

Implementation note (threading):

- `report_regions_loop` runs as an async task and cannot borrow `&mut ReplicationWorker`/`&MergedEngine`.
- To keep merged_engine single-threaded, have the report loop fetch the current region list via a worker message:
  - Add a lightweight query message, for example:
    - `CdcMsg::GetKeyspaceRegionIds { keyspace_id, cb: Box<dyn FnOnce(Option<Vec<u64>>) + Send> }`
  - The worker handles it by returning `None` if the keyspace is removed (`merged_engine.get_keyspace_states(keyspace_id).is_none()`), otherwise `Some(merged_engine.get_keyspace_regions(keyspace_id))`.
  - The report loop calls this query once per interval to get a stable list for that tick.
  - Note: `ReplicationWorker::new` currently starts report loops before creating the worker scheduler channel (`tx`). The query-message model requires moving `tx` creation earlier (before spawning loops) or deferring report-loop creation until after `tx` exists.

Loop termination:

- Stop when the keyspace is removed by checking `merged_engine.get_keyspace_states(keyspace_id).is_none()` (via the query response above), not by checking kvengine keyspace shards.
- Additionally, abort the per-keyspace report-loop `JoinHandle` on keyspace removal (`ReplicationWorker::handle_remove_keyspace_service`) so the loop does not rely on “empty list” semantics.

### 4) Shard load primitive: load a single region shard from raft metadata

Preferred shard meta source for on-demand load:

- `components/rfstore/src/store/peer_storage.rs`: `load_engine_meta(&raft, merged_store_id, peer_id)`

Load action:

- Call `kvengine::Engine::load_shards({region_id -> ShardMeta}, recover_handler.clone(), None)`

Implementation note:

- Keep shard ingest+recover on the replication_worker main loop thread (see §6). This eliminates the load-vs-sync race because `MergedEngine::sync_merged` is also driven by the same thread.

- Add a small helper API on merged_engine:
  - `components/merged_engine/src/lib.rs`: `MergedEngine::load_region_shard(region_id: u64) -> Result<()>`
    - Reads the latest `ShardMeta` using `load_engine_meta(&self.raft, merged_store_id, region_id)`.
    - Invokes `self.kv.load_shards` with a single-entry map and `self.recover_handler.clone()`.
    - Returns a retryable error if meta is not ready yet (e.g. region exists but has not been preprocessed by `sync_merged`).

Correctness note: meta freshness

- Do not load with an old `ShardMeta` captured before the prepare stage; re-read via `load_engine_meta` immediately before calling `kv.load_shards`.
- This avoids “recover from a truncated range” failures when `sync_merged` advances persisted progress and truncates raft logs while the shard is still unloaded.

Performance note: compaction pause guard

- Mirror the keyspace-add flow: pause meta-pack compaction during per-region prepare+load (using `MergedEngine::get_meta_pack_compact_keeper().pause()`), otherwise prepared files may be compacted before the shard is ingested (see the comment in `ReplicationWorker::handle_add_keyspace`).

Future improvement (responsiveness): background load + region-level postponement

- To reduce main-loop stalls under heavy concurrent registrations, the load stage can be moved back to a blocking thread pool.
- In that model, merged_engine must provide a region-level gate (e.g. `MergedEngine::set_region_loading` + `sync_region` returns `Postponed` for “loading” regions) so `sync_merged` does not race with recovery.

### 5) CDC register: load before using shard (no immediate `server_is_busy`)

Update `components/replication_worker/src/worker.rs` `ReplicationWorker::handle_register`.

Current (simplified):

- Requires shard exists: `kv.get_shard(region_id)` else send `region_not_found`.
- Uses shard version for epoch check.
- Creates `SnapAccess` and spawns scan-lock + incremental scan tasks.

Proposed register flow (lazy mode):

1. Validate region existence and epoch **without requiring shard**:
   - Use rfengine state:
     - Load `RegionLocalState` via `rfstore::store::load_last_peer_state(&raft, region_id)` and treat `PeerState::Tombstone`/uninitialized as not found (`peer_is_skippable`).
     - Detect merged/destroyed by `raft.get_truncated_index(region_id) == Some(TRUNCATE_ALL_INDEX)`.
     - Use `ReplicationWorker::trim_keyspace_prefix` to build the “current region” meta for `epoch_not_match`.
     - Ensure the region belongs to an active keyspace:
       - Derive `keyspace_id` from the region start key (`ApiV2::get_u32_keyspace_id_by_key(region.get_start_key())`).
       - If the keyspace is not present in `ReplicationWorker::keyspaces` (or `merged_engine.get_keyspace_states(keyspace_id).is_none()`), treat it as `region_not_found` and do not schedule a load.
   - If merged / missing => send CDC `region_not_found`.
   - If request version mismatched => send CDC `epoch_not_match` (include the current region meta with keyspace prefix trimmed).
2. If shard is already loaded, proceed with existing behavior.
3. If shard is not loaded:
   - Record this register request as pending:
     - `pending_registers[region_id].push(PendingRegister { conn_id, request, received_at, expected_ver })`
   - Ensure an on-demand load is scheduled (deduplicated per region).
   - Return `Ok(())` without sending `server_is_busy`.
4. When the load completes:
   - Re-check region existence and epoch (merge/split may have happened during load).
   - If invalid => send error event for each pending request (typically `region_not_found` or `epoch_not_match`).
   - If valid => run the existing register flow using the now-available shard:
     - Flush apply observer for the region (`apply_ctx.flush_observer_region(region_id)`).
     - Create `SnapAccess` from the shard.
     - Spawn scan locks (`CdcMsg::SpawnScanLocks`) and register handler (`CdcMsg::SpawnRegisterHandler`).

Pending resume ordering (to avoid redundant flush/scan work):

- When a load finishes and there are N pending register requests for the same region, resume one “leader” request first to enqueue `SpawnScanLocks`/`SpawnRegisterHandler` (which will create the delegate/resolver).
- Enqueue the remaining requests only after the leader’s register flow has enqueued its scan/handler messages, so they are processed after the delegate exists and `handle_register` can skip unnecessary `flush_observer_region` calls and avoid redundant scan-lock scheduling.
  - Implementation detail (message ordering): do **not** push all pending `CdcMsg::Register` messages at once. Otherwise, the leader’s `SpawnRegisterHandler` will be queued *after* the other `Register` messages and the delegate will not exist yet.
  - A simple pattern is:
    1. In `ShardLoadFinished`, call `handle_register(leader_request, leader_conn_id)` directly (so it enqueues `SpawnScanLocks`/`SpawnRegisterHandler`).
    2. Then enqueue a new message `CdcMsg::ResumePendingRegisters { region_id }` (queued after the spawn messages) that drains the remaining pending list and replays them as `CdcMsg::Register` (or calls `handle_register`).

Pending register lifecycle integration:

- On `Deregister::{Conn, Request, Region}`:
  - Remove matching entries from `pending_registers` to avoid resurrecting a deregistered subscription after load.
- On keyspace removal:
  - Drop all pending registers for regions in that keyspace.

Failure handling:

- If the shard load fails (DFS errors, corruption, etc.), send a retryable CDC error event to pending requests.
- To avoid silent hangs, apply a load timeout (configurable) and fail pending registers if exceeded.
  - The error should include a reason indicating shard load failure/timeout.
  - With “load stage on worker thread”, this timeout is best-effort:
    - It covers waiting for meta readiness, the background prepare stage, and queued load scheduling.
    - Once the worker enters `kv.load_shards`, it blocks until completion (cannot be preempted safely).
    - If strict timeouts during ingest/recover are required, use the future “background load + region-level postponement” approach.

### 6) ShardLoadManager: dedup + concurrency limit + completion notification

Add an internal manager in `ReplicationWorker`:

- `in_flight_loads: HashMap<u64 /* region_id */, LoadState>`
  - `Loading { started_at, waiters: usize }`
  - `Failed { last_err_at, last_err }` (optional, for rate-limited retry)
- `load_shard_concurrency_limit: Arc<Semaphore>` (new config, default small, e.g. 4–8)
  - A load occupies a permit from “scheduled” until `ShardLoadFinished` so the limit bounds *in-flight regions* (prepare + queued load + load).
  - Also keep the meta-pack compaction pause guard alive for the same lifetime (see §4 “compaction pause guard”).

Execution model:

- Use a two-stage load to balance safety and responsiveness:
  1. **Prepare stage (background):** call `kv.prepare_shards` for the target `ShardMeta` (and its parent, if any) to prefetch remote files.
  2. **Load stage (worker thread):** ingest + recover the shard into kvengine.

- The prepare stage always runs on a blocking thread pool.
- When prepare finishes, send a worker message to trigger the load stage, e.g.:
  - `CdcMsg::LoadRegionShard { region_id }` or `CdcMsg::ShardLoadPrepared { region_id }`
- The load stage is executed on the replication_worker main loop thread (via a worker message), similar to `ReplicationWorker::handle_load_keyspace_shards`.
  - This is race-free because `MergedEngine::sync_merged` is also driven by the same thread, so it cannot apply/truncate concurrently with recovery/ingest.
- Do not reuse a potentially stale `ShardMeta` captured before prepare:
  - While a shard is unloaded, `sync_merged` can still preprocess the region and may advance persisted progress and truncate raft logs.
  - If `data_sequence` advances during prepare, using an old `ShardMeta` for the load stage can make recovery fail because the raft log range `[old_data_sequence+1, last_preprocessed_index]` may already be truncated.
  - Therefore, re-read `ShardMeta` via `load_engine_meta` right before the load stage.
- Before calling `kv.load_shards`, re-check the region is still valid:
  - keyspace still exists (not removed)
  - `load_last_peer_state` exists and is not `peer_is_skippable`
  - `raft.get_truncated_index(region_id) != Some(TRUNCATE_ALL_INDEX)`
  - If invalid, skip the load and finish with `region_not_found`/`epoch_not_match` for pending requests.
- On completion, send a new worker message:
  - Add `CdcMsg::ShardLoadFinished { region_id, result: Result<()> }`
  - The worker handles this message by draining `pending_registers[region_id]` and resuming/errored-registering as described above.

Load attempt details:

- The single-region load helper should return a retryable error if `load_engine_meta` returns `None` (region meta not ready yet). This can happen for newly inserted regions that have not been preprocessed by `sync_merged` yet (see `components/merged_engine/src/lib.rs`: `MergedEngine::sync_region` postpones regions whose `truncated_index` is not present).
- When this happens, do not fail the register immediately. Keep the request pending and retry load with backoff until the shard-load timeout is reached (then fail pending requests with a retryable error).

### 7) Tikv `kv_get` / `kv_scan`: proxy to upstream using `txn_client`

Update `components/replication_worker/src/lib.rs` (`ReplicationService`) so `kv_get` / `kv_scan` no longer require local shards.

Key points:

- Use the already-initialized `ReplicationService::txn_client` (a `tikv_client::TransactionClient`).
- Use `req.get_version()` as the snapshot timestamp.
- Use `req.get_context().get_keyspace_id()` to derive the API v2 keyspace prefix for transactional keys:
  - `ApiV2::get_keyspace_prefix_by_id(keyspace_id)` (empty for default keyspace).
  - For requests, prepend the prefix to `key` / `start_key` / `end_key`.
  - For `kv_scan` responses, trim the prefix from returned keys.

Error mapping:

- If upstream returns `tikv_client::Error::RegionError(e)`: set `resp.region_error = e`.
- If upstream returns `tikv_client::Error::KeyError(e)`: set `resp.error = e` (for `GetResponse`) or `resp.error = e` (for `ScanResponse` if applicable).
- For other upstream errors: return a `region_error.message` describing the failure.

Behavioral note:

- This changes `kv_get` / `kv_scan` from “read from local merged snapshot” to “read from upstream at ts”.
- This removes the need to load local shards solely for these RPCs and avoids coupling them to kvengine memory usage.

### 8) `kv_scan_lock` is unchanged

`components/replication_worker/src/lib.rs`: `ReplicationService::kv_scan_lock` continues to:

- Require the region shard to exist locally (`get_shard` / epoch check).
- Scan locks from the local kvengine shard.
- Resolve locks upstream via `txn_client.resolve_locks`.

Assumption (must hold for lazy mode):

- `kv_scan_lock` is only issued for regions that have already been subscribed/registered (or otherwise ensured to have loaded shards).

If this assumption does not hold for some callers, the expected behavior remains the current behavior: return `region_not_found` / `epoch_not_match` via `region_error`.

### 9) Merge/split edge cases and latency mitigation

#### 9.1 Commit-merge on an unloaded target (source loaded)

Problem:

- The `commit_merge` admin log is on the **target** region.
- In lazy mode, if the target shard is **not loaded**, `MergedEngine::sync_region` will skip kvengine apply for the target (`self.kv.get_shard(updated_region).is_none()`), so `CdcApplyObserver::on_apply_admin` will not fire for the target.
- Without an `AppliedAdmin` message, replication_worker cannot promptly:
  - send `region_not_found` for the source region subscription, and
  - overlap loading/prefetching the target shard before TiCDC registers it.

Proposed fix: surface merge info from `MergedEngine::sync_region` when apply is skipped.

Implementation sketch:

1. Extend merged_engine sync results to carry “topology events” discovered during preprocessing.
   - Add a lightweight struct, for example:
     - `MergeInfo { source_region_id: u64, target_region_id: u64 }`
   - Collect these in `SyncRegionsContext` while syncing.
2. In `components/merged_engine/src/lib.rs`: `MergedEngine::sync_region`
   - When preprocessing an entry whose admin request has `commit_merge`:
     - Let `target_region_id = updated_region`.
     - Let `source_region_id = admin.get_commit_merge().get_source().id`.
   - If `self.kv.get_shard(target_region_id).is_none()` (target unloaded) **and**
     `self.kv.get_shard(source_region_id).is_some()` (source loaded), record `MergeInfo`.
   - This condition matches the problematic scenario: an active/subscribed source region is about to be merged into a target that is not yet materialized in kvengine.
3. Expose the collected `MergeInfo` back to replication_worker.
   - The cleanest approach is to change `MergedEngine::sync_merged(...)` to return the list:
     - `Result<Vec<MergeInfo>>` (or `Result<SyncMergedOutput { merge_infos: Vec<MergeInfo> }>`).
4. In `components/replication_worker/src/worker.rs`: `ReplicationWorker::maybe_update_merged_engine`
   - Call `merged_engine.sync_merged(...)` and capture `merge_infos`.
   - Call `apply_ctx.flush_observer()` (this can enqueue `CdcMsg::Applied{...}` for the **source** region).
   - Enqueue a follow-up worker message **after** the flush to preserve ordering, e.g.:
     - `CdcMsg::HandleMergeInfos { merge_infos }`
   - In the handler of `HandleMergeInfos`, for each `MergeInfo`:
     - If there is an active delegate for `source_region_id` (i.e., TiCDC is currently subscribed), do the following:
       - Remove the delegate the same way as `handle_applied_admin` does for `commit_merge`:
         - send CDC `region_not_found` to all requests on `source_region_id`
         - drop the delegate (`remove_stale_delegate(...)` / `remove_region(...)`)
       - Report `target_region_id` to rep-pd immediately (one-shot) using raft metadata (`report_region_to_rep_pd_by_id`) to reduce relocate latency.
       - Schedule a background shard load for `target_region_id` (prefetch) via `ShardLoadManager`:
         - deduplicated with normal register-driven loads
         - best-effort; failures fall back to “load on register”.

Ordering note:

- `apply_ctx.flush_observer()` can enqueue per-region `CdcMsg::Applied` before returning. Enqueuing `HandleMergeInfos` only after the flush ensures those source-region events are handled first (FIFO), and only then the delegate is removed and the `region_not_found` error is sent.

#### 9.2 Split: prefetch new regions (optional)

On `admin.has_splits()` for a loaded region:

- The existing behavior reports new regions to rep-pd.
- Optionally schedule background loads for the new region IDs (bounded by config) if they are expected to be registered soon.

This is an optimization and can be gated; the base lazy design remains correct without it.

## Concurrency & resource control

To keep lazy mode production-safe:

- Limit concurrent shard loads (`load_shard_concurrency_limit`).
- Deduplicate load per region (`in_flight_loads`).
- Bound pending register memory:
  - Cap pending register count per region and/or globally; if exceeded, fail new pending requests with a retryable error and a clear reason.
- Add a shard-load timeout to avoid indefinitely waiting when DFS is unhealthy.

Register handling remains non-blocking (requests are recorded and resumed on completion notifications), but the load stage itself blocks the worker thread. Keep the concurrency limit conservative and rely on the future “background load + region-level postponement” improvement to remove main-loop stalls if needed.

## Observability

Add metrics:

- `replication_worker_loaded_shards` (gauge)
- `replication_worker_shard_load_in_flight` (gauge)
- `replication_worker_shard_load_duration_seconds` (histogram)
- `replication_worker_shard_load_total{result="ok|error|timeout"}` (counter)
- `replication_worker_pending_registers` (gauge)

## Rollout plan

1. Add the config gate (default off) and ship with eager behavior unchanged.
2. Enable in CI/integration tests for replication worker.
3. Enable in staging with conservative load concurrency and monitor:
   - memory usage
   - shard-load latency distribution
   - TiCDC register completion time
   - region error rates / retries
4. Roll out to production; keep eager mode as a rollback option.

## Testing plan

- Add/extend integration tests under `tests/cloud_engine`:
  - **Lazy register load test**
    - Add keyspace with lazy mode enabled.
    - Ensure no shards are loaded initially.
    - Register a region via CDC and assert the shard is loaded and events flow.
  - **Deferred register continuation test**
    - Force shard-load to be slow (e.g., by throttling DFS mock or injecting delay in load path).
    - Assert register does not receive immediate `server_is_busy`, and initialization continues after load.
  - **Proxy read test**
    - Verify `kv_get` / `kv_scan` returns correct upstream data without requiring local shard load.
  - **Merge target not loaded test**
    - Subscribe source region, keep target unloaded.
    - Perform merge and verify merge-info handling sends `region_not_found` for the source and prefetches the target shard, so TiCDC re-registers with minimal extra latency.
