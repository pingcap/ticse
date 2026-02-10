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

Additionally in lazy mode (important for boundedness):

- Skip the current keyspace-wide “prepare shard metas twice” stage in `ReplicationWorker::handle_add_keyspace`.
  - Today this stage calls `MergedEngine::load_keyspace_shard_metas` and `kv.prepare_shards` for **all** regions in the keyspace.
  - While it does not load shards into memory, it can prefetch large amounts of remote metadata/files and defeats the “optional, bounded prefetch” goal.
  - In lazy mode, on-demand per-region prepare/load is sufficient. Any prefetch should be explicitly bounded (see §9.2).

Optional (future optimization, gated separately if needed):

- If prefetch is desired, add a separate config and keep it **bounded**:
  - e.g., prefetch only for a small number of regions (top-N recent/active), or only for regions discovered from merge/split events (§9), and enforce a byte/region budget.

### 2) Startup: keep kvengine empty, but keep rfengine dependency graph correct

Update `components/merged_engine/src/lib.rs` (`MergedEngine::new`).

In lazy mode:

1. Skip `Self::load_shards_impl(..., &manifest.keyspace_states, ...)` to avoid loading all shards.
2. Still call `kv.set_loaded()` so kvengine is usable.
3. **Still run a dependency-setup pass before destroying tombstones**, to preserve truncation/destroy correctness.

Wiring note (how lazy mode reaches merged_engine):

- Today `MergedEngine::new` unconditionally calls `load_shards_impl(...)`. To keep the config gate owned by replication_worker while still controlling startup behavior, add an explicit init option:
  - e.g. `MergedEngine::new(ctx, backup_meta, MergedEngineInitOpts { load_shards_on_startup: bool })`, where `load_shards_on_startup = !replication_worker.lazy_load_shards`.
  - This keeps the default behavior unchanged and makes the “skip startup load” decision explicit at the call site (`ReplicationWorker::new`).

Minimal implementation approach:

- Add an internal helper that iterates rfengine shard metas via the recover handler with a no-op callback (or reuse an existing meta-loading path) to ensure rfengine dependents are populated, then proceed with `destroy_regions_on_startup`.
  - Note: `RecoverHandler::iterate` is not a pure iterator. It also performs stale-peer cleanup (may mark peers tombstone and truncate logs) and is already executed today as part of eager shard loading, so lazy startup must preserve that side effect for correctness parity.
    - Dependency setup happens inside `components/rfstore/src/store/recover.rs`: `RecoverHandler::iterate` where it calls `rf_engine.add_dependent(parent, child)` when `ChangeSet` has a parent.

Why required:

- `destroy_regions_on_startup` must respect `raft.has_dependents(region_id)`, which requires dependents to be populated even when shards are not loaded.
- `truncate_region_raft_log` must also respect dependencies to avoid truncating parent logs needed by later on-demand loads.

### 3) Region reporting loop: decouple from loaded shards

Update `components/replication_worker/src/worker.rs` `report_regions_loop`:

Note: the loop is started both on keyspace add (`ReplicationWorker::handle_load_keyspace_shards`) and on restart for persisted keyspaces (`ReplicationWorker::new`).

Current implementation is kv-based:

- `kv.get_keyspace_shards(keyspace_id)` only contains loaded shards.
- In lazy mode, this would often be empty and the loop would exit, preventing TiCDC from locating regions.

Proposed:

- Drive reporting from rfengine metadata (no dependence on loaded shards and no need to access merged_engine internals from the async task):
  - Enumerate region IDs for the keyspace by scanning `raft.get_region_peer_map()` and checking each region’s persisted shard meta:
    - `rfstore::store::load_engine_meta(&raft, merged_store_id, peer_id)` returns `ShardMeta` whose `range.keyspace_id` identifies the keyspace.
    - (In merged_engine `peer_id == region_id`; use the `peer_id` from the peer map to avoid assuming this in helpers.)
  - For each region ID, load region local state from rfengine:
    - `rfstore::store::load_last_peer_state(&raft, region_id)`
    - Skip `peer_is_skippable(...)` as today (see `components/merged_engine/src/lib.rs`: `peer_is_skippable`).
  - Trim keyspace prefixes as today (`trim_keyspace_prefix`).

Performance note:

- This approach is an O(all regions) scan per report interval **per keyspace loop**.
- If the number of keyspaces is large, consider a follow-up optimization:
  - Maintain a lightweight keyspace -> region_id index in merged_engine (updated as regions are created/destroyed), or
  - Consolidate reporting into a single worker-driven loop that scans once per interval and dispatches heartbeats to each keyspace PD client.

Loop termination:

- Keyspace removal already aborts the per-keyspace report-loop `JoinHandle` (`Keyspace::destroy`), so the loop should treat “no regions found” as “nothing to report” (sleep and retry) rather than as a removal signal.

### 4) Shard load primitive: load a single region shard from raft metadata

Preferred shard meta source for on-demand load:

- `components/rfstore/src/store/peer_storage.rs`: `load_engine_meta(&raft, merged_store_id, peer_id)`

Load action:

- Call `kvengine::Engine::load_shards({region_id -> ShardMeta}, recover_handler.clone(), None)`

Implementation note:

- Add a small helper in merged_engine that can be called from background load tasks without borrowing `&MergedEngine`:
  - `components/merged_engine/src/lib.rs`: `load_region_shard(raft: &RfEngine, kv: &Engine, recover_handler: RecoverHandler, region_id: u64) -> Result<()>`
    - Reads the latest `ShardMeta` using `load_engine_meta(raft, merged_store_id, region_id)`.
    - Invokes `kv.load_shards` with a single-entry map and `recover_handler`.
    - Returns a retryable error if meta is not ready yet (e.g. region exists but has not been preprocessed by `sync_merged`).

Correctness note: meta freshness

- Do not load with an old `ShardMeta` captured before the prepare stage; re-read via `load_engine_meta` immediately before calling `kv.load_shards`.
- This avoids “recover from a truncated range” failures when `sync_merged` advances persisted progress and truncates raft logs while the shard is still unloaded.

Performance note: compaction pause guard

- Mirror the keyspace-add flow: pause meta-pack compaction during per-region prepare+load (using `MergedEngine::get_meta_pack_compact_keeper().pause()`), otherwise prepared files may be compacted before the shard is ingested (see the comment in `ReplicationWorker::handle_add_keyspace`).

Reliability note: make kvengine load error-propagating (required)

- `kvengine::Engine::load_shards` currently uses `unwrap()` inside per-shard worker threads (`components/kvengine/src/engine.rs`: `Engine::load_shards`), which can panic and (depending on panic strategy) deadlock the outer wait.
- For on-demand loading, this must be converted to return `Result<()>` reliably:
  - Every per-shard worker must report success/failure back to the caller.
  - The outer `load_shards` must not wait on “missing tokens” if a worker panics.
  - The caller (replication_worker) must be able to turn a load failure into a retryable CDC error instead of hanging.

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
     - Ensure the region belongs to an active keyspace:
       - Prefer the merged_engine progress mapping to avoid key decoding ambiguity:
         - `ReplicationWorker::get_keyspace_id(region_id)` (reads `merged_engine.get_region_progress(region_id)?.keyspace_id`).
       - If the keyspace is not present in `ReplicationWorker::keyspaces`, treat it as `region_not_found` and do not schedule a load.
   - If merged / missing => send CDC `region_not_found`.
   - If request version mismatched => send CDC `epoch_not_match` (reuse existing `send_epoch_not_match`, which builds `current_regions` from raft metadata via `get_region_for_rep`).
2. If shard is already loaded, proceed with existing behavior.
3. If shard is not loaded:
   - Record this register request as pending:
     - `pending_registers[region_id].push(PendingRegister { conn_id, request, received_at, expected_ver })`
     - Deduplicate pending entries by `(conn_id, request_id)` to avoid unbounded growth on client retries.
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
  - The timeout should cover meta readiness retries + prepare + load; failures are surfaced as `server_is_busy` so TiCDC retries.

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
  2. **Load stage (background):** ingest + recover the shard into kvengine.

- To keep the main loop responsive, both stages run off-thread (tokio `spawn_blocking`).
- To keep correctness with concurrent `MergedEngine::sync_merged`, introduce a small region-level gate in merged_engine:
  - `MergedEngine::set_region_loading(region_id, true)` before starting the background load.
  - While `region_id` is marked loading:
    - `MergedEngine::sync_region` must not preprocess/apply this region (return `Postponed` early).
    - `MergedEngine::truncate_region_raft_log` must skip truncation for this region.
  - `set_region_loading(region_id, false)` is done in the worker thread when handling `CdcMsg::ShardLoadFinished`, right before replaying pending registers.
- Implementation pattern:
  - The background task does: `prepare_shards` (optional) -> re-read `ShardMeta` -> `load_shards` -> send `ShardLoadFinished`.
  - The “region_loading” check in `MergedEngine::sync_region` must be evaluated **before** the `kv.get_shard(...)` check, so a partially recovered shard (inserted by `kv.load_shards`) is never applied concurrently.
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
- Use `req.get_version()` as the snapshot timestamp (`TxnTimestamp::from_version(req.get_version())`), and create a snapshot via `txn_client.snapshot(..., TransactionOptions::new_pessimistic())` (see `components/cloud_worker/src/schema_manager.rs` for the pattern).
- Use `req.get_context().get_keyspace_id()` to derive the API v2 keyspace prefix for transactional keys:
  - `ApiV2::get_keyspace_prefix_by_id(keyspace_id)` (empty for default keyspace).
  - For requests, prepend the prefix to `key` / `start_key` / `end_key`.
  - For `kv_scan` responses, trim the prefix from returned keys.

Implementation sketch:

- Keep eager mode behavior unchanged by default for risk control; enable proxy reads when `replication_worker.lazy_load_shards = true` (or as a fallback only when the local shard is missing).
- `kv_get`:
  - Validate epoch using rfengine region metadata (no local shard required).
  - `snapshot.get(outer_key).await` and fill `GetResponse` (`not_found` vs `value`).
- `kv_scan`:
  - Validate epoch using rfengine region metadata (no local shard required).
  - If `start_key`/`end_key` are empty, use region boundaries from rfengine:
    - `rfstore::store::load_last_peer_state(&raft, region_id)` returns `RegionLocalState` whose region keys are encoded; decode via `tikv_util::codec::bytes::decode_bytes(...)` to raw keys.
    - Use the decoded raw keys (with keyspace prefix) as scan bounds.
  - Otherwise, scan `[prefix + start_key, prefix + end_key)`.
  - Use `snapshot.scan(range, limit).await` and copy results into `ScanResponse`, trimming the keyspace prefix for returned keys to match existing behavior.

Implementation note:

- `ReplicationService` currently only holds `kv` and `txn_client`. The proxy path needs rfengine access for region epoch/range checks:
  - Add `raft: RfEngine` to `ReplicationService`.
  - Pass it from `ReplicationWorker::new` when constructing the gRPC services (`merged_engine.get_raft()`).

Error mapping:

- If upstream returns `tikv_client::Error::RegionError(e)`: set `resp.region_error = e`.
- If upstream returns `tikv_client::Error::KeyError(e)`: set `resp.error = e` (for `GetResponse`) or `resp.error = e` (for `ScanResponse` if applicable).
- For other upstream errors: return a `region_error.message` describing the failure.

Behavioral note:

- In lazy mode, this changes `kv_get` / `kv_scan` from “read from local merged snapshot” to “read from upstream at ts”.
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
- Without an `AppliedAdmin` message, replication_worker cannot promptly send `region_not_found` for the source region subscription.
  - (Optional latency optimization) Prefetching the target shard before TiCDC registers it can be explored later, but is not required for correctness.

Proposed fix: post-sync delegate liveness check (simple, correct, and local)

- When the merge target shard is unloaded, `AppliedAdmin(commit_merge)` is not emitted, but merged_engine still destroys the **source** region in rfengine (`TRUNCATE_ALL_INDEX`) and removes its kvengine shard if it existed (see `components/merged_engine/src/lib.rs`: `destroy_regions`).
- Add a cheap cleanup step in `components/replication_worker/src/worker.rs`: `ReplicationWorker::maybe_update_merged_engine`, after:
  - `merged_engine.sync_merged(...)` and
  - `apply_ctx.flush_observer()`
- For each `region_id` that currently has a delegate (`self.region_delegates`):
  - If `raft.get_truncated_index(region_id) == Some(TRUNCATE_ALL_INDEX)` **or** `load_last_peer_state` is missing/`peer_is_skippable`, treat the region as removed/merged:
    - send CDC `region_not_found` and remove the delegate (same effect as `handle_applied_admin(commit_merge)` for the source region).

This preserves CDC correctness even when topology changes happen on unloaded targets, without introducing a new cross-component “merge info” plumbing path.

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

Register handling remains non-blocking (requests are recorded and resumed on completion notifications). Shard loading runs in the background, and merged_engine’s region-level “loading” gate prevents correctness races while keeping the main loop responsive.

Performance note:

- While a region is marked “loading”, merged_engine postpones syncing/truncation for that region. This may temporarily increase in-memory `RegionProgress.entries` and retained raft logs for the in-flight regions. The concurrency limit + load timeout bound this overhead.

## Observability

Add metrics:

- `tikv_cdc_rep_loaded_shards` (gauge)
- `tikv_cdc_rep_shard_load_in_flight` (gauge)
- `tikv_cdc_rep_shard_load_duration_seconds` (histogram)
- `tikv_cdc_rep_shard_load_total{result="ok|error|timeout"}` (counter)
- `tikv_cdc_rep_pending_registers` (gauge)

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
    - Perform merge and verify the post-sync delegate liveness check sends `region_not_found` for the source, so TiCDC re-registers for the new topology without relying on `AppliedAdmin(commit_merge)` from the unloaded target.
