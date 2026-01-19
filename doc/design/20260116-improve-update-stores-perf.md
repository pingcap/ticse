# Improve performance of `ReplicationWorker::update_stores`

## Background

`ReplicationWorker` periodically synchronizes raft/kv changes by:

1. Fetching a “WAL target” (timestamp + per-store WAL `(epoch, offset)` progress) via `WalTargetFetcher` (renamed from the current `WalProgressFetcher` in `components/replication_worker/src/wal.rs:74`).
2. Pulling WAL bytes from each TiKV store (HTTP `/rfengine/wal_chunk`) or from object storage (S3/DFS WAL chunks).
3. Feeding those bytes into `MergedEngine::update_wal`, then calling `MergedEngine::sync_merged` to materialize committed raft logs into the merged raft/kv engines, and finally sending resolved-ts to TiCDC clients.

Key code locations:

- WAL sync loop entry: `components/replication_worker/src/worker.rs:1334` (`maybe_update_merged_engine`)
- Store WAL update orchestration: `components/replication_worker/src/worker.rs:1528` (`update_stores`)
- Per-store WAL update: `components/replication_worker/src/worker.rs:1643` (`update_store_wal`)
- S3/DFS fallback: `components/replication_worker/src/worker.rs:1753` (`update_store_wal_from_s3`)
- MergedEngine WAL ingestion: `components/merged_engine/src/lib.rs:1211` (`MergedEngine::update_wal`)
- Store endpoint serving WAL bytes: `components/cloud_server/src/status_server/mod.rs:1107` and `components/rfengine/src/service_worker.rs:268`

## Current behavior (simplified)

```
WalTargetFetcher (async)                   ReplicationWorker thread
------------------------                   ------------------------
fetch targets (per store)   ---> queue ---> maybe_update_merged_engine
                                            |
                                            v
                                      update_stores (sequential)
                                            |
                                            +--> update_store_wal(store A)
                                            |        fetch WAL (HTTP or S3) -> merged_engine.update_wal
                                            |
                                            +--> update_store_wal(store B)
                                            |        ...
                                            v
                                      merged_engine.sync_merged
                                      send_resolved_ts
```

## Problems and bottlenecks

### 1) Store updates are fully sequential and block the worker loop

`ReplicationWorker::run` calls `maybe_update_merged_engine` on the worker thread (`components/replication_worker/src/worker.rs:414` → `:460`). `update_stores` is synchronous and can spend substantial time waiting on network/object storage, delaying request handling and resolved-ts emission.

### 2) Fetch ranges can be extremely large; size limits are not enforced per request

In `update_store_wal`:

- For epochs older than the target epoch, `end_off` is set to `0` (meaning “dump to end”) (`components/replication_worker/src/worker.rs:1661` → `get_end_off`), and then a single request is issued (`components/replication_worker/src/worker.rs:1708`).
- On the store side, `end_off == 0` returns up to the end of the WAL file for that epoch (`components/rfengine/src/service_worker.rs:298`), which can be as large as `rfengine::Config::target_file_size` (default `512MB`, `components/rfengine/src/config.rs:24`).

Although `update_stores` computes `wal_size_limit = update_stores_wal_size_limit / targets.len()` (`components/replication_worker/src/worker.rs:1531`), the limit is checked only *before* requesting a chunk. One large response can greatly exceed the intended per-store and global budgets.

### 3) S3/DFS fallback downloads a complete epoch even when only a small range is needed

`update_store_wal_from_s3` fetches a **complete** epoch into the per-store cache (`fetch_store_wal_complete_epoch_from_s3`, `components/replication_worker/src/worker.rs:1789`), then performs a range read.

This is safe but slow and can amplify IO, especially when:

- Many stores are behind and need S3/DFS reads.
- Only a small tail portion is needed to reach the current target.

Native BR already supports partial range readers (`LocalWalChunksReader`) and documents partial range reads as a primary scaling mechanism (`components/native_br/MAINTAINER_GUIDE.md:545`).

### 4) `MergedEngine::update_wal` amplifies memory usage by buffering all parsed write-batches

`MergedEngine::update_wal` parses the provided reader into an intermediate `Vec<WriteBatch>` (`components/merged_engine/src/lib.rs:1239`) and then iterates the vector.

When the input WAL chunk is large, this multiplies peak memory and increases latency.

### 5) Quorum/coverage effects can make “update the most lagging store first” inefficient

`RegionProgress` commits logs by counting identical `(index, term)` entries across stores until reaching quorum (`QUORUM_SIZE = 2`, `components/merged_engine/src/lib.rs:105`, `RegionProgress::upsert_entry` at `components/merged_engine/src/lib.rs:240`).

If `update_stores` heavily favors a single store (or a small subset) under a strict global byte limit, many regions may fail to advance `commit_index` due to insufficient replica coverage, reducing the effectiveness of `sync_merged` and increasing the amount of “work without progress”.

## Goals

- Reduce wall-clock time for syncing WAL across many stores (20+).
- Bound memory usage when increasing concurrency (avoid OOM).
- Preserve correctness of per-store `(epoch, offset)` progress and per-region quorum commit semantics.
- Keep design incremental and low-risk: avoid large rewrites of `MergedEngine` concurrency model.

## Non-goals

- Fully parallelizing `MergedEngine::update_wal` / `sync_merged` with fine-grained locks in the first iteration.
- Redesigning raft log quorum semantics or changing the on-disk WAL format.
- Making store WAL fetches byte-bounded by changing `/rfengine/wal_chunk` request ranges (i.e., avoiding `end_off=0` via small windows) and handling mid-batch boundaries safely; this is deferred as future work.
- Improving the S3/DFS path to avoid fetching complete epochs (e.g., fetching only needed chunk ranges for `[start_off, end_off)`); this is deferred as future work.

## Proposed design: concurrent fetch + single-thread apply (pipeline)

### High-level idea

Split “update stores” into two stages:

1. **Fetch stage (concurrent):** perform remote IO (HTTP and/or object storage) for multiple stores in parallel, with a strict concurrency limit and explicit backpressure to avoid OOM.
2. **Apply stage (single-threaded):** apply fetched data to `MergedEngine` sequentially to avoid pervasive locking and contention in the 100k+ region map.

```
                +---------------------------+
targets  -----> |  scheduler (per store)    |
                +---------------------------+
                  |
          fetch tasks (N, bounded)
                  |
                  v
       +--------------------+        +----------------------+
       | fetched WAL chunks |  --->  | merged_engine.apply   |
       | (Bytes / local)    |        | (single-thread)       |
       +--------------------+        +----------------------+
```

This mirrors existing repo patterns:

- Store-level parallelism with a bounded concurrency gate (`restore_keyspace.rs` spawns per-store threads and uses a result channel + `store_concurrency`, `components/native_br/src/restore_keyspace.rs:788` and `:843`).
- Concurrent store RPC fanout using `JoinSet` (`WalTargetFetcher` (current `WalProgressFetcher`) uses `JoinSet` in `components/replication_worker/src/wal.rs:236`).

### 1) Always spool `/rfengine/wal_chunk` responses to disk (constant memory)

Rationale (ties to current code):

- Today, `ReplicationWorker::update_store_wal` fetches store WAL via `send_request_to_store` and materializes the full response into a `Bytes` buffer (`components/replication_worker/src/util.rs:26` → `hyper::body::to_bytes`), then passes `data.reader()` into `MergedEngine::update_wal` (`components/replication_worker/src/worker.rs:1718` → `:1735`).
- A single `/rfengine/wal_chunk` response can be large (up to a whole WAL file when `end_off == 0`, see `components/rfengine/src/service_worker.rs:298` and `components/rfengine/src/config.rs:24`), so “parallelize fetch” without changing this would risk high peak memory usage and OOM.

Design:

- Always stream `/rfengine/wal_chunk` HTTP bodies into a local temporary file under the existing per-store working dir (`components/replication_worker/src/worker.rs:2357`), e.g. `rep_worker/<store_id>/wal_spool/<epoch>_<start>_<end>_<seq>.wal`.
- The fetch path returns metadata `{store_id, epoch, start_off, end_off, http_status, file_path, bytes_written}`.
- The apply path opens the file and feeds a `std::io::Read` into `MergedEngine::update_wal`, then deletes the file.

Implementation notes (performance + robustness):

- Use a fixed-size buffer for streaming (e.g. 64KiB–1MiB) to minimize allocations and keep memory constant.
- Do not `fsync` per file; durability is provided by re-fetching on retry after crash.
- On startup, remove stale `wal_spool/` directories (best-effort) to avoid disk leaks across process restarts.
- This change is intentionally implementable without any concurrency changes: the code remains “fetch then apply” on the worker thread, but memory usage is bounded.

Trade-off:

- This adds an extra local disk read/write compared to feeding `Bytes` directly into `MergedEngine::update_wal`. The next section uses this to safely enable parallel remote IO without risking memory blowups.

### 2) Parallelize remote IO via a background `WalFetcher` (bounded, target-driven)

This section implements the “fetch stage (concurrent)” as a dedicated background component. It is explicitly **target-driven** (one WAL target at a time), because the system’s correctness boundary is defined at “a target is (or is not) synced”: the existing decision point is in `ReplicationWorker::maybe_update_merged_engine` (`components/replication_worker/src/worker.rs:1343` → `:1384`). The new design preserves that behavior, but moves the “is this target synced / tolerably failed?” decision into `WalFetcher`.

The design keeps the current single-threaded correctness model by keeping all `MergedEngine` mutations on the replication worker thread.

#### Component overview

Create two background objects:

- `WalTargetFetcher` (renamed from `WalProgressFetcher`): periodically fetches new targets from rfengine/backup.
- `WalFetcher`: fetches WAL data for the current active target, spools to disk, and coordinates target-level tolerance.

`WalFetcher` details:

- Runs in background on the existing Tokio runtime.
- Receives WAL targets from `WalTargetFetcher` and processes the **front** target as a whole (all stores in that target).
- Waits for progress updates from the replication worker thread (store progress advances only after apply).
- Fetches WAL chunks according to `(current_progress, target_progress)` for each store, spools them to disk (section 1), and emits target-scoped apply batches to the replication worker thread.
- Maintains a `store_id -> status_address` map to avoid the repeated linear scans in the current `update_stores` implementation (`stores.iter().find(...)`, `components/replication_worker/src/worker.rs:1551`).
- Owns `synced_target_ts` (currently `ReplicationWorker::synced_target_ts`, `components/replication_worker/src/worker.rs:145`) and exposes it to `WalTargetFetcher` so `WalTargetFetcher` can keep its “fetch from backup vs rfengine” logic unchanged (`components/replication_worker/src/wal.rs:206`).

Interface shape (high-level):

Inputs / outputs are intentionally **request-driven**: `WalFetcher` does not push work continuously. It produces a new batch only after the replication worker sends a request (which also carries the latest applied store progresses). This ensures the apply side remains the pacing source and keeps buffering minimal.

Initialization:

- `WalFetcher` is initialized with `max_bytes_per_batch = ReplicationWorker::update_stores_wal_size_limit`. This removes the need to pass the budget on every request.

Inputs:

- Target input (from `WalTargetFetcher`):
  - `(target_ts, targets)` where `targets` is `StoreWalProgresses` (`components/replication_worker/src/wal.rs:33`).
  - `ReplicationWorker` does not communicate with `WalTargetFetcher` directly in the new design; `WalFetcher` is the only consumer of WAL targets.

- Request / feedback (from replication worker thread, batch-level):
  - `RequestFetch { phase, store_progresses }`
    - `phase = Init`: first request on startup.
    - `phase = Applied`: sent after applying step 1 (update_wal + optional rotate_wal) and step 2 (force-advance progresses), before step 3 (`MergedEngine::sync_merged`).
    - `phase = Synced`: sent only after `MergedEngine::sync_merged` succeeds (regardless of whether `advance_to` was `Some` or `None`; see retry behavior below).
    - `store_progresses`: the latest applied `(epoch, offset)` for all stores (read from `MergedEngine` / manifest).

Emission rule:

- `WalFetcher` emits a new `FetchedWalsBatch` only on `phase=Init` and `phase=Synced`.
- `phase=Applied` is used to update `WalFetcher`’s per-store cursors and error-tolerance accounting, but must not trigger fetching the next batch until `sync_merged` is known to have succeeded (to avoid piling up unapplied WAL state when `sync_merged` is failing).

Outputs (to replication worker thread):

- `FetchedWalsBatch { items, advance_to }`:
  - `items`: a batch of per-store apply items; each entry is one of:
    - `Spool { store_id, epoch, start_off, end_off, rotate, file_path, size, source }`
    - `ForceAdvance { store_id, epoch, offset }`
  - `advance_to: Option<TimeStamp>`: `Some(target_ts)` iff `WalFetcher` has determined that the target should be advanced *after this batch is applied*; otherwise `None`.

Batching rule (matches current `update_stores_wal_size_limit` semantics):

- `WalFetcher` enforces the batch byte budget using:
  - `target_file_size = rfengine::Config::target_file_size`
  - `effective_concurrency = max(1, max_bytes_per_batch / target_file_size)`
  - `effective_concurrency = min(effective_concurrency, number_of_target_stores)`
- Each batch contains at most `effective_concurrency` `Spool` entries, and because each store fetch does not cross epoch, each `Spool.size <= target_file_size`.
- A batch may include multiple stores. This matches the preference that the replication worker applies a bounded batch, updates store progresses for that batch, and reports a single batched feedback to `WalFetcher`.

Hot-path allocation guideline:

- Represent `items` and `store_progresses` as `Vec` and reuse buffers across batches to minimize allocations.

This output shape intentionally moves “error tolerance” and “whether to advance target_ts” decisions out of the replication worker thread.

ASCII sketch:

```
WalTargetFetcher (async)                   WalFetcher (async background; request-driven)
------------------------                   --------------------------------------------
fetch targets (per store)  ---> targets --> queue (front target only)
         ^                                 |
         | reads synced_target_ts           | updates synced_target_ts on RequestFetch{phase=Synced}
         +---------------------------------+
                                              |
                                              |  on RequestFetch:
                                              |    decide whether to emit next FetchedWalsBatch
                                              |    fetch /rfengine/wal_chunk (or S3 fallback)
                                              |    spool to disk
                                              v
                                     apply batch channel (bounded)
                                              |
                                              v
                                     ReplicationWorker thread
                                     ------------------------
                                     maybe_update_merged_engine
                                              |
                                              |  apply one batch (bounded by update_stores_wal_size_limit)
                                              v
                                     merged_engine.update_wal/rotate_wal
                                              |
                                              +--> send RequestFetch{phase=Applied} (then sync_merged)
                                                  send RequestFetch{phase=Synced} only on sync_merged success
```

#### Why a separate `WalFetcher` object?

- It removes remote IO waits from the worker thread hot loop (`components/replication_worker/src/worker.rs:414` → `:466`), while keeping the apply path single-threaded.
- It provides a natural place for explicit backpressure (bounded channel + a fetch concurrency semaphore) and for per-store ordering rules (at most one in-flight chunk per store).

#### Backpressure and concurrency limits

Backpressure must bound *both*:

- **In-flight fetch concurrency** (to avoid overloading upstream stores/object storage).
- **Queued spooled files** (to avoid unbounded disk usage if apply is slower than fetch).

Proposed mechanisms:

- `fetch_concurrency`: a `Semaphore` in `WalFetcher` that limits concurrent remote IO tasks.
- `fetch_concurrency` is set to `effective_concurrency` for the active target (recomputed when target changes).
- `apply_batch_tx`: a bounded channel from `WalFetcher` to the worker thread. `WalFetcher` must reserve capacity (a “queue slot”) *before* starting a fetch/spool, so it never writes a spool file that cannot be handed off.

Disk usage is then bounded by:

```
apply_batch_channel_capacity * max(target_file_size, max_bytes_per_batch)
```

Where:

- `max_bytes_per_batch` is the configured `ReplicationWorker::update_stores_wal_size_limit` passed when initializing `WalFetcher`.
- `target_file_size` is `rfengine::Config::target_file_size` (default `512MB`, `components/rfengine/src/config.rs:24`), which bounds the worst-case response size when `end_off == 0`.

Note: when `max_bytes_per_batch < target_file_size`, a single store fetch can still exceed the nominal batch budget. This is unavoidable without changing request ranges (non-goal). The design ensures concurrency does not multiply this overage.

Configuration:

- Remove the explicit `update_stores_fetch_concurrency` knob. Derive effective concurrency from `max_bytes_per_batch / target_file_size` and clamp by number of target stores (as described above).
- Set `apply_batch_channel_capacity = 1`. With request-driven batching, at most one outstanding `FetchedWalsBatch` is needed; capacity 1 minimizes disk buffering while keeping the pipeline simple.

#### Per-store ordering and progress handshake

Constraints (same as current code):

- A store’s WAL must be applied in order (store progress monotonic per `(epoch, offset)`).
- Different stores can be interleaved freely.

`WalFetcher` enforces ordering by construction:

- It only issues a fetch for a store after it has observed the latest applied progress for that store from `RequestFetch.store_progresses`.
- It never has more than one in-flight fetch per store.
- The worker thread applies a batch and then sends `RequestFetch { phase=Applied, .. }` (including per-store new `(epoch, offset)` after `update_wal`/`rotate_wal` and force-advance), so `WalFetcher` can compute the next `(epoch, start_off)` for those stores.

This design directly leverages `MergedEngine::update_wal`’s strict progress check (`components/merged_engine/src/lib.rs:1220` → `:1234`) as a correctness guardrail: any out-of-order application becomes a hard error in development/testing rather than silent corruption.

#### Target-level result and error tolerance (must match `maybe_update_merged_engine`)

`ReplicationWorker::maybe_update_merged_engine` makes decisions based on `UpdateWalResult` **for the current target** (`components/replication_worker/src/worker.rs:1343` → `:1384`):

- `UpdateWalResult::NotFinished { .. }`:
  - `MergedEngine::sync_merged` is still called, but with `synced_target_ts = None` (`components/replication_worker/src/worker.rs:1386` → `:1388`).
  - The current target is **not advanced**; it remains the active front target and will be retried in the next loop.
  - Errors during this phase must be treated as retryable and must not permanently “poison” the target (current behavior: `update_stores` drops `errors` in the `NotFinished` branch, `components/replication_worker/src/worker.rs:1599` → `:1607`).

- `UpdateWalResult::Finished { errors, .. }`:
  - If `errors.len() <= tolerate_store_err`, the target can be considered synced (`Some(target_ts)`), and the worker may advance store progress for errors that include an explicit `target` (`components/replication_worker/src/worker.rs:1346` → `:1364`).
  - If `errors.len() > tolerate_store_err`, the update fails; if any error is `StoreUnhealthy`, the target is popped immediately (`components/replication_worker/src/worker.rs:1366` → `:1373`).

In the new design, `WalFetcher` implements the target-level state machine and error tolerance policy, and `ReplicationWorker` becomes an executor:

- `WalFetcher` decides `advance_to` and encodes any tolerated-error progress bumps as `ForceAdvance` entries in `FetchedWalsBatch`.
- `ReplicationWorker` applies:
  1) For each `Spool` entry: `MergedEngine::update_wal` and optional `rotate_wal`, then delete the spool file.
  2) For each `ForceAdvance` entry: `MergedEngine::update_store_progress`.
  3) Send `RequestFetch { phase=Applied, store_progresses }` to `WalFetcher` (after step 1 and step 2, before `sync_merged`).
  4) `MergedEngine::sync_merged(&mut apply_ctx, advance_to)` and advances `last_update_ts` iff `advance_to.is_some()` (mirrors `components/replication_worker/src/worker.rs:1386` → `:1395`).
  5) If `sync_merged` succeeds, send `RequestFetch { phase=Synced, store_progresses }` to `WalFetcher`. `WalFetcher` then updates `synced_target_ts` (the value observed by `WalTargetFetcher`) and may advance to the next target.

Target drop/retry behavior:

- When `advance_to = None` (not finished), `WalFetcher` keeps the current target active and retries (mirrors the current `NotFinished` behavior).
- When the target fails with `StoreUnhealthy` beyond tolerance, `WalFetcher` drops the target and proceeds to the next available one (mirrors the current pop-on-unhealthy behavior, `components/replication_worker/src/worker.rs:1366` → `:1373`).

#### Store selection / fairness (quorum coverage)

The current implementation sorts stores by lag and processes them sequentially (`components/replication_worker/src/worker.rs:1535` → `:1591`), which can starve “needed for quorum” stores under a strict byte budget (problem #5).

`WalFetcher` should maintain fairness with a simple, low-overhead rule:

- Recompute lag order when the front target changes (or periodically) using the existing lag computation logic (`get_decreasing_stores_lag`, `components/replication_worker/src/worker.rs:1608`).
- Schedule fetches in **round-robin** across the top-K lagging stores (K ~= `effective_concurrency`), instead of draining a single store completely before moving on.

This improves the chance that `RegionProgress` observes enough replica coverage to advance `commit_index` and makes `sync_merged` do useful work per cycle.

#### Fetch granularity and epoch rotation

Keep the current correctness model for request ranges:

- For epochs older than the target epoch, keep using `end_off == 0` (“dump to end”) (`components/replication_worker/src/worker.rs:1661` → `:1666` and `components/rfengine/src/service_worker.rs:298` → `:307`).
- For the target epoch, request exactly up to `target.offset`.

Do **not** cross epochs within one fetch for a store:

- Each store fetch produces exactly one spooled file for exactly one `(store_id, epoch)`.
- If the store is behind by multiple epochs, subsequent epochs are fetched in later batches (after apply feedback advances the store cursor).
- `WalFetcher` decides `rotate` for each `Spool` entry (based on fetch result/status and whether the epoch is complete) and includes it in the batch. `ReplicationWorker` executes `rotate_wal` when `rotate=true` and the next `RequestFetch.store_progresses` will reflect the epoch change.

#### Retry semantics when `sync_merged` fails

To avoid out-of-order re-application (which would trigger `MergedEngine::update_wal` progress mismatch, `components/merged_engine/src/lib.rs:1220` → `:1234`), `ReplicationWorker` must not “re-apply” a previously applied batch.

Proposed behavior:

- `ReplicationWorker` keeps the last received `FetchedWalsBatch` in memory until `MergedEngine::sync_merged(&mut apply_ctx, advance_to)` succeeds.
- The worker applies step 1 (update_wal + optional rotate_wal) and step 2 (force advance) **exactly once** for that batch, then issues `RequestFetch { phase=Applied, .. }`.
- If `sync_merged` fails, the worker does **not** request/receive another `FetchedWalsBatch`. In the next loop it retries `sync_merged` using the same `advance_to` (and does not re-run step 1/2).
- When `sync_merged` succeeds, the worker drops the saved `FetchedWalsBatch` and issues `RequestFetch { phase=Synced, .. }` to allow `WalFetcher` to advance its target state.

This keeps the apply path idempotent with respect to WAL ingestion and ensures errors in `sync_merged` do not cause duplicated WAL ingestion.

#### Where the existing `update_stores_wal_size_limit` fits

`ReplicationWorker::update_stores_wal_size_limit` currently bounds how much WAL is processed per `maybe_update_merged_engine` cycle (`components/replication_worker/src/worker.rs:1588`).

Keep the same semantics:

- `WalFetcher` enforces the byte budget when forming each `FetchedWalsBatch` (sum of `Spool.size`), and sets `advance_to` accordingly:
  - `advance_to = None` if the target is not finished (more WAL remains for some stores after applying this batch).
  - `advance_to = Some(target_ts)` only when the target is finished (or finished with tolerable errors).
- `ReplicationWorker` applies the entire batch and then calls `MergedEngine::sync_merged(&mut apply_ctx, advance_to)`.

### 3) Reduce `MergedEngine::update_wal` buffering

`MergedEngine::update_wal` should avoid unnecessary buffering:

- Remove the intermediate `origin_batches: Vec<WriteBatch>` (`components/merged_engine/src/lib.rs:1239`).
- Iterate and apply each `WriteBatch` as it is decoded by `WalIterator`.

This lowers peak memory and latency, and makes WAL ingestion more predictable under large chunks.

## Error handling and correctness notes

- Store unhealthy targets (`None`) continue to be handled as today (`components/replication_worker/src/worker.rs:1539`).
- `StatusCode::GONE` continues to trigger S3/DFS fallback (`components/replication_worker/src/worker.rs:1719`).
- The apply stage remains single-threaded to avoid correctness risks in `MergedEngine`’s region map and `updated_regions` set.

## Observability and metrics

Add metrics to make the new pipeline debuggable:

- Fetch stage:
  - `rep_update_store_fetch_duration{source=store|s3}`
  - `rep_update_store_fetch_bytes{source=store|s3}`
  - `rep_update_store_fetch_inflight` (gauge)
  - `rep_update_store_fetch_spool_write_duration{source=store}`
  - `rep_update_store_fetch_spool_bytes_inflight` (gauge, best-effort)
- Apply stage:
  - `rep_update_store_apply_duration`
  - `rep_update_store_apply_bytes`
  - `rep_update_store_apply_stall_total` (no-progress events)

Existing per-store `REP_UPDATE_STORE_DURATION` should be split or augmented to avoid conflating fetch and apply time (`components/replication_worker/src/worker.rs:1584`).

## Rollout plan

1. Always spool store HTTP `/rfengine/wal_chunk` responses to disk (no concurrency change).
2. Add `WalFetcher` and wire the worker thread to send `RequestFetch { .. }` and apply `FetchedWalsBatch` outputs (parallel remote IO + explicit backpressure + target-level tolerance).
3. Optimize `MergedEngine::update_wal` to eliminate `origin_batches` buffering.
4. Future: optimize S3/DFS path to avoid full-epoch fetches (non-goal in this iteration).
5. Future: implement byte-bounded range fetches (non-goal in this iteration).

## Testing strategy

- Unit tests:
  - `MergedEngine::update_wal` no longer buffers all write-batches (regression test on peak allocations / behavior where possible).
  - Spooling implementation cleans up temp files on success and on error paths.
  - `WalFetcher` maintains per-store ordering and does not exceed its configured backpressure limits.
- Integration tests:
  - Extend existing cloud-engine tests to simulate many stores (20+) and verify sync latency stays within a bound.
  - Fault injection: store returns `GONE`, DFS lags (missing last chunk), integrity errors (`WalChunkIntegrityError`) and recovery behavior.
