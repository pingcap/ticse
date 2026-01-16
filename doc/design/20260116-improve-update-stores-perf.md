# Improve performance of `ReplicationWorker::update_stores`

## Background

`ReplicationWorker` periodically synchronizes raft/kv changes by:

1. Fetching a “WAL target” (timestamp + per-store WAL `(epoch, offset)` progress) via `WalProgressFetcher`.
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
WalProgressFetcher (async)                 ReplicationWorker thread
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
- Concurrent store RPC fanout using `JoinSet` (`WalProgressFetcher::fetch_from_rfengine`, `components/replication_worker/src/wal.rs:196`).

### 1) Parallelize remote IO with explicit backpressure

Introduce new config knobs in `ReplicationWorkerConfig`:

- `update_stores_spool_to_disk: bool` (default: true when effective concurrency > 1)
- `upstream_wal_size: ReadableSize` (config key `upstream-wal-size`, default: `512MiB`)

Rationale:

- Without changing request ranges, a single `/rfengine/wal_chunk` response can be very large (problem #2).
- The current helper buffers the full response in memory (`components/replication_worker/src/util.rs:26`), which makes naive parallel fetch risky.

Proposed approach:

- For store HTTP reads, stream the response body into a temporary local file under `components/replication_worker/src/worker.rs:2357`’s per-store working dir (e.g. `rep_worker/<store_id>/wal_tmp/...`) using a fixed-size buffer (constant memory).
- The fetch stage returns “spooled WAL” metadata (store_id/epoch/start/end/status + file path), and the apply stage opens the file and feeds a `Read` into `MergedEngine::update_wal`.
- Bound concurrency as described in the scheduler section and always clean up temp files on completion/error to avoid disk leaks.

This keeps the existing correctness model (same request ranges) while allowing parallel IO without large in-memory buffering.

### 2) Scheduler: keep per-store ordering, improve fairness, avoid wasted work

Constraints:

- A store’s WAL must be applied in order (store progress monotonic per `(epoch, offset)`).
- Different stores can be interleaved freely.

Scheduler algorithm:

1. Compute per-store lag (existing `get_decreasing_stores_lag`, `components/replication_worker/src/worker.rs:1608`).
2. Maintain a per-store cursor `(epoch, start_off)` from `MergedEngine::get_or_insert_store_progress`.
3. Compute the **effective** concurrency limit:
   - `budget = ReplicationWorker::update_stores_wal_size_limit` (bytes)
   - `upstream = upstream_wal_size` (bytes; defaults to `512MiB`)
   - `effective_concurrency = max(1, budget / upstream)`
   - Clamp to the number of candidate stores: `effective_concurrency = min(effective_concurrency, targets.len())`
4. Issue up to `effective_concurrency` in-flight fetches:
   - Prefer stores with higher lag, but ensure round-robin among the top-K to improve quorum coverage.
5. Fetch granularity rule (do not “cross epochs” in a single fetch task):
   - Each fetch task is for exactly one `(store_id, epoch)` and should stop at epoch end.
   - If applying a fetch results in an epoch rotation (i.e., store progress advances to next epoch), re-enqueue that store for the next epoch instead of immediately fetching the next epoch in the same task.
   - This keeps individual fetch/apply units at a predictable size (bounded by `upstream_wal_size`) and improves fairness across stores even when memory/disk budgets allow more.
6. As fetches complete, apply them immediately (single-thread) and enqueue the next fetch for that store if it is still behind.

This preserves the “catch up the most lagging stores” behavior, but avoids pathological cases where only one store gets updated under a tight global limit and regions fail to reach quorum.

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
  - `rep_update_store_fetch_spool_write_duration{source=store}` (when spooling is enabled)
  - `rep_update_store_fetch_spool_bytes_inflight` (gauge, best-effort)
- Apply stage:
  - `rep_update_store_apply_duration`
  - `rep_update_store_apply_bytes`
  - `rep_update_store_apply_stall_total` (no-progress events)

Existing per-store `REP_UPDATE_STORE_DURATION` should be split or augmented to avoid conflating fetch and apply time (`components/replication_worker/src/worker.rs:1584`).

## Rollout plan

1. Add store HTTP response spooling to disk + parallel fetch with derived effective concurrency.
2. Optimize `MergedEngine::update_wal` to eliminate `origin_batches` buffering.
3. Future: optimize S3/DFS path to avoid full-epoch fetches (non-goal in this iteration).
4. Future: implement byte-bounded range fetches (non-goal in this iteration).

Each step should be guarded by config defaults that preserve current behavior (e.g., `fetch_concurrency = 1` meaning “legacy mode”) to enable staged rollout.

## Testing strategy

- Unit tests:
  - `MergedEngine::update_wal` no longer buffers all write-batches (regression test on peak allocations / behavior where possible).
  - Spooling implementation cleans up temp files on success and on error paths.
- Integration tests:
  - Extend existing cloud-engine tests to simulate many stores (20+) and verify sync latency stays within a bound.
  - Fault injection: store returns `GONE`, DFS lags (missing last chunk), integrity errors (`WalChunkIntegrityError`) and recovery behavior.
