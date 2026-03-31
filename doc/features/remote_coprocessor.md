# Remote Coprocessor (Current Code Behavior)

This document describes the behavior in the current `cloud-storage-engine` codebase.
It focuses on actual entry points and decision logic in TiKV/tikv-worker.

## Execution Paths

There are two remote-coprocessor paths in the current code.

1. Server-side offload path (default in production)
   - `TiDB -> TiKV -> tikv-worker (/coprocessor HTTP) -> TiKV parser -> TiDB`
   - Main entry points:
     - `components/cloud_server/src/tikv_server.rs` (`set_remote_url`)
     - `src/coprocessor/endpoint.rs`
     - `components/cloud_worker/src/server.rs`

2. Worker delegate path (legacy/compat path)
   - `TiDB -> tikv-worker (gRPC coprocessor) -> TiKV delegate -> tikv-worker parser -> TiDB`
   - Main entry points:
     - `components/cloud_worker/src/lib.rs` (`config.cop_addr`)
     - `components/cloud_worker/src/remote_cop.rs`

## Configuration Mapping

Relevant `kvengine` fields:

- `remote-worker-addr`:
  - Used by Analyze/Checksum remote requests (`RemoteContext.remote_worker_url`).
- `remote-coprocessor-addr`:
  - Used by DAG offload provider (`StaticCopWorkerProvider`).
- `remote-coprocessor-min-blocks-size`:
  - Size threshold for DAG offload.
- `remote-coprocessor-num-ranges`:
  - Range-count threshold used in DAG offload logic.
- `remote-coprocessor-min-process-duration`:
  - Lazy-pattern offload threshold.

`RemoteContext` is enabled when either `remote-worker-addr` or `remote-coprocessor-addr` is non-empty.

## Behavior by Request Type

- `REQ_TYPE_DAG`:
  - May be offloaded through `try_remote_dag_handler`.
  - Offload is conditional (detailed below).
- `REQ_TYPE_ANALYZE` / `REQ_TYPE_CHECKSUM`:
  - If `RemoteContext` exists, request is sent to `remote-worker-addr`.
  - No fallback to local execution when remote execution fails.

## DAG Offload Decision Flow

The DAG offload decision is made in `src/coprocessor/remote_dispatcher.rs::try_remote_dag_handler`.

1. Basic availability checks:
   - `RemoteContext` exists.
   - `SnapAccess` exists.
   - `cop_worker_provider.get(keyspace_id, start_ts)` returns worker URL.

2. Early rejection for small paging index full scan:
   - If DAG is a single `IndexScan` executor and `paging_size <= 4096`, do not offload.

3. Lazy-pattern branch:
   - `RemoteContext::extract` generates a lazy pattern only for:
     - large-range pattern (`ranges.len() >= cop_num_ranges`), or
     - `Selection + Limit` tail pattern.
   - If a lazy pattern exists, offload only when `should_offload(pattern)` is true.
   - `should_offload` requires at least two recorded local samples and checks:
     - average processed size > `cop_min_blocks_size`, or
     - average process duration > `cop_min_process_duration`.

4. Non-lazy branch:
   - If the last DAG executor has `LIMIT`, do not offload.

5. Size gating:
   - If `ranges.len() < cop_num_ranges`, compute `blocks_size` from
     `SnapAccess::estimated_range_blocks_size`.
   - Otherwise, skip estimation and set `blocks_size = cop_min_blocks_size`.
   - Compare against `min_blocks_size = calc_min_blocks_size(start_ts, cop_min_blocks_size)`.
   - If `blocks_size < min_blocks_size`, do not offload.

6. If all checks pass:
   - Build remote DAG request.
   - Force `paging_size = u32::MAX` in the offloaded request.
   - Dispatch through `RemoteDagDispatcher` with retry/backoff on remote network/service-unavailable errors.

## Important Implementation Notes

- `estimated_range_blocks_size` only estimates write-CF L1+ data and ignores L0.
  This can make estimated offload size lower than observed runtime scan pressure.
- Worker-side parser is called with `StubAccessor::none()` in both HTTP and gRPC paths.
  This means the worker path does not provide extra-region storage accessor.
- Remote DAG parser currently sets `req_ctx_inner.bypass_locks = TsSet::All` (code has `FIXME`).

## Operational Signals

Useful logs/metrics:

- TiKV offload decision success log:
  - `send remote coprocessor blocks_size:... ranges:...`
- Worker completion log:
  - `finished remote coprocessor`
- Metrics:
  - `tikv_coprocessor_remote_dag_estimate_blocks`
  - `tikv_worker_remote_cop_*`

If the "send remote coprocessor" log is absent for a DAG request, the request stayed local due to one of the early-return conditions above.

## Cop Limiter (Worker Side)

The worker `cop-limiter` throttles remote cop requests under memory pressure to avoid OOM.

Example:

```
[cop-limiter]
high-mem-ratio = 0.8
wait-min-duration = "100ms"
wait-max-duration = "3s"
sample-ttl = "60s"
```

When memory usage is above `high-mem-ratio`, throttled requests wait with randomized sleep between `wait-min-duration` and `wait-max-duration`.
