# RU v2 Metrics in ExecDetailsV2

## Overview

This change wires TiKV execution-time metrics into `ExecDetailsV2.ru_v2` so TiDB can consume
per-request RU v2 data. The RU v2 fields follow the kvproto `disksing/ruv2` branch schema and
are populated from in-process, per-request tracker metrics instead of global Prometheus counters.

## Data Flow

1. A request-scoped `Tracker` is inserted into TLS at the entry of KV / coprocessor paths.
2. Components increment request-local metrics during execution.
3. When a response with `ExecDetailsV2` is constructed, `Tracker::write_ru_v2` fills `ru_v2`.
4. The tracker is removed and TLS state is restored at the end of the request.

This avoids cross-request noise and keeps RU v2 values aligned with each individual RPC.

## Where the Tracker Is Set

- KV unary RPCs (`kv_get`, `kv_batch_get`, and txn commands) use a `TrackerGuard` in
  `components/cloud_server/src/service/kv.rs`.
- Batch-commands KV paths store a `(request_id -> tracker_token)` mapping and fill
  `ExecDetailsV2.ru_v2` per response in `components/cloud_server/src/service/batch.rs`.
- Coprocessor already uses tracker TLS; RU v2 is filled in
  `src/coprocessor/tracker.rs` and response construction in
  `src/coprocessor/endpoint.rs`.

## RU v2 Field Mapping

The mapping is based on `.agents/todo/config.yaml` and follows the kvproto RU v2 fields.

- `kv_engine_cache_miss`
  - Incremented on block cache miss in `components/kvengine/src/table/sstable/sstable.rs`.
- `resource_manager_write_cnt`
  - Incremented once per write txn command in `src/storage/mod.rs::sched_txn_command`.
- `executor_inputs.*`
  - Sourced from `tidb_query_common::metrics` when executor work is recorded:
    - batch index scan
    - batch table scan
    - batch selection
    - batch top N
    - batch limit
    - batch simple aggregation
    - batch fast hash aggregation
- `coprocessor_executor_iterations`
  - Incremented when executor iteration metrics are recorded.
- `coprocessor_response_bytes`
  - Incremented when coprocessor responses are built.
- `raftstore_store_write_trigger_wb_bytes`
  - Approximated by summing `cmd.write_bytes()` for write txn commands.
- `storage_processed_keys_get`
  - Incremented in `Storage::get` (requested keys).
- `storage_processed_keys_batch_get`
  - Incremented in `Storage::batch_get` (requested keys).

These values are written into `ExecDetailsV2.ru_v2` by
`components/tracker/src/lib.rs::Tracker::write_ru_v2`.

## Coverage Notes

- RU v2 is filled only for responses that carry `ExecDetailsV2` in kvproto.
  For example, `CleanupResponse` and MVCC get responses do not include
  `ExecDetailsV2` and therefore have no RU v2 output.
- The write-related counters are approximations and are intentionally per-command
  to avoid cross-request aggregation.

## Validation

Run the standard formatting and clippy checks:

```
make format
make clippy
```
