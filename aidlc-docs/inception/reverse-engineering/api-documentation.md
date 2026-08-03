# API Documentation

## External Protocols

### Embedded MySQL endpoint

- **Transport**: TCP MySQL protocol through `opensrv-mysql`.
- **Commands in the M1 path**: text query, prepare, execute, and statement
  close, plus connection/session lifecycle.
- **Authentication**: one configured username and either a bounded password
  file or explicitly enabled empty-password test mode; `mysql_native_password`
  verification only.
- **Current limitation**: the embedded endpoint has no TLS configuration of its
  own and the accepted SQL surface is workload-specific.

### PD and TiProxy

- PD supplies keyspace and Table Group authority, Region/store facts,
  timestamp leases, and object-ID leases.
- TiProxy consumes PD routing information and directs a connection to a CSE
  store. Transaction stickiness and leader-change behavior need product gates.

### ImportSST service

`components/cloud_server/src/service/sst_service.rs` implements upload,
download, ingest, multi-ingest, clear-files, compact, and import-mode switching.
Requests eventually use the Raft and kvengine ingest path; they must not install
Shard metadata independently on one replica.

## Internal Transaction API

### `LocalTransactionApi`

| Method | Contract |
| --- | --- |
| `prefetch_leases()` | Install the complete configured timestamp and object-ID budget before admission |
| `start_measurement()` / `stop_measurement()` | Bound and seal locality/performance evidence |
| `allocate_object_id()` | Allocate from an installed PD range without a hot-path PD RPC |
| `table_group_identity(region_id)` | Read the durable local authority identity |
| `begin(BeginRequest)` | Create a transaction only for a READY locally led fragment |
| `begin_catalog_transition(request)` | Create a fragment-zero catalog transaction over PREPARED membership |
| `capacity_evidence(region_id)` | Return bounded six-dimension capacity/freshness evidence |
| `evidence()` | Return redacted aggregate counters |
| `shutdown()` | Reject new work and drain handles, operations, and callbacks within a bound |

### `LocalTransaction`

| Method group | Contract |
| --- | --- |
| Identity | `start_ts`, `state`, `group`, and `validate_locality` expose and verify the immutable pin |
| Reads | `get` and bounded `scan` use in-process Storage |
| Locks | `acquire_pessimistic_locks` waits for apply and returns bounded results |
| Mutations | `put`, not-exists `insert`, `delete`, and `lock_key` journal final intents |
| Savepoints | `savepoint` and `rollback_to_savepoint` mutate only the local journal |
| Terminal operations | `commit` requires apply-complete strict 1PC; `rollback` cleans buffered and pessimistic work |

## Table Group Authority API

### `TableGroupRegistry`

| API | Purpose |
| --- | --- |
| `snapshot(region_id)` | Read one READY immutable fragment snapshot |
| `route_snapshot(keyspace_id, group_id, routing_value)` | Map a routing value to the authoritative fragment |
| `catalog_transition_proof(...)` | Validate fragment-zero PREPARED membership and capacity |
| `acquire_local_transaction(...)` | Acquire a guard that excludes unsafe transitions/leader transfer |
| `try_begin_leader_transfer` / `finish_leader_transfer` | Serialize leader movement with local transaction admission |
| `publish_recovered*` | Rebuild authority from Region and Shard metadata |
| `observe_authority` / `publish_applied*` | Advance lifecycle from observed to applied authority |
| `ensure_split_allowed` | Reject split for a protected fragment Region |
| `observe_capacity` / `admit_growth` | Enforce finite capacity and freshness limits |
| `quarantine_applied_region` | Fail closed after an inconsistent apply observation |

### `TableGroupKeyCodec`

The codec is bound to keyspace, Table Group, and optionally fragment. It is the
only API that constructs catalog, row, and secondary-index keys or decodes
their ownership. Its range methods expose group, fragment, catalog, table,
handle-prefix, and secondary-index ranges. Raw API-v2 keys are capped at 8 KiB.

## SQL Planning API

### Current CSE preparation

`embedded_sql::plan::prepare(sql, config)` performs parse, bind, fixed optimize,
result metadata construction, and statement-size accounting. The resulting
`PreparedTemplate` is mutable only for catalog rebinding and workload-specific
snapshot compilation.

### TiDB reference APIs

The migration source of truth includes:

- `pkg/parser`: MySQL grammar and AST.
- `pkg/planner/core/optimizer.go` and `pkg/planner/optimize.go`: logical and
  physical optimization.
- `pkg/executor/compiler.go`, `adapter.go`, and `builder.go`: statement compile
  and executor construction.
- `pkg/planner/core/plan_cache.go`: plan cache keys, values, compatibility, and
  rebuild rules.
- `pkg/planner/core/plan_cache_instance.go`: lock-free instance cache with
  parameter-type matching and soft/hard memory limits.

Copying TiDB Go code into Rust is not the plan. The required work is to preserve
observable MySQL/TiDB semantics behind Rust interfaces, with differential tests
against TiDB as the compatibility oracle.

## Data Models

### `PinnedTableGroup` and `RegionPin`

The proof includes keyspace, group, fragment, Region ID and epoch, leader store,
Shard ID/version/range, metadata and authority generation, and finite capacity
evidence. Any mismatch invalidates local execution.

### Catalog records

Fragment zero stores a singleton root, database records, atomic table-and-index
bundles, and DDL operation records. Table bundles are the atomic schema unit;
secondary indexes cannot be published independently from their table schema.

### `IngestFiles` ChangeSet

An ingest ChangeSet references externally built files, carries an idempotency
identifier, and can reset derived-table tracking so columnar/index data is
rebuilt. Preparation loads referenced files; apply advances replica metadata.
