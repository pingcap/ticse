# Code Structure

## Build System

- **Workspace**: Cargo resolver v2 with 94 workspace packages.
- **Primary binaries**: `cmd/tikv-server`, `cmd/cse-ctl`, `cmd/tikv-worker`.
- **Toolchain**: `nightly-2026-01-30` with rustfmt, clippy, rust-src, and
  rust-analyzer.
- **Primary commands**: `make build`, `make release`, `make format`, and
  `make clippy`.
- **Dependency lock**: committed `Cargo.lock`; several Git dependencies are
  branch-pinned rather than revision-pinned and require a supply-chain gate.

## Top-Level Layout

| Path | Role |
| --- | --- |
| `cmd/` | CSE server, worker, and control binaries |
| `components/` | Raft, storage, server, worker, query, import, backup, security, and test crates |
| `src/` | Top-level TiKV/CSE runtime, Storage, embedded SQL, and Table Group codec |
| `tests/` | Integration, failpoint, random, and configuration tests |
| `scripts/table-group-m1/` | deployment, benchmark, evidence, and validation harnesses |
| `.github/workflows/` | CI, DCO, coverage, random, unit, integration, and delivery workflows |

## Key Modules and Modification Candidates

### Table Group and transaction foundation

- `components/api_version/src/table_group.rs`: physical fragment key prefixes
  and contiguous Region boundaries.
- `components/rfstore/src/store/table_group.rs`: authority registry, routing,
  admission, recovery, quarantine, and split/merge protection.
- `src/storage/table_group_codec/mod.rs`: catalog/row/index key construction and
  ownership decoding.
- `src/storage/local_txn/mod.rs`: public object-safe transaction capability.
- `src/storage/local_txn/runtime.rs`: local read, lock, journal, commit,
  rollback, apply, and shutdown implementation.
- `src/storage/local_txn/pin.rs`: immutable locality proof.
- `src/storage/local_txn/lease.rs`: timestamp and object-ID lease management.
- `src/storage/local_txn/journal.rs`: bounded mutation and lock obligations.

### SQL surface

- `src/embedded_sql/protocol.rs`: MySQL command adapter and parameter decoding.
- `src/embedded_sql/session.rs`: connection-local statement registry,
  transaction state, catalog binding, and execution dispatch.
- `src/embedded_sql/parser.rs`: sqlparser-based parsing and exact-shape binding.
- `src/embedded_sql/plan.rs`: physical plan enum, preparation, fixed optimizer,
  metadata, and catalog rebinding.
- `src/embedded_sql/executor.rs`: erased transaction adapter and core operators.
- `src/embedded_sql/catalog/`: catalog records, snapshots, DDL transitions, and
  recovery.
- `src/embedded_sql/tpcc/`: TPCC-specific schema, parser, plans, checks, and
  execution.
- `src/embedded_sql/sysbench/`: ten pinned Sysbench workload shapes.

### Import, DDL worker, and recovery surface

- `components/cloud_server/src/service/sst_service.rs`: ImportSST gRPC service.
- `components/sst_importer/`: external file download, validation, staging, and
  local ingest support.
- `components/kvengine/src/engine.rs`: Shard ingest application.
- `components/kvengine/src/prepare.rs`: ChangeSet file materialization.
- `components/cloud_worker/src/schema_manager.rs`: current schema background
  orchestration.
- `components/native_br/src/restore_keyspace.rs`: keyspace restore and schema
  reconstruction.
- `components/replication_worker/`: replicated background data workflows.

### Tests and evidence

- `tests/cloud_engine/local_txn.rs`: local transaction integration tests.
- `tests/cloud_engine/embedded_sql.rs`: MySQL/locality/correctness gate.
- `tests/cloud_engine/rfstore/test_table_group.rs`: Table Group lifecycle tests.
- `tests/cloud_engine_failpoints/cases/test_local_txn.rs`: failure and
  undetermined-result tests.
- `tests/cloud_engine_failpoints/cases/test_table_group.rs`: authority failure
  tests.
- `scripts/table-group-m1/tests/`: harness semantic and evidence validation.

## Design Patterns

### Capability boundary

Embedded SQL receives `Arc<dyn LocalTransactionApi>` rather than Storage,
rfstore, or a TiKV client. This keeps SQL from bypassing locality and lifecycle
checks.

### Immutable authority snapshots

Catalog and execution plans bind to immutable authority generations. Runtime
validation rejects leader, epoch, Shard, range, or generation drift.

### Deterministic replicated metadata

kvengine file mutations are represented as ChangeSets and applied through
Raft. Ingest IDs and DDL operation-token digests provide replay idempotency.

### Fail-closed specialization

The current SQL parser accepts known AST families and rejects unsupported
shapes. Local transactions reject 2PC fallback and remote execution. This is a
sound milestone pattern but cannot be advertised as MySQL/TiDB feature parity.

### Connection-local prepared registry

`Session` owns `HashMap<StatementId, PreparedTemplate>`. Identical SQL prepared
on different connections is parsed and planned independently. There is no
instance plan cache in CSE today.

## Current Branch Delta

- Branch: `codex/table-group-m1`.
- Current commit: `f24ad0d6ba1b042c6d8ea70da406b49f60302dd3`.
- Upstream parent: `d7f0d01acf2f2fb85340ca71278bb30b8d96422d`.
- The branch is based on the current fetched `origin/cloud-engine` and contains
  22 Table Group-side commits relative to it.
