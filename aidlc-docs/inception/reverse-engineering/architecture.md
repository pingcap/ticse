# System Architecture

## System Overview

The repository remains a TiKV-derived Rust workspace. Table Group M1 adds a
MySQL listener, catalog, fixed SQL planner/executors, fragment-aware key codec,
durable Table Group authority, and a local transaction capability to the CSE
server. The candidate data path does not start TiDB, but it still depends on PD
for placement authority, timestamps, and object-ID leases, and on Raft for
replication and apply.

The current design is intentionally fail-closed. A statement cannot silently
route to a remote fragment, create a second storage client, or fall back from
strict 1PC to 2PC. These constraints made the TPCC/Sysbench milestone
measurable, but they are also the main boundary that the distributed
transaction feature must extend.

## Architecture Diagram

```mermaid
flowchart TB
    Client["MySQL client: hbx-web3, go-tpc, Sysbench"]
    Proxy["TiProxy routing and connection balancing"]
    Mysql["opensrv-mysql protocol adapter"]
    Session["embedded_sql session and prepared registry"]
    Planner["sqlparser, binder, fixed optimizer and plan"]
    Catalog["immutable catalog snapshot"]
    LocalTxn["LocalTransactionHandle"]
    Registry["TableGroupRegistry"]
    Storage["TiKV Storage scheduler"]
    Rfstore["rfstore Raft state machine"]
    Kvengine["kvengine Shard and caches"]
    Dfs["S3 or builtin DFS"]
    Pd["PD placement, TSO and leases"]
    Worker["cloud_worker, native_br and replication_worker"]

    Client --> Proxy
    Proxy --> Mysql
    Mysql --> Session
    Session --> Planner
    Planner --> Catalog
    Session --> LocalTxn
    LocalTxn --> Registry
    LocalTxn --> Storage
    Storage --> Rfstore
    Rfstore --> Kvengine
    Kvengine --> Dfs
    Pd --> Proxy
    Pd --> Registry
    Pd --> LocalTxn
    Worker --> Kvengine
    Worker --> Dfs
```

Text alternative: MySQL traffic passes through TiProxy and the embedded SQL
session. Planning uses an immutable catalog snapshot. Execution receives only
an erased local transaction capability, which validates the Table Group
registry before using Storage, rfstore, kvengine, and DFS. PD and worker
services are control and background-work dependencies.

## Component Descriptions

### `src/embedded_sql`

- **Purpose**: MySQL protocol, authentication, session state, catalog, parsing,
  planning, execution, metrics, and workload-specific SQL implementations.
- **Dependencies**: `opensrv-mysql`, `sqlparser`, `LocalTransactionHandle`,
  fragment membership adapter.
- **Constraint**: The general planner is not TiDB-compatible. TPCC and Sysbench
  are explicit exact-shape implementations.

### `src/storage/local_txn`

- **Purpose**: Object-safe transaction API pinned to one local Region.
- **Responsibilities**: lease-backed timestamps, capacity admission, immutable
  pin validation, pessimistic lock handling, mutation journal, apply-complete
  commit, bounded shutdown, and redacted evidence.
- **Constraint**: One fragment and one participant only.

### `components/rfstore/src/store/table_group.rs`

- **Purpose**: In-memory projection of durable Table Group authority.
- **Responsibilities**: route snapshots, lifecycle phases, split/merge guards,
  leader-transfer exclusion, capacity evidence, recovery publication, and
  quarantine.

### `src/storage/table_group_codec`

- **Purpose**: Sole constructor and ownership decoder for catalog, row, and
  secondary-index keys.
- **Invariant**: Fragment identity precedes key family, table, partition, and
  index identity, keeping all physical objects for one fragment contiguous.

### `components/kvengine`

- **Purpose**: Deterministic Shard state machine and LSM/file lifecycle.
- **Responsibilities**: reads, writes, flush, compaction, caches, derived data,
  restore, and `IngestFiles` ChangeSets.
- **Invariant**: Metadata changes are replicated through Raft; background work
  cannot mutate replica state unilaterally.

### Worker and Import Components

- `components/cloud_worker`: schema and background worker orchestration.
- `components/native_br`: backup/restore and truncate-ts reconstruction.
- `components/replication_worker`: replication workflows.
- `components/sst_importer` and cloud server `sst_service`: upload, download,
  validation, ingest, multi-ingest, and import-mode operations.

## Data Flows

### Local prepared query

1. MySQL `COM_STMT_PREPARE` parses, binds, optimizes, and stores a
   `PreparedTemplate` in the connection's `HashMap`.
2. `COM_STMT_EXECUTE` decodes bounded parameters and selects a routing value.
3. The session starts a transaction from `LocalTransactionHandle`.
4. The runtime pins the exact Region, epoch, leader store, Shard, ranges, and
   Table Group authority generation.
5. Reads and mutations use the in-process Storage path.
6. Commit is accepted only after apply and only when strict one-participant 1PC
   is proven.

### Table Group authority update

1. `cse-ctl` creates or updates an authority record through PD.
2. rfstore observes the record and installs a PREPARED transition.
3. The catalog transition writes idempotent catalog state on fragment zero.
4. Raft apply persists the durable Region mirror.
5. The registry publishes READY only when Region, Shard, ranges, versions, and
   fragment bindings agree.

### Existing physical import primitive

1. ImportSST receives or downloads files and validates metadata and range.
2. An ingest request is proposed through the Raft command path.
3. kvengine prepares referenced files and applies an idempotent
   `IngestFiles` ChangeSet.
4. Replica metadata advances deterministically.

This primitive is necessary but insufficient for Lightning or `IMPORT INTO`:
those products also require schema planning, encoding, range splitting, sort,
checkpoint/retry, conflict handling, checksum, progress, cleanup, security,
and version compatibility.

## Integration Points

| Integration | Current role | Production concern |
| --- | --- | --- |
| MySQL listener | Client protocol and authentication | No TLS configuration in embedded SQL; single native-password policy |
| TiProxy | Direct routing to CSE stores | Needs authoritative fragment routing and failure-aware transaction stickiness |
| PD | placement, keyspace, Table Group authority, timestamps, IDs | Availability, TLS, auth, lease exhaustion, and metadata compatibility |
| Raft transport | replication and apply | leader changes, network partitions, undetermined results, recovery |
| DFS/S3 | durable files and external sort/import | encryption, private access, integrity, retry, cleanup, and cost controls |
| Status server | health, metrics, debug, profiling | Sensitive endpoints need enforced TLS/auth and audit logging |

## Deployment Model

The retained benchmark topology uses one PD, three CSE stores, TiProxy, three
replicas, private security-group self-ingress, and no TiDB process. Benchmark
hosts are four `i4i.2xlarge` EC2 instances. This is a test topology, not yet a
supported production deployment or upgrade topology.
