# Component Inventory

## Inventory Summary

- **Cargo workspace packages**: 94.
- **Rust source files**: 1,395.
- **Primary binaries**: 3.
- **GitHub workflows**: 8.
- **Maintainer guides**: 10.
- **Related repositories in scope**: TiDB, TiProxy, go-tpc, and hbx-web3.

## Application Components

| Component | Purpose |
| --- | --- |
| `cmd/tikv-server` | CSE online storage and embedded SQL process |
| `cmd/tikv-worker` | Heavy background worker process |
| `cmd/cse-ctl` | Table Group and CSE operational control |
| `components/cloud_server` | server lifecycle, gRPC, status service, transport, and service wiring |
| `components/cloud_worker` | background compaction/schema/load worker orchestration |
| `components/rfstore` | CSE Raft state machine and Table Group authority integration |
| `components/kvengine` | Shard LSM, caches, files, compaction, derived data, and ingest |
| `src/embedded_sql` | MySQL, catalog, plans, execution, TPCC, and Sysbench |
| `src/storage/local_txn` | local transaction capability and runtime |

## Shared Components

| Component | Purpose |
| --- | --- |
| `components/api_version` | API-v2 and Table Group keyspace layout |
| `components/pd_client` | PD control-plane and lease client |
| `components/opensrv_mysql` | MySQL server protocol implementation |
| `components/sst_importer` | external SST receive/download/validate/stage |
| `components/native_br` | native backup and restore |
| `components/replication_worker` | replicated data workflows |
| `components/resource_control` | request and CPU resource control |
| `components/security` | certificate, encryption, and security helpers |
| `components/tidb_query_*` | TiDB-compatible datum, expression, aggregation, and executor primitives |

## Test Components

| Component | Purpose |
| --- | --- |
| `components/test_cloud_server` | in-process CSE server harness |
| `components/test_rfstore` | rfstore test harness |
| `components/test_storage` | Storage/MVCC test support |
| `tests/cloud_engine` | cloud-engine integration tests |
| `tests/cloud_engine_failpoints` | global failpoint integration tests |
| `tests/random` | randomized behavior tests |
| `scripts/table-group-m1/tests` | benchmark profile, command, and evidence validators |

Observed test annotations are 4,419 under `components`, `src`, and `cmd`, plus
594 under `tests`; these are counts, not a coverage percentage.

## Infrastructure and Deployment Assets

- `scripts/table-group-m1/`: four-host deployment and benchmark automation.
- `scripts/docker-compose/docker-compose.yml`: local composition support.
- No Terraform, CDK, or CloudFormation production stack was found in the
  scanned repository. Production infrastructure ownership is therefore an
  external dependency and a readiness gap.

## Related Repository Roles

| Repository | Role in the objective |
| --- | --- |
| TiDB `release-8.5` | semantic and feature reference for transaction, SQL, DDL, import, and diagnostics |
| TiProxy fork | application-to-CSE routing and connection stickiness |
| go-tpc fork | TPCC correctness/performance client |
| hbx-web3 | deterministic Web3 secondary-index query benchmark and row comparator |
