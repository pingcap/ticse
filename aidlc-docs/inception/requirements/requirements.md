# Table Group M1 Beta Production Requirements

## Intent Analysis

- **User request**: turn `codex/table-group-m1` into a beta production-ready
  TiDB-less OLTP product, prove an order-of-magnitude Web3 secondary-index
  advantage, and migrate distributed transactions, SQL planning/execution,
  instance plan cache, online DDL, Lightning, `IMPORT INTO`, DFX, and global
  sort from TiDB semantics into CSE/Rust.
- **Request type**: architectural migration, new product capability, and
  performance enhancement.
- **Scope**: cross-system and cross-repository.
- **Complexity**: critical; correctness, durability, compatibility, security,
  performance, and operational failure can all cause customer impact or data
  loss.
- **Reference branch**: `codex/table-group-m1` based on current fetched
  `origin/cloud-engine`.
- **Compatibility oracle**: an exact TiDB `release-8.5` commit to be pinned.

## Interpretation and Defaults

The standing instruction permits autonomous execution without repeated
approval. Material defaults are recorded in
`requirement-verification-questions.md` and can be overridden. In particular:

- "order of magnitude" means at least 10x QPS for each primary Web3 query;
- Web3 uses matched three-store, three-replica TiProxy topologies;
- DFX means diagnosability and operability unless corrected;
- security requirements are blocking, not optional.

## Functional Requirements

### Web3 benchmark and locality proof

- **FR-WEB3-001**: Restore the exact S3 dataset from bucket
  `pr20031-web3-copy-154343023214-20260802`, prefix
  `lake_export/web3_test_01/`, and verify an immutable manifest of 303 objects
  totaling 21,250,837,292 bytes before import.
- **FR-WEB3-002**: Pin the hbx-web3 source commit, Linux binary SHA-256, embedded
  wallet/token pools, seed, query SQL, projection `all`, platform ID, limit
  100, concurrency 16, warmup, duration, timeout, and connection settings.
- **FR-WEB3-003**: Use one PD, TiProxy, three TiDB, three TiKV, and three replicas
  for baseline; use one PD, TiProxy, three CSE, three replicas, and no TiDB for
  candidate.
- **FR-WEB3-004**: Create logically identical MySQL schemas, rows, local
  secondary indexes, statistics, and placement on both topologies. Databend
  cluster-key DDL is not a compatible substitute.
- **FR-WEB3-005**: Execute Q1 and Q2 as separate authoritative random-parameter
  runs. Flex is an additional required compatibility and performance run.
- **FR-WEB3-006**: Compare full ordered result rows for the same deterministic
  parameter stream and fail on any row, order, type, NULL, collation, or error
  mismatch.
- **FR-WEB3-007**: Capture QPS, P50/P90/P95/P99/max, rows, errors, retries,
  reconnects, CPU profiles, RSS, store health, Region/peer state, and process
  identities.
- **FR-WEB3-008**: Capture baseline index-scan and table-row lookup Region/RPC
  fanout. Capture candidate index entries, local row lookups, cache hit/miss,
  and remote-execution fallback. The candidate must record zero remote row
  lookup execution for the local fragment profile.
- **FR-WEB3-009**: Pass only when candidate QPS is at least 10x baseline for
  each primary query at matched concurrency, candidate P99 does not regress,
  ordered correctness is exact, and no topology/resource/health gate fails.
- **FR-WEB3-010**: Retain raw append-only evidence outside application data
  directories and check in a machine-readable redacted summary with source,
  binary, config, dataset, and evidence hashes.

### Distributed transactions

- **FR-TXN-001**: Atomically commit or abort transactions spanning arbitrary
  tables, Table Groups, partitions/fragments, Regions, and leader stores.
- **FR-TXN-002**: Preserve the current in-process one-participant strict 1PC
  path without adding RPCs when all keys are local.
- **FR-TXN-003**: Support optimistic and pessimistic transactions and TiDB 8.5
  REPEATABLE READ and READ COMMITTED behavior.
- **FR-TXN-004**: Select 1PC, async commit, or 2PC explicitly from proven
  participant and timestamp conditions; never call a fallback local success.
- **FR-TXN-005**: Implement primary/secondary prewrite and commit, lock TTL and
  heartbeat, pessimistic lock, deadlock detection, lock resolution, rollback,
  savepoints, duplicate-key/assertion behavior, and GC interaction.
- **FR-TXN-006**: Use a Rust Region/leader cache and bounded retry/backoff for
  remote participants. Preserve deadlines, cancellation, resource groups,
  request source, keyspace, and tracing context.
- **FR-TXN-007**: Return TiDB-compatible retryable, non-retryable, deadlock,
  write-conflict, lock-timeout, duplicate, and undetermined errors without
  leaking keys or values.
- **FR-TXN-008**: Recover safely from client disconnect, coordinator crash,
  participant crash, leader transfer, Region epoch change, network partition,
  PD outage, callback loss, and duplicate request replay.
- **FR-TXN-009**: Provide transaction-level metrics and diagnostic evidence
  without unbounded labels or customer data.

### Parser, planner, optimizer, executor, and plan cache

- **FR-SQL-001**: Support MySQL text and binary prepared protocols with
  TiDB-compatible parameter/result metadata, statement lifecycle, error codes,
  session state, SQL mode, charset, collation, and schema qualification.
- **FR-SQL-002**: Provide a Rust parser/AST and semantic binder for the core
  OLTP surface: SELECT with joins, filters, expressions, aggregates, ordering,
  and limits; INSERT/REPLACE, UPDATE, DELETE, and transaction statements.
- **FR-SQL-003**: Provide logical and physical plan representations that are
  independent of TPCC, Sysbench, and Web3 exact SQL text.
- **FR-SQL-004**: Optimize access paths using schema, local/global index facts,
  partition pruning, statistics, ordering, limit/top-N, cost, memory, locality,
  and RPC fanout.
- **FR-SQL-005**: Represent the Table Group local index-lookup operator as a
  physical alternative that scans the local index and fetches up to 100 local
  rows through process caches without storage RPC fanout.
- **FR-SQL-006**: Execute scans, point/batch gets, index lookup, joins,
  aggregates, sort/top-N, insert, update, and delete with cancellation,
  bounded memory, spill where required, and resource accounting.
- **FR-SQL-007**: Fail unsupported SQL explicitly and compatibly. It must not be
  rewritten into a different client operation or silently routed to TiDB.
- **FR-PC-001**: Add a bounded process-wide instance plan cache while retaining
  connection statement IDs and lifecycle.
- **FR-PC-002**: Cache keys must cover normalized SQL, keyspace/database,
  catalog/schema version, SQL mode, charset/collation, parameter types,
  privilege/tenant context, optimizer settings, statistics generation, and
  physical capability/locality class.
- **FR-PC-003**: Cached plans must be immutable or safely cloned/rebound.
  Runtime parameter values and transaction state must never be shared.
- **FR-PC-004**: Enforce soft/hard memory limits, concurrent get/put, bounded
  eviction, hit/miss/reject/evict metrics, and schema/stats/privilege invalidation.
- **FR-PC-005**: Prove plan-cache on/off result and error equivalence and prevent
  cross-tenant, cross-schema, or stale-plan reuse.

### Online DDL and Rust workers

- **FR-DDL-001**: Store durable versioned DDL job, subtask, checkpoint, history,
  and operation-token records with idempotent replay.
- **FR-DDL-002**: Elect and fence one DDL owner, recover jobs after owner/store
  failure, and prevent two owners from publishing the same schema transition.
- **FR-DDL-003**: Support core database/table/index/column/partition operations
  listed in the selected beta scope.
- **FR-DDL-004**: Publish schema states and versions in TiDB-compatible order so
  concurrent old/new transactions and plan-cache invalidation remain correct.
- **FR-DDL-005**: Run scan/backfill/sort/ingest reorganization in Rust workers
  with bounded ranges, checkpoints, retries, throttling, pause/resume,
  cancellation, rollback, cleanup, and progress.
- **FR-DDL-006**: Keep table rows and local index data in the owning fragment
  and prevent DDL from violating the unsplittable Table Group contract.
- **FR-DDL-007**: Integrate add-index output through idempotent Raft-applied
  ChangeSets and verify unique-index conflicts before publication.
- **FR-DDL-008**: Support restart, backup/restore, mixed-version upgrade, and
  downgrade boundaries for every durable job/schema version.

### Lightning, `IMPORT INTO`, global sort, and DFX

- **FR-IMP-001**: Accept TiDB/Lightning-compatible table metadata, row/index key
  encoding, file metadata, checksums, and conflict semantics for the pinned
  compatibility version.
- **FR-IMP-002**: Support local sort and external/global sort with versioned
  sorted-run and plan metadata on encrypted object storage.
- **FR-IMP-003**: Plan source files/chunks, encode rows/indexes, partition by
  target fragment/range, merge sorted runs, split ranges, and ingest files
  idempotently through Raft.
- **FR-IMP-004**: Support standalone Lightning physical import and `IMPORT
  INTO` SQL job submission, status, wait, cancel, resume, and history.
- **FR-IMP-005**: Persist checkpoints before acknowledging progress and resume
  without duplicate rows, skipped rows, or orphaned durable files.
- **FR-IMP-006**: Implement duplicate/conflict modes, row and KV checksums,
  auto-ID allocation, schema-version validation, and final consistency checks.
- **FR-IMP-007**: Bound disk, memory, CPU, network, and object-store concurrency;
  clean temporary local/object data after success, cancel, timeout, or failure.
- **FR-DFX-001**: Expose stable job/subtask status, progress, throughput, ETA,
  retry/error taxonomy, structured redacted logs, metrics, traces/profiles,
  and downloadable diagnostic evidence for transactions, DDL, and import.
- **FR-DFX-002**: All DFX cardinality, payload size, retention, and access must
  be bounded and tenant-authorized.

### TiProxy routing

- **FR-PROXY-001**: TiProxy must consume authoritative keyspace/Table
  Group/fragment/Region/store routing and backend health from PD.
- **FR-PROXY-002**: The first routable SQL or explicit routing value chooses a
  leader CSE; an active transaction remains sticky to its coordinator.
- **FR-PROXY-003**: Leader or coordinator failure must produce a safe retry or
  undetermined result. TiProxy must not replay a mutating statement without a
  transaction/request idempotency contract.
- **FR-PROXY-004**: Access logs, TLS, authentication forwarding, connection
  draining, and routing metrics are required.

## Non-Functional Requirements

### Correctness and durability

- **NFR-COR-001**: No acknowledged committed transaction may be partially
  visible; RPO is zero for committed transactions with three replicas.
- **NFR-COR-002**: Differential tests against pinned TiDB must cover values,
  ordering, types, warnings, errors, schema visibility, and protocol metadata.
- **NFR-COR-003**: Failpoint and chaos tests must cover every persistent state
  transition and replay boundary.

### Performance and resources

- **NFR-PERF-001**: Web3 must pass FR-WEB3-009.
- **NFR-PERF-002**: Existing matched TPCC/Sysbench results must not regress by
  more than 5% at their pinned profiles unless an approved correctness fix
  documents the tradeoff.
- **NFR-PERF-003**: Local transactions must retain zero CSE-to-CSE execution
  RPCs; distributed work must report participant and RPC counts.
- **NFR-PERF-004**: CPU, memory, file descriptors, queues, scans, mutations,
  plan cache, DDL, import, and diagnostics must have explicit admission bounds.

### Availability and recovery

- **NFR-HA-001**: Tolerate one store failure in a three-replica cluster without
  data loss and automatically restore service after leader election.
- **NFR-HA-002**: Define and test bounded recovery targets for online traffic,
  DDL jobs, imports, and Table Group authority.
- **NFR-HA-003**: Backup/restore must preserve catalog, Table Group bindings,
  schemas, DDL/import job state as appropriate, data, indexes, checksums, and
  encryption metadata.

### Security

- **NFR-SEC-001**: Enforce SECURITY-01 through SECURITY-15 from the enabled
  baseline extension. Any non-compliance blocks beta release.
- **NFR-SEC-002**: Require TLS 1.2+ and authenticated identities on MySQL,
  TiProxy, PD, status/admin, Raft, worker, and object-storage paths.
- **NFR-SEC-003**: Enforce tenant/keyspace authorization, least-privilege IAM,
  private networking, managed at-rest encryption, secret rotation, redaction,
  audit logs, rate limits, vulnerability scanning, SBOM, and signed artifacts.

### Observability and operations

- **NFR-OPS-001**: Metrics have stable bounded labels and dashboards/alerts for
  transaction, plan cache, DDL, import, routing, storage, security, and health.
- **NFR-OPS-002**: Logs include timestamp, level, component, request/trace/job
  correlation, and generic customer-safe errors; no secrets, SQL values, keys,
  or PII are emitted outside configured redaction policy.
- **NFR-OPS-003**: Security and audit logs are append-only/tamper-evident with
  at least 90-day retention and cannot be deleted by the application role.

### Compatibility, upgrade, and rollback

- **NFR-COMP-001**: Pin exact CSE, TiDB, TiProxy, client, schema, metadata, and
  protocol versions in every compatibility run.
- **NFR-COMP-002**: Version all new durable records and wire messages and define
  unknown-version fail-closed behavior.
- **NFR-COMP-003**: Test rolling mixed-version upgrade, restart, canary,
  rollback before irreversible metadata, backup-before-upgrade, and documented
  downgrade boundaries.

## Release Gates

Beta release requires all of the following evidence:

1. Web3 order-of-magnitude performance and exact correctness.
2. Distributed transaction model-check/failpoint/chaos and TiDB differential
   compatibility.
3. Core SQL and prepared/instance-cache differential suite.
4. Online DDL owner/reorg/recovery/rollback/mixed-version suite.
5. Lightning and `IMPORT INTO` local/global-sort resume/conflict/checksum suite.
6. Security baseline with no open blocking finding.
7. Three-store HA, backup/restore, upgrade/rollback, and long-duration soak.
8. Production dashboards, alerts, runbooks, capacity limits, and diagnostic
   bundle.

## Traceability

| Objective | Requirements |
| --- | --- |
| Web3 locality and order-of-magnitude gain | FR-WEB3-001 through FR-WEB3-010, NFR-PERF-001 |
| Cross-table/cross-Table-Group transactions | FR-TXN-001 through FR-TXN-009, NFR-COR-001 through NFR-COR-003 |
| Parser/planner/optimizer/executor | FR-SQL-001 through FR-SQL-007 |
| Instance plan cache | FR-PC-001 through FR-PC-005 |
| Online DDL Rust worker | FR-DDL-001 through FR-DDL-008 |
| Lightning/IMPORT INTO/global sort | FR-IMP-001 through FR-IMP-007 |
| DFX | FR-DFX-001, FR-DFX-002, NFR-OPS-001 through NFR-OPS-003 |
| Beta production readiness | all NFR and release gates |
