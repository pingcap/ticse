# Table Group M1 Beta Production Execution Plan

## Planning Baseline

- CSE branch: `codex/table-group-m1` at
  `f24ad0d6ba1b042c6d8ea70da406b49f60302dd3`.
- CSE upstream base: `origin/cloud-engine` at
  `d7f0d01acf2f2fb85340ca71278bb30b8d96422d`.
- TiDB compatibility oracle: pin `release-8.5` remote commit
  `9731cf7fc26b39a7a3aefa054b78da867b80909e` in an isolated read-only
  checkout before compatibility implementation begins.
- hbx-web3 source: pin
  `9fafe03124065d870afc4bb8fc5c7ca9577b0148` and record the Linux binary
  SHA-256 in evidence.
- Product topology: one PD, TiProxy, three CSE stores, three replicas, and no
  TiDB. The matched baseline is one PD, TiProxy, three TiDB, three TiKV, and
  three replicas.
- Current AWS credentials are expired. Dataset-dependent execution is blocked,
  but source, harness, schema, instrumentation, and import-profile work can
  proceed independently.

Source pins are immutable inputs to a qualification cycle. Advancing a pin
starts a new compatibility cycle; it must not silently alter existing evidence.

## Detailed Analysis Summary

### Transformation Scope

- **Transformation type**: architectural product migration in a brownfield,
  production-critical distributed database.
- **Primary change**: turn a one-fragment strict-1PC embedded SQL milestone
  into a TiDB-less OLTP product with multi-participant transactions, general
  SQL planning/execution, instance plan cache, online DDL, physical import,
  global sort, and production diagnostics.
- **Preserved fast path**: one local participant continues to use the current
  in-process transaction path with zero CSE-to-CSE execution RPCs.
- **Related repositories**: CSE is the primary implementation repository;
  TiDB is a read-only semantic oracle; TiProxy owns fragment-aware connection
  routing; hbx-web3, go-tpc, and Sysbench are evidence clients.

### Change Impact Assessment

| Area | Impact | Required control |
| --- | --- | --- |
| Client behavior | MySQL/TiDB-compatible SQL, transaction, DDL, and import behavior expands substantially | Differential protocol, value, error, warning, and metadata tests |
| Architecture | CSE becomes both SQL coordinator and storage participant | Capability boundaries, feature flags, versioned protocols, admission limits |
| Data model | Durable transaction, schema, DDL job, import job, checkpoint, and sorted-run records are added | Versioned encodings, Raft application, replay tests, upgrade/downgrade rules |
| API | New internal participant/client APIs, DDL/import job APIs, metrics, and TiProxy routing metadata | Explicit compatibility versions and fail-closed unknown-version behavior |
| Performance | Locality must remain the primary advantage while remote work becomes correct | Zero-RPC local invariant, participant/RPC counters, TPCC/Sysbench non-regression, Web3 10x gate |
| Security | MySQL, status, control, Raft, PD, worker, and object-storage paths become product surfaces | SECURITY-01 through SECURITY-15 are blocking beta gates |
| Operations | Long-lived transactions, DDL, imports, and sort runs need recovery and diagnosis | Bounded status, metrics, logs, traces, profiles, runbooks, and diagnostic bundles |

### Component Relationships

| Component | Change type | Depends on | Downstream consumers | Priority |
| --- | --- | --- | --- | --- |
| Web3 harness and metrics | Major | hbx-web3 contract, embedded SQL metrics, deployment harness | Performance gate, optimizer evidence | Must start first |
| Distributed transaction coordinator | Major | PD/Region metadata, MVCC commands, local transaction capability | SQL executor, DDL, import | Critical path |
| Rust parser/binder/planner/executor | Major | catalog versions, transaction abstraction, TiDB oracle | Plan cache, DDL SQL, IMPORT INTO | After transaction interfaces |
| Instance plan cache | Major | immutable plans, complete cache key, schema/stats generations | All prepared SQL | After planner representation |
| Online DDL job engine | Major | catalog publication, transactions, worker fencing, Raft ChangeSets | Schema evolution, import | After transaction and planner foundations |
| Lightning and IMPORT INTO | Major | schema/key contracts, DDL, worker runtime, sort, ingest | Bulk loading | After durable DDL |
| TiProxy routing | Major in TiProxy repository | PD authority, coordinator identity, backend health | All product traffic | Parallel after routing contract freeze |
| Security and DFX | Cross-cutting | every public and durable surface | Beta qualification | Designed from the first unit |

### Risk Assessment

- **Risk level**: Critical.
- **Rollback complexity**: Difficult after durable metadata publication.
- **Testing complexity**: Complex; model, differential, failpoint, chaos,
  mixed-version, long-duration, and performance evidence are all required.
- **Primary failure modes**: acknowledged partial commit, stale schema or plan,
  double DDL publication, duplicate or skipped import data, incorrect ordered
  query results, secret/customer-data disclosure, and silent local-to-remote
  performance regression.

## Workflow Visualization

```mermaid
flowchart TD
    Start["Beta production objective"] --> WD["Workspace detection: completed"]
    WD --> RE["Reverse engineering: completed"]
    RE --> RA["Requirements analysis: completed"]
    RA --> WP["Workflow planning: completed"]
    WP --> AD["Application design: execute"]
    AD --> UG["Units generation: execute"]
    UG --> W3["Web3 profile and instrumentation"]
    W3 --> TXN["Distributed transactions"]
    TXN --> SQL["Parser, planner, optimizer, executor"]
    SQL --> PC["Instance plan cache"]
    PC --> DDL["Online DDL and Rust workers"]
    DDL --> IMP["Lightning, IMPORT INTO, global sort"]
    IMP --> QUAL["Security, HA, upgrade, soak qualification"]
    QUAL --> End["Beta release gate"]

    style WD fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style RE fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style RA fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style WP fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style AD fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style UG fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style W3 fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style TXN fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style SQL fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style PC fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style DDL fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style IMP fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style QUAL fill:#FFA726,stroke:#E65100,stroke-width:3px,color:#000
    style Start fill:#CE93D8,stroke:#6A1B9A,stroke-width:3px,color:#000
    style End fill:#CE93D8,stroke:#6A1B9A,stroke-width:3px,color:#000
    linkStyle default stroke:#333,stroke-width:2px
```

Text alternative: completed inception discovery and requirements lead to
application design and feature-unit generation. Construction starts with the
Web3 measuring instrument, then follows the critical dependency chain of
distributed transactions, general SQL, plan cache, online DDL, and physical
import/global sort. Security, HA, upgrade, and soak evidence gate beta release.

## Phases to Execute

### Inception

- [x] Workspace Detection - completed.
- [x] Reverse Engineering - completed because this is a brownfield architecture
  migration.
- [x] Requirements Analysis - completed at comprehensive depth.
- [x] User Stories - skipped. The objective is a technical compatibility and
  systems migration with explicit product roles and release gates already
  captured as requirements; separate persona stories would not change unit
  boundaries.
- [x] Workflow Planning - completed by this plan.
- [ ] Application Design - execute because new coordinator, planner, cache,
  job-engine, worker, import, and diagnostic boundaries must be specified.
- [ ] Units Generation - execute because the work crosses packages,
  repositories, durable schemas, protocols, and independent commits.

### Construction

- [ ] Functional Design - execute per unit for state machines, compatibility
  semantics, APIs, and failure handling.
- [ ] NFR Requirements - execute per unit for correctness, performance,
  security, availability, and resource bounds.
- [ ] NFR Design - execute per unit because NFRs affect protocol and persistent
  data design rather than only deployment settings.
- [ ] Infrastructure Design - execute for matched benchmarks, TLS/IAM/network
  controls, object-storage sort/import, observability, upgrade, and rollback.
- [ ] Code Planning - execute for every unit.
- [ ] Code Generation - execute for every unit.
- [ ] Build and Test - execute with targeted tests and serial Cargo commands.

### Operations

- [ ] Beta qualification - execute despite the AI-DLC operations placeholder:
  deployment, dashboards, alerts, runbooks, backup/restore, mixed-version,
  canary, rollback, chaos, and soak are explicit goal requirements.

The standing instruction to proceed autonomously satisfies repeated workflow
approval gates. It does not waive correctness, security, evidence, review, or
release gates.

## Work Streams and Exit Evidence

### WS0: Frozen Contracts and Web3 Measuring Instrument

Deliverables:

1. Pin TiDB and hbx-web3 commits, source/binary hashes, exact query text,
   parameters, seed, projection, limit, concurrency, warmup, duration, and
   timeout.
2. Add a CSE-compatible Web3 schema and deterministic import profile without
   changing hbx-web3 SQL or result semantics.
3. Add bounded candidate counters for index entries, local row lookups, cache
   hit/miss, returned rows, remote fallback, participant count, and RPC count.
4. Add matched topology, manifest, health, correctness, profile, and summary
   validators.
5. Restore and verify exactly 303 objects and 21,250,837,292 bytes after
   credentials are refreshed.

Exit evidence: harness tests, immutable dataset manifest, exact ordered-row
comparison, CPU/RSS profiles, fanout counters, and Q1/Q2/flex result summaries.
Q1 and Q2 each require at least 10x baseline QPS with no P99 regression.

### WS1: Distributed Transaction Foundation

Deliverables:

1. Versioned transaction and participant records plus a coordinator state
   machine that composes one local participant with zero or more remote
   participants.
2. Rust Region/leader cache, TiKV request client, bounded backoff, lock
   resolver, deadline/cancellation propagation, and idempotent request IDs.
3. Explicit strict-1PC, async-commit, and 2PC selection with primary/secondary
   prewrite and commit, rollback, heartbeat, pessimistic locks, savepoints,
   deadlock behavior, GC interaction, and undetermined-result recovery.
4. A generalized transaction capability for SQL while retaining the current
   local capability as the one-participant implementation.

Exit evidence: state-machine/model tests, TiDB differential tests, targeted
integration tests, failpoints for every persistent transition, three-store
network/leader/process chaos, and proof that the local path adds zero remote
execution RPCs.

### WS2: General SQL and Instance Plan Cache

Deliverables:

1. Rust AST and binder for core OLTP SQL independent of workload text.
2. Logical and physical plans with statistics, partition pruning, ordering,
   limit/top-N, local/global indexes, memory cost, locality, and RPC fanout.
3. Bounded executors for point/batch get, scan, local index lookup, join,
   aggregate, sort/top-N, insert/replace, update, and delete.
4. An immutable process-wide plan cache keyed by all schema, session,
   privilege, parameter-type, statistics, and locality dependencies.

Exit evidence: text/binary prepared protocol differential tests, SQL result and
error equivalence, cache concurrency/eviction/invalidation/isolation tests,
Web3 local index-lookup selection, and no TPCC/Sysbench regression beyond 5%.

### WS3: Online DDL and Rust Workers

Deliverables:

1. Versioned durable job, subtask, checkpoint, history, schema-state, and
   operation-token records.
2. Fenced owner election and replay-safe scheduler/worker state machines.
3. Core database/table/index/column/partition operations with TiDB-compatible
   schema publication, pause/resume, cancel/rollback, cleanup, and history.
4. Bounded reorg/backfill/sort/ingest workers using idempotent Raft-applied
   ChangeSets and preserving Table Group fragment ownership.

Exit evidence: TiDB schema-state differential tests, failpoint coverage for
owner and worker transitions, concurrent old/new transaction tests,
unique-index validation, restart/restore, and mixed-version qualification.

### WS4: Lightning, IMPORT INTO, Global Sort, and DFX

Deliverables:

1. TiDB-compatible table metadata, row/index encoding, sorted-run format,
   range plan, file metadata, checksum, conflict, and auto-ID contracts.
2. Standalone Lightning and SQL `IMPORT INTO` job submission, status, wait,
   cancel, resume, cleanup, and history.
3. Bounded local and encrypted object-storage global sort, range merge, and
   idempotent Raft ingest.
4. Tenant-authorized, bounded status, metrics, logs, traces/profiles, error
   taxonomy, ETA, and diagnostic evidence for transactions, DDL, and import.

Exit evidence: local/global-sort equivalence, crash/retry/resume, duplicate and
conflict modes, checksum, cleanup, object-store fault injection, Lightning
compatibility, IMPORT INTO protocol tests, and bounded/redacted DFX tests.

### WS5: Beta Production Qualification

Deliverables and gates:

1. TLS 1.2+, authentication, tenant/keyspace authorization, least-privilege
   IAM, private networking, encryption at rest, secret rotation, and audit.
2. Structured centralized logs, bounded metrics, dashboards, alerts,
   append-only 90-day security logs, diagnostic bundles, and runbooks.
3. Three-store one-failure HA, RPO 0, backup/restore, rolling mixed-version
   upgrade, canary, tested rollback before irreversible metadata, and documented
   downgrade boundaries.
4. Dependency vulnerability scan, immutable dependency review, SBOM, signed
   binaries, and source/binary/config/evidence hashes.
5. Long-duration TPCC, Sysbench, Web3, DDL, and import soak with resource and
   queue bounds.

Exit evidence: every requirement and SECURITY-01 through SECURITY-15 has an
authoritative passing artifact; no beta blocker remains open.

## Feature Commit Sequence

Every migrated feature is delivered in its own signed-off commit. A commit may
add a disabled versioned foundation and tests, but it must not mix unrelated
features or claim a later gate.

1. `bench: freeze web3 profile and evidence contract`
2. `metrics: add web3 locality and fanout evidence`
3. `txn: add versioned participant protocol`
4. `txn: add region cache and remote participant client`
5. `txn: add multi-participant coordinator and 2pc`
6. `txn: add async commit and protocol selection`
7. `txn: add lock resolution and undetermined recovery`
8. `sql: add general ast and semantic binder`
9. `sql: add logical and physical optimizer`
10. `sql: add bounded general executors`
11. `sql: add local index lookup physical operator`
12. `plan-cache: add bounded instance cache`
13. `ddl: add versioned job store and owner fencing`
14. `ddl: add schema publication and metadata jobs`
15. `ddl: add resumable rust reorg workers`
16. `import: add lightning encoding and ingest contracts`
17. `import: add local and global sort`
18. `import: add import-into and lightning job lifecycle`
19. `dfx: add bounded diagnostic job surfaces`
20. `security: enforce product transport and access controls`
21. `ops: add upgrade recovery and beta qualification gates`

Documentation and evidence updates may accompany the feature they describe.
Cross-repository TiProxy changes use their own signed-off commits and pin the
compatible CSE protocol version.

## Package Update Strategy

- **Approach**: sequential on the critical data/metadata path, with benchmark,
  TiProxy, security, and evidence tooling parallel where contracts are frozen.
- **Must update first**: transaction wire/data models, catalog/schema versions,
  immutable plan representation, DDL/import record versions.
- **Coordination points**: PD authority records, TiProxy routing schema, MySQL
  protocol behavior, Raft commands, kvengine ChangeSets, backup/restore, and
  object-storage manifests.
- **Testing checkpoints**: after every feature commit; after each work stream;
  before enabling a feature by default; before any durable-version transition.
- **Rollback**: disable feature flags and roll back binaries only while all
  durable versions remain readable by the previous version. After an
  irreversible transition, restore from the mandatory pre-upgrade backup or
  follow the documented forward-recovery procedure.

Cargo commands run serially. Rust/Cargo changes require targeted tests,
`make format`, and warning-free `make clippy`; failpoint tests live only under
`tests/cloud_engine_failpoints/`.

## Indicative Timeline

This scope is a product rewrite rather than one optimization. Calendar ranges
are planning estimates, not evidence of completion:

| Critical-path stage | Indicative sequential duration |
| --- | ---: |
| Web3 instrument/schema/import profile | 1-2 weeks plus credential availability |
| Distributed transaction foundation | 4-7 weeks |
| General SQL and instance plan cache | 5-9 weeks |
| Online DDL and Rust workers | 4-7 weeks |
| Lightning, IMPORT INTO, global sort, DFX | 5-8 weeks |
| Security, HA, upgrade, and soak qualification | 3-6 weeks |

The sequential critical path is approximately 22-39 engineering weeks. Frozen
interfaces allow some benchmark, TiProxy, DFX, and security work to overlap,
but correctness and durable-format gates cannot be compressed by parallel
implementation alone.

## Success Criteria

The goal is complete only when all requirements in `requirements.md` have
authoritative evidence. In particular:

1. Q1 and Q2 each demonstrate at least 10x matched Web3 QPS, no P99 regression,
   exact ordered results, and healthy three-replica topologies.
2. Cross-table, cross-Table-Group, cross-fragment, and cross-store transactions
   are atomic and recoverable under the specified failures while local 1PC
   retains zero remote execution RPCs.
3. Core OLTP SQL and the instance plan cache pass TiDB differential and tenant,
   schema, parameter, invalidation, and concurrency tests.
4. Online DDL and physical import pass replay, recovery, cancellation,
   rollback, conflict, checksum, mixed-version, and cleanup tests.
5. Existing matched TPCC and Sysbench profiles regress by no more than 5%.
6. Every beta production, security, HA, backup/restore, upgrade/rollback,
   observability, and operational gate passes with no open blocker.
