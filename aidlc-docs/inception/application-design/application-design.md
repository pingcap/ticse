# Table Group M1 Application Design

## Purpose

This design defines the high-level product boundaries for evolving Table Group
M1 from a fixed-workload, one-fragment milestone into a beta production-ready
TiDB-less OLTP system. Detailed algorithms, persistent schemas, protocol fields,
and test cases are defined later in each construction unit.

Supporting artifacts:

- `components.md`: ownership and responsibilities.
- `component-methods.md`: design-level interfaces and outcome semantics.
- `services.md`: normal, failure, recovery, shutdown, and upgrade orchestration.
- `component-dependency.md`: dependency/data-flow diagrams, package map, and
  forbidden dependencies.

## Architectural Decisions

### One SQL-facing transaction capability

The SQL executor receives a generalized transaction handle. A transaction can
contain one local participant and any number of remote Region participants.
The existing `LocalTransactionApi` remains the implementation for a proven
single local participant; it is not widened until it loses its fail-closed
meaning.

This preserves two invariants simultaneously:

1. local Table Group transactions keep in-process reads/writes and zero remote
   execution RPCs;
2. keys that cross fragment, Region, table, partition, or Table Group
   boundaries are coordinated atomically rather than rejected or partially
   committed.

### Region transactions, not distributed SQL fallback

The coordinator sends MVCC transaction commands to Region leaders. It does not
forward SQL execution to another CSE as a fallback. SQL planning and result
semantics remain at the selected coordinator; participant routing, retry, lock
resolution, and commit certainty remain inside Transaction Service.

### Immutable plans and complete dependency keys

General parser/binder/planner output is immutable and contains explicit catalog,
statistics, privilege, session, parameter, and locality dependencies. The
instance cache shares only those immutable plans. Runtime values, transaction
state, warnings, memory trackers, cancellation, and executor buffers remain
request-local.

### Versioned durable jobs and fenced workers

DDL and import are durable job systems, not synchronous wrappers over existing
catalog or ImportSST primitives. Job intent, schema states, owner/worker fences,
subtasks, checkpoints, history, retries, cleanup, sorted runs, and ingest IDs
are versioned. Workers produce artifacts and checkpoints; only the owning job
service can publish schema or final success.

### One idempotent physical ingest boundary

Lightning, `IMPORT INTO`, DDL backfill, local sort, and global sort converge on
the same validated Raft ingest adapter. Files require schema, keyspace, Table
Group fragment, range, checksum, encryption, and idempotency validation before
proposal. Replica state changes only through Raft-applied ChangeSets.

### Security and evidence as API inputs

Authenticated identity, tenant/keyspace authorization, resource limits,
deadline, cancellation, tracing, redaction, and audit are request context, not
optional wrappers. Every new wire protocol and durable record is versioned and
fails closed for unknown versions.

## Runtime Composition

### Online CSE process

- MySQL TLS/authentication and Session Service.
- SQL Compiler, Catalog/Statistics Service, and Instance Plan Cache.
- SQL Executor and Transaction Service.
- Participant Directory, Local Participant Adapter, and Remote Participant
  Client.
- DDL/Import job control, routing publication, health, diagnostics, and audit.

### Rust worker process

- Fenced worker lease client.
- DDL reorg/backfill.
- Import source decode and TiDB-compatible KV encoding.
- Local/external sort and merge.
- Checksum, conflict verification, Raft ingest submission, and cleanup.

### External dependencies

- PD: timestamps, Region/store metadata, Table Group authority, leases, and
  routing publication.
- TiProxy: CSE coordinator selection, transaction stickiness, TLS/auth forwarding,
  health, draining, and access logs.
- Raft/kvengine: replicated data and metadata application.
- Encrypted object storage/DFS: durable database files, import inputs, sorted
  runs, checkpoints, and evidence.
- TiDB pinned source/runtime: differential compatibility oracle only.

## Primary Service Flows

| Flow | Coordinator | Durable boundary | Key proof |
| --- | --- | --- | --- |
| Prepared query | Session and SQL Compiler | none until transaction mutation | exact metadata/results; cache dependency validity |
| Local transaction | Transaction Service and Local Participant | Raft apply | one participant, strict 1PC, zero remote execution RPCs |
| Distributed transaction | Transaction Service | MVCC primary/secondary status | atomicity, explicit protocol, recoverable certainty |
| Web3 index lookup | SQL Executor | transaction snapshot | local index and row ownership, zero remote lookup fallback |
| Online DDL | DDL Job Service | versioned job/catalog plus Raft reorg | fenced owner, legal schema states, resumable ranges |
| Lightning/IMPORT INTO | Import Job Service | versioned checkpoints/runs plus Raft ingest | encoding/range/checksum/idempotency equivalence |
| Diagnostics | Diagnostics and Audit | bounded evidence/audit store | authorization, redaction, stable cardinality |

## Failure and Recovery Contract

- Transaction errors preserve definite versus undetermined outcomes.
- Region epoch/leader errors refresh routing under bounded retry; they do not
  cause SQL-layer replay of a mutation.
- Coordinator restart recovers from transaction identity and primary status.
- DDL/import owner or worker restart reconstructs work from durable state and
  fencing, never temporary-process memory.
- External sort and ingest retries reuse only checksummed, version-compatible
  artifacts and stable idempotency tokens.
- Old binaries must reject unsupported durable/wire versions before mutation.
- Backup/restore includes catalog, Table Group binding, schema/job state where
  required, data/indexes, checksums, and encryption metadata.

## Performance Contract

- Local single-participant execution remains an in-process physical path.
- Optimizer costs locality and RPC fanout explicitly; local lookup is a legal
  operator selected by facts, not a workload-specific shortcut.
- Every queue, cache, scan, mutation journal, participant set, retry loop,
  worker pool, sorted run, temporary file, diagnostic request, and profile is
  bounded.
- TPCC and all 20 Sysbench 16/32-thread comparisons are non-regression gates.
- Web3 Q1 and Q2 each require at least 10x matched baseline QPS, no P99
  regression, exact ordered rows, and zero remote candidate row-lookup fallback.

## Security Contract

SECURITY-01 through SECURITY-15 remain blocking. The design requires:

- TLS 1.2+ and managed at-rest encryption on every data/control path;
- deny-by-default network, tenant/keyspace, object, and function access;
- secret references and rotation rather than durable plaintext credentials;
- input/payload bounds and parameterized internal data access;
- structured redacted logs, access logs, append-only audit, alerts, and at
  least 90-day security-log retention;
- supply-chain pinning, vulnerability scanning, SBOM, signed artifacts, and
  verified downloaded/imported data;
- safe errors, cleanup, top-level handlers, and fail-closed exceptional paths.

The current implementation is not compliant with all of these requirements;
the design identifies the ownership boundaries required to close them. No beta
claim is allowed while a blocking finding remains.

### Design-Stage Security Compliance

"Covered" means the application design assigns the control to a component and
requires construction/release evidence. It does not claim the current code is
already compliant.

| Rule | Design status | Required implementation evidence |
| --- | --- | --- |
| SECURITY-01 | Covered | TLS 1.2+ on all paths; managed at-rest encryption and non-TLS rejection tests |
| SECURITY-02 | Covered | TiProxy/intermediary access logs with persistent authorized retention |
| SECURITY-03 | Covered | structured centralized redacted logs with timestamp, correlation, level, and message |
| SECURITY-04 | N/A | no HTML-serving product UI is in scope; re-evaluate if one is added |
| SECURITY-05 | Covered | bounded protocol/RPC/job/object inputs and injection/fuzz tests |
| SECURITY-06 | Covered | least-privilege per-service IAM and documented no-wildcard review |
| SECURITY-07 | Covered | private subnets/endpoints, deny-by-default ports and egress evidence |
| SECURITY-08 | Covered | deny-by-default tenant/keyspace/object/function authorization tests |
| SECURITY-09 | Covered | no default credentials, generic errors, private buckets, supported hardened images |
| SECURITY-10 | Covered | exact dependencies, vulnerability scan, SBOM, verified images, signed artifacts |
| SECURITY-11 | Covered | isolated policy component, admission/rate limits, abuse-case tests |
| SECURITY-12 | Covered | secrets manager/rotation, strong identity, admin MFA, brute-force protection |
| SECURITY-13 | Covered | validated deserialization, artifact/data checksums/signatures, mutation audit |
| SECURITY-14 | Covered | append-only 90-day audit, alerts, dashboards, no application delete permission |
| SECURITY-15 | Covered | explicit errors, fail-closed states, cleanup, top-level handlers, undetermined outcomes |

Application Design has no unresolved security design omission. Construction
must keep each item blocking until its implementation and deployment evidence
passes.

## Requirement Traceability

| Requirement family | Design owner | Construction evidence |
| --- | --- | --- |
| FR-WEB3-001..010 | Compiler, Executor, Transaction, Diagnostics, harness | manifest, correctness compare, fanout/cache counters, profiles, result summary |
| FR-TXN-001..009 | Transaction Service and participants | model, differential, failpoint, chaos, recovery evidence |
| FR-SQL-001..007 | Protocol, Compiler, Executor | protocol and SQL differential suites |
| FR-PC-001..005 | Instance Plan Cache | concurrency, limit, eviction, invalidation, isolation tests |
| FR-DDL-001..008 | DDL Job Service and workers | state, owner, reorg, rollback, restore, mixed-version tests |
| FR-IMP-001..007 | Import Job Service, sort, ingest | Lightning/IMPORT INTO, resume, checksum, conflict, cleanup tests |
| FR-DFX-001..002 | Diagnostics and Audit | status/metrics/log/trace/profile/redaction/bound tests |
| FR-PROXY-001..004 | TiProxy and Routing Directory | route/stickiness/failure/TLS/access-log tests |
| NFR-COR | Transaction, Catalog, Jobs | atomicity, durability, differential, failpoint, and chaos tests |
| NFR-PERF | Compiler, Executor, Transaction, evidence | Web3 gate, local-RPC proof, bounded resources, TPCC/Sysbench non-regression |
| NFR-HA | Transaction, Catalog, Jobs, backup/restore | one-store failure, RPO 0, recovery-target, and restore tests |
| NFR-SEC | Security Context and Policy | SECURITY-01..15 implementation and deployment evidence |
| NFR-OPS | Diagnostics and Audit | bounded metrics/logs/traces, alerts, append-only retention, runbooks |
| NFR-COMP | Version owners and rollout control | exact pins, unknown-version rejection, mixed-version upgrade/rollback tests |

## Deferred Detailed Decisions

The following belong to per-unit functional/NFR design and must be resolved
before their feature code is written:

- exact transaction wire messages, durable recovery records, primary choice,
  heartbeat/TTL formulas, async-commit eligibility, and retry matrix;
- parser grammar subset and AST representation, logical properties, cost model,
  statistics format, operator memory/spill algorithms, and cache eviction data
  structures;
- DDL job/state encodings, owner lease backend, schema-state matrices, reorg
  range formats, and rollback boundaries;
- Lightning metadata version, source formats, sorted-run format, conflict modes,
  checksum algorithms, object naming, retention, and cleanup state machine;
- TLS identity model, authorization policy format, audit sink, production IaC,
  alert thresholds, and rollout automation.

These are not optional scope reductions. They are deliberately deferred from
application-level component design to the unit that owns their correctness.
