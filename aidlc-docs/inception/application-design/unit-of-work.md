# Units of Work

## Unit Rules

- Each unit has a stable requirement scope and one or more narrowly named,
  signed-off feature commits.
- A unit can introduce disabled versioned foundations before default enablement.
- A unit cannot satisfy its gate by changing benchmark/client semantics,
  bypassing Table Group authority, or weakening error certainty.
- Durable and wire versions require previous-version readers, unknown-version
  rejection, backup/restore treatment, and a rollback boundary in the same
  unit.
- Rust/Cargo changes run targeted tests, `make format`, and warning-free
  `make clippy`; Cargo commands run serially.

## U0: Web3 Profile and Locality Evidence

**Goal**: create the exact measuring instrument and candidate schema/import
contract required to prove the requested secondary-index locality advantage.

**Scope**:

- Pin hbx-web3 and topology/query/client settings.
- Validate the exact 303-object, 21,250,837,292-byte source manifest when
  credentials become available.
- Define logically identical baseline/candidate schema, types, indexes,
  statistics, and Table Group placement.
- Add bounded index-entry, row-lookup, cache, participant, RPC, fallback, CPU,
  RSS, result, and health evidence.
- Produce redacted machine-readable Q1/Q2/flex summaries and exact ordered-row
  comparison.

**Not in scope**: changing hbx-web3 SQL, parameters, `LIMIT 100`, projection,
result order, or client mutation behavior; claiming 10x before matched evidence.

**Primary paths**: `scripts/table-group-m1/`, `src/embedded_sql/metrics.rs`,
general SQL modules introduced by U4-U6, and hbx-web3 as a read-only client
contract.

**Exit gate**: harness/unit tests pass before credentials; final gate requires
Q1 and Q2 each at least 10x baseline QPS, no P99 regression, exact ordered rows,
zero candidate remote row-lookup fallback, and healthy three-replica stores.

## U1: Versioned Transaction and Participant Protocol

**Goal**: define stable transaction identities, participant commands, outcomes,
and recovery records without changing the current local execution behavior.

**Scope**:

- Versioned request/response and durable record formats.
- Stable idempotency/request IDs, context propagation, error class,
  retryability, and result certainty.
- Participant semantic interface for read, lock, prewrite, commit, rollback,
  heartbeat, and status.
- Unknown-version fail-closed behavior and feature negotiation.
- Model/state transition vocabulary used by U2/U3.

**Exit gate**: encoding round trips, compatibility fixtures, fuzz/bounds,
redaction, unknown-version, and state-transition tests.

## U2: Region Directory and Remote Participant

**Goal**: execute transaction participant commands at authoritative remote
Region leaders with bounded, observable retry behavior.

**Scope**:

- Rust Region/leader cache derived from PD and Region errors.
- Epoch/not-leader/store-health refresh and bounded backoff.
- Snapshot read, pessimistic lock, prewrite, commit, rollback, heartbeat,
  check-status, and resolve-lock transport.
- Deadline, cancellation, resource group, keyspace, request source, trace, and
  security propagation.

**Not in scope**: SQL forwarding, coordinator commit decisions, or exposing the
remote client directly to the executor.

**Exit gate**: targeted integration tests for routing and every command plus
leader-transfer, epoch, timeout, duplicate replay, redaction, and resource-bound
failures.

## U3: Multi-Participant Coordinator and Recovery

**Goal**: atomically coordinate arbitrary local/remote participants while
retaining the current one-local-participant fast path.

**Scope**:

- Participant discovery, primary selection, mutation limits, TTL/heartbeat,
  optimistic/pessimistic modes, RR/RC snapshots, and savepoints.
- Explicit strict-1PC, async-commit, and 2PC selection.
- Prewrite/commit/rollback, lock wait/deadlock, lock resolution, assertions,
  GC interaction, retry, and undetermined recovery.
- Coordinator/client/participant crash and replay handling.
- Transaction metrics and diagnostic state.

**Exit gate**: model and differential tests, persistent-transition failpoints,
three-store chaos, RPO 0 proof, TiDB-compatible errors, and zero remote RPCs for
the retained local profile.

## U4: General Parser and Semantic Binder

**Goal**: replace exact workload-text ownership with a general core OLTP Rust
AST/binder while preserving existing specialized plans during migration.

**Scope**:

- MySQL text and binary prepared protocol metadata/lifecycle.
- SELECT, joins, filters, expressions, aggregates, order/limit, INSERT/REPLACE,
  UPDATE, DELETE, transactions, and schema-qualified objects.
- Name/type resolution, SQL mode, charset/collation, privileges, parameter
  metadata, warnings, and explicit unsupported behavior.
- Differential fixtures pinned to TiDB.

**Exit gate**: parser/binder/protocol differential tests, fuzz/size bounds,
unsupported-error compatibility, and no workload semantic regression.

## U5: Optimizer and Local Index Lookup

**Goal**: select legal physical plans using statistics, locality, memory, and
RPC fanout, including the Web3 local index-lookup operator.

**Scope**:

- Logical properties and rewrites.
- Table/index/partition access paths, pruning, ordering, limit/top-N, join and
  aggregate alternatives.
- Cost inputs for row count, statistics generation, memory, cache locality,
  participants, and RPC fanout.
- Immutable physical plan/dependency representation.
- Local index scan plus process-local row lookup under one snapshot.

**Exit gate**: plan differential/golden tests, statistics/pruning cases, Web3
plan selection and ordered result evidence, and zero hidden remote fallback.

## U6: General Bounded Executor

**Goal**: execute U5 plans with correct TiDB values/errors and explicit memory,
spill, cancellation, and resource accounting.

**Scope**:

- Point/batch get, scan, index lookup, join, aggregate, sort/top-N, mutation,
  projection, expression, and result encoders.
- Bounded batches, memory trackers, encrypted spill, deadline/cancellation,
  transaction integration, warnings, and error mapping.
- Exact ordering, NULL, collation, type, and metadata behavior.

**Exit gate**: differential query/mutation suites, spill/resource/cancellation
tests, and TPCC/Sysbench/Web3 semantic and performance checks.

## U7: Instance Plan Cache

**Goal**: share immutable plans across sessions without stale, cross-tenant,
cross-schema, or incompatible reuse.

**Scope**:

- Complete key and parameter compatibility signature.
- Concurrent get/put, hard reject, soft eviction, memory accounting, resize,
  invalidation, and metrics.
- Immutable sharing or safe runtime clone/rebind.
- Catalog, statistics, privilege, setting, and locality invalidation.

**Exit gate**: cache on/off equivalence, concurrency, eviction, limit,
invalidation, privilege/tenant/schema isolation, and prepared lifecycle tests.

## U8: Durable Online DDL Control

**Goal**: provide replay-safe online schema job ownership and TiDB-compatible
schema-state publication.

**Scope**:

- Versioned job, subtask, checkpoint, history, state, operation token, and
  schema-version records.
- Fenced owner election, scheduling, recovery, pause/resume, cancel/rollback,
  cleanup, and history.
- Database/table/index/column/partition metadata operations.
- Old/new transaction visibility and plan-cache invalidation.

**Exit gate**: schema-state differential tests, owner/restart failpoints,
idempotent replay, concurrent transaction visibility, backup/restore, and
mixed-version readers.

## U9: Rust DDL Reorg Workers

**Goal**: execute bounded, resumable physical schema changes while preserving
Table Group ownership.

**Scope**:

- Fragment/range planning and worker fencing.
- Scan, expression/default evaluation, row/index backfill, sort, ChangeSet
  creation, unique conflict verification, checkpoint, throttle, cancel,
  rollback cleanup, and progress.
- Add/drop/modify operations requiring reorganization.

**Exit gate**: failpoints for each checkpoint/publication boundary, duplicate
and unique-index cases, restart/reassignment, cleanup, no cross-fragment
output, and mixed-version job handling.

## U10: Lightning Encoding and Physical Ingest

**Goal**: preserve pinned TiDB/Lightning physical table metadata, row/index key
encoding, checksum, conflict, and ingest semantics.

**Scope**:

- Schema/key/file/checksum/idempotency compatibility contracts.
- Source decode and row/index KV encoding.
- Range planning, auto-ID allocation, conflict modes, validation, and final
  consistency checks.
- One authorized Raft Ingest Adapter over existing ImportSST/ChangeSet
  primitives.

**Exit gate**: TiDB/Lightning fixture compatibility, range/checksum/conflict,
duplicate replay, schema drift, unauthorized fragment, and Raft apply tests.

## U11: Sort and Import Job Lifecycle

**Goal**: support standalone Lightning and SQL `IMPORT INTO` through one
resumable local/global-sort job engine.

**Scope**:

- Versioned chunk, run, merge, checkpoint, progress, error, cleanup, and
  history records.
- Bounded local sort and encrypted object-storage global sort.
- Submit/status/wait/pause/resume/cancel/recover interfaces.
- Range merge, ingest scheduling, checksum verification, conflict handling,
  and temporary artifact cleanup.

**Exit gate**: local/global equivalence, crash/retry/resume, duplicate/skip
prevention, object-store faults, cancellation, cleanup, and IMPORT INTO/MySQL
protocol tests.

## U12: Diagnostics and DFX

**Goal**: make transaction, cache, DDL, import, routing, and performance state
operable without leaking customer data or creating unbounded telemetry.

**Scope**:

- Stable status, progress, throughput, ETA, retry/error taxonomy.
- Bounded metrics, structured redacted logs, traces, CPU/memory profiles, and
  downloadable evidence bundles.
- Correlation across client, coordinator, participant, owner, worker, ingest,
  and object operations.
- Tenant-authorized access, retention, size/cardinality bounds, and append-only
  audit.

**Exit gate**: authorization/redaction/cardinality/retention tests, deterministic
evidence validators, and production dashboard/alert/runbook coverage.

## U13: Product Security and TiProxy Routing

**Goal**: enforce the product transport, identity, authorization, network,
supply-chain, and safe-routing requirements across every implemented unit.

**Scope**:

- TLS 1.2+, strong authentication, admin MFA/rotation integration,
  tenant/keyspace authorization, secrets management, rate/admission limits.
- Least-privilege IAM, private networking/endpoints, encryption, access logs,
  audit, security alerts, hardening, vulnerability scanning, SBOM, and signed
  artifacts.
- TiProxy authoritative routing, backend health, transaction stickiness,
  draining, and safe retry/undetermined behavior.

**Exit gate**: SECURITY-01..15 evidence, threat/abuse tests, routing failure
tests, secret/redaction audit, artifact verification, and no open blocker.

## U14: Beta Production Qualification

**Goal**: prove the integrated product satisfies every release gate and can be
operated, upgraded, rolled back, restored, and diagnosed.

**Scope**:

- Three-store one-failure HA and RPO 0.
- Backup/restore of catalog, Table Groups, jobs, data, indexes, checksums, and
  encryption metadata.
- Rolling mixed-version upgrade, canary, backup-before-upgrade, rollback before
  irreversible metadata, downgrade boundaries, and forward recovery.
- Long-duration TPCC, complete Sysbench matrix, Web3, online DDL, import, chaos,
  resource, capacity, and leak soak.
- Final requirement-by-requirement evidence audit.

**Exit gate**: all requirements and security rules have authoritative passing
artifacts, existing benchmarks stay within non-regression limits, and no
production blocker remains.
