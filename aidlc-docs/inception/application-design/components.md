# Application Components

## Component Model

Table Group M1 remains one CSE server binary plus separately deployable worker
processes. Components are logical Rust module boundaries, not new network
services unless stated otherwise. The design keeps local calls in-process and
adds network boundaries only for existing control, Raft/MVCC participant,
worker, object-storage, and TiProxy integrations.

## Online CSE Components

### MySQL Protocol and Session

**Purpose**: terminate authenticated MySQL connections and own connection-local
state without owning shared plans or storage internals.

**Responsibilities**:

- Negotiate TLS, authentication, capabilities, charset, and collation.
- Decode text and binary prepared commands with bounded payloads.
- Own statement IDs, transaction state, current database, SQL mode, resource
  group, deadline, cancellation, trace, and authorization context.
- Map internal outcomes to TiDB-compatible metadata, warnings, and errors.
- Preserve mutation semantics; never rewrite single-row client operations into
  batches or silently route unsupported SQL elsewhere.

**Boundary**: depends on SQL Compile Service and Transaction Service only
through public capabilities. It cannot access Storage, rfstore, kvengine, or
raw Table Group registry mutation.

### SQL Compiler

**Purpose**: transform MySQL SQL into immutable executable plans independent of
TPCC, Sysbench, and Web3 exact text.

**Responsibilities**:

- Parse, bind names and types, validate privileges, and produce logical plans.
- Optimize access paths using catalog/statistics versions, partition and Table
  Group facts, order/limit properties, memory cost, locality, and RPC fanout.
- Produce immutable physical plans, parameter/result metadata, cacheability
  decisions, dependencies, and runtime rebind information.
- Represent local secondary-index lookup as a physical alternative, not as a
  hard-coded query special case.

**Boundary**: reads immutable catalog/statistics snapshots and physical
capabilities. It performs no data reads, mutations, or transaction RPCs.

### Instance Plan Cache

**Purpose**: share immutable compiled plans safely across connections.

**Responsibilities**:

- Build complete keys from normalized SQL, tenant/keyspace/database, schema and
  catalog versions, SQL/session settings, parameter types, privilege context,
  optimizer settings, statistics generation, and locality capability class.
- Enforce hard/soft memory and entry bounds with concurrent lookup, bounded
  eviction, invalidation, and metrics.
- Return immutable plans or safe runtime-bound clones; never share parameter
  values, transaction state, warnings, or mutable executor state.

**Boundary**: caches compiler outputs only. It has no authority to decide
schema validity or privileges independently of key/dependency validation.

### SQL Executor

**Purpose**: execute one immutable physical plan under a transaction,
resource, cancellation, and security context.

**Responsibilities**:

- Execute bounded point/batch get, scan, local index lookup, join, aggregate,
  sort/top-N, insert/replace, update, and delete operators.
- Track memory, spill, rows, local lookups, cache hits/misses, participants,
  RPCs, cancellation, and errors.
- Preserve result ordering, types, NULL, collation, warnings, and error
  compatibility.

**Boundary**: accesses data only through the generalized Transaction
capability. Spill uses the bounded encrypted temporary-data service.

### Transaction Service

**Purpose**: expose one SQL-facing transaction abstraction that selects and
coordinates local and remote participants without weakening the local fast
path.

**Responsibilities**:

- Allocate timestamps and transaction IDs, capture isolation level and mode,
  and create a durable coordinator identity when required.
- Route keys to participants using Region/Table Group authority.
- Buffer or stream bounded mutations, manage savepoints and pessimistic locks,
  and expose snapshot reads.
- Select strict 1PC, async commit, or 2PC only from proven conditions.
- Coordinate prewrite, commit, rollback, heartbeat, lock resolution, retries,
  and undetermined recovery.
- Propagate deadline, cancellation, resource group, request source, keyspace,
  security principal, and trace context.

**Boundary**: owns protocol decisions but does not bypass participant
capabilities. One local participant delegates to Local Participant Adapter;
remote Regions delegate to Remote Participant Client.

### Local Participant Adapter

**Purpose**: preserve the existing `LocalTransactionApi` and apply-complete
strict-1PC implementation as the zero-execution-RPC participant.

**Responsibilities**:

- Validate the immutable Region, leader, store, Shard, range, capacity, and
  authority pin.
- Execute local gets, scans, locks, and mutations through in-process Storage.
- Commit only when one-participant strict 1PC and apply completion are proven.
- Produce bounded locality evidence and fail closed on topology drift.

**Boundary**: never pretends remote work is local and never refreshes a pin in
place after a transaction begins.

### Remote Participant Client

**Purpose**: send versioned MVCC transaction commands to authoritative remote
Region leaders.

**Responsibilities**:

- Maintain a bounded Region/leader cache and refresh it on epoch/not-leader
  responses.
- Execute snapshot reads, pessimistic locks, prewrite, commit, rollback,
  heartbeat, check-status, resolve-lock, and cleanup commands.
- Apply bounded backoff and preserve request IDs, deadlines, cancellation,
  resource group, keyspace, tracing, and error classification.

**Boundary**: it is private to Transaction Service. Embedded SQL and operators
cannot obtain or use it directly.

### Catalog and Statistics Service

**Purpose**: provide immutable, versioned database/table/index/partition,
Table Group, privilege, and statistics snapshots.

**Responsibilities**:

- Read and publish versioned catalog bundles through transactional changes.
- Validate local index ownership, schema states, and compatible snapshot
  visibility for old and new transactions.
- Publish invalidation generations to the compiler and plan cache.
- Preserve catalog fragment ownership, backup/restore, and version migration.

**Boundary**: Table Group Registry remains placement authority; the catalog is
the SQL schema authority. Neither can fabricate the other's generation.

### Table Group Routing Directory

**Purpose**: resolve logical routing values and physical keys to authoritative
fragment/Region/store facts.

**Responsibilities**:

- Combine PD authority, Region epochs, store health, leader information, and
  local registry proofs into immutable routing snapshots.
- Publish versioned routing metadata for TiProxy and Transaction Service.
- Reject stale, ambiguous, split, merged, quarantined, or capacity-invalid
  fragments.

**Boundary**: it selects an authority; it does not execute SQL, commit a
transaction, or mutate catalog records.

## Durable Job Components

### DDL Job Service

**Purpose**: submit and control durable online schema changes.

**Responsibilities**:

- Validate and persist versioned jobs, subtasks, schema states, checkpoints,
  operation tokens, errors, and history.
- Elect and fence one owner, schedule replay-safe work, publish schema versions,
  and coordinate plan-cache invalidation.
- Support wait, pause, resume, cancel, rollback, cleanup, and recovery.

**Boundary**: metadata publication uses Transaction Service; physical reorg
uses Worker Control and idempotent Raft ChangeSets.

### Import Job Service

**Purpose**: provide standalone Lightning-compatible and SQL `IMPORT INTO`
job lifecycle over one physical import engine.

**Responsibilities**:

- Validate source, schema, Table Group ownership, conflict mode, checksums,
  credentials, resource limits, and local/global sort mode.
- Persist plans, chunks, sorted runs, checkpoints, ingest IDs, progress,
  failures, cleanup obligations, and history.
- Support submit, status, wait, pause/resume, cancel, recovery, and final
  consistency verification.

**Boundary**: source credentials are secret references, never durable plaintext
job fields. File ingest cannot bypass schema/range/checksum authorization.

### Worker Control Plane

**Purpose**: lease bounded DDL/import subtasks to authenticated Rust workers.

**Responsibilities**:

- Claim work with owner/worker fencing tokens and lease expiry.
- Report heartbeats, checkpoints, progress, resource use, and generic errors.
- Reassign expired work idempotently and stop work after cancellation or fence
  loss.

**Boundary**: workers cannot publish schema or acknowledge a job complete; the
online job service verifies checkpoints and final results.

## Worker Components

### DDL Reorg Worker

Scans bounded fragment ranges, evaluates generated/default expressions,
backfills row/index data, sorts as required, verifies unique conflicts, creates
ChangeSets, checkpoints progress, and cleans temporary files. It never moves a
table or local index outside its owning fragment.

### Import Encode and Sort Worker

Reads bounded source chunks, validates and decodes rows, allocates IDs through
the job contract, emits TiDB-compatible row/index KVs, creates checksummed
local or encrypted external sorted runs, merges ranges, and records durable
checkpoints before progress is acknowledged.

### Raft Ingest Adapter

Validates schema version, keyspace, Table Group fragment, key range, checksum,
encryption metadata, and idempotency token, then proposes `IngestFiles`
ChangeSets through Raft. It reports apply completion and cannot install replica
metadata directly.

## Cross-Cutting Components

### Security Context and Policy

Carries authenticated principal, tenant/keyspace scope, roles, resource group,
audit identity, and secret references. It enforces deny-by-default access on
SQL, DDL, import, status, admin, worker, and object-storage operations.

### Resource and Cancellation Context

Defines deadlines and explicit bounds for memory, disk, rows, keys, mutations,
participants, RPCs, retries, connections, jobs, workers, object requests, and
diagnostic payloads. Cancellation is propagated but cannot convert an
uncertain commit into a definite rollback result.

### Diagnostics Service

Publishes bounded stable metrics, redacted structured logs, traces/profiles,
job and transaction status, error taxonomy, and downloadable evidence. Raw SQL
values, keys, credentials, PII, and unbounded identities are excluded.

## Requirement Ownership

| Requirement family | Primary owner | Required collaborators |
| --- | --- | --- |
| FR-WEB3 | SQL Compiler/Executor and Diagnostics | harness, routing, transaction, catalog |
| FR-TXN | Transaction Service | local adapter, remote client, routing, diagnostics |
| FR-SQL | Protocol, Compiler, Executor | catalog, transaction, security |
| FR-PC | Instance Plan Cache | compiler, catalog, security, diagnostics |
| FR-DDL | DDL Job Service | catalog, transaction, worker, ingest, plan cache |
| FR-IMP | Import Job Service | worker, catalog, transaction, sort, ingest, object storage |
| FR-DFX | Diagnostics Service | every online and worker component |
| FR-PROXY | TiProxy and Routing Directory | PD, transaction service, security |
| NFR-COR/HA | Transaction, Catalog, Job Services | Raft, backup/restore, tests |
| NFR-PERF | Compiler, Executor, Transaction | cache, routing, diagnostics, harness |
| NFR-SEC/OPS | Security and Diagnostics | every component and deployment owner |
