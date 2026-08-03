# Cloud Storage Engine Maintainer Architecture Guide

This guide is a maintainer-oriented architecture document for the cloud engine
stack in this repository.
It integrates the core component MAINTAINER_GUIDEs into a single mental model.
It focuses on complex cross-component logic and the reasons behind it.
It intentionally avoids trivial API listings or fields that are obvious in code.

Core components covered here:
- cloud_server
- cloud_worker
- rfstore
- rfengine
- kvengine
- native_br
- replication_worker
- merged_engine

This guide is accurate to the current code, but not self-updating.
When behavior changes, update this guide and the component MAINTAINER_GUIDE together.
For deep details on a single component, prefer its MAINTAINER_GUIDE under components/.

## Contents
- 1. Purpose and scope
- 2. System context and external dependencies
- 3. Core components and boundaries
- 4. Architectural views
- 5. Process lifecycle and startup sequencing
- 6. Data model and metadata contracts
- 7. Write path and Raft pipeline
- 8. Read path and coprocessor execution
- 9. Background IO, ChangeSets, and determinism
- 10. Snapshot, split/merge, and restore semantics
- 11. Storage engines deep dive
- 12. Cloud worker subsystems
- 13. Native backup and restore (native_br)
- 14. Replication worker and CDC architecture
- 15. Cross-component invariants and ordering rules
- 16. Failure modes and recovery playbook
- 17. Observability and operational signals
- 18. Change management guidance
- 19. Reading map and companion docs
- 20. Glossary

## 1. Purpose and scope

This guide exists to help new maintainers change the cloud engine stack safely.
It is intentionally opinionated about invariants, ordering, and failure modes.
It is not a replacement for component MAINTAINER_GUIDEs or source-level investigation.

Goals:
- Provide an end-to-end architectural model that links the core components.
- Explain why key design choices were made and which invariants they protect.
- Highlight where correctness or performance can be accidentally broken.
- Provide a single place to orient before diving into component details.

Non-goals:
- Reproducing every config field, API surface, or struct layout.
- Describing the full classic local-storage engine stack (RocksDB based).
- Explaining TiDB or PD internals beyond their impact on these components.

## 2. System context and external dependencies

The cloud engine stack is not a standalone island.
It depends on the following external systems and protocols.
Each dependency affects design choices inside the core components.

Placement Driver (PD):
- Provides cluster identity, store list, region metadata, and TSO.
- Drives splits, merges, and placement decisions used by rfstore.
- Hosts keyspace metadata used by native_br and replication_worker.

etcd (via PD):
- Stores keyspace metadata that native_br backs up and restores.
- Is treated as raw key-value data to avoid tight coupling to PD versions.

TiDB and compatible KV clients:
- Drive gRPC requests through cloud_server.
- Expect standard transactional KV semantics and error handling.

TiCDC:
- Connects to replication_worker, not to upstream CSE nodes.
- Expects TiCDC ordering semantics, resolved-ts behavior, and error flows.

Object storage (DFS / S3):
- Stores rfengine WAL chunks and snapshots when enabled.
- Stores native_br backup metadata, WAL data, and archives.
- Stores kvengine schema files and related artifacts (columnar paths).

Kubernetes (optional):
- Shapes replication_worker and cloud_worker keyspace service behavior.
- Provides templated addresses for keyspace PD and TiCDC endpoints.

Local disks:
- Hold rfengine WAL and rlog files.
- Cache kvengine data and indexes when DFS is remote.

## 3. Core components and boundaries

This section summarizes each component and how it fits into the system.
The emphasis is on boundary lines and why they matter to correctness.

### cloud_server

Role:
- Process-level orchestrator for the cloud engine server.
- Owns gRPC data plane, status server control plane, and Raft transport.
- Wires rfstore, rfengine, and kvengine together into a running node.

Why this separation exists:
- Keeps storage correctness in rfstore and engines, not in the CSE front end.
- Allows independent evolution of transport and service wiring.
- Provides a clean process boundary for testing and recovery behavior.

Key interactions:
- Starts rfstore with configured engines and transport.
- Hosts gRPC Tikv services, batch services, and SST import endpoints.
- Runs a status server for health and diagnostics.
- When `storage.local-transaction.enabled` is set, owns one optional erased local
  transaction runtime built from the shared Registry, Region provider, local
  store identity, PD lease client, and cloned Storage. The runtime is absent
  when disabled and is drained before gRPC, rfstore, or either engine closes.
- When `embedded-sql.enabled` is also set, owns one optional loopback MySQL
  listener that consumes only the erased local transaction handle. The U5
  listener has a bounded fixture-only SQL surface and no TiDB, remote client,
  Storage, Raft, engine, or PD ownership.
- When the nested TPCC catalog path is enabled, also owns one protocol adapter
  around the existing process `PdClient`. The adapter projects complete Table
  Group get/prepare/commit/abort results into the object-safe embedded SQL
  Membership API, validates every typed response, and preserves the complete
  canonical fragment ordering and Region/Shard bindings. Legacy groups remain
  version-one fragment zero; partitioned groups use version-two fragment-first
  keys and the catalog remains exclusively on fragment zero. The adapter also
  classifies read retry versus mutating ambiguity and records only
  fixed-dimension call metrics. Protobuf, grpcio, and the raw PD client remain
  inside cloud_server.
- A listener for a non-zero fragment cannot read the fragment-zero catalog
  through U4. During startup only, cloud_server therefore gives embedded SQL
  one object-erased, read-only catalog scan capability backed by a lazy
  API-v2-no-prefix `tikv_client`. The capability accepts only the exact raw
  fragment-zero catalog range, at most 129 rows, and a 2-MiB decoded response;
  its snapshot disables lock resolution so it cannot mutate remote state. It
  is moved into recovery and dropped before listener readiness. It exposes no
  transaction execution, catalog write, Membership mutation, PD, Storage,
  Registry, Region cache, or lock-cleanup method.

### rfstore

Role:
- Raft layer for the cloud engine stack.
- Owns Raft groups, proposal lifecycle, and application to kvengine.
- Maps each Raft region to exactly one kvengine shard.
- Owns the applied Table Group mirror and in-process readiness/policy Registry;
  PD remains the sole authority for the complete Table Group record.

Why this separation exists:
- Raft correctness is complex and needs dedicated, testable logic.
- A clean Raft layer allows alternative server front ends.
- It localizes consensus and metadata invariants to a single crate.

Key interactions:
- Persists Raft log and state to rfengine.
- Applies committed entries to kvengine in deterministic order.
- Interacts with PD for heartbeats, splits, and statistics.
- Validates Table Group Region/Shard identity, persists the mirror before
  publication, and blocks every split source while a mirror is present.
- For a partitioned group, each Region mirror includes its zero-based fragment
  ID. The Registry permits the same logical group on multiple Regions only when
  `(keyspace, group, fragment)` remains unique, and validates each Region and
  Shard against that fragment's exact contiguous physical range.
- The leader heartbeat producer publishes one atomic, freshness-bounded
  six-dimension capacity observation to the shared Registry. Role changes,
  peer destruction, producer errors, and stale samples invalidate admission;
  consumers must fail closed on Unknown, Throttle, or Reject.

### rfengine

Role:
- Persistent storage engine for Raft logs and per-peer state.
- Provides WAL, compaction, and manifest-based recovery.
- Optionally ships WAL chunks and snapshots to object storage.

Why this separation exists:
- Raft logs have different durability and access patterns than user data.
- A dedicated engine allows custom encoding, compaction, and remote shipping.
- It enables lightweight backup and CDC without involving kvengine directly.

Key interactions:
- Receives write batches from rfstore IO workers.
- Exposes snapshot and WAL chunk interfaces for native_br and replication.
- Provides dependents tracking used by split/merge safety.

### kvengine

Role:
- State machine for committed Raft commands.
- Owns LSM trees, metadata ChangeSets, and background IO.
- Provides row store, columnar store, vector index, and FTS pipelines.

Why this separation exists:
- Deterministic application of metadata changes is required for correctness.
- Background IO must be structured to produce portable ChangeSets.
- DFS and caching considerations are specific to data storage, not Raft.

Key interactions:
- Applies committed writes and ChangeSets from rfstore.
- Produces ChangeSets for flush/compaction to be replicated by Raft.
- Supports remote compaction and schema file propagation via cloud_worker.

### cloud_worker

Role:
- Sidecar process that offloads heavy or specialized tasks from CSE nodes.
- Hosts remote coprocessor, load data, native BR, schema manager, and more.
- Provides HTTP and optional gRPC surfaces for these services.

Why this separation exists:
- Avoids dragging heavy dependencies into the core CSE runtime.
- Keeps long-running tasks from blocking data plane request handling.
- Allows independent scaling of compute-heavy features.

Key interactions:
- Talks to PD, CSE nodes, and object storage.
- Manages caches, limiters, and background loops for offloaded work.
- Hosts replication_worker and native_br subsystems when enabled.

### native_br

Role:
- Native backup and restore orchestration for the cloud engine stack.
- Coordinates PD/etcd metadata, rfengine data, and keyspace restoration.

Why this separation exists:
- Backup/restore is operationally sensitive and needs explicit guardrails.
- It spans multiple systems and storage layers.
- It requires precise time and range handling that is easy to get wrong.

Key interactions:
- Triggers store-side rfengine backups via HTTP endpoints.
- Writes backup metadata and WAL chunks to object storage.
- Drives restore workflows, including keyspace-level restore.

### replication_worker

Role:
- CDC-compatible capture implemented as a standalone worker process.
- Reconstructs committed state by replaying WAL into a synthetic store.
- Exposes TiCDC gRPC and proxies HTTP API requests.

Why this separation exists:
- CDC logic is complex and benefits from isolation from the main CSE runtime.
- It reuses engine components without running real Raft.
- It needs custom ordering guarantees and safe point management.

Key interactions:
- Owns a merged_engine instance for WAL replay.
- Communicates with keyspace PD and TiCDC endpoints.
- Manages per-changefeed safepoints and resolved-ts emission.

### merged_engine

Role:
- Synthetic store that merges WAL from multiple upstream stores.
- Uses rfengine and kvengine without participating in Raft itself.

Why this separation exists:
- CDC requires a unified view of committed data across multiple stores.
- Running a new Raft cluster would be expensive and unnecessary.
- The merge heuristic provides a practical tradeoff between accuracy and cost.

Key interactions:
- Ingests WAL chunks from rfengine endpoints or object storage.
- Applies committed entries to kvengine using rfstore apply logic.
- Persists progress and uncommitted entries in a manifest for recovery.

## 4. Architectural views

This section provides a high-level picture of how the components fit together.
Diagrams are simplified; details are in later sections and component MAINTAINER_GUIDEs.

### 4.1 Data plane view (server-side)

```ascii
+------------------+              +------------------+
|   Clients        |              |        PD        |
| (TiDB, tools)    |              |  metadata + TSO  |
+---------+--------+              +---------+--------+
          |                                 ^
          v                                 |
+---------+---------------------------------+---------+
|                cloud_server                        |
|  gRPC services, Raft transport, status server       |
+---------+---------------------------------+---------+
          |                                 |
          v                                 v
+---------+---------+               +-------+---------+
|      rfstore      |               |     kvengine    |
| Raft groups, apply|               | LSM + ChangeSets|
+---------+---------+               +-------+---------+
          |
          v
      rfengine
```

This view highlights the core data path.
cloud_server is the process front end, rfstore owns consensus,
rfengine stores logs, and kvengine stores user data.

### 4.2 Backup, restore, and CDC view (sidecar)

```ascii
+------------------+       +------------------------+
|  Storage nodes   |       |   Object storage (S3)  |
| rfengine/kvengine|       | WAL chunks + snapshots |
+---------+--------+       +-----------+------------+
          |                            ^
          | HTTP backup / WAL chunks   |
          v                            |
+---------+------------------------------------------+
|             cloud_worker (tikv-worker)            |
|  native_br  |  replication_worker  |  load data    |
+---------+------------------------------------------+
          |                            ^
          | gRPC / HTTP                |
          v                            |
+---------+--------+       +-----------+------------+
|     TiCDC       |       |     PD / etcd           |
| (changefeeds)   |       | keyspace meta / GC safe |
+-----------------+       +-------------------------+
```

This view highlights how sidecar processes interact with stores,
object storage, and external control planes.

## 5. Process lifecycle and startup sequencing

Startup ordering is a correctness and operability concern.
Many bugs come from moving work earlier or later in the lifecycle.

### 5.1 cloud_server lifecycle

High-level sequence (simplified):
1) Parse config and create server context.
2) Initialize engines (kvengine and rfengine) and supporting IO.
3) Build rfstore, routers, and worker systems.
4) Register gRPC services and create the gRPC server.
5) Start background workers and stats loops.
6) Start the gRPC server.
7) Start the optional embedded SQL listener after the local transaction runtime
   and gRPC data plane are ready, then start the status server.
8) Enter the main run loop and wait for shutdown.

Why the ordering matters:
- gRPC services must be registered before server start to avoid missing RPCs.
- Workers that depend on engines must not start before engine open succeeds.
- Status server must not expose endpoints before initialization completes.

Shutdown principles:
- Stop background workers before closing engines.
- Stop transport and gRPC servers before tearing down rfstore.
- Keep ordering explicit to avoid use-after-close on engine handles.
- Stop the embedded SQL listener first so no session can enter U4 while the
  local transaction runtime is draining.
- If the local transaction runtime exists, reject new work, stop lease and
  object-ID admission, give active handles a bounded interval to drop and
  schedule pessimistic-lock cleanup, then drain callbacks already submitted to
  persistence. Classify callback loss as Undetermined before releasing the
  runtime and stopping gRPC, rfstore, rfengine, or kvengine.

### 5.1.1 Local transaction consumer seam

The local transaction runtime is an in-process consumer of the existing
Storage scheduler and apply path. It does not introduce a second MVCC engine,
lock manager, Raft router, gRPC client, or Region cache.

- Begin requires Running lifecycle state, a locally leased start timestamp,
  an immutable current Leader Region pin, and a fresh complete capacity sample.
- Ordinary begin remains Ready-only. A separate catalog-transition begin is
  available only while the Registry can issue an exact PREPARED proof matching
  the opaque operation token, base/target metadata versions, active/prepared
  membership versions, durable base mirror, Region/Shard facts, authority
  generation, current local Leader, and fresh capacity evidence. The immutable
  pin retains only a token digest and sanitized Table Group facts; it grants no
  Registry mutation, PD client, Storage, engine, or remote routing capability.
- Catalog startup may query one immutable `(keyspace, Table Group, Region)`
  identity from the durable Registry mirror through the erased U4 handle. The
  lookup accepts mirror-backed Ready, MirrorOnly, and UpdatePending states so
  restart recovery can identify PREPARED work, but exposes no Registry handle,
  authority payload, Region cache, or mutation method.
- Every get, scan endpoint, mutation, and pessimistic-lock key on a transition
  pin is decoded by the storage-owned `TableGroupKeyCodec`. It must belong to
  the pinned keyspace/group and catalog family; row and secondary-index keys
  fail before Storage access or mutation-journal retention. The codec-owned
  catalog range is the only permitted scan range.
- Timestamp and object-ID ranges are prefetched sequentially from PD and become
  visible only as one complete immutable lease set. Timestamp starts use one
  causal global cursor; all grants in the installed batch share its final
  reserved timestamp as the strict-1PC ceiling. Object IDs use 16 lossless
  stripes. Each timestamp window retries retryable PD failures up to five total
  attempts with a 10 ms delay; an abandoned TSO range stays unused, while an
  exhausted or non-retryable failure prevents the complete lease set from
  being installed. Lease exhaustion fails locally, and any refill during
  measurement invalidates the evidence epoch.
- Point/range reads use the exact pinned ApiV2 context and start timestamp,
  then call the existing `Storage::get` and `Storage::scan` paths.
- Read-only commit revalidates the immutable pin before reporting Current; it
  performs no Raft write and fails if leadership or metadata already changed.
- Mutations are bounded and frozen into existing optimistic or pessimistic
  command shapes. A successful write is one Region, one participant, a
  non-zero strict one-participant 1PC result, and an apply-complete callback.
- A legacy pessimistic-lock wake-up may return `PessimisticRetry` instead of
  the latest value. U4 may resubmit only that lock acquisition, with the same
  primary and intents, within the original absolute wait/callback deadline.
  The effective `for_update_ts` advances monotonically to the conflict commit
  timestamp and is returned with the successful lock batch. Consumers must
  carry that effective timestamp into every later lock request in the same
  transaction; a conflict at or above the transaction's strict-1PC ceiling
  fails closed. This is not permission to replay a statement or transaction.
- `TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP` enables a default-off, throwaway
  performance experiment. It replaces persisted pessimistic locks only for
  local transactions with a separate process-local `LockTable`; it does not
  reuse Storage's `ConcurrencyManager` table because holding those guards
  across scheduler submission would self-block prewrite. New keys are sorted
  and acquired one at a time within one absolute deadline, partial acquisition
  is cancellation-safe, and `lock_only_if_exists` drops absent-key guards. A
  timestamp allocated after ownership becomes the effective `for_update_ts`,
  required values are read at that timestamp, and guards remain held until the
  strict-1PC apply callback is determined. Pessimistic prewrite uses
  `SkipPessimisticCheck` only to bypass the missing persisted lock; normal
  constraint and write-conflict checks remain active. An external writer may
  proceed through Storage, but a commit after the effective `for_update_ts`
  rejects the local prewrite as `PessimisticLockNotFound`. An Undetermined
  apply outcome moves the entire local runtime to ShuttingDown until restart.
- Pessimistic writes retain one exact obligation per acquired key. A
  not-exists intent permits only a final Insert, a current-value intent permits
  only a final Put or Delete, and a lock-only intent permits no successful
  write mutation. Savepoint rollback may discard mutations but never acquired
  obligations, so commit fails closed when the final sets differ.
- Transition commits revalidate the exact proof and current Leader before
  submission. After apply, authority movement is reported only through the
  bounded `PostApplyPinStatus`; it cannot turn an applied mutation into a
  determined failure or trigger same-process compensation.
- A determined zero-1PC result waits for same-Region rollback cleanup before
  returning `StrictOnePcFallback`. Callback loss, apply timeout, or an
  apply-side Undetermined source forbids retry and cleanup.
- A consuming rollback retains exact cleanup ownership until its apply-backed
  response is classified. A determined cleanup failure leaves the transaction
  Active with its pessimistic obligations, or retains pending prewrite keys,
  so the transaction's Drop path submits one bounded cleanup retry. An
  Undetermined cleanup response makes the transaction terminal and Drop must
  not retry, even when a later observer finds that cleanup durably applied.
- The public handle is object-erased only at the server boundary; concrete
  runtime code retains Storage and scheduler ownership internally.

### 5.1.2 Embedded SQL consumer seam

The U5 embedded SQL module is a bounded same-process consumer of the local
transaction seam. It proves the MySQL protocol, session, parser, local plan,
point-read, and strict one-participant write path without introducing a TiDB
process or a TiKV client loopback.

- The listener is restart-only, default-disabled, loopback-only, and no-TLS.
  It must not be exposed as a production network endpoint.
- Startup requires API V2, an enabled U4 runtime, one non-zero Ready Table
  Group Region, and successful U4 lease prefetch. Bind or prefetch failure is a
  startup failure, never partial readiness.
- Admission acquires a permit before spawning a connection task. Ordinary U5
  uses at most 16 permits; the pinned U6 TPCC profile requires exactly 33 so
  16 long-lived workload connections and up to 16 go-tpc SQLSink connections
  can coexist with the database/sql pool opener. The TPCC workload and U4
  transaction concurrency remain 16; the 17th ordinary or 34th TPCC socket is
  rejected before task creation. SQL
  bytes, prepared statements, parameters, keys, values, task count, shutdown
  waiting, and retained evidence are independently bounded.
- The Sysbench profile also admits at most 33 sockets and raises only the local
  transaction ceiling to 32 and the prepared-statement ceiling to 512. It is a
  successor benchmark profile: clients may measure exactly 16 or 32 workers,
  but no 33rd local transaction can enter U4. The distributed formal profile
  prefetches 256 timestamp windows of 262,142 values on each CSE before
  admission. Its runner rejects any refill, exhaustion, second installation,
  or allocation that reaches the fixed ceiling. The default profile remains at
  32 windows and standalone TPCC Gate U7 remains fixed at 64 windows.
- Ordinary and TPCC-disabled profiles accept at most 64 parameters. Enabling
  TPCC requires the exact 128-prepared-statement, 135-parameter, and 1-MiB
  aggregate parameter profile; 136 parameters fail configuration validation
  before a session can retain data.
- Incoming logical MySQL packets are size-checked before buffer growth or
  continuation-fragment concatenation. Continuation sequences accept only the
  wrapping next byte; malformed framing and authentication errors retain no
  packet or credential bytes.
- Accepted sockets enable `TCP_NODELAY` before admission. The process-level
  address accessor returns an address only while the accept loop is ready.
- The parser accepts only the private `u5_kv(k, v)` point get/put fixture,
  transaction control, bounded EXPLAIN, and required SQLx initialization. All
  other SQL is rejected before persistent side effects.
- The catalog DDL path canonicalizes the structured `sqlparser` AST for only
  the TPCC database and nine tables or the Sysbench database and 32 tables.
  Exact columns, types, nullability, primary handles, inline indexes, table
  options, and permitted clustered-index comments are validated before queue
  admission or object-ID allocation. Success retains only a static
  `ValidatedDdl`; raw SQL and client-owned identifiers do not cross the parser
  boundary. A catalog cannot mix TPCC and Sysbench descriptors.
- With either catalog profile enabled, startup binds but does not serve the
  loopback socket, derives the mirror identity through U4, runs deterministic
  catalog recovery through only Membership and U4, publishes the validated
  immutable snapshot, and starts the sole bounded DDL worker before the accept
  loop may publish readiness. Any recovery conflict or ambiguity leaves the
  listener unavailable.
- Session submits canonical DDL only while it is transaction-idle. Executor
  holds one object-safe catalog capability, never Storage or PD, and returns
  success only after the worker completes the exact durable transition.
- Session current-database state is finite: none, the isolated U5 fixture,
  TPCC, or Sysbench. Handshake database selection, `COM_INIT_DB`, and `USE`
  consult the same catalog capability; an absent or mismatched catalog returns
  a fixed error without retaining the client name. Table DDL without its exact
  selected database fails before queue admission; database DDL remains valid
  with no selection.
- `SET SESSION tidb_table_group_routing_value` installs one connection-scoped
  route only while the Session is transaction-idle. Explicit TPCC or Sysbench
  transactions and routed autocommit statements reuse that value without
  consuming it, so a fragment-pinned client does not need an extra routing
  round trip per transaction. An idle Session may replace the value; an active
  transaction rejects replacement and retains its immutable U4 Table Group pin.
- Every catalog-backed statement loads one immutable catalog Arc before
  binding and retains it through execution. A prepared statement keeps that
  exact Arc across execute calls; text statements load the current Arc once per
  statement.
  While the sole DDL worker owns a transition, ordinary statements and database
  selection continue to load the last complete published Arc; only new DDL is
  blocked. Publication atomically replaces that Arc after the durable transition,
  while a terminal catalog failure clears it and fails later reads closed.
  The U5 fixture remains catalog-independent until its replacement gates pass.
- TPCC load INSERT is admitted only while the Session is idle with autocommit
  enabled. One statement begins one optimistic U4 transaction, verifies the
  pinned snapshot against the transaction's exact Table Group facts, derives
  hidden history handles from the real start timestamp plus row ordinal, and
  materializes the complete row-and-inline-index key/value set before retaining
  the first mutation. Every final key is owner-decoded, sorted, duplicate
  checked, and included in the exact 4096-mutation/16-MiB budget; the observed
  1024-row maximum is 3072 mutations.
- The executor retains every TPCC row and index as `Insert`, never read-then-Put
  or overwrite Put, and accepts success only from an apply-complete,
  one-participant 1PC commit. Determined pre-commit failure rolls back the one
  statement and leaves the connection reusable. A determined duplicate commit
  maps to fixed MySQL 1062 without overwriting the prior value. Undetermined
  commit is Session-terminal and is never retried or rolled back in-process.
- TPCC check admission recognizes only the twelve frozen go-tpc v1.0.12 query
  ASTs after ASCII identifier case and optional-backtick normalization. Each
  accepted statement becomes one of `TpccCheck01` through `TpccCheck12`, binds
  every exact PUBLIC table dependency from one immutable catalog snapshot, and
  retains no client SQL or identifier. A semantic near miss fails before a
  catalog load or U4 begin; there is no general optimizer or remote fallback.
- Checks 01 through 12 execute only from an idle autocommit Session and use one
  optimistic read-only U4 transaction. Forward-only cursors scan only
  codec-owned warehouse/table row ranges in pages bounded by 4,096 keys and 16
  MiB, validate ordering and strict continuation progress, and owner-decode each
  returned key before full handle/value decode. Check 10 scans the exact
  `idx_h_c_w_id` value prefix, validates every index entry, point-reads its row
  in the same snapshot, and verifies the indexed column before aggregation.
  Evaluators retain only checked scalar, fixed ten-district, ordered-merge, or
  fixed 30,000-customer state. Check 04 merges district aggregates in order;
  Checks 05 through 07 merge one order or grouped order-line prefix at a time;
  Checks 08 and 09 retain warehouse/district history Decimal aggregates;
  Checks 10 and 12 accumulate delivered-order-line and customer Decimal state;
  and Check 11 retains three fixed district counts. No evaluator materializes a
  warehouse table. The customer state remains within 4 MiB per query and a
  conservative 132 MiB across the 33-session TPCC admission bound; the frozen
  benchmark still runs exactly 16 check workers.
- Check success requires read-only commit evidence after final pin
  revalidation. The protocol returns checked Decimal, finite Double, signed
  integer, or NULL values with the exact one-row or at-most-ten-row shape.
  Every plan performs checked integer/Decimal arithmetic and exact SQL NULL
  comparison semantics before returning its frozen one-row or per-district
  result shape.
- The Sysbench executor accepts only the pinned 11 prepared AST families for
  each of `sbtest1` through `sbtest32`. Table N is bound to fragment N-1; one
  explicit transaction cannot cross tables. Point/range/index reads and every
  row/index mutation use the catalog codec and the erased U4 handle. Indexed
  UPDATE and DELETE-then-INSERT lock every final row and index mutation without
  rewriting a single-row client UPDATE into a batch. Generic bounded multi-row
  INSERT remains available only for dataset preparation and bulk-insert packet
  compatibility.
- Prepared parameters are decoded and size-checked before Session ownership.
  Authentication, errors, plans, metrics, and evidence retain no SQL, key,
  value, password, username, Region ID, or statement ID.
- One dedicated Tokio runtime owns recovery, the DDL worker, listener, and
  connection tasks. The active
  connection guard exists before task spawn, panics are caught and close the
  Session, and deadline cancellation falls back to Session and U4 transaction
  Drop cleanup. Shutdown reports only connections completed after shutdown
  began as drained, plus deadline-cancelled and final active counts.
- Embedded SQL shutdown first revokes listener readiness and signals sessions,
  then closes DDL admission, rejects jobs not yet dequeued, and drains the one
  worker-owned transition while sessions close. It drops the catalog runtime
  before cloud_server drops the Membership adapter and stops U4. The remaining
  order is gRPC, Node and Region accessors, lock manager, rfstore, rfengine,
  then kvengine.
- The server exposes connection evidence separately from bounded TPCC catalog
  evidence. Catalog evidence contains only lifecycle, recovery/publication,
  queue/worker, successful INSERT statement/row/mutation and one-participant
  1PC counts, successful fixed-plan check counts, terminal outcome, and
  shutdown counts. INSERT and check evidence advance only after validated
  commit success and contains no SQL, names, IDs, keys, values, or operation
  tokens.
- Gate F2 uses a direct SQLx client and correlates U5 counters with one U4
  measurement epoch. It requires one participant, apply-complete 1PC, zero
  successful 2PC, zero non-Raft internal RPC, zero lease refill, and no TiDB or
  TiProxy process. Its latency phase always uses exactly 16 clients and requires
  point-read P99 below 30ms and commit P99 below 37.7ms.

This is not a general SQL compatibility promise. U6 owns the durable catalog,
canonical TPCC DDL, and its serialized execution/recovery path; U7 owns the
complete TPCC run-statement inventory. Cross-Region or cross-group execution
remains unsupported.

The standalone U6 exit gate is the maintained end-to-end proof for this
surface. `scripts/table-group-m1/tg_m1.py gate-u6-run` must run one PD and one
CSE with zero TiDB and zero TiProxy, prepare 100 warehouses with the literal
`--threads 16`, run all twelve checks, restart CSE, and repeat check plus
complete ownership inspection. The validator rejects any key outside the one
Table Group Region, decode failure, catalog/PD mismatch, 2PC commit, non-Raft
internal execution RPC, post-publication PD refill, OOM event, or owned-process
residue.

The Gate keeps separate resource contracts: SQL retained state is configured
at 768 MiB, the shared block cache is fixed at 6 GiB, CSE's memory-usage limit
is 10 GiB, and process RSS may grow by at most 12 GiB inside the 48-GiB
experiment cgroup. RSS telemetry must cover prepare, standalone check, both
complete key inspections, and post-restart check; the sealed peak must exactly
equal the maximum raw sample.

The TPCC retained-state minimum charges each of 33 admitted connections for
2 MiB SQL, 1 MiB parameters, 16 MiB mutations, and 4 MiB check workspace, then
adds the 1-MiB catalog. The resulting 760 MiB minimum leaves 8 MiB inside the
unchanged 768-MiB ceiling.

U7 may add only the frozen TPCC run-statement plans and operators above these
boundaries. It must use the storage-owned codec, immutable catalog snapshot,
object-safe U4 transaction handle, and existing local-only physical-plan
classes. It must not parse key ownership independently, mutate the rfstore
Registry, acquire Storage/engine/PD/TiKV-client ownership, introduce a remote
fallback, or weaken the one-Region/apply-complete-1PC contract.

The U7 run-plan compiler resolves every required table, column, primary
handle, and secondary index from one immutable U6 catalog `Arc`. A plan keeps
one redacted identity covering schema, membership, metadata, public manifest,
keyspace, Table Group, Region epoch, and Shard facts, plus only closed local
operator and resource metadata. Catalog binding owns no transaction, encoded
key, Storage handle, PD client, exchange, repartition, remote, or 2PC path.

Prepared TPCC run parameters are converted once from MySQL wire values into
the U6 `Datum` types before execution ownership. Signed integers use the exact
descriptor range; Decimal uses TiDB's checked precision, scale, and rounding;
DATETIME is canonical second precision; text is bounded ASCII; and NULL is
accepted only when the descriptor permits it. The exact parameter count and
retained-byte budget are checked before values can enter execution.

Run operators decode rows only with the complete catalog-bound U6 column
descriptor list and exact schema version. Decoding consumes the whole value,
validates NULL and type constraints, and requires the decoded clustered or
hidden-history handle to agree with the row's primary columns. Re-encoding
uses the same descriptors; U7 does not define a second durable row format.

Before any run result reaches the protocol writer, its builder validates the
plan's exact metadata, column count, value type, NULLability, row limit, and
retained-byte limit. Diagnostics expose counts and sizes only, never parameter
or row values. These foundations own no transaction, Storage, PD, routing, or
remote-execution capability.

When TPCC run support is enabled and the Session has selected `tpcc`, explicit
`START TRANSACTION` or `BEGIN` starts one Pessimistic SI U4 transaction. The
TPCC-disabled and U5 fixture profiles remain Optimistic SI. The first
successfully validated run plan installs one immutable catalog identity in the
Session transaction context; every later plan must retain the same identity,
revalidate all catalog dependencies, match the immutable U4 Table Group pin,
and call U4 live locality validation before any Storage access. U4 checks the
current Region, Leader, local store, Shard, and Table Group authority without
refreshing the pin. A determined catalog or locality failure marks the SQL
transaction Failed so only rollback is accepted. An Undetermined locality
result makes the Session terminal and is never replayed or rolled back. Session
close enters an explicit Closing state and makes at most one determined
rollback attempt; an ambiguous cleanup is never retried.

Primary point and bounded batch reads share one statement-owned workspace
bound to the exact run-plan identity, immutable catalog identity, resource
ceiling, and non-zero transaction start timestamp. NO-01's two point inputs
consume the same budget; scalar IN, tuple IN, and StockLevel batches execute
once, encode through `TableGroupKeyCodec`, owner-decode before Storage, sort
and deduplicate encoded keys, then issue each unique `get` through the same U4
transaction snapshot. Request counts and bytes advance only when a Storage
request is actually issued, while returned and decoded bytes remain bounded by
the plan workspace. Rows are decoded only through the complete catalog-bound
`DecodedRow` path, and input-to-unique-row mappings preserve duplicate SQL
inputs without duplicate IO. Any operator error permanently closes that
workspace so a caller cannot partially replay a failed statement. Diagnostics
contain only bounded counts and byte totals.

Pessimistic TPCC updates encode, sort, and deduplicate every lock key through
the same catalog codec, then consume U4's ordered lock-current-value results;
they never issue a snapshot `get` after locking. One transaction-owned
workspace fixes the catalog identity, start timestamp, and first primary key
across statements, and retains at most 180 current rows within the 4-MiB run
budget, including the fixed primary key. Only the nine inventory-approved
UPDATE families may apply checked integer or Decimal assignments. They decode
and re-encode complete rows and reject any primary or secondary-indexed column
change before retaining a Put. The complete mutation count and byte bounds are
validated before the first Put. Successful Put retention is counted
immediately, but replacement current rows become visible only after the whole
batch succeeds. Any lock, decode, assignment, or partial Put failure closes the
workspace and requires transaction rollback; it cannot be replayed.

The U4 boundary structurally classifies only pessimistic lock results; it never
parses source text. A still-present lock after the fixed wait deadline maps to
the redacted MySQL 1205 boundary, and a lock-manager deadlock victim maps to
the redacted MySQL 1213 boundary. Duplicate Insert remains fixed MySQL 1062,
known-invalid parameter/resource/session/catalog failures retain their fixed
classes, and Undetermined remains MySQL 1180 plus a terminal Session. No error
packet includes SQL, parameters, keys, values, Region identity, or wait-chain
data, and none authorizes statement or transaction replay.

TPCC run Inserts complete the frozen orders, new-order, order-line, and history
rows from typed parameters, including the required NULL defaults, then reuse
U6's row, secondary-index, and hidden-history-handle materialization. The U6
entry point independently proves that every supplied handle matches the same
complete row and catalog schema. U7 validates the complete sorted unique
row/index key set, mutation bytes, container workspace, and transaction totals
before acquiring one `should_not_exist` lock batch or retaining the first
Insert. The first acquired key remains the fixed primary across statements.
Only a complete ordered no-value lock result permits Insert retention, and
every successful Insert is counted immediately. A duplicate race, malformed
lock result, or partial Insert closes the workspace and requires rollback, so
no statement replay or partial row/index commit is possible.

Primary range scans exist only for the frozen order-status, delivery, and
StockLevel plans. The storage codec constructs every clustered-handle prefix
or exact 20-order window; callers cannot supply an arbitrary raw range. A
cursor is bound to one unique statement workspace, plan/catalog identity, and
non-zero transaction start timestamp. It enforces the plan's exact prefix,
direction, SQL LIMIT, total-row, page-key, page-byte, and workspace ceilings,
and accepts only strictly ordered in-range pages. Forward continuation is the
shortest raw key strictly after the last row; reverse continuation uses the
last row as the exclusive end. Each returned page exclusively borrows the
workspace and releases its retained decoded-row charge on drop, so another
page cannot overlap it. Any invalid page, stalled continuation, ownership or
snapshot drift, cross-workspace use, decode failure, or resource violation
permanently closes both cursor and workspace and prohibits partial replay.

Ordered secondary-index scans exist only for PA-05, OS-01, OS-02, and OS-04.
PA-05 and OS-01 scan `idx_customer` in ascending order without row lookup;
OS-02 uses the same order with same-snapshot row lookup; OS-04 scans
`idx_order` in reverse with an exact LIMIT 1 and row lookup. The codec owns each
value-prefix range, and ordering is determined by complete encoded index values
and the complete clustered handle, including `c_first` before the handle for
customer-name ties. Every entry must have the expected owner, valid index
value, and handle overlap; every looked-up row must exist, match the handle,
and reproduce all indexed columns. Customer scans admit at most 3,000 entries
and row lookups, while latest-order admits exactly one. Page, byte, request,
decoded, and retained-workspace accounting is checked before overflow, pages
release their retained workspace on drop, and any mismatch or resource error
permanently closes both cursor and workspace.

TPCC run joins and aggregates remain a closed set of four local operators.
NO-01 joins exactly one customer point read with one warehouse point read from
the same primary-read workspace, catalog identity, and non-zero start
timestamp. The second read must carry the exact cumulative two-request
evidence, so neither input can reset resource accounting or come from another
snapshot. Missing input rows preserve inner-join empty-result semantics.

OS-01 counts at most 3,000 entries from its exact index-only customer cursor.
DE-06 retains ten fixed district slots, accepts at most 15 order lines per
district, and performs checked Decimal SUM while preserving SQL NULL for a
group containing only NULL amounts. Both consumers bind every non-empty page
to one catalog, workspace, and start timestamp. The cursor's cumulative
accessed-row count must advance by exactly the consumed page length, which
rejects repeated or skipped non-empty pages before their values can be counted
again.

SL-02 scans only the exact 20-order window and retains at most 300 item IDs.
It sorts and deduplicates those IDs, derives same-warehouse stock handles, and
accepts a stock batch only when every input maps back to the exact encoded
handle in sorted item order on the same catalog and snapshot. Missing stock
rows and NULL predicates follow SQL inner-join comparison semantics; present
rows must reproduce the warehouse/item handle before the threshold COUNT.
Order-line plus stock accesses may not exceed the plan's fixed 600-row bound.

Aggregate state is charged together with the currently retained scan page or
stock batch against the plan's 4-MiB workspace ceiling. Handle construction,
Decimal or integer overflow, cross-workspace/catalog/snapshot input, row or
handle mismatch, page replay, and any partial resource failure poison the
operator. There is no generic join, hash table, spill, remote lookup, or
fallback path.

NewOrder is coordinated as one closed cross-statement state machine over
NO-01 through NO-09. It accepts only the pinned sequence and one line count
from 5 through 15, carries the warehouse, district, customer, current order
ID, item order, and per-line facts across statements, and rejects reordered,
replayed, skipped, or identity-mismatched statements before commit. District
and stock arithmetic consumes the rows already returned by pessimistic lock
acquisition; it never recomputes from a stale snapshot. Complete order,
`idx_order`, new-order, and order-line mutation sets reuse the same fixed
transaction primary and catalog-bound row/index materialization.

The pinned go-tpc client reads and updates stock under the order warehouse
even when an order-line supply warehouse is remote. U7 validates that exact
wire behavior, records the remote flag from the stock update, and separately
requires the final order-line supply warehouse and order `all_local` flag to
agree. All referenced warehouses remain in the same sealed Table Group, so
this compatibility rule does not introduce a remote execution path.

A missing intentional final item returns the exact partial item result and
makes the flow rollback-only, allowing the client's deferred rollback to
release every earlier lock and mutation. Any other incomplete required row,
duplicate order/index key, lock conflict, or partial mutation likewise cannot
reach commit. A successful line-count-N flow requires exactly `8 + N`
statements and exactly `4 + 2N` unique lock obligations and mutations; Session
accepts only one-participant apply-complete strict-1PC evidence.

Payment is the second closed cross-statement coordinator flow and accepts only
PA-01 through PA-10 in the pinned go-tpc order. It carries the payment
warehouse/district/amount, selected customer identity, credit class, current
customer data, and the two history names across statements. The ID branch
selects the supplied customer directly. The last-name branch consumes the
complete ascending `idx_customer` result, uses the ordered lower-middle entry
`(count + 1) / 2 - 1`, and requires the following customer lock statement to
name that exact customer. Local and same-Table-Group remote customers share
the same local execution path.

District, warehouse, and customer Decimal arithmetic uses current rows returned
by pessimistic lock acquisition. The bad-credit branch additionally requires
PA-07's declared point read to match the `c_data` captured from the current
locked PA-06 row before accepting the client's replacement, which prevents a
stale post-wait snapshot value from overwriting newer data. Replacement
`c_data` is bounded to 500 bytes; the good-credit branch preserves existing
data. History data is exactly the two names right-aligned to ten bytes with
four spaces between them, and the hidden history row plus both indexes reuse
U6 materialization. A successful branch has exactly seven to nine statements
and six unique lock obligations/mutations: district, warehouse, customer,
history row, and two history indexes. Session accepts only one-participant
apply-complete strict-1PC evidence; every missing row, parameter drift,
conflict, reordered branch, stale customer data, or partial mutation requires
rollback and cannot reach commit.

OrderStatus is the first read-only closed coordinator flow. The ID branch is
exactly OS-03 through OS-05; the last-name branch is exactly OS-01, OS-02,
OS-04, and OS-05. OS-01 streams a bounded index-only customer count, and OS-02
must return the same count from the same immutable transaction start timestamp
while looking up each complete customer row. Selection uses the full ascending
`idx_customer` order, including `c_first` and complete handle tie-breaking, and
the lower-middle formula `(count + 1) / 2 - 1`. OS-04 must name that exact
customer or the ID-branch customer.

OS-04 reverse-scans `idx_order` with exact LIMIT 1, validates the indexed row,
and preserves nullable carrier and entry fields. OS-05 then forward-scans the
exact clustered order-line prefix and returns zero through 15 rows in primary
handle order, preserving nullable result columns; a 16th row is a resource
violation. The coordinator fixes the non-zero U4 start timestamp on its first
statement and rejects cross-statement snapshot drift before another IO. A
successful branch uses exactly three or four statements, leaves the current-
value workspace empty, acquires no lock, retains no mutation, and accepts only
read-only zero-participant commit evidence. Missing customer or latest order,
count/scan disagreement, parameter drift, reordered statements, corrupt
row/index data, or resource overflow cannot reach commit.

Delivery is one closed DE-01 through DE-07 coordinator flow. It probes
districts 1 through 10 in ascending order and retains an exact ten-slot order
array; an empty district keeps order ID zero only as the pinned client's later
tuple placeholder. A found DE-01 row is locked with its complete current value
before it is returned. DE-02 may Delete only those already locked, still-
present `new_order` rows. No generic Delete surface or unlocked mutation is
exposed.

DE-03 locks and updates only the found order rows. DE-04 reads exactly the ten
client tuples on the immutable transaction snapshot, rejects a missing found
order or a row for a zero placeholder, and binds each customer to its district.
DE-05 scans at most 15 order lines for each found order, then locks and updates
the complete current rows. DE-06 independently scans the same snapshot ranges
and retains at most ten checked Decimal sums; a found order without lines keeps
the client's zero amount. DE-07 must visit found districts in ascending order
with the exact customer and amount, and computes balance/delivery-count changes
from the lock-returned current customer row.

A successful Delivery uses exactly `15 + found_orders` statements and
`3 * found_orders + order_lines` unique lock obligations and mutations. The
maximum is 25 statements and 180 keys. An all-empty Delivery is read only and
accepts only zero-participant evidence; every non-empty Delivery accepts only
one-participant apply-complete strict-1PC evidence. Tuple drift, reordered
districts or customers, missing current rows, range overflow, lock conflict,
partial mutation, or start-timestamp drift cannot reach commit and requires
rollback.

StockLevel is the second read-only closed coordinator flow and accepts exactly
SL-01 followed by SL-02. SL-01 point-reads the district and fixes its positive
`d_next_o_id`, warehouse, district, catalog identity, and non-zero U4 start
timestamp. SL-02 must repeat that order ID in both upper-bound parameters and
the same warehouse in the stock predicate before it may issue a scan.

SL-02 scans only the codec-owned half-open window `[d_next_o_id - 20,
d_next_o_id)`, admits at most 15 order lines per order and 300 total, sorts and
deduplicates item IDs, then batch-reads only same-warehouse stock handles on the
same transaction snapshot. Missing stock rows preserve inner-join semantics;
only non-NULL quantities strictly below the client threshold contribute to the
checked COUNT. Empty windows return zero. Success requires exactly two
statements, no current-value workspace, locks, or mutations, and read-only
zero-participant commit evidence. A missing district, wrong exact hint or plan,
parameter repetition drift, invalid threshold, malformed row, resource
overflow, or snapshot drift cannot reach commit.

### 5.2 cloud_worker lifecycle

cloud_worker intentionally uses a split runtime model.
It builds separate Tokio runtimes for heavy work and HTTP serving.
This prevents request parsing from being blocked by long-running tasks.

High-level sequence (simplified):
1) Build worker-server runtime for heavy tasks.
2) Build hyper-server runtime for HTTP handling.
3) Initialize DFS client and local cache directories.
4) Initialize security manager and master key.
5) Create background managers (load data, native BR, txn chunk, IA GC).
6) Create worker limiter and memory limiter.
7) Optionally start replication_worker.
8) Build server context and start HTTP and gRPC endpoints.
9) Start schema manager and remote compaction registration.

Shutdown principles:
- Use a central controller to stop background loops.
- Stop replication_worker and join its threads cleanly.
- Close runtimes after pending tasks finish or time out.

## 6. Data model and metadata contracts

The cloud engine stack relies on a small set of shared data concepts.
Most cross-component invariants reduce to consistency of these concepts.

Key concepts:
- Region: PD-level metadata for a key range and Raft group.
- Shard: kvengine unit of storage, mapped 1:1 with a region.
- Peer: local replica of a region in rfstore.
- ChangeSet: deterministic metadata update applied across replicas.
- WAL epoch: rfengine rotation unit for durability and compaction.
- Keyspace: logical key prefix that isolates ranges and metadata.

Important mapping invariants:
- A region maps to exactly one shard, and vice versa.
- Peer storage uses rfengine for Raft state and kvengine for user data.
- ChangeSets must apply in the same order on all replicas.
- Keyspace IDs are part of the metadata state used by backup and replication.

Sequencing model inside kvengine:
- write_sequence tracks applied Raft index for WriteBatch data.
- meta_seq tracks applied Raft index for ChangeSets.
- meta_seq can lag write_sequence because ChangeSets are applied by workers.
- base_version and SnapVersion prevent version regressions during split/merge.
- Apply may pause when pending ChangeSets would make metadata inconsistent.

Why these contracts exist:
- They allow deterministic metadata replay across replicas.
- They allow rfengine and kvengine to evolve without cross-contamination.
- They enable safe backup, restore, and CDC over multiple stores.

## 7. Write path and Raft pipeline

The write path is where most cross-component correctness guarantees live.
The sequence below is simplified but captures the critical ordering points.

### 7.1 End-to-end write path

1) Client sends a gRPC request to cloud_server.
2) cloud_server validates headers and routes to the rfstore router.
3) rfstore checks epoch and peer identity before proposing.
4) Peer FSM builds a Raft proposal and submits it to raft-rs.
5) Raft ready is handled by the Raft worker.
6) IO worker persists write batches to rfengine WAL.
7) rfstore notifies peers of persistence and advances apply pipeline.
8) Apply workers apply committed entries to kvengine.
9) kvengine updates memtables and metadata in deterministic order.

Why the IO worker is separate:
- Raft ready handling must not block on disk IO.
- Batching allows large write amplification reductions.
- Persisted callbacks preserve the invariant that apply follows durability.

### 7.2 Preprocess and apply ordering

rfstore introduces a preprocess stage before apply.
The preprocess stage updates metadata needed for apply correctness.
This is especially important when apply workers are slow or lagging.

Why preprocess exists:
- Metadata used for routing and validation must stay ahead of apply state.
- Split and merge decisions depend on region metadata staying monotonic.
- It avoids applying a ChangeSet to an unexpected shard state.

### 7.3 ChangeSets and deterministic metadata

kvengine cannot perform background IO unilaterally.
Every flush, compaction, or conversion that changes metadata must be packaged
as a ChangeSet and replicated through Raft.

Why ChangeSets are required:
- Background IO results must be consistent across replicas.
- Replicas may flush or compact at different times or not at all.
- ChangeSets ensure all replicas converge on the same file layout.

### 7.4 Custom Raft log encoding

rfstore uses a custom log encoding to reduce overhead and preserve ordering.
The encoding is optimized for rfengine write batches and deterministic replay.

Why this design exists:
- It avoids protobuf overhead in the hot path.
- It keeps raft log structure stable across versions of dependencies.
- It provides a predictable mapping between log entries and rfengine batches.

## 8. Read path and coprocessor execution

The read path balances latency and consistency with multiple mechanisms.
This section focuses on the non-obvious ordering and safety points.

### 8.1 Local read vs read index

rfstore supports leader lease reads when the lease is valid.
If the lease is invalid or uncertain, a read index request is used.
The read index flow ensures linearizability by consulting Raft quorum.

Why two paths exist:
- Leader lease reads avoid Raft round-trips for low latency.
- Read index provides safety when lease confidence is low.
- The combination offers high performance without sacrificing correctness.

### 8.2 Read pools and isolation

cloud_server isolates read execution through a dedicated read pool.
The read pool can be backed by a Tokio or Yatp runtime.
This avoids blocking gRPC threads with storage IO.

Why this matters:
- Read amplification and scan workloads can stall if not isolated.
- The read pool improves tail latency under load.

Transactional point gets normally execute synchronous value reads on the
request executor after snapshot acquisition. Operators whose point gets can
block on disk or object-store IO can set `storage.enable-get-in-read-pool` to
route that value-read stage through the storage read pool, matching the
isolation used by batched gets. Snapshot acquisition remains on the request
executor, and asynchronous snapshots continue to use the read pool regardless
of this option.

Keyspace fairness and admission:
- Keyspace fairness is a Yatp read-pool feature. Do not enable it with the Tokio
  read pool unless that runtime grows an equivalent custom queue and accounting
  path.
- The implementation entry point is `components/tikv_util/src/yatp_pool/mod.rs`.
  `YatpPoolBuilder::build_keyspace_fair_pool` installs a custom Yatp queue,
  `YatpKeyspaceFairQueue` routes tasks by keyspace, and
  `MultiLevelInnerQueue` preserves Yatp-style multilevel priority inside one
  selected keyspace.
- `YatpKeyspaceFairQueue` wraps `tikv_util::fairness::MultiGroupFairQueue`.
  Virtual time is measured in microseconds and is charged by the read-pool
  execution path, not by queue pop itself.
- The shared fairness utilities in `tikv_util::fairness` provide bounded
  scheduler consistency, not strict linearizability. `len()` is a progress hint:
  after a `push` returns, or after the producer notifies using that return as the
  boundary, later pops should not report empty while that task remains
  unpopped. A `pop` racing with an in-progress `push` is allowed to see no ready
  task.
- `FairRegistry` and `MultiGroupFairQueue` are designed for a small or moderate
  number of mostly stable groups, such as active keyspaces. Group creation and
  cleanup take the registry write lock and should remain rare; per-task or
  high-churn group keys are a poor fit.
- Per-keyspace read-pool metrics are disabled by default. When
  `readpool.unified.enable-yatp-keyspace-metrics` is enabled and the keyspace-fair
  YATP queue is in use, the fair queue reports a histogram of each keyspace
  queue length observed when tasks enter the queue, plus a periodically
  refreshed gauge for the current number of keyspace groups.
- The `yatp-sim` developer tool and its configuration and report contracts are
  documented in [`tools/yatp-sim/README.md`](tools/yatp-sim/README.md). It runs
  controlled workloads against the keyspace-fair or regular multilevel YATP
  queue and uses `KeyspaceMetrics` for internal scheduler measurements. Its
  global CPU modes use the production fair controller or legacy token handle;
  keep every fair scenario paired with an otherwise identical legacy scenario.
- CPU token bucket capacity is based on `cpu-throttle.burst-window`, while the
  sustainable refill quantum is based on `refill-interval`. Retry paths must
  use the exhausted bucket's absolute next-refill deadline so waiters on the
  same bucket naturally share a timer boundary.
- `ObserveReadPoolTaskFuture` installs a poll-scoped cooperative-reschedule
  context whenever keyspace fairness is enabled. This rollout policy is kept at
  the read-pool boundary; read-path helpers inspect only whether the context
  exists. The context starts at the beginning of each `Future::poll`, is
  discarded whenever that poll returns, and is rebuilt after `Pending`.
  Deadline-bypassed tasks therefore still receive wall-time rescheduling even
  without a fair-CPU permit, while fairness-disabled tasks, Tokio read pools,
  and standalone remote-coprocessor execution do not.
- `tikv_util::task_reschedule` owns only the poll's fixed three-millisecond
  wall-time slice. Its context contains only `poll_started_at`, and its helper
  performs a work-conserving Yatp reschedule when that slice expires. It does
  not own a shared work counter or a forced-check/reset policy; each loop owns
  the cadence at which it calls the helper.
- Fair-CPU accounting is independent of wall-time rescheduling.
  `tikv_util::yatp_pool::yield_if_fair_cpu_exhausted` consumes actual thread CPU
  from the active permit and returns a task with exhausted tokens to the fair
  scheduler. Explicit fair-CPU checkpoints are rate-limited to once per
  millisecond before reading the thread CPU clock or touching the shared token
  bucket. `tikv_util::cooperative_checkpoint` checks fair-CPU first. If that
  check yields, it ends the safe point so the cached timestamp is not reused
  after the await; otherwise the wall-time check reuses the same lazily sampled
  monotonic instant. Each safe point therefore performs at most one scheduling
  action. `FairCpuGuard` bypasses the rate limit and charges any CPU used after
  the last completed checkpoint when a dispatch ends, including when wall-time
  rescheduling makes the current poll return `Pending`.
- The wall-time and fair-CPU helpers are independently inert when their own
  contexts are absent. `RangesScanner` explicitly falls back to its original
  three-millisecond / 32-key checker when neither new context is active,
  preserving Tokio, remote-coprocessor, Analyze/Checksum, and other legacy
  coprocessor behavior.
- Upper storage traits expose snapshot locality as `is_snapshot_sync`; they do
  not fold scheduling policy into that capability. Point reads and scanner
  construction use async implementations only for non-local snapshots.
  Scanner iteration also uses its async implementation when cooperative safe
  points are active, because bottom-level physical-entry checkpoints are not
  present in its synchronous counterpart.
- Each potentially long loop owns a local counter appropriate to its work:
  BatchGet checks between configured key batches, KV Scan and coprocessor range
  loops check between repeated calls, and executor checkpoints cover CPU work
  performed after scanning. These counters do not share or reset one another.
  `CloudStoreScanner` also checkpoints while its initialization scans lock
  entries and while `next_inner` skips bottom-level MVCC entries, so neither
  loop can hide arbitrarily long physical scans inside one upper `next` call.
  Physical lock/write entry deltas are accounted exactly once. A single engine
  iterator operation or lock-value parse remains non-interruptible and is
  charged at the next safe boundary.
- Storage exposes online cadences for the range loop (32 operations), BatchGet
  loop (32 keys), and bottom CloudStore cooperative checks (512 iterator
  entries). A request snapshots all three values at its start. All three
  cadences invoke both independent helpers. Zero disables only the checkpoint
  owned by that setting.

### 8.3 Remote coprocessor execution

cloud_worker can execute coprocessor requests remotely.
It provides an HTTP path and an optional gRPC delegate path.

Why remote cop exists:
- It isolates heavy compute from core CSE threads.
- It allows scaling compute independently from storage capacity.
- It can be deployed where dependencies and caches are better suited.

## 9. Background IO, ChangeSets, and determinism

Most performance-critical work happens in background IO.
The key design constraint is determinism across replicas.

### 9.1 Flush and compaction pipeline

kvengine flushes memtables into L0 tables and compacts across levels.
These operations produce ChangeSets that describe the metadata changes.

Why this design exists:
- Different replicas may flush at different times.
- Compaction decisions can differ by local resource pressure.
- ChangeSets make the outcome deterministic and replayable.

### 9.2 Remote compaction

Remote compaction is initiated by stores but executed by cloud_worker.
The worker uses DFS and local caches to produce compaction outputs.
The resulting ChangeSet is replicated through Raft for all replicas.

Why remote compaction exists:
- It offloads heavy IO and CPU from CSE nodes.
- It allows tighter control over resource usage and scheduling.
- It makes compaction output portable across replicas.

### 9.3 Storage class and infrequent-access (IA)

kvengine supports storage classes and an IA tier.
cloud_worker runs local GC for IA segments when enabled.

Why IA exists:
- It reduces cost by migrating cold data to cheaper storage.
- It allows policy-based control over storage tiers.
- It requires careful coordination to avoid breaking key ranges.

### 9.4 Schema files and columnar metadata

Columnar data is managed through schema files stored in DFS.
Schema manager in cloud_worker coordinates schema propagation.

Why schema manager exists:
- Columnar readers need consistent schema metadata across nodes.
- Schema files are not easily reconstructed from local state.
- Coordinating through the worker simplifies deployment and caching.

## 10. Snapshot, split/merge, and restore semantics

Snapshots and topology changes span rfstore, rfengine, and kvengine.
The ordering of metadata updates is critical for correctness.

### 10.1 Snapshot creation and application

rfstore snapshots embed kvengine ChangeSet data.
rfengine snapshots provide Raft log state for recovery and backup.

Why this matters:
- Snapshot data must align with the Raft state and shard metadata.
- Applying snapshots out of order can corrupt shard layout.

### 10.2 Split and merge safety

Splits and merges are coordinated through Raft proposals.
rfstore tracks dependents to prevent unsafe truncation or destruction.
merged_engine must also respect split ordering during replay: a split-created
child may not enter replay from origin WAL alone and must wait until parent
split preprocessing has written the child's merged bootstrap.

Why dependents are necessary:
- After a split, the parent log must be retained until child data is safe.
- Merges require coordinating state across regions to avoid data loss.

### 10.3 Restore interactions

Restore flows rehydrate rfengine state and kvengine shards.
Keyspace restores align backup shards with live region topology.

Why alignment is required:
- Keyspace ranges use prefixes that change key ordering.
- Restored shards must match current region boundaries to avoid gaps.

## 11. Storage engines deep dive

This section describes the design of each engine component.
It emphasizes why the structure looks the way it does.

### 11.1 rfengine

Mental model:
- In-memory per-peer state is authoritative after recovery.
- WAL stores write batches in epoch-rotated files.
- WAL is compacted into immutable rlog files and a manifest.
- Optional DFS worker uploads WAL chunks and snapshots to object storage.

Key design choices:
- Separate apply and persist stages allow async IO without losing ordering.
- Epoch rotation is bounded by compaction lag to avoid overwrites.
- Manifest change sets preserve recoverability across compaction cycles.

Durability tiers:
- Sync WAL is authoritative and may live in wal_sync_dir when configured.
- Async WAL writes feed the DFS worker and can be rebuilt from sync WAL.
- Double writing (wal_secondary_dir) provides a second sync WAL location.

Why WAL plus rlog:
- WAL is optimized for sequential writes and short retention.
- rlog files provide compact, long-term storage per peer.
- The manifest ties rlog files together in a consistent timeline.

Remote durability and backup:
- WAL chunks are uploaded to object storage in epoch slices.
- Snapshots are only marked complete after WAL uploads finish.
- Snapshot rlog objects are uploaded last to prevent partial visibility.

Failure behavior highlights:
- The sync WAL is authoritative if async WAL is corrupted.
- Corruption in a non-last WAL file is fatal to protect correctness.
- Compaction lag triggers throttling to avoid WAL overwrite.

### 11.2 kvengine

Mental model:
- Each shard owns an LSM tree for a specific key range.
- Metadata changes are applied via ChangeSets in Raft order.
- Background IO is the primary producer of ChangeSets.

Key design choices:
- ChangeSets make background work deterministic across replicas.
- Shard versions and sequences prevent stale metadata from applying.
- SnapVersion pairs (base_version, data_sequence) track snapshot safety.

Row store and columnar store:
- Row store is the default MVCC path.
- Columnar data relies on schema files stored in DFS.
- Columnar and row paths share ChangeSet semantics for determinism.

Vector index and FTS:
- Vector and FTS features are built as pipeline stages in kvengine.
- Their metadata is also governed by ChangeSets to preserve ordering.

Storage class and DFS:
- DFS integration requires careful caching and IO scheduling.
- IA tiering relies on shard properties and coordinated GC.

### 11.3 merged_engine

Mental model:
- A synthetic store that replays WAL from multiple upstream stores.
- Uses rfengine for Raft logs and kvengine for applied state.
- Does not participate in Raft; commit is inferred by observation.

Key design choices:
- RegionProgress tracks log entries and commit index via counters.
- Commit advances when the same log index appears across stores (quorum).
- Manifest persists uncommitted entries to survive crashes.

Why this design exists:
- CDC requires a unified view of committed data.
- Running a new Raft cluster would be costly and redundant.
- The commit heuristic is a pragmatic tradeoff for operational CDC.

Recovery behavior:
- When manifest progress exists, merged rfengine is the source of truth.
- When progress is missing, recovery rebuilds from backups and WAL chunks.
- Tombstone regions are delayed until dependents are removed.

## 12. Cloud worker subsystems

cloud_worker is intentionally broad in scope.
This section maps the subsystems and their design constraints.

Cross-cutting controls:
- Worker limiter throttles concurrency globally and per keyspace.
- Memory limiter protects against snapshot and compaction spikes.
- These controls are enforced before heavy work is scheduled.

### 12.1 Remote coprocessor

- Handles coprocessor requests via HTTP and optional gRPC delegate.
- Uses its own runtime and caching to avoid interfering with CSE nodes.
- Enforces concurrency and memory limits before heavy processing.

Design rationale:
- Coprocessor workloads are compute heavy and bursty.
- Isolating them prevents CSE nodes from tail-latency spikes.

### 12.2 Load data ingestion

- Manages load data tasks and checkpointed progress.
- Persists state locally to survive restarts.

Design rationale:
- Load data tasks can be long-running and require resumability.

### 12.3 Native backup and restore

- Hosts native_br as a long-running background manager.
- Periodically reloads native_br config without full restart.

Design rationale:
- Backup and restore are operational workflows that should be isolated.

### 12.4 Schema manager

- Coordinates columnar schema files across stores and object storage.
- Uses local cache directories to reduce object storage traffic.

Design rationale:
- Schema files must be consistent and fast to access.

### 12.5 Transaction chunk handler

- Handles transaction chunk file creation for file-based transactions.
- Integrates with DFS and local caching.

Design rationale:
- Large transaction artifacts should not block CSE node resources.

### 12.6 Replication worker integration

- cloud_worker can start replication_worker as a subsystem.
- This keeps CDC capture close to other offloaded services.

Design rationale:
- CDC has distinct runtime and IO patterns that are not a good fit for stores.

### 12.7 Local GC for IA

- Performs local GC for IA segments when enabled.
- Tied to remote cop enablement and data_dir configuration.
- Keeps live IA table meta files out of local GC while referenced, and removes
  not-live IA table meta files according to `local_file_gc_timeout`.

Design rationale:
- IA GC is only needed when IA tiering is active and remote cop is enabled.

## 13. Native backup and restore (native_br)

native_br orchestrates backup and restore with a strong focus on correctness.
It is conservative about time boundaries and failure tolerance.

### 13.1 Lightweight backup flow

High-level sequence:
1) Get backup_ts from PD TSO to anchor time consistency.
2) Fan out store backup requests via /rfengine/backup.
3) Back up keyspace metadata from PD/etcd as raw key-values.
4) Write ClusterBackupMeta to object storage.
5) Update GC service safe point after successful backup.

Why it is designed this way:
- Using PD TSO ensures a cluster-wide consistent time boundary.
- Safe point update after success avoids blocking GC on failed backups.
- Raw KV backup avoids tight coupling to PD metadata formats.

### 13.2 WAL and snapshot artifacts

Artifacts stored in object storage:
- Store snapshots and rlog objects for rfengine.
- WAL chunks per epoch, with a last-chunk marker when complete.
- Backup metadata describing stores and keyspace sizes.

Design rationale:
- WAL chunks provide incremental capture without full snapshots.
- Snapshot markers ensure restore does not see partial data.

### 13.3 Online WAL chunk fallback

native_br can request tail WAL chunks directly from stores.
This compensates for WAL chunks not yet uploaded to object storage.

Why this matters:
- Backup time windows are tight and WAL upload can lag.
- Online chunk fetch prevents a restore gap at the newest epoch.

### 13.4 Keyspace restore

Keyspace restore is the most complex flow.
It aligns backup shards to live region ranges and applies snapshots safely.

Key reasons for the design:
- Keyspace prefixing changes range boundaries and ordering.
- Existing cluster topology must be reshaped to match restored ranges.
- Lock resolution and consistency checks avoid silent data loss.
- Backup-side preprocessing is intentionally stricter than online replay:
  `restore_shard` raft entries are rejected during native BR keyspace-restore
  preprocessing because that scene updates metadata only and does not
  materialize snapshot tables locally.
- If such an entry appears in the preprocessing range, restore fails fast and
  the caller must retry with another backup rather than risking empty restore
  snapshots.

### 13.5 Error tolerance and missing stores

native_br allows a limited number of missing stores.
The backup metadata records tolerated missing stores explicitly.

Why this is allowed:
- Large clusters often have transiently unavailable stores.
- Strict failure would block backup progress unnecessarily.

## 14. Replication worker and CDC architecture

replication_worker provides CDC by replaying WAL into a synthetic store.
It behaves like a CDC capture and manages keyspaces and changefeeds.

### 14.1 Keyspace lifecycle

Add keyspace (simplified):
1) Validate TiCDC endpoint readiness for the keyspace.
2) Pause meta pack compaction to avoid racing with shard preparation.
3) Prepare shard metadata twice to reduce WAL race windows.
4) Load shards into merged_engine and persist keyspace state.
5) Start reporting regions to the keyspace PD.

Remove keyspace (simplified):
1) Reject if changefeeds still exist.
2) Unregister from safepoint management.
3) Remove regions and drop manifest state.
4) Tear down PD and TiCDC services if in Kubernetes mode.

Why the double preparation exists:
- rfengine continues to append WAL during keyspace add.
- A second pass reduces the risk of missing updates between stages.

### 14.2 WAL ingestion and sync

- WAL targets are fetched from stores or object storage.
- Store progress must be monotonic; mismatches are fatal.
- Sync applies committed entries to kvengine via merged_engine.

Why this design exists:
- CDC must preserve ordering and avoid data gaps.
- Monotonic progress is the only safe signal without Raft.

### 14.3 Apply observer and resolved-ts

- Apply observer converts applied write batches into CDC events.
- Lock scanning builds the resolver state for resolved-ts.
- resolved-ts only advances when regions are synced and lock scans complete.

Why these checks exist:
- TiCDC requires strict ordering for resolved-ts and event delivery.
- Advancing resolved-ts early can violate CDC correctness guarantees.

Resolved-ts timing detail:
- last_update_ts advances only after merged_engine has applied a full target.
- resolved-ts is derived from last_update_ts, not wall clock time.
- region_is_synced gates emission to avoid outrunning WAL replay.

Apply observer flush boundary:
- Flushing before scans avoids duplicate events and lock mis-ordering.
- It creates a clean boundary between historical scans and new applies.

### 14.4 Safepoint management

- replication_worker maintains per-changefeed service safepoints.
- It updates keyspace safepoints to prevent GC from removing needed data.

Why this is required:
- CDC needs historical data until changefeeds have safely advanced.

## 15. Cross-component invariants and ordering rules

These rules are the primary guardrails for correctness.
Breaking one almost always leads to data divergence or CDC corruption.

Raft and apply invariants:
- applied_index and last_preprocessed_index must be monotonic per peer.
- RegionEpoch must never move backward.
- Read index responses must preserve proposal order.

Table Group local transaction invariants:
- PD is the authority, the persisted `RegionLocalState` mirror is durable
  protection, and the Registry is only the bounded applied consumer snapshot.
- A legacy group normalizes to fragment zero and retains version-one keys. A
  partitioned group encodes the fragment before every catalog, row, and index
  family in version two. Each immutable transaction pin owns exactly one
  fragment Region; catalog transitions additionally require fragment zero.
- Capacity admission is independent from split protection. One leader
  heartbeat produces data, retained-log, request-rate, write-rate, snapshot,
  and recovery-time dimensions together. Rate normalization uses the monotonic
  interval between heartbeat observations, including subsecond intervals;
  first, zero-length, nonmonotonic, partial, stale, or invalid samples never
  admit a transaction.
- Every local transaction uses one immutable Region/Shard/pin snapshot and
  revalidates authority, metadata version, epoch, range, Leader peer, and
  local store before each persistent submission. Pins are never refreshed in
  place and never route through a remote Region lookup.
- Table Group binding `conf_ver` is observed status, not metadata. A transient
  mismatch during peer movement revokes readiness but may recover only after
  an exact newer PD snapshot matches the live Region; Region `version`
  mismatches remain structural.
- A PREPARED catalog-transition pin is a separate capability from the ordinary
  Ready pin. It must continue to match the exact operation digest, metadata and
  membership versions, durable base mirror, authority generation, capacity,
  Region/Shard, and Leader facts. It never admits row or index families.
- Strict 1PC success is accepted only after persistence and apply complete.
  Undetermined results are terminal and must not be retried or cleaned up by
  a caller that cannot know whether the entry applied.
- Under the explicit process-local ownership prototype, transaction starts,
  local-lock reads, and exact 1PC commits consume one shared monotonic cursor
  over the prefetched PD timestamp values. The commit value is allocated only
  after the mutation journal is frozen, so a later begin is always greater
  than an applied commit. Only the crate-private local-1PC command marker may
  ignore the store-global concurrency max-ts; ordinary 1PC and async-commit
  requests retain the standard max-ts calculation and fallback behavior.

rfengine invariants:
- WAL epochs only overwrite after compaction has advanced.
- TRUNCATE_ALL_INDEX marks tombstone peers and must not be reused.
- Dependent tracking must gate truncation and destruction.

kvengine invariants:
- ChangeSets must be applied in strict sequence order.
- meta_seq must not move backward or skip ahead of change sets.
- SnapVersion for memtables must be monotonically increasing per shard.
- `txn_types::Key::from_raw` must receive outer/raw keys. Do not pass
  `kvengine::table::InnerKey`, `OwnedInnerKey`, or inner-key iterator bytes to
  it unless the correct outer key has first been reconstructed.

merged_engine invariants:
- Store progress must be monotonic across epochs and offsets.
- commit_index must never be less than synced_index.
- Tombstone or uninitialized regions must never be applied.

CDC invariants:
- resolved-ts must not advance past synced regions.
- Event feed initialization must flush apply observer before scans.
- CDC event rows and CDC lock accounting must use TiKV raw outer keys; in API
  v2, those keys include the keyspace prefix. Observed ranges, downstream
  filtering, and `Delegate.lock_tracker` must not use stripped
  `kvengine::table::InnerKey` bytes unless they have first been reconstructed
  back into the correct outer key.

## 16. Failure modes and recovery playbook

This section lists common failure modes and what they usually imply.
It is not exhaustive, but it highlights the most operationally relevant ones.

rfengine failures:
- WAL corruption in non-last file implies storage corruption or mis-rotation.
- Async WAL corruption is tolerated; sync WAL is authoritative.
- Persistent compaction lag leads to WAL write throttling.

kvengine failures:
- ChangeSet apply errors usually indicate stale metadata or version mismatch.
- Unexpected shard ranges imply split/merge ordering issues.

rfstore failures:
- Epoch mismatch errors indicate stale region metadata or reconfiguration.
- Snapshot apply stalls often involve dependents or pending apply states.

native_br failures:
- Missing stores beyond tolerance should halt backup or restore.
- Keyspace restore failures often relate to range alignment or locks.

replication_worker failures:
- StoreProgressMismatch indicates WAL ordering or duplication bugs.
- resolved-ts stalls imply missing sync progress or resolver state.

General recovery guidance:
- Prefer inspecting manifest and progress metadata before manual cleanup.
- Avoid deleting rfengine or kvengine files without understanding dependencies.
- Validate object storage consistency before running restore or CDC catch-up.

## 17. Observability and operational signals

Operational safety depends on the right signals at the right layers.
The component MAINTAINER_GUIDEs contain metric lists; this section focuses on intent.

Key rfengine signals:
- WAL compaction lag and throttling time indicate IO pressure.
- Snapshot upload duration indicates object storage health.

Key rfstore signals:
- Apply worker queue size indicates apply lag.
- Raft ready batching and persistence timing indicate IO pressure.
- `tikv_rfstore_router_raft_message_dropped_total{type=full}` indicates pressure in the
  main router -> raft worker queue when raft-message backlog is being bounded.

Key kvengine signals:
- Flush and compaction queue sizes indicate background IO backpressure.
- Columnar and vector pipeline metrics indicate analytics pressure.

Key replication_worker signals:
- WAL sync lag and store progress mismatch counts.
- resolved-ts advancement rate and blocked registrations.

Key embedded SQL signals:
- `tikv_embedded_sql_operations_total` uses only fixed phase/outcome labels.
- `tikv_embedded_sql_duration_seconds` records fixed parse, bind, catalog-bound
  local-plan, lock, read, execute, and commit phase latency. The `plan` sample
  covers `LocalTpccPlan` compilation rather than only the generic optimizer.
- `tikv_embedded_sql_active_connections` reports current admitted sockets.
- `tikv_embedded_sql_transaction_transitions_total` records only fixed
  destination states.
- `tikv_embedded_sql_tpcc_run_transactions_total` and
  `tikv_embedded_sql_tpcc_run_statements_total` use only the five transaction
  classes, exact 63 statement IDs, and fixed outcomes.
- `tikv_embedded_sql_tpcc_run_plans_total`,
  `tikv_embedded_sql_tpcc_run_accesses_total`,
  `tikv_embedded_sql_tpcc_run_locks_total`,
  `tikv_embedded_sql_tpcc_run_mutations_total`, and
  `tikv_embedded_sql_tpcc_run_proofs_total` classify only closed local-plan,
  access, lock, mutation, catalog/group/locality/apply/cleanup dimensions.
- `tikv_embedded_sql_tpcc_run_commits_total` correlates zero-participant
  read-only and one-participant apply-complete strict-1PC success. Successful
  2PC remains absent by construction and must also remain zero in U4 evidence.
- The process-scoped evidence snapshot contains only bounded counters for
  connection, prepare, execution, point-read, write, commit, rollback, error,
  active-connection, TPCC statement/transaction, participant, 1PC/2PC, apply,
  cleanup, timeout, deadlock, disconnect, and Undetermined state. Saturation or
  inconsistent active counts set `invalid`; snapshots are monotonic for one
  server lifetime and are never reset in place.
- U7 evidence is correlated with the independent U4 measurement snapshot for
  participant, 1PC/2PC, non-Raft internal RPC, lease-refill, commit, rollback,
  and bounded latency counts. Missing, reset, overflowed, or inconsistent
  observations invalidate a measurement rather than being inferred.

Status server usage:
- Use status endpoints for runtime profiling, metrics, and diagnostics.
- Keep status access gated by security configuration.

## 18. Change management guidance

When you change one component, ask how it affects the others.
Small local changes often have hidden cross-component consequences.

General guidance:
- Update component MAINTAINER_GUIDE and this guide for any invariant changes.
- Preserve ordering between persistence, apply, and metadata updates.
- Treat ChangeSet encoding and Raft log encoding as stable interfaces.

Specific cautions:
- rfengine WAL format changes require explicit versioning and tooling updates.
- merged_engine commit heuristics are CDC correctness boundaries.
- native_br backup metadata format changes must preserve backward compatibility.
- cloud_worker runtime changes can alter load-shedding behavior.
- Embedded SQL changes must preserve loopback validation, admission-before-
  spawn, validate-before-retain parameters, fixed error text, redaction, the
  U4-only execution dependency, and SQL-before-U4 shutdown ordering. Legacy
  TPCC U6/U7 gates remain fixed at exactly 16 workers. The Sysbench successor
  profile permits exactly 16 or 32 benchmark clients while capping U4 at 32;
  both catalog profiles admit at most 33 sessions and reject the 34th socket.
- txn-file admission is split between a scheduler fast path and an authoritative
  `TxnFileCommand::process_prewrite` check; preserve same-`start_ts`
  merge/update semantics, keep txn-file prewrite flow-controlled, and keep
  rollback /
  check-txn-status / resolve-lock / resolve-lock-lite cleanup paths
  unblocked for existing txn-file locks.
- Non-prewrite txn-file commands compare the build-time optional txn-file
  snapshot with the process-time snapshot before emitting `WriteData.txn_file`.
  When present, the command snapshot starts from live txn-file lock metadata:
  `lock_val_prefix` is set and `user_meta` stays empty so the snapshot is still
  classified as locked. Finalizing paths such as commit, rollback, and expired
  check-txn-status convert that same snapshot into committed or rolled-back
  metadata by setting `user_meta` and clearing `lock_val_prefix`; prewrite,
  heartbeat, min-commit-ts pushes, missing-lock, and no-op paths must not be
  treated as always-finalizing. Missing build-time
  locks must stay explicit; do not reintroduce synthetic whole-region
  `TxnFileRef` metadata. The missing-lock scheduler latch marker is only for
  txn-file command ordering and must never be persisted or used as lock coverage
  for normal per-key commands.
- rfstore now schedules txn-file active resolve only from the leader
  maintenance tick, using preprocessed `ShardMeta` and the preprocessed region
  start key as synthetic routing metadata; split rejection paths must stay
  side-effect free.
- cloud_server's active txn-file resolver runs attempts behind a separate
  in-runtime admission bound plus the shared concurrency limiter; admission
  overflow drops the task before start, and exiting attempts return the region
  to `Ready` immediately.
- Async txn-file preparation belongs to an applier lifetime, not just to a
  `(peer_id, log_index)` pair. Snapshot-reset re-registration bumps an
  in-memory `apply_generation`, and stale-result validation must stay on the
  applier thread rather than the peer thread.

Testing guidance:
- Prefer targeted tests in tests/cloud_engine or tests/cloud_engine_failpoints.
- Reproduce CDC workflows when changing merged_engine or replication_worker.
- Validate backup and restore flows when changing rfengine or native_br.

## 19. Reading map and companion docs

If you are new to the codebase, use this reading order.
It mirrors the major data paths and cross-component integration points.

Core MAINTAINER_GUIDEs:
- components/cloud_server/MAINTAINER_GUIDE.md
- components/cloud_worker/MAINTAINER_GUIDE.md
- components/rfstore/MAINTAINER_GUIDE.md
- components/rfengine/MAINTAINER_GUIDE.md
- components/kvengine/MAINTAINER_GUIDE.md
- components/native_br/MAINTAINER_GUIDE.md
- components/replication_worker/MAINTAINER_GUIDE.md
- components/merged_engine/MAINTAINER_GUIDE.md

Feature docs that explain relevant cross-cutting behavior:
- doc/features/txn_file.md
- doc/features/remote_coprocessor.md
- doc/features/schema_manager.md
- doc/features/worker-scaler.md
- doc/features/blob_store.md
- doc/features/archive.md

## 20. Glossary

- Apply: Applying committed Raft entries to kvengine state.
- ChangeSet: Deterministic metadata update replicated across replicas.
- CDC: Change data capture, served by replication_worker.
- Epoch: rfengine WAL rotation unit.
- Keyspace: Logical key prefix used for isolation and restore.
- Manifest: rfengine or merged_engine metadata log used for recovery.
- Peer: Local replica of a region.
- Region: PD metadata unit for a key range and Raft group.
- Resolved-ts: Timestamp where all prior transactions are known resolved.
- rlog: rfengine immutable log segment produced by WAL compaction.
- Shard: kvengine storage unit mapped 1:1 with a region.
- WAL: Write-ahead log used by rfengine for Raft state durability.

## U7 Local TPCC And Gate U7 Contract

The embedded SQL TPCC execution path is a closed, direct-CSE consumer of the U4
erased local-transaction handle and the immutable U6 catalog. It must keep
execution local to the admitted Table Group Region: no TiDB compute process,
TiProxy, gRPC loopback, TiKV client, remote operator, or cross-group fallback
may be introduced after listener readiness. The sole remote exception is the
bounded fragment-zero catalog scan used by a non-zero fragment during startup;
that capability is dropped before readiness and cannot execute or mutate.
Plans and operators are catalog-bound and must fail closed on a descriptor,
locality, ownership, or resource mismatch.

`scan_values` retries only retryable snapshot MVCC locks. It reuses the same
context, bounds, direction, limit, and timestamp until the absolute deadline
`min(drain_timeout, 3s)`, sleeps for at most 1 ms between attempts, and checks
runtime lifecycle state before another attempt. A pure pessimistic lock is
intentionally ignored by snapshot reads and must not be converted into a
retryable error.

The U7 resource contract is fixed: exactly 16 workload clients, eight dedicated
embedded SQL runtime workers, bounded SQL session/parameter/mutation/check
state, one Table Group Region and one kvengine Shard, and no split while the
durable Table Group mirror is present.
The Gate also disables Region hibernation. Capacity admission uses a one-second
Region heartbeat and a two-second freshness window, so hibernating a protected
Region could make a transaction cross from a fresh begin into an Unknown
pessimistic-lock admission before the wake-up heartbeat refreshes the sample.
Gate U7 also pins `TG_M1_PROTOTYPE_LOCAL_LOCK_OWNERSHIP=1` on every owned CSE
unit. The harness verifies the filtered process environment and seals it with
each CSE process record, so results cannot silently mix the default persisted
lock path with the prototype ownership path. This remains an experimental
performance condition, not a production-safety claim for uncoordinated
external readers, writers, or leader movement.
The formal profile also pins 64 timestamp lease windows of 262,142 values each,
which are prefetched before workload admission; refilling during measurement
remains forbidden. In the process-local ownership prototype, one monotonic
cursor assigns those values to transaction starts, local-lock reads, and exact
1PC commits in execution order. The default local-transaction profile stays at
32 windows, while the configuration ceiling allows the larger U7 budget
without changing ordinary 1PC lease-allocation semantics.
Successful mutations require one participant and apply-complete strict 1PC;
read-only transactions may commit with zero participants; 2PC, internal
execution RPC, lease refill, OOM, and ownership drift invalidate evidence.
Undetermined callback loss is terminal and is recovered only through restart;
determined failures own their cleanup before the error is returned.

Gate U7 is run by the standard-library harness under
`scripts/table-group-m1/`. The mechanics profile proves lifecycle, parsing,
restart, inspection, and cleanup mechanics but is never exit eligible. The
formal profile requires a 60-second warm-up, 300-second measurement, literal
`--threads 16` in every workload/check argv, five transaction types with at
least 100 successes and zero errors, all P99 ceilings, 1,200/1,200 prepare
automatic and pre-run `--check-all` results, 1,100/1,100 pinned default post-run
and post-restart results, complete ownership, and independent seal-last
validation. Condition 11 is load-only because Delivery removes `NEW_ORDER`
rows. Evidence is append-only under
`/mnt/nvme/table-group-m1/evidence/gate-u7/`; a changed source, tool, topology,
resource, or profile requires a new run identity.

The distributed Table Group and Sysbench successor profiles do not retroactively
change Gate U7 evidence. Every standalone U7 workload and check command remains
pinned to the literal `--threads 16`; distributed 16/32-client evidence is
recorded and qualified separately.
