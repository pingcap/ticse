# Component Dependencies

## Online Data Flow

```mermaid
flowchart LR
    Client["MySQL client"] --> Proxy["TiProxy"]
    Proxy --> Protocol["Protocol and Session"]
    Protocol --> Compiler["SQL Compiler"]
    Compiler --> Cache["Instance Plan Cache"]
    Compiler --> Catalog["Catalog and Statistics"]
    Protocol --> Executor["SQL Executor"]
    Executor --> Txn["Transaction Service"]
    Txn --> Directory["Participant Directory"]
    Txn --> Local["Local Participant Adapter"]
    Txn --> Remote["Remote Participant Client"]
    Local --> Storage["In-process Storage"]
    Remote --> Region["Remote Region leader"]
    Storage --> Raft["Raft and kvengine"]
    Region --> Raft
    PD["PD authority"] --> Proxy
    PD --> Directory
    Diagnostics["Diagnostics and Audit"] -.-> Protocol
    Diagnostics -.-> Compiler
    Diagnostics -.-> Txn
```

Text alternative: the client enters through TiProxy and the MySQL session.
Compilation uses catalog/statistics and may share immutable plans through the
instance cache. Execution owns one generalized transaction. The transaction
service routes each participant and chooses an in-process local adapter or a
remote Region client. Both paths end at replicated Raft/kvengine state.

## Durable Job Data Flow

```mermaid
flowchart LR
    Sql["DDL or IMPORT INTO"] --> Job["DDL or Import Job Service"]
    Lightning["Lightning client"] --> Job
    Job --> Txn["Transaction Service"]
    Txn --> Catalog["Versioned catalog and job records"]
    Job --> Control["Worker Control Plane"]
    Control --> Worker["Rust worker"]
    Worker --> Object["Encrypted object storage"]
    Worker --> Ingest["Raft Ingest Adapter"]
    Ingest --> Raft["Raft and kvengine"]
    Raft --> Job
    Catalog --> Cache["Plan invalidation"]
    Job --> Dfx["Status, metrics, audit, evidence"]
```

Text alternative: DDL, IMPORT INTO, and Lightning create durable jobs through
the transaction service. Fenced workers produce checksummed artifacts and ask
the ingest adapter to install them through Raft. The job owner verifies applied
results before catalog publication or success. Catalog changes invalidate
plans; diagnostics observes every transition.

## Dependency Matrix

Legend: `R` means required synchronous or in-process dependency; `A` means
asynchronous event/job dependency; `N` means network protocol; blank means no
direct dependency is allowed.

| Consumer | Protocol | Compiler | Cache | Catalog | Txn | Directory | Local | Remote | Job | Worker | Ingest | DFX/Security |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Protocol/Session |  | R | R | R | R |  |  |  | R |  |  | R |
| SQL Compiler |  |  | R | R |  | R |  |  |  |  |  | R |
| Instance Plan Cache |  |  |  | A |  |  |  |  |  |  |  | R |
| SQL Executor |  |  |  |  | R |  |  |  |  |  |  | R |
| Transaction Service |  |  |  |  |  | R | R | R |  |  |  | R |
| Local Participant |  |  |  |  |  | R |  |  |  |  |  | R |
| Remote Participant |  |  |  |  |  | R |  |  |  |  |  | R |
| DDL Job Service |  | R | R | R | R | R |  |  |  | A | R | R |
| Import Job Service |  | R |  | R | R | R |  |  |  | A | R | R |
| Rust Worker |  |  |  | R |  | R |  |  | N |  | N | R |
| Raft Ingest Adapter |  |  |  | R |  | R |  |  | R | N |  | R |
| Diagnostics |  |  |  |  |  |  |  |  |  |  |  | R |

The matrix shows semantic dependencies, not necessarily Rust crate imports.
Circular orchestration is broken by immutable snapshots, event streams, and
versioned job/status APIs.

## Communication Patterns

| Boundary | Pattern | Versioning and failure rule |
| --- | --- | --- |
| Session to compiler/cache | In-process request/response | Immutable plans; stale generations cause miss/recompile |
| Executor to transaction | Object-safe in-process capability | Consuming terminal operations; certainty preserved |
| Transaction to local participant | In-process adapter | Immutable pin; apply-complete local commit |
| Transaction to remote participant | Region RPC | Versioned commands, idempotent IDs, bounded retry, epoch refresh |
| PD to routing directory | Watch plus snapshot refresh | Monotonic authority generation; stale/ambiguous state fails closed |
| PD to TiProxy | Watch plus backend health | Compatible routing version; active transaction remains sticky |
| Catalog to plan cache | Bounded invalidation event | Dependency generation also checked on every hit |
| Job service to worker | Lease/claim/checkpoint RPC | Owner and worker fences, monotonic durable checkpoints |
| Worker to object storage | Authenticated TLS object API | Checksums, encryption, least privilege, bounded retries |
| Worker to ingest | Authenticated RPC | Schema/range/token validation before Raft proposal |
| Ingest to Raft/kvengine | Replicated command and ChangeSet | Idempotent apply; no direct per-replica metadata mutation |
| Components to DFX | Bounded metrics/events | Stable labels, redaction, append-only audit for security events |

## Package Ownership Map

| Logical component | Initial CSE ownership |
| --- | --- |
| Protocol and Session | `src/embedded_sql/protocol.rs`, `session.rs`, `components/opensrv_mysql` |
| SQL Compiler and Cache | new modules under `src/embedded_sql/`, evolving `parser.rs` and `plan.rs` |
| SQL Executor | `src/embedded_sql/executor.rs` plus bounded operator modules |
| Transaction Service | new sibling of `src/storage/local_txn/`; local runtime remains below it |
| Participant Directory | `components/pd_client`, Table Group registry adapter, new bounded Region cache |
| Local Participant | adapter over `src/storage/local_txn/` |
| Remote Participant | new private Rust client module using existing kvproto/RPC types where compatible |
| Catalog and Statistics | `src/embedded_sql/catalog/` plus versioned statistics modules |
| DDL Job Service | new `src/embedded_sql/ddl/` control modules and durable catalog records |
| Worker Control and Workers | `components/cloud_server`, `components/cloud_worker`, `cmd/tikv-worker` |
| Import Service and Sort | new import orchestration modules reusing `components/sst_importer` and DFS |
| Raft Ingest Adapter | cloud server ImportSST path, rfstore command path, kvengine `IngestFiles` |
| Diagnostics/Security | existing metrics/status/security crates plus dedicated bounded service adapters |
| TiProxy routing | separate `table-group-m1-tiproxy` repository with pinned wire contract |

Exact crate placement is decided per functional-design unit after reading the
applicable `MAINTAINER_GUIDE.md`. New crates are justified only when they create
a real ownership or dependency boundary.

## Critical Ordering Constraints

1. Version and error contracts precede transaction network implementation.
2. Transaction capability precedes general mutation executors, DDL publication,
   and import job metadata updates.
3. Immutable logical/physical plans and dependency generations precede the
   instance cache.
4. Catalog schema states and owner fencing precede reorg workers.
5. Durable DDL precedes import because import must bind stable table/key
   encoding and schema-version contracts.
6. Sorted-run and ingest metadata precede global-sort workers.
7. Backup/restore and mixed-version readers precede default enablement of every
   new durable record.

## Forbidden Dependencies

- Embedded SQL must not depend directly on Storage scheduler, rfstore,
  kvengine, or a raw TiKV client.
- Executor operators must not select participants or retry Region errors
  independently of Transaction Service.
- Plan Cache must not read mutable session state after key construction.
- Local Participant must not refresh an immutable pin or execute a key outside
  that pin.
- Remote Participant must not execute SQL or own catalog semantics.
- Workers must not publish schema, mark jobs successful, or install replica
  metadata directly.
- ImportSST must not accept a file without schema, fragment, range, checksum,
  encryption, and idempotency validation.
- TiProxy must not replay a mutation without an idempotency/retry contract.
- Diagnostics and logs must not retain raw SQL parameters, keys, values,
  credentials, tokens, PII, or unbounded label identities.

## Failure Isolation

- Compiler/cache failure degrades to bounded recompile or explicit query error;
  it cannot corrupt transaction or catalog state.
- One remote participant failure affects only transactions involving that
  participant; local-only transactions retain their no-remote path.
- Worker failure leaves durable checkpoints and cleanup ownership; it does not
  stop online SQL unless the affected schema state explicitly requires it.
- DFX failure cannot alter transaction/job outcomes. Security-audit admission
  fails closed for protected mutations when durable audit cannot accept events.
- Object-store failure pauses/retries DDL/import work within bounds and does not
  expose partially verified files to ingest.
