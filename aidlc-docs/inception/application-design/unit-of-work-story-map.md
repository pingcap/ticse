# Requirement to Unit Map

No separate user-story stage was generated because this is a technical
compatibility and production-readiness migration. Requirement IDs are the
authoritative trace keys. Each requirement is assigned to a primary unit;
cross-cutting NFRs may also gate later units.

## U0: Web3 Profile and Locality Evidence

**Primary requirements**:

- FR-WEB3-001
- FR-WEB3-002
- FR-WEB3-003
- FR-WEB3-004
- FR-WEB3-005
- FR-WEB3-006
- FR-WEB3-007
- FR-WEB3-008
- FR-WEB3-009
- FR-WEB3-010
- NFR-PERF-001

**Outcome**: a product owner can reproduce and audit the exact matched Web3
correctness, fanout, cache, health, CPU, latency, and throughput comparison.

## U1: Versioned Transaction and Participant Protocol

**Primary requirements**:

- FR-TXN-006
- FR-TXN-007
- NFR-COMP-001
- NFR-COMP-002

**Outcome**: transaction components share one bounded, versioned, redacted,
retry-aware protocol and reject incompatible inputs before mutation.

## U2: Region Directory and Remote Participant

**Primary requirements**:

- FR-TXN-006
- FR-TXN-009
- FR-PROXY-001

**Outcome**: the coordinator can execute participant operations at current
Region leaders with bounded retries, context propagation, and observable RPCs.

## U3: Multi-Participant Coordinator and Recovery

**Primary requirements**:

- FR-TXN-001
- FR-TXN-002
- FR-TXN-003
- FR-TXN-004
- FR-TXN-005
- FR-TXN-007
- FR-TXN-008
- FR-TXN-009
- NFR-COR-001
- NFR-COR-003
- NFR-PERF-003
- NFR-HA-001
- NFR-HA-002

**Outcome**: an application transaction is atomic and recoverable across
tables, Table Groups, partitions, Regions, and stores while local 1PC retains
zero CSE-to-CSE execution RPCs.

## U4: General Parser and Semantic Binder

**Primary requirements**:

- FR-SQL-001
- FR-SQL-002
- FR-SQL-003
- FR-SQL-007
- NFR-COR-002

**Outcome**: applications use a core TiDB-compatible OLTP SQL/protocol surface
instead of benchmark-specific SQL text matching.

## U5: Optimizer and Local Index Lookup

**Primary requirements**:

- FR-SQL-003
- FR-SQL-004
- FR-SQL-005
- NFR-PERF-001
- NFR-PERF-003

**Outcome**: the optimizer selects a legal local secondary-index lookup using
statistics, order/limit, locality, memory, and RPC fanout facts.

## U6: General Bounded Executor

**Primary requirements**:

- FR-SQL-006
- FR-SQL-007
- NFR-COR-002
- NFR-PERF-002
- NFR-PERF-004

**Outcome**: core OLTP plans execute with TiDB-compatible values, ordering,
types, warnings, errors, cancellation, memory, spill, and resource accounting.

## U7: Instance Plan Cache

**Primary requirements**:

- FR-PC-001
- FR-PC-002
- FR-PC-003
- FR-PC-004
- FR-PC-005

**Outcome**: prepared plans are safely shared across connections without stale
or cross-tenant state and with bounded memory/eviction behavior.

## U8: Durable Online DDL Control

**Primary requirements**:

- FR-DDL-001
- FR-DDL-002
- FR-DDL-003
- FR-DDL-004
- FR-DDL-008
- NFR-HA-003
- NFR-COMP-003

**Outcome**: schema changes have durable replay-safe ownership, legal versioned
visibility, control lifecycle, recovery, restore, and upgrade behavior.

## U9: Rust DDL Reorg Workers

**Primary requirements**:

- FR-DDL-005
- FR-DDL-006
- FR-DDL-007
- NFR-COR-003
- NFR-PERF-004

**Outcome**: physical DDL work is bounded, resumable, idempotent, conflict-safe,
and remains inside each owning Table Group fragment.

## U10: Lightning Encoding and Physical Ingest

**Primary requirements**:

- FR-IMP-001
- FR-IMP-003
- FR-IMP-005
- FR-IMP-006
- NFR-COR-003
- NFR-COMP-001
- NFR-COMP-002

**Outcome**: Lightning-compatible rows/indexes/files are validated and ingested
idempotently through Raft with exact schema, range, conflict, and checksum
semantics.

## U11: Sort and Import Job Lifecycle

**Primary requirements**:

- FR-IMP-002
- FR-IMP-004
- FR-IMP-005
- FR-IMP-006
- FR-IMP-007
- NFR-PERF-004
- NFR-HA-002

**Outcome**: Lightning and IMPORT INTO use one resumable bounded local/global
sort lifecycle with correct progress, cancellation, cleanup, and recovery.

## U12: Diagnostics and DFX

**Primary requirements**:

- FR-DFX-001
- FR-DFX-002
- NFR-OPS-001
- NFR-OPS-002
- NFR-OPS-003

**Outcome**: operators can inspect and diagnose transactions, plans, DDL,
imports, routing, and resources through authorized bounded redacted evidence.

## U13: Product Security and TiProxy Routing

**Primary requirements**:

- FR-PROXY-001
- FR-PROXY-002
- FR-PROXY-003
- FR-PROXY-004
- NFR-SEC-001
- NFR-SEC-002
- NFR-SEC-003

**Outcome**: product traffic is encrypted, authenticated, authorized, privately
routed, sticky during transactions, safely retried, audited, and supplied by
least-privilege verified artifacts.

## U14: Beta Production Qualification

**Primary requirements**:

- NFR-COR-001
- NFR-COR-002
- NFR-COR-003
- NFR-PERF-001
- NFR-PERF-002
- NFR-PERF-003
- NFR-PERF-004
- NFR-HA-001
- NFR-HA-002
- NFR-HA-003
- NFR-SEC-001
- NFR-SEC-002
- NFR-SEC-003
- NFR-OPS-001
- NFR-OPS-002
- NFR-OPS-003
- NFR-COMP-001
- NFR-COMP-002
- NFR-COMP-003

**Outcome**: every functional and non-functional result has authoritative
integrated evidence, existing benchmarks remain within the allowed regression,
and no production/security blocker remains.

## Cross-Cutting Security Ownership

| Security rules | Design owner | Primary implementation units | Final gate |
| --- | --- | --- | --- |
| SECURITY-01, SECURITY-07 | Security Context and deployment | U11, U13 | U14 |
| SECURITY-02, SECURITY-03, SECURITY-14 | Diagnostics, TiProxy, audit | U12, U13 | U14 |
| SECURITY-04 | N/A until an HTML UI exists | none | re-evaluate in U14 |
| SECURITY-05, SECURITY-09, SECURITY-15 | every protocol/service boundary | U1-U13 | U14 |
| SECURITY-06, SECURITY-08, SECURITY-12 | Security Context and Policy | U0, U8, U11-U13 | U14 |
| SECURITY-10, SECURITY-13 | build, artifact, import, and release owners | U0, U10, U11, U13 | U14 |
| SECURITY-11 | application design and resource admission | U1-U13 | U14 |

## Release-Gate Mapping

| Release gate | Owning units |
| --- | --- |
| Web3 order-of-magnitude and exact correctness | U0, U5, U6, U12, U14 |
| Distributed transaction correctness and failure recovery | U1-U3, U12, U14 |
| Core SQL and plan-cache compatibility | U4-U7, U12, U14 |
| Online DDL recovery and mixed versions | U8-U9, U12-U14 |
| Lightning/IMPORT INTO/global sort | U10-U12, U14 |
| Security baseline | U13-U14 with controls in every producer unit |
| HA, backup/restore, upgrade/rollback, soak | U14 |
| Dashboards, alerts, runbooks, diagnostic bundle | U12-U14 |
