# Unit of Work Generation Plan

## Planning Decisions

- [x] Use sequential units for transaction, catalog, SQL, DDL, and import
  contracts; allow benchmark, diagnostics, security, and TiProxy evidence work
  to proceed once their interfaces are frozen.
- [x] Keep application code in the repository root and design artifacts under
  `aidlc-docs/` only.
- [x] Preserve single-row client mutation semantics and the current local 1PC
  path; no benchmark-only SQL rewrite is a valid unit.
- [x] Map every requirement family to at least one unit and every unit to an
  independent signed-off feature commit sequence.

## Mandatory Artifacts

- [x] Generate `unit-of-work.md` with unit definitions and responsibilities.
- [x] Generate `unit-of-work-dependency.md` with dependency matrix and gates.
- [x] Generate `unit-of-work-story-map.md` mapping requirements to units. No
  separate user-story stage was needed, so requirement IDs are the trace keys.
- [x] Validate unit boundaries, requirement coverage, commit boundaries,
  security ownership, rollback, and test evidence.
- [x] Mark Units Generation complete and advance to Construction.

## Unit Sequence

| Unit | Name | Commit family | Depends on | Primary exit evidence |
| --- | --- | --- | --- | --- |
| U0 | Web3 profile, schema/import contract, locality evidence | `bench`, `metrics` | current SQL/catalog and harness | manifest, exact rows, fanout/cache counters, profiles |
| U1 | Versioned transaction/participant protocol | `txn: add versioned participant protocol` | frozen compatibility contract | codec tests, unknown-version rejection, model skeleton |
| U2 | Region directory and remote participant | `txn: add region cache and remote participant client` | U1, PD/kvproto | epoch/leader retry, deadline, lock command tests |
| U3 | Multi-participant coordinator and recovery | `txn: add multi-participant coordinator and 2pc`; `txn: add async commit...`; `txn: add lock resolution...` | U1, U2, local adapter | atomicity model, differential, failpoints, chaos, undetermined recovery |
| U4 | General parser and semantic binder | `sql: add general ast and semantic binder` | U1 capability, catalog versions | text/binary protocol AST/binder differential |
| U5 | Logical/physical optimizer and local lookup | `sql: add logical and physical optimizer`; `sql: add local index lookup...` | U4, U0, U3 routing | plan equivalence, Web3 plan/fanout, stats/pruning tests |
| U6 | General bounded executor | `sql: add bounded general executors` | U3, U4, U5 | result/error/type/order differential and resource tests |
| U7 | Process-wide instance plan cache | `plan-cache: add bounded instance cache` | U4-U6 immutable plan/dependencies | cache isolation, eviction, invalidation, on/off equivalence |
| U8 | Durable online DDL control and publication | `ddl: add versioned job store...`; `ddl: add schema publication...` | U3, U4, U7, catalog | owner fencing, schema states, rollback, restart, cache invalidation |
| U9 | Rust DDL reorg workers | `ddl: add resumable rust reorg workers` | U8, ingest adapter | checkpoints, backfill, unique conflicts, cleanup, failpoints |
| U10 | Lightning encoding and physical ingest | `import: add lightning encoding and ingest contracts` | U8, U9, existing ChangeSets | key/schema/checksum/conflict/idempotency compatibility |
| U11 | Local/global sort and import job lifecycle | `import: add local and global sort`; `import: add import-into...` | U10, object storage, workers | resume, range merge, cancel, cleanup, object-store faults |
| U12 | Diagnostics/DFX and evidence bundles | `dfx: add bounded diagnostic job surfaces` | U1-U11 | bounded/redacted status, metrics, traces, profiles, bundles |
| U13 | Product security and TiProxy routing | `security`; TiProxy signed commits | U1-U12 contracts | TLS/authz/IAM/network/access logs/stickiness/rotation |
| U14 | HA, backup/restore, upgrade, rollback, beta qualification | `ops: add upgrade recovery...` | all previous units | three-store failure, RPO 0, mixed version, canary, soak, gates |

## Unit Approval Defaults

The project owner has already instructed autonomous continuation. Therefore the
plan treats each generated unit plan as approved for implementation sequencing,
while preserving feature-level tests, signed-off commits, security blockers,
and release gates. A failed unit gate pauses dependent units; it does not get
papered over by enabling a later unit.
