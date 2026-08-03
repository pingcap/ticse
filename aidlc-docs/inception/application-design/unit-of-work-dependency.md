# Unit of Work Dependencies

## Dependency Graph

```mermaid
flowchart TD
    U0["U0 Web3 evidence"]
    U1["U1 Transaction protocol"]
    U2["U2 Remote participant"]
    U3["U3 Coordinator and recovery"]
    U4["U4 Parser and binder"]
    U5["U5 Optimizer and local lookup"]
    U6["U6 General executor"]
    U7["U7 Instance plan cache"]
    U8["U8 Online DDL control"]
    U9["U9 DDL reorg workers"]
    U10["U10 Lightning and ingest"]
    U11["U11 Sort and import jobs"]
    U12["U12 DFX and diagnostics"]
    U13["U13 Security and TiProxy"]
    U14["U14 Beta qualification"]

    U1 --> U2
    U2 --> U3
    U1 --> U4
    U0 --> U5
    U3 --> U5
    U4 --> U5
    U3 --> U6
    U5 --> U6
    U6 --> U7
    U3 --> U8
    U4 --> U8
    U7 --> U8
    U8 --> U9
    U9 --> U10
    U10 --> U11
    U0 --> U12
    U3 --> U12
    U7 --> U12
    U11 --> U12
    U3 --> U13
    U8 --> U13
    U11 --> U13
    U12 --> U13
    U0 --> U14
    U3 --> U14
    U7 --> U14
    U9 --> U14
    U11 --> U14
    U13 --> U14
```

Text alternative: transaction protocol enables both the remote participant and
the SQL frontend. Remote participation enables the coordinator. Web3 evidence,
the coordinator, and SQL frontend enable the optimizer/executor/cache chain.
Transactions, SQL, and cache enable DDL; DDL enables reorg, Lightning ingest,
and import/sort. Diagnostics and security integrate after their source
contracts exist. Beta qualification depends on all functional chains.

## Dependency Matrix

`D` is a hard design/code dependency. `G` is an integration gate whose evidence
must pass before the consumer can complete. Blank cells have no direct
dependency.

| Unit | U0 | U1 | U2 | U3 | U4 | U5 | U6 | U7 | U8 | U9 | U10 | U11 | U12 | U13 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| U0 |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| U1 |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| U2 |  | D |  |  |  |  |  |  |  |  |  |  |  |  |
| U3 |  | D | D |  |  |  |  |  |  |  |  |  |  |  |
| U4 |  | D |  |  |  |  |  |  |  |  |  |  |  |  |
| U5 | G |  |  | D | D |  |  |  |  |  |  |  |  |  |
| U6 |  |  |  | D | D | D |  |  |  |  |  |  |  |  |
| U7 |  |  |  |  | D | D | D |  |  |  |  |  |  |  |
| U8 |  |  |  | D | D |  |  | D |  |  |  |  |  |  |
| U9 |  |  |  |  |  |  |  |  | D |  |  |  |  |  |
| U10 |  |  |  |  |  |  |  |  | D | D |  |  |  |  |
| U11 |  |  |  |  |  |  |  |  |  |  | D |  |  |  |
| U12 | G |  |  | D |  |  |  | D |  |  |  | D |  |  |
| U13 |  |  |  | D |  |  |  |  | D |  |  | D | D |  |
| U14 | G |  |  | G |  |  |  | G |  | G |  | G |  | G |

## Critical Path

1. U1 transaction protocol.
2. U2 remote participant.
3. U3 coordinator/recovery.
4. U4-U7 general SQL and plan cache.
5. U8-U9 online DDL and reorg.
6. U10-U11 Lightning/import/global sort.
7. U12-U13 diagnostics, security, and routing integration.
8. U14 beta qualification.

U0 starts immediately and runs before the final SQL operator exists so it can
define the evidence contract and expose measurable gaps. Final 10x evidence
waits for U5/U6 and valid dataset credentials.

## Allowed Parallel Work

- U0 harness/schema/instrumentation and U1 protocol design are independent.
- U4 parser/binder may proceed after U1 freezes transaction-facing statement
  semantics while U2/U3 implement remote execution.
- U12 metric names, evidence schemas, and bounded status contracts can be
  designed with each source unit; final integration waits through U11.
- U13 TiProxy wire-contract and security infrastructure design can proceed
  after routing/security context versions freeze; enablement waits for source
  units and production evidence.

Parallel work cannot introduce duplicate source-of-truth types. Shared durable
or wire contracts have one owning unit and consumers pin that version.

## Integration Gates

### Gate T: Transaction foundation

U3 must prove atomicity and recovery under participant/coordinator failure and
must prove the retained local path has zero remote execution RPCs. U5/U6 may
compile against its stable interface before this gate, but no distributed SQL
feature is complete until Gate T passes.

### Gate S: SQL compatibility

U6 must pass pinned TiDB value/order/type/warning/error and prepared-protocol
differential tests. U7 cannot use cache hits to bypass this gate; cache on/off
must produce equivalent outcomes.

### Gate D: Durable schema

U8/U9 must prove owner fencing, legal schema states, replay, recovery,
rollback, backup/restore, and mixed-version behavior. U10 cannot publish import
compatibility against an unstable schema/key contract.

### Gate I: Physical import

U10/U11 must prove identical encodings, checksums, conflicts, idempotent ingest,
resume, and cleanup for local/global sort. Existing ImportSST success alone is
not Gate I evidence.

### Gate P: Product

U14 requires matched Web3, TPCC, and complete Sysbench evidence, all security
rules, one-store failure, RPO 0, backup/restore, upgrade/rollback, dashboards,
alerts, runbooks, SBOM/signatures, and long-duration soak.

## Commit and Rollback Dependencies

- A producer feature commit lands before consumer commits and includes
  compatibility tests for its public contract.
- Schema/wire format writers stay feature-flagged until old-version readers
  reject or safely understand the version.
- Default enablement is a separate commit only after the unit's integration
  gate and previous-version rollback test pass.
- Cross-repository TiProxy commits record compatible CSE protocol versions;
  neither repository assumes unpinned `main` behavior.
- Reverting implementation is permitted only before irreversible durable
  publication. After that boundary, use documented version migration or
  backup/forward recovery.

## Test Serialization

Cargo commands are serialized across units because the workspace cache is
shared. Unit tests can be scoped by package/test target. Failpoint scenarios
remain under `tests/cloud_engine_failpoints/`. Long remote benchmark and chaos
runs use immutable build/evidence directories and never overwrite prior runs.
