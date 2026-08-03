# Application Design Plan

## Design Inputs

- [x] Load requirements, reverse-engineering artifacts, execution plan, and
  current source interfaces.
- [x] Freeze design constraints: preserve local strict 1PC, use one transaction
  abstraction, keep durable changes Raft-applied, and fail unsupported behavior
  explicitly.
- [x] Resolve component-boundary questions from the objective and standing
  autonomous defaults. No additional user decision is required for the
  high-level component design.

## Required Artifacts

- [x] Generate `components.md` with component definitions, responsibilities,
  ownership, and boundaries.
- [x] Generate `component-methods.md` with high-level Rust-style interfaces,
  input/output types, and compatibility responsibilities.
- [x] Generate `services.md` with online, background, recovery, and diagnostic
  orchestration flows.
- [x] Generate `component-dependency.md` with dependency matrix,
  communication patterns, data flows, and forbidden dependencies.
- [x] Generate `application-design.md` as the consolidated design and entry
  point for later functional design.
- [x] Validate every requirement family has an owning component and service;
  validate security and rollback boundaries.
- [x] Mark Application Design complete in state and audit artifacts.

## Design Decisions

1. Embedded SQL consumes a generalized transaction capability. It never owns
   Storage, rfstore, or a second unrestricted TiKV client.
2. The local transaction runtime is an adapter implementing the generalized
   one-participant path; it is not replaced by the distributed path.
3. Remote participants execute MVCC transaction commands at Region leaders.
   CSE does not forward SQL fragments to another CSE as a correctness fallback.
4. Catalog, DDL, and import records are versioned and updated transactionally;
   physical file installation remains an idempotent Raft-applied ChangeSet.
5. The online CSE process owns latency-sensitive protocol, compile, routing,
   transaction, and lightweight job-control work. `tikv-worker` owns bounded
   DDL reorg, encoding, sort, merge, checksum, and cleanup work.
6. TiProxy obtains routing and backend health from PD and keeps active
   transactions sticky to one coordinator. It does not replay mutations
   without an idempotency contract.
7. Security context, resource limits, cancellation, tracing, and redaction are
   explicit inputs propagated through every service boundary.

These decisions are reversible until versioned durable records or wire
protocols are published. Changes after publication require a compatibility and
migration design rather than an in-place reinterpretation.
