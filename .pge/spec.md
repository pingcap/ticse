# Spec: Phase 5 — EtcdWitnessStorage Production Wiring + Metrics Completion

## Goal
Wire `EtcdWitnessStorage` into the production startup path so that witness messages are actually processed instead of dropped, and add the remaining feasible witness metrics from design doc §7.

## Background
The CSE rfstore already has:
- `EtcdWitnessStorage` implementation (etcd-backed, CAS via mod_revision)
- `handle_witness_messages()` in `peer.rs` that processes witness messages
- `GlobalContext.witness_storage: Option<Arc<dyn WitnessStorage>>` — currently always `None`

When `witness_storage` is `None`, `handle_witness_messages()` logs a warning and drops all witness messages. This means 2F1A doesn't actually work in production.

The fix: create an etcd client from PD endpoints at startup, wrap in `EtcdWitnessStorage`, and set it in `GlobalContext`.

## Acceptance Criteria

### Task T1: Wire EtcdWitnessStorage into GlobalContext

#### L1 — Structural
- [ ] `RaftBatchSystem::spawn()` accepts witness_storage parameter or creates it internally — Verify: `grep "witness_storage" components/rfstore/src/store/store_fsm.rs`
- [ ] Production startup path creates `EtcdWitnessStorage` from PD endpoints — Verify: `grep "EtcdWitnessStorage" components/cloud_server/src/ -r`
- [ ] Test code (`tests/mod.rs`) can inject `InMemoryWitnessStorage` — Verify: `grep "witness_storage" components/rfstore/src/store/tests/mod.rs`

#### L2 — Behavioral
- [ ] `cargo check --package rfstore` passes — Verify: `cargo check --package rfstore`
- [ ] `cargo check --package cloud_server` passes — Verify: `cargo check --package cloud_server`
- [ ] Unit test: `GlobalContext` with `Some(witness_storage)` processes messages instead of dropping — Verify: existing witness message tests with InMemoryWitnessStorage

### Task T2: Add witness vote latency metric

#### L1 — Structural
- [ ] New histogram metric `tikv_rfstore_witness_vote_latency_seconds` defined in `metrics.rs` — Verify: `grep "vote_latency" components/rfstore/src/store/metrics.rs`
- [ ] Vote operations in `handle_witness_messages()` timed with the new metric — Verify: `grep "vote_latency" components/rfstore/src/store/peer.rs`

#### L2 — Behavioral
- [ ] `cargo check --package rfstore` passes — Verify: `cargo check --package rfstore`

## Constraints
- CSE is Rust. Build with `cargo check`, test with `cargo test`.
- Do NOT change the `spawn()` function signature to accept more parameters if it's already too long — consider alternatives (e.g., builder pattern, or pass witness_storage through RaftBatchSystem fields).
- The etcd client creation should NOT panic on startup if PD is temporarily unreachable — use lazy initialization or graceful fallback (set to None with a warning).
- Witness storage is optional: clusters without 2F1A should work fine with witness_storage = None.
- Follow existing code patterns. Prefer minimal changes.
- Do NOT run multiple `cargo` commands concurrently.

## Out of Scope
- Metrics requiring raft-rs internal state (subterm, replication_set_changes, degraded_regions) — deferred
- Integration tests requiring a running etcd instance
- PD-side changes (those are in pd-cse repo)
- 2F1A ↔ 3F online switching (§3.5, deferred)