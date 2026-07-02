# Spec: Phase 6 — End-to-End 2F1A Integration Test

## Goal
Make PD + CSE 2F1A witness flow testable end-to-end, fixing the gaps that prevent integration testing.

## Background
The full 2F1A code path exists (raft-rs → rfstore → EtcdWitnessStorage → PD scheduling), but:
1. TestPdClient (mock PD) has no `AddWitness` operator support — can't drive the flow in tests
2. Region Split doesn't initialize witness state for child regions (§6.5.1)
3. TLS/security config not threaded into etcd witness storage connection
4. Zero integration tests for the witness flow

## Acceptance Criteria

### Task T1: TestPdClient AddWitness support
- [ ] `Operator` enum has `AddWitness` variant carrying a peer
- [ ] `make_region_heartbeat_response()` emits `ConfChangeAddWitness` for `AddWitness` ops
- [ ] Helper `must_add_witness()` / `add_witness()` method on TestPdClient
- [ ] `cargo check --package test_pd_client` passes

### Task T2: Region Split witness initialization (§6.5.1)
- [ ] `on_split_region()` initializes empty WitnessHardState for child regions that have witness peers
- [ ] `cargo check --package rfstore` passes

### Task T3: TLS/security config for witness storage
- [ ] `create_etcd_witness_storage` accepts security config and builds `ConnectOptions`
- [ ] `tikv_server.rs` passes `self.config.security` to the factory
- [ ] `cargo check --package rfstore` passes
- [ ] `cargo check --package cloud_server` passes

### Task T4: Integration test — basic 2F1A witness flow
- [ ] Test file `tests/cloud_engine/rfstore/test_witness.rs` exists
- [ ] Test: add witness peer via mock PD → verify region metadata has witness peer
- [ ] Test: witness messages processed (EtcdWitnessStorage reads/writes work)
- [ ] Test: region split with witness → child region has correct witness state
- [ ] `cargo test --package tests --test cloud_engine --features testexport <test_name>` passes

## Constraints
- TestPdClient is a mock — don't over-engineer, just add the AddWitness operator path
- Follow existing patterns in test_pd_client/src/pd.rs and test_conf_change.rs
- Integration tests use the in-process cluster (new_node_cluster), not real PD
- Do NOT run multiple cargo commands concurrently
- `make format` + `make clippy` must pass before commit