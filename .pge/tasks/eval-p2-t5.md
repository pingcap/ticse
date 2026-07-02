# Evaluation Task: P2-T5 — L2 Degraded ConfChange + Joint Consensus (D5+J1)

## Context
2 new integration tests added to `tests/cloud_engine/rfstore/test_witness.rs`:
- `test_degraded_confchange_add_voter` (D5) ★P0
- `test_joint_consensus_2f1a_to_3f` (J1) ★P0

Note: J2 (Recovery Mode) deferred to Phase 3 — requires ServerCluster with witness_storage wiring.

## Acceptance Criteria
1. Two new test functions exist with correct names
2. Each test wires `InMemoryWitnessStorage` via `set_witness_storage()`
3. D5: kills 1 voter to enter degraded mode, then adds a new voter via `must_add_peer`, verifies success
4. J1: uses `must_joint_confchange` to add voter + remove witness in single change, then `must_leave_joint`
5. J1: verifies region has exactly 3 voters and 0 witnesses after transition
6. J1: verifies 3F quorum works (kill 1 voter, cluster still available)
7. Existing tests are NOT modified
8. `cargo check --package tests --test cloud_engine --features testexport` passes
9. `rustfmt --check` passes

## Verification Commands
```bash
grep -n "fn test_degraded_confchange_add_voter\|fn test_joint_consensus_2f1a_to_3f" tests/cloud_engine/rfstore/test_witness.rs
grep -n "must_joint_confchange\|must_leave_joint\|must_add_peer\|stop_node\|must_put" tests/cloud_engine/rfstore/test_witness.rs | tail -20
git diff tests/cloud_engine/rfstore/test_witness.rs | grep "^-" | grep -v "^---" | head -10
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs 2>&1
```

Write eval report to `.pge/eval-p2-t5.md`.