# Evaluation Task: P2-T2 — L2 Degradation & Recovery Tests (B1-B4)

## Context
4 new integration tests + 2 helpers added to `tests/cloud_engine/rfstore/test_witness.rs`:
- `test_degradation_kill_follower` (B1)
- `test_degradation_kill_leader` (B2) ★P0
- `test_degradation_and_recovery` (B3)
- `test_degradation_data_consistency` (B4)

## Acceptance Criteria
1. Four new test functions exist with correct names
2. Each test wires `InMemoryWitnessStorage` via `set_witness_storage()` before running nodes
3. B1: kills follower voter, verifies `must_put` and `get` succeed
4. B2: kills leader voter, verifies new leader elected through witness voting (must_put/get succeed)
5. B3: kills follower → verifies degraded → restarts follower → verifies recovery
6. B4: writes data, kills follower, writes more in degraded mode, restarts, verifies ALL keys consistent
7. Existing tests are NOT modified
8. `cargo check --package tests --test cloud_engine --features testexport` passes
9. `rustfmt --check` passes

## Verification Commands
```bash
grep -n "fn test_degradation_kill_follower\|fn test_degradation_kill_leader\|fn test_degradation_and_recovery\|fn test_degradation_data_consistency" tests/cloud_engine/rfstore/test_witness.rs
grep -n "set_witness_storage" tests/cloud_engine/rfstore/test_witness.rs
grep -n "stop_node\|run_node\|must_put\|cluster.get" tests/cloud_engine/rfstore/test_witness.rs | tail -40
git diff tests/cloud_engine/rfstore/test_witness.rs | grep "^-" | grep -v "^---" | head -10
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs 2>&1
```

Write eval report to `.pge/eval-p2-t2.md`.