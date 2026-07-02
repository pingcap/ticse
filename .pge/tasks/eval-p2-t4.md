# Evaluation Task: P2-T4 — L2 Restart & Persistence Tests (E1-E3)

## Context
3 new integration tests added to `tests/cloud_engine/rfstore/test_witness.rs`:
- `test_witness_config_recovery_after_voter_restart` (E1) ★P0
- `test_witness_config_full_restart` (E2)
- `test_leader_restart_subterm` (E3)

## Acceptance Criteria
1. Three new test functions exist with correct names
2. Each test wires `InMemoryWitnessStorage` (via setup helper)
3. E1: restarts one voter (stop+run), kills the OTHER voter, verifies witness quorum still works
4. E2: stops ALL nodes, restarts all, verifies witness config restored (kill 1 voter still works)
5. E3: kills leader, verifies new leader via witness, restarts old leader, verifies normal operation
6. Existing tests are NOT modified (diff shows only additions)
7. `cargo check --package tests --test cloud_engine --features testexport` passes
8. `rustfmt --check` passes

## Verification Commands
```bash
grep -n "fn test_witness_config_recovery_after_voter_restart\|fn test_witness_config_full_restart\|fn test_leader_restart_subterm" tests/cloud_engine/rfstore/test_witness.rs
grep -n "stop_node\|run_node\|cluster.start\|must_put\|cluster.get" tests/cloud_engine/rfstore/test_witness.rs | tail -30
git diff tests/cloud_engine/rfstore/test_witness.rs | grep "^-" | grep -v "^---" | head -10
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs 2>&1
```

Write eval report to `.pge/eval-p2-t4.md`.