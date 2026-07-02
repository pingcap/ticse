# Evaluation Task: P2-T1 — L2 Basic Functionality Tests (A1-A3)

## Context
3 new integration tests added to `tests/cloud_engine/rfstore/test_witness.rs`:
- `test_witness_basic_with_storage` (A1)
- `test_witness_messages_routed` (A2)
- `test_witness_config_recovery_after_restart` (A3)

## Acceptance Criteria
1. Three new test functions exist with correct names
2. Each test wires `InMemoryWitnessStorage` via `cluster.set_witness_storage()` BEFORE running nodes
3. A1: verifies writes/reads work and witness peer in metadata
4. A2: verifies `InMemoryWitnessStorage` has data after cluster runs (calls `ws.load()` and asserts `is_some()`)
5. A3: stops all nodes, restarts, kills 1 voter, verifies cluster still serves writes/reads
6. Existing tests (test_add_witness_peer, test_witness_peer_does_not_create_physical_peer, test_witness_with_region_split) are NOT modified
7. `cargo check --package tests --test cloud_engine --features testexport` passes
8. `rustfmt --check` passes

## Verification Commands
```bash
grep -n "fn test_witness_basic_with_storage\|fn test_witness_messages_routed\|fn test_witness_config_recovery_after_restart" tests/cloud_engine/rfstore/test_witness.rs
grep -n "set_witness_storage" tests/cloud_engine/rfstore/test_witness.rs
grep -n "ws.load\|ws\.load" tests/cloud_engine/rfstore/test_witness.rs
grep -n "stop_node\|cluster.start" tests/cloud_engine/rfstore/test_witness.rs
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs 2>&1
git diff tests/cloud_engine/rfstore/test_witness.rs | head -5
```

Write eval report to `.pge/eval-p2-t1.md`.