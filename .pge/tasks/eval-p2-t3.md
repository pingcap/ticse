# Evaluation Task: P2-T3 — L2 Network Partition Tests (C1-C3)

## Context
3 new integration tests added to `tests/cloud_engine/rfstore/test_witness.rs`:
- `test_partition_isolate_leader` (C1) ★P0
- `test_partition_no_split_brain` (C2)
- `test_partition_recovery` (C3)

## Acceptance Criteria
1. Three new test functions exist with correct names
2. Each test wires `InMemoryWitnessStorage` (via setup helper)
3. C1: isolates leader via `IsolationFilterFactory`, verifies surviving voter + witness serves writes
4. C2: partitions both voters via `cluster.partition()`, verifies only one side gets quorum (no split-brain)
5. C3: writes data before and during partition, restores, verifies all data consistent
6. Existing tests are NOT modified (diff shows only additions)
7. `cargo check --package tests --test cloud_engine --features testexport` passes
8. `rustfmt --check` passes

## Verification Commands
```bash
grep -n "fn test_partition_isolate_leader\|fn test_partition_no_split_brain\|fn test_partition_recovery" tests/cloud_engine/rfstore/test_witness.rs
grep -n "IsolationFilterFactory\|partition\|clear_send_filters" tests/cloud_engine/rfstore/test_witness.rs | tail -20
git diff tests/cloud_engine/rfstore/test_witness.rs | grep "^-" | grep -v "^---" | head -10
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs 2>&1
```

Write eval report to `.pge/eval-p2-t3.md`.