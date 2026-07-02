# Evaluation Task: P3-T1 — Cascade Failure + Failing Storage + Multi-Region

## Context
4 new tests + FailingWitnessStorage struct added to `tests/cloud_engine/rfstore/test_witness.rs`.

## Acceptance Criteria
1. `test_cascade_failure` (F1): kills follower, writes in degraded, kills leader, restarts only stale follower, verifies `leader_of_region` returns None (cluster unavailable), then restarts leader and verifies recovery
2. `test_failing_witness_storage_2f_works` (F3): FailingWitnessStorage wired, both voters alive, writes succeed normally
3. `test_failing_witness_storage_degradation_fails` (F3): FailingWitnessStorage wired, kill 1 voter, verify cluster unavailable (leader_of_region None after sleep), restart voter, verify recovery
4. `test_multi_region_shared_witness_storage` (G2): splits 2F1A region, verifies both children have witness, kills voter, verifies both degrade, checks InMemoryWitnessStorage has separate entries per region
5. FailingWitnessStorage struct implements all 3 trait methods returning Err
6. Existing tests NOT modified
7. `cargo check --package tests --test cloud_engine --features testexport` passes
8. `rustfmt --check` passes

## Verification Commands
```bash
grep -n "fn test_cascade_failure\|fn test_failing_witness_storage_2f_works\|fn test_failing_witness_storage_degradation_fails\|fn test_multi_region_shared_witness_storage\|struct FailingWitnessStorage" tests/cloud_engine/rfstore/test_witness.rs
grep -n "impl WitnessStorage for FailingWitnessStorage" tests/cloud_engine/rfstore/test_witness.rs
grep -n "leader_of_region" tests/cloud_engine/rfstore/test_witness.rs | tail -10
git diff tests/cloud_engine/rfstore/test_witness.rs | grep "^-" | grep -v "^---" | head -10
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs 2>&1
```

Write eval report to `.pge/eval-p3-t1.md`.