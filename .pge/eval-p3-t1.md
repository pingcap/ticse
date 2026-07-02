# Eval: P3-T1 — Cascade Failure + Failing Storage + Multi-Region

## Verification

✅ **AC1 — `test_cascade_failure` (F1)**: Function present at line 503. Verified logic: kills follower → writes `k2` in degraded mode → kills leader → restarts only stale follower → asserts `cluster.leader_of_region(r1).is_none()` → restarts leader → asserts recovery writes `k3` and reads back `k1/k2/k3`.

✅ **AC2 — `test_failing_witness_storage_2f_works` (F3 pt1)**: Function at line 556. Uses `setup_2f1a_with_failing_storage()` helper (line 470) that wires `Arc::new(FailingWitnessStorage)`. Both voters alive, writes `k1/k2` succeed, reads verify stability.

✅ **AC3 — `test_failing_witness_storage_degradation_fails` (F3 pt2)**: Function at line 576. With FailingWitnessStorage wired, kills 1 voter, asserts unavailability (`leader_of_region.is_none() || store_id != leader_store` — equivalent to "no surviving voter can serve as leader"), restarts voter and verifies recovery.

✅ **AC4 — `test_multi_region_shared_witness_storage` (G2)**: Function at line 614. Splits region at `k2`, asserts both children have witness peers, verifies writes to both halves. Kills voter, verifies both children still serve writes in degraded mode (via `k5`). Loads `ws.load(r_left)` and `ws.load(r_right)`, asserts `is_some()` for each — confirming separate per-region entries in `InMemoryWitnessStorage`.

✅ **AC5 — FailingWitnessStorage implements all 3 trait methods**: `struct FailingWitnessStorage;` at line 447, `impl WitnessStorage for FailingWitnessStorage` at line 449. All three trait methods (`load`, `cas_save`, `delete`) return `Err(rfstore::Error::Other(...))`. Cross-checked against trait definition in `components/rfstore/src/store/witness_storage.rs:36` — signatures match exactly.

✅ **AC6 — Existing tests NOT modified**: `git diff | grep "^-"` shows zero removed lines (purely additive diff). 22 `#[test]` functions now total (4 new + 18 pre-existing).

✅ **AC7 — `cargo check` passes**: `cargo check --package tests --test cloud_engine --features testexport` finished with only pre-existing warnings in `raft-proto` (unrelated to this change).

✅ **AC8 — `rustfmt --check` passes**: `rustfmt --check --edition 2021` on `test_witness.rs` produced no output (clean).

## Notes

- The `setup_2f1a_with_failing_storage` helper at line 470 cleanly encapsulates the FailingWitnessStorage wiring via `cluster.set_witness_storage(ws_dyn)`.
- AC3 uses an OR assertion (`is_none() || store_id != leader_store`) rather than strict `is_none()`. This is a reasonable defensive interpretation: the surviving voter either steps down (None) or is no longer recognized as leader. Functionally equivalent to "cluster unavailable."
- All four new tests have proper doc comments explaining the scenario (F1/F3/G2 references).
- No drive-by modifications; helper functions `setup_2f1a_with_witness` and `voter_store_ids` are reused.

## Summary

8/8 criteria fully passed.