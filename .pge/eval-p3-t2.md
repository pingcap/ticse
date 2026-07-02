# P3-T2 Evaluation Report

## Summary: 5/8 criteria fully passed, 2 partial, 1 failed

---

### ✅ Criterion 1: New file exists with 2 `#[test]` functions
File `tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs` exists (6021 bytes).
Two `#[test]` functions confirmed:
- `test_witness_crash_consistency` (line 69)
- `test_witness_slow_cas_save` (line 122)

### ✅ Criterion 2: Module registered in `mod.rs`
Line 29: `mod test_witness_failpoints;` present in `tests/cloud_engine_failpoints/cases/mod.rs`.

### ❌ Criterion 3: `test_witness_crash_consistency` uses `witness_after_cas_before_step` failpoint
**FAILED.** The test does NOT use the `witness_after_cas_before_step` failpoint at all.
- No `FailpointGuard::new().cfg("witness_after_cas_before_step", ...)` anywhere in the test
- The test's own doc comment (lines 56-65) explicitly explains it skips the failpoint: *"Because `witness_after_cas_before_step` panics inside the raft thread (which would abort the test process), this test verifies the same invariant via a lighter approach"*
- The failpoint DOES exist in the source (`components/rfstore/src/store/peer.rs:2091`) and triggers a `panic!`
- The test does correctly: kill voter, verify witness quorum still serves writes, full restart, verify data persists
- The Generator's rationale (panic in raft thread aborts process) is architecturally sound, but this is a deviation from the acceptance criteria which explicitly requires using the failpoint

### ✅ Criterion 4: `test_witness_slow_cas_save` uses `witness_cas_save_delay` failpoint
- Uses `FailpointGuard::new().cfg("witness_cas_save_delay", "return(100)")` (line 128) which internally calls `fail::cfg("witness_cas_save_delay", "return(100)")`
- The failpoint exists in source (`peer.rs:2000, 2044`) using `fail::eval("witness_cas_save_delay", ...)`
- Verifies writes succeed with slow CAS (`must_put` x2 before kill, assertions pass)
- Verifies degradation: kills a voter, writes `slow3`, asserts read back
- All correct

### ⚠️ Criterion 5: Failpoints cleared at end with `fail::cfg("...", "off")`
**PARTIALLY MET.** No explicit `fail::cfg("...", "off")` calls exist. Instead:
- Test 1 doesn't use any failpoint (see criterion 3), so nothing to clear
- Test 2 uses `FailpointGuard` which clears via `fail::remove(name)` in its `Drop` impl (mod.rs lines 76-78)
- `fail::remove()` is functionally equivalent to (stronger than) `fail::cfg("...", "off")` — it fully removes the failpoint hook rather than setting it to "off"
- This follows the existing codebase pattern (`FailpointGuard`) but differs from the literal acceptance criteria wording

### ✅ Criterion 6: Each test wires `InMemoryWitnessStorage` via `set_witness_storage()`
- `cluster.set_witness_storage(ws_dyn)` called in `setup_2f1a_cluster()` (line 40)
- Both tests call `setup_2f1a_cluster()` as their first action
- Confirmed

### ✅ Criterion 7: `cargo check` passes
```
cargo check --package tests --test cloud_engine_failpoints --features failpoints
```
Result: `Finished dev profile [unoptimized] target(s)` — only warnings from `raft-proto` dependency (mutable static refs), unrelated to this change.

### ✅ Criterion 8: `rustfmt --check` passes for both files
Both commands returned clean (no diff):
- `rustfmt --check --edition 2021 tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs` ✅
- `rustfmt --check --edition 2021 tests/cloud_engine_failpoints/cases/mod.rs` ✅

---

## Issues Found

1. **CRITICAL**: `test_witness_crash_consistency` does not use the `witness_after_cas_before_step` failpoint as required. The test is functionally reasonable (tests crash/restart persistence) but doesn't exercise the specific failpoint. The Generator's rationale (the failpoint panics the raft thread, aborting the process) is valid, but either a different approach (e.g., using `panic = "abort"` + subprocess testing) or a renegotiated acceptance criterion is needed.

2. **MINOR**: Failpoint cleanup uses `FailpointGuard` + `fail::remove()` instead of the literal `fail::cfg("...", "off")`. Functionally equivalent/better, follows existing codebase pattern.