# Evaluation Task: P3-T2 — Failpoint Tests: Crash Consistency + Slow Storage

## Context
New file `tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs` with 2 tests.
Module registered in `tests/cloud_engine_failpoints/cases/mod.rs`.

## Acceptance Criteria
1. New file `test_witness_failpoints.rs` exists with 2 `#[test]` functions
2. Module registered in `mod.rs`
3. `test_witness_crash_consistency` (F6): uses `witness_after_cas_before_step` failpoint, kills voter to trigger witness processing, verifies witness state persists after crash/restart
4. `test_witness_slow_cas_save` (F3c): uses `witness_cas_save_delay` failpoint, verifies writes succeed with slow CAS, verifies degradation still works
5. All failpoints are cleared at the end of each test (`fail::cfg("...", "off")`)
6. Each test wires `InMemoryWitnessStorage` via `set_witness_storage()`
7. `cargo check --package tests --test cloud_engine_failpoints --features failpoints` passes
8. `rustfmt --check` passes for both new file and mod.rs

## Verification Commands
```bash
ls -la tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs
grep -n "mod test_witness_failpoints" tests/cloud_engine_failpoints/cases/mod.rs
grep -n "fn test_witness_crash_consistency\|fn test_witness_slow_cas_save" tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs
grep -n 'fail::cfg.*witness_after_cas_before_step\|fail::cfg.*witness_cas_save_delay' tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs
grep -n 'fail::cfg.*"off"' tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs
grep -n "set_witness_storage" tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs
cargo check --package tests --test cloud_engine_failpoints --features failpoints 2>&1 | tail -3
rustfmt --check --edition 2021 tests/cloud_engine_failpoints/cases/test_witness_failpoints.rs 2>&1
rustfmt --check --edition 2021 tests/cloud_engine_failpoints/cases/mod.rs 2>&1
```

Write eval report to `.pge/eval-p3-t2.md`.