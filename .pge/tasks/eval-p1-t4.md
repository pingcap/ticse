# Evaluation Task: L1-3 apply.rs witness branch tests (P1-T4)

## Context
3 new tests + 2 helpers added to `components/rfstore/src/store/apply.rs` test module:
- `test_region_apply_conf_change_add_witness_simple`
- `test_region_apply_conf_change_add_witness_joint`
- `test_region_apply_conf_change_add_witness_duplicate`

Pre-existing linker error on macOS arm64 affects all rfstore tests. Use `cargo check` for verification.

## Acceptance Criteria
1. Three test functions exist in `apply.rs` test module
2. Simple test: verifies `is_witness=true`, `role=Voter`, peer count increases
3. Joint test: verifies `is_witness=true`, `role=IncomingVoter` in joint mode
4. Duplicate test: verifies `Err` returned when peer already exists
5. No existing tests modified (purely additive)
6. `cargo check --package rfstore --tests` passes
7. `rustfmt --check` passes

## Verification
```bash
cargo check --package rfstore --tests 2>&1 | tail -5
rustfmt --check --edition 2021 components/rfstore/src/store/apply.rs 2>&1
git diff --stat components/rfstore/src/store/apply.rs
```

Write eval report to `.pge/eval-p1-t4.md`.