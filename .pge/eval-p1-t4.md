# L1-3 apply.rs witness branch tests (P1-T4) — Eval Report

## Criteria

✅ **1. Three test functions exist in apply.rs test module**
- Verified at lines 4667, 4691, 4725:
  - `test_region_apply_conf_change_add_witness_simple`
  - `test_region_apply_conf_change_add_witness_joint`
  - `test_region_apply_conf_change_add_witness_duplicate`

✅ **2. Simple test: verifies `is_witness=true`, `role=Voter`, peer count increases**
- Asserts `new_region.get_peers().len() == 3` (from 2 → 3).
- Asserts `witness.get_is_witness() == true`.
- Asserts `witness.get_role() == PeerRole::Voter`.
- Also checks conf_ver incremented by 1.

✅ **3. Joint test: verifies `is_witness=true`, `role=IncomingVoter` in joint mode**
- Two AddWitness changes supplied, triggering joint consensus path.
- Asserts peer count 4.
- Asserts both new witnesses have `is_witness == true` and `role == IncomingVoter`.
- Conf_ver incremented by 2.

✅ **4. Duplicate test: verifies `Err` returned when peer already exists**
- Pre-existing peer at store_id 0, then attempts to add another witness at store_id 0.
- Asserts `result.is_err()`.

✅ **5. No existing tests modified (purely additive)**
- `git diff --stat`: 102 insertions, 0 deletions.
- No modified lines in the diff — only additions at end of test module.
- Two helper functions (`build_region_with_voters`, `build_add_witness_change`) also added.

✅ **6. `cargo check --package rfstore --tests` passes**
- Finished successfully (1.09s). Only pre-existing raft-proto warnings, no errors.

✅ **7. `rustfmt --check` passes**
- No output (clean formatting).

## Summary: 7/7 criteria fully passed.