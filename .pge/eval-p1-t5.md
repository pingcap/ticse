# Eval Report: Witness failpoints (P1-T5)

## Criteria

1. ✅ **5 failpoints with correct names exist at correct locations** — Verified via grep: all 5 names (`witness_load_err`, `witness_cas_save_err` ×2, `witness_cas_save_delay` ×2, `witness_after_cas_before_step`, `witness_delete_err`) present in peer.rs and witness_storage.rs.

2. ✅ **`witness_load_err` wraps `storage.load()` in IIFE** — Lines 1963–1969: `(|| { fail_point!(...); storage.load(self.region_id) })()` — correctly injects error before the real load call.

3. ✅ **`witness_cas_save_err` + `witness_cas_save_delay` wrap both `storage.cas_save()` call sites** — Persist path: lines 1996–2006; VoteGrant path: lines 2040–2050. Both use IIFE wrapping with both failpoints present before `storage.cas_save()`.

4. ✅ **`witness_after_cas_before_step` placed after CAS success, before `raft_group.step()`** — Line 2091: failpoint is after CAS `Ok(true)` match and after building the response message, immediately before `self.raft_group.step(resp)` at line 2094. Correct placement.

5. ✅ **`witness_delete_err` in `EtcdWitnessStorage::delete`** — Line 232: `fail_point!("witness_delete_err", ...)` at the top of the `delete` method, before key construction and etcd call.

6. ✅ **`cargo build --package rfstore` passes** — Finished with only pre-existing raft-proto warnings, no errors.

7. ✅ **`cargo check --package rfstore --features failpoints --tests` passes** — Finished successfully, no errors.

8. ✅ **`rustfmt --check` passes for both files** — peer.rs: exit 0; witness_storage.rs: exit 0.

## Summary

8/8 criteria fully passed. All 5 failpoints are correctly named, placed at the right locations with proper IIFE wrapping, and the code compiles and formats cleanly.