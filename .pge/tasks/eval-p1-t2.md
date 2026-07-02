# Evaluation Task: L1-1 conf_state_from_region witness tests (P1-T2)

## Context
The test was added to `components/rfstore/src/store/util.rs` in the existing `#[cfg(test)] mod tests` module. The test function is `test_conf_state_from_region_witness`.

**IMPORTANT**: There is a known pre-existing linker error on macOS arm64 (`_EVP_CIPHER_nid` / `_SSL_get_peer_certificate` undefined) that affects ALL rfstore tests, not just the new one. Verification should focus on code correctness, not link-time execution.

## Acceptance Criteria
1. Test function `test_conf_state_from_region_witness` exists in `rfstore/src/store/util.rs`
2. Test covers all 5 cases from the design doc:
   - Voter + is_witness → `witness = peer_id`
   - IncomingVoter + is_witness → `witness = peer_id`
   - DemotingVoter + is_witness → `witness_outgoing = peer_id`
   - No witness → `witness = 0`, `witness_outgoing = 0`
   - Mixed (witness Voter + plain Learner) → `witness = peer_id`, learners contains plain learner
3. Test does NOT modify `raftstore`'s `gen_region` or any existing tests
4. Code compiles (use `cargo check --package rfstore --tests` to verify compilation without linking)
5. Code is formatted (`rustfmt --check`)

## Verification Commands
```bash
# Compilation check (does not link)
cargo check --package rfstore --tests 2>&1 | tail -10

# Format check
rustfmt --check --edition 2021 components/rfstore/src/store/util.rs 2>&1

# Verify no raftstore changes
git diff --stat components/raftstore/
```

## Output
Write your evaluation to `.pge/eval-p1-t2.md` with PASS/FAIL for each criterion and evidence.