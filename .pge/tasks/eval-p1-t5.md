# Evaluation Task: Witness failpoints (P1-T5)

## Context
5 failpoints added to rfstore for witness testing:
- `witness_load_err` in peer.rs `handle_witness_messages`
- `witness_cas_save_err` in peer.rs (both Persist and VoteGrant paths)
- `witness_cas_save_delay` in peer.rs (both Persist and VoteGrant paths)
- `witness_after_cas_before_step` in peer.rs before raft_group.step()
- `witness_delete_err` in witness_storage.rs EtcdWitnessStorage::delete

## Acceptance Criteria
1. 5 failpoints with correct names exist at correct locations
2. `witness_load_err` — wraps `storage.load()` in IIFE with failpoint
3. `witness_cas_save_err` + `witness_cas_save_delay` — wraps both `storage.cas_save()` call sites
4. `witness_after_cas_before_step` — placed after CAS success, before `raft_group.step()`
5. `witness_delete_err` — in `EtcdWitnessStorage::delete`
6. `cargo build --package rfstore` passes
7. `cargo check --package rfstore --features failpoints --tests` passes
8. `rustfmt --check` passes for both files

## Verification
```bash
cargo build --package rfstore 2>&1 | tail -3
cargo check --package rfstore --features failpoints --tests 2>&1 | tail -3
rustfmt --check --edition 2021 components/rfstore/src/store/peer.rs 2>&1
rustfmt --check --edition 2021 components/rfstore/src/store/witness_storage.rs 2>&1
grep -n 'witness_load_err\|witness_cas_save_err\|witness_cas_save_delay\|witness_after_cas_before_step\|witness_delete_err' components/rfstore/src/store/peer.rs components/rfstore/src/store/witness_storage.rs
```

Write eval report to `.pge/eval-p1-t5.md`.