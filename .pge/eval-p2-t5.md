# Eval Report: P2-T5 — L2 Degraded ConfChange + Joint Consensus (D5+J1)

## Acceptance Criteria

✅ **1. Two new test functions exist with correct names**
- `test_degraded_confchange_add_voter` at line 707
- `test_joint_consensus_2f1a_to_3f` at line 771
- Verified via `grep -n "fn test_..."`.

✅ **2. Each test wires `InMemoryWitnessStorage` via `set_witness_storage()`**
- D5: lines 714–716 create `InMemoryWitnessStorage`, cast to `Arc<dyn WitnessStorage>`, call `cluster.set_witness_storage(ws_dyn)`.
- J1: lines 778–780 do the same.
- Imports confirmed: `use rfstore::store::witness_storage::{InMemoryWitnessStorage, WitnessStorage};` (line 7).

✅ **3. D5: kills 1 voter to enter degraded mode, then adds a new voter via `must_add_peer`, verifies success**
- Identifies a non-leader voter via `voter_store_ids()` and calls `cluster.stop_node(killed_voter)` (line 736).
- Verifies degraded-mode availability with `must_put(b"k2")` (line 740).
- Adds new voter on store 3 via `pd_client.must_add_peer(r1, new_peer(3, new_peer_id))` (line 746).
- Verifies the new voter appears in region peers (lines 749–756) and writes succeed afterward.

✅ **4. J1: uses `must_joint_confchange` to add voter + remove witness in single change, then `must_leave_joint`**
- `pd_client.must_joint_confchange(r1, vec![AddNode voter, RemoveNode witness])` (lines 798–803).
- `pd_client.must_leave_joint(r1)` (line 805).

✅ **5. J1: verifies region has exactly 3 voters and 0 witnesses after transition**
- Filters peers by `is_witness` (lines 808–817).
- `assert_eq!(voters.len(), 3)` and `assert!(witnesses.is_empty())` (lines 818–819).

✅ **6. J1: verifies 3F quorum works (kill 1 voter, cluster still available)**
- Picks a non-leader voter, calls `cluster.stop_node(victim)` (line 835).
- `cluster.must_put(b"k3")` and get-assertions on k1/k2/k3 succeed (lines 838–841).

✅ **7. Existing tests are NOT modified**
- `git diff --stat` shows 670 insertions, **0 deletions**.
- Hunk headers confirm changes are append-only after line 170.

✅ **8. `cargo check --package tests --test cloud_engine --features testexport` passes**
- Finished successfully; only pre-existing warnings from `raft-proto` crate (mutable static refs), unrelated to this change.

✅ **9. `rustfmt --check` passes**
- `rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs` produced no output (clean).

## Summary

**9/9 criteria fully passed.**

Both tests are well-structured, follow existing patterns in the file (same setup, helper usage like `voter_store_ids`, `new_witness_peer`, `must_put`/`get` verification), and cover all required scenarios. No existing code was modified — the diff is purely additive.