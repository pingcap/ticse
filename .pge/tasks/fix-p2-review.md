# Task: Fix P2 Review Findings — 2F1A Configuration Bug

## Problem
The reviewer found that `setup_2f1a_with_witness()` and several inline tests create 3 voters (stores 1, 2, 3) instead of 2 voters (stores 1, 2). This means:
1. Tests that assert `voters.len() == 2` will fail at runtime
2. Degradation tests pass via standard 3F majority (2/3), never exercising witness quorum

## Fixes Required

### Fix 1 (P0): `setup_2f1a_with_witness()` — Remove extra voter
File: `tests/cloud_engine/rfstore/test_witness.rs`
Location: Lines ~333-335

Remove the line `pd_client.must_add_peer(r1, new_peer(3, 3));` from `setup_2f1a_with_witness()`.

The helper should create:
- Store 1: voter (from `run_conf_change()`)
- Store 2: voter (from `must_add_peer(r1, new_peer(2, 2))`)
- Witness: store_id=0 (from `must_add_witness()`)
- Store 3: NO peer (idle, used later in some tests)

### Fix 2 (P1): `test_witness_config_recovery_after_restart` — Remove extra voter
This test is inline (not using helper). Remove `pd_client.must_add_peer(r1, new_peer(3, 3));` so it only has 2 voters.

### Fix 3 (P2): `voter_store_ids` — Fix hardcoded key
The function uses `b"k0"` as the lookup key. Change it to use the region_id to verify:
```rust
fn voter_store_ids(cluster: &Cluster<NodeCluster>, region_id: u64) -> Vec<u64> {
    let region = cluster.pd_client.get_region(b"k0").unwrap();
    assert_eq!(region.get_id(), region_id, "region_id mismatch");
    region
        .get_peers()
        .iter()
        .filter(|p| !p.get_is_witness())
        .map(|p| p.get_store_id())
        .collect()
}
```

### Fix 4 (P3): `test_witness_basic_with_storage` — Fix comments
Remove `pd_client.must_add_peer(r1, new_peer(3, 3));` to make it a true 2F1A, and update comments to match.

### Fix 5: `test_witness_messages_routed` — Same issue
Check if this test also creates 3 voters. If so, remove the extra voter.

### Fix 6: Check ALL other tests
After fixing the helper, ALL tests using `setup_2f1a_with_witness()` will correctly have 2 voters. But check if any test relies on having 3 voters initially (e.g., D5 and J1 that add a voter on store 3 — they SHOULD start with 2 voters and add a 3rd, that's correct).

## Important Notes
- For D5 (`test_degraded_confchange_add_voter`) and J1 (`test_joint_consensus_2f1a_to_3f`), these tests DON'T use the helper — they inline their own setup. Make sure they also create only 2 voters initially (they should already be correct since they explicitly leave store 3 empty).
- After removing the store 3 voter from the helper, verify that `new_node_cluster(0, count)` still uses `count = 3` — we need 3 stores because some tests add a voter on store 3.

## Verification
```bash
cargo check --package tests --test cloud_engine --features testexport 2>&1 | tail -5
rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs
grep -n "must_add_peer.*new_peer(3, 3)" tests/cloud_engine/rfstore/test_witness.rs
```

The last grep should return ZERO results (no test should add a peer on store 3 during setup — store 3 should only get a peer when explicitly testing add operations like D5/J1).

Wait — actually for D5 and J1, they DO add peers on store 3 as part of the test logic (not setup). That's fine. The grep should show NO results in setup code, only in test logic.

Better check: grep for `must_add_peer.*new_peer(3, 3)` and verify each match is in test logic (add new voter), NOT in initial setup.