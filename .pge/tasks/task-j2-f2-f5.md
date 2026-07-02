# Task: Add J2, F2, F5 Witness Integration Tests

## Context

You are working in the `tests/cloud_engine/rfstore/test_witness.rs` file. This file has 25 existing witness tests for 2F1A Extended Raft. Three new tests need to be added. Read the existing file first to understand patterns (especially `setup_2f1a_with_witness()`, `voter_store_ids()`, and the degradation test patterns like `test_degradation_kill_leader`).

## Test 1: `test_recovery_mode_unsafe_recover` (J2 — ★P0)

**Scenario**: Recovery Mode × 2F1A. Unsafe recovery when both voters of a 2F1A region are unavailable.

**Setup**: Use `setup_2f1a_with_witness()`. Write some data first.

**Steps**:
1. Write `k1=v1` to verify healthy state.
2. Kill BOTH voters (`cluster.stop_node(1)` and `cluster.stop_node(2)`).
3. Use `cluster.must_enter_force_leader(region_id, store_id, failed_stores)` on the surviving store to force leadership. Since both voters are dead, you need to restart ONE voter first, then use force leader to bypass quorum.

Actually, the realistic J2 scenario is:
1. Write `k1=v1`.
2. Kill follower voter. Wait for degradation.
3. Write `k2=v2` in degraded mode.
4. Now kill the leader too — cluster is completely unavailable.
5. Restart the first killed voter on store 1. It can't get quorum (other voter is dead, witness already voted for a higher term).
6. Use `cluster.must_enter_force_leader(r1, store_1_id, vec![store_2_id])` to force it to become leader.
7. Verify the force leader can serve reads of pre-existing data (`k1` should be readable).
8. Verify witness state in `ws` is cleaned up or at least the cluster is operational after force leader.

**API**: `cluster.must_enter_force_leader(region_id, store_id, failed_stores)` — sets the unsafe recovery plan via PD heartbeat. `store_id` is the store that will become force leader. `failed_stores` is the list of dead stores.

**Key verification**: After force leader, the region should be operational with reduced peers. Verify reads work.

## Test 2: `test_degraded_learner_catch_up` (F2)

**Scenario**: After degradation (kill 1 voter), add a learner. Verify learner catches up. Then promote learner to voter to restore 2F quorum.

**Setup**: Use `setup_2f1a_with_witness()`.

**Steps**:
1. Write `k1=v1`.
2. Kill follower voter. Wait for degradation (`sleep_ms(500)`).
3. Verify degraded writes work: `cluster.must_put(b"k2", b"v2")`.
4. Add a learner peer on store 3: `pd_client.must_add_peer(r1, new_learner(3, peer_id))`. 
   - NOTE: Check if `new_learner` is available from `test_raftstore`. If not, construct the peer manually with `PeerRole::Learner`.
5. Wait for learner to catch up: `sleep_ms(500)`.
6. Verify learner is present in region metadata.
7. Promote learner to voter: `pd_client.must_add_peer(r1, new_peer(3, peer_id))` — actually check the API, it might be `must_remove_peer` + `must_add_peer` or there might be a promote method.
8. Restart the killed voter.
9. Verify cluster is healthy: `cluster.must_put(b"k3", b"v3")`, verify all data.

**Key question being answered**: Does the 2F1A degraded quorum (1 voter + witness) support committing a ConfChange that adds a learner? The existing `test_degraded_confchange_add_voter` already proves voter addition works in degraded mode — this test verifies the learner path specifically.

**If learner addition fails in degraded mode**: That's a valid finding. Record the behavior as-is (assertion-free or assert the failure). Don't force it to pass artificially.

## Test 3: `test_degraded_lease_read` (F5)

**Scenario**: In degraded mode (1 voter + witness), verify reads return correct data. Whether lease-based or read-index based, the reads must be consistent.

**Setup**: Use `setup_2f1a_with_witness()`.

**Steps**:
1. Write `k1=v1`, `k2=v2`.
2. Kill follower voter. Wait for degradation (`sleep_ms(500)`).
3. Write `k3=v3` in degraded mode.
4. Immediately read all three keys: verify `get(b"k1") == Some(b"v1")`, `get(b"k2") == Some(b"v2")`, `get(b"k3") == Some(b"v3")`.
5. The test simply verifies that reads work correctly in degraded mode — no stale data, no errors.
6. This implicitly tests whichever read path is active (lease or read-index). The important invariant is linear consistency: a read after a committed write returns the written value.

**Note**: The code shows that in degraded mode (witness doesn't send heartbeat acks), the lease will expire and reads fall back to read-index. But either way, reads should work correctly. The test verifies correctness, not the mechanism.

## Implementation Requirements

1. Add these tests to the END of `tests/cloud_engine/rfstore/test_witness.rs`.
2. Use the existing `setup_2f1a_with_witness()` helper. Do NOT modify existing tests or helpers.
3. Use existing patterns: `voter_store_ids()` to find followers, `sleep_ms(500)` after degradation, `cluster.must_put()` / `cluster.get()` for data verification.
4. For J2, use `cluster.must_enter_force_leader(region_id, store_id, failed_stores)`.
5. For F2, check if `new_learner` exists in imports. If not available, import it or construct manually: `metapb::Peer { role: PeerRole::Learner, ... }`.
6. Add clear doc comments explaining each test's purpose.
7. Run `make format` after editing.
8. Run the tests: `cargo test --package tests --test cloud_engine --features testexport test_recovery_mode_unsafe_recover test_degraded_learner_catch_up test_degraded_lease_read -- --nocapture --test-threads=1`

## Important Constraints

- Read the ENTIRE existing test file first to understand all patterns.
- Check `components/test_rfstore/src/cluster.rs` for available APIs (especially around force leader and unsafe recovery).
- If any test reveals a genuine limitation (e.g., learner can't be added in degraded mode), document it in a comment and adjust assertions accordingly. Don't hack around it.
- Use `--test-threads=1` when running tests (witness tests are sensitive to timing).
- If a test hangs or times out, investigate the cause. The 10ms raft_base_tick_interval + 10 tick election timeout means ~100ms election timeout. `sleep_ms(500)` should be enough for degradation.