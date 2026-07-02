# Eval Report: P2-T2 — L2 Degradation & Recovery Tests (B1-B4)

## Acceptance Criteria

| # | Criterion | Status | Evidence |
|---|-----------|--------|----------|
| 1 | Four new test functions exist with correct names | ✅ | `grep` confirms: `test_degradation_kill_follower` (L357), `test_degradation_kill_leader` (L388), `test_degradation_and_recovery` (L411), `test_degradation_data_consistency` (L444) |
| 2 | Each test wires `InMemoryWitnessStorage` via `set_witness_storage()` | ✅ | All four tests call `setup_2f1a_with_witness()` which calls `cluster.set_witness_storage(ws_dyn)` at L328, before nodes are run |
| 3 | B1: kills follower voter, verifies `must_put` and `get` succeed | ✅ | Identifies follower via `voter_store_ids` + non-leader filter, `stop_node(follower)`, then `must_put(b"k2")`/`must_put(b"k3")` + `get` assertions |
| 4 | B2: kills leader voter, verifies new leader elected through witness voting | ✅ | Gets `leader_of_region(r1)`, `stop_node(leader.get_store_id())`, `sleep_ms(500)` for re-election, then `must_put(b"k2")` + `get` succeed |
| 5 | B3: kills follower → verifies degraded → restarts → verifies recovery | ✅ | Kills follower, verifies `must_put(b"k2")` in degraded mode, `run_node(follower)`, waits 500ms, verifies `must_put(b"k3")` + all prior keys |
| 6 | B4: writes data, kills follower, writes more degraded, restarts, verifies ALL keys | ✅ | Writes k1-k3, kills follower, writes k4-k5 degraded, restarts, waits 1000ms, asserts all k1-k5 consistent |
| 7 | Existing tests are NOT modified | ✅ | `git diff --stat`: 302 insertions, 0 deletions. `git diff | grep "^-"` returns nothing |
| 8 | `cargo check --package tests --test cloud_engine --features testexport` passes | ✅ | Finished successfully in 0.43s; only pre-existing `raft-proto` warnings (dependency, not this change) |
| 9 | `rustfmt --check` passes | ✅ | No output — clean |

## Summary

9/9 criteria fully passed, 0 partial.

## Notes

- Two new helpers added: `setup_2f1a_with_witness()` (creates 2F1A cluster with witness storage wired) and `voter_store_ids()` (filters non-witness peers). Both are clean, well-documented, and reduce duplication across the four tests.
- The tests follow existing patterns in the file (e.g., same `new_node_cluster`, `run_conf_change`, `must_add_peer`, `must_add_witness` flow).
- The `voter_store_ids` helper queries `pd_client.get_region(b"k0")` rather than parameterizing by region_id — functionally correct for single-region tests but the region_id parameter is unused for the query key. Minor, not a blocker.