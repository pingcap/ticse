# Eval Report: P2-T1 — L2 Basic Functionality Tests (A1-A3)

## Criteria Verification

### ✅ Criterion 1: Three new test functions exist with correct names
Verified via grep — all three functions present at:
- Line 179: `fn test_witness_basic_with_storage()`
- Line 219: `fn test_witness_messages_routed()`
- Line 256: `fn test_witness_config_recovery_after_restart()`

All annotated with `#[test]`.

### ✅ Criterion 2: Each test wires `InMemoryWitnessStorage` via `set_witness_storage()` BEFORE running nodes
- A1 (line 186-187): creates `ws`, calls `cluster.set_witness_storage(ws)` before `cluster.run_conf_change()` at line 190.
- A2 (line 226-228): creates `ws`, calls `cluster.set_witness_storage(Arc::clone(&ws))` before `run_conf_change()` at line 229. Correctly retains an `Arc` clone for later `load()`.
- A3 (line 263-264): creates `ws`, calls `cluster.set_witness_storage(ws)` before `run_conf_change()` at line 266.

All three call `set_witness_storage` before `run_conf_change()` — correct ordering.

### ✅ Criterion 3: A1 verifies writes/reads work and witness peer in metadata
A1 (`test_witness_basic_with_storage`) does:
- `cluster.must_put(b"k1", b"v1")` + assert `get(b"k1") == Some(b"v1")`
- `cluster.must_put(b"k2", b"v2")` + assert `get(b"k2") == Some(b"v2")`
- Gets region metadata, finds witness peer, asserts `witness.get_id() == witness_peer_id` and `witness.get_store_id() == 0`.

### ✅ Criterion 4: A2 verifies `InMemoryWitnessStorage` has data after cluster runs
A2 (`test_witness_messages_routed`) does:
- Writes data, sleeps 500ms for propagation
- Calls `ws.load(r1).expect("load should not error")`
- Asserts `stored.is_some()` — confirming storage was populated

`WitnessStorage::load` signature verified: `fn load(&self, region_id: u64) -> Result<Option<...>>`. Call matches.

### ✅ Criterion 5: A3 stops all nodes, restarts, kills 1 voter, verifies cluster serves writes/reads
A3 (`test_witness_config_recovery_after_restart`) does:
- Writes initial data
- `stop_node(1)`, `stop_node(2)`, `stop_node(3)` — stops ALL nodes
- `cluster.start().unwrap()` — restarts
- Sleeps 500ms for leader election
- Identifies leader, finds a follower voter, `stop_node(follower)` — kills 1 voter
- Asserts new write (`must_put(b"k2", b"v2")`) and reads (`get(b"k1")`, `get(b"k2")`) succeed

### ✅ Criterion 6: Existing tests NOT modified
`git diff --stat` shows: `1 file changed, 138 insertions(+)`, **0 deletions**.
`git diff | grep "^-"` returns empty — no existing lines were changed or removed.
The three existing tests (`test_add_witness_peer`, `test_witness_peer_does_not_create_physical_peer`, `test_witness_with_region_split`) are untouched.

### ✅ Criterion 7: `cargo check --package tests --test cloud_engine --features testexport` passes
Build finished successfully: `Finished 'dev' profile [unoptimized] target(s)`. Only warnings are from dependency crates (`raft-proto`), not from the test file.

### ✅ Criterion 8: `rustfmt --check` passes
`rustfmt --check --edition 2021 tests/cloud_engine/rfstore/test_witness.rs` exits cleanly with no output.

## Summary

**8/8 criteria fully passed.**

All three tests are well-structured, follow existing patterns in the file, wire storage before node startup, and verify the correct behaviors. Code compiles and formats cleanly. No existing code was modified.