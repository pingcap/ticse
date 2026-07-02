# Task T4: Integration Test — Basic 2F1A Witness Flow

## Context
We need an end-to-end integration test that exercises the full 2F1A witness path: PD mock dispatches ConfChangeAddWitness → CSE raftstore applies it → witness peer in region metadata → witness messages processed.

## Test Infrastructure
- Tests live in `tests/cloud_engine/rfstore/` directory
- Each test file is declared as `mod test_xxx;` in `tests/cloud_engine/rfstore/mod.rs`
- Tests use `new_node_cluster(id, count)` from `test_rfstore`
- Mock PD is `cluster.pd_client` (type: `Arc<TestPdClient>`)
- `pd_client.disable_default_operator()` disables auto-replica-management
- `pd_client.must_add_witness(region_id, peer)` dispatches AddWitness (just added in T1)
- `new_witness_peer(store_id, peer_id)` creates a witness peer (from `tikv_util::store`)
  - **IMPORTANT**: Extended Raft witnesses have `store_id=0` (no physical store)
  - But `new_witness_peer(0, peer_id)` should work since the peer is purely logical

## What to create

### File: `tests/cloud_engine/rfstore/test_witness.rs`

Write these test cases:

#### Test 1: `test_add_witness_peer`
```rust
#[test]
fn test_add_witness_peer() {
    let count = 3;
    let mut cluster = new_node_cluster(0, count);
    let pd_client = Arc::clone(&cluster.pd_client);
    pd_client.disable_default_operator();

    // Bootstrap with 2 voters
    let r1 = cluster.run_conf_change();
    pd_client.must_add_peer(r1, new_peer(2, 2));
    pd_client.must_add_peer(r1, new_peer(3, 3));

    // Verify cluster works
    cluster.must_put(b"k1", b"v1");
    assert_eq!(cluster.get(b"k1"), Some(b"v1".to_vec()));

    // Add witness peer
    let witness_peer_id = pd_client.alloc_id().unwrap();
    let witness_peer = new_witness_peer(0, witness_peer_id);
    pd_client.must_add_witness(r1, witness_peer);

    // Verify witness peer appears in region metadata
    let region = pd_client.get_region(b"k1").unwrap();
    let has_witness = region.get_peers().iter().any(|p| p.get_is_witness());
    assert!(has_witness, "region should have a witness peer after add");

    // Verify cluster still works after adding witness
    cluster.must_put(b"k2", b"v2");
    assert_eq!(cluster.get(b"k2"), Some(b"v2".to_vec()));
}
```

#### Test 2: `test_witness_peer_does_not_create_physical_peer`
```rust
#[test]
fn test_witness_peer_does_not_create_physical_peer() {
    // Start with 2-node cluster, add witness
    // Verify no new store/shard is created for the witness (store_id=0)
    // The witness is purely logical — only exists in region metadata
}
```

#### Test 3: `test_witness_with_region_split`
```rust
#[test]
fn test_witness_with_region_split() {
    // Set up 2F1A region (2 voters + 1 witness)
    // Split the region
    // Verify child region inherits witness peer
    // Verify witness peer in child region has is_witness=true
}
```

### File: `tests/cloud_engine/rfstore/mod.rs`
Add `mod test_witness;` to the module declarations.

## Key patterns to follow
- Look at `test_conf_change.rs` for the pattern of setting up clusters, calling conf changes, verifying results
- Use `cluster.must_put()` and `cluster.get()` for basic data operations
- Use `pd_client.get_region(key)` to inspect region metadata
- Use `pd_client.must_split_region()` for splits (see `test_split_region.rs` for examples)
- Tests use `#[test]` attribute (standard Rust tests)
- Use `sleep_ms(100)` or retry loops when waiting for async operations

## Important notes
- The mock PD doesn't have real etcd, so WitnessStorage operations may not be exercisable in tests
  - The test should verify the **raft layer** behavior (conf change accepted, region metadata updated)
  - Witness message processing requires an actual etcd or InMemoryWitnessStorage — check if the test cluster's GlobalContext.witness_storage is set
  - If it's None in tests, the witness messages will be logged as warnings but not crash — test should tolerate this
- Focus on verifying the **structural** path works: PD dispatches → CSE accepts → region updated → cluster continues to work

## Verify
```bash
cargo test --package tests --test cloud_engine --features testexport test_add_witness_peer
```
(If the test requires longer timeout or the binary doesn't compile, report the error.)