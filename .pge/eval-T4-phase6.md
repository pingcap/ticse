# Eval T4: Integration Test — Basic 2F1A Witness Flow

## Criteria Evaluation

### 1. ✅ Test file exists
`tests/cloud_engine/rfstore/test_witness.rs` exists with 3 tests.

### 2. ✅ Module registered
`mod test_witness;` confirmed in `tests/cloud_engine/rfstore/mod.rs`.

### 3. ✅ `test_add_witness_peer`
- Bootstraps 2-voter cluster via `run_conf_change` + `must_add_peer`
- Verifies cluster works before (`must_put`/`get` on k1)
- Adds witness via `pd_client.must_add_witness(r1, new_witness_peer(0, witness_peer_id))`
- Verifies witness peer in region metadata: `is_witness=true`, correct peer_id, store_id=0
- Verifies cluster still works after (must_put/get k2)

### 4. ✅ `test_witness_peer_does_not_create_physical_peer`
- Records voter count before adding witness
- Adds witness peer
- Verifies exactly 1 witness peer, voter count unchanged
- Verifies witness has store_id=0 (no physical store)
- Verifies cluster remains healthy

### 5. ✅ `test_witness_with_region_split`
- Sets up 2F1A configuration with witness
- Splits at "k2" via `cluster.must_split`
- Verifies both child regions inherit exactly 1 witness peer with store_id=0
- Verifies data accessibility in both children

### 6. ✅ Uses existing patterns
- `new_node_cluster(0, count)` ✓
- `disable_default_operator()` ✓
- `must_put`/`get` ✓
- `new_peer`, `new_witness_peer` from existing utilities ✓
- `alloc_id()`, `must_add_witness()` from test_pd_client ✓
- `sleep_ms`, `must_split` from test_raftstore ✓

### 7. ✅ No Rust type errors
`cargo test --package tests --test cloud_engine --features testexport --no-run` produces only macOS linker errors (`error: linking with cc failed`), which are explicitly acceptable. No `error[` type errors present.

## Summary: 7/7 criteria fully passed, 0 partial

All acceptance criteria met. Tests are well-structured, follow existing patterns, and cover all three required scenarios (add witness, no physical peer, region split inheritance).