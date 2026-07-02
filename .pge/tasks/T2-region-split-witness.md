# Task T2: Region Split Witness Initialization (§6.5.1)

## Context
Design doc §6.5.1 says: when a region with witness peer splits, each child region needs its own empty WitnessHardState in storage. Currently `on_split_region()` creates new PeerFsm objects for child regions but never initializes witness state.

## What to do
In `on_split_region()` in `components/rfstore/src/store/store_fsm.rs` (around line 2650), after creating each child region's PeerFsm, check if the child region has witness peers (by checking `new_region.get_peers()` for `is_witness=true`). If so, create an empty WitnessHardState entry in the witness storage.

## Specific changes

In `on_split_region()`, after the `PeerFsm::create()` call for each new child region (around line 2770), add witness initialization:

```rust
// Initialize witness storage for child regions that have witness peers.
// The witness peer is inherited from parent's ConfState during split.
// Each child needs its own empty WitnessHardState (key = /cse/witness/{child_region_id}/state)
// because last_log_index starts from 0 for the new region.
if new_region.get_peers().iter().any(|p| p.get_is_witness()) {
    if let Some(storage) = &self.ctx.raft_ctx.global.witness_storage {
        let empty_state = raft_proto::eraftpb::WitnessHardState::new();
        let empty_version = witness_storage::StorageVersion::from(vec![]);
        if let Err(e) = storage.cas_save(new_region_id, &empty_state, None, &empty_version) {
            warn!(
                "failed to initialize witness state for child region";
                "tag" => &tag,
                "region_id" => new_region_id,
                "error" => ?e,
            );
            CSE_WITNESS_STORAGE_OP_FAILED.inc();
        }
    }
}
```

**IMPORTANT**: Check the actual `cas_save` signature — it takes `(region_id, hard_state, expected_version: Option<StorageVersion>, new_version: &StorageVersion)` or similar. The key is: if no existing state (expected=None), create empty state. Read `witness_storage.rs` to confirm the exact API.

The `WitnessHardState` is from `raft_proto::eraftpb::WitnessHardState`. An empty/default state has term=0, vote=0, subterm=0, last_log_index=0, last_log_term=0.

## Files
- `components/rfstore/src/store/store_fsm.rs` (only `on_split_region` function)

## Verify
```bash
cargo check --package rfstore
```