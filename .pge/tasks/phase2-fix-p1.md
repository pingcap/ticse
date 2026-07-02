## Task: Fix Phase 2 Review Issue P1 — Initialize witness on ConfChange transition

## Problem
When an existing peer transitions to witness via ConfChange AddWitness, the `Peer.peer.is_witness` flag is set to `true` in `update_region()`, but the `Peer.witness: Option<raft::Witness>` field remains `None`. When a witness message arrives, `process_witness_msg()` finds `self.witness == None`, logs an error, and silently drops the message.

## Fix

In `components/rfstore/src/store/peer.rs`, add a method to initialize the witness if needed:

```rust
/// Ensures the witness processor is initialized if this peer has `is_witness=true`.
/// Called after region metadata updates (e.g., ConfChange transition to witness).
pub(crate) fn maybe_init_witness(&mut self) {
    if self.peer.get_is_witness() && self.witness.is_none() {
        self.witness = Some(raft::Witness::new(self.peer_id()));
        info!(
            "initialized witness processor";
            "tag" => self.tag(),
            "peer_id" => self.peer_id(),
        );
    }
}
```

In `components/rfstore/src/store/store_fsm.rs`, in `update_region()` method, after the peer metadata update loop (where `peer_fsm.peer.peer = peer.clone()` happens), call:

```rust
peer_fsm.peer.maybe_init_witness();
```

Add this right after the `for peer in region.take_peers()...` loop in `update_region()`.

## Verification
1. `cargo check -p rfstore` — must pass
2. `cargo fmt -p rfstore -- --check` — must pass

## Rules
1. READ BEFORE WRITE
2. Output DONE when complete