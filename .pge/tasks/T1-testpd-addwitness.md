# Task T1: TestPdClient AddWitness Support

## Context
The mock PD (`TestPdClient` in `components/test_pd_client/src/pd.rs`) has an `Operator` enum that drives conf changes via heartbeat responses. It currently has no `AddWitness` variant, so tests cannot trigger the `ConfChangeAddWitness` path.

## What to do
Add `AddWitness` support to the mock PD so tests can drive the 2F1A witness flow.

## Specific changes needed

### 1. Add `AddWitness` variant to the `Operator` enum (line ~115-150)
```rust
AddWitness {
    peer: metapb::Peer,
    policy: SchedulePolicy,
},
```

### 2. Handle `AddWitness` in `make_region_heartbeat_response()` (line ~221-300)
Add a match arm that emits the ConfChangeAddWitness response:
```rust
Operator::AddWitness { ref peer, .. } => {
    // eraftpb::ConfChangeType::AddWitness = 3
    new_pd_change_peer_v2(vec![change_peer(ConfChangeType::AddWitness, peer.clone())])
}
```
Note: `ConfChangeType` is `raft_proto::eraftpb::ConfChangeType`. The `AddWitness` variant should already be in scope since other variants are used. Check the import at line 13: `use raft_proto::eraftpb::ConfChangeType;` or similar.

### 3. Add `add_witness()` and `must_add_witness()` methods on `TestPdClient` (near line ~1369)
```rust
pub fn add_witness(&self, region_id: u64, peer: metapb::Peer) {
    let op = Operator::AddWitness {
        peer,
        policy: SchedulePolicy::TillSuccess,
    };
    self.schedule_operator(region_id, op);
}
```
For `must_add_witness()`, follow the pattern of `must_add_peer()` — schedule the op then poll until the witness peer appears in region metadata.

### 4. Add `must_add_witness` to `PdClientExt` trait (in `components/test_pd_client/src/lib.rs`)
Add a method:
```rust
fn must_add_witness(&self, region_id: u64, peer: metapb::Peer);
```
And implement it for TestPdClient (impl block around line ~2558).

### 5. Handle `AddWitness` in `JointConfChange` if needed
Check if `JointConfChange` (line ~146) needs an `AddWitness` arm too. The `joint_confchange` method (line ~1392) filters by `ConfChangeType` — add `AddWitness` to the add_peers path.

## Files
- `components/test_pd_client/src/pd.rs`
- `components/test_pd_client/src/lib.rs`

## Verify
```bash
cargo check --package test_pd_client
```