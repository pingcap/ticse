# Phase 2: Witness Peer Lifecycle + ConfChange

## Goal
Witness peer can be correctly created, run, and destroyed in CSE. `ConfChangeAddWitness` fully supported.

## Acceptance Criteria

### 2.1 Witness Integration in Peer
- `Peer` struct has `pub(crate) witness: Option<raft::Witness>` field
- When a peer is created with `is_witness=true`, the `witness` field is initialized with `Witness::new(peer_id)`
- When `is_witness=false`, the field is `None`

### 2.2 Witness Message Routing in on_raft_message
- `store_fsm.rs on_raft_message()`: when `msg.has_witness_msg()`, route to the peer's witness processing instead of just logging+returning
- Get the PeerFsm for the region, then call a new method `Peer::process_witness_msg()`
- `Peer::process_witness_msg()`:
  - Extract `msg.get_witness_msg()`
  - Call `self.witness.as_mut().unwrap().process(&witness_msg)`
  - Handle `WitnessResponse::Persist(state)`: persist via WitnessStorage (Phase 2: just log it, actual storage in later phase)
  - Handle `WitnessResponse::VoteGrant(grant)`: construct `eraftpb::Message` with `MsgRequestVoteResponse` and send back via Transport

### 2.3 ConfChange AddWitness Apply
- `apply.rs region_apply_conf_change()`: replace `unimplemented!()` for AddWitness with actual logic:
  - Add witness peer to region.peers with `role=Voter, is_witness=true`
- `store_fsm.rs` ConfChange handling: replace `unimplemented!()` for AddWitness:
  - Similar to AddLearcerNode but track witness peer (add to peer_heartbeats if leader)

### 2.4 ConfChange AddWitness Validation
- `peer.rs check_conf_change()`: allow `(ConfChangeType::AddWitness, PeerRole::Voter)` as valid pair
- Witness peer's `is_witness` must be `true`

### 2.5 Witness Peer Creation on Witness Store
- When a witness peer is first created on its store, initialize `witness` field
- Witness peer should NOT run full Raft (raft_group can be minimal/empty)
- Witness peer must still participate in PeerFsm lifecycle

### 2.6 Build + Lint
- `cargo check -p rfstore` passes
- `cargo fmt -p rfstore -- --check` passes
- No new clippy warnings from changed lines

## Scope Limits
- WitnessStorage: define the trait + a stub implementation (EtcdWitnessStorage with TODO for actual etcd calls)
- Witness peer creation via snapshot/raft log replay: out of scope (will be in later phase)
- Witness→Voter transition: out of scope
- PD integration: out of scope (Phase 3)

## Files to Modify
- `components/rfstore/src/store/peer.rs` — add witness field, process_witness_msg, check_conf_change
- `components/rfstore/src/store/store_fsm.rs` — on_raft_message routing, ConfChange AddWitness
- `components/rfstore/src/store/apply.rs` — region_apply_conf_change AddWitness
- `components/rfstore/src/store/peer_fsm.rs` — on_persisted (if needed for witness)
- New file: `components/rfstore/src/store/witness.rs` — WitnessStorage trait + stub impl (if needed in CSE)

## Dependencies
- raft-rs Witness struct: `raft::Witness` (already available from extended raft-rs)
- raft-rs WitnessResponse: `raft::WitnessResponse` 
- kvproto `metapb.Peer.is_witness`: already exists