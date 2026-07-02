## Task: Evaluate Phase 2 — Witness Peer Lifecycle + ConfChange

## Context
Phase 2 implements witness peer lifecycle in CSE rfstore. Evaluate that the implementation meets the acceptance criteria.

## Acceptance Criteria

### 2.1 Witness Integration in Peer
- `Peer` struct has `pub(crate) witness: Option<raft::Witness>` field
- Initialized in `Peer::new()` based on `peer.get_is_witness()`
- `is_witness()` helper method exists

### 2.2 Witness Message Processing
- `Peer::process_witness_msg()` method exists in peer.rs
- Calls `Witness::process()` on the witness
- Handles `WitnessResponse::Persist` (logs state update)
- Handles `WitnessResponse::VoteGrant` (constructs MsgRequestVoteResponse, sends via Transport)
- Handles `None` response (stale/unknown)

### 2.3 Witness Message Routing
- `PeerMsg::WitnessMessage(eraftpb::WitnessMessage)` variant in msg.rs
- Handled in `PeerMsgHandler` in peer_fsm.rs via `on_witness_message()`
- `store_fsm.rs on_raft_message()` routes witness messages via `router.send()`
- store_id check happens before witness routing

### 2.4 ConfChange AddWitness Apply
- `apply.rs region_apply_conf_change()`: AddWitness adds peer with `is_witness=true, role=Voter`
- If peer already exists, marks `is_witness=true`
- `store_fsm.rs`: AddWitness adds peer to tracking (peer_heartbeats, etc.)
- No `unimplemented!()` remains for AddWitness in rfstore

### 2.5 ConfChange Validation
- `peer.rs check_conf_change()`: `(ConfChangeType::AddWitness, PeerRole::Voter)` is accepted

### 2.6 Metrics
- `AdminCmdType` label enum includes `add_witness`
- `confchange_cmd_metric::inc_all/inc_success` handles `AddWitness`

### 2.7 Build Quality
- `cargo check -p rfstore -p raftstore` passes
- `cargo fmt -p rfstore -p raftstore -- --check` passes
- No new clippy warnings from changed lines
- metrics.rs indentation is correct (4 spaces, not 8)

## Files to Check
- `components/rfstore/src/store/peer.rs`
- `components/rfstore/src/store/msg.rs`
- `components/rfstore/src/store/peer_fsm.rs`
- `components/rfstore/src/store/peer_worker.rs`
- `components/rfstore/src/store/store_fsm.rs`
- `components/rfstore/src/store/apply.rs`
- `components/raftstore/src/store/fsm/apply.rs`
- `components/raftstore/src/store/metrics.rs`

## Verification Steps
1. `cargo check -p rfstore -p raftstore`
2. `cargo fmt -p rfstore -p raftstore -- --check`
3. Read changed code sections and verify against criteria
4. `git diff --stat` — verify only expected files changed

## Output
PASS or FAIL with specific findings.