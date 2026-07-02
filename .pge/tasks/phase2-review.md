## Task: Review Phase 2 — Witness Peer Lifecycle + ConfChange

## Context
Phase 2 implements witness peer lifecycle. Code has been evaluated (PASS). Review for correctness, edge cases, and potential issues.

## Files to Review
- `components/rfstore/src/store/peer.rs` — witness field, process_witness_msg, check_conf_change
- `components/rfstore/src/store/msg.rs` — PeerMsg::WitnessMessage variant
- `components/rfstore/src/store/peer_fsm.rs` — on_witness_message
- `components/rfstore/src/store/peer_worker.rs` — WitnessMessage exhaustiveness
- `components/rfstore/src/store/store_fsm.rs` — on_raft_message routing, ConfChange AddWitness
- `components/rfstore/src/store/apply.rs` — region_apply_conf_change AddWitness
- `components/raftstore/src/store/fsm/apply.rs` — confchange_cmd_metric
- `components/raftstore/src/store/metrics.rs` — add_witness label

## Review Focus
1. **Correctness of witness message flow**: Does the message correctly flow from gRPC → store_fsm → router → peer_fsm → peer.process_witness_msg → Witness::process → response handling?
2. **Vote response construction**: Is the MsgRequestVoteResponse correctly built? Missing fields (context, log fields)?
3. **Witness peer creation**: When a witness peer is created via ConfChange on the witness store, does it correctly initialize the witness field? Is the peer created via standard PeerFsm::replicate?
4. **ConfChange apply correctness**: Does region_apply_conf_change correctly handle AddWitness when peer already exists vs. doesn't exist?
5. **Error handling**: What happens if router.send fails (peer doesn't exist)?
6. **Thread safety**: Any concerns with the witness field being accessed from PeerFsm?
7. **Edge cases**: Witness peer receiving non-witness messages? Non-witness peer receiving witness messages?

## Output
Review findings with severity levels (P0/P1/P2/P3).