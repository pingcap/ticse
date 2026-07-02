## Task: Phase 2 — Witness Peer Lifecycle + ConfChange

## Context
Phase 2 implements witness peer lifecycle in CSE rfstore. raft-rs already provides `Witness` struct and `WitnessResponse` enum. `metapb.Peer.is_witness` field already exists. Phase 1 added witness gRPC message routing (currently just logs and returns).

## Key References
- raft-rs Witness: `/Users/genius/project/raft-rs/src/witness.rs`
  - `Witness::new(id: u64) -> Witness`
  - `Witness::process(&mut self, msg: &WitnessMessage) -> Option<WitnessResponse>`
  - `Witness::restore(&mut self, state: &WitnessHardState)`
  - `Witness::to_hard_state(&self) -> WitnessHardState`
- raft-rs WitnessResponse:
  - `WitnessResponse::Persist(WitnessHardState)` — persist state
  - `WitnessResponse::VoteGrant(bool)` — vote response (true=grant, false=reject)
- metapb.Peer: has `is_witness: bool` field (field number 4)
- eraftpb.WitnessMessage: has `msg_type`, `from`, `to`, `term`, `last_log_*`, `replication_set_*`, `vote_ids`, `vote_vals`, `entries`, `commit`
- eraftpb.MessageType: `MsgRequestVoteResponse`, `MsgRequestPreVoteResponse`

## Implementation Steps

### Step 1: Add witness field to Peer struct

In `components/rfstore/src/store/peer.rs`:

1. Add field to `Peer` struct (after `last_active_time` or near the end before read_progress):
```rust
/// Witness processor for witness peers. `None` for normal voter/learner peers.
pub(crate) witness: Option<raft::Witness>,
```

2. In `Peer::new()`, initialize based on `peer.get_is_witness()`:
```rust
let witness = if peer.get_is_witness() {
    Some(raft::Witness::new(peer.get_id()))
} else {
    None
};
```
Add `witness,` to the struct initialization.

3. Add a helper method:
```rust
/// Returns true if this peer is a witness peer.
pub(crate) fn is_witness(&self) -> bool {
    self.peer.get_is_witness()
}
```

### Step 2: Implement witness message processing

In `peer.rs`, add a new method:
```rust
/// Processes a WitnessMessage received from the leader/candidate.
/// This is called instead of `step()` for witness peers.
pub(crate) fn process_witness_msg(
    &mut self,
    ctx: &mut RaftContext,
    witness_msg: eraftpb::WitnessMessage,
) {
    let witness = match self.witness.as_mut() {
        Some(w) => w,
        None => {
            error!(
                "received witness message but peer is not a witness";
                "tag" => self.tag(),
                "peer_id" => self.peer_id(),
            );
            return;
        }
    };

    let from_peer_id = witness_msg.get_from();
    let response = witness.process(&witness_msg);

    match response {
        Some(raft::WitnessResponse::Persist(state)) => {
            // TODO: persist via WitnessStorage in a later phase.
            // For now, update the in-memory witness state (already done by process()).
            debug!(
                "witness state updated";
                "tag" => self.tag(),
                "peer_id" => self.peer_id(),
                "term" => state.get_state().get_term(),
                "last_log_index" => state.get_last_log_index(),
                "last_log_subterm" => state.get_last_log_subterm(),
            );
        }
        Some(raft::WitnessResponse::VoteGrant(grant)) => {
            // Construct a MsgRequestVoteResponse and send back to the candidate.
            let mut resp_msg = eraftpb::Message::default();
            // Use MsgRequestVoteResponse for both vote and prevote.
            // raft-rs handles the distinction at the receiver side based on context.
            resp_msg.set_msg_type(eraftpb::MessageType::MsgRequestVoteResponse);
            resp_msg.set_to(from_peer_id);
            resp_msg.set_from(self.peer_id());
            resp_msg.set_term(witness.term);
            resp_msg.set_reject(!grant);

            // Build a RaftMessage to send via Transport.
            let mut raft_msg = self.prepare_raft_message();
            if let Some(to_peer) = self.get_peer_from_cache(from_peer_id) {
                raft_msg.set_to_peer(to_peer);
                raft_msg.set_message(resp_msg);
                let msgs = vec![raft_msg];
                self.send_raft_messages(ctx, msgs);
            } else {
                warn!(
                    "failed to look up candidate peer for vote response";
                    "tag" => self.tag(),
                    "peer_id" => self.peer_id(),
                    "candidate" => from_peer_id,
                );
            }
        }
        None => {
            // Stale message or unknown type — ignore.
            debug!(
                "witness message produced no response";
                "tag" => self.tag(),
                "peer_id" => self.peer_id(),
            );
        }
    }
}
```

IMPORTANT: Read `prepare_raft_message()` and `get_peer_from_cache()` in peer.rs first to verify their signatures. Read `send_raft_messages()` to understand how messages are sent. Make sure the vote response path follows the same patterns.

### Step 3: Route witness messages in on_raft_message

In `store_fsm.rs on_raft_message()`, replace the current Phase 1 placeholder:
```rust
if msg.has_witness_msg() {
    debug!(
        "received witness message";
        ...
    );
    // TODO(Phase 2): Route to Witness::process()
    return;
}
```

With:
```rust
if msg.has_witness_msg() {
    debug!(
        "received witness message";
        "region_id" => msg.get_region_id(),
        "from_peer" => msg.get_from_peer().get_id(),
        "to_peer" => msg.get_to_peer().get_id(),
        "msg_type" => ?msg.get_witness_msg().get_msg_type(),
    );

    // Route to the peer's witness processor.
    let region_id = msg.get_region_id();
    let peer_msg = PeerMsg::WitnessMessage(msg.take_witness_msg());
    match self.ctx.global.router.send(region_id, peer_msg) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            self.ctx.raft_metrics.message_dropped.full.inc();
        }
        Err(TrySendError::Disconnected(_)) => {
            // Peer doesn't exist or was destroyed. This can happen if the
            // witness peer hasn't been created yet on this store.
            // TODO: Check if we need to create the peer first.
        }
    }
    return;
}
```

Wait — there's a problem. The witness message might arrive BEFORE the peer is created on this store. But `on_raft_message` is on the StoreMsgHandler which handles store-level messages. We need to route the witness message to the PeerFsm.

Actually, looking at the code flow more carefully: `on_raft_message` first checks if the target peer exists. If it doesn't, it tries to create it via `maybe_create_peer`. The witness routing should happen AFTER we know the peer exists.

Read the full `on_raft_message` function flow carefully. The witness check currently happens BEFORE `check_msg` and before peer lookup. This is wrong for Phase 2 — we need to move it AFTER the peer is confirmed to exist.

Actually the simplest approach: route the witness message to the PeerFsm via the router. The PeerFsm's message handler will process it. This requires:

1. Add a new `PeerMsg::WitnessMessage(eraftpb::WitnessMessage)` variant in `msg.rs`
2. Handle it in `PeerMsgHandler::on_message` in `peer_fsm.rs`

### Step 3a: Add PeerMsg variant in msg.rs

In `components/rfstore/src/store/msg.rs`, add to `PeerMsg` enum:
```rust
/// Witness message from leader/candidate (Extended Raft).
WitnessMessage(eraftpb::WitnessMessage),
```

Read the existing PeerMsg enum to find where to add it.

### Step 3b: Handle in PeerMsgHandler in peer_fsm.rs

In `peer_fsm.rs`, find the `on_message` handler (the match on `msg`). Add:
```rust
PeerMsg::WitnessMessage(msg) => {
    self.on_witness_message(msg);
}
```

Add the method:
```rust
fn on_witness_message(&mut self, msg: eraftpb::WitnessMessage) {
    if !self.fsm.peer.is_witness() {
        warn!(
            "received witness message but peer is not a witness";
            "tag" => self.peer.tag(),
            "peer_id" => self.peer_id(),
            "msg_type" => ?msg.get_msg_type(),
        );
        return;
    }
    self.fsm.peer.process_witness_msg(self.ctx, msg);
}
```

### Step 3c: Move witness check in store_fsm.rs

Keep the witness check in `on_raft_message` but instead of returning early, route via router. BUT: if the peer doesn't exist yet, the message will be dropped. For Phase 2, this is acceptable — the witness peer must be created first via ConfChange before it can receive witness messages.

Actually, re-examine the flow: the witness check happens before `check_msg` and `maybe_create_peer`. For Phase 2, keep the witness check where it is but route the message. The witness peer will have been created by a prior ConfChange, so the PeerFsm should exist.

Move the store_fsm.rs witness routing to send via the router as described above. Remove the `return;` and replace with actual routing.

### Step 4: ConfChange AddWitness in apply.rs

In `apply.rs region_apply_conf_change()`, replace the `unimplemented!()`:
```rust
(_, ConfChangeType::AddWitness) => {
    // AddWitness adds the peer as a witness voter.
    match find_peer_mut(&mut region, store_id) {
        Some(exist_peer) => {
            // Peer already exists in region — mark as witness.
            exist_peer.set_is_witness(true);
        }
        None => {
            let mut peer = peer.clone();
            peer.set_role(PeerRole::Voter);
            peer.set_is_witness(true);
            region.mut_peers().push(peer);
        }
    }
}
```

Read the surrounding code to match patterns. Check what `find_peer_mut` does — it looks up by store_id.

### Step 5: ConfChange AddWitness in store_fsm.rs

In `store_fsm.rs`, find the ConfChange handling (around line 2926). Replace `unimplemented!()`:
```rust
ConfChangeType::AddWitness => {
    // Add witness peer to tracking (similar to AddNode/AddLearnerNode).
    peer_fsm.peer.peer_heartbeats.insert(peer_id, now);
    if peer_fsm.peer.is_leader() {
        need_ping = true;
        peer_fsm.peer.peers_start_pending_time.push((peer_id, now));
    }
}
```

Read the surrounding code to understand `peer_fsm`, `now`, `need_ping` etc.

### Step 6: ConfChange AddWitness validation in check_conf_change

In `peer.rs check_conf_change()`, find the match on `(change_type, peer.get_role())`. Add:
```rust
(ConfChangeType::AddWitness, PeerRole::Voter) => {}
```

Read the existing valid pairs to understand the pattern. The peer must have `is_witness=true` and `role=Voter`.

### Step 7: Metrics for ConfChange AddWitness

In `components/rfstore/src/store/util.rs`, verify `STR_CONF_CHANGE_ADDWITNESS` exists (it was added in Phase 0). If the metrics function that maps ConfChangeType to string needs updating, update it.

Read the metrics-related code to see if AddWitness is already handled.

## Verification
1. `cargo check -p rfstore` — must pass
2. `cargo fmt -p rfstore -- --check` — must pass  
3. Read all changed code sections to verify correctness
4. Verify no `unimplemented!()` remains for AddWitness in rfstore

## Rules
1. READ BEFORE WRITE — read each function before modifying it
2. Follow existing code patterns (match the style of nearby code)
3. Keep changes minimal and focused
4. Add doc comments for public APIs
5. Output DONE when complete