## Task: Rewrite 2F1A Design Document to v3

## Context
This is a design document for implementing 2F1A (2 Fire replicas + 1 Arbitrator) using Extended Raft in a Cloud Storage Engine (CSE). The current v2 document has fundamental misunderstandings about how Extended Raft's witness mechanism works.

The project uses:
- `raft-rs` (at `~/project/raft-rs`): Extended Raft algorithm implementation (already complete)
- CSE rfstore (at `~/project/cloud-storage-engine/components/rfstore`): Integration layer
- PD (at `~/project/pd-cse`): Scheduling and placement rules

## What to Implement

Rewrite `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-extended-raft-design.md` from v2 to v3. Read the existing v2 first, then apply ALL of the following corrections:

### Correction 1: Witness Access Pattern (CRITICAL FIX)

The v2 document incorrectly describes witness as "轮询驱动" (polling-driven) with continuous etcd access. This is WRONG.

**Correct understanding (confirmed from raft-rs code `maybe_commit()` at raft.rs:1103-1145):**

- **Normal path (2 healthy voters)**: Witness is NOT in the active replication set. `one_less_than_quorum_in_replication_set()` does not return the witness. Witness is NEVER contacted. Zero overhead.
- **Degraded path (1 voter down) — first write in new subterm**: Leader detects voter failure → `change_replication_set()` → subterm increments → `send_append_to_witness()` sends ONE WitnessMessage via gRPC. Witness persists state. This is a ONE-TIME burst per subterm change.
- **Degraded steady state (same subterm)**: After the first contact, `witness_subterm[half] == current_subterm` → shortcut replication synthesizes witness acks locally in the leader's memory (raft.rs:1121-1127: `pr.matched = *idx`). NO RPC to witness. NO etcd access. Zero witness communication.
- **Witness is ONLY contacted**: (1) subterm changes (fault events: voter down, voter recovered) or (2) leader election (candidate needs witness vote).

**Key point**: In a stable degraded cluster (1 voter down, continuous writes), witness is contacted exactly ONCE when the voter goes down, then NEVER again until another fault event. The v2's section 6.1 and 6.2 about "轮询间隔" and "批量轮询" are completely wrong and must be rewritten.

### Correction 2: WitnessMessage Transport

The v2 document mentions "轮询 etcd" as the communication mechanism. This is WRONG.

**Correct design (confirmed decisions):**
- Leader extracts `witness_messages` from `Ready` in `handle_raft_ready()`
- WitnessMessage is transported via existing gRPC Transport by extending `RaftMessage` proto with a new `witness_msg` field (field number 13)
- Receiving end (witness peer's store) routes in `PeerFsm::on_raft_message`: if `msg.has_witness_msg()`, dispatch to `Witness::process()` instead of `Peer::step()`
- `WitnessResponse::VoteGrant(bool)` is converted to standard `eraftpb::Message { msg_type: MsgRequestVoteResponse, reject: !grant }` and sent back via existing Transport — no new response proto needed
- `WitnessResponse::Persist(WitnessHardState)` is handled by calling `WitnessStorage::conditional_save()` locally

### Correction 3: WitnessPeer Reuses `Peer` Struct

The v2 mentions "WitnessPeer" and "WitnessManager (轮询驱动)". Correct:
- Witness peer reuses the existing `Peer` struct, just like Learner peers do — no separate struct
- `metapb::Peer.is_witness: bool` (already exists in proto) distinguishes witness peers
- raft-rs ensures witness peers never receive standard `MsgAppend` (checked in `maybe_send_append()`: `if pr.is_paused() || pr.is_witness { skip }`)
- PeerStorage initializes normally but never stores raft log entries for witness peers (raft-rs algorithm guarantees this)
- Remove all references to "WitnessManager (轮询驱动)" and "轮询" mechanisms

### Correction 4: Performance Baselines De-emphasized

This feature is about **High Availability + Strong Consistency**, NOT performance. Remove or significantly reduce:
- Performance comparison tables (3F baseline vs 2F1A targets)
- Performance acceptance criteria
- Emphasize: cost savings (1/3 storage) + HA (survive 1 node failure with 2 replicas) + strong consistency

### Correction 5: 2F1A↔3F Switching Scope

- **Bidirectional 2F1A↔3F switching is OUT OF SCOPE for this phase**, deferred to later planning
- But must document the compatibility analysis to prove no "unimplementable holes":
  - **2F1A → 3F path**: RemoveNode(witness) → 2F → AddNode(voter) → 3F. Each step is Simple ConfChange (single change). No Joint Consensus intermediate state.
  - **3F → 2F1A path** (for future reference): RemoveNode(voter) → 2F → AddWitness(witness) → 2F1A. Also Simple ConfChange.
  - raft-rs code confirms: `remove()` in changer.rs clears `cfg.witnesses[0]`, and `make_witness()` sets it. `apply_conf_change()` triggers `maybe_start_new_subterm()` when `has_witness()` returns true.
  - **Decision: Use Simple ConfChange (single-step) only, NOT Joint Consensus.** Rationale: (1) predictable quorum calculation at each step, (2) simpler debugging, (3) avoids complex joint + witness interaction testing. Record this decision explicitly.

### Correction 6: Voting Safety Constraint

Add explicit safety invariant section:
- CSE MUST persist `WitnessHardState` (via `WitnessStorage::conditional_save()`) BEFORE sending `MsgRequestVoteResponse` back to candidate
- If persistence fails, the vote response MUST be dropped (candidate will election-timeout and retry)
- This prevents double-voting crashes leading to split brain
- `VoteGrant(false)` does not need persistence (rejecting a vote doesn't change safety-relevant state)

### Correction 7: Edge Cases from Paper

Add edge case discussions:
- **Cascading failure (paper §4.3)**: Rare scenario where witness has more up-to-date state than surviving regular server → cluster can't elect leader until the other server restarts. Paper suggests adding delay in HandleAppendEntriesToWitnessRequest to reduce probability.
- **Catching up (paper §4.4)**: When recovered voter rejoins, if its log lags significantly, leader can't commit until it catches up. Solution: rejoin as learner first, catch up, then ConfChange promote to voter. 2F1A supports learner role natively.

### What to Preserve from v2
- Section 1 (Background) — mostly correct, just remove performance emphasis
- Section 1.4 (PD old witness) — correct
- Section 2 (Architecture) — fix the "轮询驱动" label and polling references
- Section 3 (Witness storage) — WitnessStorage trait abstraction is correct, keep etcd-first + S3-future
- Section 4 (Component changes) — mostly correct
- Section 5 (Compatibility) — correct
- Section 7 (Monitoring metrics) — keep but remove polling-specific metrics
- Section 8 (Future extensions) — keep

## Files to Modify
- `/Users/genius/project/cloud-storage-engine/docs/design/2f1a-extended-raft-design.md` — rewrite from v2 to v3

## Verification
1. Read the rewritten document and verify ALL corrections above are applied
2. Ensure no references to "轮询" (polling) remain except in explicitly corrected context
3. Ensure performance baseline tables are removed or de-emphasized
4. Ensure 2F1A↔3F switching is marked as deferred
5. Verify Simple ConfChange decision is documented with rationale
6. Output `DONE: docs/design/2f1a-extended-raft-design.md` when complete

## Rules
1. READ BEFORE WRITE — read the full v2 document first
2. Write in Chinese, matching existing document language
3. Preserve correct content, only fix what's wrong
4. Keep document structure and formatting conventions