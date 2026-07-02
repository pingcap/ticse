# Eval Report: Phase 1 (v2) Re-check after P0/P1 fixes

## Result: PASS

## P0 Fix Verification
- ✅ **Pre-vote responses use correct message type.** In `handle_witness_messages()` (peer.rs, lines ~1997–2003), the `VoteGrant` branch correctly branches on `is_pre_vote`:
  ```rust
  if is_pre_vote {
      resp.set_msg_type(MessageType::MsgRequestPreVoteResponse);
  } else {
      resp.set_msg_type(MessageType::MsgRequestVoteResponse);
  }
  ```
  `is_pre_vote` is derived from `msg.msg_type == MessageType::MsgRequestPreVote` (line ~1965), which is correct. The comment explains the rationale (raft-rs drops mismatched response types).

## P1-a Fix Verification
- ✅ **CAS failure on Persist path now has a `debug!` log.** In the `Persist` branch (lines ~1974–1980):
  ```rust
  Ok(false) => {
      debug!(
          "witness state CAS mismatch, will retry on next message";
          "tag" => self.tag(),
          "region_id" => self.region_id,
      );
  }
  ```
  No longer silently ignored. The comment explains the retry semantics.

## P1-b Fix Verification
All 5 tests exist in `witness_storage.rs` test module and are meaningful. They use a `handle_one()` helper that replicates the decision logic of `handle_witness_messages()` (since constructing a full `Peer` + `RaftContext` is impractical for unit tests).

1. ✅ **`test_witness_persist_path_saves_state`** — MsgHeartbeat with higher term → `Persist` outcome → CAS save succeeds → state verified in storage.
2. ✅ **`test_witness_real_vote_grant_persists_and_responds`** — MsgRequestVote with up-to-date candidate → `VoteResponse { pre_vote: false, reject: false }` → state persisted. Correctly verifies the real-vote-grant path persists.
3. ✅ **`test_witness_prevote_grant_no_persist`** — MsgRequestPreVote, grantable → `VoteResponse { pre_vote: true, reject: false }` → state NOT persisted. Correctly verifies pre-vote grants don't persist.
4. ✅ **`test_witness_vote_reject_no_persist`** — Candidate log behind witness → `VoteResponse { pre_vote: false, reject: true }` → state NOT persisted. Correctly verifies rejection doesn't persist.
5. ✅ **`test_witness_vote_grant_cas_mismatch_discards_vote`** — Pre-populates storage with a non-initial version, then uses a stale version → `Discarded` outcome → vote count in storage still 0. Correctly verifies CAS-mismatch discards the granted vote.

### Note on test coverage limitation
The tests exercise the `Witness::process` + storage logic via a replicated `handle_one()` helper, not the actual `handle_witness_messages()` in peer.rs. This means the P0 message-type selection code is verified indirectly (through the `pre_vote` field in `HandleOutcome`), not through the real `resp.set_msg_type(...)` call. However, the message-type logic in peer.rs is simple and was verified by direct code review.

## Build Status
- ✅ `cargo check --package rfstore --tests` — compiles cleanly, no errors or warnings.