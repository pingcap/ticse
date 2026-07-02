# Eval Report: T1 — TestPdClient AddWitness Support

## Criteria

### 1. `Operator` enum has `AddWitness { peer, policy }` variant
**PASS** — `pd.rs` line ~148: `AddWitness { peer: metapb::Peer, policy: SchedulePolicy }` variant added to the `Operator` enum.

### 2. `make_region_heartbeat_response()` emits `ConfChangeType::AddWitness` for `AddWitness` ops
**PASS** — `make_region_heartbeat_response` (line 225) has a match arm for `Operator::AddWitness { ref peer, .. }` that calls `new_pd_change_peer_v2(vec![change_peer(ConfChangeType::AddWitness, peer.clone())])`.

### 3. `try_finished()` has an `AddWitness` match arm checking `is_witness=true`
**PASS** — `try_finished` (line 313) has an `AddWitness` arm that checks `region.get_peers().iter().any(|p| p.get_id() == peer.get_id() && p.get_is_witness())` and also verifies the peer is not in `pending_peers`.

### 4. `add_witness()` method on TestPdClient schedules the operator
**PASS** — `pub fn add_witness(&self, region_id, peer)` creates an `Operator::AddWitness { peer, policy: SchedulePolicy::TillSuccess }` and calls `self.schedule_operator(region_id, op)`.

### 5. `must_add_witness()` polls until witness peer appears
**PASS** — `pub fn must_add_witness` calls `add_witness`, then polls up to `pd_test_wait_retry_count()` iterations (10ms sleep each), checking via `find_peer` that the peer exists with `is_witness == true`. Panics with descriptive message if it times out.

### 6. `PdClientExt` trait has `must_add_witness`, implemented for both TestPdClient and RpcClient
**PASS** — Trait method declared in `lib.rs`. `TestPdClient` impl delegates to `TestPdClient::must_add_witness`. `RpcClient` impl in `real_pd.rs` provides `unimplemented!()` stub (consistent with other methods like `must_add_peer`).

### 7. `cargo check --package test_pd_client` passes
**PASS** — Build completes successfully with only pre-existing warnings from `raft-proto` dependency (mutable static refs, unrelated to this change).

## Overall Verdict: **PASS** (7/7)