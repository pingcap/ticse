# Eval Report: Phase 2 — ConfChange AddWitness

## Result: PASS

All structural and behavioral criteria verified independently by reading source code and running builds.

---

## Criteria

### L1 — Structural

- ✅ **`ConfChangeType::AddWitness` handled in `region_apply_conf_change`** —
  `components/rfstore/src/store/apply.rs:3112` — The `(_, ConfChangeType::AddWitness)` arm clones the peer,
  calls `peer.set_is_witness(true)`, sets role based on `ConfChangeKind` (Voter / IncomingVoter), and pushes
  the peer into `region.mut_peers()`. This is inside the `region_apply_conf_change` function (defined at line 2963).
  Then `confchange_cmd_metric::inc_success(change_type)` is called.

- ✅ **`ConfChangeType::AddWitness` handled in store_fsm.rs ConfChange path (NO Peer/PeerFsm created)** —
  `components/rfstore/src/store/store_fsm.rs:2928` — The `AddWitness` arm only logs an `info!` message
  ("witness peer added to region (no physical peer created)"). Unlike `AddNode`/`AddLearnerNode`, it does NOT
  insert into `peer_heartbeats`, does NOT push to `peers_start_pending_time`, and does NOT create any
  PeerFsm/PeerWorker. This matches the design doc §4.2.4 requirement.

- ✅ **`check_conf_change()` allows `(AddWitness, Voter)` combination** —
  `components/rfstore/src/store/peer.rs:3912` — The match arm
  `| (ConfChangeType::AddWitness, PeerRole::Voter) => {}` allows this combination. All other role combinations
  for AddWitness fall through to the `_ =>` error arm.

- ✅ **Metrics `add_witness` registered in AdminCmdType and counted in confchange_cmd_metric** —
  - `components/raftstore/src/store/metrics.rs:45` — `add_witness` is listed in the `AdminCmdType` label_enum.
  - `components/raftstore/src/store/fsm/apply.rs:64,74` — Both `inc_all` and `inc_success` map
    `ConfChangeType::AddWitness` to `&PEER_ADMIN_CMD_COUNTER.add_witness`.

- ✅ **Build passes: `cargo check --package rfstore`** — Compiled successfully: `Finished dev profile [unoptimized] target(s) in 6.46s`. No errors.
- ✅ **Build passes: `cargo check --package raftstore`** — Compiled successfully: `Finished dev profile [unoptimized] target(s) in 0.32s`. No errors (only dependency warnings from `raft-proto`).

### L2 — Behavioral

- ✅ **ConfChange AddWitness does NOT create a PeerFsm/PeerWorker** —
  Verified by code review of `store_fsm.rs:2928-2937`. The `AddWitness` arm contains only an `info!` log
  statement. There is no `create_peer()`, no `PeerFsm::create()`, no router registration — nothing that would
  instantiate a physical peer. This directly contrasts with `AddNode`/`AddLearnerNode` which manipulate
  `peer_heartbeats` and `peers_start_pending_time`.

- ✅ **Region peer list includes witness peer with `is_witness=true` after AddWitness** —
  Verified in `apply.rs:3112-3120`. The peer is cloned, `set_is_witness(true)` is called, the role is set,
  and the peer is pushed via `region.mut_peers().push(peer)`. The region's conf_ver is incremented afterward.

- ✅ **WitnessStorage cleanup on RemoveNode(witness)** —
  `store_fsm.rs:2908-2917` — Inside the `RemoveNode` arm, there is a conditional:
  ```rust
  if peer.get_is_witness() {
      if let Some(storage) = &self.ctx.raft_ctx.global.witness_storage {
          if let Err(e) = storage.delete(peer_fsm.peer.region_id) ...
      }
  }
  ```
  This calls `WitnessStorage::delete(region_id)` when the removed peer has `is_witness=true`.

- ✅ **Non-witness RemoveNode does NOT call WitnessStorage::delete** —
  The `storage.delete()` call is guarded by `if peer.get_is_witness()`. A non-witness peer has
  `is_witness=false`, so the delete path is never entered for regular RemoveNode operations.

---

## Issues Found

None. All criteria pass. The implementation is consistent with the design doc at
`docs/design/2f1a-extended-raft-design.md` §4.2.4, which specifies:
- AddWitness adds to `region.peers` with `is_witness=true` — ✅ done in `apply.rs`
- No Peer/PeerFsm/PeerWorker created — ✅ only logging in `store_fsm.rs`
- `check_conf_change()` validates `(AddWitness, Voter)` — ✅ in `peer.rs:3912`
- RemoveNode(witness) cleans up etcd state — ✅ conditional `WitnessStorage::delete()` in `store_fsm.rs`