// Copyright 2026 PingCAP, Inc.

use super::*;

#[test]
fn test_typed_witness_handoff_finishes_applied_joint_and_prepare_merge() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    region.mut_peers()[0].set_role(metapb::PeerRole::DemotingVoter);
    append_peer(&mut region, 2, 2);
    append_peer(&mut region, 3, 3);
    let (mut fsm, mut ctx, _dir) = build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.r.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    let last_index = fsm.peer.get_store().last_index();
    let term = fsm.peer.term();
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(last_index, term));
    fsm.peer.raft_group.raft.raft_log.committed = last_index;
    fsm.peer.pending_merge_state = Some(Default::default());
    assert!(fsm.peer.in_joint_state());
    assert!(!fsm.peer.raft_group.raft.has_pending_conf());
    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = last_index;
        progress.recent_active = true;
    }
    fsm.peer.raft_group.raft.msgs.clear();

    // A data-less leader must hand off so Full can finish flush/LeaveJoint.
    // These are already-applied control states, not pending admin entries.
    fsm.peer.maybe_transfer_witness_leader(&ctx.cfg);
    let request = fsm
        .peer
        .raft_group
        .raft
        .msgs
        .iter()
        .find(|message| message.get_msg_type() == MessageType::MsgTransferLeader)
        .expect("applied joint/PrepareMerge must permit a typed probe");
    let mut reply =
        RecoveryTransfer::decode(request.get_context(), RECOVERY_TRANSFER_LEADER_REQUEST_CTX)
            .unwrap();
    reply.persisted_index = last_index;
    reply.applied_index = last_index;
    let mut response = raft_proto::eraftpb::Message::default();
    response.set_msg_type(MessageType::MsgTransferLeader);
    response.set_from(2);
    response.set_to(fsm.peer.peer_id());
    response.set_log_term(term);
    response.set_context(reply.encode(RECOVERY_TRANSFER_LEADER_REPLY_CTX));
    fsm.peer.on_recovery_transfer_reply(&mut ctx, &response);
    assert_eq!(fsm.peer.raft_group.raft.lead_transferee, Some(2));
    mark_shutdown();
}

#[test]
fn test_full_recovery_reply_waits_for_admin_prefix_but_allows_applied_merge() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut region = initial_region(1, 1, 1);
    let mut witness = new_peer(2, 2);
    witness.set_is_witness(true);
    witness.set_role(metapb::PeerRole::DemotingVoter);
    region.mut_peers().push(witness);
    append_peer(&mut region, 3, 3);
    let (mut fsm, _ctx, _dir) = build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.r.state = Follower;
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer.pending_merge_state = Some(Default::default());
    let persisted = fsm.peer.raft_group.raft.raft_log.persisted;
    let applied = fsm.peer.get_store().applied_index();
    let mut probe = RecoveryTransfer {
        session_id: Uuid::new_v4(),
        epoch: fsm.peer.region().get_region_epoch().clone(),
        last_index: persisted,
        commit_index: applied + 1,
        persisted_index: 0,
        applied_index: 0,
    };
    let mut request = raft_proto::eraftpb::Message::default();
    request.set_msg_type(MessageType::MsgTransferLeader);
    request.set_from(2);
    request.set_to(fsm.peer.peer_id());
    request.set_log_term(fsm.peer.term());
    request.set_context(probe.encode(RECOVERY_TRANSFER_LEADER_REQUEST_CTX));
    fsm.peer.raft_group.raft.msgs.clear();
    fsm.peer.execute_recovery_transfer(&request);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());

    // Once the entire committed admin prefix has applied, pending merge is
    // allowed: the new Full leader performs the remaining data operation.
    probe.commit_index = applied;
    request.set_context(probe.encode(RECOVERY_TRANSFER_LEADER_REQUEST_CTX));
    fsm.peer.execute_recovery_transfer(&request);
    let response = fsm.peer.raft_group.raft.msgs.pop().unwrap();
    let ready =
        RecoveryTransfer::decode(response.get_context(), RECOVERY_TRANSFER_LEADER_REPLY_CTX)
            .unwrap();
    assert_eq!(ready.applied_index, applied);
    assert_eq!(ready.persisted_index, persisted);
    assert_eq!(ready.session_id, probe.session_id);

    // Unapplied configuration still fences transfer even with durable logs.
    fsm.peer.raft_group.raft.pending_conf_index = applied + 1;
    fsm.peer.execute_recovery_transfer(&request);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());
    mark_shutdown();
}
