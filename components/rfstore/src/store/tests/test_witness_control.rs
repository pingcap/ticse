// Copyright 2026 PingCAP, Inc.

use tikv_util::thread_group::{GroupProperties, mark_shutdown, set_properties};

use super::*;
use crate::store::{PeerFsm, peer_storage::encode_log_only_snap_data};

fn full_with_witness() -> (PeerFsm, RaftContext, tempfile::TempDir) {
    full_fixture(true)
}

fn full_fixture(witness: bool) -> (PeerFsm, RaftContext, tempfile::TempDir) {
    set_properties(Some(GroupProperties::default()));
    let (engines, directory) = crate::store::tests::new_test_engines();
    let mut region = initial_region(1, 1, 1);
    let mut second = tikv_util::store::new_peer(2, 2);
    second.set_is_witness(witness);
    region.mut_peers().push(second);
    region.mut_peers().push(tikv_util::store::new_peer(3, 3));
    let mut fsm = PeerFsm::create(
        1,
        &Config::default(),
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
    fsm.peer.raft_group.raft.leader_id = 1;
    fsm.peer.raft_group.raft.term = RAFT_INIT_LOG_TERM + 1;
    let witness = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
    witness.matched = 0;
    witness.recent_active = true;
    let context = crate::store::tests::new_test_raft_ctx(engines, None);
    (fsm, context, directory)
}

fn custom_request(mut builder: CustomBuilder) -> RaftCmdRequest {
    let mut request = RaftCmdRequest::default();
    request.set_custom_request(builder.build());
    request
}

#[test]
fn test_witness_control_marker_preserves_cmeks_and_excludes_user_writes() {
    let (mut fsm, mut context, _directory) = full_with_witness();
    fsm.peer.encryption_state =
        cloud_encryption::EncryptionState::Ready(cloud_encryption::EncryptionKey::new(
            vec![],
            vec![1; 32],
            cloud_encryption::KEY_TYPE_AES_256_CTR,
        ));
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(0);
    let mut request = custom_request(builder);
    let flags = fsm.peer.pre_propose(&mut context, &mut request).unwrap();
    assert!(flags.contains(ProposalContext::CONTROL));
    assert!(flags.contains(ProposalContext::ENCRYPTED));

    let mut change = kvengine::new_change_set(1, 1);
    change.mut_initial_flush();
    let mut builder = CustomBuilder::new();
    builder.set_change_set(&change);
    let mut request = custom_request(builder);
    let flags = fsm.peer.pre_propose(&mut context, &mut request).unwrap();
    assert!(flags.contains(ProposalContext::CONTROL | ProposalContext::PRE_PROCESS));
    assert!(!flags.contains(ProposalContext::ENCRYPTED));

    // TxnFileRef carries new transactional data despite needing PRE_PROCESS.
    let mut builder = CustomBuilder::new();
    builder.set_txn_file(&kvenginepb::TxnFileRef::default());
    let mut request = custom_request(builder);
    let flags = fsm.peer.pre_propose(&mut context, &mut request).unwrap();
    assert!(flags.contains(ProposalContext::PRE_PROCESS));
    assert!(!flags.contains(ProposalContext::CONTROL));
    let mut request = RaftCmdRequest::default();
    request.mut_requests().push(Default::default());
    request.mut_requests()[0].set_cmd_type(kvproto::raft_cmdpb::CmdType::Put);
    assert!(
        !fsm.peer
            .pre_propose(&mut context, &mut request)
            .unwrap()
            .contains(ProposalContext::CONTROL)
    );
    for restore in [false, true] {
        let mut change = kvengine::new_change_set(1, 1);
        if restore {
            change
                .mut_restore_shard()
                .mut_schema_meta()
                .set_restore_version(1);
        } else {
            change.mut_ingest_files();
        }
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&change);
        let flags = fsm
            .peer
            .pre_propose(&mut context, &mut custom_request(builder))
            .unwrap();
        assert!(!flags.contains(ProposalContext::CONTROL));
    }
    mark_shutdown();
}

#[test]
fn test_witness_checkpoint_can_use_old_term_baseline_without_current_term_noop() {
    let (mut fsm, context, _directory) = full_with_witness();
    assert!(fsm.peer.get_store().applied_index_term() < fsm.peer.term());
    let checkpoint = fsm.peer.get_store().snapshot_index();
    assert!(fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    let snapshot = fsm
        .peer
        .raft_group
        .raft
        .msgs
        .iter()
        .find(|message| message.get_msg_type() == MessageType::MsgSnapshot)
        .unwrap()
        .get_snapshot();
    assert_eq!(snapshot.get_metadata().get_index(), checkpoint);
    assert!(snapshot.get_metadata().get_term() < fsm.peer.term());
    let expected = encode_log_only_snap_data(
        fsm.peer.region(),
        &fsm.peer
            .get_store()
            .shard_meta
            .as_ref()
            .unwrap()
            .to_change_set(),
    );
    assert_eq!(snapshot.get_data(), expected.as_ref());
    assert!(!fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    mark_shutdown();
}

fn append_entry(fsm: &mut PeerFsm, index: u64, control: bool, committed: bool) {
    let mut entry = eraftpb::Entry::default();
    entry.set_index(index);
    entry.set_term(RAFT_INIT_LOG_TERM);
    entry.set_data(vec![0; 64].into());
    if control {
        entry.set_context(ProposalContext::CONTROL.to_vec().into());
    }
    fsm.peer.raft_group.raft.raft_log.append(&[entry]);
    if committed {
        fsm.peer.raft_group.raft.raft_log.committed = index;
        fsm.peer.raft_group.raft.raft_log.persisted = index;
        fsm.peer
            .mut_store()
            .set_applied_state(RaftApplyState::new(index, RAFT_INIT_LOG_TERM));
    }
}

#[test]
fn test_witness_checkpoint_requires_all_committed_business_in_durable_baseline() {
    let (mut fsm, context, _directory) = full_with_witness();
    for index in 6..=36 {
        append_entry(&mut fsm, index, false, true);
    }
    assert!(!fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    // An existing committed checkpoint can replace an arbitrarily longer old
    // committed backlog without allocating that backlog in W's drain window.
    fsm.peer
        .mut_store()
        .shard_meta
        .as_mut()
        .unwrap()
        .data_sequence = 36;
    append_entry(&mut fsm, 37, true, true);
    // Uncommitted user data remains after the snapshot and still needs normal
    // bounded admission; a checkpoint never invents its commit or data state.
    append_entry(&mut fsm, 38, false, false);
    assert!(fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    let snapshot = fsm
        .peer
        .raft_group
        .raft
        .msgs
        .iter()
        .find(|message| message.get_msg_type() == MessageType::MsgSnapshot)
        .unwrap()
        .get_snapshot();
    assert_eq!(snapshot.get_metadata().get_index(), 36);
    assert!(snapshot.get_metadata().get_index() < 38);
    mark_shutdown();
}

#[test]
fn test_witness_checkpoint_rejects_future_metadata_epoch_and_role_changes() {
    let (mut fsm, context, _directory) = full_with_witness();
    fsm.peer
        .mut_store()
        .shard_meta
        .as_mut()
        .unwrap()
        .data_sequence = 6;
    assert!(!fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    fsm.peer
        .mut_store()
        .shard_meta
        .as_mut()
        .unwrap()
        .data_sequence = 5;
    let mut epoch_changed = fsm.peer.region().clone();
    epoch_changed.mut_region_epoch().set_conf_ver(2);
    fsm.peer.mut_store().preprocessed_region = Some(epoch_changed);
    assert!(!fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    fsm.peer.mut_store().preprocessed_region = None;
    let mut learner = fsm.peer.region().clone();
    learner.mut_peers()[1].set_role(PeerRole::Learner);
    fsm.peer.mut_store().set_region(learner);
    assert!(!fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    fsm.peer.raft_group.raft.state = raft::StateRole::Follower;
    assert!(!fsm.peer.try_send_witness_checkpoint(&context.cfg, 2));
    mark_shutdown();
}

#[test]
fn test_witness_business_entry_limit_cannot_be_bypassed_by_internal_proposal_or_new_term() {
    let (mut fsm, mut context, _directory) = full_with_witness();
    // Keep an independent Full quorum so this exercises the entry-count gate
    // rather than the unrelated current W resource handshake.
    let committed = fsm.peer.raft_group.raft.raft_log.committed;
    let full = fsm.peer.raft_group.raft.mut_prs().get_mut(3).unwrap();
    full.matched = committed;
    full.recent_active = true;
    context.cfg.witness_uncommitted_entry_limit = 2;
    append_entry(&mut fsm, 6, false, false);
    append_entry(&mut fsm, 7, false, false);
    // Use the same internal direct proposer as merge's memory-lock path.
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::PessimisticLock);
    let error = fsm
        .peer
        .propose_normal(&mut context, custom_request(builder))
        .unwrap_err();
    assert!(matches!(error, Error::WitnessLogPressure));
    let error = kvproto::errorpb::Error::from(error);
    assert!(error.has_server_is_busy());
    assert_eq!(
        error.get_server_is_busy().get_reason(),
        "witness retained-log pressure"
    );
    assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), 7);
    fsm.peer.raft_group.raft.term += 1;
    let mut builder = CustomBuilder::new();
    builder.set_txn_file(&kvenginepb::TxnFileRef::default());
    assert!(matches!(
        fsm.peer
            .propose_normal(&mut context, custom_request(builder)),
        Err(Error::WitnessLogPressure)
    ));
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(0);
    assert!(
        fsm.peer
            .propose_normal(&mut context, custom_request(builder))
            .is_ok()
    );
    assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), 8);
    mark_shutdown();
}

#[test]
fn test_witness_pressure_defers_new_topology_but_preserves_protocol_completion() {
    let (mut fsm, context, _directory) = full_with_witness();
    // No independent Full quorum or current W space evidence is available.
    let mut request = RaftCmdRequest::default();
    for command in [
        AdminCmdType::Split,
        AdminCmdType::BatchSplit,
        AdminCmdType::PrepareMerge,
    ] {
        request.mut_admin_request().set_cmd_type(command);
        assert!(
            fsm.peer.witness_blocks_business(&context.cfg, &request),
            "{:?}",
            command
        );
    }
    for command in [
        AdminCmdType::CommitMerge,
        AdminCmdType::RollbackMerge,
        AdminCmdType::ChangePeerV2,
    ] {
        request.mut_admin_request().set_cmd_type(command);
        assert!(
            !fsm.peer.witness_blocks_business(&context.cfg, &request),
            "{:?}",
            command
        );
    }
    mark_shutdown();
}

#[test]
fn test_three_full_proposer_is_independent_of_witness_business_ceiling() {
    let (mut fsm, mut context, _directory) = full_fixture(false);
    context.cfg.witness_uncommitted_entry_limit = 1;
    append_entry(&mut fsm, 6, false, false);
    append_entry(&mut fsm, 7, false, false);
    // Reuse one small payload while exercising raft-rs's actual byte counter,
    // rather than allocating a maximum-size user request for this baseline.
    let mut accounted = eraftpb::Entry::default();
    accounted.set_data(vec![1; 256 * 1024].into());
    for _ in 0..1025 {
        assert!(
            fsm.peer
                .raft_group
                .raft
                .maybe_increase_uncommitted_size(std::slice::from_ref(&accounted))
        );
    }
    assert!(
        fsm.peer.raft_group.raft.uncommitted_size() as u64
            > super::super::witness_pressure::MAX_UNCOMMITTED_BUSINESS_BYTES
    );
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::PessimisticLock);
    assert!(
        fsm.peer
            .propose_normal(&mut context, custom_request(builder))
            .is_ok()
    );
    assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), 8);
    mark_shutdown();
}

#[test]
fn test_witness_wire_envelope_is_checked_before_peer_creation_or_restart() {
    set_properties(Some(GroupProperties::default()));
    let (engines, _directory) = crate::store::tests::new_test_engines();
    let original = load_last_peer_state(&engines.raft, 1).unwrap();
    let mut config = Config::default();
    config.raft_max_size_per_msg = tikv_util::config::ReadableSize::mb(512);
    config.raft_entry_max_size = tikv_util::config::ReadableSize::mb(512);
    // Generic 3F settings do not invalidate an unused W policy. Introducing W
    // requires its supported envelope before PeerStorage or a user shard mutates.
    config.validate_witness_pressure().unwrap();
    assert!(config.validate_witness_wire_limits().is_err());
    let region = original.get_region().clone();
    let full = PeerFsm::create(
        1,
        &config,
        engines.clone(),
        &region,
        tikv_util::worker::dummy_scheduler().0,
    )
    .unwrap();
    drop(full);
    let mut region = region;
    region
        .mut_peers()
        .push(tikv_util::store::new_witness_peer(2, 2));
    assert!(
        PeerFsm::create(
            1,
            &config,
            engines.clone(),
            &region,
            tikv_util::worker::dummy_scheduler().0
        )
        .is_err()
    );
    assert_eq!(load_last_peer_state(&engines.raft, 1).unwrap(), original);
    config.witness_max_inflight_msgs = 2;
    assert!(config.validate_witness_pressure().is_err());
    mark_shutdown();
}

#[test]
fn test_online_witness_envelope_never_enlarges_transport_and_no_witness_keeps_config() {
    let (mut fsm, mut context, _directory) = full_with_witness();
    context.cfg.raft_max_size_per_msg = tikv_util::config::ReadableSize::mb(512);
    context.cfg.raft_entry_max_size = tikv_util::config::ReadableSize::mb(512);
    fsm.peer.adjust_cfg_if_changed(&context);
    assert_eq!(
        fsm.peer.raft_group.raft.r.max_msg_size,
        super::super::witness_pressure::MAX_APPEND_DATA_BYTES
    );
    let mut builder = CustomBuilder::new();
    builder.set_type(CustomRaftLogType::PessimisticLock);
    let error = fsm
        .peer
        .propose_normal(&mut context, custom_request(builder))
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("requires message/entry"),
        "{}",
        error
    );
    let (mut full, mut context, _directory) = full_fixture(false);
    context.cfg.raft_max_size_per_msg = tikv_util::config::ReadableSize::mb(512);
    context.cfg.raft_entry_max_size = tikv_util::config::ReadableSize::mb(512);
    full.peer.adjust_cfg_if_changed(&context);
    assert_eq!(full.peer.raft_group.raft.r.max_msg_size, 512 * 1024 * 1024);
    mark_shutdown();
}
