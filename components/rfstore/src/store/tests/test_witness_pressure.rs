// Copyright 2026 PingCAP, Inc.

use kvproto::raft_serverpb::{WitnessLogPressure, WitnessLogPressureLevel};

use super::*;
use crate::store::witness_pressure::{WitnessPressure, WitnessResourceSample};

fn empty_witness_env() -> (PeerFsm, RaftContext, TempDir) {
    let (_initialized, context, directory) = build_witness_test_env(TestConfig::default());
    let fsm = PeerFsm::replicate(
        1,
        &context.cfg,
        context.global.engines.clone(),
        2,
        initial_region(2, 1, 4).take_region_epoch(),
        tikv_util::store::new_witness_peer(1, 4),
        context.global.read_scheduler.clone(),
    )
    .unwrap();
    (fsm, context, directory)
}

#[test]
fn test_uninitialized_witness_requests_an_empty_frontier_disk_sample() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut context, _directory) = empty_witness_env();
    let (scheduler, mut tasks) = tikv_util::worker::dummy_scheduler();
    context.global.read_scheduler = scheduler;
    assert!(fsm.peer.has_empty_uninitialized_witness_log());
    assert!(context.global.engines.raft.get_truncated_index(4).is_none());
    fsm.peer.schedule_witness_pressure_sample(&context);
    assert!(matches!(
        tasks.recv_timeout(TASK_RECV_TIMEOUT).unwrap(),
        Some(crate::store::worker::ReadTask::WitnessResources {
            peer_id: 4,
            checkpoint_index: 0,
            empty_uninitialized_peer: true,
            ..
        })
    ));
    assert!(
        !fsm.peer
            .witness_pressure
            .as_ref()
            .unwrap()
            .has_normal_resources(
                fsm.peer.get_store().witness_pressure_progress(),
                &context.cfg
            )
    );
    mark_shutdown();
}

#[test]
fn test_empty_peer_sample_revalidates_storage_generation_and_log_frontier() {
    enum Completion {
        Current,
        ReplacedStorage,
        PendingEntry,
        Removing,
    }
    for completion in [
        Completion::Current,
        Completion::ReplacedStorage,
        Completion::PendingEntry,
        Completion::Removing,
    ] {
        set_properties(Some(GroupProperties::default()));
        let (mut fsm, mut context, _directory) = empty_witness_env();
        let generation = fsm.peer.get_store().fetch_generation;
        let pressure = fsm
            .peer
            .witness_pressure
            .get_or_insert_with(Default::default);
        let (sample_id, received_bytes) = pressure.start_sample(Duration::ZERO).unwrap();
        let expected = matches!(completion, Completion::Current);
        match completion {
            Completion::Current => {}
            Completion::ReplacedStorage => fsm.peer.mut_store().fetch_generation = Uuid::new_v4(),
            Completion::PendingEntry => {
                let mut entry = Entry::default();
                entry.set_index(1);
                entry.set_term(1);
                fsm.peer.raft_group.raft.raft_log.append(&[entry]);
            }
            Completion::Removing => fsm.peer.pending_remove = true,
        }
        let sample = CasualMessage::WitnessResources {
            peer_id: 4,
            generation,
            empty_uninitialized_peer: true,
            sample_id,
            received_bytes,
            sample: crate::store::witness_pressure::WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage::default()),
                available: Some(16 << 30),
                used_percent: Some(1),
            },
        };
        handle_peer_msgs(&mut fsm, &mut context, vec![PeerMsg::CasualMessage(sample)]);
        assert_eq!(
            fsm.peer
                .witness_pressure
                .as_ref()
                .unwrap()
                .has_normal_resources(
                    fsm.peer.get_store().witness_pressure_progress(),
                    &context.cfg
                ),
            expected
        );
        mark_shutdown();
    }
}

#[test]
fn test_stale_configuration_probe_samples_local_disk_without_accepting_pressure_request() {
    set_properties(Some(GroupProperties::default()));
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    region.mut_peers().push(new_peer(2, 2));
    region.mut_peers().push(new_peer(3, 3));
    let (mut fsm, mut context, _directory) =
        build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.state = Follower;
    fsm.peer.raft_group.raft.leader_id = 4;
    fsm.peer.insert_peer_cache(new_peer(4, 4));
    let (scheduler, mut tasks) = tikv_util::worker::dummy_scheduler();
    context.global.read_scheduler = scheduler;
    let mut epoch = fsm.peer.region().get_region_epoch().clone();
    epoch.set_conf_ver(epoch.get_conf_ver() + 1);
    let mut request = RaftMessage::default();
    request.set_region_id(fsm.region_id());
    request.set_region_epoch(epoch.clone());
    request.set_from_peer(new_peer(4, 4));
    request.set_to_peer(fsm.peer.peer.clone());
    request
        .mut_message()
        .set_msg_type(MessageType::MsgHeartbeat);
    request.mut_message().set_from(4);
    request.mut_message().set_to(fsm.peer.peer_id());
    request.mut_message().set_term(fsm.peer.term());
    let mut full = crate::store::witness_pressure::WitnessPressure::default();
    request.set_witness_log_pressure(full.request(fsm.peer.term(), &epoch));

    // Wrong term/range, W and learner hints cannot trigger the local fallback.
    enum InvalidProbe {
        Term,
        Range,
        Witness,
        Learner,
    }
    for kind in [
        InvalidProbe::Term,
        InvalidProbe::Range,
        InvalidProbe::Witness,
        InvalidProbe::Learner,
    ] {
        let mut invalid = request.clone();
        match kind {
            InvalidProbe::Term => invalid.mut_message().set_term(fsm.peer.term() + 1),
            InvalidProbe::Range => invalid
                .mut_region_epoch()
                .set_version(epoch.get_version() + 1),
            InvalidProbe::Witness => invalid.mut_from_peer().set_is_witness(true),
            InvalidProbe::Learner => invalid.mut_from_peer().set_role(metapb::PeerRole::Learner),
        }
        assert!(!fsm.peer.on_witness_pressure(&context, &invalid));
        assert!(tasks.recv_timeout(Duration::ZERO).is_err());
    }

    assert!(!fsm.peer.on_witness_pressure(&context, &request));
    assert!(matches!(
        tasks.recv_timeout(TASK_RECV_TIMEOUT).unwrap(),
        Some(crate::store::worker::ReadTask::WitnessResources { peer_id: 1, .. })
    ));
    let state = fsm.peer.witness_pressure.as_ref().unwrap();
    assert!(!state.has_normal_resources(
        fsm.peer.get_store().witness_pressure_progress(),
        &context.cfg
    ));
    assert!(
        state
            .response(
                fsm.peer.term(),
                &epoch,
                5,
                fsm.peer.get_store().witness_pressure_progress(),
                &context.cfg
            )
            .is_none()
    );
    assert!(!fsm.peer.on_witness_pressure(&context, &request));
    assert!(
        tasks.recv_timeout(Duration::ZERO).is_err(),
        "sampling must remain rate limited"
    );
    mark_shutdown();
}

fn pressure_full_env() -> (PeerFsm, RaftContext, TempDir) {
    let mut region = initial_region(1, 1, 1);
    region
        .mut_peers()
        .push(tikv_util::store::new_witness_peer(2, 2));
    region.mut_peers().push(new_peer(3, 3));
    let (mut fsm, context, directory) = build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();
    let committed = fsm.peer.raft_group.raft.raft_log.committed;
    let other_full = fsm.peer.raft_group.raft.mut_prs().get_mut(3).unwrap();
    other_full.matched = committed;
    other_full.recent_active = true;
    (fsm, context, directory)
}

fn request_pressure(fsm: &mut PeerFsm, context: &mut RaftContext) -> WitnessLogPressure {
    let mut message = raft::eraftpb::Message::default();
    message.set_to(2);
    message.set_from(fsm.peer.peer_id());
    message.set_term(fsm.peer.term());
    message.set_msg_type(MessageType::MsgHeartbeat);
    fsm.peer
        .build_raft_messages(context, vec![message])
        .pop()
        .unwrap()
        .take_witness_log_pressure()
}

fn pressure_response(fsm: &PeerFsm, pressure: WitnessLogPressure) -> RaftMessage {
    let mut response = RaftMessage::default();
    response.set_region_id(fsm.region_id());
    response.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    response.set_from_peer(fsm.peer.region().get_peers()[1].clone());
    response.set_to_peer(fsm.peer.peer.clone());
    response
        .mut_message()
        .set_msg_type(MessageType::MsgHeartbeatResponse);
    response.mut_message().set_term(fsm.peer.term());
    response.mut_message().set_from(2);
    response.mut_message().set_to(fsm.peer.peer_id());
    response.set_witness_log_pressure(pressure);
    response
}

fn full_heartbeat_response(fsm: &PeerFsm) -> RaftMessage {
    let mut response = RaftMessage::default();
    response.set_region_id(fsm.region_id());
    response.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    response.set_from_peer(fsm.peer.region().get_peers()[2].clone());
    response.set_to_peer(fsm.peer.peer.clone());
    response
        .mut_message()
        .set_msg_type(MessageType::MsgHeartbeatResponse);
    response.mut_message().set_term(fsm.peer.term());
    response.mut_message().set_from(3);
    response.mut_message().set_to(fsm.peer.peer_id());
    response
}

#[test]
fn test_witness_pressure_validates_identity_and_blocks_business_but_not_control() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut context, _directory) = pressure_full_env();
    let mut write = new_valid_read_request(&fsm, CmdType::Put);
    write.mut_header().set_region_id(fsm.region_id());
    let full_response = full_heartbeat_response(&fsm);
    assert!(!fsm.peer.on_witness_pressure(&context, &full_response));
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));
    let mut critical = request_pressure(&mut fsm, &mut context);
    critical.set_response(true);
    critical.set_level(WitnessLogPressureLevel::PressureCritical);
    critical.set_retained_log_bytes(context.cfg.witness_log_retention_hard_limit.0);
    critical.set_raft_disk_space_known(true);
    critical.set_raft_disk_available_bytes(context.cfg.witness_control_reserve.0 * 4);
    critical.set_persisted_index(5);
    critical.set_truncated_index(5);
    let response = pressure_response(&fsm, critical.clone());
    let mut forged = response.clone();
    forged.mut_from_peer().set_is_witness(false);
    assert!(!fsm.peer.on_witness_pressure(&context, &forged));
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));

    assert!(fsm.peer.on_witness_pressure(&context, &response));
    // With F3 caught up the two data voters can still form a quorum.
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .matched = 0;
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    let (sender, receiver) = std::sync::mpsc::channel();
    let callback = Callback::write(Box::new(move |response| {
        sender.send(response).unwrap();
    }));
    let before = fsm.peer.raft_group.raft.raft_log.last_index();
    PeerMsgHandler::new(&mut fsm, &mut context).propose_raft_command(
        write.clone(),
        TraceContext::default(),
        callback,
        None,
    );
    let response = receiver.recv_timeout(TASK_RECV_TIMEOUT).unwrap();
    assert!(
        response
            .response
            .get_header()
            .get_error()
            .has_server_is_busy()
    );
    assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), before);
    let mut control = write.clone();
    control.clear_requests();
    let mut builder = CustomBuilder::new();
    builder.set_switch_mem_table(0);
    control.set_custom_request(builder.build());
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &control));
    PeerMsgHandler::new(&mut fsm, &mut context).propose_raft_command(
        control,
        TraceContext::default(),
        Callback::None,
        None,
    );
    assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), before + 1);

    // The same nonce cannot release pressure, even with a fabricated low size.
    critical.set_level(WitnessLogPressureLevel::PressureNormal);
    critical.set_retained_log_bytes(0);
    let stale_clear = pressure_response(&fsm, critical);
    assert!(!fsm.peer.on_witness_pressure(&context, &stale_clear));
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    mark_shutdown();
}

#[test]
fn test_witness_pressure_limits_w_append_window_and_uncommitted_business_bytes() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut context, _directory) = pressure_full_env();
    context.cfg.witness_uncommitted_size_limit = tikv_util::config::ReadableSize::kb(8);
    fsm.peer.adjust_witness_inflight(&context.cfg);
    let mut witness = fsm.peer.raft_group.raft.prs().get(2).unwrap().ins.clone();
    witness.add(6);
    assert!(witness.full());
    let mut full = fsm.peer.raft_group.raft.prs().get(3).unwrap().ins.clone();
    full.add(6);
    assert!(!full.full());
    let mut pending = Entry::default();
    pending.set_data(vec![0; context.cfg.witness_uncommitted_size_limit.0 as usize].into());
    pending.set_index(fsm.peer.raft_group.raft.raft_log.last_index() + 1);
    pending.set_term(fsm.peer.term());
    fsm.peer.raft_group.raft.raft_log.append(&[pending]);
    let write = new_valid_read_request(&fsm, CmdType::Put);
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    let read = new_valid_read_request(&fsm, CmdType::Get);
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &read));
    mark_shutdown();
}

#[test]
fn test_witness_pressure_startup_requires_full_quorum_or_fresh_w_space() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut context, _directory) = pressure_full_env();
    let write = new_valid_read_request(&fsm, CmdType::Put);
    // raft-rs starts a leader's Progress as recently active. That assumption
    // must not authorize business before a real current-term Full response.
    assert!(!fsm.peer.full_voter_quorum_available(&context.cfg));
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    let full_response = full_heartbeat_response(&fsm);
    assert!(!fsm.peer.on_witness_pressure(&context, &full_response));
    assert!(fsm.peer.full_voter_quorum_available(&context.cfg));
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));
    // Lose the Full-response lease by moving to a new term; W evidence below
    // must independently establish the only remaining writable quorum.
    fsm.peer.raft_group.raft.term += 1;
    let term = fsm.peer.term();
    let committed = fsm.peer.raft_group.raft.raft_log.committed;
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(committed, term));
    let mut normal = request_pressure(&mut fsm, &mut context);
    normal.set_response(true);
    normal.set_level(WitnessLogPressureLevel::PressureNormal);
    normal.set_raft_disk_space_known(true);
    normal.set_raft_disk_available_bytes(context.cfg.witness_control_reserve.0 * 4);
    normal.set_persisted_index(5);
    normal.set_truncated_index(5);
    let response = pressure_response(&fsm, normal);
    assert!(!fsm.peer.on_witness_pressure(&context, &response));
    // The same probe can be acknowledged by both Append and Heartbeat. Its
    // second reply must not downgrade the accepted resource evidence.
    assert!(!fsm.peer.on_witness_pressure(&context, &response));
    assert!(
        !fsm.peer
            .witness_pressure
            .as_ref()
            .unwrap()
            .blocks_business()
    );
    let committed = fsm.peer.raft_group.raft.raft_log.committed;
    let witness = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
    witness.matched = committed;
    // The accepted current-session pressure response itself proves W activity;
    // raft-rs may have just reset its independent recent_active bit.
    witness.recent_active = false;
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));
    fsm.peer.raft_group.raft.term += 1;
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    let read = new_valid_read_request(&fsm, CmdType::Get);
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &read));
    // Two healthy Full voters remain independent of a W's lost old session.
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .recent_active = true;
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    // Even an independent Full quorum first commits/applies this term's no-op,
    // preventing another budget from being borrowed over an inherited prefix.
    let mut noop = Entry::default();
    noop.set_index(committed + 1);
    noop.set_term(fsm.peer.term());
    fsm.peer.raft_group.raft.raft_log.append(&[noop]);
    fsm.peer.raft_group.raft.raft_log.committed = committed + 1;
    fsm.peer.raft_group.raft.raft_log.persisted = committed + 1;
    let term = fsm.peer.term();
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(committed + 1, term));
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .matched = committed + 1;
    let full_response = full_heartbeat_response(&fsm);
    assert!(!fsm.peer.on_witness_pressure(&context, &full_response));
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .matched = committed.saturating_sub(1);
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .become_snapshot(committed);
    assert!(!fsm.peer.full_voter_quorum_available(&context.cfg));
    mark_shutdown();
}

#[test]
fn test_witness_pressure_keeps_real_full_response_across_raft_activity_reset() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, context, _directory) = pressure_full_env();
    let write = new_valid_read_request(&fsm, CmdType::Put);
    let response = full_heartbeat_response(&fsm);
    assert!(!fsm.peer.on_witness_pressure(&context, &response));
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .recent_active = false;
    assert!(fsm.peer.full_voter_quorum_available(&context.cfg));
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));

    // A new term invalidates the independent response lease just like it
    // invalidates pressure-session evidence.
    fsm.peer.raft_group.raft.term += 1;
    assert!(!fsm.peer.full_voter_quorum_available(&context.cfg));
    mark_shutdown();
}

#[test]
fn test_witness_pressure_startup_checks_both_joint_voter_majorities() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut region = initial_region(1, 1, 1);
    let mut witness = tikv_util::store::new_witness_peer(2, 2);
    witness.set_role(metapb::PeerRole::DemotingVoter);
    let mut incoming = new_peer(3, 3);
    incoming.set_role(metapb::PeerRole::IncomingVoter);
    region.mut_peers().push(witness);
    region.mut_peers().push(incoming);
    let (mut fsm, mut context, _directory) =
        build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();
    let committed = fsm.peer.raft_group.raft.raft_log.committed;
    let full = fsm.peer.raft_group.raft.mut_prs().get_mut(3).unwrap();
    full.matched = committed;
    full.recent_active = true;
    assert!(fsm.peer.in_joint_state());
    assert!(
        !fsm.peer.full_voter_quorum_available(&context.cfg),
        "outgoing majority still needs W"
    );
    let write = new_valid_read_request(&fsm, CmdType::Put);
    assert!(fsm.peer.witness_blocks_business(&context.cfg, &write));
    let mut normal = request_pressure(&mut fsm, &mut context);
    normal.set_response(true);
    normal.set_level(WitnessLogPressureLevel::PressureNormal);
    normal.set_raft_disk_space_known(true);
    normal.set_raft_disk_available_bytes(context.cfg.witness_control_reserve.0 * 4);
    let response = pressure_response(&fsm, normal);
    fsm.peer.on_witness_pressure(&context, &response);
    let full_response = full_heartbeat_response(&fsm);
    assert!(!fsm.peer.on_witness_pressure(&context, &full_response));
    let witness = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
    witness.recent_active = true;
    witness.matched = committed;
    assert!(!fsm.peer.witness_blocks_business(&context.cfg, &write));
    mark_shutdown();
}

#[test]
fn test_checkpoint_gc_triggers_on_retained_bytes_with_free_disk() {
    set_properties(Some(GroupProperties::default()));
    let cfg = Config::default();
    let mut pressure = WitnessPressure::default();
    let (sample_id, received) = pressure.start_sample(std::time::Duration::ZERO).unwrap();

    // The disk is almost empty and only one percent used, so the two original
    // triggers stay false; the retained suffix itself must authorize reclaiming
    // the checkpointed prefix, otherwise the witness grows without a bound.
    let sample = |bytes_after_checkpoint| WitnessResourceSample {
        usage: Some(rfengine::RetainedLogUsage {
            bytes_after_checkpoint,
            ..Default::default()
        }),
        available: Some(16 << 30),
        used_percent: Some(1),
    };
    pressure.complete_sample(
        sample_id,
        received,
        sample(cfg.witness_log_retention_soft_limit.0 / 2),
    );
    assert!(!pressure.should_gc_checkpointed_prefix(&cfg));

    let (sample_id, received) = pressure.start_sample(std::time::Duration::ZERO).unwrap();
    pressure.complete_sample(
        sample_id,
        received,
        sample(cfg.witness_log_retention_soft_limit.0),
    );
    assert!(pressure.should_gc_checkpointed_prefix(&cfg));
}
