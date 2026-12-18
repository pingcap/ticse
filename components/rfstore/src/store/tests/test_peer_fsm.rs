// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::VecDeque, time::Duration};

use kvengine::table::{
    columnar::{Schema, SchemaBuf, SchemaFile},
    file::InMemFile,
};
use kvenginepb::TxnFileRef;
use kvproto::{
    errorpb, metapb,
    pdpb::CheckPolicy,
    raft_cmdpb::{
        AdminCmdType, AdminRequest, CmdType, CommitMergeRequest, PrepareMergeRequest,
        RaftCmdRequest, Request,
    },
    raft_serverpb::{PeerState, RaftMessage, RegionLocalState},
};
use protobuf::Message;
use raft::StateRole::{Follower, Leader};
use raft_proto::eraftpb::{Entry, EntryType, MessageType};
use raftstore::{coprocessor::ObserveHandle, store::fsm::ChangeObserver};
use tikv_util::{
    thread_group::{mark_shutdown, set_properties, GroupProperties},
    worker::Worker,
};

use super::*;
use crate::{
    store::{initial_region, *},
    Error, RaftRouter,
};

const TASK_RECV_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Default)]
struct TestConfig {
    pd_scheduler: Option<tikv_util::worker::Scheduler<PdTask>>,
}

/// Sets up a minimal test environment with a Peer FSM and associated Raft
/// context.
fn build_test_env(cfg: TestConfig) -> (PeerFsm, RaftContext, TempDir) {
    let (engines, tmp_dir) = new_test_engines();
    let mut region = initial_region(1, 1, 1);
    append_peer(&mut region, 2, 2);
    append_peer(&mut region, 3, 3);

    // Build the peer FSM
    let fsm = new_test_peer_fsm(engines.clone(), &region).expect("Failed to create test PeerFsm");
    let raft_ctx = new_test_raft_ctx(engines, cfg.pd_scheduler);
    (fsm, raft_ctx, tmp_dir)
}

fn set_region_epoch(region: &mut metapb::Region, version: u64, conf_ver: u64) {
    let mut epoch = metapb::RegionEpoch::new();
    epoch.set_version(version);
    epoch.set_conf_ver(conf_ver);
    region.set_region_epoch(epoch);
}

fn append_peer(region: &mut metapb::Region, store_id: u64, peer_id: u64) {
    region.mut_peers().push(new_peer(store_id, peer_id));
}

fn handle_peer_msgs(fsm: &mut PeerFsm, raft_ctx: &mut RaftContext, msgs: Vec<PeerMsg>) {
    let mut msgs = msgs.into_iter().map(Box::new).collect::<Vec<_>>();
    let mut handler = PeerMsgHandler::new(fsm, raft_ctx);
    handler.handle_msgs(&mut msgs);
}

#[test]
fn test_peer_fsm_create() {
    // Test that creating a PeerFsm with an empty region would fail.
    let empty_region = metapb::Region::default();
    let (engines, _tmp_dir) = new_test_engines();
    let read_scheduler = Worker::new("test-read-worker").start(
        "test-read-worker",
        crate::store::worker::ReadRunner::new(
            engines.raft.clone(),
            RaftRouter::new(
                tikv_util::mpsc::unbounded().0,
                tikv_util::mpsc::unbounded().0,
            ),
        ),
    );

    assert!(
        PeerFsm::create(
            1,
            &Config::default(),
            engines,
            &empty_region,
            read_scheduler
        )
        .is_err()
    );
}

#[test]
fn test_validate_raft_msg() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    let my_store_id = fsm.peer.peer.get_store_id();
    let my_peer_id = fsm.peer.peer.get_id();

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    let mut raft_msg = RaftMessage::default();
    raft_msg.set_to_peer(new_peer(my_store_id + 1, my_peer_id + 1));
    assert!(
        !handler.validate_raft_msg(&raft_msg),
        "msg with incorrect store_id should be invalid"
    );

    raft_msg.set_to_peer(new_peer(my_store_id, my_peer_id));
    assert!(
        !handler.validate_raft_msg(&raft_msg),
        "msg without epoch should be invalid"
    );
    assert_eq!(
        handler
            .ctx
            .raft_metrics
            .message_dropped
            .mismatch_region_epoch
            .get(),
        1
    );

    raft_msg.set_region_epoch(metapb::RegionEpoch::default());
    assert!(handler.validate_raft_msg(&raft_msg));

    let mut msg = raft::eraftpb::Message::default();
    msg.set_term(5);
    raft_msg.set_message(msg);
    assert!(MsgDebug(&raft_msg).to_string().contains("term: 5"));
}

#[test]
fn test_check_msg() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    let mut raft_msg = RaftMessage::default();
    raft_msg.mut_region_epoch().set_version(INIT_EPOCH_VER);
    raft_msg
        .mut_region_epoch()
        .set_conf_ver(INIT_EPOCH_CONF_VER);
    raft_msg.set_from_peer(new_peer(2, 2));

    // Missing to_peer
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    assert!(handler.check_msg(&raft_msg));
    assert_eq!(handler.ctx.raft_metrics.message_dropped.stale_msg.get(), 1);

    raft_msg.set_to_peer(new_peer(1, 1));
    assert!(!handler.check_msg(&raft_msg));
}

#[test]
fn test_pre_propose_raft_command() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    let my_store_id = fsm.peer.peer.get_store_id();
    let my_peer_id = fsm.peer.peer.get_id();

    let mut base_req = RaftCmdRequest::default();
    base_req.mut_header().mut_peer().set_id(my_peer_id);
    base_req.mut_header().mut_peer().set_store_id(my_store_id);

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 1: Store ID mismatch
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut req = base_req.clone();
        req.mut_header().mut_peer().set_store_id(99999);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        assert!(matches!(
            handler.pre_propose_raft_command(&req).unwrap_err(),
            Error::StoreNotMatch {
                to_store_id: 99999,
                my_store_id: 1,
            }
        ));
        // Validate metrics
        assert_eq!(
            handler
                .ctx
                .raft_metrics
                .invalid_proposal
                .mismatch_store_id
                .get(),
            1
        );
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 2: Not leader
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut req = base_req.clone();
        let mut r = Request::default();
        r.set_cmd_type(CmdType::Get);
        req.mut_requests().push(r);
        fsm.peer.raft_group.raft.r.state = Follower;

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err = handler.pre_propose_raft_command(&req).unwrap_err();
        assert!(matches!(err, Error::NotLeader(_, _)));
        // Validate metrics
        assert_eq!(
            handler.ctx.raft_metrics.invalid_proposal.not_leader.get(),
            1
        );

        // Make the peer a leader for the tests below
        fsm.peer.raft_group.raft.r.state = Leader;
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 3: Peer ID mismatch
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut req = base_req.clone();
        req.mut_header().mut_peer().set_id(99999); // mismatch peer_id
        let local_peer_id = fsm.peer.peer_id();

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err = handler.pre_propose_raft_command(&req).unwrap_err();
        let Error::MismatchPeerId {
            request_peer_id,
            store_peer_id,
        } = err
        else {
            panic!("unexpected error: {:?}", err);
        };
        assert_eq!(request_peer_id, 99999);
        assert_eq!(store_peer_id, local_peer_id);
        let region_err: errorpb::Error = Error::MismatchPeerId {
            request_peer_id,
            store_peer_id,
        }
        .into();
        assert!(region_err.has_mismatch_peer_id());
        assert_eq!(
            region_err.get_mismatch_peer_id().get_request_peer_id(),
            99999
        );
        assert_eq!(
            region_err.get_mismatch_peer_id().get_store_peer_id(),
            local_peer_id
        );
        // Validate metric
        assert_eq!(
            handler
                .ctx
                .raft_metrics
                .invalid_proposal
                .mismatch_peer_id
                .get(),
            1
        );
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 4: Region not initialized
    // ─────────────────────────────────────────────────────────────────────────────
    {
        // Remove shard_meta => region is considered not initialized
        let shard_meta = fsm.peer.mut_store().shard_meta.take();

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err = handler.pre_propose_raft_command(&base_req).unwrap_err();
        assert!(
            matches!(err, Error::RegionNotInitialized(1)),
            "Expected RegionNotInitialized(1)"
        );
        // Validate metric
        assert_eq!(
            handler
                .ctx
                .raft_metrics
                .invalid_proposal
                .region_not_initialized
                .get(),
            1
        );

        // Restore shard_meta for the next scenario
        fsm.peer.mut_store().shard_meta = shard_meta;
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 5: Snapshot applying => "peer is applying snapshot"
    // ─────────────────────────────────────────────────────────────────────────────
    {
        fsm.peer.mut_store().snap_state = SnapState::Applying;
        assert!(fsm.peer.mut_store().is_applying_snapshot());

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err_str = handler
            .pre_propose_raft_command(&base_req)
            .unwrap_err()
            .to_string();
        assert!(
            err_str.contains("peer is applying snapshot"),
            "unexpected error: {:?}",
            err_str
        );

        // Switch back to snap_state=Relax for next scenario
        fsm.peer.mut_store().snap_state = SnapState::Relax;
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 6: Stale command => term mismatch
    // ─────────────────────────────────────────────────────────────────────────────
    {
        // The request header says term=1, but peer's actual term=3 => stale
        fsm.peer.raft_group.raft.term = 3;
        let mut req = base_req.clone();
        req.mut_header().set_term(1);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err = handler.pre_propose_raft_command(&req).unwrap_err();
        assert!(matches!(err, Error::StaleCommand), "Expected StaleCommand");
        assert_eq!(
            handler
                .ctx
                .raft_metrics
                .invalid_proposal
                .stale_command
                .get(),
            1
        );
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO 7: Missing epoch => "missing epoch!"
    // ─────────────────────────────────────────────────────────────────────────────
    {
        // Now request has term=5, but missing epoch => "missing epoch!"
        fsm.peer.raft_group.raft.term = 5;
        let mut req = base_req.clone();
        req.mut_header().set_term(5);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err_str = handler
            .pre_propose_raft_command(&req)
            .unwrap_err()
            .to_string();
        assert!(
            err_str.contains("missing epoch!"),
            "unexpected error: {:?}",
            err_str
        );
    }
}

#[test]
fn test_propose_raft_command() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    // Test that a Raft command proposal will fail if the peer is pending removal.
    fsm.peer.pending_remove = true;
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    let cb = Callback::write(Box::new(|resp| {
        assert!(
            resp.response
                .get_header()
                .get_error()
                .has_region_not_found()
        );
    }));
    handler.propose_raft_command(RaftCmdRequest::default(), TraceContext::default(), cb, None);
}

#[test]
fn test_encryption_pause_drops_append_without_appending() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    fsm.peer.raft_group.raft.state = Leader;
    let paused_index = fsm.peer.get_store().applied_index() + 1;
    let apply_result = MsgApplyResult {
        peer_id: fsm.peer.peer_id(),
        results: VecDeque::default(),
        apply_state: fsm.peer.get_store().apply_state(),
        metrics: ApplyMetrics::default(),
        bucket_stat: None,
        encryption_paused_index: Some(paused_index),
    };
    fsm.peer.post_apply(&mut raft_ctx, &apply_result);

    assert_eq!(fsm.peer.get_role(), Leader);
    assert_eq!(fsm.peer.encryption_paused_index, Some(paused_index));

    let last_index = fsm.peer.get_store().last_index();
    let last_term = fsm.peer.get_store().last_term();
    let commit_index = fsm.peer.get_store().commit_index();
    fsm.peer.raft_group.raft.msgs.clear();

    let mut entry = Entry::default();
    entry.set_index(last_index + 1);
    entry.set_term(fsm.peer.term());

    let mut append = raft_proto::eraftpb::Message::default();
    append.set_msg_type(MessageType::MsgAppend);
    append.set_from(2);
    append.set_to(fsm.peer.peer_id());
    append.set_term(fsm.peer.term());
    append.set_index(last_index);
    append.set_log_term(last_term);
    append.set_commit(commit_index);
    append.mut_entries().push(entry);

    let mut empty_append = append.clone();
    empty_append.clear_entries();

    fsm.peer.step(&mut raft_ctx, append).unwrap();

    assert_eq!(fsm.peer.get_store().last_index(), last_index);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());

    fsm.peer.step(&mut raft_ctx, empty_append).unwrap();

    assert_eq!(fsm.peer.get_store().last_index(), last_index);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());
    assert_eq!(
        raft_ctx
            .raft_metrics
            .message_dropped
            .encryption_apply_paused
            .get(),
        2
    );

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::leader(Leader, true)]
#[case::follower(Follower, false)]
fn test_encryption_paused_peer_tick_enqueues_maintenance(
    #[case] role: raft::StateRole,
    #[case] expect_switch_mem_table_check: bool,
) {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    raft_ctx.cfg.switch_mem_table_check_tick_interval =
        tikv_util::config::ReadableDuration::secs(1);
    fsm.peer.raft_group.raft.state = role;
    let paused_index = fsm.peer.get_store().applied_index() + 1;
    fsm.peer
        .record_encryption_pause_from_apply_result(Some(paused_index));
    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![PeerMsg::Start, PeerMsg::Tick]);

    let region_id = fsm.peer.region_id;
    assert!(
        raft_ctx
            .apply_msgs
            .msgs
            .iter()
<<<<<<< HEAD
            .any(|msg| matches!(msg, ApplyMsg::Maintenance { region_id: id } if *id == region_id))
    );
=======
            .enumerate()
            .map(|(offset, context)| {
                let mut entry = Entry::default();
                entry.set_index(first_index + offset as u64);
                entry.set_term(fsm.peer.term() + 1);
                entry.set_context(context.clone().into());
                // Mix the same lock payload with and without permission. The
                // encrypted case still exercises an opaque payload.
                let data = if context == &[allow | ProposalContext::ENCRYPTED.bits()] {
                    b"opaque-uncommitted-payload".to_vec()
                } else {
                    lock_payload.clone()
                };
                entry.set_data(data.into());
                entry
            })
            .collect();
        let mut ready = follower_append_ready(&mut fsm, entries);
        assert_eq!(ready.entries().len(), contexts.len());
        let preprocessed = fsm.peer.last_applying_idx;
        fsm.peer
            .mut_store()
            .handle_raft_ready(&mut raft_ctx, &mut ready, preprocessed);
        assert_eq!(
            raft_ctx.persist.is_barrier(),
            expected_barrier,
            "contexts={contexts:?}, initial_barrier={initial_barrier}"
        );
        assert_eq!(fsm.peer.get_store().commit_index(), first_index - 1);
        assert_eq!(
            fsm.peer.get_store().last_index(),
            first_index + contexts.len() as u64 - 1
        );
        mark_shutdown();
    }
}

#[test]
fn test_raft_io_reorder_off_keeps_unmarked_follower_append_behavior() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    assert!(!raft_ctx.cfg.io_worker_keyspace_fairness);
    let mut entry = Entry::default();
    entry.set_index(fsm.peer.get_store().last_index() + 1);
    entry.set_term(fsm.peer.term() + 1);
    let mut ready = follower_append_ready(&mut fsm, vec![entry]);
    let preprocessed = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut raft_ctx, &mut ready, preprocessed);
    assert!(raft_ctx.persist.is_barrier());
    assert!(!raft_ctx.persist.is_empty());
    mark_shutdown();
}

#[test]
fn test_maintenance_commit_keeps_barrier_when_recovery_dependency_exists() {
    // The failpoint test drives a real follower append and later commit. Test
    // the barrier decision directly here, without unrelated IO queue work.
    for has_dependent in [false, true] {
        set_properties(Some(GroupProperties::default()));
        let (mut fsm, mut ctx, _dir) = build_test_env(TestConfig::default());
        ctx.cfg.io_worker_keyspace_fairness = true;
        ctx.cfg.enable_kv_engine_meta_diff = false;
        let meta = fsm.peer.get_store().shard_meta.as_ref().unwrap();
        let mut cs = kvengine::new_change_set(meta.id, meta.ver);
        cs.mut_flush().version = meta.base_version + meta.data_sequence + 1;
        cs.mut_flush().mut_l0_create().id = 60;

        let req = engine_meta_request(&fsm, &cs);
        let entry = Entry {
            index: fsm.peer.get_store().last_index() + 1,
            term: fsm.peer.term(),
            context: (ProposalContext::PRE_PROCESS | ProposalContext::MAINTENANCE_CANDIDATE)
                .to_vec()
                .into(),
            data: req.write_to_bytes().unwrap().into(),
            ..Default::default()
        };
        if has_dependent {
            ctx.global
                .engines
                .raft
                .add_dependent(rfengine::SplitDependency::new(meta.id, 100, meta.ver));
        }

        let mut preprocess_ctx = PreprocessContext::from_raft_context(&mut ctx);
        let mut peer = PreprocessRef::from_peer(&mut fsm.peer);
        assert!(matches!(
            peer.preprocess_committed_entry(&mut preprocess_ctx, &entry),
            PreprocessResult::Ok
        ));
        assert_eq!(ctx.persist.is_barrier(), has_dependent);
        mark_shutdown();
    }
}

#[test]
fn test_raft_io_reorder_committed_only_ready_and_duplicate_keep_barrier() {
    ::test_util::init_log_for_test();
    for fairness in [false, true] {
        set_properties(Some(GroupProperties::default()));
        let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
        raft_ctx.cfg.io_worker_keyspace_fairness = fairness;
        let mut entry = Entry::default();
        entry.set_index(fsm.peer.get_store().last_index() + 1);
        entry.set_term(fsm.peer.term() + 1);
        entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
        entry.set_data(
            build_engine_meta_change_request(&fsm, "raft-io-reorder-test")
                .write_to_bytes()
                .unwrap()
                .into(),
        );

        // Persist the uncommitted entry before any metadata preprocessing occurs.
        let mut ready = follower_append_ready(&mut fsm, vec![entry.clone()]);
        let ready_number = ready.number();
        let preprocessed = fsm.peer.last_applying_idx;
        fsm.peer
            .mut_store()
            .handle_raft_ready(&mut raft_ctx, &mut ready, preprocessed);
        let raft = raft_ctx.global.engines.raft.clone();
        let mut appended = std::mem::take(&mut raft_ctx.persist);
        raft.write(std::mem::take(appended.unclassified_writes()))
            .unwrap();
        fsm.peer.raft_group.advance_append_async(ready);
        fsm.peer.raft_group.on_persist_ready(ready_number);
        raft_ctx.persist = PersistBatch::new();

        // A heartbeat commits the old entry without appending it again.
        let mut heartbeat = raft_proto::eraftpb::Message::default();
        heartbeat.set_msg_type(MessageType::MsgHeartbeat);
        heartbeat.set_from(2);
        heartbeat.set_to(fsm.peer.peer_id());
        heartbeat.set_term(entry.term);
        heartbeat.set_commit(entry.index);
        fsm.peer.raft_group.step(heartbeat).unwrap();
        let mut ready = fsm.peer.raft_group.ready();
        assert!(ready.entries().is_empty());
        assert_eq!(ready.committed_entries(), &[entry.clone()]);
        fsm.peer
            .handle_raft_committed_entries(&mut raft_ctx, ready.take_committed_entries(), None);
        assert!(raft_ctx.persist.is_barrier());
        assert!(!raft_ctx.persist.is_empty());

        // Even a duplicate keeps a prior ordering veto; it must not opt in by
        // returning early before the committed-entry permission check.
        raft_ctx.persist = PersistBatch::new();
        let mut preprocess_ctx = PreprocessContext::from_raft_context(&mut raft_ctx);
        let mut preprocess_ref = PreprocessRef::from_peer(&mut fsm.peer);
        assert!(matches!(
            preprocess_ref.preprocess_committed_entry(&mut preprocess_ctx, &entry),
            PreprocessResult::Rejected {
                reason: RejectedReason::Duplicated,
                ..
            }
        ));
        assert_eq!(raft_ctx.persist.is_barrier(), fairness);
        mark_shutdown();
    }
}

#[test]
fn test_raft_io_reorder_snapshot_without_parent_is_barrier() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    raft_ctx.cfg.io_worker_keyspace_fairness = true;
>>>>>>> e2706e9e5a (rfstore: preserve Ready handoff order and split dependency generations (#7289))
    assert_eq!(
        raft_ctx.apply_msgs.msgs.iter().any(
            |msg| matches!(msg, ApplyMsg::CheckSwitchMemTable { region_id: id } if *id == region_id)
        ),
        expect_switch_mem_table_check
    );
}

// Waits for the PD task to be processed.
fn wait_for_task_completion(pd_scheduler: &tikv_util::worker::Scheduler<PdTask>) {
    test_util::eventually(
        Duration::from_millis(100),
        Duration::from_millis(1000),
        || !pd_scheduler.is_busy(),
    );
}

// A test PD runner that sends a signal when a task is processed.
struct TestPdRunner {
    sender: tikv_util::mpsc::Sender<()>,
}

impl tikv_util::worker::Runnable for TestPdRunner {
    type Task = PdTask;

    fn run(&mut self, _task: Self::Task) {
        self.sender.send(()).unwrap()
    }
}

fn build_engine_meta_change_request(fsm: &PeerFsm, property_key: &str) -> RaftCmdRequest {
    let region_id = fsm.peer.region().get_id();
    let ver = fsm.peer.get_store().shard_meta.as_ref().unwrap().ver;

    let mut cs = kvengine::new_change_set(region_id, ver);
    cs.set_property_key(property_key.to_string());
    cs.set_property_value(vec![1, 2, 3]);

    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(region_id);
    req.mut_header().set_peer(fsm.peer.peer.clone());
    req.mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    req.mut_header().set_term(fsm.peer.term());

    let mut custom_builder = CustomBuilder::new();
    custom_builder.set_change_set(&cs);
    req.set_custom_request(custom_builder.build());
    req
}

fn build_encryption_meta_change_request(fsm: &PeerFsm) -> RaftCmdRequest {
    build_engine_meta_change_request(fsm, kvengine::ENCRYPTION_META_KEY)
}

#[test]
fn test_rotation_encryption_meta_request_checks_conf_ver() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;

    let mut req = build_encryption_meta_change_request(&fsm);
    let current_conf_ver = req.get_header().get_region_epoch().get_conf_ver();
    req.mut_header()
        .mut_region_epoch()
        .set_conf_ver(current_conf_ver + 1);

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        handler.pre_propose_raft_command(&req).unwrap_err(),
        Error::EpochNotMatch(_, _)
    ));
}

#[test]
fn test_non_rotation_engine_meta_request_keeps_default_epoch_behavior() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;

    let mut req = build_engine_meta_change_request(&fsm, "test-non-encryption-meta");
    let current_conf_ver = req.get_header().get_region_epoch().get_conf_ver();
    req.mut_header()
        .mut_region_epoch()
        .set_conf_ver(current_conf_ver + 1);

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.pre_propose_raft_command(&req).unwrap();
}

#[test]
fn test_half_split_region() {
    test_util::init_log_for_test();

    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });

    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(TestPdRunner { sender: tx }));

    let region = fsm.peer.region().clone();

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Not leader => no task scheduled
    // ─────────────────────────────────────────────────────────────────────────────
    {
        fsm.peer.raft_group.raft.state = Follower;

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            "pd",
        );
        wait_for_task_completion(&pd_scheduler);
        assert_eq!(rx.len(), 0, "expected no task scheduled since not leader");
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Stale epoch => no task scheduled
    // ─────────────────────────────────────────────────────────────────────────────
    {
        // Make the peer a leader first.
        fsm.peer.raft_group.raft.state = Leader;
        // Assign a higher region version to simulate a stale command.
        let mut r = region.clone();
        r.mut_region_epoch().set_version(99);
        fsm.peer.mut_store().set_region(r);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            "pd",
        );
        wait_for_task_completion(&pd_scheduler);
        assert_eq!(rx.len(), 0, "expected no task scheduled due to stale epoch");
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: No buckets => split key not found
    // ─────────────────────────────────────────────────────────────────────────────
    {
        fsm.peer.buckets = None;
        fsm.peer.mut_store().set_region(region.clone());

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            "pd",
        );
        wait_for_task_completion(&pd_scheduler);
        assert_eq!(
            rx.len(),
            0,
            "expected no tasks scheduled due to empty bucket"
        );
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Buckets with length > 2 => split task scheduled
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut bucket_stats = pd_client::BucketStat::default();
        let mut meta = pd_client::BucketMeta::default();
        meta.keys = vec![
            b"k0".to_vec(),
            b"k1".to_vec(),
            b"k2".to_vec(),
            b"k3".to_vec(),
        ];
        bucket_stats.meta = Arc::new(meta);

        fsm.peer.buckets = Some(bucket_stats);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            "pd",
        );

        // A split key is found,
        wait_for_task_completion(&pd_scheduler);
        assert_eq!(rx.len(), 1, "expected a scheduled task");
    }
}

#[test]
fn test_serialize_encryption_meta_proposals() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();

    let req1 = build_encryption_meta_change_request(&fsm);
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.propose_raft_command(req1, TraceContext::default(), Callback::None, None);

    let pending_idx = fsm.peer.pending_encryption_meta_change.unwrap();

    let req2 = build_encryption_meta_change_request(&fsm);
    let cb = Callback::write(Box::new(move |resp| {
        let err = resp.response.get_header().get_error();
        assert!(
            !err.get_message().is_empty(),
            "expected an error, got {:?}",
            err
        );
        assert!(
            err.get_message().contains("pending encryption meta change"),
            "unexpected error: {}",
            err.get_message()
        );
    }));
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.propose_raft_command(req2, TraceContext::default(), cb, None);

    // Simulate apply catching up to the pending encryption meta log.
    fsm.peer.raft_group.raft.raft_log.commit_to(pending_idx);
    let apply_state = RaftApplyState::new(pending_idx, fsm.peer.term());
    let apply_result = MsgApplyResult {
        peer_id: fsm.peer.peer_id(),
        results: Default::default(),
        apply_state,
        metrics: Default::default(),
        bucket_stat: None,
        encryption_paused_index: None,
    };
    fsm.peer.post_apply(&mut raft_ctx, &apply_result);
    assert!(fsm.peer.pending_encryption_meta_change.is_none());

    // After apply catches up, it should allow proposing again.
    let req3 = build_encryption_meta_change_request(&fsm);
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.propose_raft_command(req3, TraceContext::default(), Callback::None, None);
    assert!(fsm.peer.pending_encryption_meta_change.is_some());
}

#[test]
fn test_reject_merge_when_pending_encryption_meta_change() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();

    // Propose an encryption meta change to create a pending window.
    let req1 = build_encryption_meta_change_request(&fsm);
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.propose_raft_command(req1, TraceContext::default(), Callback::None, None);
    assert!(fsm.peer.pending_encryption_meta_change.is_some());

    // Reject PrepareMerge while encryption meta change is pending.
    {
        let mut source_region = fsm.peer.region().clone();
        source_region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00000"));
        source_region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k00001"));
        fsm.peer.mut_store().set_region(source_region.clone());

        let mut target_region = metapb::Region::default();
        target_region.set_id(2);
        target_region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00001"));
        target_region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k00002"));
        target_region.set_region_epoch(source_region.get_region_epoch().clone());
        target_region.set_peers(source_region.get_peers().to_vec().into());

        let mut store_meta = StoreMeta::new(0);
        store_meta.cop_host = Some(CoprocessorHost::default());
        store_meta.region_map.put(target_region.clone());

        let mut prep = PrepareMergeRequest::default();
        prep.set_target(target_region);

        let mut admin_req = AdminRequest::default();
        admin_req.set_cmd_type(AdminCmdType::PrepareMerge);
        admin_req.set_prepare_merge(prep);

        let mut req = RaftCmdRequest::default();
        req.set_admin_request(admin_req);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let err_str = handler
            .check_merge_proposal(&req, Some(&mut store_meta))
            .unwrap_err()
            .to_string();
        assert!(
            err_str.contains("pending encryption meta change"),
            "unexpected error: {:?}",
            err_str
        );
    }

    // CommitMerge doesn't re-check `kvengine.check_merge`. It's safe to allow it
    // even if the *target* is ahead, and the merge tick will retry on failure
    // anyway.
    //
    // What we must prevent is starting a merge (`PrepareMerge`) based on stale
    // kvengine meta while an encryption meta change is still pending on the
    // source.
    {
        let mut target_region = fsm.peer.region().clone();
        target_region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00001"));
        target_region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k00002"));
        fsm.peer.mut_store().set_region(target_region.clone());

        let mut source_region = metapb::Region::default();
        source_region.set_id(3);
        source_region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00000"));
        source_region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k00001"));
        source_region.set_region_epoch(target_region.get_region_epoch().clone());
        source_region.set_peers(target_region.get_peers().to_vec().into());

        let mut cm = CommitMergeRequest::default();
        cm.set_source(source_region);

        let mut admin_req = AdminRequest::default();
        admin_req.set_cmd_type(AdminCmdType::CommitMerge);
        admin_req.set_commit_merge(cm);

        let mut req = RaftCmdRequest::default();
        req.set_admin_request(admin_req);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.check_merge_proposal(&req, None).unwrap();
    }
}

#[test]
fn test_validate_split_region() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let valid_epoch = fsm.peer.region().get_region_epoch().clone();
    let valid_split_keys = vec![tikv_util::codec::bytes::encode_bytes(b"valid_key")];

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: invalid split_keys
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let cases = vec![
            // (split_keys, expected_err_string)
            (vec![], "no split key is specified"),
            (vec![vec![]], "split key should not be empty"),
            (vec![b"\xFF\x00".to_vec()], "split key decode failed"),
        ];

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        for (invalid_split_keys, expected_msg) in cases {
            let err_str = handler
                .validate_split_region(&valid_epoch, &invalid_split_keys)
                .unwrap_err()
                .to_string();
            assert!(
                err_str.contains(expected_msg),
                "unexpected error: {}, expected_msg={}",
                err_str,
                expected_msg
            );
        }
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Not leader => returns `Error::NotLeader`
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let res = handler.validate_split_region(&valid_epoch, &valid_split_keys);
        assert!(
            matches!(res, Err(Error::NotLeader(..))),
            "unexpected result: {:?}",
            res
        );
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Epoch mismatch => returns `Error::EpochNotMatch`
    // ─────────────────────────────────────────────────────────────────────────────
    {
        fsm.peer.raft_group.raft.state = Leader;
        let mut invalid_epoch = valid_epoch.clone();
        invalid_epoch.set_version(fsm.peer.region().get_region_epoch().get_version() + 1);
        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let res = handler.validate_split_region(&invalid_epoch, &valid_split_keys);
        assert!(
            matches!(res, Err(Error::EpochNotMatch(..))),
            "unexpected result: {:?}",
            res
        );
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Transaction file lock => returns `Error::KeyErrors`
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut new_meta = kvengine::ShardMeta::default();
        let mut txn_file = TxnFileRef::new();
        txn_file.set_lock_val_prefix(
            txn_types::Lock::new(
                txn_types::LockType::Pessimistic,
                b"primary".to_vec(),
                txn_types::TimeStamp::zero(),
                0,
                None,
                txn_types::TimeStamp::zero(),
                0,
                txn_types::TimeStamp::zero(),
            )
            .to_bytes(),
        );
        new_meta.merge_txn_file_ref(&txn_file, 1);
        fsm.peer.mut_store().shard_meta = Some(new_meta);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let res = handler.validate_split_region(&valid_epoch, &valid_split_keys);
        assert!(
            matches!(res, Err(Error::KeyErrors(_))),
            "unexpected result: {:?}",
            res
        );
    }
}

use kvengine::table::columnar::build_schema_file;
use rstest::rstest;
use trace_event::types::TraceContext;

fn callback_expect_no_error() -> Callback {
    Callback::write(Box::new(|resp| {
        let header = resp.response.get_header();
        assert!(
            !header.has_error(),
            "expected no error, got: {:?}",
            header.get_error()
        );
    }))
}

fn callback_expect_not_leader() -> Callback {
    Callback::write(Box::new(|resp| {
        let header = resp.response.get_header();
        assert!(
            header.get_error().has_not_leader(),
            "expected NotLeader error, got: {:?}",
            header.get_error()
        );
    }))
}

fn callback_expect_region_not_initialized() -> Callback {
    Callback::write(Box::new(|resp| {
        let header = resp.response.get_header();
        assert!(
            header.get_error().has_region_not_initialized(),
            "expected RegionNotInitialized error, got: {:?}",
            header.get_error()
        );
    }))
}

fn callback_expect_epoch_not_match() -> Callback {
    Callback::write(Box::new(|resp| {
        let header = resp.response.get_header();
        assert!(
            header.get_error().has_epoch_not_match(),
            "expected EpochNotMatch error, got: {:?}",
            header.get_error()
        );
    }))
}

fn callback_expect_err_msg(expected_msg: &str) -> Callback {
    let expected_msg = expected_msg.to_string();
    Callback::write(Box::new(move |resp| {
        let header = resp.response.get_header();
        let err_msg = header.get_error().get_message();
        assert!(
            err_msg.contains(&expected_msg),
            "Expected error message to contain '{}', got: {}",
            expected_msg,
            err_msg
        );
    }))
}

#[test]
fn test_capture_change_can_apply_rejects_follower() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.state = Follower;

    let region_id = fsm.peer.region_id;
    let region_epoch = fsm.peer.region().get_region_epoch().clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let callback = Callback::read(Box::new(move |resp| {
        tx.send(resp).unwrap();
    }));
    let change_observer = ChangeObserver::from_cdc(region_id, ObserveHandle::new());

    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::SignificantMsg(SignificantMsg::CaptureChange {
            cmd: change_observer,
            region_epoch,
            callback,
            can_apply: true,
        })],
    );

    let resp = rx.recv_timeout(TASK_RECV_TIMEOUT).unwrap();
    assert!(
        resp.response.get_header().get_error().has_not_leader(),
        "expected NotLeader error, got: {:?}",
        resp.response.get_header().get_error()
    );
    assert!(raft_ctx.apply_msgs.msgs.is_empty());
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_capture_change_can_apply_enqueues_on_leader() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.state = Leader;

    let region_id = fsm.peer.region_id;
    let region_epoch = fsm.peer.region().get_region_epoch().clone();
    let callback = Callback::read(Box::new(|resp| {
        panic!(
            "callback should be deferred to apply, got: {:?}",
            resp.response
        );
    }));
    let change_observer = ChangeObserver::from_cdc(region_id, ObserveHandle::new());

    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::SignificantMsg(SignificantMsg::CaptureChange {
            cmd: change_observer,
            region_epoch,
            callback,
            can_apply: true,
        })],
    );

    match raft_ctx.apply_msgs.msgs.pop() {
        Some(ApplyMsg::Change { .. }) => {}
        other => panic!("unexpected apply msg: {:?}", other),
    }
    assert!(raft_ctx.apply_msgs.msgs.is_empty());
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::not_leader(Follower, false, false, callback_expect_no_error)]
#[case::epoch_mismatch(Leader, true, false, callback_expect_epoch_not_match)]
#[case::success(Leader, false, true, callback_expect_no_error)]
fn test_on_delete_prefix(
    #[case] role: raft::StateRole,
    #[case] version_mismatch: bool,
    #[case] expected_proposal: bool,
    #[case] cb_factory: fn() -> Callback,
) {
    test_util::init_log_for_test();

    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    let mut region_version = fsm.peer.region().get_region_epoch().get_version();
    if version_mismatch {
        region_version += 1
    };

    // Set the peer's raft role
    fsm.peer.raft_group.raft.state = role;

    // Record the propose count before
    let old_propose_count = raft_ctx.raft_metrics.propose.all.get();

    // Call on_delete_prefix.
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_delete_prefix(region_version, b"test_prefix".to_vec(), cb_factory());

    // Check if a new proposal was made
    let proposed = raft_ctx.raft_metrics.propose.all.get() > old_propose_count;
    assert_eq!(
        proposed, expected_proposal,
        "role={:?}, version_mismatch={} => expected_proposal={}, got {}",
        role, version_mismatch, expected_proposal, proposed
    );
}

#[rstest]
#[case::not_leader(Follower, true, false, callback_expect_no_error)]
#[case::leader_major_compact_true(Leader, true, true, callback_expect_no_error)]
#[case::leader_major_compact_false(Leader, false, true, callback_expect_no_error)]
fn test_on_manual_major_compact(
    #[case] role: raft::StateRole,
    #[case] major_compact: bool,
    #[case] expected_proposal: bool,
    #[case] cb_factory: fn() -> Callback,
) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    // Set the peer's raft role
    fsm.peer.raft_group.raft.state = role;

    // Record the propose count before
    let old_propose_count = raft_ctx.raft_metrics.propose.all.get();

    // Call on_manual_major_compact
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_manual_major_compact(major_compact, cb_factory());

    // Check if a new proposal was made
    let new_propose_count = raft_ctx.raft_metrics.propose.all.get();
    let proposed = new_propose_count > old_propose_count;
    assert_eq!(
        proposed, expected_proposal,
        "role={:?}, major_compact={} => expected_proposal={}, got {}",
        role, major_compact, expected_proposal, proposed
    );
}

#[rstest]
#[case::not_leader(Follower, false, false, false)]
#[case::mismatch_restore_ver(Leader, true, false, false)]
#[case::stale_file_ver(Leader, false, true, false)]
#[case::success(Leader, false, false, true)]
fn test_on_update_schema_file(
    #[case] role: raft::StateRole,
    #[case] mismatch_restore_ver: bool,
    #[case] stale_file_ver: bool,
    #[case] expected_proposal: bool,
) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let schema_file_ver = 10;
    let schema_restore_ver = 100;
    {
        let mut shard_meta = kvengine::ShardMeta::default();
        shard_meta.schema.schema_restore_ver = schema_restore_ver;
        shard_meta.schema.schema_file_ver = schema_file_ver;
        shard_meta.schema.schema_file_id = 99;
        shard_meta.range.outer_start = bytes::Bytes::from(b"k00000".to_vec());
        shard_meta.range.outer_end = bytes::Bytes::from(b"k99999".to_vec());
        assert!(shard_meta.initial_flushed());
        fsm.peer.mut_store().shard_meta = Some(shard_meta);
    }

    let file_restore_ver = if mismatch_restore_ver {
        schema_restore_ver + 1
    } else {
        schema_restore_ver
    };
    let file_version = if stale_file_ver {
        schema_file_ver - 1
    } else {
        schema_file_ver + 1
    };
    let data = build_schema_file(
        0,
        file_version,
        vec![Schema::new(SchemaBuf::default())],
        file_restore_ver,
    );

    fsm.peer.raft_group.raft.state = role;
    let old_propose_count = raft_ctx.raft_metrics.propose.all.get();
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler
        .on_update_schema_file(SchemaFile::open(Arc::new(InMemFile::new(0, data.into()))).unwrap());

    let new_propose_count = raft_ctx.raft_metrics.propose.all.get();
    let proposed = new_propose_count > old_propose_count;
    assert_eq!(
        proposed, expected_proposal,
        "role={:?}, mismatch_restore_ver={}, stale_file_ver={} => expected_proposal={}, got {}",
        role, mismatch_restore_ver, stale_file_ver, expected_proposal, proposed
    );
}

#[rstest]
#[case::not_leader(Follower, false, false, callback_expect_not_leader)]
#[case::leader_not_applied(Leader, true, false, callback_expect_not_leader)]
#[case::epoch_mismatch(Leader, false, true, callback_expect_epoch_not_match)]
#[case::leader_success(Leader, false, false, callback_expect_no_error)]
fn test_on_check_leader(
    #[case] role: raft::StateRole,
    #[case] not_applied_to_current_term: bool,
    #[case] version_mismatch: bool,
    #[case] cb_factory: fn() -> Callback,
) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let mut shard_ver = fsm.peer.region().get_region_epoch().version;
    if version_mismatch {
        shard_ver += 1;
    }

    if not_applied_to_current_term {
        let mut apply_state = fsm.peer.get_store().apply_state();
        apply_state.applied_index_term = fsm.peer.raft_group.raft.term.saturating_sub(1);
        fsm.peer.mut_store().set_applied_state(apply_state);
    }
    fsm.peer.raft_group.raft.state = role;

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_check_leader(shard_ver, cb_factory());
}

#[rstest]
#[case::not_leader(Follower, false, false, callback_expect_not_leader)]
#[case::not_initial_flushed(Leader, true, false, callback_expect_region_not_initialized)]
#[case::epoch_mismatch(Leader, false, true, callback_expect_epoch_not_match)]
#[case::leader_success(Leader, false, false, callback_expect_no_error)]
fn test_on_ingest_files(
    #[case] role: raft::StateRole,
    #[case] not_initial_flushed: bool,
    #[case] shard_version_mismatch: bool,
    #[case] cb_factory: fn() -> Callback,
) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    fsm.peer.raft_group.raft.state = role;

    let mut cs = kvenginepb::ChangeSet::default();
    cs.shard_ver = fsm.peer.region().get_region_epoch().version;
    if shard_version_mismatch {
        cs.shard_ver += 1;
    }

    if not_initial_flushed {
        fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = Some(Box::default());
        assert!(!fsm.get_peer().get_store().initial_flushed());
    }

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_ingest_files(cs, cb_factory());
}

#[rstest]
#[case::invalid_cmd(
    Leader,
    true,
    false,
    false,
    Some("invalid changeset"),
    false,
    callback_expect_no_error
)]
#[case::invalid_snap_range(
    Leader,
    false,
    true,
    false,
    Some("invalid snapshot range"),
    false,
    callback_expect_no_error
)]
#[case::not_leader(Follower, false, false, false, None, false, callback_expect_not_leader)]
#[case::epoch_mismatch(
    Leader,
    false,
    false,
    true,
    None,
    false,
    callback_expect_epoch_not_match
)]
#[case::leader_success(Leader, false, false, false, None, true, callback_expect_no_error)]
fn test_on_restore_shard(
    #[case] role: raft::StateRole,
    #[case] invalid_command: bool,
    #[case] invalid_snap_range: bool,
    #[case] epoch_mismatch: bool,
    #[case] expect_err_msg: Option<&str>,
    #[case] expect_proposal: bool,
    #[case] cb_factory: fn() -> Callback,
) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.state = role;

    let mut cs = kvenginepb::ChangeSet::default();
    cs.shard_ver = fsm.peer.region().get_region_epoch().version;
    if epoch_mismatch {
        cs.shard_ver += 1;
    }

    let cb = if let Some(msg) = expect_err_msg {
        callback_expect_err_msg(msg)
    } else {
        cb_factory()
    };

    let mut region = fsm.peer.region().clone();
    region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00000"));
    region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k99999"));
    fsm.peer.mut_store().set_region(region.clone());

    if !invalid_command {
        let rs = cs.mut_restore_shard();
        if invalid_snap_range {
            // Set wrong outer start/end keys.
            rs.set_outer_start(b"bad_start".to_vec());
            rs.set_outer_end(b"bad_end".to_vec());
        } else {
            rs.set_outer_start(raw_start_key(&region));
            rs.set_outer_end(raw_end_key(&region));
        }
    }

    let old_propose_count = raft_ctx.raft_metrics.propose.all.get();
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_restore_shard(cs, cb);
    let proposed = raft_ctx.raft_metrics.propose.all.get() > old_propose_count;
    assert_eq!(
        proposed, expect_proposal,
        "expect_proposal={}, but got {}",
        expect_proposal, proposed
    );
}

#[rstest]
#[case::missing_local_state(None, false)]
#[case::local_epoch_is_newer(Some((PeerState::Normal, 10)), true)]
#[case::local_tombstone(Some((PeerState::Tombstone, 5)), true)]
#[case::local_not_tombstone(Some((PeerState::Normal, 5)), false)]
fn test_is_merge_target_region_stale(
    #[case] local_state_info: Option<(PeerState, u64)>, // peer_state, epoch version
    #[case] expected_is_stale: bool,
) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let target_peer_id = 1001;
    let store_id = fsm.peer.get_store().store_id;
    raft_ctx.global.store.set_id(store_id);

    // Write the local target peer state into rfengine.
    if let Some((peer_state, ver)) = local_state_info {
        let mut local_state = RegionLocalState::new();
        local_state.set_state(peer_state);

        let mut region = metapb::Region::new();
        set_region_epoch(&mut region, ver, ver);
        append_peer(&mut region, store_id, target_peer_id);
        local_state.set_region(region);

        let encoded = local_state.write_to_bytes().unwrap();
        let key = rfengine::region_state_key(target_peer_id);
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(target_peer_id, 0, &key, &encoded);
        raft_ctx.global.engines.raft.write(wb).unwrap();
    }

    let mut target_region = metapb::Region::new();
    set_region_epoch(&mut target_region, 5, 5);
    append_peer(&mut target_region, store_id, target_peer_id);

    let handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    let res = handler
        .is_merge_target_region_stale(&target_region)
        .unwrap();
    assert_eq!(
        res, expected_is_stale,
        "local_state={:?}, expected_is_stale={}",
        local_state_info, expected_is_stale
    );
}

#[rstest]
#[case::mismatch(true)]
#[case::correct(false)]
fn test_on_prepared_txn_file(#[case] mismatch: bool) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let mut peer_id = fsm.peer.peer.get_id();
    if mismatch {
        peer_id += 1;
    }

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_prepared_txn_file(123, peer_id);
    let pushed = !raft_ctx.apply_msgs.msgs.is_empty();
    assert_eq!(pushed, !mismatch);
}

#[rstest]
#[case::prepare_not_sibling(AdminCmdType::PrepareMerge, false)]
#[case::prepare_not_same_stores(AdminCmdType::PrepareMerge, true)]
#[case::commit_not_sibling(AdminCmdType::CommitMerge, false)]
#[case::commit_not_same_stores(AdminCmdType::CommitMerge, true)]
fn test_check_merge_proposal(#[case] cmd_type: AdminCmdType, #[case] is_sibling: bool) {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp) = build_test_env(TestConfig::default());

    let mut fsm_region = fsm.peer.region().clone();
    fsm_region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00000"));
    fsm_region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k00001"));
    fsm.peer.mut_store().set_region(fsm_region.clone());

    let mut store_meta = StoreMeta::new(0);
    store_meta.cop_host = Some(CoprocessorHost::default());

    let mut region = metapb::Region::default();
    if is_sibling {
        region.set_start_key(tikv_util::codec::bytes::encode_bytes(b"k00001"));
        region.set_end_key(tikv_util::codec::bytes::encode_bytes(b"k00002"));
    }

    let mut admin_req = AdminRequest::default();
    admin_req.set_cmd_type(cmd_type);
    match cmd_type {
        AdminCmdType::PrepareMerge => {
            let target_region = region.clone();
            let mut prep = PrepareMergeRequest::default();
            prep.set_target(target_region.clone());
            admin_req.set_prepare_merge(prep);
            store_meta.region_map.put(target_region);
        }
        AdminCmdType::CommitMerge => {
            let source_region = region.clone();
            let mut cm = CommitMergeRequest::default();
            cm.set_source(source_region);
            admin_req.set_commit_merge(cm);
        }
        _ => {}
    }

    let mut req = RaftCmdRequest::default();
    req.set_admin_request(admin_req);

    // In this test, an error is always expected, either due to regions not being
    // siblings or a mismatch in store configurations.
    let expect_err_substr = if !is_sibling { "sibling" } else { "match" };
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    let err_str = handler
        .check_merge_proposal(&req, Some(&mut store_meta))
        .unwrap_err()
        .to_string();
    assert!(
        err_str.contains(expect_err_substr),
        "unexpected error: {:?}",
        err_str
    );
}

#[test]
fn test_preprocess_change_set_updates_encryption_key_before_apply() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    let keyspace_id = 1u32;
    let mut cfg = cloud_encryption::KeyspaceEncryptionConfig::default();
    cfg.enabled = true;
    cfg.cmek_id = Some("k".to_string());
    cfg.vendor = Some("test".to_string());

    let rt = tokio::runtime::Runtime::new().unwrap();
    let meta1 = rt
        .block_on(crate::store::worker::build_encryption_meta(
            keyspace_id,
            10,
            &cfg,
            &rt,
        ))
        .unwrap();
    let meta2_generated = rt
        .block_on(crate::store::worker::build_encryption_meta(
            keyspace_id,
            11,
            &cfg,
            &rt,
        ))
        .unwrap();

    // Simulate rotation: meta2 is newer (file_id=11) and contains both old and new
    // data keys.
    let mut meta2 = meta2_generated.clone();
    for (data_key_id, data_key) in meta1.get_data_keys().iter() {
        meta2.mut_data_keys().insert(*data_key_id, data_key.clone());
    }
    meta2.mut_history().push(meta1.get_current().clone());

    let meta1_bytes = meta1.write_to_bytes().unwrap();
    let meta2_bytes = meta2.write_to_bytes().unwrap();

    let encryption_key_manager = raft_ctx.global.engines.kv.get_encryption_key_manager();
    let key1 = cloud_encryption::current_data_key_from_encryption_meta_bytes(
        encryption_key_manager,
        &meta1_bytes,
        None,
    )
    .unwrap();
    fsm.peer.encryption_state = cloud_encryption::EncryptionState::Ready(key1.clone());

    // Before preprocess, key manager only knows meta1, so switching to meta2's
    // header should fail.
    let header2 = (1u32 << 24) | meta2.get_current().get_data_key_id();
    key1.switch_if_header_mismatch(header2).unwrap_err();

    // Preprocess a ChangeSet that updates ENCRYPTION_META_KEY to meta2.
    let region_id = fsm.peer.region().get_id();
    let ver = fsm.peer.get_store().shard_meta.as_ref().unwrap().ver;
    let mut cs = kvengine::new_change_set(region_id, ver);
    cs.set_property_key(kvengine::ENCRYPTION_META_KEY.to_string());
    cs.set_property_value(meta2_bytes.to_vec());

    let mut custom_builder = CustomBuilder::new();
    custom_builder.set_change_set(&cs);
    let custom_req = custom_builder.build();

    let mut entry = raft::eraftpb::Entry::default();
    entry.set_index(fsm.peer.get_store().shard_meta.as_ref().unwrap().seq + 1);
    entry.set_term(fsm.peer.term());

    let mut preprocess_ctx = PreprocessContext::from_raft_context(&mut raft_ctx);
    {
        let mut preprocess_ref = PreprocessRef::from_peer(&mut fsm.peer);
        preprocess_ref
            .preprocess_change_set(&mut preprocess_ctx, &entry, &custom_req)
            .unwrap();
    }

    let encryption_key = fsm
        .peer
        .encryption_state
        .resolve_ready_key()
        .unwrap()
        .unwrap();
    assert_eq!(
        encryption_key.get_key_id(),
        meta2.get_current().get_data_key_id()
    );
    key1.switch_if_header_mismatch(header2).unwrap();
}

#[test]
fn test_pending_encryption_state_parses_entry_after_restore_meta_replacement() {
    ::test_util::init_log_for_test();

    let target_keyspace_id = 57u32;
    let source_keyspace_id = 75u32;
    let mut cfg = cloud_encryption::KeyspaceEncryptionConfig::default();
    cfg.enabled = true;
    cfg.cmek_id = Some("k".to_string());
    cfg.vendor = Some("test".to_string());

    let rt = tokio::runtime::Runtime::new().unwrap();
    let target_meta = rt
        .block_on(crate::store::worker::build_encryption_meta(
            target_keyspace_id,
            10,
            &cfg,
            &rt,
        ))
        .unwrap();
    let restored_meta = loop {
        let meta = rt
            .block_on(crate::store::worker::build_encryption_meta(
                source_keyspace_id,
                11,
                &cfg,
                &rt,
            ))
            .unwrap();
        if meta.get_current().get_data_key_id() != target_meta.get_current().get_data_key_id() {
            break meta;
        }
    };
    let target_meta_bytes = target_meta.write_to_bytes().unwrap();
    let restored_meta_bytes = restored_meta.write_to_bytes().unwrap();

    let encryption_key = cloud_encryption::current_data_key_from_encryption_meta_bytes(
        Arc::new(cloud_encryption::EncryptionKeyManager::new()),
        &target_meta_bytes,
        None,
    )
    .unwrap();

    let mut req = RaftCmdRequest::default();
    let mut custom_builder = CustomBuilder::new();
    custom_builder.append_lock(b"issue-5571-key", b"issue-5571-value");
    req.set_custom_request(custom_builder.build());

    let tag = PeerTag::new(1, RegionIdVer::new(123, 1));
    let index = 7;
    let mut plain_text = vec![];
    req.write_to_vec(&mut plain_text).unwrap();
    let mut encrypted_data =
        Vec::with_capacity(4 + plain_text.len() + encryption_key.encryption_block_size());
    encrypted_data.extend_from_slice(&encryption_key.encryption_header().to_be_bytes());
    encryption_key.encrypt(
        &plain_text,
        tag.id_ver.id(),
        index as u32,
        &mut encrypted_data,
    );

    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(1);
    entry.set_index(index);
    entry.set_context(ProposalContext::ENCRYPTED.to_vec().into());
    entry.set_data(encrypted_data.into());

    let key_manager = Arc::new(cloud_encryption::EncryptionKeyManager::new());
    let mut pending_state = cloud_encryption::encryption_state_from_meta_bytes(
        key_manager.clone(),
        &target_meta_bytes,
        None,
    );
    cloud_encryption::encryption_state_from_meta_bytes(
        key_manager,
        &restored_meta_bytes,
        Some(target_keyspace_id),
    );

    let parsed = crate::store::util::try_parse_raft_cmd_with_encryption_state(
        &tag,
        &entry,
        &mut pending_state,
        &mut vec![],
    )
    .expect("pending state should resolve from retained metadata after restore meta replacement");
    assert_eq!(
        parsed.write_to_bytes().unwrap(),
        req.write_to_bytes().unwrap()
    );
    assert_eq!(
        pending_state.data_key_id(),
        Some(target_meta.get_current().get_data_key_id())
    );
    assert!(matches!(
        pending_state,
        cloud_encryption::EncryptionState::Ready(_)
    ));
}

#[test]
fn test_preprocess_change_set_rejects_empty_encryption_meta() {
    test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    assert!(
        fsm.peer
            .get_store()
            .shard_meta
            .as_ref()
            .unwrap()
            .get_property(kvengine::ENCRYPTION_META_KEY)
            .is_none()
    );

    let keyspace_id = 1u32;
    let mut cfg = cloud_encryption::KeyspaceEncryptionConfig::default();
    cfg.enabled = true;
    cfg.cmek_id = Some("k".to_string());
    cfg.vendor = Some("test".to_string());

    let rt = tokio::runtime::Runtime::new().unwrap();
    let meta1 = rt
        .block_on(crate::store::worker::build_encryption_meta(
            keyspace_id,
            10,
            &cfg,
            &rt,
        ))
        .unwrap();
    let meta1_bytes = meta1.write_to_bytes().unwrap();

    let encryption_key_manager = raft_ctx.global.engines.kv.get_encryption_key_manager();
    let key1 = cloud_encryption::current_data_key_from_encryption_meta_bytes(
        encryption_key_manager,
        &meta1_bytes,
        None,
    )
    .unwrap();
    fsm.peer.encryption_state = cloud_encryption::EncryptionState::Ready(key1.clone());

    let region_id = fsm.peer.region().get_id();
    let ver = fsm.peer.get_store().shard_meta.as_ref().unwrap().ver;
    let mut cs = kvengine::new_change_set(region_id, ver);
    cs.set_property_key(kvengine::ENCRYPTION_META_KEY.to_string());
    cs.set_property_value(vec![]);

    let mut custom_builder = CustomBuilder::new();
    custom_builder.set_change_set(&cs);
    let custom_req = custom_builder.build();

    let mut entry = raft::eraftpb::Entry::default();
    entry.set_index(fsm.peer.get_store().shard_meta.as_ref().unwrap().seq + 1);
    entry.set_term(fsm.peer.term());

    let mut preprocess_ctx = PreprocessContext::from_raft_context(&mut raft_ctx);
    {
        let mut preprocess_ref = PreprocessRef::from_peer(&mut fsm.peer);
        assert!(
            preprocess_ref
                .preprocess_change_set(&mut preprocess_ctx, &entry, &custom_req)
                .is_err()
        );
    }

    let encryption_key = fsm
        .peer
        .encryption_state
        .resolve_ready_key()
        .unwrap()
        .unwrap();
    assert_eq!(encryption_key.get_key_id(), key1.get_key_id());
    assert!(
        fsm.peer
            .get_store()
            .shard_meta
            .as_ref()
            .unwrap()
            .get_property(kvengine::ENCRYPTION_META_KEY)
            .is_none()
    );
}
