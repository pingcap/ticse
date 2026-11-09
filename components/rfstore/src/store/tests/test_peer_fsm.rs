// Copyright 2026 PingCAP, Inc.

use std::{
    collections::{HashSet, VecDeque},
    thread,
    time::{Duration, Instant},
};

use kvengine::{
    ShardMeta,
    table::{
        InnerKey,
        file::InMemFile,
        schema_file::{Schema, SchemaBuf, SchemaFile, build_schema_file},
        txn_file::{TxnCtx, TxnFile, TxnFileId},
    },
};
use kvenginepb::{TableCreate, TxnFileRef};
use kvproto::{
    errorpb, metapb,
    pdpb::{CheckPolicy, SplitReason},
    raft_cmdpb::{
        AdminCmdType, AdminRequest, BatchSplitRequest, CmdType, CommitMergeRequest,
        PrepareMergeRequest, RaftCmdRequest, Request, SplitRequest,
    },
    raft_serverpb::{PeerState, RaftMessage, RegionLocalState},
};
use protobuf::Message;
use raft::StateRole::{Candidate, Follower, Leader, PreCandidate};
use raft_proto::eraftpb::{Entry, EntryType, MessageType};
use raftstore::{
    coprocessor::{ObserveHandle, RegionChangeReason},
    store::{fsm::ChangeObserver, metrics::LOAD_BASE_SPLIT_EVENT},
};
use rfengine::{OwnerIoLimits, WITNESS_APPLY_STATE_KEY};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::ReadableDuration,
    thread_group::{GroupProperties, mark_shutdown, set_properties},
    worker::{ReceiverWrapper, Worker},
};
use txn_types::{Lock, LockType, TimeStamp};
use uuid::Uuid;

use super::*;
use crate::{
    Error, RaftRouter,
    store::{
        initial_region,
        peer::{
            RECOVERY_TRANSFER_LEADER_REPLY_CTX, RECOVERY_TRANSFER_LEADER_REQUEST_CTX,
            RecoveryTransfer,
        },
        witness_drain::{
            DrainLimits, DrainOwnerRecord, DrainPhase, DrainReady, DrainReclaimProgress,
            DrainSelection, DrainStart, StoreDrainOwner,
        },
        witness_suffix::{WitnessSuffixFetch, WitnessSuffixRequest},
        *,
    },
};

#[derive(Default)]
struct TestConfig {
    pd_scheduler: Option<tikv_util::worker::Scheduler<PdTask>>,
}

const TASK_RECV_TIMEOUT: Duration = Duration::from_secs(3);

/// Sets up a minimal test environment with a Peer FSM and associated Raft
/// context.
fn build_test_env(cfg: TestConfig) -> (PeerFsm, RaftContext, TempDir) {
    build_test_env_with_region_and_role(cfg, initial_region(1, 1, 1), metapb::PeerRole::Voter)
}

fn build_witness_test_env(cfg: TestConfig) -> (PeerFsm, RaftContext, TempDir) {
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    append_peer(&mut region, 2, 2);
    append_peer(&mut region, 3, 3);
    build_test_env_with_region(cfg, region)
}

fn build_cold_test_env(cfg: TestConfig) -> (PeerFsm, RaftContext, TempDir) {
    build_cold_test_env_with_local_role(cfg, metapb::PeerRole::Voter)
}

fn build_cold_test_env_with_local_role(
    cfg: TestConfig,
    local_role: metapb::PeerRole,
) -> (PeerFsm, RaftContext, TempDir) {
    build_test_env_with_region_and_role(cfg, cold_test_region(), local_role)
}

fn build_test_env_with_region_and_role(
    cfg: TestConfig,
    mut region: metapb::Region,
    local_role: metapb::PeerRole,
) -> (PeerFsm, RaftContext, TempDir) {
    region.mut_peers()[0].set_role(local_role);
    append_peer(&mut region, 2, 2);
    append_peer(&mut region, 3, 3);
    build_test_env_with_region(cfg, region)
}

fn build_test_env_with_region(
    cfg: TestConfig,
    region: metapb::Region,
) -> (PeerFsm, RaftContext, TempDir) {
    let (engines, tmp_dir) = new_test_engines_with_region(&region);
    // Build the peer FSM
    let fsm = new_test_peer_fsm(engines.clone(), &region).expect("Failed to create test PeerFsm");
    let raft_ctx = new_test_raft_ctx(engines, cfg.pd_scheduler);
    raft_ctx.global.readers.pin().insert(
        fsm.region_id(),
        crate::store::read::ReadDelegate::from_peer(&fsm.peer),
    );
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

fn pd_store(store_id: u64, last_heartbeat: i64) -> metapb::Store {
    let mut store = metapb::Store::default();
    store.set_id(store_id);
    store.set_last_heartbeat(last_heartbeat);
    store
}

fn build_restore_shard_entry(
    region: &metapb::Region,
    shard_ver: u64,
    index: u64,
    term: u64,
) -> Entry {
    let mut change_set = kvengine::new_change_set(region.get_id(), shard_ver);
    let snap = change_set.mut_restore_shard();
    snap.set_outer_start(raw_start_key(region));
    snap.set_outer_end(raw_end_key(region));

    let mut builder = CustomBuilder::new();
    builder.set_change_set(&change_set);

    let mut req = RaftCmdRequest::default();
    req.set_custom_request(builder.build());

    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(term);
    entry.set_index(index);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(req.write_to_bytes().unwrap().into());
    entry
}

fn build_batch_split_entry(
    region: &metapb::Region,
    split_key: Vec<u8>,
    new_region_id: u64,
    new_peer_ids: Vec<u64>,
    index: u64,
    term: u64,
) -> Entry {
    let mut split_req = SplitRequest::default();
    split_req.set_split_key(split_key);
    split_req.set_new_region_id(new_region_id);
    split_req.set_new_peer_ids(new_peer_ids);
    split_req.set_right_derive(true);

    let mut batch_split_req = BatchSplitRequest::default();
    batch_split_req.mut_requests().push(split_req);

    let mut admin_req = AdminRequest::default();
    admin_req.set_cmd_type(AdminCmdType::BatchSplit);
    admin_req.set_splits(batch_split_req);

    let mut req = RaftCmdRequest::default();
    req.mut_header()
        .set_region_epoch(region.get_region_epoch().clone());
    req.set_admin_request(admin_req);

    let mut entry = Entry::default();
    entry.set_entry_type(EntryType::EntryNormal);
    entry.set_term(term);
    entry.set_index(index);
    entry.set_context(ProposalContext::PRE_PROCESS.to_vec().into());
    entry.set_data(req.write_to_bytes().unwrap().into());
    entry
}

fn install_resolve_scheduler(
    raft_ctx: &mut RaftContext,
) -> (
    TxnFileLockResolveScheduler,
    ReceiverWrapper<ResolveTxnFileLocksTask>,
) {
    let (scheduler, receiver) = tikv_util::worker::dummy_scheduler();
    let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
    raft_ctx.global.txn_file_lock_resolve_scheduler = resolve_scheduler.clone();
    (resolve_scheduler, receiver)
}

fn set_txn_file_locks(fsm: &mut PeerFsm, meta: &ShardMeta, locks: &[(TimeStamp, Vec<u8>)]) {
    let mut shard_meta = meta.clone();
    for (start_ts, lock_val) in locks {
        let mut txn_file = TxnFileRef::new();
        txn_file.set_start_ts(start_ts.into_inner());
        txn_file.set_lock_val_prefix(lock_val.clone());
        shard_meta.merge_txn_file_ref(&txn_file, shard_meta.txn_file_locks().seq() + 1);
    }
    fsm.peer.mut_store().shard_meta = Some(shard_meta);
}

fn set_txn_file_lock(fsm: &mut PeerFsm, meta: &ShardMeta, start_ts: TimeStamp, lock_val: Vec<u8>) {
    set_txn_file_locks(fsm, meta, &[(start_ts, lock_val)]);
}

fn make_txn_file_lock(start_ts: TimeStamp) -> Vec<u8> {
    Lock::new(
        LockType::Pessimistic,
        b"primary".to_vec(),
        start_ts,
        3_000,
        None,
        TimeStamp::zero(),
        0,
        TimeStamp::zero(),
    )
    .to_bytes()
}

fn handle_peer_msgs(fsm: &mut PeerFsm, raft_ctx: &mut RaftContext, msgs: Vec<PeerMsg>) {
    let mut msgs = msgs.into_iter().map(Box::new).collect::<Vec<_>>();
    let mut handler = PeerMsgHandler::new(fsm, raft_ctx);
    handler.handle_msgs(&mut msgs);
}

fn start_peer(fsm: &mut PeerFsm, raft_ctx: &mut RaftContext) {
    handle_peer_msgs(fsm, raft_ctx, vec![PeerMsg::Start]);
}

fn tick_peer(fsm: &mut PeerFsm, raft_ctx: &mut RaftContext) {
    handle_peer_msgs(fsm, raft_ctx, vec![PeerMsg::Tick]);
}

fn new_valid_read_request(fsm: &PeerFsm, cmd_type: CmdType) -> RaftCmdRequest {
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_peer(fsm.peer.peer.clone());
    req.mut_header().set_term(fsm.peer.term());
    req.mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    let mut request = Request::default();
    request.set_cmd_type(cmd_type);
    req.mut_requests().push(request);
    req
}

fn cold_probe_response(fsm: &PeerFsm, probe: &RaftMessage, leader_id: u64) -> RaftMessage {
    let mut entry = Entry::default();
    entry.set_data(
        probe.get_message().get_entries()[0]
            .get_data()
            .to_vec()
            .into(),
    );
    let mut message = raft::eraftpb::Message::default();
    message.set_msg_type(MessageType::MsgReadIndexResp);
    message.set_from(leader_id);
    message.set_to(fsm.peer.peer_id());
    message.set_term(fsm.peer.term());
    message.set_index(fsm.peer.get_store().commit_index());
    message.mut_entries().push(entry);

    let mut response = RaftMessage::default();
    response.set_region_id(fsm.region_id());
    response.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    response.set_from_peer(new_peer(leader_id, leader_id));
    response.set_to_peer(fsm.peer.peer.clone());
    response.set_message(message);
    response
}

fn start_cold_leader_probe(
    fsm: &mut PeerFsm,
    raft_ctx: &mut RaftContext,
) -> (Arc<Mutex<Vec<RaftMessage>>>, RaftMessage) {
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    raft_ctx.cfg.raft_base_tick_interval = ReadableDuration::millis(1);
    let transport = MockTransport::new();
    let sent_messages = transport.messages.clone();
    raft_ctx.global.trans = Box::new(transport);
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    handle_peer_msgs(fsm, raft_ctx, vec![PeerMsg::ColdRegionTick(0)]);

    let messages = sent_messages.lock().unwrap();
    assert_eq!(messages.len(), 2);
    assert!(
        messages
            .iter()
            .all(|message| { message.get_message().get_msg_type() == MessageType::MsgReadIndex })
    );
    (sent_messages.clone(), messages[0].clone())
}

fn wait_cold_leader_probe_timeout(fsm: &mut PeerFsm, raft_ctx: &RaftContext) {
    let deadline = fsm
        .cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
        .expect("leader probe should have a timeout")
        .deadline;
    thread::sleep(
        deadline.saturating_duration_since(std::time::Instant::now()) + Duration::from_millis(1),
    );
}

#[test]
fn test_cold_leader_probe_response_cancels_campaign() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let (_sent_messages, probe) = start_cold_leader_probe(&mut fsm, &mut raft_ctx);

    let probe_id = fsm
        .cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
        .expect("leader probe should install a timeout task")
        .probe_id;
    let response_context =
        ReadIndexContext::parse(probe.get_message().get_entries()[0].get_data()).unwrap();
    assert_eq!(response_context.id, probe_id);

    let response = cold_probe_response(&fsm, &probe, 2);
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::RaftMessage(response)],
    );

    assert_eq!(fsm.peer.leader_id(), 2);
    assert!(
        fsm.cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
            .is_none()
    );
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);
    assert!(fsm.peer.is_election_elapsed_saturated());
    mark_shutdown();
}

#[test]
fn test_cold_leader_probe_timeout_rejects_delayed_response() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let (sent_messages, probe) = start_cold_leader_probe(&mut fsm, &mut raft_ctx);

    wait_cold_leader_probe_timeout(&mut fsm, &raft_ctx);
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::ColdLeaderProbeTimeout],
    );

    assert!(
        fsm.cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
            .is_none()
    );
    assert!(matches!(
        fsm.peer.raft_group.raft.state,
        PreCandidate | Candidate
    ));
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Regular);
    let campaign_message_count = fsm.peer.raft_group.raft.msgs.len();
    let message_count = sent_messages.lock().unwrap().len();
    let response = cold_probe_response(&fsm, &probe, 2);
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::RaftMessage(response)],
    );
    assert_eq!(fsm.peer.leader_id(), raft::INVALID_ID);
    assert_eq!(fsm.peer.raft_group.raft.msgs.len(), campaign_message_count);
    assert_eq!(sent_messages.lock().unwrap().len(), message_count);
    mark_shutdown();
}

#[test]
fn test_cold_learner_leader_probe_timeout_validates_peer_without_retrying_campaign() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env_with_local_role(
        TestConfig {
            pd_scheduler: Some(pd_scheduler.clone()),
        },
        metapb::PeerRole::Learner,
    );
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));
    assert!(!fsm.peer.cold_campaign_allowed());
    let (_sent_messages, _probe) = start_cold_leader_probe(&mut fsm, &mut raft_ctx);

    wait_cold_leader_probe_timeout(&mut fsm, &raft_ctx);
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::ColdLeaderProbeTimeout],
    );

    wait_for_task_completion(&pd_scheduler);
    let task = rx
        .recv_timeout(TASK_RECV_TIMEOUT)
        .expect("learner should validate the peer after the leader probe times out");
    assert!(matches!(
        task,
        PdTask::ValidatePeer { region, peer }
            if region.get_id() == fsm.region_id() && peer.get_id() == fsm.peer_id()
    ));
    assert!(
        fsm.cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
            .is_none()
    );
    mark_shutdown();
}

#[test]
fn test_cold_leader_pings_lagging_replica_and_sends_periodic_heartbeat() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    raft_ctx.cfg.cold_region.region_heartbeat_interval = ReadableDuration::minutes(5);
    raft_ctx.cfg.cold_region.leader_heartbeat_interval = ReadableDuration::minutes(15);
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    let last_index = fsm.peer.raft_group.raft.raft_log.last_index();
    let committed_index = fsm.peer.raft_group.raft.raft_log.committed;
    for peer_id in [2, 3] {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(peer_id).unwrap();
        progress.matched = last_index;
        progress.committed_index = committed_index;
        progress.recent_active = false;
    }

    let heartbeat_sweep = crc32c::crc32c(&fsm.region_id().to_be_bytes()) as u64 % 3;
    let non_heartbeat_sweep = (heartbeat_sweep + 1) % 3;
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::ColdRegionTick(non_heartbeat_sweep)],
    );
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());

    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = 0;
        progress.committed_index = 0;
    }
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::ColdRegionTick(non_heartbeat_sweep)],
    );
    assert_eq!(fsm.peer.raft_group.raft.msgs.len(), 2);
    assert!(
        fsm.peer
            .raft_group
            .raft
            .msgs
            .iter()
            .all(|message| message.get_msg_type() == MessageType::MsgHeartbeat)
    );

    fsm.peer.raft_group.raft.msgs.clear();
    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = last_index;
        progress.committed_index = committed_index;
    }
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::ColdRegionTick(heartbeat_sweep)],
    );

    let messages = &fsm.peer.raft_group.raft.msgs;
    assert_eq!(messages.len(), 2);
    assert!(
        messages
            .iter()
            .all(|message| message.get_msg_type() == MessageType::MsgHeartbeat)
    );
    assert_eq!(
        messages
            .iter()
            .map(|message| message.get_to())
            .collect::<HashSet<_>>(),
        HashSet::from([2, 3]),
    );
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);
    mark_shutdown();
}

#[test]
fn test_cold_follower_stale_check_validates_peer() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    raft_ctx.cfg.abnormal_leader_missing_duration = ReadableDuration::millis(10);
    raft_ctx.cfg.max_leader_missing_duration = ReadableDuration::hours(1);
    fsm.peer.insert_peer_cache(new_peer(2, 2));
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    thread::sleep(Duration::from_millis(20));

    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![PeerMsg::ColdRegionTick(0)]);
    assert!(
        !raft_ctx
            .raft_metrics
            .leader_missing
            .lock()
            .unwrap()
            .contains(&fsm.region_id())
    );

    raft_ctx.cfg.max_leader_missing_duration = ReadableDuration::millis(10);
    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![PeerMsg::ColdRegionTick(0)]);
    wait_for_task_completion(&pd_scheduler);
    assert!(matches!(
        rx.recv_timeout(TASK_RECV_TIMEOUT).unwrap(),
        PdTask::ValidatePeer { region, peer }
            if region.get_id() == fsm.region_id() && peer.get_id() == fsm.peer_id()
    ));
    assert_eq!(fsm.peer.raft_group.raft.state, Follower);
    mark_shutdown();
}

#[test]
fn test_cold_foreground_read_preempts_leader_probe() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let (_sent_messages, probe) = start_cold_leader_probe(&mut fsm, &mut raft_ctx);
    let req = new_valid_read_request(&fsm, CmdType::Get);
    let response = cold_probe_response(&fsm, &probe, 2);

    {
        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        assert!(matches!(
            handler.pre_propose_raft_command(&req).unwrap_err(),
            Error::NotLeader(1, None)
        ));
        assert!(
            handler
                .fsm
                .cold_leader_probe_task(&handler.ctx.global.cold_store_liveness)
                .is_none()
        );
        assert!(matches!(
            handler.fsm.peer.raft_group.raft.state,
            PreCandidate | Candidate
        ));
    }

    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::RaftMessage(response)],
    );
    assert_eq!(fsm.peer.leader_id(), raft::INVALID_ID);
    assert!(
        fsm.cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
            .is_none()
    );
    mark_shutdown();
}

#[test]
fn test_initialize_cold_state_keeps_progress_in_temp_regular() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    fsm.peer.pending_merge_state = Some(Default::default());

    start_peer(&mut fsm, &mut raft_ctx);

    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);
    assert!(fsm.peer.is_election_elapsed_saturated());
    mark_shutdown();
}

#[test]
fn test_uncommitted_log_only_keeps_cold_leader_temp_regular() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;

    start_peer(&mut fsm, &mut raft_ctx);
    let store = fsm.peer.mut_store();
    assert_eq!(store.applied_index(), store.commit_index());
    store.raft_state.last_index += 1;
    fsm.refresh_cold_state(&raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);

    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer_id();
    fsm.refresh_cold_state(&raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);
    mark_shutdown();
}

#[test]
fn test_enable_follower_policy_keeps_leader_regular() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;

    start_peer(&mut fsm, &mut raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);

    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    fsm.refresh_cold_state(&raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);

    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::EnableFollower;
    fsm.refresh_cold_state(&raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Regular);

    fsm.peer.raft_group.raft.state = Follower;
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.refresh_cold_state(&raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);
    mark_shutdown();
}

#[test]
fn test_cold_startup_with_unexpired_raft_lease_enters_temp_regular() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    let mut heartbeat = raft::eraftpb::Message::default();
    heartbeat.set_msg_type(MessageType::MsgHeartbeat);
    heartbeat.set_from(2);
    heartbeat.set_to(fsm.peer_id());
    heartbeat.set_term(fsm.peer.term());
    fsm.peer.step(&mut raft_ctx, heartbeat).unwrap();
    assert_eq!(fsm.peer.leader_id(), 2);
    assert_eq!(fsm.peer.raft_group.raft.election_elapsed, 0);
    assert!(fsm.peer.has_unexpired_vote_lease());

    start_peer(&mut fsm, &mut raft_ctx);

    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);
    assert_eq!(fsm.peer.raft_group.raft.election_elapsed, 0);
    mark_shutdown();
}

#[test]
fn test_cold_startup_with_expired_vote_lease_enters_cold() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    let mut heartbeat = raft::eraftpb::Message::default();
    heartbeat.set_msg_type(MessageType::MsgHeartbeat);
    heartbeat.set_from(2);
    heartbeat.set_to(fsm.peer_id());
    heartbeat.set_term(fsm.peer.term());
    fsm.peer.step(&mut raft_ctx, heartbeat).unwrap();
    fsm.peer.raft_group.raft.election_elapsed = fsm.peer.raft_group.raft.election_timeout();
    assert_eq!(fsm.peer.leader_id(), 2);
    assert!(!fsm.peer.has_unexpired_vote_lease());

    start_peer(&mut fsm, &mut raft_ctx);

    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);
    assert!(fsm.peer.is_election_elapsed_saturated());
    mark_shutdown();
}

#[test]
fn test_cold_leaderless_reads_share_campaign() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));

    for cmd_type in [CmdType::Get, CmdType::Snap, CmdType::ReadIndex] {
        let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
        let req = new_valid_read_request(&fsm, cmd_type);
        fsm.peer.saturate_election_elapsed();
        fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        assert!(matches!(
            handler.pre_propose_raft_command(&req).unwrap_err(),
            Error::NotLeader(1, None)
        ));
        assert!(matches!(
            handler.fsm.peer.raft_group.raft.state,
            PreCandidate | Candidate
        ));
        let message_count = handler.fsm.peer.raft_group.raft.msgs.len();
        assert!(message_count > 0);
        assert!(
            handler
                .fsm
                .cold_leader_probe_task(&handler.ctx.global.cold_store_liveness)
                .is_none()
        );

        let _ = handler.pre_propose_raft_command(&req);
        assert_eq!(handler.fsm.peer.raft_group.raft.msgs.len(), message_count);
    }
    mark_shutdown();
}

#[test]
fn test_invalid_cold_leaderless_get_does_not_start_campaign() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let current_term = fsm.peer.term();
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    let mut stale_term_req = new_valid_read_request(&fsm, CmdType::Get);
    stale_term_req.mut_header().set_term(current_term - 2);
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        handler
            .pre_propose_raft_command(&stale_term_req)
            .unwrap_err(),
        Error::StaleCommand
    ));
    assert_eq!(handler.fsm.peer.raft_group.raft.state, Follower);
    mark_shutdown();
}

#[test]
fn test_cold_get_with_cached_leader_starts_probe() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let req = new_valid_read_request(&fsm, CmdType::Get);
    fsm.peer.insert_peer_cache(new_peer(2, 2));
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        handler.pre_propose_raft_command(&req).unwrap_err(),
        Error::NotLeader(1, Some(_))
    ));
    let task = handler
        .fsm
        .cold_leader_probe_task(&handler.ctx.global.cold_store_liveness)
        .expect("valid cold follower Get should probe the cached leader");
    assert_eq!(task.leader_id, 2);
    assert_eq!(task.campaign_reason, ColdCampaignReason::LeaderUnknown);
    assert_eq!(handler.fsm.peer.raft_group.raft.state, Follower);
    mark_shutdown();
}

#[test]
fn test_cold_tick_probes_confirmed_down_leader_store() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    let transport = MockTransport::new();
    let sent_messages = transport.messages.clone();
    raft_ctx.global.trans = Box::new(transport);
    fsm.peer.insert_peer_cache(new_peer(2, 2));
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![PeerMsg::ColdRegionTick(0)]);
    assert!(sent_messages.lock().unwrap().is_empty());

    let second = 1_000_000_000;
    let grace = Duration::from_secs(10);
    for local_heartbeat in [100, 101] {
        raft_ctx.global.cold_store_liveness.update(
            1,
            grace,
            &[
                pd_store(1, local_heartbeat * second),
                pd_store(2, 80 * second),
                pd_store(3, local_heartbeat * second),
            ],
        );
    }

    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![PeerMsg::ColdRegionTick(0)]);
    assert_eq!(sent_messages.lock().unwrap().len(), 2);
    let task = fsm
        .cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
        .expect("cold tick should probe a leader on a confirmed-down store");
    assert_eq!(task.leader_id, 2);
    assert_eq!(task.campaign_reason, ColdCampaignReason::LeaderStoreDown);

    raft_ctx.global.cold_store_liveness.update(
        1,
        grace,
        &[
            pd_store(1, 102 * second),
            pd_store(2, 102 * second),
            pd_store(3, 102 * second),
        ],
    );
    assert!(
        fsm.cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
            .is_none()
    );
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::ColdLeaderProbeTimeout],
    );
    assert_eq!(fsm.peer.raft_group.raft.state, Follower);
    mark_shutdown();
}

#[test]
fn test_cold_read_timeout_starts_campaign_and_returns_stale() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    raft_ctx.cfg.raft_base_tick_interval = ReadableDuration::millis(1);
    raft_ctx.cfg.raft_election_timeout_ticks = 1;
    fsm.peer.insert_peer_cache(new_peer(2, 2));
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    let (tx, rx) = std::sync::mpsc::channel();
    let callback = Callback::read(Box::new(move |resp| tx.send(resp).unwrap()));
    let req = new_valid_read_request(&fsm, CmdType::ReadIndex);
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).propose_raft_command(
        req,
        TraceContext::default(),
        callback,
        None,
    );
    thread::sleep(Duration::from_millis(2));

    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![PeerMsg::ColdReadIndexTimeout]);

    assert!(matches!(
        fsm.peer.raft_group.raft.state,
        PreCandidate | Candidate
    ));
    assert!(!fsm.peer.has_pending_reads());
    assert!(
        fsm.cold_leader_probe_task(&raft_ctx.global.cold_store_liveness)
            .is_none()
    );
    assert_eq!(fsm.cold_read_timeout_after(&raft_ctx.cfg), None);
    let resp = rx.recv_timeout(TASK_RECV_TIMEOUT).unwrap();
    assert!(resp.response.get_header().get_error().has_stale_command());
    mark_shutdown();
}

#[test]
fn test_cold_peer_state_split_check_moves_temp_regular_back_to_cold() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    raft_ctx.cfg.split_region_check_tick_interval = ReadableDuration::secs(1);
    let region_id = fsm.region_id();
    fsm.ticker.update_peer_ticker(&raft_ctx.cfg, region_id);

    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(fsm.region_id())
        .unwrap();
    assert!(shard.data_all_persisted());
    fsm.peer.pending_merge_state = Some(Default::default());

    fsm.ticker.schedule(PEER_TICK_SPLIT_CHECK);
    tick_peer(&mut fsm, &mut raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);

    fsm.peer.pending_merge_state = None;
    tick_peer(&mut fsm, &mut raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);

    let election_timeout = fsm.peer.raft_group.raft.election_timeout();
    fsm.peer.raft_group.raft.election_elapsed = election_timeout;
    tick_peer(&mut fsm, &mut raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);

    fsm.peer.set_cold_state(ColdPeerState::TempRegular, "test");
    fsm.ticker.schedule(PEER_TICK_SPLIT_CHECK);
    tick_peer(&mut fsm, &mut raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);
    mark_shutdown();
}

#[test]
fn test_cold_candidate_stays_regular() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    fsm.peer.raft_group.raft.pre_vote = false;
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");

    fsm.peer.cold_campaign().unwrap().unwrap();

    assert_eq!(fsm.peer.raft_group.raft.state, Candidate);
    fsm.refresh_cold_state(&raft_ctx);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Regular);
    mark_shutdown();
}

#[test]
fn test_temp_regular_follower_tick_does_not_campaign() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    assert_eq!(fsm.peer.raft_group.raft.state, Follower);
    fsm.peer.set_cold_state(ColdPeerState::TempRegular, "test");

    let raft = &mut fsm.peer.raft_group.raft;
    let election_timeout = raft.election_timeout();
    raft.set_randomized_election_timeout(election_timeout);
    raft.election_elapsed = election_timeout - 1;
    let term = raft.term;

    fsm.ticker.schedule(PEER_TICK_RAFT);
    tick_peer(&mut fsm, &mut raft_ctx);

    let raft = &fsm.peer.raft_group.raft;
    assert_eq!(raft.state, Follower);
    assert_eq!(raft.term, term);
    assert_eq!(raft.election_elapsed, election_timeout);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);
    mark_shutdown();
}

#[test]
fn test_temp_regular_quiescing_leader_skips_raft_tick() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.become_candidate();
    fsm.peer.raft_group.raft.become_leader();
    fsm.peer.raft_group.raft.tick();
    assert_eq!(fsm.peer.raft_group.raft.heartbeat_elapsed(), 1);
    let election_timeout = fsm.peer.raft_group.raft.election_timeout();
    fsm.peer.raft_group.raft.election_elapsed = election_timeout - 1;
    fsm.peer.set_cold_state(ColdPeerState::TempRegular, "test");

    fsm.ticker.schedule(PEER_TICK_RAFT);
    tick_peer(&mut fsm, &mut raft_ctx);

    assert_eq!(fsm.peer.raft_group.raft.state, Leader);
    assert_eq!(fsm.peer.raft_group.raft.election_elapsed, election_timeout);
    assert_eq!(fsm.peer.raft_group.raft.heartbeat_elapsed(), 1);
    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);
    mark_shutdown();
}

#[test]
fn test_temp_regular_leader_with_progress_runs_normal_raft_tick() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.become_candidate();
    fsm.peer.raft_group.raft.become_leader();
    fsm.peer.raft_group.raft.tick();
    assert_eq!(fsm.peer.raft_group.raft.heartbeat_elapsed(), 1);
    fsm.peer.pending_merge_state = Some(Default::default());
    fsm.peer.set_cold_state(ColdPeerState::TempRegular, "test");

    fsm.ticker.schedule(PEER_TICK_RAFT);
    tick_peer(&mut fsm, &mut raft_ctx);

    assert_eq!(fsm.peer.raft_group.raft.state, Leader);
    assert_eq!(fsm.peer.raft_group.raft.heartbeat_elapsed(), 0);
    mark_shutdown();
}

#[test]
fn test_cold_leader_transfer_enters_temp_regular_and_runs_raft_tick() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    fsm.peer.raft_group.raft.become_candidate();
    fsm.peer.raft_group.raft.become_leader();
    fsm.peer.raft_group.raft.tick();
    assert_eq!(fsm.peer.raft_group.raft.heartbeat_elapsed(), 1);
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    fsm.peer.raft_group.raft.lead_transferee = Some(2);
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(2)
        .unwrap()
        .recent_active = true;

    fsm.refresh_cold_state(&raft_ctx);

    assert_eq!(fsm.peer.cold_state(), ColdPeerState::TempRegular);

    fsm.ticker.schedule(PEER_TICK_RAFT);
    tick_peer(&mut fsm, &mut raft_ctx);

    assert_eq!(fsm.peer.raft_group.raft.state, Leader);
    assert_eq!(fsm.peer.raft_group.raft.heartbeat_elapsed(), 0);
    mark_shutdown();
}

#[test]
fn test_cold_tick_obligation_tracks_active_replica_progress() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, _raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.become_candidate();
    fsm.peer.raft_group.raft.become_leader();
    let last_index = fsm.peer.raft_group.raft.raft_log.last_index();
    let committed_index = fsm.peer.raft_group.raft.raft_log.committed;
    assert!(committed_index > 0);
    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = last_index - 1;
        progress.recent_active = true;
    }

    assert!(fsm.peer.has_cold_tick_obligation());

    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = last_index;
        progress.committed_index = committed_index - 1;
    }
    assert!(fsm.peer.has_cold_tick_obligation());

    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(2)
        .unwrap()
        .committed_index = committed_index;
    assert!(!fsm.peer.has_cold_tick_obligation());

    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = last_index - 1;
        progress.committed_index = committed_index - 1;
        progress.recent_active = false;
    }
    assert!(!fsm.peer.has_cold_tick_obligation());

    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(2)
        .unwrap()
        .become_snapshot(last_index);
    assert!(fsm.peer.has_cold_tick_obligation());
    mark_shutdown();
}

#[test]
fn test_obsolete_state_gc_waits_for_initial_flush() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let peer_id = fsm.peer.peer_id();
    let region_id = fsm.peer.region().get_id();
    let old_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    let old_version = old_meta.ver;
    let old_state_keys = [
        rfengine::raft_state_key(old_version),
        rfengine::region_state_key(old_version),
    ];
    for key in &old_state_keys {
        assert!(
            raft_ctx
                .global
                .engines
                .raft
                .get_state(peer_id, key)
                .is_some()
        );
    }

    // Model a merge target whose old version is still needed by restart
    // recovery, but is not represented in rfengine's dependent map.
    {
        let shard_meta = fsm.peer.mut_store().shard_meta.as_mut().unwrap();
        shard_meta.ver += 1;
        shard_meta.parent = Some(Box::new(old_meta));
    }
    assert!(!fsm.peer.get_store().initial_flushed());
    assert!(!raft_ctx.global.engines.raft.has_dependents(region_id));

    raft_ctx.cfg.peer_long_check_interval = raft_ctx.cfg.raft_base_tick_interval;
    fsm.ticker.update_peer_ticker(&raft_ctx.cfg, region_id);
    start_peer(&mut fsm, &mut raft_ctx);
    tick_peer(&mut fsm, &mut raft_ctx);
    for key in &old_state_keys {
        assert!(raft_ctx.raft_wb.get_state(peer_id, key).is_none());
    }

    // Once initial flush removes the parent, the next long-check can delete the
    // old version.
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = None;
    tick_peer(&mut fsm, &mut raft_ctx);
    for key in &old_state_keys {
        assert_eq!(raft_ctx.raft_wb.get_state(peer_id, key), Some(&[][..]));
    }
    mark_shutdown();
}

#[test]
fn test_txn_file_lock_resolve_scheduler_rejects_empty_task() {
    let (scheduler, mut receiver) = tikv_util::worker::dummy_scheduler();
    let resolve_scheduler = TxnFileLockResolveScheduler::new(scheduler);
    let region_id = 42;

    let empty_task = ResolveTxnFileLocksTask {
        tag: PeerTag::default(),
        region_id,
        locks: Vec::new(),
    };
    assert_eq!(
        resolve_scheduler.schedule(empty_task).unwrap(),
        ResolveScheduleOutcome::Empty
    );
    assert!(!resolve_scheduler.is_inflight(region_id));
    assert!(matches!(
        receiver.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    let mut lock = kvproto::kvrpcpb::LockInfo::default();
    lock.set_key(b"key".to_vec());
    lock.set_lock_version(TimeStamp::compose(TimeStamp::physical_now(), 0).into_inner());
    let non_empty_task = ResolveTxnFileLocksTask {
        tag: PeerTag::default(),
        region_id,
        locks: vec![lock],
    };
    assert_eq!(
        resolve_scheduler.schedule(non_empty_task).unwrap(),
        ResolveScheduleOutcome::Scheduled
    );
    assert!(resolve_scheduler.is_inflight(region_id));

    let task = receiver.recv_timeout(TASK_RECV_TIMEOUT).unwrap().unwrap();
    assert_eq!(task.region_id, region_id);
    assert_eq!(task.locks.len(), 1);

    resolve_scheduler.clear(region_id);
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
                crate::raft_router_peer_channel(0).0,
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
    ::test_util::init_log_for_test();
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

    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_check_msg() {
    ::test_util::init_log_for_test();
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_pre_propose_raft_command() {
    ::test_util::init_log_for_test();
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_rejects_data_request() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_witness_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;

    let mut req = RaftCmdRequest::default();
    req.mut_header().set_peer(fsm.peer.peer.clone());
    let mut get = Request::default();
    get.set_cmd_type(CmdType::Get);
    req.mut_requests().push(get);

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        handler.pre_propose_raft_command(&req).unwrap_err(),
        Error::NotLeader(_, None)
    ));

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_suffix_capture_fences_stale_peer_image() {
    ::test_util::init_log_for_test();
    let (mut fsm, _raft_ctx, _tmp_dir) = build_witness_test_env(TestConfig::default());
    let request = WitnessSuffixRequest::capture(&fsm.peer, 1024, 1024)
        .expect("an initialized follower W has a stable empty suffix");
    let engine = fsm.peer.get_store().engines.raft.clone();
    let result = request.clone().fetch(&engine);
    assert!(matches!(result, WitnessSuffixFetch::Complete { .. }));
    assert!(
        request
            .clone()
            .fetch(&engine)
            .into_entries_if_identity_current(&request, &fsm.peer)
            .is_some()
    );

    // The retained result is invalid after a peer incarnation change.
    let stale = request.clone().fetch(&engine);
    fsm.peer.mut_store().fetch_generation = Uuid::new_v4();
    assert!(
        stale
            .into_entries_if_identity_current(&request, &fsm.peer)
            .is_none()
    );

    let request = WitnessSuffixRequest::capture(&fsm.peer, 1024, 1024).unwrap();
    let stale = request.clone().fetch(&engine);
    let version = fsm.peer.region().get_region_epoch().get_version();
    fsm.peer
        .mut_store()
        .region
        .mut_region_epoch()
        .set_version(version + 1);
    assert!(
        stale
            .into_entries_if_identity_current(&request, &fsm.peer)
            .is_none()
    );
    fsm.peer
        .mut_store()
        .region
        .mut_region_epoch()
        .set_version(version);

    let request = WitnessSuffixRequest::capture(&fsm.peer, 1024, 1024).unwrap();
    let stale = request.clone().fetch(&engine);
    fsm.peer.mut_store().raft_state.last_index += 1;
    assert!(
        stale
            .into_entries_if_identity_current(&request, &fsm.peer)
            .is_none()
    );
    fsm.peer.mut_store().raft_state.last_index -= 1;

    let request = WitnessSuffixRequest::capture(&fsm.peer, 1024, 1024).unwrap();
    let stale = request.clone().fetch(&engine);
    fsm.peer.raft_group.raft.term += 1;
    assert!(
        stale
            .into_entries_if_identity_current(&request, &fsm.peer)
            .is_none()
    );
    fsm.peer.raft_group.raft.term -= 1;

    // A runtime cursor that leads the storage cursor cannot define a safe
    // suffix start, even when the storage tip has not changed.
    fsm.peer.preprocessed_index = fsm.peer.get_store().raft_state.last_preprocessed_index + 1;
    assert!(WitnessSuffixRequest::capture(&fsm.peer, 1024, 1024).is_none());

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_owner_post_apply_prepays_and_isolates_control_cursor() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    append_peer(&mut region, 2, 2);
    append_peer(&mut region, 3, 3);
    let (engines, _directory) = new_test_engines_with_io_budget(&region);
    let mut fsm = new_test_peer_fsm(engines.clone(), &region).unwrap();
    let mut raft_ctx = new_test_raft_ctx(engines.clone(), None);
    let owner = Arc::new(StoreDrainOwner::load(&engines.raft).unwrap());
    let store = fsm.peer.get_store();
    let last_index = store.last_index();
    let candidate = DrainOwnerRecord::candidate(
        &region,
        fsm.peer.peer_id(),
        fsm.peer.term(),
        DrainStart {
            data_persisted_index: store.snapshot_index(),
            truncated_index: store.truncated_index(),
            last_index,
        },
        DrainLimits {
            business_bytes: 1024,
            io: OwnerIoLimits {
                uncompressed_bytes: 1 << 20,
                log_entries: 64,
                peer_images: 2,
                // Two cursor writes plus the protected recovery Ready.
                ready_batches: 3,
                manifest_growth_bytes: 1 << 20,
            },
            recovery_io: OwnerIoLimits {
                uncompressed_bytes: 1 << 17,
                log_entries: 16,
                peer_images: 2,
                ready_batches: 1,
                manifest_growth_bytes: 1 << 17,
            },
            full_control_entries: 8,
        },
    )
    .unwrap();
    let owner_id = candidate.id();
    assert_eq!(
        owner.try_select(candidate, &engines.raft).unwrap(),
        DrainSelection::Selected(owner_id)
    );
    raft_ctx.global.witness_drain_owner = Some(owner.clone());
    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    raft_ctx.owner_io_sender = Some(io_sender);
    let pending_truncate = (fsm.peer.term(), last_index);
    fsm.peer.pending_truncate = Some(pending_truncate);

    // An unrelated Store write pending in the loop must get its own task.
    raft_ctx.raft_wb.set_state(2, 2, 0, b"other-peer", b"value");
    let initial_apply_state = fsm.peer.get_store().apply_state();
    let mut entry = Entry::default();
    entry.set_index(last_index + 1);
    entry.set_term(fsm.peer.term());
    fsm.peer.raft_group.raft.raft_log.append(&[entry]);
    fsm.peer.raft_group.raft.raft_log.commit_to(last_index + 1);
    let apply_state = RaftApplyState::new(last_index + 1, fsm.peer.term());
    let apply_result = MsgApplyResult {
        peer_id: fsm.peer.peer_id(),
        apply_generation: 0,
        results: VecDeque::default(),
        apply_state,
        metrics: ApplyMetrics::default(),
        bucket_stat: None,
        encryption_paused_index: None,
    };
    // An unfunded owner image, another peer for the same Region, and Store
    // root state all need a separate owner protocol before they can publish.
    for (peer_id, region_id) in [(1, 1), (4, 1), (0, 0)] {
        raft_ctx
            .raft_wb
            .set_state(peer_id, region_id, 0, b"unfunded-owner", b"value");
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                fsm.peer.post_apply(&mut raft_ctx, &apply_result)
            }))
            .is_err()
        );
        assert_eq!(fsm.peer.get_store().apply_state(), initial_apply_state);
        assert!(io_receiver.try_recv().is_err());
        raft_ctx.raft_wb.clear_peer(peer_id);
    }

    // A heartbeat's empty Ready callback may share the earlier unrelated
    // batch. It allocates no owner IO and must not strand post-apply or seal.
    raft_ctx.persist_readies.push(PersistReady {
        region_id: region.get_id(),
        ready_number: 1,
        peer_id: fsm.peer.peer_id(),
        _commit_idx: last_index,
        raft_messages: vec![],
    });
    raft_ctx.raft_wb_entry_trackers.push(vec![]);
    fsm.peer.post_apply(&mut raft_ctx, &apply_result);
    assert_eq!(fsm.peer.pending_truncate, Some(pending_truncate));
    let ordinary = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    let funded = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    assert!(ordinary.drain_token.is_none());
    assert_eq!(ordinary.readies.len(), 1);
    assert_eq!(ordinary.readies[0].peer_id, fsm.peer.peer_id());
    assert_eq!(
        ordinary.raft_wb.get_state(2, b"other-peer"),
        Some(&b"value"[..])
    );
    assert!(
        ordinary
            .raft_wb
            .get_state(1, WITNESS_APPLY_STATE_KEY)
            .is_none()
    );
    assert!(funded.drain_token.is_some());
    assert_eq!(funded.raft_wb.get_truncated_idx(2), None);
    let expected_cursor = apply_state.marshal();
    assert_eq!(
        funded.raft_wb.get_state(1, WITNESS_APPLY_STATE_KEY),
        Some(expected_cursor.as_ref())
    );
    assert!(io_receiver.try_recv().is_err());

    let progress = DrainReclaimProgress {
        data_persisted_index: last_index,
        control_applied_index: apply_state.applied_index,
        truncated_index: last_index,
        has_parent: false,
        has_dependents: false,
    };
    assert!(!owner.logical_reclaim_ready(owner_id, progress));
    engines.raft.persist(ordinary.raft_wb).unwrap();
    assert!(!owner.logical_reclaim_ready(owner_id, progress));
    engines.raft.persist(funded.raft_wb).unwrap();
    owner.on_persisted(funded.drain_token.unwrap());
    assert_eq!(
        engines.raft.get_state(1, WITNESS_APPLY_STATE_KEY).unwrap(),
        expected_cursor
    );
    assert!(owner.logical_reclaim_ready(owner_id, progress));

    // The next cursor must revoke the previous durable proof before its IO
    // task finishes, and an exhausted budget must fail before memory changes.
    fsm.peer.post_apply(&mut raft_ctx, &apply_result);
    assert!(!owner.logical_reclaim_ready(owner_id, progress));
    let _second = io_receiver.try_recv().unwrap().unwrap();
    let mut failed_result = apply_result;
    failed_result.encryption_paused_index = Some(last_index + 1);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            fsm.peer.post_apply(&mut raft_ctx, &failed_result)
        }))
        .is_err()
    );
    assert_eq!(fsm.peer.encryption_paused_index, None);
    assert_eq!(fsm.peer.get_store().apply_state(), apply_state);
    assert!(!owner.logical_reclaim_ready(owner_id, progress));
    assert!(io_receiver.try_recv().is_err());
    mark_shutdown();
}

#[test]
fn test_recovery_transfer_only_waits_for_target_full_voter() {
    ::test_util::init_log_for_test();
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    append_peer(&mut region, 2, 2);
    let mut learner = new_peer(3, 3);
    learner.set_role(metapb::PeerRole::Learner);
    region.mut_peers().push(learner);
    let target = region.get_peers()[1].clone();
    let (mut fsm, mut raft_ctx, _tmp_dir) =
        build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.r.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    let last_index = fsm.peer.get_store().last_index();
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .become_snapshot(last_index);

    assert_eq!(
        fsm.peer
            .ready_to_transfer_leader(&mut raft_ctx, last_index, &target, false),
        Some("untyped witness transfer")
    );
    assert_eq!(
        fsm.peer
            .ready_to_transfer_leader(&mut raft_ctx, last_index, &target, true),
        None
    );

    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(target.get_id())
        .unwrap()
        .become_snapshot(last_index);
    assert_eq!(
        fsm.peer
            .ready_to_transfer_leader(&mut raft_ctx, last_index, &target, true),
        Some("pending snapshot")
    );

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_normal_transfer_waits_for_unrelated_learner_snapshot() {
    ::test_util::init_log_for_test();
    let mut region = initial_region(1, 1, 1);
    append_peer(&mut region, 2, 2);
    let mut learner = new_peer(3, 3);
    learner.set_role(metapb::PeerRole::Learner);
    region.mut_peers().push(learner);
    let target = region.get_peers()[1].clone();
    let (mut fsm, mut raft_ctx, _tmp_dir) =
        build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.r.state = Leader;
    let last_index = fsm.peer.get_store().last_index();
    fsm.peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(3)
        .unwrap()
        .become_snapshot(last_index);

    assert_eq!(
        fsm.peer
            .ready_to_transfer_leader(&mut raft_ctx, last_index, &target, false),
        Some("pending snapshot")
    );

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_recovery_transfer_reports_durable_log_and_ordered_apply() {
    ::test_util::init_log_for_test();
    let mut region = initial_region(1, 1, 1);
    let mut witness = new_peer(2, 2);
    witness.set_is_witness(true);
    region.mut_peers().push(witness);
    let (mut fsm, _raft_ctx, _tmp_dir) = build_test_env_with_region(TestConfig::default(), region);
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer.raft_group.raft.msgs.clear();
    let persisted = fsm.peer.raft_group.raft.raft_log.persisted;
    let applied = fsm.peer.get_store().applied_index();
    let mut probe = RecoveryTransfer {
        session_id: Uuid::new_v4(),
        epoch: fsm.peer.region().get_region_epoch().clone(),
        last_index: persisted,
        commit_index: applied,
        persisted_index: 0,
        applied_index: 0,
    };
    let mut request = raft_proto::eraftpb::Message::default();
    request.set_msg_type(MessageType::MsgTransferLeader);
    request.set_from(2);
    request.set_to(fsm.peer.peer_id());
    request.set_log_term(fsm.peer.term());

    // Log persistence alone is insufficient when the committed prefix still
    // contains unapplied management commands.
    probe.commit_index = applied + 1;
    request.set_context(probe.encode(RECOVERY_TRANSFER_LEADER_REQUEST_CTX));
    fsm.peer.execute_recovery_transfer(&request);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());
    probe.commit_index = applied;
    probe.last_index = persisted + 1;
    request.set_context(probe.encode(RECOVERY_TRANSFER_LEADER_REQUEST_CTX));
    fsm.peer.execute_recovery_transfer(&request);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());

    probe.last_index = persisted;
    request.set_context(probe.encode(RECOVERY_TRANSFER_LEADER_REQUEST_CTX));
    fsm.peer.execute_recovery_transfer(&request);
    let response = fsm.peer.raft_group.raft.msgs.pop().unwrap();
    let reply =
        RecoveryTransfer::decode(response.get_context(), RECOVERY_TRANSFER_LEADER_REPLY_CTX)
            .unwrap();
    assert_eq!(reply.session_id, probe.session_id);
    assert_eq!(reply.persisted_index, persisted);
    assert_eq!(reply.applied_index, applied);
    assert_eq!(reply.epoch, probe.epoch);

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_recovery_rejects_stale_replies_and_preserves_transfer_timeout() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_witness_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    let last_index = fsm.peer.get_store().last_index();
    let term = fsm.peer.term();
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(last_index, term));
    fsm.peer.raft_group.raft.raft_log.committed = last_index;
    {
        let progress = fsm.peer.raft_group.raft.mut_prs().get_mut(2).unwrap();
        progress.matched = last_index;
        progress.recent_active = true;
    }
    fsm.peer.raft_group.raft.msgs.clear();
    fsm.peer.maybe_transfer_witness_leader(&raft_ctx.cfg);
    let request = fsm
        .peer
        .raft_group
        .raft
        .msgs
        .iter()
        .find(|msg| msg.get_msg_type() == MessageType::MsgTransferLeader)
        .unwrap();
    let mut reply =
        RecoveryTransfer::decode(request.get_context(), RECOVERY_TRANSFER_LEADER_REQUEST_CTX)
            .unwrap();
    reply.persisted_index = last_index;
    reply.applied_index = last_index;
    let mut message = raft_proto::eraftpb::Message::default();
    message.set_msg_type(MessageType::MsgTransferLeader);
    message.set_from(2);
    message.set_to(fsm.peer.peer_id());
    message.set_log_term(term);

    let mut stale = reply.clone();
    stale.session_id = Uuid::new_v4();
    message.set_context(stale.encode(RECOVERY_TRANSFER_LEADER_REPLY_CTX));
    fsm.peer.on_recovery_transfer_reply(&mut raft_ctx, &message);
    assert!(fsm.peer.raft_group.raft.lead_transferee.is_none());
    stale = reply.clone();
    stale.epoch.set_conf_ver(stale.epoch.get_conf_ver() + 1);
    message.set_context(stale.encode(RECOVERY_TRANSFER_LEADER_REPLY_CTX));
    fsm.peer.on_recovery_transfer_reply(&mut raft_ctx, &message);
    assert!(fsm.peer.raft_group.raft.lead_transferee.is_none());
    stale = reply.clone();
    stale.applied_index = last_index - 1;
    message.set_context(stale.encode(RECOVERY_TRANSFER_LEADER_REPLY_CTX));
    fsm.peer.on_recovery_transfer_reply(&mut raft_ctx, &message);
    assert!(fsm.peer.raft_group.raft.lead_transferee.is_none());
    message.set_context(reply.encode(RECOVERY_TRANSFER_LEADER_REPLY_CTX));
    message.set_log_term(term + 1);
    fsm.peer.on_recovery_transfer_reply(&mut raft_ctx, &message);
    assert!(fsm.peer.raft_group.raft.lead_transferee.is_none());

    message.set_log_term(term);
    fsm.peer.on_recovery_transfer_reply(&mut raft_ctx, &message);
    assert_eq!(fsm.peer.raft_group.raft.lead_transferee, Some(2));
    fsm.peer.raft_group.raft.msgs.clear();
    // Neither duplicate replies nor the recovery tick may restart an active
    // raft-rs transfer; otherwise a lost TimeoutNow could stall it forever.
    fsm.peer.on_recovery_transfer_reply(&mut raft_ctx, &message);
    fsm.peer.maybe_transfer_witness_leader(&raft_ctx.cfg);
    assert!(fsm.peer.raft_group.raft.msgs.is_empty());

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_region_disables_cold_for_full_voters() {
    ::test_util::init_log_for_test();
    let mut region = cold_test_region();
    append_peer(&mut region, 2, 2);
    region.mut_peers()[1].set_is_witness(true);
    let (mut fsm, mut raft_ctx, _tmp_dir) =
        build_test_env_with_region(TestConfig::default(), region);
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    for role in [Follower, Leader] {
        fsm.peer.raft_group.raft.r.state = role;
        fsm.peer.saturate_election_elapsed();
        fsm.refresh_cold_state(&raft_ctx);
        assert_eq!(fsm.peer.cold_state(), ColdPeerState::Regular);
    }
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_never_requests_data_timestamp_initialization() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut pd_worker = LazyWorker::new("test-logonly-max-ts");
    let scheduler = pd_worker.scheduler();
    let (mut witness, _ctx, _directory) = build_witness_test_env(TestConfig {
        pd_scheduler: Some(scheduler.clone()),
    });
    let (sender, receiver) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender }));
    let status = &witness.peer.txn_ext.max_ts_sync_status;
    status.store(47, std::sync::atomic::Ordering::SeqCst);
    for role in [Follower, Leader] {
        witness.peer.raft_group.raft.state = role;
        witness.peer.require_updating_max_ts(&scheduler);
        assert_eq!(
            witness
                .peer
                .txn_ext
                .max_ts_sync_status
                .load(std::sync::atomic::Ordering::SeqCst),
            47
        );
    }
    wait_for_task_completion(&scheduler);
    assert!(receiver.try_recv().is_err());

    // A Full follower still requests max_ts after merge. Guarding this by
    // is_data_leader instead of capability would break that existing fence.
    let (mut full, _full_ctx, _full_directory) = build_test_env(TestConfig {
        pd_scheduler: Some(scheduler.clone()),
    });
    for role in [Follower, Leader] {
        full.peer.raft_group.raft.state = role;
        full.peer.require_updating_max_ts(&scheduler);
        let task = receiver.recv_timeout(TASK_RECV_TIMEOUT).unwrap();
        assert!(matches!(task, PdTask::UpdateMaxTimestamp { region_id, .. }
            if region_id == full.peer.region_id));
    }
    mark_shutdown();
}

#[test]
fn test_witness_context_snapshot_rejects_a_leftover_user_shard() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, ctx, _directory) = build_test_env(TestConfig::default());
    let region_id = fsm.region_id();
    let version = ctx
        .global
        .engines
        .kv
        .get_snap_access(region_id)
        .unwrap()
        .get_version();
    crate::store::read::ReadExecutor::get_snapshot(&ctx, region_id, version)
        .expect("a current Full delegate can open its user Shard");
    ctx.global.readers.pin().remove(&region_id);
    assert!(matches!(
        crate::store::read::ReadExecutor::get_snapshot(&ctx, region_id, version),
        Err(Error::RegionNotFound(1, None))
    ));
    // Model stale data independently of capability. The public snapshot
    // executor must reject before opening a Shard, even if one still exists.
    fsm.peer.peer.set_is_witness(true);
    ctx.global.readers.pin().insert(
        region_id,
        crate::store::read::ReadDelegate::from_peer(&fsm.peer),
    );
    assert!(matches!(
        crate::store::read::ReadExecutor::get_snapshot(&ctx, region_id, version),
        Err(Error::NotLeader(1, None))
    ));
    mark_shutdown();
}

#[test]
fn test_witness_leadership_is_not_republished_by_region_observers() {
    use raftstore::coprocessor::{
        BoxRegionChangeObserver, Coprocessor, ObserverContext, RegionChangeEvent,
        RegionChangeObserver,
    };

    #[derive(Clone)]
    struct CaptureObserver(Arc<std::sync::Mutex<Vec<(raft::StateRole, Option<u64>)>>>);

    impl Coprocessor for CaptureObserver {}

    impl RegionChangeObserver for CaptureObserver {
        fn on_region_changed(
            &self,
            _: &mut ObserverContext<'_>,
            event: RegionChangeEvent,
            role: raft::StateRole,
        ) {
            let leader = match event {
                RegionChangeEvent::UpdateLeader(leader) => Some(leader),
                _ => None,
            };
            self.0.lock().unwrap().push((role, leader));
        }
    }

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    for (local_witness, role, leader, remote_witness, data_role, data_leader) in [
        (true, Leader, 1, false, Follower, raft::INVALID_ID),
        (false, Leader, 1, false, Leader, 1),
        (false, Follower, 2, true, Follower, raft::INVALID_ID),
        (false, Follower, 2, false, Follower, 2),
    ] {
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(local_witness);
        append_peer(&mut region, 2, 2);
        region.mut_peers()[1].set_is_witness(remote_witness);
        append_peer(&mut region, 3, 3);
        let (mut fsm, mut ctx, _directory) =
            build_test_env_with_region(TestConfig::default(), region.clone());
        fsm.peer.raft_group.raft.state = role;
        fsm.peer.raft_group.raft.leader_id = leader;
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        ctx.global
            .coprocessor_host
            .registry
            .register_region_change_observer(
                1,
                BoxRegionChangeObserver::new(CaptureObserver(events.clone())),
            );

        // Metadata updates run after the initial role notification. They
        // must not reintroduce temporary W leadership into data observers.
        let mut reader = crate::store::read::ReadDelegate::from_peer(&fsm.peer)
            .as_ref()
            .clone_for_update();
        fsm.peer.set_region(
            &ctx.global.coprocessor_host,
            &mut reader,
            region,
            RegionChangeReason::ChangePeer,
        );
        assert_eq!(events.lock().unwrap().as_slice(), &[(data_role, None)]);
        events.lock().unwrap().clear();
        ctx.global
            .readers
            .pin()
            .insert(fsm.region_id(), Arc::new(reader));

        // The continuous Ready notification carries a leader ID separately
        // from its role; a Full follower must also mask a W leader hint.
        fsm.peer.handle_raft_ready(&mut ctx, None);
        assert!(
            events
                .lock()
                .unwrap()
                .contains(&(data_role, Some(data_leader)))
        );
        assert_eq!(fsm.peer.get_role(), role);
        assert_eq!(fsm.peer.leader_id(), leader);
    }
    mark_shutdown();
}

#[test]
fn test_split_child_inherits_witness_capability() {
    let mut region = initial_region(1, 1, 1);
    append_peer(&mut region, 2, 2);
    region.mut_peers()[1].set_is_witness(true);

    let mut split = SplitRequest::default();
    split.set_split_key(b"m".to_vec());
    split.set_new_region_id(2);
    split.set_new_peer_ids(vec![3, 4]);
    let mut splits = BatchSplitRequest::default();
    splits.mut_requests().push(split);

    let regions = split_gen_new_region_metas(1, &region, &splits).unwrap();
    let child = regions.iter().find(|region| region.get_id() == 2).unwrap();
    assert!(!child.get_peers()[0].get_is_witness());
    assert!(child.get_peers()[1].get_is_witness());
}

#[test]
fn test_removed_snapshot_target_is_fenced_before_build_and_after_persist() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut context, _directory) = build_witness_test_env(TestConfig::default());
    let transport = MockTransport::new();
    context.global.trans = Box::new(transport.clone());
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    let index = fsm.peer.get_store().last_index();
    let mut current = fsm.peer.region().clone();
    current.set_peers(
        vec![
            current.get_peers()[0].clone(),
            current.get_peers()[2].clone(),
        ]
        .into(),
    );
    current.mut_region_epoch().set_conf_ver(2);
    fsm.peer.mut_store().preprocessed_region = Some(current);
    for target in [2, 3] {
        fsm.peer
            .raft_group
            .raft
            .mut_prs()
            .get_mut(target)
            .unwrap()
            .become_snapshot(index);
    }
    let snapshot = |target: u64| {
        let mut message = raft::eraftpb::Message::default();
        message.set_msg_type(MessageType::MsgSnapshot);
        message.set_from(1);
        message.set_to(target);
        message.set_term(fsm.peer.term());
        message.mut_snapshot().mut_metadata().set_index(index);
        message
    };
    let removed = snapshot(2);
    let retained = snapshot(3);
    let mut delayed = RaftMessage::default();
    delayed.set_region_id(1);
    delayed.set_to_peer(new_peer(2, 2));
    delayed.set_message(removed.clone());
    let persisted = PersistReady {
        region_id: 1,
        peer_id: 1,
        ready_number: 0,
        _commit_idx: index,
        raft_messages: vec![delayed],
    };
    // Raft still has the old target in Snapshot state: membership fencing
    // must work before the delayed configuration-apply callback runs.
    handle_peer_msgs(&mut fsm, &mut context, vec![PeerMsg::Persisted(persisted)]);
    assert!(transport.messages.lock().unwrap().is_empty());
    let messages = fsm
        .peer
        .build_raft_messages(&mut context, vec![removed, retained]);
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].get_to_peer().get_id(), 3);
    mark_shutdown();
}

#[test]
fn test_witness_snapshot_targets_and_metadata_persistence() {
    ::test_util::init_log_for_test();
    let mut region = initial_region(1, 1, 1);
    region.mut_peers()[0].set_is_witness(true);
    let mut learner = new_peer(2, 2);
    learner.set_role(metapb::PeerRole::Learner);
    region.mut_peers().push(learner);
    region.mut_peers().push(new_peer(3, 3));
    let (mut fsm, mut raft_ctx, _tmp_dir) =
        build_test_env_with_region(TestConfig::default(), region);

    // Data learners and unknown peers cannot receive recovery snapshots from W.
    for peer_id in [2, 99] {
        assert!(matches!(
            raft::Storage::snapshot(fsm.peer.get_store(), 0, peer_id),
            Err(raft::Error::Store(
                raft::StorageError::SnapshotTemporarilyUnavailable
            ))
        ));
    }
    let store = fsm.peer.mut_store();
    let meta = store.shard_meta.as_mut().unwrap();
    // Metadata can be newer than the file boundary. Snapshot index must stay
    // at data_sequence, never at the ChangeSet or control apply index.
    meta.seq += 10;
    let data_index = meta.data_sequence;
    let snap = raft::Storage::snapshot(store, 0, 3).unwrap();
    assert_eq!(snap.get_metadata().get_index(), data_index);
    let (snapshot_region, cs) = decode_snap_data(snap.get_data()).unwrap();
    assert_eq!(snap.get_data(), encode_snap_data(&snapshot_region, &cs));
    assert_eq!(cs.get_snapshot().get_data_sequence(), data_index);
    assert!(cs.get_sequence() > data_index);

    // Processing Ready may update ShardMeta before its IO batch finishes.
    fsm.peer.raft_group.raft.r.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    fsm.peer.handle_raft_ready(&mut raft_ctx, None);
    assert_eq!(fsm.peer.get_store().witness_gc_limit(), None);
    let ready_number = raft_ctx.persist_readies.last().unwrap().ready_number;
    assert!(matches!(
        raft::Storage::snapshot(fsm.peer.get_store(), 0, 3),
        Err(raft::Error::Store(
            raft::StorageError::SnapshotTemporarilyUnavailable
        ))
    ));
    fsm.peer.mut_store().on_persist_ready(ready_number - 1);
    raft::Storage::snapshot(fsm.peer.get_store(), 0, 3).unwrap_err();
    fsm.peer.on_persist_ready(&mut raft_ctx, ready_number);
    assert!(fsm.peer.get_store().witness_gc_limit().is_some());
    raft::Storage::snapshot(fsm.peer.get_store(), 0, 3).unwrap();
    // request_index and unresolved initial flush still use the existing checks.
    raft::Storage::snapshot(fsm.peer.get_store(), data_index + 1, 3).unwrap_err();
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = Some(Box::new(ShardMeta::default()));
    raft::Storage::snapshot(fsm.peer.get_store(), 0, 3).unwrap_err();
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = None;
    // A baseline below first_index - 1 cannot bridge the missing log range.
    let term = fsm.peer.get_store().snapshot_term();
    fsm.peer
        .mut_store()
        .truncate_raft_log(&mut raft_ctx.raft_wb, data_index + 1, term);
    raft::Storage::snapshot(fsm.peer.get_store(), 0, 3).unwrap_err();

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_propose_raft_command() {
    ::test_util::init_log_for_test();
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_encryption_pause_drops_append_without_appending() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    fsm.peer.raft_group.raft.state = Leader;
    let paused_index = fsm.peer.get_store().applied_index() + 1;
    let apply_result = MsgApplyResult {
        peer_id: fsm.peer.peer_id(),
        apply_generation: 0,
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

// Waits for the PD task to be processed.
fn wait_for_task_completion(pd_scheduler: &tikv_util::worker::Scheduler<PdTask>) {
    for _ in 0..10 {
        if !pd_scheduler.is_busy() {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(!pd_scheduler.is_busy());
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

// A test PD runner that captures the scheduled task for assertions.
struct CapturePdTaskRunner {
    sender: tikv_util::mpsc::Sender<PdTask>,
}

impl tikv_util::worker::Runnable for CapturePdTaskRunner {
    type Task = PdTask;

    fn run(&mut self, task: Self::Task) {
        self.sender.send(task).unwrap()
    }
}

#[test]
fn test_cold_heartbeat_reports_only_pd_down_peers() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, raft_ctx, _tmp_dir) = build_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));

    let grace = Duration::from_secs(1);
    raft_ctx.global.cold_store_liveness.update(
        1,
        grace,
        &[
            pd_store(1, 4_000_000_000),
            pd_store(2, 1_000_000_000),
            pd_store(3, 4_000_000_000),
        ],
    );
    raft_ctx.global.cold_store_liveness.update(
        1,
        grace,
        &[
            pd_store(1, 5_000_000_000),
            pd_store(2, 1_000_000_000),
            pd_store(3, 5_000_000_000),
        ],
    );
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    fsm.peer.heartbeat_pd(&raft_ctx, false);

    wait_for_task_completion(&pd_scheduler);
    let task = rx
        .recv_timeout(TASK_RECV_TIMEOUT)
        .expect("expected region heartbeat task");
    let PdTask::Heartbeat(task) = task else {
        panic!("expected region heartbeat task");
    };
    assert_eq!(task.down_peers.len(), 1);
    assert_eq!(task.down_peers[0].get_peer().get_store_id(), 2);
    assert_eq!(fsm.peer.down_peer_ids, vec![2]);
    mark_shutdown();
}

#[test]
fn test_recovery_heartbeat_distinguishes_unknown_current_and_historical_sizes() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut worker = LazyWorker::new("recovery-status-pd");
    let (sender, receiver) = tikv_util::mpsc::unbounded();
    assert!(worker.start(CapturePdTaskRunner { sender }));
    let (mut full, mut full_context, _full_directory) = build_test_env(TestConfig {
        pd_scheduler: Some(worker.scheduler()),
    });
    full.peer.raft_group.raft.state = Leader;
    full.peer.raft_group.raft.term = full.peer.get_store().applied_index_term();
    let heartbeat = |fsm: &mut PeerFsm, context: &RaftContext| {
        fsm.peer.heartbeat_pd(context, false);
        let PdTask::Heartbeat(task) = receiver.recv_timeout(TASK_RECV_TIMEOUT).unwrap() else {
            panic!("expected recovery heartbeat");
        };
        task
    };
    let unknown = heartbeat(&mut full, &full_context);
    assert_eq!(
        unknown.recovery_status.get_size_source(),
        kvproto::pdpb::RegionSizeSource::SizeUnknown
    );
    assert!(unknown.recovery_status.get_data_service_ready());
    assert_eq!(unknown.approximate_size, 0);

    // The first real Shard sample makes even an empty Region explicitly known.
    full_context.cfg.split_region_check_tick_interval = ReadableDuration::millis(1);
    full.ticker
        .update_peer_ticker(&full_context.cfg, full.region_id());
    full.ticker.schedule(PEER_TICK_SPLIT_CHECK);
    tick_peer(&mut full, &mut full_context);
    let current = heartbeat(&mut full, &full_context);
    assert_eq!(
        current.recovery_status.get_size_source(),
        kvproto::pdpb::RegionSizeSource::SizeCurrent
    );
    assert!(current.approximate_size > 0);
    full.peer.peer_stat.approximate_size = 123;
    full.peer.peer_stat.approximate_keys = 29;
    let mut change = kvengine::new_change_set(
        full.region_id(),
        full.peer.region().get_region_epoch().get_version(),
    );
    change.mut_flush().set_version(RAFT_INIT_LOG_INDEX + 1);
    full.peer.attach_region_size(&mut change);

    let (mut witness, mut witness_context, _witness_directory) =
        build_witness_test_env(TestConfig {
            pd_scheduler: Some(worker.scheduler()),
        });
    witness_context
        .global
        .engines
        .kv
        .remove_shard(witness.region_id());
    witness.peer.raft_group.raft.state = Leader;
    witness.peer.raft_group.raft.term = witness.peer.get_store().applied_index_term();
    let unknown = heartbeat(&mut witness, &witness_context);
    assert_eq!(
        unknown.recovery_status.get_state(),
        kvproto::pdpb::RegionRecoveryState::RecoveringLeader
    );
    assert_eq!(
        unknown.recovery_status.get_size_source(),
        kvproto::pdpb::RegionSizeSource::SizeUnknown
    );
    assert!(!unknown.recovery_status.get_data_service_ready());

    // Only committed ChangeSet preprocessing publishes the Full observation.
    let mut builder = CustomBuilder::new();
    builder.set_change_set(&change);
    let mut entry = Entry::default();
    entry.set_index(RAFT_INIT_LOG_INDEX + 1);
    entry.set_term(witness.peer.term());
    {
        let mut context = PreprocessContext::from_raft_context(&mut witness_context);
        assert!(matches!(
            PreprocessRef::from_peer(&mut witness.peer).preprocess_change_set(
                &mut context,
                &entry,
                &builder.build()
            ),
            PreprocessResult::Ok
        ));
        let batch = std::mem::take(context.raft_wb);
        context.raft.write(batch).unwrap();
    }
    let metadata =
        load_engine_meta(&witness_context.global.engines.raft, 1, witness.peer_id()).unwrap();
    witness.peer.mut_store().shard_meta = Some(metadata);
    assert!(
        witness_context
            .global
            .engines
            .kv
            .get_shard(witness.region_id())
            .is_none()
    );
    let historical = heartbeat(&mut witness, &witness_context);
    assert_eq!(
        historical.recovery_status.get_size_source(),
        kvproto::pdpb::RegionSizeSource::SizeHistorical
    );
    assert!(!historical.recovery_status.get_data_service_ready());
    assert_eq!(historical.approximate_size, 123);
    assert_eq!(historical.approximate_keys, 29);

    // Starting a real typed recovery probe reports its target and session.
    let last = witness.peer.get_store().last_index();
    witness.peer.raft_group.raft.leader_id = witness.peer_id();
    witness
        .peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(2)
        .unwrap()
        .matched = last;
    witness
        .peer
        .raft_group
        .raft
        .mut_prs()
        .get_mut(2)
        .unwrap()
        .recent_active = true;
    witness
        .peer
        .maybe_transfer_witness_leader(&witness_context.cfg);
    let recovering = heartbeat(&mut witness, &witness_context);
    assert_eq!(recovering.recovery_status.get_target_peer_id(), 2);
    assert_eq!(recovering.recovery_status.get_session_id().len(), 16);

    // Range changes invalidate an inherited sample, and stale sessions disappear.
    let mut region = witness.peer.region().clone();
    region.mut_region_epoch().version += 1;
    witness.peer.mut_store().set_region(region);
    let changed = heartbeat(&mut witness, &witness_context);
    assert_eq!(
        changed.recovery_status.get_size_source(),
        kvproto::pdpb::RegionSizeSource::SizeUnknown
    );
    assert_eq!(changed.recovery_status.get_target_peer_id(), 0);
    assert!(changed.recovery_status.get_session_id().is_empty());
    assert_eq!(changed.approximate_size, 0);
    full.peer.mut_store().snap_state = SnapState::Applying;
    assert!(
        !heartbeat(&mut full, &full_context)
            .recovery_status
            .get_data_service_ready()
    );
    mark_shutdown();
}

#[test]
fn test_region_meta_change_heartbeats_before_entering_cold() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));

    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.leader_id = fsm.peer_id();
    fsm.peer.saturate_election_elapsed();
    let mut region = fsm.peer.region().clone();
    region.mut_region_epoch().conf_ver += 1;
    let mut store_meta = StoreMeta::new(0);
    store_meta.cop_host = Some(CoprocessorHost::default());
    store_meta.set_region(region, &mut fsm.peer, RegionChangeReason::ChangePeer);
    fsm.refresh_cold_state(&raft_ctx);

    assert_eq!(fsm.peer.cold_state(), ColdPeerState::Cold);
    assert!(matches!(
        rx.recv_timeout(TASK_RECV_TIMEOUT).unwrap(),
        PdTask::Heartbeat(task) if task.region.get_id() == fsm.region_id()
    ));

    fsm.peer.set_cold_state(ColdPeerState::TempRegular, "test");
    fsm.refresh_cold_state(&raft_ctx);
    wait_for_task_completion(&pd_scheduler);
    assert!(rx.try_recv().is_err());
    mark_shutdown();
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
fn test_split_source_schedules_expected_reason() {
    ::test_util::init_log_for_test();

    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));

    fsm.peer.raft_group.raft.state = Leader;
    let region = fsm.peer.region().clone();
    let cases = [
        (SplitSource::Load, SplitReason::Load),
        (SplitSource::Schema, SplitReason::Admin),
        (SplitSource::Pd("test"), SplitReason::Admin),
        (
            SplitSource::Peer("127.0.0.1:20160".to_owned()),
            SplitReason::Admin,
        ),
    ];

    for (source, expected_reason) in cases {
        let msg = PeerMsg::CasualMessage(CasualMessage::SplitRegion {
            region_epoch: region.get_region_epoch().clone(),
            split_keys: vec![encode_bytes(b"k1")],
            callback: Callback::None,
            source,
        });

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let mut msgs = vec![Box::new(msg)];
        handler.handle_msgs(&mut msgs);

        wait_for_task_completion(&pd_scheduler);
        let task = rx
            .recv_timeout(TASK_RECV_TIMEOUT)
            .expect("expected split task scheduled");
        match task {
            PdTask::AskBatchSplit {
                region,
                peer,
                reason,
                ..
            } => {
                assert_eq!(region, *fsm.peer.region());
                assert_eq!(peer, fsm.peer.peer);
                assert_eq!(reason, expected_reason);
            }
            other => panic!("expected AskBatchSplit task, got {}", other),
        }
    }

    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_load_split_revalidates_current_peer_state() {
    let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    ::test_util::init_log_for_test();

    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let mut current_region = initial_region(1, 1, 101);
    append_peer(&mut current_region, 2, 2);
    append_peer(&mut current_region, 3, 3);
    set_region_epoch(&mut current_region, 2, 2);
    let current_peer = current_region.get_peers()[0].clone();
    let mut stale_epoch = current_region.get_region_epoch().clone();
    stale_epoch.set_version(1);

    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler.clone()),
        },
        current_region.clone(),
    );
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));

    // The routed message contains no sampled peer identity, so the current FSM
    // peer must be used for the PD task.
    fsm.peer.raft_group.raft.state = Leader;

    let new_load_split = |epoch| {
        PeerMsg::CasualMessage(CasualMessage::SplitRegion {
            region_epoch: epoch,
            split_keys: vec![encode_bytes(b"k1")],
            callback: Callback::None,
            source: SplitSource::Load,
        })
    };
    let failed_before = LOAD_BASE_SPLIT_EVENT.split_failed.get();
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![new_load_split(current_region.get_region_epoch().clone())],
    );
    wait_for_task_completion(&pd_scheduler);
    match rx.recv_timeout(TASK_RECV_TIMEOUT).unwrap() {
        PdTask::AskBatchSplit {
            region,
            peer,
            reason,
            ..
        } => {
            assert_eq!(region, current_region);
            assert_eq!(peer, current_peer);
            assert_eq!(reason, SplitReason::Load);
        }
        other => panic!("expected AskBatchSplit task, got {}", other),
    }
    assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before);

    fsm.peer.raft_group.raft.state = Follower;
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![new_load_split(current_region.get_region_epoch().clone())],
    );
    wait_for_task_completion(&pd_scheduler);
    assert!(rx.try_recv().is_err());
    assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before + 1);

    fsm.peer.raft_group.raft.state = Leader;
    handle_peer_msgs(&mut fsm, &mut raft_ctx, vec![new_load_split(stale_epoch)]);
    wait_for_task_completion(&pd_scheduler);
    assert!(rx.try_recv().is_err());
    assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before + 2);

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_only_load_split_rejects_out_of_region_keys_early() {
    let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    ::test_util::init_log_for_test();

    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });
    let (tx, rx) = tikv_util::mpsc::unbounded();
    assert!(pd_worker.start(CapturePdTaskRunner { sender: tx }));

    fsm.peer.raft_group.raft.state = Leader;
    let mut region = fsm.peer.region().clone();
    region.set_start_key(encode_bytes(b"b"));
    region.set_end_key(encode_bytes(b"y"));
    fsm.peer.mut_store().set_region(region.clone());

    let load_msg = PeerMsg::CasualMessage(CasualMessage::SplitRegion {
        region_epoch: region.get_region_epoch().clone(),
        split_keys: vec![encode_bytes(b"z")],
        callback: Callback::None,
        source: SplitSource::Load,
    });
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.handle_msgs(&mut vec![Box::new(load_msg)]);
    wait_for_task_completion(&pd_scheduler);
    assert!(rx.try_recv().is_err());

    let schema_msg = PeerMsg::CasualMessage(CasualMessage::SplitRegion {
        region_epoch: region.get_region_epoch().clone(),
        split_keys: vec![encode_bytes(b"k"), encode_bytes(b"z")],
        callback: Callback::None,
        source: SplitSource::Schema,
    });
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.handle_msgs(&mut vec![Box::new(schema_msg)]);
    wait_for_task_completion(&pd_scheduler);
    assert!(matches!(
        rx.recv_timeout(TASK_RECV_TIMEOUT),
        Ok(PdTask::AskBatchSplit { .. })
    ));

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_rotation_encryption_meta_request_checks_conf_ver() {
    ::test_util::init_log_for_test();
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_non_rotation_engine_meta_request_keeps_default_epoch_behavior() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;

    let mut req = build_engine_meta_change_request(&fsm, "test-non-encryption-meta");
    let current_conf_ver = req.get_header().get_region_epoch().get_conf_ver();
    req.mut_header()
        .mut_region_epoch()
        .set_conf_ver(current_conf_ver + 1);

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.pre_propose_raft_command(&req).unwrap();
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_half_split_region() {
    ::test_util::init_log_for_test();

    let mut pd_worker = LazyWorker::new("test-pd-worker");
    let pd_scheduler = pd_worker.scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler.clone()),
    });
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();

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
            SplitSource::Pd("test"),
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
            SplitSource::Pd("test"),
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
            SplitSource::Pd("test"),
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
            encode_bytes(b"k0"),
            encode_bytes(b"k1"),
            encode_bytes(b"k2"),
            encode_bytes(b"k3"),
        ];
        bucket_stats.meta = Arc::new(meta);

        fsm.peer.buckets = Some(bucket_stats);
        fsm.peer.mut_store().shard_meta = Some(base_meta.clone());

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            SplitSource::Pd("test"),
        );

        // A split key is found,
        wait_for_task_completion(&pd_scheduler);
        rx.recv_timeout(TASK_RECV_TIMEOUT)
            .expect("expected split task scheduled");
        assert_eq!(rx.len(), 0, "expected only one PD split task");
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Old txn file lock => PD split skipped
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut bucket_stats = pd_client::BucketStat::default();
        let mut meta = pd_client::BucketMeta::default();
        meta.keys = vec![
            encode_bytes(b"k0"),
            encode_bytes(b"k1"),
            encode_bytes(b"k2"),
            encode_bytes(b"k3"),
        ];
        bucket_stats.meta = Arc::new(meta);

        fsm.peer.buckets = Some(bucket_stats);
        let old_start_ts = TimeStamp::compose(TimeStamp::physical_now() - 5_000, 0);
        set_txn_file_lock(
            &mut fsm,
            &base_meta,
            old_start_ts,
            make_txn_file_lock(old_start_ts),
        );

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            SplitSource::Pd("test"),
        );

        wait_for_task_completion(&pd_scheduler);
        assert_eq!(rx.len(), 0, "expected PD split to be skipped");
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Threshold 0 still skips PD split
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            SplitSource::Pd("test"),
        );

        wait_for_task_completion(&pd_scheduler);
        assert_eq!(rx.len(), 0, "expected PD split to stay skipped");
    }

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: Young txn file lock => PD split skipped
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let young_start_ts = TimeStamp::compose(TimeStamp::physical_now(), 0);
        set_txn_file_lock(
            &mut fsm,
            &base_meta,
            young_start_ts,
            make_txn_file_lock(young_start_ts),
        );

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.on_schedule_half_split_region(
            region.get_region_epoch().clone(),
            CheckPolicy::Usekey,
            SplitSource::Pd("test"),
        );

        wait_for_task_completion(&pd_scheduler);
        assert_eq!(rx.len(), 0, "expected PD split to stay skipped");
    }

    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_maintenance_tick_active_resolve_schedules_only_old_locks_and_uses_region_start_key() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let (resolve_scheduler, mut resolve_receiver) = install_resolve_scheduler(&mut raft_ctx);
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(1);
    raft_ctx.cfg.maintenance_tick_interval = ReadableDuration::secs(1);
    fsm.peer.raft_group.raft.state = Leader;
    let mut region = fsm.peer.region().clone();
    region.set_start_key(encode_bytes(b"tick-start"));
    fsm.peer.mut_store().set_region(region.clone());
    let old_start_ts = TimeStamp::compose(TimeStamp::physical_now() - 5_000, 0);
    let young_start_ts = TimeStamp::compose(TimeStamp::physical_now(), 0);
    set_txn_file_locks(
        &mut fsm,
        &base_meta,
        &[
            (old_start_ts, make_txn_file_lock(old_start_ts)),
            (young_start_ts, make_txn_file_lock(young_start_ts)),
        ],
    );

    start_peer(&mut fsm, &mut raft_ctx);
    tick_peer(&mut fsm, &mut raft_ctx);

    let task = resolve_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(task.region_id, region.get_id());
    assert_eq!(task.locks.len(), 1);
    assert_eq!(task.locks[0].get_key(), b"tick-start");
    assert_eq!(task.locks[0].get_lock_version(), old_start_ts.into_inner());
    resolve_scheduler.clear(region.get_id());

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_maintenance_tick_active_resolve_runs_in_import_mode_and_supports_empty_start_key() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let (resolve_scheduler, mut resolve_receiver) = install_resolve_scheduler(&mut raft_ctx);
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(1);
    raft_ctx.cfg.maintenance_tick_interval = ReadableDuration::secs(1);

    fsm.peer.raft_group.raft.state = Leader;
    let old_start_ts = TimeStamp::compose(TimeStamp::physical_now() - 5_000, 0);
    set_txn_file_lock(
        &mut fsm,
        &base_meta,
        old_start_ts,
        make_txn_file_lock(old_start_ts),
    );
    raft_ctx.global.importer.enter_import_mode().unwrap();

    start_peer(&mut fsm, &mut raft_ctx);
    tick_peer(&mut fsm, &mut raft_ctx);

    let task = resolve_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(task.region_id, fsm.peer.region().get_id());
    assert_eq!(task.locks.len(), 1);
    assert!(task.locks[0].get_key().is_empty());
    resolve_scheduler.clear(fsm.peer.region().get_id());
    raft_ctx.global.importer.enter_normal_mode().unwrap();

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_maintenance_tick_active_resolve_skips_without_eligible_work() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let (_resolve_scheduler, mut resolve_receiver) = install_resolve_scheduler(&mut raft_ctx);
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(1);
    raft_ctx.cfg.maintenance_tick_interval = ReadableDuration::secs(1);

    fsm.peer.raft_group.raft.state = Leader;
    start_peer(&mut fsm, &mut raft_ctx);

    tick_peer(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        resolve_receiver.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    let young_start_ts = TimeStamp::compose(TimeStamp::physical_now(), 0);
    set_txn_file_lock(
        &mut fsm,
        &base_meta,
        young_start_ts,
        make_txn_file_lock(young_start_ts),
    );
    tick_peer(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        resolve_receiver.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    let old_start_ts = TimeStamp::compose(TimeStamp::physical_now() - 5_000, 0);
    set_txn_file_lock(
        &mut fsm,
        &base_meta,
        old_start_ts,
        make_txn_file_lock(old_start_ts),
    );
    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(0);
    tick_peer(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        resolve_receiver.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(1);
    fsm.peer.raft_group.raft.state = Follower;
    tick_peer(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        resolve_receiver.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_maintenance_tick_active_resolve_retries_after_region_returns_to_ready() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let (resolve_scheduler, mut resolve_receiver) = install_resolve_scheduler(&mut raft_ctx);
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(1);
    raft_ctx.cfg.maintenance_tick_interval = ReadableDuration::secs(1);

    fsm.peer.raft_group.raft.state = Leader;
    let old_start_ts = TimeStamp::compose(TimeStamp::physical_now() - 5_000, 0);
    set_txn_file_lock(
        &mut fsm,
        &base_meta,
        old_start_ts,
        make_txn_file_lock(old_start_ts),
    );

    let region = fsm.peer.region().clone();
    start_peer(&mut fsm, &mut raft_ctx);
    tick_peer(&mut fsm, &mut raft_ctx);
    let first_task = resolve_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(first_task.region_id, region.get_id());

    let guard = resolve_scheduler.attempt_guard(region.get_id());
    tick_peer(&mut fsm, &mut raft_ctx);
    assert!(matches!(
        resolve_receiver.recv_timeout(Duration::from_millis(50)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));

    drop(guard);
    assert_eq!(
        resolve_scheduler.check(region.get_id()),
        ResolveScheduleCheck::Ready
    );

    tick_peer(&mut fsm, &mut raft_ctx);
    let second_task = resolve_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(second_task.region_id, region.get_id());
    resolve_scheduler.clear(region.get_id());

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_follower_maintenance_tick_still_emits_apply_maintenance_without_active_resolve() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let (_resolve_scheduler, mut resolve_receiver) = install_resolve_scheduler(&mut raft_ctx);
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    raft_ctx.cfg.txn_file_lock_active_resolve.threshold = ReadableDuration::secs(1);
    raft_ctx.cfg.maintenance_tick_interval = ReadableDuration::secs(1);

    fsm.peer.raft_group.raft.state = Follower;
    let old_start_ts = TimeStamp::compose(TimeStamp::physical_now() - 5_000, 0);
    set_txn_file_lock(
        &mut fsm,
        &base_meta,
        old_start_ts,
        make_txn_file_lock(old_start_ts),
    );

    start_peer(&mut fsm, &mut raft_ctx);
    tick_peer(&mut fsm, &mut raft_ctx);

    assert!(matches!(
        resolve_receiver.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    ));
    assert_eq!(raft_ctx.apply_msgs.msgs.len(), 1);
    assert!(matches!(
        raft_ctx.apply_msgs.msgs.pop(),
        Some(ApplyMsg::Maintenance { region_id }) if region_id == fsm.peer.region().get_id()
    ));

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_serialize_encryption_meta_proposals() {
    ::test_util::init_log_for_test();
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
        apply_generation: 0,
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

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_reject_merge_when_pending_encryption_meta_change() {
    ::test_util::init_log_for_test();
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

        let mut baseline = initial_change_set(
            source_region.get_id(),
            source_region.get_region_epoch().get_version(),
        )
        .change_set;
        baseline.mut_snapshot().set_outer_start(b"k00000".to_vec());
        baseline.mut_snapshot().set_outer_end(b"k00001".to_vec());
        let mut cm = CommitMergeRequest::default();
        cm.set_commit(RAFT_INIT_LOG_INDEX);
        cm.set_source_meta(baseline.write_to_bytes().unwrap());
        cm.set_source(source_region);

        let mut admin_req = AdminRequest::default();
        admin_req.set_cmd_type(AdminCmdType::CommitMerge);
        admin_req.set_commit_merge(cm);

        let mut req = RaftCmdRequest::default();
        req.set_admin_request(admin_req);

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        handler.check_merge_proposal(&req, None).unwrap();
    }

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_validate_split_region() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let base_meta = fsm.peer.get_store().shard_meta.as_ref().unwrap().clone();
    let valid_epoch = fsm.peer.region().get_region_epoch().clone();
    let valid_split_keys = vec![encode_bytes(b"valid_key")];
    let mut split_key_with_trailing_bytes = encode_bytes(b"valid_key");
    split_key_with_trailing_bytes.push(0);

    // ─────────────────────────────────────────────────────────────────────────────
    // SCENARIO: invalid split_keys
    // ─────────────────────────────────────────────────────────────────────────────
    {
        let cases = vec![
            // (split_keys, expected_err_string)
            (vec![], "no split key is specified"),
            (vec![vec![]], "split key should not be empty"),
            (vec![b"\xFF\x00".to_vec()], "split key decode failed"),
            (
                vec![split_key_with_trailing_bytes],
                "split key decode failed",
            ),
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
        let start_ts = TimeStamp::compose(TimeStamp::physical_now(), 0);
        set_txn_file_lock(&mut fsm, &base_meta, start_ts, make_txn_file_lock(start_ts));

        let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
        let res = handler.validate_split_region(&valid_epoch, &valid_split_keys);
        assert!(
            matches!(res, Err(Error::KeyErrors(_))),
            "unexpected result: {:?}",
            res
        );
    }
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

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
fn test_witness_rejects_capture_change_at_both_stages() {
    set_properties(Some(GroupProperties::default()));
    let constructors: [fn(u64, ObserveHandle) -> ChangeObserver; 3] = [
        ChangeObserver::from_cdc,
        ChangeObserver::from_rts,
        ChangeObserver::from_pitr,
    ];
    for role in [Follower, Leader] {
        for can_apply in [false, true] {
            for construct in constructors {
                let (mut fsm, mut ctx, _directory) = build_witness_test_env(TestConfig::default());
                fsm.peer.raft_group.raft.state = role;
                fsm.peer.raft_group.raft.leader_id = if role == Leader { 1 } else { 2 };
                let (sender, receiver) = std::sync::mpsc::channel();
                let region_epoch = fsm.peer.region().get_region_epoch().clone();
                handle_peer_msgs(
                    &mut fsm,
                    &mut ctx,
                    vec![PeerMsg::SignificantMsg(SignificantMsg::CaptureChange {
                        cmd: construct(1, ObserveHandle::new()),
                        region_epoch,
                        callback: Callback::read(Box::new(move |response| {
                            sender.send(response).unwrap();
                        })),
                        can_apply,
                    })],
                );
                let response = receiver.recv_timeout(TASK_RECV_TIMEOUT).unwrap();
                let error = response.response.get_header().get_error();
                assert!(error.has_not_leader());
                assert_eq!(error.get_not_leader().has_leader(), role == Follower);
                if role == Follower {
                    assert_eq!(error.get_not_leader().get_leader().get_id(), 2);
                }
                assert!(response.snapshot.is_none());
                assert!(ctx.apply_msgs.msgs.is_empty());
            }
        }
    }
    mark_shutdown();
}

#[test]
fn test_data_errors_never_redirect_to_witness() {
    set_properties(Some(GroupProperties::default()));
    for (local_witness, role, leader, remote_witness, expected) in [
        (true, Leader, 1, false, None),
        (false, Follower, 2, true, None),
        (true, Follower, 2, false, Some(2)),
        (false, Follower, 2, false, Some(2)),
    ] {
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(local_witness);
        append_peer(&mut region, 2, 2);
        region.mut_peers()[1].set_is_witness(remote_witness);
        let (mut fsm, mut ctx, _directory) =
            build_test_env_with_region(TestConfig::default(), region);
        fsm.peer.raft_group.raft.state = role;
        fsm.peer.raft_group.raft.leader_id = leader;
        let request = new_valid_read_request(&fsm, CmdType::Get);
        let mut handler = PeerMsgHandler::new(&mut fsm, &mut ctx);
        match handler.pre_propose_raft_command(&request) {
            Err(Error::NotLeader(1, hint)) => {
                assert_eq!(hint.map(|peer| peer.get_id()), expected);
            }
            other => panic!("expected a data-routing rejection: {:?}", other),
        }
        for ingest in [false, true] {
            let (sender, receiver) = std::sync::mpsc::channel();
            let callback = Callback::read(Box::new(move |response| {
                sender.send(response).unwrap();
            }));
            if ingest {
                handler.on_ingest_files(kvenginepb::ChangeSet::default(), callback);
            } else {
                handler.on_check_leader(0, callback);
            }
            let response = receiver.recv_timeout(TASK_RECV_TIMEOUT).unwrap();
            let error = response.response.get_header().get_error();
            assert!(error.has_not_leader());
            let hint = error.get_not_leader();
            assert_eq!(
                hint.has_leader().then(|| hint.get_leader().get_id()),
                expected
            );
        }
    }
    mark_shutdown();
}

#[test]
fn test_witness_lock_reactivation_tick_keeps_locks_unavailable() {
    use raftstore::store::LocksStatus;

    set_properties(Some(GroupProperties::default()));
    for witness in [false, true] {
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(witness);
        let (mut fsm, mut ctx, _directory) =
            build_test_env_with_region(TestConfig::default(), region);
        fsm.peer.raft_group.raft.state = Leader;
        fsm.peer.raft_group.raft.leader_id = 1;
        fsm.peer.txn_ext.pessimistic_locks.write().status = LocksStatus::TransferringLeader;
        fsm.reactivate_memory_lock_ticks = ctx.cfg.reactive_memory_lock_timeout_tick;
        ctx.cfg.reactive_memory_lock_tick_interval = ReadableDuration::millis(1);
        fsm.ticker.update_peer_ticker(&ctx.cfg, 1);
        fsm.ticker.schedule(PEER_TICK_REACTIVATE_MEMORY_LOCK);
        tick_peer(&mut fsm, &mut ctx);
        assert_eq!(
            fsm.peer.txn_ext.pessimistic_locks.read().status,
            if witness {
                LocksStatus::TransferringLeader
            } else {
                LocksStatus::Normal
            }
        );
    }
    mark_shutdown();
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
    ::test_util::init_log_for_test();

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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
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
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    // Set the peer's raft role
    fsm.peer.raft_group.raft.state = role;

    // Record the propose count before
    let old_propose_count = raft_ctx.raft_metrics.propose.all.get();

    // Call on_manual_major_compact
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_manual_major_compact(major_compact, false, cb_factory());

    // Check if a new proposal was made
    let new_propose_count = raft_ctx.raft_metrics.propose.all.get();
    let proposed = new_propose_count > old_propose_count;
    assert_eq!(
        proposed, expected_proposal,
        "role={:?}, major_compact={} => expected_proposal={}, got {}",
        role, major_compact, expected_proposal, proposed
    );
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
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
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let schema_file_ver = 10;
    let schema_restore_ver = 100;
    {
        let mut shard_meta = kvengine::ShardMeta::default();
        shard_meta
            .schema
            .update_by_restore(99, schema_file_ver, schema_restore_ver);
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::cleared_schema_version(0, 10, None, false, false)]
#[case::cleared_restore_version(0, 0, None, false, false)]
#[case::unchanged_restore_version(0, 10, Some(100), false, false)]
#[case::new_restore_version(0, 10, Some(101), false, true)]
#[case::active_schema(99, 10, None, false, true)]
#[case::remaining_fts_index(0, 10, None, true, true)]
fn test_clear_columnar_proposes_only_for_pending_state(
    #[case] schema_file_id: u64,
    #[case] schema_file_version: i64,
    #[case] restore_version: Option<u64>,
    #[case] has_fts_index: bool,
    #[case] expected_proposal: bool,
) {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;
    let shard_meta = fsm.peer.mut_store().shard_meta.as_mut().unwrap();
    shard_meta
        .schema
        .update_by_restore(schema_file_id, schema_file_version, 100);
    if has_fts_index {
        shard_meta.fts_indexes.insert((1, 1));
    }

    let before = fsm.peer.raft_group.raft.raft_log.last_index();
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![PeerMsg::CasualMessage(CasualMessage::ClearColumnar {
            restore_version,
        })],
    );
    let after = fsm.peer.raft_group.raft.raft_log.last_index();
    assert_eq!(after - before, u64::from(expected_proposal));

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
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
    ::test_util::init_log_for_test();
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
    if role == Follower {
        fsm.peer.saturate_election_elapsed();
        fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    }

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_check_leader(shard_ver, cb_factory());
    if role == Follower {
        assert!(matches!(
            handler.fsm.peer.raft_group.raft.state,
            PreCandidate | Candidate
        ));
    }
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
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
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    fsm.peer.raft_group.raft.state = role;
    if role == Follower {
        fsm.peer.insert_peer_cache(new_peer(2, 2));
        fsm.peer.raft_group.raft.leader_id = 2;
        fsm.peer.saturate_election_elapsed();
        fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    }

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
    if role == Follower {
        assert!(
            handler
                .fsm
                .cold_leader_probe_task(&handler.ctx.global.cold_store_liveness)
                .is_some()
        );
    }
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::invalid_cmd(
    Leader,
    true,
    false,
    false,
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
    false,
    false,
    Some("invalid snapshot range"),
    false,
    callback_expect_no_error
)]
#[case::not_leader(
    Follower,
    false,
    false,
    false,
    false,
    false,
    None,
    false,
    callback_expect_not_leader
)]
#[case::epoch_mismatch(
    Leader,
    false,
    false,
    true,
    false,
    false,
    None,
    false,
    callback_expect_epoch_not_match
)]
#[case::conf_ver_mismatch(
    Leader,
    false,
    false,
    false,
    true,
    false,
    None,
    false,
    callback_expect_epoch_not_match
)]
#[case::pending_conf_change(
    Leader,
    false,
    false,
    false,
    false,
    true,
    None,
    false,
    callback_expect_epoch_not_match
)]
#[case::leader_success(
    Leader,
    false,
    false,
    false,
    false,
    false,
    None,
    true,
    callback_expect_no_error
)]
fn test_on_restore_shard(
    #[case] role: raft::StateRole,
    #[case] invalid_command: bool,
    #[case] invalid_snap_range: bool,
    #[case] epoch_mismatch: bool,
    #[case] conf_ver_mismatch: bool,
    #[case] pending_conf_change: bool,
    #[case] expect_err_msg: Option<&str>,
    #[case] expect_proposal: bool,
    #[case] cb_factory: fn() -> Callback,
) {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.state = role;
    if role == Follower {
        fsm.peer.insert_peer_cache(new_peer(2, 2));
        fsm.peer.raft_group.raft.leader_id = 2;
        fsm.peer.saturate_election_elapsed();
        fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    }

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
    region.set_start_key(encode_bytes(b"k00000"));
    region.set_end_key(encode_bytes(b"k99999"));
    fsm.peer.mut_store().set_region(region.clone());
    let expected_conf_ver = (conf_ver_mismatch || pending_conf_change)
        .then(|| region.get_region_epoch().get_conf_ver() + u64::from(conf_ver_mismatch));
    if pending_conf_change {
        fsm.peer.raft_group.raft.pending_conf_index = fsm.peer.get_store().applied_index() + 1;
    }

    if !invalid_command {
        let rs = cs.mut_restore_shard();
        rs.mut_schema_meta().set_restore_version(1);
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
    handler.on_restore_shard(cs, expected_conf_ver, cb);
    if role == Follower {
        assert!(
            handler
                .fsm
                .cold_leader_probe_task(&handler.ctx.global.cold_store_liveness)
                .is_some()
        );
    }
    let proposed = raft_ctx.raft_metrics.propose.all.get() > old_propose_count;
    assert_eq!(
        proposed, expect_proposal,
        "expect_proposal={}, but got {}",
        expect_proposal, proposed
    );
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_preprocess_restore_shard_respects_scene() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));

    let cases = [
        "online",
        "restore",
        "merged_engine_without_router",
        "merged_engine_with_router",
    ];

    for case_name in cases {
        let (mut fsm, raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
        let region = fsm.peer.region().clone();
        let shard_ver = region.get_region_epoch().get_version();
        let entry_index = fsm.peer.get_store().snapshot_index() + 1;
        let entry_term = 7;
        let entry = build_restore_shard_entry(&region, shard_ver, entry_index, entry_term);

        let raft = raft_ctx.global.engines.raft.clone();
        let kv = raft_ctx.global.engines.kv.clone();
        let router = raft_ctx.global.router.clone();
        let mut raft_wb = rfengine::WriteBatch::new();
        let mut remove_dependents = Vec::new();
        let mut apply_msgs = ApplyMsgs::default();
        let cfg = Config::default();
        let mut destroying = HashSet::default();
        let scene = match case_name {
            "online" => PreprocessScene::Online {
                kv: &kv,
                router: &router,
                add_dependents: None,
            },
            "restore" => PreprocessScene::Restore,
            "merged_engine_without_router" => PreprocessScene::MergedEngine { router: None },
            "merged_engine_with_router" => PreprocessScene::MergedEngine {
                router: Some(&router),
            },
            _ => unreachable!("unknown case: {}", case_name),
        };
        let mut ctx = PreprocessContext {
            store_id: fsm.peer.peer.get_store_id(),
            raft: &raft,
            raft_wb: &mut raft_wb,
            dfs_file_adoptions: None,
            remove_dependents: &mut remove_dependents,
            apply_msgs: &mut apply_msgs,
            cfg: &cfg,
            destroying: &mut destroying,
            scene,
        };
        assert_eq!(ctx.kv().is_some(), case_name == "online", "{case_name}");
        assert_eq!(
            ctx.router().is_some(),
            matches!(case_name, "online" | "merged_engine_with_router"),
            "{case_name}"
        );
        let mut preprocess_ref = PreprocessRef::from_peer(&mut fsm.peer);
        let original_data_sequence = preprocess_ref.shard_meta.as_ref().unwrap().data_sequence;
        let original_version = preprocess_ref.shard_meta.as_ref().unwrap().ver;

        let result = preprocess_ref.preprocess_committed_entry(&mut ctx, &entry);
        match (case_name, result) {
            (
                "restore",
                PreprocessResult::Rejected {
                    reason: RejectedReason::PreprocessError,
                    report_err:
                        Some(Error::PreprocessRestoreShardRejected {
                            region_id,
                            log_index,
                            log_term,
                        }),
                },
            ) => {
                assert_eq!(region_id, region.get_id(), "{case_name}");
                assert_eq!(log_index, entry_index, "{case_name}");
                assert_eq!(log_term, entry_term, "{case_name}");
                assert_eq!(
                    *preprocess_ref.preprocessed_index, entry_index,
                    "{case_name}"
                );
                assert!(
                    preprocess_ref.preprocessed_region.is_none(),
                    "{}",
                    case_name
                );
                assert!(preprocess_ref.pending_truncate.is_none(), "{}", case_name);
                assert!(ctx.raft_wb.is_empty(), "{}", case_name);
                assert!(ctx.apply_msgs.is_empty(), "{}", case_name);
                assert_eq!(
                    preprocess_ref.shard_meta.as_ref().unwrap().data_sequence,
                    original_data_sequence,
                    "{case_name}"
                );
                assert_eq!(
                    preprocess_ref.shard_meta.as_ref().unwrap().ver,
                    original_version,
                    "{case_name}"
                );
            }
            (_, PreprocessResult::Ok) => {
                let preprocessed_region = preprocess_ref.preprocessed_region.as_ref().unwrap();
                assert_eq!(
                    preprocessed_region.get_region_epoch().get_version(),
                    shard_ver + 1,
                    "{case_name}"
                );
                assert_eq!(
                    preprocess_ref.pending_truncate.as_ref(),
                    Some(&(entry_term, entry_index)),
                    "{case_name}"
                );
                assert!(!ctx.raft_wb.is_empty(), "{}", case_name);
                assert_eq!(ctx.apply_msgs.len(), 1, "{case_name}");
                assert_eq!(
                    preprocess_ref.shard_meta.as_ref().unwrap().data_sequence,
                    entry_index,
                    "{case_name}"
                );
                assert_eq!(
                    preprocess_ref.shard_meta.as_ref().unwrap().ver,
                    shard_ver + 1,
                    "{case_name}"
                );
            }
            (_, other) => panic!("{} unexpected preprocess result: {:?}", case_name, other),
        }
    }

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_preprocess_pending_split_records_skip_child_ids_only_for_merged_engine() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));

    let cases = [
        ("online", false),
        ("merged_engine_without_router", true),
        ("merged_engine_with_router", true),
    ];

    for (case_name, expect_skip_ids) in cases {
        let (mut fsm, raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
        let region = fsm.peer.region().clone();
        let store_id = fsm.peer.peer.get_store_id();
        let entry_index = fsm.peer.get_store().snapshot_index() + 1;
        let entry_term = 7;
        let split_key = tikv_util::codec::bytes::encode_bytes(b"k50000");
        let entry = build_batch_split_entry(
            &region,
            split_key,
            1000,
            vec![1001, 1002, 1003],
            entry_index,
            entry_term,
        );
        let req = get_preprocess_cmd(&entry).unwrap().unwrap();
        let child_region =
            split_gen_new_region_metas(store_id, &region, req.get_admin_request().get_splits())
                .unwrap()
                .into_iter()
                .find(|region| region.get_id() == 1000)
                .unwrap();
        let child_peer_id = get_peer_id_by_store_id(&child_region, store_id).unwrap();

        let raft = raft_ctx.global.engines.raft.clone();
        let kv = raft_ctx.global.engines.kv.clone();
        let router = raft_ctx.global.router.clone();
        let mut preexisting_state_wb = rfengine::WriteBatch::new();
        write_peer_state(
            &mut preexisting_state_wb,
            child_peer_id,
            &child_region,
            PeerState::Normal,
            None,
        );
        raft.write(preexisting_state_wb).unwrap();

        let mut raft_wb = rfengine::WriteBatch::new();
        let mut remove_dependents = Vec::new();
        let mut apply_msgs = ApplyMsgs::default();
        let cfg = Config::default();
        let mut destroying = HashSet::default();
        let scene = match case_name {
            "online" => PreprocessScene::Online {
                kv: &kv,
                router: &router,
                add_dependents: None,
            },
            "merged_engine_without_router" => PreprocessScene::MergedEngine { router: None },
            "merged_engine_with_router" => PreprocessScene::MergedEngine {
                router: Some(&router),
            },
            _ => unreachable!("unknown case: {}", case_name),
        };
        let mut ctx = PreprocessContext {
            store_id,
            raft: &raft,
            raft_wb: &mut raft_wb,
            dfs_file_adoptions: None,
            remove_dependents: &mut remove_dependents,
            apply_msgs: &mut apply_msgs,
            cfg: &cfg,
            destroying: &mut destroying,
            scene,
        };

        let mut preprocess_ref = PreprocessRef::from_peer(&mut fsm.peer);
        let result = preprocess_ref.preprocess_committed_entry(&mut ctx, &entry);
        assert!(
            matches!(result, PreprocessResult::Ok),
            "{} unexpected preprocess result: {:?}",
            case_name,
            result
        );
        assert_eq!(ctx.apply_msgs.len(), 1, "{case_name}");
        assert!(
            ctx.raft_wb.get_latest_peer_state(child_peer_id).is_none(),
            "{}",
            case_name
        );
        assert!(
            ctx.raft_wb
                .get_state(child_peer_id, rfengine::KV_ENGINE_META_KEY)
                .is_none(),
            "{}",
            case_name
        );

        match ctx.apply_msgs.msgs.pop() {
            Some(ApplyMsg::PendingSplit(pending_split)) => {
                assert_eq!(pending_split.cs.get_sequence(), entry_index, "{case_name}");
                assert_eq!(
                    pending_split.skip_new_shard_ids.len(),
                    expect_skip_ids as usize,
                    "{case_name}"
                );
                assert_eq!(
                    pending_split
                        .skip_new_shard_ids
                        .contains(&child_region.get_id()),
                    expect_skip_ids,
                    "{case_name}"
                );
            }
            other => panic!("{} unexpected apply msg: {:?}", case_name, other),
        }
    }

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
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
    ::test_util::init_log_for_test();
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
        wb.set_state(target_peer_id, 0, 0, &key, &encoded);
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::mismatch(true)]
#[case::correct(false)]
fn test_on_prepared_txn_file(#[case] mismatch: bool) {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    let mut peer_id = fsm.peer.peer.get_id();
    let apply_generation = 7;
    if mismatch {
        peer_id += 1;
    }
    let txn_file = TxnFile::new(
        TxnFileId::new(1, 1, 123),
        vec![],
        TxnCtx::new(
            vec![].into(),
            vec![].into(),
            123,
            InnerKey::from_inner_buf(b"a"),
            InnerKey::from_inner_buf(b"z"),
        ),
    )
    .unwrap();

    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.on_prepared_txn_file(123, peer_id, apply_generation, txn_file.clone());
    if mismatch {
        assert!(raft_ctx.apply_msgs.msgs.is_empty());
    } else {
        match raft_ctx.apply_msgs.msgs.pop() {
            Some(ApplyMsg::ResumeTxnFile {
                commit_index,
                apply_generation: resumed_generation,
                txn_file: resumed_txn_file,
            }) => {
                assert_eq!(commit_index, 123);
                assert_eq!(resumed_generation, apply_generation);
                assert_eq!(resumed_txn_file.start_ts(), txn_file.start_ts());
            }
            other => panic!("unexpected apply msg: {:?}", other),
        }
    }
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::prepare_not_sibling(AdminCmdType::PrepareMerge, false)]
#[case::prepare_not_same_stores(AdminCmdType::PrepareMerge, true)]
#[case::commit_not_sibling(AdminCmdType::CommitMerge, false)]
#[case::commit_not_same_stores(AdminCmdType::CommitMerge, true)]
fn test_check_merge_proposal(#[case] cmd_type: AdminCmdType, #[case] is_sibling: bool) {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp) = build_test_env(TestConfig::default());

    let mut fsm_region = fsm.peer.region().clone();
    fsm_region.set_start_key(encode_bytes(b"k00000"));
    fsm_region.set_end_key(encode_bytes(b"k00001"));
    fsm.peer.mut_store().set_region(fsm_region.clone());

    let mut store_meta = StoreMeta::new(0);
    store_meta.cop_host = Some(CoprocessorHost::default());

    let mut region = metapb::Region::default();
    if is_sibling {
        region.set_start_key(encode_bytes(b"k00001"));
        region.set_end_key(encode_bytes(b"k00002"));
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
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[rstest]
#[case::complete("complete")]
#[case::no_snapshot("no_snapshot")]
#[case::has_parent("has_parent")]
#[case::behind_prepare("behind_prepare")]
#[case::sequence_behind_data("sequence_behind_data")]
#[case::wrong_region("wrong_region")]
#[case::wrong_version("wrong_version")]
fn test_commit_merge_requires_complete_persisted_baseline(#[case] case: &str) {
    ::test_util::init_log_for_test();
    let (mut fsm, mut context, _directory) = build_test_env(TestConfig::default());
    let mut target = fsm.peer.region().clone();
    target.set_start_key(encode_bytes(b"k00001"));
    target.set_end_key(encode_bytes(b"k00002"));
    fsm.peer.mut_store().set_region(target.clone());
    let mut source = target.clone();
    source.set_id(3);
    source.set_start_key(encode_bytes(b"k00000"));
    source.set_end_key(encode_bytes(b"k00001"));
    let mut baseline = initial_change_set(3, source.get_region_epoch().get_version()).change_set;
    baseline.mut_snapshot().set_outer_start(b"k00000".to_vec());
    baseline.mut_snapshot().set_outer_end(b"k00001".to_vec());
    match case {
        "complete" => {}
        "no_snapshot" => baseline.clear_snapshot(),
        "has_parent" => baseline.set_parent(initial_change_set(9, 1).change_set),
        "behind_prepare" => baseline
            .mut_snapshot()
            .set_data_sequence(RAFT_INIT_LOG_INDEX - 1),
        "sequence_behind_data" => baseline.set_sequence(RAFT_INIT_LOG_INDEX - 1),
        "wrong_region" => baseline.set_shard_id(4),
        "wrong_version" => baseline.set_shard_ver(source.get_region_epoch().get_version() + 1),
        _ => unreachable!(),
    }
    let mut request = RaftCmdRequest::default();
    request
        .mut_admin_request()
        .set_cmd_type(AdminCmdType::CommitMerge);
    let commit = request.mut_admin_request().mut_commit_merge();
    commit.set_source(source);
    commit.set_commit(RAFT_INIT_LOG_INDEX);
    commit.set_source_meta(baseline.write_to_bytes().unwrap());
    let result = PeerMsgHandler::new(&mut fsm, &mut context).check_merge_proposal(&request, None);
    if case == "complete" {
        result.unwrap();
    } else {
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("complete persisted baseline")
        );
    }
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_retry_pending_prepare_merge_routes_through_store_fsm() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    // Intercept StoreMsg sent by `Peer::post_apply`.
    let (peer_sender, _peer_rx) = crate::raft_router_peer_channel(0);
    let (store_sender, store_rx) = tikv_util::mpsc::unbounded();
    raft_ctx.global.router = RaftRouter::new(peer_sender, store_sender);

    // Make this peer a leader so the retry path runs.
    fsm.peer.raft_group.raft.r.state = Leader;

    let applied_index = fsm.peer.get_store().applied_index();
    assert!(applied_index > 0);
    fsm.peer.prepare_merge_fence = applied_index;

    // Construct a (minimal) PrepareMerge request and stash it as pending.
    let mut admin_req = AdminRequest::default();
    admin_req.set_cmd_type(AdminCmdType::PrepareMerge);
    let mut prep = PrepareMergeRequest::default();
    prep.set_target(metapb::Region::default());
    admin_req.set_prepare_merge(prep);
    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(fsm.peer.region_id);
    req.mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    req.mut_header().set_peer(fsm.peer.peer.clone());
    req.set_admin_request(admin_req);
    fsm.peer.pending_prepare_merge = Some(req.clone());

    // Apply result that satisfies the fence condition.
    let apply_result = MsgApplyResult {
        peer_id: fsm.peer.peer_id(),
        apply_generation: 0,
        results: VecDeque::new(),
        apply_state: RaftApplyState::new(applied_index, fsm.peer.get_store().applied_index_term()),
        metrics: ApplyMetrics::default(),
        bucket_stat: None,
        encryption_paused_index: None,
    };
    fsm.peer.post_apply(&mut raft_ctx, &apply_result);

    // Fence remains set until Store FSM attempts the retry; request is routed to
    // Store FSM.
    assert_eq!(fsm.peer.prepare_merge_fence, applied_index);
    assert!(fsm.peer.pending_prepare_merge.is_none());

    let msg = store_rx
        .try_recv()
        .expect("expected a StoreMsg::PrepareMerge");
    match msg {
        StoreMsg::PrepareMerge {
            region_id,
            req: routed_req,
            callback,
        } => {
            assert_eq!(region_id, fsm.peer.region_id);
            assert!(matches!(callback, Callback::None));
            assert_eq!(routed_req, req);
        }
        other => panic!("unexpected store msg: {:?}", other),
    }
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_prepare_merge_fence_allows_engine_meta_initial_flush() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    // Make this peer a leader so proposals are accepted.
    fsm.peer.raft_group.raft.r.state = Leader;

    // Activate the fence to block normal writes.
    fsm.peer.prepare_merge_fence = 1;

    // Build an EngineMeta ChangeSet with initial_flush.
    let mut cs = kvenginepb::ChangeSet::default();
    cs.mut_initial_flush();

    let mut custom_builder = crate::store::rlog::CustomBuilder::new();
    custom_builder.set_change_set(&cs);

    let mut req = RaftCmdRequest::default();
    req.mut_header().set_region_id(fsm.peer.region_id);
    req.mut_header()
        .set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    req.mut_header().set_peer(fsm.peer.peer.clone());
    req.set_custom_request(custom_builder.build());

    let before = fsm.peer.raft_group.raft.raft_log.last_index();
    let mut handler = PeerMsgHandler::new(&mut fsm, &mut raft_ctx);
    handler.propose_raft_command(req, TraceContext::default(), Callback::None, None);
    let after = fsm.peer.raft_group.raft.raft_log.last_index();

    assert_eq!(
        after,
        before + 1,
        "EngineMeta(initial_flush) should be allowed under fence"
    );
    // Mark shutdown to avoid panic on CmdEpochChecker drop.
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_preprocess_change_set_updates_encryption_key_before_apply() {
    ::test_util::init_log_for_test();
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
        assert!(matches!(
            preprocess_ref.preprocess_change_set(&mut preprocess_ctx, &entry, &custom_req),
            PreprocessResult::Ok
        ));
    }

    assert_eq!(
        fsm.peer.encryption_state.data_key_id().unwrap(),
        meta2.get_current().get_data_key_id()
    );
    key1.switch_if_header_mismatch(header2).unwrap();

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_preprocess_change_set_rejects_legacy_ingest_overlap() {
    ::test_util::init_log_for_test();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());

    let region_id = fsm.peer.region().get_id();
    let (shard_ver, meta_seq) = {
        let meta = fsm.peer.get_store().shard_meta.as_ref().unwrap();
        (meta.ver, meta.seq)
    };
    let new_table = |id: u64| {
        let mut table = TableCreate::new();
        table.set_id(id);
        table.set_level(1);
        table.set_cf(kvengine::WRITE_CF as i32);
        table.set_smallest(b"1000".to_vec());
        table.set_biggest(b"2000".to_vec());
        table
    };

    // Simulate a compaction output that was preprocessed after legacy
    // conversion selected L1 but before its ChangeSet reached preprocess.
    let mut existing = kvengine::new_change_set(region_id, shard_ver);
    existing.set_sequence(meta_seq + 1);
    existing
        .mut_ingest_files()
        .mut_table_creates()
        .push(new_table(100));
    fsm.peer
        .mut_store()
        .shard_meta
        .as_mut()
        .unwrap()
        .apply_change_set(&existing);

    // Build a legacy ingest ChangeSet that targets the same L1 range.
    let mut legacy_ingest = kvengine::new_change_set(region_id, shard_ver);
    let ingest_files = legacy_ingest.mut_ingest_files();
    kvengine::set_shard_property(
        kvengine::INGEST_ID_KEY,
        ingest_files.mut_properties(),
        b"legacy-ingest".to_vec(),
    );
    ingest_files.mut_table_creates().push(new_table(101));

    let mut custom_builder = CustomBuilder::new();
    custom_builder.set_change_set(&legacy_ingest);
    let custom_req = custom_builder.build();

    let mut entry = raft::eraftpb::Entry::default();
    entry.set_index(meta_seq + 2);
    entry.set_term(fsm.peer.term());

    // The committed-entry preprocess must reject the stale level decision.
    let mut preprocess_ctx = PreprocessContext::from_raft_context(&mut raft_ctx);
    let result = {
        let mut preprocess_ref = PreprocessRef::from_peer(&mut fsm.peer);
        preprocess_ref.preprocess_change_set(&mut preprocess_ctx, &entry, &custom_req)
    };
    assert!(matches!(
        result,
        PreprocessResult::Rejected {
            reason: RejectedReason::PreprocessError,
            report_err: Some(Error::IngestOverlap {
                region_id: rejected_region_id,
                existed_file_id: 100,
                ingest_file_id: 101,
            }),
        } if rejected_region_id == region_id
    ));

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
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
        tag,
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
    ::test_util::init_log_for_test();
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
        assert!(matches!(
            preprocess_ref.preprocess_change_set(&mut preprocess_ctx, &entry, &custom_req),
            PreprocessResult::Rejected {
                reason: RejectedReason::PreprocessError,
                ..
            }
        ));
    }

    assert_eq!(
        fsm.peer.encryption_state.data_key_id().unwrap(),
        key1.get_key_id().unwrap()
    );
    assert!(
        fsm.peer
            .get_store()
            .shard_meta
            .as_ref()
            .unwrap()
            .get_property(kvengine::ENCRYPTION_META_KEY)
            .is_none()
    );

    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

// Build a recoverable file boundary at 10 and a retained suffix through 15.
// The metadata entry itself is newer than the data it makes recoverable.
fn build_witness_gc_env() -> (PeerFsm, RaftContext, TempDir) {
    build_witness_gc_env_with_options(false, 10)
}

fn build_witness_gc_env_with_options(
    budgeted_io: bool,
    data_sequence: u64,
) -> (PeerFsm, RaftContext, TempDir) {
    let (mut fsm, ctx, dir) = if budgeted_io {
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        append_peer(&mut region, 2, 2);
        append_peer(&mut region, 3, 3);
        let (engines, dir) = new_test_engines_with_io_budget(&region);
        let fsm = new_test_peer_fsm(engines.clone(), &region).unwrap();
        let ctx = new_test_raft_ctx(engines, None);
        (fsm, ctx, dir)
    } else {
        build_witness_test_env(TestConfig::default())
    };
    let store = fsm.peer.mut_store();
    let mut wb = rfengine::WriteBatch::new();
    let initial = RaftTruncatedState {
        truncated_index: RAFT_INIT_LOG_INDEX,
        truncated_index_term: RAFT_INIT_LOG_TERM,
    };
    wb.set_state(
        1,
        1,
        0,
        rfengine::RAFT_TRUNCATED_STATE_KEY,
        &initial.marshal(),
    );
    wb.truncate_raft_log(1, 1, 0, RAFT_INIT_LOG_INDEX);
    for index in 6..=15 {
        wb.append_raft_log(
            1,
            1,
            0,
            &Entry {
                index,
                term: 6,
                ..Default::default()
            },
        );
    }
    store.raft_state.last_index = 15;
    store.raft_state.commit = 15;
    store.raft_state.term = 6;
    store.raft_state.last_preprocessed_index = 15;
    wb.set_state(
        1,
        1,
        0,
        &rfengine::raft_state_key(1),
        &store.raft_state.marshal(),
    );
    store.set_applied_state(RaftApplyState::new(15, 6));
    let meta = store.shard_meta.as_mut().unwrap();
    meta.data_sequence = data_sequence;
    meta.seq = 14;
    meta.set_property(TERM_KEY, &6u64.to_le_bytes());
    write_engine_meta(&mut wb, 1, meta);
    store.write_witness_apply_state(&mut wb);
    store.engines.raft.write(wb).unwrap();
    (fsm, ctx, dir)
}

fn run_witness_gc_tick(fsm: &mut PeerFsm, ctx: &mut RaftContext) {
    ctx.cfg.raft_log_gc_tick_interval = ReadableDuration::millis(1);
    fsm.ticker.update_peer_ticker(&ctx.cfg, fsm.region_id());
    fsm.ticker.schedule(PEER_TICK_RAFT_LOG_GC);
    PeerMsgHandler::new(fsm, ctx).handle_msgs(&mut vec![Box::new(PeerMsg::Tick)]);
    PeerMsgHandler::new(fsm, ctx).try_advance_witness_owner();
}

fn set_witness_raft_disk_usage(fsm: &mut PeerFsm, available: u64, used_percent: u64) {
    let mut pressure = Box::new(super::super::witness_pressure::WitnessPressure::default());
    let (sample_id, received_bytes) = pressure.start_sample(Duration::ZERO).unwrap();
    pressure.complete_sample(
        sample_id,
        received_bytes,
        super::super::witness_pressure::WitnessResourceSample {
            usage: None,
            available: Some(available),
            used_percent: Some(used_percent),
        },
    );
    fsm.peer.witness_pressure = Some(pressure);
}

fn set_witness_raft_disk_used_percent(fsm: &mut PeerFsm, used_percent: u64) {
    set_witness_raft_disk_usage(fsm, u64::MAX, used_percent);
}

#[test]
fn test_witness_gc_small_disk_uses_absolute_reserve_trigger() {
    let (mut fsm, mut ctx, _dir) = build_witness_gc_env();
    let raft_disk_capacity = tikv_util::config::ReadableSize::gb(5).0;
    let gc_reserve = ctx.cfg.witness_control_reserve.0.saturating_mul(2);
    assert!(gc_reserve < raft_disk_capacity);
    let used_percent = (raft_disk_capacity - gc_reserve) * 100 / raft_disk_capacity;
    assert!(used_percent < ctx.cfg.witness_raft_disk_gc_high_watermark);

    // Just above the absolute reserve and below the percentage watermark, the
    // optional checkpointed prefix remains available for faster recovery.
    set_witness_raft_disk_usage(&mut fsm, gc_reserve + 1, used_percent);
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);

    // At the reserve boundary, reclaim the safe prefix even though this 5 GiB
    // device is still well below the percentage watermark. Otherwise business
    // admission can stop before GC ever becomes eligible.
    set_witness_raft_disk_usage(&mut fsm, gc_reserve, used_percent);
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), 10);
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_obsolete_version_cleanup_waits_for_isolated_prepaid_batch() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut ctx, _directory) = build_witness_gc_env_with_options(true, 10);
    ctx.cfg.store_capability = StoreCapability::LogOnly;
    ctx.cfg.peer_long_check_interval = ctx.cfg.raft_base_tick_interval;
    let raft = ctx.global.engines.raft.clone();
    let old_key = rfengine::raft_state_key(0);
    let mut old = rfengine::WriteBatch::new();
    old.set_state(1, 1, 0, &old_key, b"obsolete-version");
    raft.write(old).unwrap();
    let current_key = rfengine::raft_state_key(1);
    let current = raft.get_state(1, &current_key).unwrap();
    let (sender, receiver) = tikv_util::mpsc::unbounded();
    ctx.owner_io_sender = Some(sender);

    // Earlier mandatory work keeps its order. Optional cleanup waits without
    // mixing tombstones into that batch or changing engine-visible metadata.
    ctx.raft_wb.set_state(2, 2, 0, b"earlier", b"value");
    fsm.ticker.update_peer_ticker(&ctx.cfg, fsm.region_id());
    fsm.ticker.schedule(PEER_TICK_CHECK_LONG);
    PeerMsgHandler::new(&mut fsm, &mut ctx).handle_msgs(&mut vec![Box::new(PeerMsg::Tick)]);
    assert_eq!(
        raft.get_state(1, &old_key).unwrap().as_ref(),
        b"obsolete-version"
    );
    assert!(ctx.raft_wb.get_state(1, &old_key).is_none());
    assert!(receiver.try_recv().is_err());
    raft.write(std::mem::take(&mut ctx.raft_wb)).unwrap();

    // The next ordinary maintenance tick pays the complete isolated write
    // before apply, then sends the same funded batch to the IO worker.
    PeerMsgHandler::new(&mut fsm, &mut ctx).handle_msgs(&mut vec![Box::new(PeerMsg::Tick)]);
    let IoWorkerTask::IoTask(task) = receiver.try_recv().unwrap().unwrap() else {
        panic!("expected optional metadata cleanup");
    };
    assert!(task.drain_token.is_none());
    assert_eq!(task.raft_wb.get_state(1, &old_key), Some(&b""[..]));
    raft.persist(task.raft_wb).unwrap();
    assert!(raft.get_state(1, &old_key).is_none());
    assert_eq!(raft.get_state(1, &current_key).unwrap(), current);
    assert!(ctx.raft_wb.is_empty());
    mark_shutdown();
}

#[test]
fn test_follower_recovery_owner_hands_off_without_applying_uncommitted_tail() {
    check_follower_recovery_owner_handoff(false);
}

#[test]
fn test_follower_recovery_owner_hands_off_to_full_missing_from_stale_configuration() {
    check_follower_recovery_owner_handoff(true);
}

#[test]
fn test_current_member_role_overrides_cached_full_leader_hint() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, _ctx, _directory) = build_witness_gc_env();
    fsm.peer.raft_group.raft.state = Follower;
    fsm.peer.raft_group.raft.leader_id = 2;
    for (witness, role, expected) in [
        (true, metapb::PeerRole::Voter, false),
        (false, metapb::PeerRole::Learner, false),
        (false, metapb::PeerRole::Voter, true),
    ] {
        let mut region = fsm.peer.region().clone();
        let member = region
            .mut_peers()
            .iter_mut()
            .find(|peer| peer.get_id() == 2)
            .unwrap();
        member.set_is_witness(witness);
        member.set_role(role);
        fsm.peer.mut_store().set_region(region);
        fsm.peer.insert_peer_cache(new_peer(2, 2));
        assert_eq!(fsm.peer.follows_known_full_voter(), expected);
    }
    mark_shutdown();
}

fn check_follower_recovery_owner_handoff(stale_configuration: bool) {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut ctx, _directory) = build_witness_gc_env_with_options(true, 10);
    ctx.cfg.store_capability = StoreCapability::LogOnly;
    fsm.peer.raft_group.raft.state = Follower;
    let leader_id = if stale_configuration { 4 } else { 2 };
    fsm.peer.raft_group.raft.leader_id = leader_id;
    fsm.peer.raft_group.raft.term = 6;
    fsm.peer.raft_group.raft.raft_log.committed = 14;
    fsm.peer.witness_pressure = None;
    let raft = ctx.global.engines.raft.clone();
    let store = fsm.peer.mut_store();
    store.raft_state.commit = 14;
    store.raft_state.last_preprocessed_index = 14;
    store.set_applied_state(RaftApplyState::new(14, 6));
    let mut state = rfengine::WriteBatch::new();
    state.set_state(
        1,
        1,
        0,
        &rfengine::raft_state_key(1),
        &store.raft_state.marshal(),
    );
    store.write_witness_apply_state(&mut state);
    raft.write(state).unwrap();

    // The complete quote includes the retained no-op at 15, but only the
    // committed prefix through 14 can be applied while following Full.
    let admission = witness_admission::WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let candidate = witness_admission::project_witness_local_recovery(
        &mut fsm,
        &raft,
        &ctx.cfg,
        &HashSet::default(),
        &frontier,
        super::super::witness_suffix::WitnessSuffixEntries {
            base_index: 14,
            base_term: 6,
            entries: vec![Entry {
                index: 15,
                term: 6,
                ..Default::default()
            }],
            encoded_bytes: 0,
        },
    )
    .unwrap();
    let id = candidate.id();
    let owner = Arc::new(StoreDrainOwner::load(&raft).unwrap());
    assert_eq!(
        owner.try_select(candidate, &raft).unwrap(),
        DrainSelection::Selected(id)
    );
    let mut state = rfengine::WriteBatch::new();
    fsm.peer.get_store().write_witness_apply_state(&mut state);
    let token = owner
        .prepare_ready(
            id,
            DrainReady {
                number: 1,
                term: 6,
                epoch: fsm.peer.region().get_region_epoch(),
                entries: &[],
                recovery_control: true,
            },
            &mut state,
        )
        .unwrap();
    raft.write(state).unwrap();
    owner.on_persisted(token);
    ctx.global.witness_drain_owner = Some(owner.clone());
    let (sender, receiver) = tikv_util::mpsc::unbounded();
    ctx.owner_io_sender = Some(sender);
    let before = raft.get_state(0, rfengine::DRAIN_OWNER_STATE_KEY).unwrap();
    let io_used = owner.record().unwrap().io_used();

    // Election/repair leadership keeps its recovery allowance. Neither a live
    // nor a queued newer commit can be hidden by the other progress source.
    for role in [Candidate, Leader] {
        fsm.peer.raft_group.raft.state = role;
        PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));
        assert!(receiver.try_recv().is_err());
    }
    fsm.peer.raft_group.raft.state = Follower;
    PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
    assert_eq!(owner.phase(id), Some(DrainPhase::Active));
    assert!(
        receiver.try_recv().is_err(),
        "leader metadata is not activity evidence"
    );
    let term = fsm.peer.term();
    fsm.peer
        .witness_pressure
        .get_or_insert_with(Default::default)
        .observe_full_leader(leader_id, term);
    if stale_configuration {
        assert!(
            !fsm.peer
                .region()
                .get_peers()
                .iter()
                .any(|peer| peer.get_id() == leader_id)
        );
        PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));
        assert!(receiver.try_recv().is_err());
        // An unknown leader, a W hint or a learner cannot authorize handoff.
        for peer in [
            tikv_util::store::new_witness_peer(4, leader_id),
            tikv_util::store::new_learner_peer(4, leader_id),
        ] {
            fsm.peer.insert_peer_cache(peer);
            PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
            assert_eq!(owner.phase(id), Some(DrainPhase::Active));
            assert!(receiver.try_recv().is_err());
        }
        fsm.peer.insert_peer_cache(new_peer(4, leader_id));
    }
    for (queued, live) in [(14, 15), (15, 14)] {
        fsm.peer.mut_store().raft_state.commit = queued;
        fsm.peer.raft_group.raft.raft_log.committed = live;
        PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));
        assert!(receiver.try_recv().is_err());
    }
    fsm.peer.mut_store().raft_state.commit = 14;
    fsm.peer.raft_group.raft.raft_log.committed = 14;
    PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();

    assert_eq!(owner.phase(id), Some(DrainPhase::Sealing));
    assert_eq!(
        raft.get_state(0, rfengine::DRAIN_OWNER_STATE_KEY),
        Some(before)
    );
    assert_eq!(owner.record().unwrap().io_used(), io_used);
    assert_eq!(fsm.peer.get_store().applied_index(), 14);
    assert_eq!(raft.get_raft_entry(1, 15).unwrap().get_term(), 6);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    assert!(matches!(receiver.try_recv().unwrap(),
        Some(IoWorkerTask::SealWitnessOwner { owner_id }) if owner_id == id));
    assert!(receiver.try_recv().is_err());
    mark_shutdown();
}

#[test]
fn test_local_recovery_gc_waits_for_whole_checkpoint_and_spends_one_round() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut ctx, _dir) = build_witness_gc_env_with_options(true, 10);
    ctx.cfg.store_capability = StoreCapability::LogOnly;
    fsm.peer.raft_group.raft.state = Follower;
    fsm.peer.raft_group.raft.leader_id = 2;
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(8, 6));
    let raft = ctx.global.engines.raft.clone();
    let admission = witness_admission::WitnessMetadataAdmission::default();
    let frontier = admission.capture(|_| {});
    let candidate = witness_admission::project_witness_local_recovery(
        &mut fsm,
        &raft,
        &ctx.cfg,
        &HashSet::default(),
        &frontier,
        super::super::witness_suffix::WitnessSuffixEntries {
            base_index: 8,
            base_term: 6,
            entries: (9..=15)
                .map(|index| Entry {
                    index,
                    term: 6,
                    ..Default::default()
                })
                .collect(),
            encoded_bytes: 0,
        },
    )
    .unwrap();
    let id = candidate.id();
    let owner = Arc::new(StoreDrainOwner::load(&raft).unwrap());
    assert_eq!(
        owner.try_select(candidate, &raft).unwrap(),
        DrainSelection::Selected(id)
    );
    ctx.global.witness_drain_owner = Some(owner.clone());
    let (sender, receiver) = tikv_util::mpsc::unbounded();
    ctx.owner_io_sender = Some(sender);
    set_witness_raft_disk_used_percent(&mut fsm, ctx.cfg.witness_raft_disk_gc_high_watermark);

    // Both cursor increments are below the same file checkpoint. Spending a
    // separate GC batch at each increment would exhaust its one quoted round.
    for applied in [8, 9] {
        fsm.peer
            .mut_store()
            .set_applied_state(RaftApplyState::new(applied, 6));
        PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
        assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
        assert_eq!(owner.record().unwrap().io_used().ready_batches, 0);
        assert!(receiver.try_recv().is_err());
    }
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(10, 6));
    PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
    let IoWorkerTask::IoTask(task) = receiver.try_recv().unwrap().unwrap() else {
        panic!("expected owner-funded checkpoint GC");
    };
    assert!(task.drain_token.is_some());
    assert_eq!(task.raft_wb.get_truncated_idx(1), Some(10));
    raft.persist(task.raft_wb).unwrap();
    owner.on_persisted(task.drain_token.unwrap());
    assert_eq!(owner.record().unwrap().io_used().ready_batches, 1);
    assert!(raft.get_term(1, 9).is_none());
    assert_eq!(raft.get_term(1, 11), Some(6));
    assert_eq!(load_engine_meta(&raft, 1, 1).unwrap().data_sequence, 10);

    // Remaining control work does not create another GC round for that root.
    PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
    assert!(receiver.try_recv().is_err());
    assert_eq!(owner.record().unwrap().io_used().ready_batches, 1);
    mark_shutdown();
}

#[test]
fn test_witness_owner_gc_funds_checkpoint_and_isolates_concurrent_peer_write() {
    check_witness_owner_gc_and_seal(OwnerGcScenario::Recovery);
}

#[test]
fn test_witness_owner_reclaims_after_resource_relief_without_election() {
    check_witness_owner_gc_and_seal(OwnerGcScenario::ResourceRelief);
}

#[test]
fn test_witness_owner_seals_checkpoint_under_persistent_pressure() {
    check_witness_owner_gc_and_seal(OwnerGcScenario::PersistentPressure);
}

#[test]
fn test_witness_owner_retries_handoff_under_persistent_pressure() {
    check_witness_owner_gc_and_seal(OwnerGcScenario::PersistentPressureHandoff);
}

enum OwnerGcScenario {
    Recovery,
    ResourceRelief,
    PersistentPressure,
    PersistentPressureHandoff,
}

fn check_witness_owner_gc_and_seal(scenario: OwnerGcScenario) {
    let recovery = matches!(scenario, OwnerGcScenario::Recovery);
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut ctx, _dir) = build_witness_gc_env_with_options(true, 15);
    let raft = ctx.global.engines.raft.clone();
    let region = fsm.peer.region().clone();
    let owner = Arc::new(StoreDrainOwner::load(&raft).unwrap());
    let candidate = DrainOwnerRecord::candidate(
        &region,
        fsm.peer.peer_id(),
        fsm.peer.term(),
        DrainStart {
            data_persisted_index: 15,
            truncated_index: RAFT_INIT_LOG_INDEX,
            last_index: 15,
        },
        DrainLimits {
            business_bytes: 1024,
            io: OwnerIoLimits {
                uncompressed_bytes: 1 << 20,
                log_entries: 64,
                peer_images: 2,
                ready_batches: 2,
                manifest_growth_bytes: 1 << 20,
            },
            recovery_io: OwnerIoLimits {
                uncompressed_bytes: 1 << 17,
                log_entries: 16,
                peer_images: 2,
                ready_batches: 1,
                manifest_growth_bytes: 1 << 17,
            },
            full_control_entries: 8,
        },
    )
    .unwrap();
    let owner_id = candidate.id();
    assert_eq!(
        owner.try_select(candidate, &raft).unwrap(),
        DrainSelection::Selected(owner_id)
    );
    ctx.global.witness_drain_owner = Some(owner.clone());
    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    ctx.owner_io_sender = Some(io_sender);

    // Flush an unrelated peer first; the GC metadata and owner marker must
    // travel together in a separate, fully funded IO task.
    ctx.raft_wb.set_state(2, 2, 0, b"other-peer", b"value");
    set_witness_raft_disk_used_percent(&mut fsm, ctx.cfg.witness_raft_disk_gc_high_watermark);
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), 15);
    assert!(ctx.raft_wb.is_empty());
    let ordinary = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    let funded = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    assert!(ordinary.drain_token.is_none());
    assert_eq!(
        ordinary.raft_wb.get_state(2, b"other-peer"),
        Some(&b"value"[..])
    );
    assert_eq!(ordinary.raft_wb.get_truncated_idx(1), None);
    assert!(funded.drain_token.is_some());
    assert_eq!(funded.raft_wb.get_truncated_idx(1), Some(15));
    assert_eq!(funded.raft_wb.get_truncated_idx(2), None);
    assert_eq!(
        funded
            .raft_wb
            .get_state(0, rfengine::WITNESS_DFS_GC_FENCE_KEY),
        Some(&[1][..])
    );
    assert!(
        funded
            .raft_wb
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            .is_some()
    );
    assert!(
        funded
            .raft_wb
            .get_state(1, WITNESS_APPLY_STATE_KEY)
            .is_some()
    );
    assert!(
        funded
            .raft_wb
            .get_state(1, rfengine::KV_ENGINE_META_KEY)
            .is_some()
    );
    assert!(funded.raft_wb.get_latest_peer_state(1).is_some());
    assert!(io_receiver.try_recv().is_err());

    let progress = DrainReclaimProgress {
        data_persisted_index: 15,
        control_applied_index: 15,
        truncated_index: fsm.peer.get_store().truncated_index(),
        has_parent: false,
        has_dependents: false,
    };
    assert!(!owner.logical_reclaim_ready(owner_id, progress));
    raft.persist(ordinary.raft_wb).unwrap();
    assert!(!owner.logical_reclaim_ready(owner_id, progress));
    raft.persist(funded.raft_wb).unwrap();
    owner.on_persisted(funded.drain_token.unwrap());
    assert!(owner.logical_reclaim_ready(owner_id, progress));
    assert_eq!(load_raft_truncated_state(&raft, 1).unwrap().get_index(), 15);
    assert_eq!(owner.record().unwrap().io_used().ready_batches, 1);

    if recovery {
        // Fund and persist the protected Ready proving that W entered a
        // recovery election. Ordinary Full work cannot consume this partition.
        let mut batch = rfengine::WriteBatch::new();
        let recovery_token = owner
            .prepare_ready(
                owner_id,
                DrainReady {
                    number: 1,
                    term: fsm.peer.term() + 1,
                    epoch: fsm.peer.region().get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        raft.persist(batch).unwrap();
        owner.on_persisted(recovery_token);
        assert!(owner.record().unwrap().recovery_started());
    } else if matches!(scenario, OwnerGcScenario::ResourceRelief) {
        // GC relief without an election must eventually retire the same
        // owner. A healthy sample is evidence only for the liveness trigger;
        // the durable checkpoint and physical seal gates remain mandatory.
        let pressure = fsm.peer.witness_pressure.as_mut().unwrap();
        let (sample_id, received) = pressure.start_sample(Duration::ZERO).unwrap();
        pressure.complete_sample(
            sample_id,
            received,
            super::super::witness_pressure::WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    checkpoint_index: 15,
                    last_index: 15,
                    truncated_index: 15,
                    ..Default::default()
                }),
                available: Some(ctx.cfg.witness_control_reserve.0 * 4),
                used_percent: Some(10),
            },
        );
        assert!(!owner.record().unwrap().recovery_started());
    }
    // Even a healthy resource sample cannot retire a campaigning W.
    fsm.peer.raft_group.raft.r.state = raft::StateRole::Candidate;
    fsm.peer.raft_group.raft.leader_id = raft::INVALID_ID;
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(owner.phase(owner_id), Some(DrainPhase::Active));
    assert!(io_receiver.try_recv().is_err());

    // Once W follows a Full voter, close Store admission and hand the fully
    // durable owner to the joined IO worker. It cannot publish a second GC.
    fsm.peer.raft_group.raft.r.state = raft::StateRole::Follower;
    fsm.peer.raft_group.raft.leader_id = 2;
    run_witness_gc_tick(&mut fsm, &mut ctx);
    let frozen_phase = owner.phase(owner_id);
    assert_ne!(
        frozen_phase,
        Some(DrainPhase::Active),
        "checkpointed GC must start physical seal without waiting for a healthy disk sample"
    );
    match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::SealWitnessOwner { owner_id: sealed } => assert_eq!(sealed, owner_id),
        _ => panic!("expected active owner seal"),
    }
    assert_eq!(
        frozen_phase,
        Some(
            if matches!(
                scenario,
                OwnerGcScenario::PersistentPressure | OwnerGcScenario::PersistentPressureHandoff
            ) {
                DrainPhase::CheckpointSealing
            } else {
                DrainPhase::Sealing
            }
        )
    );
    assert!(io_receiver.try_recv().is_err());
    assert_eq!(
        owner.record().unwrap().io_used().ready_batches,
        if recovery { 2 } else { 1 }
    );

    if matches!(scenario, OwnerGcScenario::PersistentPressureHandoff) {
        // Complete the physical checkpoint while the percentage-based sample
        // remains critical. Retry the production advancement hook before the
        // independent frozen-heartbeat simulation mutates this fixture's Raft.
        let mut seal = owner.begin_frozen_seal(owner_id, &raft).unwrap().unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        let result = loop {
            match seal.completion.try_recv() {
                Ok(result) => break result,
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {
                    assert!(
                        Instant::now() < deadline,
                        "checkpoint seal did not complete"
                    );
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("checkpoint seal callback failed: {}", error),
            }
        };
        assert!(owner.on_sealed(seal.token, result).unwrap());
        assert_eq!(owner.phase(owner_id), Some(DrainPhase::Active));
        PeerMsgHandler::new(&mut fsm, &mut ctx).try_advance_witness_owner();
        assert_eq!(
            owner.phase(owner_id),
            Some(DrainPhase::Sealing),
            "a completed checkpoint must attempt physical rollover even while the Store remains critical"
        );
        mark_shutdown();
        return;
    }

    // Even a missing Full leader must not cause a persistent election Ready
    // while seal holds the frontier. Keep the campaign pending for reopening.
    let frozen_term = fsm.peer.term();
    ctx.cfg.raft_base_tick_interval = ReadableDuration::millis(1);
    fsm.ticker.schedule(PEER_TICK_RAFT);
    fsm.peer.need_campaign = true;
    for _ in 0..ctx.cfg.raft_election_timeout_ticks * 2 {
        run_witness_gc_tick(&mut fsm, &mut ctx);
    }
    assert_eq!(fsm.peer.term(), frozen_term);
    assert_eq!(fsm.peer.get_role(), raft::StateRole::Follower);
    assert!(fsm.peer.need_campaign);
    assert!(io_receiver.try_recv().is_err());
    fsm.peer.need_campaign = false;

    // Sealing keeps Full's quorum alive even if its new-term no-op has
    // committed while W still has an uncommitted tail. Postpone the advertised
    // commit, preserving the frozen durable frontier and finite IO budget.
    let committed = fsm.peer.raft_group.raft.raft_log.committed;
    let last_index = fsm.peer.raft_group.raft.raft_log.last_index();
    assert!(committed < last_index);
    let mut heartbeat = RaftMessage::default();
    heartbeat
        .mut_message()
        .set_msg_type(MessageType::MsgHeartbeat);
    heartbeat.mut_message().set_from(2);
    heartbeat.mut_message().set_term(fsm.peer.term());
    // Do not process the queued IO seal or Ready callbacks. A safe heartbeat
    // ACK must still reach Full immediately, preserving quorum throughout
    // physical reclamation without consuming more owner IO.
    let transport = MockTransport::new();
    let sent_messages = transport.messages.clone();
    ctx.global.trans = Box::new(transport);
    let pending_callbacks = ctx.persist_readies.len();
    fsm.peer.last_applying_idx = fsm.peer.get_store().raft_state.last_preprocessed_index;
    for (round, advertised) in [committed, committed + 1, last_index + 1]
        .iter()
        .copied()
        .enumerate()
    {
        heartbeat.mut_message().set_commit(advertised);
        assert!(fsm.peer.bind_witness_drain_owner(&ctx, &mut heartbeat));
        assert_eq!(heartbeat.get_message().get_commit(), committed);
        fsm.peer
            .step(&mut ctx, heartbeat.get_message().clone())
            .unwrap();
        fsm.peer.handle_raft_ready(&mut ctx, None);
        let messages = sent_messages.lock().unwrap();
        assert_eq!(messages.len(), round + 1);
        let ack = messages[round].get_message();
        assert_eq!(ack.get_msg_type(), MessageType::MsgHeartbeatResponse);
        assert_eq!(ack.get_from(), fsm.peer.peer_id());
        assert_eq!(ack.get_to(), 2);
        assert_eq!(ack.get_term(), fsm.peer.term());
        assert_eq!(ctx.persist_readies.len(), pending_callbacks + round + 1);
        assert!(ctx.persist_readies.last().unwrap().raft_messages.is_empty());
        assert!(ctx.raft_wb.is_empty());
        assert!(io_receiver.try_recv().is_err());
        assert_eq!(fsm.peer.raft_group.raft.raft_log.committed, committed);
        assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), last_index);
        assert_eq!(owner.phase(owner_id), frozen_phase);
        assert_eq!(
            owner.record().unwrap().io_used().ready_batches,
            if recovery { 2 } else { 1 }
        );
    }

    // A wrong leader or term must not borrow this state-free heartbeat path.
    for (from, term) in [(3, fsm.peer.term()), (2, fsm.peer.term() + 1)] {
        let mut invalid = heartbeat.clone();
        invalid.mut_message().set_from(from);
        invalid.mut_message().set_term(term);
        invalid.mut_message().set_commit(last_index + 1);
        assert!(!fsm.peer.bind_witness_drain_owner(&ctx, &mut invalid));
        assert_eq!(invalid.get_message().get_commit(), last_index + 1);
    }

    let mut append = heartbeat.clone();
    append.mut_message().set_msg_type(MessageType::MsgAppend);
    assert!(!fsm.peer.bind_witness_drain_owner(&ctx, &mut append));

    mark_shutdown();
}

#[test]
fn test_witness_owner_gc_budget_failure_does_not_advance_memory() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut ctx, _dir) = build_witness_gc_env_with_options(true, 10);
    let raft = ctx.global.engines.raft.clone();
    let region = fsm.peer.region().clone();
    let owner = Arc::new(StoreDrainOwner::load(&raft).unwrap());
    let candidate = DrainOwnerRecord::candidate(
        &region,
        fsm.peer.peer_id(),
        fsm.peer.term(),
        DrainStart {
            data_persisted_index: 10,
            truncated_index: RAFT_INIT_LOG_INDEX,
            last_index: 15,
        },
        DrainLimits {
            business_bytes: 1024,
            io: OwnerIoLimits {
                uncompressed_bytes: 1 << 20,
                log_entries: 64,
                peer_images: 2,
                ready_batches: 2,
                manifest_growth_bytes: 1 << 20,
            },
            recovery_io: OwnerIoLimits {
                uncompressed_bytes: 1 << 17,
                log_entries: 16,
                peer_images: 2,
                ready_batches: 1,
                manifest_growth_bytes: 1 << 17,
            },
            full_control_entries: 8,
        },
    )
    .unwrap();
    let owner_id = candidate.id();
    owner.try_select(candidate, &raft).unwrap();
    ctx.global.witness_drain_owner = Some(owner.clone());
    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    ctx.owner_io_sender = Some(io_sender);

    // Consume the one planned IO task with a durable control cursor. The GC
    // must fail before touching PeerStorage when its own task cannot be paid.
    let mut cursor = rfengine::WriteBatch::new();
    fsm.peer.get_store().write_witness_apply_state(&mut cursor);
    let token = owner.prepare_state_write(owner_id, &mut cursor).unwrap();
    ctx.publish_owner_state(cursor, token);
    let prior = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    raft.persist(prior.raft_wb).unwrap();
    owner.on_persisted(prior.drain_token.unwrap());

    set_witness_raft_disk_used_percent(&mut fsm, ctx.cfg.witness_raft_disk_gc_high_watermark);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            run_witness_gc_tick(&mut fsm, &mut ctx)
        }))
        .is_err()
    );
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    assert_eq!(
        load_raft_truncated_state(&raft, 1).unwrap().get_index(),
        RAFT_INIT_LOG_INDEX
    );
    assert!(ctx.raft_wb.is_empty());
    assert!(io_receiver.try_recv().is_err());
    mark_shutdown();
}

#[test]
fn test_witness_gc_watermark_update_preserves_data_control_and_recovery_pins() {
    fn status(fsm: &mut PeerFsm, ctx: &mut RaftContext) -> WitnessLogGcStatus {
        let (sender, receiver) = std::sync::mpsc::channel();
        PeerMsgHandler::new(fsm, ctx).handle_msgs(&mut vec![Box::new(PeerMsg::CasualMessage(
            CasualMessage::WitnessE2eRegionState {
                callback: Box::new(move |state| {
                    sender.send(state).unwrap();
                }),
            },
        ))]);
        receiver
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .witness_gc
            .unwrap()
    }
    let (mut fsm, mut ctx, _dir) = build_witness_gc_env();
    let raft = ctx.global.engines.raft.clone();
    // A safe checkpoint authorizes truncation but does not force it while the
    // Raft device remains below the configured high watermark.
    let mut pressure = Box::new(super::super::witness_pressure::WitnessPressure::default());
    let (sample_id, received) = pressure.start_sample(Duration::ZERO).unwrap();
    pressure.complete_sample(
        sample_id,
        received,
        super::super::witness_pressure::WitnessResourceSample {
            usage: Some(
                raft.retained_log_usage_after(fsm.peer.peer_id(), 10)
                    .unwrap(),
            ),
            available: Some(u64::MAX),
            used_percent: Some(ctx.cfg.witness_raft_disk_gc_high_watermark - 10),
        },
    );
    fsm.peer.witness_pressure = Some(pressure);
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    let before = status(&mut fsm, &mut ctx);
    assert_eq!(before.safe_max_index, Some(10));
    assert!(!before.requested_by_disk_pressure);
    assert!(before.resources_normal);
    assert!(!before.store_owner_active);

    // A live policy update can request reclamation using the same fresh disk
    // sample. It changes neither the checkpoint nor any recovery/topology pin.
    ctx.cfg.witness_raft_disk_gc_high_watermark -= 10;
    let updated = status(&mut fsm, &mut ctx);
    assert!(updated.requested_by_disk_pressure);
    assert!(updated.resources_normal);
    assert_eq!(updated.safe_max_index, before.safe_max_index);
    // A W leader pins the recovery suffix, even under extreme size pressure.
    ctx.cfg.raft_log_gc_size_limit = Some(tikv_util::config::ReadableSize(1));
    fsm.peer.raft_group.raft.state = Leader;
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    fsm.peer.raft_group.raft.state = Follower;

    // Parent/dependent protection takes precedence over local file progress.
    raft.add_dependent(1, 99);
    assert!(status(&mut fsm, &mut ctx).has_dependents);
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    raft.remove_dependent(1, 99);
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = Some(Box::default());
    assert!(status(&mut fsm, &mut ctx).parent_region_id.is_some());
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = None;

    // Control effects can lag the file boundary. A pending truncate cannot
    // bypass this limit, and cannot stall later control progress.
    fsm.peer.pending_truncate = Some((6, 14));
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(8, 6));
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), 8);
    raft.write(std::mem::take(&mut ctx.raft_wb)).unwrap();
    assert_eq!(
        load_witness_apply_state(&raft, 1)
            .unwrap()
            .unwrap()
            .applied_index,
        8
    );
    assert!(raft.get_term(1, 8).is_none());
    assert_eq!(raft.get_term(1, 9), Some(6));

    // Finishing control apply permits the data boundary, never meta.seq or
    // last_index. A W has no right to advance data_sequence by itself.
    fsm.peer
        .mut_store()
        .set_applied_state(RaftApplyState::new(15, 6));
    run_witness_gc_tick(&mut fsm, &mut ctx);
    assert_eq!(fsm.peer.get_store().truncated_index(), 10);
    raft.write(std::mem::take(&mut ctx.raft_wb)).unwrap();
    assert_eq!(load_engine_meta(&raft, 1, 1).unwrap().data_sequence, 10);
    assert_eq!(
        load_witness_apply_state(&raft, 1)
            .unwrap()
            .unwrap()
            .applied_index,
        15
    );
    assert_eq!(raft.get_term(1, 11), Some(6));
    set_properties(Some(GroupProperties::default()));
    mark_shutdown();
}

#[test]
fn test_witness_owner_gc_crash_child() {
    let Ok(marker) = std::env::var("CSE_WITNESS_OWNER_GC_CRASH_MARKER") else {
        return;
    };
    let (mut fsm, mut ctx, dir) = build_witness_gc_env_with_options(true, 10);
    std::fs::write(marker, dir.path().to_str().unwrap()).unwrap();
    let raft = ctx.global.engines.raft.clone();
    let owner = Arc::new(StoreDrainOwner::load(&raft).unwrap());
    let candidate = DrainOwnerRecord::candidate(
        fsm.peer.region(),
        fsm.peer.peer_id(),
        fsm.peer.term(),
        DrainStart {
            data_persisted_index: 10,
            truncated_index: RAFT_INIT_LOG_INDEX,
            last_index: 15,
        },
        DrainLimits {
            business_bytes: 1024,
            io: OwnerIoLimits {
                uncompressed_bytes: 1 << 20,
                log_entries: 64,
                peer_images: 2,
                ready_batches: 2,
                manifest_growth_bytes: 1 << 20,
            },
            recovery_io: OwnerIoLimits {
                uncompressed_bytes: 1 << 17,
                log_entries: 16,
                peer_images: 2,
                ready_batches: 1,
                manifest_growth_bytes: 1 << 17,
            },
            full_control_entries: 8,
        },
    )
    .unwrap();
    let owner_id = candidate.id();
    owner.try_select(candidate, &raft).unwrap();
    ctx.global.witness_drain_owner = Some(owner.clone());
    let phase = std::env::var("CSE_WITNESS_OWNER_GC_CRASH_PHASE").unwrap();
    if phase == "before-publish" {
        let mut batch = rfengine::WriteBatch::new();
        let plan = fsm
            .peer
            .get_store()
            .plan_witness_raft_log_gc(&mut batch, 15)
            .unwrap();
        let _token = owner.prepare_state_write(owner_id, &mut batch).unwrap();
        assert_eq!(fsm.peer.get_store().truncated_index(), RAFT_INIT_LOG_INDEX);
        assert_eq!(plan.get_index(), 10);
        // Crash with a paid prospective batch that has not entered rfengine.
        std::process::exit(86);
    }
    let (io_sender, io_receiver) = tikv_util::mpsc::unbounded();
    ctx.owner_io_sender = Some(io_sender);
    set_witness_raft_disk_used_percent(&mut fsm, ctx.cfg.witness_raft_disk_gc_high_watermark);
    run_witness_gc_tick(&mut fsm, &mut ctx);
    let funded = match io_receiver.try_recv().unwrap().unwrap() {
        IoWorkerTask::IoTask(task) => task,
        IoWorkerTask::Barrier { .. } => panic!("unexpected IO barrier"),
        IoWorkerTask::SelectWitnessOwner { .. } => panic!("unexpected owner selection"),
        IoWorkerTask::SealWitnessOwner { .. } => panic!("unexpected owner seal"),
        IoWorkerTask::UpdateConfig { .. } => panic!("unexpected IO config task"),
    };
    assert!(funded.drain_token.is_some());
    if phase == "after-persist" {
        raft.persist(funded.raft_wb).unwrap();
    }
    // Stop without the persistence callback, engine close, or destructor.
    std::process::exit(86);
}

#[test]
fn test_witness_owner_gc_restores_atomic_batch_after_crash() {
    let parent = ::test_util::temp_dir("witness_owner_gc_crash", true);
    for phase in ["before-publish", "before-persist", "after-persist"] {
        let marker = parent.path().join(phase);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::tests::test_peer_fsm::test_witness_owner_gc_crash_child",
                "--nocapture",
            ])
            .env("CSE_WITNESS_OWNER_GC_CRASH_MARKER", &marker)
            .env("CSE_WITNESS_OWNER_GC_CRASH_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let dir = std::path::PathBuf::from(std::fs::read_to_string(&marker).unwrap());
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.wal_sync_dir = dir.join("wal").to_str().unwrap().to_owned();
        let raft = rfengine::RfEngine::open_with_io_budget(
            &dir.join("rfengine"),
            &cfg,
            Some(&dir),
            None,
            rfengine::IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap();
        let persisted = phase == "after-persist";
        assert_eq!(
            load_raft_truncated_state(&raft, 1).unwrap().get_index(),
            if persisted { 10 } else { RAFT_INIT_LOG_INDEX }
        );
        assert_eq!(
            StoreDrainOwner::load(&raft).unwrap().record().is_some(),
            persisted
        );
        assert_eq!(load_engine_meta(&raft, 1, 1).unwrap().data_sequence, 10);
        assert_eq!(
            load_witness_apply_state(&raft, 1)
                .unwrap()
                .unwrap()
                .applied_index,
            15
        );
        raft.close_writer();
        drop(raft);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn test_witness_gc_crash_child() {
    let Ok(marker) = std::env::var("CSE_WITNESS_GC_CRASH_MARKER") else {
        return;
    };
    let (mut fsm, mut ctx, dir) = build_witness_gc_env();
    std::fs::write(marker, dir.path().to_str().unwrap()).unwrap();
    fsm.peer
        .mut_store()
        .truncate_witness_raft_log(&mut ctx.raft_wb, 15);
    let wb = std::mem::take(&mut ctx.raft_wb);
    ctx.global.engines.raft.apply(&wb);
    if std::env::var("CSE_WITNESS_GC_CRASH_PHASE").unwrap() == "after-persist" {
        ctx.global.engines.raft.persist(wb).unwrap();
    }
    // Terminate without destructors, engine close or graceful node shutdown.
    // Also give background reclamation a chance to observe the memory update.
    std::thread::sleep(Duration::from_millis(100));
    std::process::exit(86);
}

#[test]
fn test_witness_gc_recovers_atomic_boundary_after_crash() {
    let parent = ::test_util::temp_dir("witness_gc_crash", true);
    for phase in ["before-persist", "after-persist"] {
        let marker = parent.path().join(phase);
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "store::tests::test_peer_fsm::test_witness_gc_crash_child",
                "--nocapture",
            ])
            .env("CSE_WITNESS_GC_CRASH_MARKER", &marker)
            .env("CSE_WITNESS_GC_CRASH_PHASE", phase)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(86),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let dir = std::path::PathBuf::from(std::fs::read_to_string(&marker).unwrap());
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.wal_sync_dir = dir.join("wal").to_str().unwrap().to_owned();
        let raft = rfengine::RfEngine::open(&dir.join("rfengine"), &cfg, Some(&dir), None).unwrap();
        let expected = if phase == "before-persist" {
            RAFT_INIT_LOG_INDEX
        } else {
            10
        };
        assert_eq!(
            load_raft_truncated_state(&raft, 1).unwrap().get_index(),
            expected
        );
        assert_eq!(load_engine_meta(&raft, 1, 1).unwrap().data_sequence, 10);
        assert_eq!(
            load_witness_apply_state(&raft, 1)
                .unwrap()
                .unwrap()
                .applied_index,
            15
        );
        assert_eq!(raft.get_term(1, expected + 1), Some(6));
        if phase == "after-persist" {
            assert!(raft.get_term(1, 10).is_none());
            assert!(super::super::file_refs::legacy_dfs_gc_fenced(&raft));
        }
        raft.close_writer();
        drop(raft);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[path = "test_witness_transfer_topology.rs"]
mod witness_transfer_topology_tests;

#[test]
fn test_restore_rejects_zero_incarnation_before_committing_control() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut ctx, _dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.r.state = Leader;
    let mut change = kvengine::new_change_set(
        fsm.peer.region_id,
        fsm.peer.region().get_region_epoch().get_version(),
    );
    change
        .mut_restore_shard()
        .set_outer_start(raw_start_key(fsm.peer.region()));
    change
        .mut_restore_shard()
        .set_outer_end(raw_end_key(fsm.peer.region()));
    let proposals = ctx.raft_metrics.propose.all.get();
    let last_index = fsm.peer.get_store().last_index();
    PeerMsgHandler::new(&mut fsm, &mut ctx).on_restore_shard(
        change,
        None,
        callback_expect_err_msg("invalid restore version"),
    );
    assert_eq!(ctx.raft_metrics.propose.all.get(), proposals);
    assert_eq!(fsm.peer.get_store().last_index(), last_index);
    mark_shutdown();
}

#[path = "test_witness_pressure.rs"]
mod witness_pressure_tests;
