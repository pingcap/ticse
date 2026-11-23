// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{HashSet, VecDeque},
    thread,
    time::Duration,
};

use kvengine::{
    ShardMeta,
    table::{
        InnerKey,
        file::{File, InMemFile},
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
    store::{LocksStatus, fsm::ChangeObserver, metrics::LOAD_BASE_SPLIT_EVENT, util::LeaseState},
};
use tikv_util::{
    codec::bytes::encode_bytes,
    config::ReadableDuration,
    thread_group::{GroupProperties, mark_shutdown, set_properties},
    worker::{ReceiverWrapper, Worker},
};
use txn_types::{Key, Lock, LockType, PessimisticLock, TimeStamp};

use super::*;
use crate::{
    Error, RaftRouter,
    store::{initial_region, *},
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

// Process role changes before storing and advancing Ready, as the peer worker
// does.
fn process_role_change_ready(fsm: &mut PeerFsm, ctx: &mut RaftContext) -> Option<raft::StateRole> {
    let mut ready = fsm.peer.raft_group.ready();
    let role = ready.ss().map(|ss| ss.raft_state);
    let ready_number = ready.number();
    fsm.peer.on_role_changed(ctx, &ready);
    let preprocessed = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(ctx, &mut ready, preprocessed);
    let mut persist = std::mem::take(&mut ctx.persist);
    ctx.global
        .engines
        .raft
        .write(std::mem::take(persist.unclassified_writes()))
        .unwrap();
    fsm.peer.raft_group.advance_append_async(ready);
    fsm.peer.raft_group.on_persist_ready(ready_number);
    role
}

fn initialize_leader_lease(
    fsm: &mut PeerFsm,
    ctx: &mut RaftContext,
) -> raftstore::store::util::RemoteLease {
    ctx.global
        .readers
        .pin()
        .insert(fsm.region_id(), ReadDelegate::from_peer(&fsm.peer));
    fsm.peer.raft_group.raft.become_candidate();
    fsm.peer.raft_group.raft.become_leader();
    assert_eq!(process_role_change_ready(fsm, ctx), Some(Leader));
    fsm.peer
        .txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            Key::from_raw(b"key"),
            PessimisticLock {
                primary: b"primary".to_vec().into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 3000,
                for_update_ts: 10.into(),
                min_commit_ts: 0.into(),
                last_change_ts: 0.into(),
                versions_to_last_change: 0,
            },
        )])
        .unwrap();
    ctx.global
        .readers
        .pin()
        .get(&fsm.region_id())
        .unwrap()
        .leader_lease
        .clone()
        .unwrap()
}

#[rstest::rstest]
#[case::pre_candidate(true, PreCandidate)]
#[case::candidate(false, Candidate)]
fn test_cold_campaign_expires_old_leader_lease(
    #[case] prevote: bool,
    #[case] expected_role: raft::StateRole,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
    fsm.peer.raft_group.raft.pre_vote = prevote;
    let old_lease = initialize_leader_lease(&mut fsm, &mut raft_ctx);
    let lease_check_ts = tikv_util::time::monotonic_raw_now();
    assert_eq!(old_lease.inspect(Some(lease_check_ts)), LeaseState::Valid);

    // A higher-term vote and a foreground request share one inbox batch.
    fsm.peer.saturate_election_elapsed();
    fsm.peer.set_cold_state(ColdPeerState::Cold, "test");
    let mut vote = RaftMessage::default();
    vote.set_region_id(fsm.region_id());
    vote.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    vote.set_from_peer(new_peer(2, 2));
    vote.set_to_peer(fsm.peer.peer.clone());
    let message = vote.mut_message();
    message.set_msg_type(MessageType::MsgRequestVote);
    message.set_from(2);
    message.set_to(fsm.peer.peer_id());
    message.set_term(fsm.peer.term() + 1);
    handle_peer_msgs(
        &mut fsm,
        &mut raft_ctx,
        vec![
            PeerMsg::RaftMessage(vote),
            PeerMsg::CasualMessage(CasualMessage::CheckLeader {
                shard_ver: 0,
                callback: Callback::None,
            }),
        ],
    );
    assert_eq!(fsm.peer.raft_group.raft.state, expected_role);
    assert_eq!(
        process_role_change_ready(&mut fsm, &mut raft_ctx),
        Some(expected_role)
    );
    assert_eq!(old_lease.inspect(Some(lease_check_ts)), LeaseState::Expired);
    {
        let locks = fsm.peer.txn_ext.pessimistic_locks.read();
        assert_eq!(locks.status, LocksStatus::NotLeader);
        assert!(locks.is_empty());
    }

    // Quorum responses elect this peer later, without ever reporting Follower.
    if prevote {
        let mut response = raft_proto::eraftpb::Message::default();
        response.set_msg_type(MessageType::MsgRequestPreVoteResponse);
        response.set_from(2);
        response.set_to(fsm.peer.peer_id());
        response.set_term(fsm.peer.term() + 1);
        fsm.peer.raft_group.step(response).unwrap();
        assert_eq!(
            process_role_change_ready(&mut fsm, &mut raft_ctx),
            Some(Candidate)
        );
    }
    let mut response = raft_proto::eraftpb::Message::default();
    response.set_msg_type(MessageType::MsgRequestVoteResponse);
    response.set_from(2);
    response.set_to(fsm.peer.peer_id());
    response.set_term(fsm.peer.term());
    fsm.peer.raft_group.step(response).unwrap();
    assert_eq!(
        process_role_change_ready(&mut fsm, &mut raft_ctx),
        Some(Leader)
    );
    let readers = raft_ctx.global.readers.pin();
    let reader = readers.get(&fsm.region_id()).unwrap();
    let new_lease = reader.leader_lease.as_ref().unwrap();
    assert_eq!(reader.term, fsm.peer.term());
    assert_eq!(new_lease.term(), fsm.peer.term());
    assert_eq!(new_lease.inspect(None), LeaseState::Valid);
    assert_eq!(old_lease.inspect(Some(lease_check_ts)), LeaseState::Expired);
    mark_shutdown();
}

#[rstest::rstest]
#[case::pre_vote(true, false)]
#[case::no_pre_vote(false, false)]
#[case::single_ready(false, true)]
fn test_first_election_preserves_inherited_pessimistic_locks(
    #[case] prevote: bool,
    #[case] single_ready: bool,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    raft_ctx
        .global
        .readers
        .pin()
        .insert(fsm.region_id(), ReadDelegate::from_peer(&fsm.peer));
    fsm.peer.raft_group.raft.pre_vote = prevote;

    // Split children inherit locks before processing their first election Ready.
    let key = Key::from_raw(b"inherited");
    fsm.peer
        .txn_ext
        .pessimistic_locks
        .write()
        .insert(vec![(
            key.clone(),
            PessimisticLock {
                primary: b"primary".to_vec().into_boxed_slice(),
                start_ts: 10.into(),
                ttl: 3000,
                for_update_ts: 10.into(),
                min_commit_ts: 0.into(),
                last_change_ts: 0.into(),
                versions_to_last_change: 0,
            },
        )])
        .unwrap();
    fsm.peer.raft_group.campaign().unwrap();
    if !single_ready {
        assert_eq!(
            process_role_change_ready(&mut fsm, &mut raft_ctx),
            Some(if prevote { PreCandidate } else { Candidate })
        );
        assert!(
            fsm.peer
                .txn_ext
                .pessimistic_locks
                .read()
                .get(&key)
                .is_some()
        );
    }
    if prevote {
        let mut response = raft_proto::eraftpb::Message::default();
        response.set_msg_type(MessageType::MsgRequestPreVoteResponse);
        response.set_from(2);
        response.set_to(fsm.peer.peer_id());
        response.set_term(fsm.peer.term() + 1);
        fsm.peer.raft_group.step(response).unwrap();
        assert_eq!(
            process_role_change_ready(&mut fsm, &mut raft_ctx),
            Some(Candidate)
        );
        assert!(
            fsm.peer
                .txn_ext
                .pessimistic_locks
                .read()
                .get(&key)
                .is_some()
        );
    }
    let mut response = raft_proto::eraftpb::Message::default();
    response.set_msg_type(MessageType::MsgRequestVoteResponse);
    response.set_from(2);
    response.set_to(fsm.peer.peer_id());
    response.set_term(fsm.peer.term());
    fsm.peer.raft_group.step(response).unwrap();
    assert_eq!(
        process_role_change_ready(&mut fsm, &mut raft_ctx),
        Some(Leader)
    );
    {
        let locks = fsm.peer.txn_ext.pessimistic_locks.read();
        assert_eq!(locks.status, LocksStatus::Normal);
        assert_eq!(locks.term, fsm.peer.term());
        assert_eq!(
            locks.version,
            fsm.peer.region().get_region_epoch().get_version()
        );
        let (lock, deleted) = locks
            .get(&key)
            .expect("inherited lock must survive election");
        assert_eq!(lock.start_ts, 10.into());
        assert!(!deleted);
    }

    // Once this peer has led, stepping down must still discard its locks.
    let term = fsm.peer.term();
    fsm.peer.raft_group.raft.become_follower(term, 2);
    assert_eq!(
        process_role_change_ready(&mut fsm, &mut raft_ctx),
        Some(Follower)
    );
    let locks = fsm.peer.txn_ext.pessimistic_locks.read();
    assert_eq!(locks.status, LocksStatus::NotLeader);
    assert!(locks.is_empty());
    mark_shutdown();
}

#[test]
fn test_leader_lease_preserved_for_same_term_ready() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let lease = initialize_leader_lease(&mut fsm, &mut raft_ctx);
    let lease_check_ts = tikv_util::time::monotonic_raw_now();

    fsm.peer.raft_group.raft.ping();
    assert_eq!(process_role_change_ready(&mut fsm, &mut raft_ctx), None);
    assert_eq!(lease.inspect(Some(lease_check_ts)), LeaseState::Valid);
    let locks = fsm.peer.txn_ext.pessimistic_locks.read();
    assert_eq!(locks.status, LocksStatus::Normal);
    assert!(!locks.is_empty());
    mark_shutdown();
}

#[test]
fn test_leader_lease_expires_on_same_term_pre_candidate() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let lease = initialize_leader_lease(&mut fsm, &mut raft_ctx);
    let lease_check_ts = tikv_util::time::monotonic_raw_now();

    // Losing quorum can step down without changing the term. Pre-vote also
    // keeps the term unchanged, so term checks alone cannot revoke this lease.
    let term = fsm.peer.term();
    fsm.peer
        .raft_group
        .raft
        .become_follower(term, raft::INVALID_ID);
    fsm.peer.raft_group.campaign().unwrap();
    assert_eq!(fsm.peer.term(), term);
    assert_eq!(
        process_role_change_ready(&mut fsm, &mut raft_ctx),
        Some(PreCandidate)
    );
    assert_eq!(lease.inspect(Some(lease_check_ts)), LeaseState::Expired);
    assert_eq!(
        fsm.peer.txn_ext.pessimistic_locks.read().status,
        LocksStatus::NotLeader
    );
    mark_shutdown();
}

#[test]
fn test_leader_lease_replaced_when_reelection_has_no_soft_state_change() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig::default());
    let old_lease = initialize_leader_lease(&mut fsm, &mut raft_ctx);
    let lease_check_ts = tikv_util::time::monotonic_raw_now();
    assert_eq!(old_lease.inspect(Some(lease_check_ts)), LeaseState::Valid);

    // Coalesce a complete re-election into one Ready with only a changed term.
    let term = fsm.peer.term();
    fsm.peer
        .raft_group
        .raft
        .become_follower(term, raft::INVALID_ID);
    fsm.peer.raft_group.raft.become_candidate();
    fsm.peer.raft_group.raft.become_leader();
    assert_eq!(process_role_change_ready(&mut fsm, &mut raft_ctx), None);
    let readers = raft_ctx.global.readers.pin();
    let reader = readers.get(&fsm.region_id()).unwrap();
    assert_eq!(reader.term, fsm.peer.term());
    let new_lease = reader.leader_lease.as_ref().unwrap();
    assert_eq!(new_lease.term(), fsm.peer.term());
    assert_eq!(new_lease.inspect(None), LeaseState::Valid);
    assert_eq!(old_lease.inspect(Some(lease_check_ts)), LeaseState::Expired);
    let locks = fsm.peer.txn_ext.pessimistic_locks.read();
    assert_eq!(locks.status, LocksStatus::Normal);
    assert_eq!(locks.term, fsm.peer.term());
    assert!(locks.is_empty());
    let max_ts_status = fsm
        .peer
        .txn_ext
        .max_ts_sync_status
        .load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(max_ts_status >> 32, fsm.peer.term());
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
        assert!(raft_ctx.persist.get_state(peer_id, key).is_none());
    }

    // Once initial flush removes the parent, the next long-check can delete the
    // old version.
    fsm.peer.mut_store().shard_meta.as_mut().unwrap().parent = None;
    tick_peer(&mut fsm, &mut raft_ctx);
    for key in &old_state_keys {
        assert_eq!(raft_ctx.persist.get_state(peer_id, key), Some(&[][..]));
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

fn pessimistic_lock_request(fsm: &PeerFsm) -> RaftCmdRequest {
    let mut builder = CustomBuilder::new();
    builder.set_type(rlog::CustomRaftLogType::PessimisticLock);
    builder.append_lock(b"key", b"value");
    let mut req = RaftCmdRequest::default();
    req.set_custom_request(builder.build());
    let header = req.mut_header();
    header.set_region_id(fsm.peer.region().id);
    header.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
    header.set_peer(fsm.peer.peer.clone());
    req
}

#[test]
fn test_raft_io_reorder_marks_inline_mvcc_origin_not_log_type() {
    set_properties(Some(GroupProperties::default()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();
    let req = pessimistic_lock_request(&fsm);
    let inline = RaftCommand::new_inline_mvcc(req.clone(), TraceContext::default(), Callback::None);
    let internal = RaftCommand::new(req, TraceContext::default(), Callback::None);
    let mut inbox = vec![
        Box::new(PeerMsg::RaftCommand(inline)),
        Box::new(PeerMsg::RaftCommand(internal)),
    ];
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).handle_msgs(&mut inbox);
    let ready = fsm.peer.raft_group.ready();
    let [inline, internal] = ready.entries().as_slice() else {
        panic!("expected two proposals, got {:?}", ready.entries());
    };
    assert_eq!(inline.get_data(), internal.get_data());
    assert!(ProposalContext::allows_independent_peer_persist(
        &inline.context
    ));
    assert!(internal.context.is_empty());
    mark_shutdown();
}

fn follower_append_ready(fsm: &mut PeerFsm, entries: Vec<Entry>) -> raft::Ready {
    let store = fsm.peer.get_store();
    let mut append = raft_proto::eraftpb::Message::default();
    append.set_msg_type(MessageType::MsgAppend);
    append.set_from(2);
    append.set_to(fsm.peer.peer_id());
    append.set_term(fsm.peer.term() + 1);
    append.set_index(store.last_index());
    append.set_log_term(store.last_term());
    append.set_commit(store.commit_index());
    append.set_entries(entries.into());
    fsm.peer.raft_group.step(append).unwrap();
    let ready = fsm.peer.raft_group.ready();
    assert!(!ready.entries().is_empty());
    assert!(ready.committed_entries().is_empty());
    ready
}

#[test]
fn test_raft_io_reorder_uncommitted_follower_entries_require_permission() {
    ::test_util::init_log_for_test();
    let allow = ProposalContext::INDEPENDENT_PEER_PERSIST.bits();
    for (contexts, initial_barrier, expected_barrier) in [
        (vec![vec![allow]], false, false),
        (
            vec![vec![allow | ProposalContext::ENCRYPTED.bits()]],
            false,
            false,
        ),
        (vec![vec![]], false, true),
        (vec![vec![0x40]], false, true),
        (vec![vec![allow | 0x40]], false, true),
        (vec![vec![0, allow]], false, true),
        (vec![vec![], vec![allow]], false, true),
        (vec![vec![allow], vec![]], false, true),
        (vec![vec![allow]], true, true),
    ] {
        set_properties(Some(GroupProperties::default()));
        let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig::default());
        raft_ctx.cfg.io_worker_keyspace_fairness = true;
        if initial_barrier {
            raft_ctx
                .persist
                .require_barrier(BarrierReason::UnclassifiedWrite);
        }
        let lock_payload = pessimistic_lock_request(&fsm).write_to_bytes().unwrap();
        let first_index = fsm.peer.get_store().last_index() + 1;
        let entries: Vec<_> = contexts
            .iter()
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
    assert_eq!(
        fsm.peer.get_store().recovery_parent_id(&raft_ctx.persist),
        None
    );
    let region = fsm.peer.region().clone();
    let mut change_set = fsm
        .peer
        .get_store()
        .shard_meta
        .as_ref()
        .unwrap()
        .to_change_set();
    change_set.clear_parent();
    let index = fsm.peer.get_store().last_index() + 10;
    let term = fsm.peer.term() + 1;
    change_set.set_sequence(index);
    change_set.mut_snapshot().set_data_sequence(index);
    kvengine::set_shard_property(
        kvengine::TERM_KEY,
        change_set.mut_snapshot().mut_properties(),
        term.to_le_bytes().to_vec(),
    );
    let mut snapshot = raft_proto::eraftpb::Snapshot::default();
    snapshot.set_data(encode_snap_data(&region, &change_set));
    snapshot.mut_metadata().set_index(index);
    snapshot.mut_metadata().set_term(term);
    snapshot
        .mut_metadata()
        .mut_conf_state()
        .set_voters(vec![1, 2, 3]);
    let mut message = raft_proto::eraftpb::Message::default();
    message.set_msg_type(MessageType::MsgSnapshot);
    message.set_from(2);
    message.set_to(fsm.peer.peer_id());
    message.set_term(term);
    message.set_snapshot(snapshot);
    fsm.peer.raft_group.step(message).unwrap();
    let mut ready = fsm.peer.raft_group.ready();
    assert!(!ready.snapshot().is_empty());
    let preprocessed = fsm.peer.last_applying_idx;
    fsm.peer
        .mut_store()
        .handle_raft_ready(&mut raft_ctx, &mut ready, preprocessed);
    assert!(raft_ctx.persist.is_barrier());
    // No recovery-parent cleanup is needed; the snapshot itself is a barrier.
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

#[rstest::rstest]
#[case::no_buckets(false, CheckPolicy::Scan, 10, 1, 0, true)]
#[case::boundary_buckets(true, CheckPolicy::Scan, 10, 1, 0, true)]
#[case::usekey(false, CheckPolicy::Usekey, 10, 1, 0, false)]
#[case::empty(false, CheckPolicy::Scan, 0, 1, 0, false)]
#[case::single_key(false, CheckPolicy::Scan, 1, 1, 0, false)]
#[case::scan_limit(false, CheckPolicy::Scan, 1024, 1, 0, true)]
#[case::over_scan_limit(false, CheckPolicy::Scan, 1025, 1, 0, false)]
#[case::large_memtable(false, CheckPolicy::Scan, 10, 512 * 1024, 0, false)]
#[case::tombstone_limit(false, CheckPolicy::Scan, 10, 1, 1025, false)]
fn test_half_split_region_scan_memtable(
    #[case] enable_buckets: bool,
    #[case] policy: CheckPolicy,
    #[case] key_count: usize,
    #[case] value_size: usize,
    #[case] tombstones: usize,
    #[case] expect_split: bool,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler),
    });
    tikv_util::defer!(mark_shutdown());
    fsm.peer.raft_group.raft.state = Leader;
    let region = fsm.peer.region().clone();
    let region_id = region.get_id();
    assert!(!raft_ctx.cfg.enable_region_bucket);
    raft_ctx.cfg.enable_region_bucket = enable_buckets;
    // A test-only key threshold must not permit scanning a large memtable.
    raft_ctx.cfg.region_split_keys = 4;
    raft_ctx.global.split_validator.disable(region_id);
    if enable_buckets {
        let meta = pd_client::BucketMeta::new(
            &region,
            vec![
                region.get_start_key().to_vec(),
                region.get_end_key().to_vec(),
            ],
            raft_ctx.cfg.region_bucket_size.0,
        );
        fsm.peer.buckets = Some(pd_client::BucketStat {
            meta: Arc::new(meta),
            ..Default::default()
        });
    }

    let raw_start = raw_start_key(&region);
    let keys: Vec<_> = (0..key_count)
        .map(|i| [raw_start.as_slice(), format!("key_{i:04}").as_bytes()].concat())
        .collect();
    let value = vec![b'v'; value_size];
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(region_id);
    for key in &keys {
        wb.put(kvengine::WRITE_CF, key, &value, 0, &[], 1);
    }
    raft_ctx.global.engines.kv.write(&mut wb, &[]);
    let shard = raft_ctx.global.engines.kv.get_shard(region_id).unwrap();
    if tombstones > 0 {
        // Reconstructed memtables retain delete markers without an older SST.
        wb.reset(region_id);
        for i in 0..tombstones {
            let key = [raw_start.as_slice(), format!("deleted_{i:04}").as_bytes()].concat();
            wb.delete(kvengine::WRITE_CF, &key, 1);
        }
        shard
            .get_writable_mem_table()
            .get_cf(kvengine::WRITE_CF)
            .put_batch_preserve_tombstones(wb.get_cf_mut(kvengine::WRITE_CF), kvengine::WRITE_CF);
    }
    assert!(shard.get_suggest_split_key(0).is_none());
    assert_eq!(
        shard.get_writable_mem_table_state().0 > 4 * 1024 * 1024,
        value_size > 1
    );

    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        policy,
        SplitSource::Pd("test"),
    );
    if expect_split {
        match pd_receiver
            .recv_timeout(TASK_RECV_TIMEOUT)
            .unwrap()
            .unwrap()
        {
            PdTask::AskBatchSplit {
                split_keys, reason, ..
            } => {
                assert_eq!(
                    split_keys,
                    vec![Key::from_raw(&keys[key_count / 2]).into_encoded()]
                );
                util::check_key_in_region_exclusive(&split_keys[0], &region).unwrap();
                assert_eq!(reason, SplitReason::Admin);
            }
            other => panic!("unexpected PD task: {}", other),
        }
    }
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());
}

#[rstest::rstest]
#[case::two_rows(0, b"l", b"z", b"n")]
#[case::outside_scan_budget(1025, b"l", b"r", b"n")]
#[case::unbounded_start(0, b"", b"z", b"e")]
#[case::unbounded_end(0, b"l", b"", b"n")]
fn test_half_split_region_scan_live_region_memtable(
    #[case] outside_keys: usize,
    #[case] start: &[u8],
    #[case] end: &[u8],
    #[case] expected: &[u8],
    #[values(false, true)] with_keyspace: bool,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = if with_keyspace {
        cold_test_region()
    } else {
        initial_region(1, 1, 1)
    };
    let prefix = raw_start_key(&region);
    let outer_key = |key: &[u8]| [prefix.as_slice(), key].concat();
    region.set_start_key(encode_bytes(&outer_key(b"a")));
    region.set_end_key(encode_bytes(&outer_key(b"z")));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(region.get_id());
    for key in [b"b", b"c", b"d", b"e", b"f", b"m", b"n"] {
        wb.put(kvengine::WRITE_CF, &outer_key(key), b"v", 0, &[], 1);
    }
    // Neither side of the live range may consume the physical-key budget.
    for i in 0..outside_keys {
        for key in [format!("b_{i:04}"), format!("s_{i:04}")] {
            wb.put(
                kvengine::WRITE_CF,
                &outer_key(key.as_bytes()),
                b"v",
                0,
                &[],
                1,
            );
        }
    }
    raft_ctx.global.engines.kv.write(&mut wb, &[]);

    // Keep the shard at [a, z) while the peer's live bounds change.
    region.set_start_key(if start.is_empty() {
        vec![]
    } else {
        encode_bytes(&outer_key(start))
    });
    region.set_end_key(if end.is_empty() {
        vec![]
    } else {
        encode_bytes(&outer_key(end))
    });
    fsm.peer.mut_store().set_region(region.clone());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&outer_key(expected))
    );
}

#[rstest::rstest]
fn test_half_split_region_scan_live_region_ssts(#[values(false, true)] third_sst: bool) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    let outer_key = |key: &[u8]| [prefix.as_slice(), key].concat();
    region.set_start_key(encode_bytes(&outer_key(b"a")));
    region.set_end_key(encode_bytes(&outer_key(b"z")));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;
    let mut tables: Vec<[&[u8]; 2]> = vec![[b"b", b"c"], [b"m", b"n"]];
    if third_sst {
        tables.push([b"p", b"q"]);
    }
    install_half_split_test_ssts(&raft_ctx, &region, &tables);

    region.set_start_key(encode_bytes(&outer_key(b"l")));
    fsm.peer.mut_store().set_region(region.clone());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    // m is the child's first row. Use the later SST start, or scan to n.
    let expected: &[u8] = if third_sst { b"p" } else { b"n" };
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&outer_key(expected))
    );
}

// L1 boundaries can provide a split candidate even when they cannot form
// buckets.
fn install_half_split_test_ssts(
    raft_ctx: &RaftContext,
    region: &metapb::Region,
    tables: &[[&[u8]; 2]],
) {
    use kvengine::table::{
        ChecksumType, NO_COMPRESSION, Value,
        sstable::{BlockCache, SsTable, builder::Builder},
    };

    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    let prefix = raw_start_key(region)[..4].to_vec();
    let value_buf = Value::encode_buf(0, &[], 1, b"value");
    let value = Value::decode(&value_buf);
    for (i, bounds) in tables.iter().enumerate() {
        let id = 100 + i as u64;
        let mut builder = Builder::new(id, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
        for key in bounds {
            builder
                .add(InnerKey::from_inner_buf(key), &value, None)
                .unwrap();
        }
        let mut buf = Vec::new();
        let result = builder.finish(0, &mut buf).unwrap();
        let create = kvengine::util::new_table_create_pb(
            id,
            1,
            kvengine::WRITE_CF as i32,
            [prefix.as_slice(), bounds[0]].concat(),
            [prefix.as_slice(), bounds[1]].concat(),
            result.meta_offset,
        );
        cs.change_set
            .mut_ingest_files()
            .mut_table_creates()
            .push(create);
        let table = SsTable::new(
            Arc::new(InMemFile::new(id, buf.into())),
            BlockCache::None,
            kvengine::EncryptionState::Disabled,
        )
        .unwrap();
        cs.ln_tables.insert(id, table);
    }
    raft_ctx.global.engines.kv.apply_change_set(&cs).unwrap();
}

#[rstest::rstest]
#[case::in_range(b"a", b"z", true)]
#[case::unbounded_end(b"a", b"", true)]
#[case::at_start(b"m", b"z", false)]
#[case::before_start(b"n", b"z", false)]
#[case::at_end(b"a", b"m", false)]
#[case::after_end(b"a", b"c", false)]
fn test_half_split_region_sst_boundary(
    #[case] start: &[u8],
    #[case] end: &[u8],
    #[case] suggested_key_in_range: bool,
    #[values(CheckPolicy::Scan, CheckPolicy::Approximate, CheckPolicy::Usekey)] policy: CheckPolicy,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    region.set_start_key(encode_bytes(&[prefix.as_slice(), b"a"].concat()));
    region.set_end_key(encode_bytes(&[prefix.as_slice(), b"z"].concat()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    tikv_util::defer!(mark_shutdown());
    fsm.peer.raft_group.raft.state = Leader;
    install_half_split_test_ssts(&raft_ctx, &region, &[[b"a", b"c"], [b"m", b"n"]]);
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    let expected_key = [prefix.as_slice(), b"m"].concat();
    assert_eq!(
        shard
            .get_suggest_split_key(raft_ctx.cfg.region_bucket_size.0)
            .unwrap()
            .as_ref(),
        expected_key.as_slice()
    );
    assert!(shard.get_evenly_split_keys(3, 0).is_none());

    // The live shard may have a wider range than the peer during version changes.
    region.set_start_key(encode_bytes(&[prefix.as_slice(), start].concat()));
    region.set_end_key(if end.is_empty() {
        Vec::new()
    } else {
        encode_bytes(&[prefix.as_slice(), end].concat())
    });
    fsm.peer.mut_store().set_region(region.clone());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        policy,
        SplitSource::Pd("test"),
    );
    let scan_fallback_key: Option<&[u8]> = match (policy, start, end) {
        (CheckPolicy::Scan, b"m", b"z") => Some(b"n"),
        (CheckPolicy::Scan, b"a", b"m") => Some(b"c"),
        _ => None,
    };
    if policy == CheckPolicy::Scan && (suggested_key_in_range || scan_fallback_key.is_some()) {
        let expected_key = scan_fallback_key
            .map(|key| [prefix.as_slice(), key].concat())
            .unwrap_or(expected_key);
        match pd_receiver
            .recv_timeout(TASK_RECV_TIMEOUT)
            .unwrap()
            .unwrap()
        {
            PdTask::AskBatchSplit {
                split_keys, reason, ..
            } => {
                assert_eq!(
                    split_keys,
                    vec![Key::from_raw(&expected_key).into_encoded()]
                );
                assert_eq!(reason, SplitReason::Admin);
            }
            other => panic!("unexpected PD task: {}", other),
        }
    }
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());
}

#[test]
fn test_half_split_region_scan_tiny_sst() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    region.set_start_key(encode_bytes(&[prefix.as_slice(), b"a"].concat()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    tikv_util::defer!(mark_shutdown());
    fsm.peer.raft_group.raft.state = Leader;
    install_half_split_test_ssts(&raft_ctx, &region, &[[b"a", b"c"]]);
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    assert!(shard.get_suggest_split_key(0).is_none());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    match pd_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap()
    {
        PdTask::AskBatchSplit {
            split_keys, reason, ..
        } => {
            assert_eq!(
                split_keys,
                vec![encode_bytes(&[prefix.as_slice(), b"c"].concat())]
            );
            assert_eq!(reason, SplitReason::Admin);
        }
        other => panic!("unexpected PD task: {}", other),
    }
}

#[rstest::rstest]
#[case::scan(CheckPolicy::Scan, true)]
#[case::usekey(CheckPolicy::Usekey, false)]
fn test_half_split_region_scan_l0_below_bucket_size(
    #[case] policy: CheckPolicy,
    #[case] expect_split: bool,
) {
    use kvengine::table::{
        ChecksumType, Value,
        sstable::{BlockCache, L0Builder, L0Table},
    };

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler),
    });
    tikv_util::defer!(mark_shutdown());
    fsm.peer.raft_group.raft.state = Leader;
    let region = fsm.peer.region().clone();
    let kv = &raft_ctx.global.engines.kv;
    let opts = &kv.opts.table_builder_options;
    let key_count = opts.max_table_size / opts.block_size * 2;
    let value = vec![b'v'; opts.block_size];
    let value_buf = Value::encode_buf(0, &[], 1, &value);
    let value = Value::decode(&value_buf);
    let mut builder = L0Builder::new(100, opts.block_size, 1.into(), ChecksumType::Crc32, None);
    for i in 0..key_count {
        builder
            .add(
                kvengine::WRITE_CF,
                InnerKey::from_inner_buf(format!("key_{i:04}").as_bytes()),
                &value,
                None,
            )
            .unwrap();
    }
    let (create, buf) = builder.finish().unwrap();
    let table = L0Table::new(
        Arc::new(InMemFile::new(100, buf)),
        BlockCache::None,
        false,
        kvengine::EncryptionState::Disabled,
    )
    .unwrap()
    .unwrap();
    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    cs.change_set
        .mut_ingest_files()
        .mut_l0_creates()
        .push(create);
    cs.l0_tables.insert(100, table);
    kv.apply_change_set(&cs).unwrap();
    let shard = kv.get_shard(region.get_id()).unwrap();
    assert!(shard.get_estimated_size() > 4 * 1024 * 1024);
    assert!(shard.get_estimated_size() <= raft_ctx.cfg.region_bucket_size.0);
    assert!(
        shard
            .get_suggest_split_key(raft_ctx.cfg.region_bucket_size.0)
            .is_none()
    );
    assert!(shard.get_suggest_split_key(0).is_some());
    let scan_keys = shard.get_scan_split_keys(&shard).unwrap();
    let expected_key = &scan_keys[scan_keys.len() / 2];

    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        policy,
        SplitSource::Pd("test"),
    );
    if expect_split {
        match pd_receiver
            .recv_timeout(TASK_RECV_TIMEOUT)
            .unwrap()
            .unwrap()
        {
            PdTask::AskBatchSplit {
                split_keys, reason, ..
            } => {
                assert_eq!(split_keys, vec![Key::from_raw(expected_key).into_encoded()]);
                assert_eq!(reason, SplitReason::Admin);
            }
            other => panic!("unexpected PD task: {}", other),
        }
    }
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());
}

fn receive_half_split_key(
    pd_receiver: &mut ReceiverWrapper<PdTask>,
    region: &metapb::Region,
) -> Vec<u8> {
    match pd_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap()
    {
        PdTask::AskBatchSplit {
            split_keys, reason, ..
        } => {
            assert_eq!(split_keys.len(), 1);
            util::check_key_in_region_exclusive(&split_keys[0], region).unwrap();
            assert_eq!(reason, SplitReason::Admin);
            split_keys.into_iter().next().unwrap()
        }
        other => panic!("unexpected PD task: {}", other),
    }
}

// Blob metadata is readable, but every payload access fails the test.
struct HalfSplitMetadataOnlyFile(InMemFile);

#[async_trait::async_trait]
impl File for HalfSplitMetadataOnlyFile {
    fn id(&self) -> u64 {
        self.0.id
    }
    fn size(&self) -> u64 {
        self.0.size
    }
    fn read(&self, _: u64, _: usize) -> kvengine::table::Result<bytes::Bytes> {
        panic!("half split must not read blob data");
    }
    fn read_at(&self, _: &mut [u8], _: u64) -> kvengine::table::Result<()> {
        panic!("half split must not read blob data");
    }
    fn read_table_meta(&self, off: u64, length: usize) -> kvengine::table::Result<bytes::Bytes> {
        self.0.read_table_meta(off, length)
    }
    fn mmap(&self) -> kvengine::table::Result<kvengine::table::file::MmapData> {
        panic!("half split must not read blob data");
    }
    fn mmap2(&self) -> kvengine::table::Result<bytes::Bytes> {
        panic!("half split must not read blob data");
    }
    async fn mmap_range(
        &self,
        _: u64,
        _: usize,
    ) -> kvengine::table::Result<(bytes::Bytes, kvengine::table::file::FileMmapGuard)> {
        Ok((self.mmap2()?, kvengine::table::file::FileMmapGuard::None))
    }
    fn storage_class(&self) -> ::schema::schema::StorageClass {
        self.0.storage_class()
    }
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

#[rstest::rstest]
#[case::at_start(&[b"".as_slice(), b"a", b"a"], b"m")]
#[case::before_start(&[b"".as_slice(), b"0", b"a"], b"m")]
#[case::at_end(&[b"z".as_slice(), b"z", b"zz"], b"m")]
#[case::after_end(&[b"z".as_slice(), b"zz", b"zzz"], b"m")]
#[case::one_valid_key(&[b"".as_slice(), b"a", b"c", b"z", b"zz"], b"c")]
#[case::stale_midpoint_with_valid_key(&[b"".as_slice(), b"a", b"m"], b"m")]
fn test_half_split_region_scan_stale_buckets(
    #[case] bucket_keys: &[&[u8]],
    #[case] expected: &[u8],
    #[values(false, true)] use_ssts: bool,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    region.set_start_key(encode_bytes(&[prefix.as_slice(), b"a"].concat()));
    region.set_end_key(encode_bytes(&[prefix.as_slice(), b"z"].concat()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;
    if use_ssts {
        install_half_split_test_ssts(&raft_ctx, &region, &[[b"a", b"c"], [b"m", b"n"]]);
    } else {
        let mut wb = kvengine::WriteBatch::default();
        wb.reset(region.get_id());
        for key in [b"a", b"c", b"m", b"n"] {
            wb.put(
                kvengine::WRITE_CF,
                &[prefix.as_slice(), key].concat(),
                b"v",
                0,
                &[],
                1,
            );
        }
        raft_ctx.global.engines.kv.write(&mut wb, &[]);
    }
    let meta = pd_client::BucketMeta::new(
        &region,
        bucket_keys
            .iter()
            .map(|key| encode_bytes(&[prefix.as_slice(), key].concat()))
            .collect(),
        raft_ctx.cfg.region_bucket_size.0,
    );
    fsm.peer.buckets = Some(pd_client::BucketStat {
        meta: Arc::new(meta),
        ..Default::default()
    });
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&[prefix.as_slice(), expected].concat())
    );
}

#[rstest::rstest]
fn test_half_split_region_scan_large_single_l1(
    #[values(false, true)] right_child: bool,
    #[values(false, true)] is_async: bool,
) {
    use kvengine::table::{
        ChecksumType, NO_COMPRESSION, Value,
        sstable::{BlockCache, SsTable, builder::Builder},
    };

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    let start: &[u8] = if right_child { b"t1_b_000" } else { b"t1_a" };
    region.set_start_key(encode_bytes(&[prefix.as_slice(), start].concat()));
    region.set_end_key(encode_bytes(&[prefix.as_slice(), b"t1_z"].concat()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;
    let mut builder = Builder::new(100, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
    let value_buf = Value::encode_buf(0, &[], 1, &vec![b'v'; 64 * 1024]);
    for i in 0..100 {
        builder
            .add(
                InnerKey::from_inner_buf(format!("t1_b_{i:03}").as_bytes()),
                &Value::decode(&value_buf),
                None,
            )
            .unwrap();
    }
    let mut buf = Vec::new();
    let result = builder.finish(0, &mut buf).unwrap();
    let file = if is_async {
        futures::executor::block_on(InMemFile::new_async(100, buf.into()))
    } else {
        InMemFile::new(100, buf.into())
    };
    let table = SsTable::new(
        Arc::new(file),
        BlockCache::None,
        kvengine::EncryptionState::Disabled,
    )
    .unwrap();
    assert_eq!(table.load_index(true).num_blocks(), 100);
    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    cs.change_set
        .mut_ingest_files()
        .mut_table_creates()
        .push(kvengine::util::new_table_create_pb(
            100,
            1,
            kvengine::WRITE_CF as i32,
            [prefix.as_slice(), b"t1_b_000"].concat(),
            [prefix.as_slice(), b"t1_b_099"].concat(),
            result.meta_offset,
        ));
    cs.ln_tables.insert(100, table);
    raft_ctx.global.engines.kv.apply_change_set(&cs).unwrap();
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    assert!(shard.get_estimated_size() > 4 * 1024 * 1024);
    assert!(shard.get_estimated_size() < 16 * 1024 * 1024);
    // Approximate callers retain their original boundary-only behavior.
    assert_eq!(
        shard.get_suggest_split_key(0).map(|key| key.to_vec()),
        (!right_child).then(|| [prefix.as_slice(), b"t1_b_000"].concat())
    );
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&[prefix.as_slice(), b"t1_b_050"].concat())
    );
}

#[test]
fn test_half_split_region_scan_small_l0_tables() {
    use kvengine::table::{
        ChecksumType, Value,
        sstable::{BlockCache, L0Builder, L0Table},
    };

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler),
    });
    fsm.peer.raft_group.raft.state = Leader;
    let region = fsm.peer.region().clone();
    let prefix = raw_start_key(&region);
    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    let value_buf = Value::encode_buf(0, &[], 1, &vec![b'v'; 48 * 1024]);
    for t in 0..3 {
        let id = 100 + t as u64;
        let mut builder =
            L0Builder::new(id, 4096, (t as u64 + 1).into(), ChecksumType::Crc32, None);
        for i in t * 40..(t + 1) * 40 {
            builder
                .add(
                    kvengine::WRITE_CF,
                    InnerKey::from_inner_buf(format!("key_{i:03}").as_bytes()),
                    &Value::decode(&value_buf),
                    None,
                )
                .unwrap();
        }
        let (create, buf) = builder.finish().unwrap();
        let table = L0Table::new(
            Arc::new(InMemFile::new(id, buf)),
            BlockCache::None,
            false,
            kvengine::EncryptionState::Disabled,
        )
        .unwrap()
        .unwrap();
        assert!(table.size() < 16 * 1024 * 1024);
        cs.change_set
            .mut_ingest_files()
            .mut_l0_creates()
            .push(create);
        cs.l0_tables.insert(id, table);
    }
    raft_ctx.global.engines.kv.apply_change_set(&cs).unwrap();
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    assert!(shard.get_estimated_size() > 4 * 1024 * 1024);
    assert!(shard.get_suggest_split_key(0).is_none());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&[prefix.as_slice(), b"key_060"].concat())
    );
}

#[rstest::rstest]
fn test_half_split_region_scan_large_blob_small_write_cf(
    #[values(false, true)] right_child: bool,
    #[values(false, true)] is_async: bool,
) {
    use kvengine::table::{
        ChecksumType, NO_COMPRESSION, Value,
        blobtable::{blobtable::BlobTable, builder::BlobTableBuilder},
        sstable::{BlockCache, SsTable, builder::Builder},
    };

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    let start: &[u8] = if right_child { b"key_000" } else { b"a" };
    region.set_start_key(encode_bytes(&[prefix.as_slice(), start].concat()));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;
    let mut blob_builder = BlobTableBuilder::new(101, NO_COMPRESSION, 0, 0, 1024, None);
    let mut builder = Builder::new(100, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
    let blob_value = vec![b'v'; 2 * 1024 * 1024];
    let value_buf = Value::encode_buf(0, &[], 1, b"");
    for i in 0..50 {
        let key_buf = format!("key_{i:03}");
        let key = InnerKey::from_inner_buf(key_buf.as_bytes());
        let blob_ref = blob_builder.add_blob(key, 1, &blob_value, None).unwrap();
        let mut value = Value::decode(&value_buf);
        value.set_blob_ref();
        builder.add(key, &value, Some(blob_ref)).unwrap();
    }
    let mut buf = Vec::new();
    let result = builder.finish(0, &mut buf).unwrap();
    let file = if is_async {
        futures::executor::block_on(InMemFile::new_async(100, buf.into()))
    } else {
        InMemFile::new(100, buf.into())
    };
    let table = SsTable::new(
        Arc::new(file),
        BlockCache::None,
        kvengine::EncryptionState::Disabled,
    )
    .unwrap();
    assert_eq!(table.load_index(true).num_blocks(), 1);
    let blob = BlobTable::new(Arc::new(HalfSplitMetadataOnlyFile(InMemFile::new(
        101,
        blob_builder.finish(),
    ))))
    .unwrap();
    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    cs.change_set
        .mut_ingest_files()
        .mut_table_creates()
        .push(kvengine::util::new_table_create_pb(
            100,
            1,
            kvengine::WRITE_CF as i32,
            [prefix.as_slice(), b"key_000"].concat(),
            [prefix.as_slice(), b"key_049"].concat(),
            result.meta_offset,
        ));
    cs.change_set
        .mut_ingest_files()
        .mut_blob_creates()
        .push(blob.to_blob_create());
    cs.ln_tables.insert(100, table);
    cs.blob_tables.insert(101, blob);
    // These in-memory files are deliberately not published to DFS. Keep
    // background blob rewriting out of this half-split test.
    raft_ctx.global.engines.kv.pause_compaction(
        kvengine::IdVer::new(region.get_id(), region.get_region_epoch().get_version()),
        u64::MAX,
    );
    raft_ctx.global.engines.kv.apply_change_set(&cs).unwrap();
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    assert!(shard.get_estimated_size() >= 100 * 1024 * 1024);
    assert_eq!(shard.get_suggest_split_key(0).is_some(), !right_child);
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    if is_async {
        assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());
    } else {
        assert_eq!(
            receive_half_split_key(&mut pd_receiver, &region),
            encode_bytes(&[prefix.as_slice(), b"key_025"].concat())
        );
    }
}

#[test]
fn test_half_split_region_scan_ignores_other_cf_bytes() {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler),
    });
    fsm.peer.raft_group.raft.state = Leader;
    let region = fsm.peer.region().clone();
    let prefix = raw_start_key(&region);
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(region.get_id());
    let lock_value = vec![b'v'; 512 * 1024];
    for i in 0..10 {
        let key = [prefix.as_slice(), format!("key_{i:03}").as_bytes()].concat();
        wb.put(kvengine::WRITE_CF, &key, b"v", 0, &[], 1);
        wb.put(kvengine::LOCK_CF, &key, &lock_value, 0, &[], 0);
    }
    raft_ctx.global.engines.kv.write(&mut wb, &[]);
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    assert!(shard.get_writable_mem_table_state().0 > 4 * 1024 * 1024);
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&[prefix.as_slice(), b"key_005"].concat())
    );
}

#[rstest::rstest]
fn test_split_region_check_tick_disabled(
    #[values(4, 1_000_000)] split_keys: u64,
    #[values(false, true)] enable_buckets: bool,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_cold_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler),
    });
    tikv_util::defer!(mark_shutdown());
    fsm.peer.raft_group.raft.state = Leader;
    fsm.peer.raft_group.raft.term = fsm.peer.get_store().applied_index_term();
    let region = fsm.peer.region().clone();
    let region_id = region.get_id();
    install_half_split_test_ssts(&raft_ctx, &region, &[[b"a", b"c"], [b"m", b"n"]]);
    let shard = raft_ctx.global.engines.kv.get_shard(region_id).unwrap();
    if !shard.get_initial_flushed() {
        let mut cs = kvengine::new_change_set(region_id, shard.ver);
        cs.set_sequence(shard.get_meta_sequence() + 1);
        cs.mut_initial_flush();
        raft_ctx
            .global
            .engines
            .kv
            .apply_change_set(&kvengine::ChangeSet::new(cs))
            .unwrap();
    }
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(region_id);
    let prefix = raw_start_key(&region);
    for i in 0..10 {
        let key = [prefix.as_slice(), format!("key_{i:04}").as_bytes()].concat();
        wb.put(kvengine::WRITE_CF, &key, b"value", 0, &[], 1);
    }
    raft_ctx.global.engines.kv.write(&mut wb, &[]);
    raft_ctx.cfg.enable_region_bucket = enable_buckets;
    raft_ctx.cfg.region_split_keys = split_keys;
    raft_ctx.cfg.region_split_size = tikv_util::config::ReadableSize(1);
    raft_ctx.cfg.split_region_check_tick_interval = ReadableDuration::secs(1);
    fsm.ticker.update_peer_ticker(&raft_ctx.cfg, region_id);
    let validator = raft_ctx.global.split_validator.clone();
    validator.disable(region_id);
    fsm.ticker.schedule(PEER_TICK_SPLIT_CHECK);
    tick_peer(&mut fsm, &mut raft_ctx);

    let stat = &fsm.peer.peer_stat;
    assert_eq!(stat.approximate_size, shard.get_estimated_size().max(1));
    assert_eq!(stat.approximate_keys, shard.get_estimated_entries());
    assert_eq!(stat.approximate_kv_size, shard.get_estimated_kv_size());
    assert_eq!(
        stat.approximate_ia_kv_size,
        shard.get_estimated_ia_kv_size()
    );
    assert_eq!(
        stat.approximate_columnar_size,
        shard.get_estimated_columnar_size()
    );
    assert_eq!(
        stat.approximate_columnar_kv_size,
        shard.get_estimated_columnar_kv_size()
    );
    if enable_buckets {
        assert_eq!(
            fsm.peer.last_bucket_update_meta_sequence,
            shard.get_meta_sequence()
        );
        let task = pd_receiver
            .recv_timeout(TASK_RECV_TIMEOUT)
            .unwrap()
            .unwrap();
        match task {
            PdTask::Heartbeat(hb) => {
                assert_eq!(hb.approximate_size, stat.approximate_size);
                assert_eq!(hb.approximate_keys, stat.approximate_keys);
                assert!(hb.bucket_stat.is_some());
            }
            other => panic!("unexpected PD task: {}", other),
        }
    }
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());

    validator.enable(region_id);
    fsm.ticker.schedule(PEER_TICK_SPLIT_CHECK);
    tick_peer(&mut fsm, &mut raft_ctx);
    match pd_receiver
        .recv_timeout(TASK_RECV_TIMEOUT)
        .unwrap()
        .unwrap()
    {
        PdTask::AskBatchSplit { reason, .. } => assert_eq!(reason, SplitReason::Size),
        other => panic!("unexpected PD task after enabling splits: {}", other),
    }
}

#[rstest::rstest]
#[case::disjoint_next_keyspace(b"x\0\0\x02a", b"x\0\0\x02s", None)]
#[case::cross_keyspace(b"x\0\0\x01l", b"x\0\0\x02c", Some(b"p" as &[u8]))]
#[case::tidb_to_txn(b"t_900", b"", Some(b"n" as &[u8]))]
fn test_half_split_region_scan_cross_keyspace_live_region(
    #[case] start: &[u8],
    #[case] end: &[u8],
    #[case] expected_memtable: Option<&[u8]>,
    #[values(false, true)] use_ssts: bool,
) {
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    let outer_key = |key: &[u8]| [prefix.as_slice(), key].concat();
    region.set_start_key(encode_bytes(&outer_key(b"a")));
    region.set_end_key(encode_bytes(&outer_key(b"s")));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;
    if use_ssts {
        install_half_split_test_ssts(
            &raft_ctx,
            &region,
            &[[b"b", b"c"], [b"m", b"n"], [b"p", b"q"]],
        );
    } else {
        let mut wb = kvengine::WriteBatch::default();
        wb.reset(region.get_id());
        for key in [b"b", b"c", b"m", b"n", b"p", b"q"] {
            wb.put(kvengine::WRITE_CF, &outer_key(key), b"v", 0, &[], 1);
        }
        raft_ctx.global.engines.kv.write(&mut wb, &[]);
    }

    // The live Region can span keyspaces while its current Shard has narrower
    // bounds.
    region.set_start_key(encode_bytes(start));
    region.set_end_key(if end.is_empty() {
        vec![]
    } else {
        encode_bytes(end)
    });
    fsm.peer.mut_store().set_region(region.clone());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    if let Some(expected) = expected_memtable {
        let expected = if use_ssts { b"p" as &[u8] } else { expected };
        assert_eq!(
            receive_half_split_key(&mut pd_receiver, &region),
            encode_bytes(&outer_key(expected))
        );
    }
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());
}

#[rstest::rstest]
fn test_half_split_region_scan_disjoint_parent_sst(#[values(false, true)] with_keyspace: bool) {
    use kvengine::table::{
        ChecksumType, NO_COMPRESSION, Value,
        sstable::{BlockCache, SsTable, builder::Builder},
    };

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = if with_keyspace {
        cold_test_region()
    } else {
        initial_region(1, 1, 1)
    };
    let prefix = raw_start_key(&region);
    let outer_key = |key: &[u8]| [prefix.as_slice(), key].concat();
    region.set_start_key(encode_bytes(&outer_key(b"a")));
    region.set_end_key(encode_bytes(&outer_key(b"z")));
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;

    // A child can still reference a large parent SST entirely to its left.
    let mut builder = Builder::new(201, 4096, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
    let value_buf = Value::encode_buf(0, &[], 1, &vec![b'v'; 5 * 1024 * 1024]);
    builder
        .add(
            InnerKey::from_inner_buf(b"c"),
            &Value::decode(&value_buf),
            None,
        )
        .unwrap();
    let mut buf = Vec::new();
    let res = builder.finish(0, &mut buf).unwrap();
    let table = SsTable::new(
        Arc::new(InMemFile::new(201, buf.into())),
        BlockCache::None,
        kvengine::EncryptionState::Disabled,
    )
    .unwrap();
    assert!(table.size() > 5 * 1024 * 1024);
    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    cs.change_set
        .mut_ingest_files()
        .mut_table_creates()
        .push(kvengine::util::new_table_create_pb(
            201,
            1,
            kvengine::WRITE_CF as i32,
            outer_key(b"c"),
            outer_key(b"c"),
            res.meta_offset,
        ));
    cs.ln_tables.insert(201, table);
    raft_ctx.global.engines.kv.apply_change_set(&cs).unwrap();
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(region.get_id());
    for key in [b"m", b"n"] {
        wb.put(kvengine::WRITE_CF, &outer_key(key), b"v", 0, &[], 1);
    }
    raft_ctx.global.engines.kv.write(&mut wb, &[]);

    region.set_start_key(encode_bytes(&outer_key(b"l")));
    fsm.peer.mut_store().set_region(region.clone());
    let shard = raft_ctx
        .global
        .engines
        .kv
        .get_shard(region.get_id())
        .unwrap();
    let live_range = kvengine::ShardRange::new(&outer_key(b"l"), &outer_key(b"z"));
    assert!(shard.get_scan_split_keys(&live_range).unwrap().is_empty());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&outer_key(b"n"))
    );
}

#[test]
fn test_half_split_region_scan_defers_on_index_io_error() {
    use std::fs;

    use kvengine::table::{
        ChecksumType, NO_COMPRESSION, Value,
        file::LocalFile,
        sstable::{BlockCache, SsTable, builder::Builder},
    };

    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let mut region = cold_test_region();
    let prefix = raw_start_key(&region);
    let outer_key = |key: &[u8]| [prefix.as_slice(), key].concat();
    region.set_start_key(encode_bytes(&outer_key(b"a")));
    region.set_end_key(encode_bytes(&outer_key(b"z")));
    let (mut fsm, mut raft_ctx, tmp_dir) = build_test_env_with_region(
        TestConfig {
            pd_scheduler: Some(pd_scheduler),
        },
        region.clone(),
    );
    fsm.peer.raft_group.raft.state = Leader;

    let id = 202;
    let mut builder = Builder::new(id, 128, NO_COMPRESSION, 0, ChecksumType::Crc32, None);
    let value_buf = Value::encode_buf(0, &[], 1, &[b'v'; 128]);
    let value = Value::decode(&value_buf);
    for key in [b"b", b"m"] {
        builder
            .add(InnerKey::from_inner_buf(key), &value, None)
            .unwrap();
    }
    let mut buf = Vec::new();
    let res = builder.finish(0, &mut buf).unwrap();
    let path = tmp_dir.path().join("half-split-scan.sst");
    let unavailable = tmp_dir.path().join("half-split-scan.unavailable");
    fs::write(&path, &buf).unwrap();
    let file = Arc::new(LocalFile::open(id, path.clone()).unwrap());
    let table = SsTable::new(
        file.clone(),
        BlockCache::None,
        kvengine::EncryptionState::Disabled,
    )
    .unwrap();
    let mut cs = kvengine::ChangeSet::new(kvengine::new_change_set(
        region.get_id(),
        region.get_region_epoch().get_version(),
    ));
    cs.change_set.set_sequence(10);
    cs.change_set
        .mut_ingest_files()
        .mut_table_creates()
        .push(kvengine::util::new_table_create_pb(
            id,
            1,
            kvengine::WRITE_CF as i32,
            outer_key(b"b"),
            outer_key(b"m"),
            res.meta_offset,
        ));
    cs.ln_tables.insert(id, table);
    raft_ctx.global.engines.kv.apply_change_set(&cs).unwrap();

    // Also populate the memtable with splittable keys so falling into the
    // physical scan fallback on an index read error would schedule a split.
    let mut wb = kvengine::WriteBatch::default();
    wb.reset(region.get_id());
    for key in [b"x", b"y"] {
        wb.put(kvengine::WRITE_CF, &outer_key(key), b"v", 0, &[], 1);
    }
    raft_ctx.global.engines.kv.write(&mut wb, &[]);

    fs::rename(&path, &unavailable).unwrap();
    file.expire_open_file(0);
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());

    fs::rename(&unavailable, &path).unwrap();
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx).on_schedule_half_split_region(
        region.get_region_epoch().clone(),
        CheckPolicy::Scan,
        SplitSource::Pd("test"),
    );
    assert_eq!(
        receive_half_split_key(&mut pd_receiver, &region),
        encode_bytes(&outer_key(b"m"))
    );
}

#[rstest::rstest]
fn test_disabled_load_half_split_skips_bucket_and_sst_work(
    #[values(false, true)] with_buckets: bool,
) {
    use raftstore::store::worker_metrics::CHECK_SPLIT_COUNTER;

    let _metric_guard = crate::store::LOAD_SPLIT_METRIC_TEST_MUTEX
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    ::test_util::init_log_for_test();
    set_properties(Some(GroupProperties::default()));
    tikv_util::defer!(mark_shutdown());
    let (pd_scheduler, mut pd_receiver) = tikv_util::worker::dummy_scheduler();
    let (mut fsm, mut raft_ctx, _tmp_dir) = build_test_env(TestConfig {
        pd_scheduler: Some(pd_scheduler),
    });
    fsm.peer.raft_group.raft.state = Leader;
    let region = fsm.peer.region().clone();
    if with_buckets {
        let meta = pd_client::BucketMeta::new(
            &region,
            vec![vec![], encode_bytes(b"m"), vec![]],
            raft_ctx.cfg.region_bucket_size.0,
        );
        fsm.peer.buckets = Some(pd_client::BucketStat {
            meta: Arc::new(meta),
            ..Default::default()
        });
    }
    let mut key_range = kvproto::kvrpcpb::KeyRange::default();
    key_range.set_start_key(b"a".to_vec());
    key_range.set_end_key(b"z".to_vec());
    raft_ctx.global.split_validator.disable(region.get_id());
    let checked_before = CHECK_SPLIT_COUNTER.all.get();
    let bucket_before = LOAD_BASE_SPLIT_EVENT.fallback_bucket.get();
    let failed_before = LOAD_BASE_SPLIT_EVENT.split_failed.get();
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx)
        .on_schedule_half_split_key_range(region.get_region_epoch().clone(), key_range.clone());
    assert_eq!(CHECK_SPLIT_COUNTER.all.get(), checked_before);
    assert_eq!(LOAD_BASE_SPLIT_EVENT.fallback_bucket.get(), bucket_before);
    assert_eq!(LOAD_BASE_SPLIT_EVENT.split_failed.get(), failed_before + 1);
    assert!(pd_receiver.recv_timeout(Duration::from_millis(10)).is_err());

    raft_ctx.global.split_validator.enable(region.get_id());
    PeerMsgHandler::new(&mut fsm, &mut raft_ctx)
        .on_schedule_half_split_key_range(region.get_region_epoch().clone(), key_range);
    if with_buckets {
        match pd_receiver
            .recv_timeout(TASK_RECV_TIMEOUT)
            .unwrap()
            .unwrap()
        {
            PdTask::AskBatchSplit {
                reason, split_keys, ..
            } => {
                assert_eq!(reason, SplitReason::Load);
                assert_eq!(split_keys, vec![encode_bytes(b"m")]);
            }
            other => panic!("unexpected PD task: {}", other),
        }
    } else {
        assert_eq!(CHECK_SPLIT_COUNTER.all.get(), checked_before + 1);
    }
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
            writes: PreprocessWrites::offline(&mut raft_wb, &mut remove_dependents),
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
                assert!(ctx.writes.is_empty(), "{}", case_name);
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
                assert!(!ctx.writes.is_empty(), "{}", case_name);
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
        let req = get_preprocess_cmd(&entry).unwrap();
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
            writes: PreprocessWrites::offline(&mut raft_wb, &mut remove_dependents),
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
            ctx.writes.get_latest_peer_state(child_peer_id).is_none(),
            "{}",
            case_name
        );
        assert!(
            ctx.writes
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
