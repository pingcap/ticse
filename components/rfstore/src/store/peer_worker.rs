// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::RefCell,
    cmp::{Reverse, min},
    collections::{BinaryHeap, HashMap, HashSet, VecDeque, hash_map::Entry},
    fmt::Debug,
    mem::{self, MaybeUninit},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, Instant as StdInstant},
};

use crossbeam::channel::RecvTimeoutError;
use fail::fail_point;
use kvproto::{errorpb, raft_cmdpb::RaftCmdResponse};
use memory::MEMTRACE_APPLY_INFLIGHT;
use pin_project::pin_project;
use raft_proto::eraftpb::MessageType;
use raftstore::store::{
    local_metrics::{RaftMetrics, StoreWriteMetrics, TimeTracker},
    metrics::{
        LOAD_BASE_SPLIT_EVENT, STORE_WRITE_MIN_WRITE_PAUSE_DURATION_HISTOGRAM,
        STORE_WRITE_RAFTDB_DURATION_HISTOGRAM, STORE_WRITE_SEND_DURATION_HISTOGRAM,
        STORE_WRITE_TRIGGER_SIZE_HISTOGRAM,
    },
    util,
};
use rfengine::WriteBatch;
use tikv_alloc::TraceEvent;
use tikv_util::{
    debug, error, info,
    mpsc::{Receiver, Sender},
    sys::{SysQuota, thread::StdThreadBuildWrapper},
    time::{Instant, InstantExt, duration_to_sec, monotonic_raw_now_millis},
    warn,
    yatp_pool::FuturePool,
};

use super::*;
use crate::{
    RaftRouter, RaftRouterReceiver,
    store::metrics::{
        COLD_LEADER_PROBE_PENDING_COUNT, IDLE_PEER_COUNT, STORE_PROC_MSGS_DURATION_HISTOGRAM,
        STORE_RAFT_APPLY_AHEAD_PERSIST_HISTOGRAM, STORE_RECV_MSGS_COUNT_HISTOGRAM,
        STORE_RECV_MSGS_DURATION_HISTOGRAM, STORE_RECV_MSGS_SIZE_HISTOGRAM,
        STORE_SEND_AUX_TASK_DURATION_HISTOGRAM, STORE_STORE_MSG_DURATION_HISTOGRAM,
    },
};

// If an `ApplyFuture`'s running time exceeds this threshold, it should
// call `reschedule` to release the thread for other tasks.
const APPLY_FUTURE_RESCHEDURE_DURATION: Duration = Duration::from_millis(5);
const COLD_READ_INDEX_TIMEOUT_MAX_PER_TICK: usize = 64;
const COLD_DEADLINE_HEAP_REBUILD_SLACK: usize = 1024;
const COLD_REGION_SEGMENTS: usize = 4096;

const STARTUP_PEER_STATE_UNMANAGED: u8 = 0;
const STARTUP_PEER_STATE_INACTIVE: u8 = 1;
const STARTUP_PEER_STATE_ACTIVE: u8 = 2;
const STARTUP_PEER_STATE_CONNECTED: u8 = 3;

#[derive(Debug)]
pub(crate) struct StartupPeerState {
    state: AtomicU8,
}

impl Default for StartupPeerState {
    fn default() -> Self {
        Self {
            state: AtomicU8::new(STARTUP_PEER_STATE_UNMANAGED),
        }
    }
}

impl StartupPeerState {
    pub(crate) fn manage_as_inactive(&self) {
        self.state
            .store(STARTUP_PEER_STATE_INACTIVE, Ordering::Release);
    }

    pub(crate) fn is_managed(&self) -> bool {
        self.state.load(Ordering::Acquire) != STARTUP_PEER_STATE_UNMANAGED
    }

    pub(crate) fn is_inactive(&self) -> bool {
        self.state.load(Ordering::Acquire) == STARTUP_PEER_STATE_INACTIVE
    }

    pub(crate) fn activate(&self) -> bool {
        self.state
            .compare_exchange(
                STARTUP_PEER_STATE_INACTIVE,
                STARTUP_PEER_STATE_ACTIVE,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }

    pub(crate) fn maybe_mark_connected(&self) -> bool {
        self.state
            .compare_exchange(
                STARTUP_PEER_STATE_ACTIVE,
                STARTUP_PEER_STATE_CONNECTED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
    }
}

#[derive(Clone)]
pub(crate) struct PeerStates {
    pub(crate) applier: Arc<Mutex<Applier>>,
    pub(crate) apply_task_state: Arc<Mutex<ApplyTaskState>>,
    pub(crate) peer_fsm: Arc<Mutex<PeerFsm>>,
    pub(crate) startup_state: Arc<StartupPeerState>,
}

impl PeerStates {
    pub(crate) fn new(applier: Applier, peer_fsm: PeerFsm) -> Self {
        let startup_state = peer_fsm.startup_state.clone();
        Self {
            applier: Arc::new(Mutex::new(applier)),
            apply_task_state: Arc::default(),
            peer_fsm: Arc::new(Mutex::new(peer_fsm)),
            startup_state,
        }
    }
}

#[allow(clippy::vec_box)]
pub struct PeerInbox {
    pub(crate) peer: PeerStates,
    pub(crate) msgs: Vec<Box<PeerMsg>>,
}

impl Debug for PeerInbox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerInbox")
            .field("messages", &self.msgs.len())
            .finish()
    }
}

impl PeerInbox {
    pub(crate) fn new(peer_state: PeerStates) -> Self {
        PeerInbox {
            peer: peer_state,
            msgs: vec![],
        }
    }

    fn handle_msgs_for_removed_peer(&mut self, router: &RaftRouter, region_id: u64) {
        for msg in self.msgs.drain(..) {
            handle_missing_peer_message(router, region_id, msg);
        }
    }

    pub(crate) fn process(
        &mut self,
        ctx: &mut RaftContext,
        apply_pool: &FuturePool,
        statistics: Option<&mut [InboxPeerStat]>,
    ) {
        if self.msgs.is_empty() {
            return;
        }
        let mut peer_fsm = self.peer.peer_fsm.lock().unwrap();
        if peer_fsm.stopped {
            let region_id = peer_fsm.region_id();
            drop(peer_fsm);
            self.handle_msgs_for_removed_peer(&ctx.global.router, region_id);
            return;
        }
        let msg_len = self.msgs.len();
        let region_id = peer_fsm.region_id();
        let start = Instant::now_coarse();
        tikv_util::set_current_region_thread_local(region_id);
        let msg_type = self.msgs[0].type_code();
        let was_cold = peer_fsm.peer.is_cold();
        let was_leader = peer_fsm.peer.is_leader();
        PeerMsgHandler::new(&mut peer_fsm, ctx).handle_msgs(&mut self.msgs);
        let tick_flag = peer_fsm.ticker.tick_flag;
        peer_fsm.ticker.tick_flag = 0;
        let handle_ready_start = tikv_util::time::Instant::now_coarse();
        let handle_msgs_duration = handle_ready_start.saturating_duration_since(start);
        peer_fsm.peer.handle_raft_ready(ctx, None);
        if peer_fsm.peer.is_cold() || was_leader != peer_fsm.peer.is_leader() {
            peer_fsm.refresh_cold_state(ctx);
        }
        if ctx.worker_type != WorkerType::Idle && (was_cold || peer_fsm.peer.is_cold()) {
            let cold_leader_probe_task =
                peer_fsm.cold_leader_probe_task(&ctx.global.cold_store_liveness);
            ctx.peer_tick_schedule_updates.push(PeerTickScheduleUpdate {
                region_id,
                cold: peer_fsm.peer.is_cold(),
                cold_read_timeout_after: peer_fsm.cold_read_timeout_after(&ctx.cfg),
                cold_leader_probe_task,
            });
        }
        peer_fsm.maybe_report_startup_connected(ctx);
        let handle_ready_duration = handle_ready_start.saturating_elapsed();
        if !ctx.apply_msgs.msgs.is_empty() {
            // Update the statistics of applied unpersisted logs.
            let apply_ahead_delta = peer_fsm
                .peer
                .last_applying_idx
                .saturating_sub(peer_fsm.peer.raft_group.raft.r.raft_log.persisted);
            STORE_RAFT_APPLY_AHEAD_PERSIST_HISTOGRAM.observe(apply_ahead_delta as f64);
            let msgs = mem::take(&mut ctx.apply_msgs.msgs);
            maybe_send_apply(
                &self.peer.apply_task_state,
                &self.peer.applier,
                apply_pool,
                msgs,
                &ctx.raft_metrics,
            );
        }
        let Some(statistics) = statistics else {
            return;
        };
        // We are in main raft worker thread, so we can check the idle time.
        let can_consider_idle = !peer_fsm.peer.is_cold()
            && start.saturating_duration_since(peer_fsm.peer.last_active_time)
                > ctx.cfg.peer_idle_duration.0
            && !peer_fsm.peer.pending_remove;
        if ctx.worker_type == WorkerType::Main && can_consider_idle {
            let store = peer_fsm.peer.get_store();
            // The heartbeat message generate persist ready, if we send it to idle, we will
            // receive PersistReady message soon, then it will wakeup instantly, so we check
            // persist ready to avoid this.
            let has_persist_ready = ctx
                .persist_readies
                .last()
                .map(|p| p.region_id == region_id)
                .unwrap_or_default();
            if !has_persist_ready
                && !peer_fsm.startup_state.is_inactive()
                && store.is_initialized()
                && store.snap_state == SnapState::Relax
                && store.applied_index() == store.last_index()
            {
                // The peer is idle for a long time, we can send it to idle worker.
                ctx.pending_idles.push(region_id);
            }
        }
        // Filter out the elapsed time longer than recorded and replace the minimum one
        // if any.
        let elapsed = start.saturating_elapsed();
        // If this peer handle cost is too short, skip the statistics to avoid iterate.
        if elapsed < Duration::from_millis(10) {
            return;
        }
        if let Some(min_index) = statistics
            .iter()
            .enumerate()
            .filter(|(_, &stat)| stat.elapsed < elapsed)
            .min_by_key(|&(_, &val)| val.elapsed)
            .map(|(i, _)| i)
        {
            let stat = &mut statistics[min_index];
            stat.region_id = region_id;
            stat.elapsed = elapsed;
            stat.handle_msgs = handle_msgs_duration;
            stat.handle_ready = handle_ready_duration;
            stat.tick_flag = tick_flag;
            stat.msg_cnt = msg_len;
            stat.msg_type = msg_type;
        }
    }
}

/// Finish messages for a removed peer without routing them into a replacement
/// FSM.
fn handle_missing_peer_message(router: &RaftRouter, region_id: u64, msg: Box<PeerMsg>) {
    match *msg {
        PeerMsg::RaftMessage(msg) => {
            router.send_store(StoreMsg::RaftMessage(msg));
        }
        PeerMsg::RaftCommand(cmd) => {
            let mut resp = RaftCmdResponse::default();
            let mut err = errorpb::Error::default();
            err.set_message(format!("region {} is missing", region_id));
            err.mut_region_not_found().set_region_id(region_id);
            resp.mut_header().set_error(err);
            cmd.callback.invoke_with_response(resp);
        }
        PeerMsg::Tick => {}
        PeerMsg::ColdRegionTick(_) => {}
        PeerMsg::ColdReadIndexTimeout => {}
        PeerMsg::ColdLeaderProbeTimeout => {}
        PeerMsg::Start => {}
        PeerMsg::ApplyResult(_) => {}
        PeerMsg::CasualMessage(CasualMessage::SplitRegion {
            source, callback, ..
        }) => {
            if source == SplitSource::Load {
                LOAD_BASE_SPLIT_EVENT.split_failed.inc();
                warn!("load split target peer is missing"; "region_id" => region_id);
            }
            callback.invoke_with_response(crate::router::region_missing_response(
                region_id,
                "peer is missing",
            ));
        }
        PeerMsg::CasualMessage(CasualMessage::HalfSplitKeyRange { .. }) => {
            LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.inc();
            warn!("CPU range split target peer is missing"; "region_id" => region_id);
        }
        PeerMsg::CasualMessage(
            CasualMessage::DeletePrefix { callback, .. }
            | CasualMessage::IngestFiles { callback, .. }
            | CasualMessage::RestoreShard { callback, .. }
            | CasualMessage::MajorCompact { callback, .. }
            | CasualMessage::CheckLeader { callback, .. }
            | CasualMessage::ForceSwitchMemTable { callback, .. },
        ) => {
            callback.invoke_with_response(crate::router::region_missing_response(
                region_id,
                "peer is missing",
            ));
        }
        PeerMsg::CasualMessage(_) => {}
        PeerMsg::SignificantMsg(SignificantMsg::StoreUnreachable { .. }) => {}
        PeerMsg::SignificantMsg(
            SignificantMsg::CaptureChange { callback: cb, .. } | SignificantMsg::LeaderCallback(cb),
        )
        | PeerMsg::GenerateEngineChangeSet(_, cb) => {
            cb.invoke_with_response(crate::router::region_missing_response(
                region_id,
                "peer is missing",
            ));
        }
        PeerMsg::ApplySnapshotResult(_) => {}
        PeerMsg::PrepareChangeSetResult(..) => {}
        PeerMsg::Persisted(_) => {}
        PeerMsg::PrepareCommitMergeResult(..) => {}
        PeerMsg::PrepareTxnFileResult { .. } => {}
        PeerMsg::RaftlogFetched(_) => {}
        PeerMsg::Idle(_) => {}
        PeerMsg::WakeUp(_) => {}
        PeerMsg::StoreMsgForWakeUp(store_msg) => router.send_store(store_msg),
    }
}

pub(crate) struct Inboxes {
    inboxes: HashMap<u64, PeerInbox>,
}

impl Inboxes {
    fn new() -> Self {
        Inboxes {
            inboxes: HashMap::new(),
        }
    }
}

#[derive(Debug, Default, Copy, Clone)]
pub(crate) struct InboxPeerStat {
    pub(crate) region_id: u64,
    pub(crate) elapsed: Duration,
    pub(crate) handle_msgs: Duration,
    pub(crate) handle_ready: Duration,
    pub(crate) msg_cnt: usize,
    pub(crate) msg_type: u8,
    pub(crate) tick_flag: u64,
}

pub(crate) struct RaftWorker {
    ctx: StoreContext,
    receiver: RaftRouterReceiver,
    router: RaftRouter,
    io_sender: Sender<Option<IoWorkerTask>>,
    last_tick: StdInstant,
    tick_seg_idx: usize,
    tick_millis: u64,
    store_fsm: StoreFsm,
    batch_msg_count: usize,
    max_batch_msg_limit: usize,
    aux_task_senders: Vec<Sender<Vec<PeerInbox>>>,
    aux_res_receivers: Vec<Receiver<Vec<PeerTickScheduleUpdate>>>,
    sent_aux_task: Vec<bool>,
    aux_handles: Vec<std::thread::JoinHandle<()>>,
    // The cpu usage percent for sum of raft worker thread and aux threads.
    // It is updated by background threads and checked in raft thread to update active aux
    // worker count.
    cpu_util: CpuUtilRef,
    active_aux_count: usize,
    idle_handle: Option<std::thread::JoinHandle<()>>,

    apply_pool: FuturePool,
    cold_region_ticker: SegmentTicker,
    cold_read_timeout_deadlines: HashMap<u64, StdInstant>,
    cold_read_timeout_heap: BinaryHeap<Reverse<(StdInstant, u64)>>,
    cold_leader_probe_deadlines: HashMap<u64, StdInstant>,
    cold_leader_probe_heap: BinaryHeap<Reverse<(StdInstant, u64)>>,
}

const PEER_INBOX_STATISTIC_COUNT: usize = 5;

impl RaftWorker {
    pub(crate) fn new(
        ctx: StoreContext,
        receiver: RaftRouterReceiver,
        router: RaftRouter,
        io_sender: Sender<Option<IoWorkerTask>>,
        store_fsm: StoreFsm,
        cpu_util: CpuUtilRef,
        apply_pool: FuturePool,
    ) -> Self {
        let tick_millis = ctx.cfg.raft_base_tick_interval.as_millis();
        let max_batch_msg_limit = ctx.cfg.store_batch_system.max_batch_size();
        // Disabled configurations historically did not validate cold-only
        // intervals. Keep the empty ticker safe; online activation validates
        // the configured value before any peer can enter Cold.
        let cold_region_ticker = SegmentTicker::new(
            ctx.cfg
                .cold_region
                .region_heartbeat_interval
                .as_millis()
                .max(ctx.cfg.raft_base_tick_interval.as_millis()),
            COLD_REGION_SEGMENTS,
        );
        Self {
            ctx,
            receiver,
            router,
            io_sender,
            last_tick: StdInstant::now(),
            tick_seg_idx: 0,
            tick_millis,
            store_fsm,
            batch_msg_count: 0,
            max_batch_msg_limit,
            aux_task_senders: vec![],
            aux_res_receivers: vec![],
            sent_aux_task: vec![],
            aux_handles: vec![],
            cpu_util,
            active_aux_count: 0,
            apply_pool,
            idle_handle: None,
            cold_region_ticker,
            cold_read_timeout_deadlines: HashMap::default(),
            cold_read_timeout_heap: BinaryHeap::default(),
            cold_leader_probe_deadlines: HashMap::default(),
            cold_leader_probe_heap: BinaryHeap::default(),
        }
    }

    pub(crate) fn run(&mut self) {
        let mut inboxes: Inboxes = Inboxes::new();
        let mut inbox_peer_stats = vec![InboxPeerStat::default(); PEER_INBOX_STATISTIC_COUNT];
        let store_id = self.ctx.store_id();
        let max_aux_worker_count = SysQuota::cpu_cores_quota().ceil() as usize;
        for i in 0..max_aux_worker_count {
            let (mut aux_worker, aux_result_rx) = RaftAuxWorker::new(
                self.ctx.global.clone(),
                self.io_sender.clone(),
                self.apply_pool.clone(),
            );
            let aux_task_tx = aux_worker.task_tx.clone();
            self.aux_task_senders.push(aux_task_tx);
            self.aux_res_receivers.push(aux_result_rx);
            self.sent_aux_task.push(false);
            let props = tikv_util::thread_group::current_properties();
            let aux_handle = std::thread::Builder::new()
                .name(format!("{}-{}", self.cpu_util.thread_prefix(), i + 1))
                .spawn_wrapper(move || {
                    tikv_util::thread_group::set_properties(props);
                    aux_worker.run()
                })
                .unwrap();
            self.aux_handles.push(aux_handle);
        }
        let idle_ctx = RaftContext::new(self.ctx.global.clone(), WorkerType::Idle);
        let (idle_sender, idle_receiver) = tikv_util::mpsc::unbounded();
        let mut idle_worker = RaftIdleWorker::new(idle_ctx, idle_receiver, self.apply_pool.clone());
        let props = tikv_util::thread_group::current_properties();
        let idle_handle = std::thread::Builder::new()
            .name(format!("{}-idle", self.cpu_util.thread_prefix()))
            .spawn_wrapper(move || {
                tikv_util::thread_group::set_properties(props);
                idle_worker.run()
            })
            .unwrap();
        self.ctx.idle_sender = Some(idle_sender);
        self.idle_handle = Some(idle_handle);
        loop {
            let loop_start = Instant::now_coarse();

            self.maybe_update_cfg();
            self.handle_store_msg();
            // Using global histograms is OK since this loop is single-threaded.
            // Consider switching to local histograms if parallelized.
            STORE_STORE_MSG_DURATION_HISTOGRAM
                .observe(duration_to_sec(loop_start.saturating_elapsed()));

            if self.store_fsm.stopped {
                self.stop();
                return;
            }

            if self.receive_msgs(&mut inboxes).is_err() {
                return; // channel closed, exit loop
            }
            // If store msg is empty, we can sync aux_worker after receive latest messages.
            self.sync_aux_worker();

            let send_start = Instant::now_coarse();
            let mut inboxes_vec: Vec<PeerInbox> =
                inboxes.inboxes.drain().map(|(_, inbox)| inbox).collect();
            self.try_send_aux_task(&mut inboxes_vec);
            STORE_SEND_AUX_TASK_DURATION_HISTOGRAM
                .observe(duration_to_sec(send_start.saturating_elapsed()));

            let process_start = Instant::now_coarse();
            inboxes_vec.into_iter().for_each(|mut inbox| {
                inbox.process(&mut self.ctx, &self.apply_pool, Some(&mut inbox_peer_stats));
            });
            self.apply_peer_tick_schedule_updates();
            for idle_region in mem::take(&mut self.ctx.pending_idles) {
                let peer_state = self.ctx.get_peer(idle_region);
                let idle = PeerInbox::new(peer_state);
                let idle_sender = self.ctx.idle_sender.as_ref().unwrap();
                idle_sender
                    .send((idle_region, Box::new(PeerMsg::Idle(idle))))
                    .unwrap();
                let store_id = self.ctx.store_id();
                info!("{}:{}: region is idle", store_id, idle_region);
                self.ctx.idle_regions.insert(idle_region);
                self.ctx.set_peer_regular_tick(idle_region, false);
            }
            let process_inbox_duration = process_start.saturating_elapsed();
            STORE_PROC_MSGS_DURATION_HISTOGRAM.observe(duration_to_sec(process_inbox_duration));
            if process_inbox_duration > SLOW_LOG_DURATION {
                inbox_peer_stats.sort_by(|a, b| b.elapsed.cmp(&a.elapsed));
                warn!(
                    "store_id: {} raft worker batch loop takes too long, process_inbox_elapsed: {:?}, top_{} peers: {:?}",
                    store_id, process_inbox_duration, PEER_INBOX_STATISTIC_COUNT, inbox_peer_stats
                );
            }
            inbox_peer_stats.fill(InboxPeerStat::default());
            if self.ctx.global.trans.need_flush() {
                self.ctx.global.trans.flush();
            }
            persist_states(&mut self.ctx, &self.io_sender);
            batch_end(&mut self.ctx, loop_start.saturating_elapsed());
            self.update_active_aux_count();
        }
    }

    fn maybe_update_cfg(&mut self) {
        let new_cfg = if let Some(change) = self.ctx.cfg_tracker.any_new() {
            change.clone()
        } else {
            return;
        };
        fail_point!("rfstore_raft_worker_update_cfg");
        self.sync_aux_worker();
        let max_batch_msg_limit = new_cfg.store_batch_system.max_batch_size();
        self.max_batch_msg_limit = max_batch_msg_limit;
        self.active_aux_count = self.active_aux_count.min(new_cfg.aux_worker_count);
        self.ctx.cfg = new_cfg;
    }

    fn apply_peer_tick_schedule_updates(&mut self) {
        let mut now = None;
        for update in mem::take(&mut self.ctx.peer_tick_schedule_updates) {
            self.set_peer_tick_schedule(update.region_id, update.cold);

            if let Some(after) = update.cold_read_timeout_after {
                let now = *now.get_or_insert_with(StdInstant::now);
                let new_deadline = now + after;
                let deadline = self
                    .cold_read_timeout_deadlines
                    .get(&update.region_id)
                    .copied()
                    .map_or(new_deadline, |current| current.min(new_deadline));
                update_cold_deadline(
                    &mut self.cold_read_timeout_deadlines,
                    &mut self.cold_read_timeout_heap,
                    update.region_id,
                    deadline,
                );
            } else {
                self.cold_read_timeout_deadlines.remove(&update.region_id);
            }

            if let Some(task) = update.cold_leader_probe_task {
                update_cold_deadline(
                    &mut self.cold_leader_probe_deadlines,
                    &mut self.cold_leader_probe_heap,
                    update.region_id,
                    task.deadline,
                );
            } else {
                self.cold_leader_probe_deadlines.remove(&update.region_id);
            }
        }
        rebuild_cold_deadline_heap_if_needed(
            &self.cold_read_timeout_deadlines,
            &mut self.cold_read_timeout_heap,
        );
        rebuild_cold_deadline_heap_if_needed(
            &self.cold_leader_probe_deadlines,
            &mut self.cold_leader_probe_heap,
        );
        COLD_LEADER_PROBE_PENDING_COUNT.set(self.cold_leader_probe_deadlines.len() as i64);
    }

    fn set_peer_tick_schedule(&mut self, region_id: u64, cold: bool) {
        self.ctx.set_peer_regular_tick(region_id, !cold);
        if cold {
            self.cold_region_ticker.insert(region_id);
        } else {
            self.cold_region_ticker.remove(region_id);
        }
    }

    fn try_send_aux_task(&mut self, inboxes: &mut Vec<PeerInbox>) {
        if !self.ctx.raft_ctx.raft_wb.is_empty() {
            // The raft_wb is written by handling store messages, do not use aux worker to
            // avoid race.
            return;
        }
        if self.active_aux_count == 0 {
            return;
        }
        if inboxes.len() <= 1 {
            // The aux worker is helpful only when the main raft worker is busy.
            // When there only one inbox, redirect the task to aux worker doesn't
            // have any benefit but increase the latency.
            return;
        }
        let mut aux_inboxes = vec![];
        let mut aux_msg_count = 0;
        let mut aux_worker_idx = 0;
        let target_aux_msg_count = self.batch_msg_count / (self.active_aux_count + 1);
        while let Some(inbox) = inboxes.pop() {
            aux_msg_count += inbox.msgs.len();
            aux_inboxes.push(inbox);
            if aux_msg_count >= target_aux_msg_count {
                self.aux_task_senders[aux_worker_idx]
                    .send(mem::take(&mut aux_inboxes))
                    .unwrap();
                self.sent_aux_task[aux_worker_idx] = true;
                aux_msg_count = 0;
                aux_worker_idx += 1;
                if aux_worker_idx == self.active_aux_count {
                    break;
                }
            }
        }
        if !aux_inboxes.is_empty() {
            self.aux_task_senders[aux_worker_idx]
                .send(mem::take(&mut aux_inboxes))
                .unwrap();
            self.sent_aux_task[aux_worker_idx] = true;
        }
    }

    fn sync_aux_worker(&mut self) {
        for i in 0..self.sent_aux_task.len() {
            if self.sent_aux_task[i] {
                let updates = self.aux_res_receivers[i].recv().unwrap();
                self.ctx.peer_tick_schedule_updates.extend(updates);
                self.sent_aux_task[i] = false;
            }
        }
    }

    pub(crate) fn stop(&mut self) {
        let _ = self.io_sender.send(None);
        for peer_map in &self.ctx.peers {
            for peer in peer_map.values() {
                let mut peer_fsm = peer.peer_fsm.lock().unwrap();
                peer_fsm.peer.pending_reads.clear_all(None);
            }
        }
        for aux_task_tx in self.aux_task_senders.drain(..) {
            let _ = aux_task_tx.send(vec![]);
        }
        for handle in self.aux_handles.drain(..) {
            let _ = handle.join();
        }
        self.ctx.idle_sender.take();
        if let Some(handle) = self.idle_handle.take() {
            let _ = handle.join();
        }
    }

    fn handle_store_msg(&mut self) {
        while let Ok(msg) = self.store_fsm.receiver.try_recv() {
            self.sync_aux_worker();
            let mut store_handler = StoreMsgHandler::new(&mut self.store_fsm, &mut self.ctx);
            if let Some(apply_region) = store_handler.handle_msg(msg) {
                if !self.ctx.apply_msgs.msgs.is_empty() {
                    let peer = self.ctx.get_peer(apply_region);
                    let msgs = mem::take(&mut self.ctx.apply_msgs.msgs);
                    maybe_send_apply(
                        &peer.apply_task_state,
                        &peer.applier,
                        &self.apply_pool,
                        msgs,
                        &self.ctx.raft_metrics,
                    );
                }
            }
        }
        if self.store_fsm.last_tick.saturating_elapsed().as_millis() as u64
            > self.store_fsm.tick_millis
        {
            let mut store_handler = StoreMsgHandler::new(&mut self.store_fsm, &mut self.ctx);
            store_handler.handle_msg(StoreMsg::Tick);
            self.store_fsm.last_tick = Instant::now();
        }
    }

    /// return true means channel is disconnected, return outer loop.
    fn receive_msgs(&mut self, inboxes: &mut Inboxes) -> std::result::Result<(), RecvTimeoutError> {
        fail_point!(
            "raft_router_before_receive_msgs_store_3",
            self.ctx.store_id() == 3,
            |_| Ok(())
        );
        self.batch_msg_count = 0;
        let res = self.receiver.recv_timeout(Duration::from_millis(10));
        let receive_time = Instant::now_coarse();
        match res {
            Ok((region_id, msg)) => {
                let mut batch_size = msg.size();
                self.append_msg(inboxes, region_id, msg);
                // Check the current batch before receiving another message. A single
                // entry can exceed the worker target, and pairing two such entries can
                // exceed rfengine's WAL batch limit.
                while self.batch_msg_count <= self.max_batch_msg_limit
                    && batch_size <= self.ctx.cfg.raft_worker_max_batch_size.0 as usize
                {
                    let Ok((region_id, msg)) = self.receiver.try_recv() else {
                        break;
                    };
                    batch_size += msg.size();
                    self.append_msg(inboxes, region_id, msg);
                }
                // record batch size and batch count metrics
                STORE_RECV_MSGS_COUNT_HISTOGRAM.observe(self.batch_msg_count as f64);
                STORE_RECV_MSGS_SIZE_HISTOGRAM.observe(batch_size as f64);
            }
            Err(RecvTimeoutError::Disconnected) => return Err(RecvTimeoutError::Disconnected),
            Err(RecvTimeoutError::Timeout) => {}
        }
        let tick_elapsed_millis = self.last_tick.saturating_elapsed().as_millis() as u64;
        let next_tick_seg_idx = min(
            (tick_elapsed_millis * PEER_SEGMENTS as u64 / self.tick_millis) as usize,
            PEER_SEGMENTS,
        );
        let mut tick_cnt = 0;
        for seg_idx in self.tick_seg_idx..next_tick_seg_idx {
            tick_cnt += self.append_peer_ticks_for_segment(inboxes, seg_idx);
        }
        self.batch_msg_count += tick_cnt;
        if next_tick_seg_idx == PEER_SEGMENTS {
            self.last_tick = StdInstant::now();
            self.tick_seg_idx = 0;
        } else {
            self.tick_seg_idx = next_tick_seg_idx;
        }

        let cold_segment_peer_count = self.append_cold_region_ticks(inboxes);
        self.append_cold_read_index_timeouts(inboxes);
        if let Some(peer_count) = cold_segment_peer_count {
            // Empty segments still make progress for sparse cold-region sets.
            self.append_cold_leader_probe_timeouts(inboxes, peer_count.max(1));
        }
        STORE_RECV_MSGS_DURATION_HISTOGRAM
            .observe(duration_to_sec(receive_time.saturating_elapsed()));
        Ok(())
    }

    fn append_peer_ticks_for_segment(&mut self, inboxes: &mut Inboxes, seg_idx: usize) -> usize {
        let mut tick_cnt = 0;
        let mut stale_regions = Vec::new();
        let peer_map = &self.ctx.peers[seg_idx];
        for &region_id in self.ctx.active_tick_regions(seg_idx) {
            let Some(peer) = peer_map.get(&region_id) else {
                stale_regions.push(region_id);
                continue;
            };
            if peer.startup_state.is_inactive() {
                continue;
            }
            Self::append_tick(inboxes, region_id, peer.clone());
            tick_cnt += 1;
        }
        for region_id in stale_regions {
            self.ctx.set_peer_regular_tick(region_id, false);
        }
        tick_cnt
    }

    fn append_tick(inboxes: &mut Inboxes, region_id: u64, peer: PeerStates) {
        match inboxes.inboxes.entry(region_id) {
            Entry::Occupied(mut entry) => {
                entry.get_mut().msgs.push(Box::new(PeerMsg::Tick));
            }
            Entry::Vacant(entry) => {
                entry.insert(PeerInbox {
                    peer,
                    msgs: vec![Box::new(PeerMsg::Tick)],
                });
            }
        }
    }

    fn append_cold_region_ticks(&mut self, inboxes: &mut Inboxes) -> Option<usize> {
        let (region_ids, sweep_id) = {
            let ticker = &mut self.cold_region_ticker;
            if ticker.is_empty() {
                return None;
            }
            let sweep_id = ticker.sweep_id;
            let segment = ticker.tick_next_segment()?;
            (segment.iter().copied().collect::<Vec<_>>(), sweep_id)
        };
        let mut stale_regions = Vec::new();
        let mut peer_count = 0;
        for region_id in region_ids {
            if self.ctx.try_get_peer(region_id).is_none() {
                stale_regions.push(region_id);
                continue;
            }
            self.append_msg(
                inboxes,
                region_id,
                Box::new(PeerMsg::ColdRegionTick(sweep_id)),
            );
            peer_count += 1;
        }
        for region_id in stale_regions {
            self.cold_region_ticker.remove(region_id);
        }
        Some(peer_count)
    }

    fn append_cold_read_index_timeouts(&mut self, inboxes: &mut Inboxes) {
        let expired = take_expired_cold_deadlines(
            &mut self.cold_read_timeout_deadlines,
            &mut self.cold_read_timeout_heap,
            StdInstant::now(),
            COLD_READ_INDEX_TIMEOUT_MAX_PER_TICK,
        );
        for region_id in expired {
            if self.ctx.try_get_peer(region_id).is_some() {
                self.append_msg(inboxes, region_id, Box::new(PeerMsg::ColdReadIndexTimeout));
            }
        }
    }

    fn append_cold_leader_probe_timeouts(&mut self, inboxes: &mut Inboxes, max_work_count: usize) {
        let now = StdInstant::now();
        let expired = take_expired_cold_deadlines(
            &mut self.cold_leader_probe_deadlines,
            &mut self.cold_leader_probe_heap,
            now,
            max_work_count,
        );
        for region_id in expired {
            if self.ctx.try_get_peer(region_id).is_some() {
                self.append_msg(
                    inboxes,
                    region_id,
                    Box::new(PeerMsg::ColdLeaderProbeTimeout),
                );
            }
        }
        COLD_LEADER_PROBE_PENDING_COUNT.set(self.cold_leader_probe_deadlines.len() as i64);
    }

    fn append_msg(&mut self, inboxes: &mut Inboxes, region_id: u64, msg: Box<PeerMsg>) {
        if let PeerMsg::WakeUp(mut idle_peer) = *msg {
            // Destruction can race with a wake-up already sent by the idle worker.
            // Only the current FSM may change idle membership or tick scheduling.
            let is_current_peer = self
                .ctx
                .try_get_peer(region_id)
                .is_some_and(|peer| Arc::ptr_eq(&peer.peer_fsm, &idle_peer.peer.peer_fsm));
            if !is_current_peer {
                idle_peer.handle_msgs_for_removed_peer(&self.router, region_id);
                return;
            }
            self.ctx.idle_regions.remove(&region_id);
            let cold = idle_peer.peer.peer_fsm.lock().unwrap().peer.is_cold();
            self.set_peer_tick_schedule(region_id, cold);
            self.batch_msg_count += idle_peer.msgs.len();
            inboxes.inboxes.insert(region_id, idle_peer);
            return;
        }
        if self.ctx.idle_regions.contains(&region_id) {
            let idle_sender = self.ctx.idle_sender.as_ref().unwrap();
            idle_sender.send((region_id, msg)).unwrap();
            return;
        }
        if let Some(inbox) = inboxes.inboxes.get_mut(&region_id) {
            inbox.msgs.push(msg);
            self.batch_msg_count += 1;
            return;
        }
        if let Some(peer) = self.ctx.try_get_peer(region_id) {
            inboxes.inboxes.insert(
                region_id,
                PeerInbox {
                    peer,
                    msgs: vec![msg],
                },
            );
            self.batch_msg_count += 1;
            return;
        }
        handle_missing_peer_message(&self.router, region_id, msg);
    }

    fn update_active_aux_count(&mut self) {
        let cfg = &self.ctx.cfg;
        if cfg.aux_worker_count == 0 {
            return;
        }
        let cpu_usage = self.cpu_util.get_cpu_util();
        let origin_active_aux_count = self.active_aux_count;
        if cpu_usage < cfg.main_worker_max_util {
            self.active_aux_count = 0;
        } else {
            let expect_aux_usage = cpu_usage - cfg.main_worker_max_util;
            self.active_aux_count = expect_aux_usage
                .div_ceil(cfg.aux_worker_max_util)
                .min(cfg.aux_worker_count);
        }
        if self.active_aux_count != origin_active_aux_count {
            debug!(
                "{}: update use aux worker count to {} on usage {}",
                self.ctx.store_id(),
                self.active_aux_count,
                cpu_usage
            );
        }
    }
}

impl Drop for RaftWorker {
    fn drop(&mut self) {
        COLD_LEADER_PROBE_PENDING_COUNT.set(0);
    }
}

fn maybe_send_apply(
    pending_state: &Arc<Mutex<ApplyTaskState>>,
    applier: &Arc<Mutex<Applier>>,
    apply_pool: &FuturePool,
    mut msgs: Vec<ApplyMsg>,
    metrics: &RaftMetrics,
) {
    if msgs.is_empty() {
        return;
    }
    let now = StdInstant::now();
    let mut estimated_size = 0;
    for msg in &mut msgs {
        estimated_size += msg.estimated_size();
        msg.on_schedule(metrics, now);
    }
    let apply_task = ApplyTask {
        msgs,
        send_time: Instant::now(),
        estimated_size,
    };
    MEMTRACE_APPLY_INFLIGHT.trace(TraceEvent::Add(estimated_size));

    let mut need_spawn = false;
    {
        let mut pending_state_mut = pending_state.lock().unwrap();
        pending_state_mut.pending_msgs.push_back(apply_task);
        if !pending_state_mut.is_running {
            need_spawn = true;
            pending_state_mut.is_running = true;
        }
    }
    if need_spawn {
        let apply_fut = ApplyFuture {
            applier: applier.clone(),
            apply_task_state: pending_state.clone(),
        };

        // this call can never fail as the thread pool use
        // unlimited queue.
        apply_pool.spawn_untracked(apply_fut).unwrap();
    }
}

pub(crate) struct RaftAuxWorker {
    ctx: RaftContext,
    task_tx: Sender<Vec<PeerInbox>>,
    task_rx: Receiver<Vec<PeerInbox>>,
    result_tx: Sender<Vec<PeerTickScheduleUpdate>>,
    io_sender: Sender<Option<IoWorkerTask>>,
    apply_pool: FuturePool,
}

impl RaftAuxWorker {
    fn new(
        ctx: GlobalContext,
        io_sender: Sender<Option<IoWorkerTask>>,
        apply_pool: FuturePool,
    ) -> (Self, Receiver<Vec<PeerTickScheduleUpdate>>) {
        let ctx = RaftContext::new(ctx, WorkerType::Aux);
        let (task_tx, task_rx) = tikv_util::mpsc::bounded(1);
        let (result_tx, result_rx) = tikv_util::mpsc::bounded(1);
        (
            Self {
                ctx,
                task_tx,
                task_rx,
                result_tx,
                io_sender,
                apply_pool,
            },
            result_rx,
        )
    }

    fn run(&mut self) {
        let store_id = self.ctx.store_id();
        let mut inbox_peer_stats = vec![InboxPeerStat::default(); PEER_INBOX_STATISTIC_COUNT];
        while let Ok(inboxes) = self.task_rx.recv() {
            if inboxes.is_empty() {
                return;
            }
            self.ctx.maybe_refresh_raft_config();
            let process_start = Instant::now();
            for mut inbox in inboxes {
                inbox.process(&mut self.ctx, &self.apply_pool, Some(&mut inbox_peer_stats));
            }
            let process_inbox_duration = process_start.saturating_elapsed();
            if process_inbox_duration > Duration::from_millis(50) {
                inbox_peer_stats.sort_by(|a, b| b.elapsed.cmp(&a.elapsed));
                warn!(
                    "store_id: {} raft aux worker batch loop takes too long, process_inbox_elapsed: {:?}, top_{} peers: {:?}",
                    store_id, process_inbox_duration, PEER_INBOX_STATISTIC_COUNT, inbox_peer_stats
                );
            }
            inbox_peer_stats.fill(InboxPeerStat::default());
            if self.ctx.global.trans.need_flush() {
                self.ctx.global.trans.flush();
            }
            persist_states(&mut self.ctx, &self.io_sender);
            self.result_tx
                .send(mem::take(&mut self.ctx.peer_tick_schedule_updates))
                .unwrap();
            batch_end(&mut self.ctx, process_start.saturating_elapsed());
        }
    }
}

fn persist_states(ctx: &mut RaftContext, io_sender: &Sender<Option<IoWorkerTask>>) {
    if ctx.persist_readies.is_empty() && ctx.raft_wb.is_empty() {
        return;
    }
    let raft_wb = mem::take(&mut ctx.raft_wb);
    let remove_dependents = mem::take(&mut ctx.remove_dependents);
    ctx.global.engines.raft.apply(&raft_wb);
    let raft_wb_entry_trackers = mem::take(&mut ctx.raft_wb_entry_trackers);
    let readies = mem::take(&mut ctx.persist_readies);
    let io_task = IoTask {
        raft_wb,
        readies,
        remove_dependents,
        raft_wb_entry_trackers,
        send_time: Instant::now(),
    };
    io_sender.send(Some(IoWorkerTask::IoTask(io_task))).unwrap();
}

fn for_each_raft_wb_entry_tracker(
    trackers: &mut [Vec<TimeTracker>],
    mut f: impl FnMut(&mut TimeTracker),
) {
    for group in trackers {
        for tracker in group {
            f(tracker);
        }
    }
}

fn observe_before_write(
    trackers: &mut [Vec<TimeTracker>],
    metrics: &StoreWriteMetrics,
    now: StdInstant,
) {
    if !metrics.waterfall_metrics {
        return;
    }
    for_each_raft_wb_entry_tracker(trackers, |tracker| {
        tracker.observe(now, &metrics.wf_before_write, |t| {
            &mut t.metrics.wf_before_write_nanos
        });
        tracker.reset(now);
    });
}

fn observe_write_end(
    trackers: &mut [Vec<TimeTracker>],
    metrics: &StoreWriteMetrics,
    now: StdInstant,
) {
    if !metrics.waterfall_metrics {
        return;
    }
    for_each_raft_wb_entry_tracker(trackers, |tracker| {
        tracker.observe(now, &metrics.wf_write_end, |t| {
            &mut t.metrics.wf_write_end_nanos
        });
        tracker.reset(now);
    });
}

fn flush_idle_raft_write_batch(
    engine: &rfengine::RfEngine,
    raft_wb: &mut WriteBatch,
    raft_wb_entry_trackers: &mut Vec<Vec<TimeTracker>>,
    metrics: &mut StoreWriteMetrics,
    last_raft_append_success_at_millis: &AtomicU64,
) {
    let mut trackers = mem::take(raft_wb_entry_trackers);
    if !raft_wb.is_empty() {
        // It is possible the idle peers did raft log gc, we should persist it.
        observe_before_write(&mut trackers, metrics, StdInstant::now());
        let wb = mem::take(raft_wb);
        engine.write(wb).unwrap();
        last_raft_append_success_at_millis.fetch_max(monotonic_raw_now_millis(), Ordering::Relaxed);
        observe_write_end(&mut trackers, metrics, StdInstant::now());
    }
    metrics.flush();
}

fn batch_end(ctx: &mut RaftContext, batch_duration: Duration) {
    if batch_duration > Duration::from_millis(50) {
        info!("raft worker batch loop takes {:?}", batch_duration);
    }
    let dur = duration_to_sec(batch_duration);
    ctx.raft_metrics.store_time.observe(dur);
    ctx.raft_metrics.process_ready.observe(dur);
    ctx.raft_metrics.maybe_flush();
    ctx.current_time = None;
    ctx.global.destroying.clear();
}

pub(crate) struct IoWorker {
    engine: rfengine::RfEngine,
    receiver: Receiver<Option<IoWorkerTask>>,
    router: RaftRouter,
    trans: Box<dyn Transport>,
    wb: WriteBatch,
    max_batch_size: usize,
    // min write duration is used to avoid too frequent write to raft db to avoid write
    // amplification.
    min_write_duration: Duration,

    metrics: StoreWriteMetrics,
    last_raft_append_success_at_millis: Arc<AtomicU64>,
}

impl IoWorker {
    pub(crate) fn new(
        engine: rfengine::RfEngine,
        router: RaftRouter,
        trans: Box<dyn Transport>,
        max_batch_size: usize,
        min_write_duration: Duration,
        io_notify_capacity: usize,
        waterfall_metrics: bool,
        last_raft_append_success_at_millis: Arc<AtomicU64>,
    ) -> (Self, Sender<Option<IoWorkerTask>>) {
        let (sender, receiver) = if io_notify_capacity == 0 {
            // Represents that there is no limit for io notification channel.
            tikv_util::mpsc::unbounded()
        } else {
            tikv_util::mpsc::bounded(io_notify_capacity)
        };
        (
            Self {
                engine,
                receiver,
                router,
                trans,
                wb: Default::default(),
                max_batch_size,
                min_write_duration,
                metrics: StoreWriteMetrics::new(waterfall_metrics),
                last_raft_append_success_at_millis,
            },
            sender,
        )
    }

    fn handle_io_task(&self, io_task: IoTask, tasks: &mut Vec<IoTask>) -> usize {
        self.metrics
            .task_wait
            .observe(duration_to_sec(io_task.send_time.saturating_elapsed()));

        let size = io_task.raft_wb.estimated_size();
        tasks.push(io_task);
        size
    }

    pub(crate) fn run(&mut self) {
        while let Ok(Some(t)) = self.receiver.recv() {
            match t {
                IoWorkerTask::IoTask(io_task) => {
                    let len = self.receiver.len();
                    let mut tasks = Vec::with_capacity(len + 1);

                    let mut total_estimated_size = self.handle_io_task(io_task, &mut tasks);
                    for _ in 0..len {
                        if total_estimated_size >= self.max_batch_size {
                            break;
                        }

                        let task = self.receiver.recv().unwrap();
                        if task.is_none() {
                            return;
                        }
                        match task.unwrap() {
                            IoWorkerTask::IoTask(io_task) => {
                                total_estimated_size += self.handle_io_task(io_task, &mut tasks);
                            }
                            IoWorkerTask::UpdateConfig {
                                max_batch_size,
                                min_write_duration,
                            } => {
                                self.update_config(max_batch_size, min_write_duration);
                            }
                        }
                    }

                    self.handle_tasks(tasks);
                }
                IoWorkerTask::UpdateConfig {
                    max_batch_size,
                    min_write_duration,
                } => {
                    self.update_config(max_batch_size, min_write_duration);
                }
            }
        }
    }

    fn update_config(
        &mut self,
        max_batch_size: Option<usize>,
        min_write_duration: Option<Duration>,
    ) {
        fail::fail_point!("rfstore_io_worker_update_cfg");
        if let Some(batch_size) = max_batch_size {
            self.max_batch_size = batch_size;
        }
        if let Some(dur) = min_write_duration {
            self.min_write_duration = dur;
        }
    }

    fn handle_tasks(&mut self, mut tasks: Vec<IoTask>) {
        let now = StdInstant::now();
        for task in &mut tasks {
            if !task.raft_wb.is_empty() {
                let wb = mem::take(&mut task.raft_wb);
                self.wb.merge_write_batch(wb);
            }
            // Waterfall metrics: record the timestamp right before persisting raft entries.
            observe_before_write(&mut task.raft_wb_entry_trackers, &self.metrics, now);
        }

        let timer = StdInstant::now();
        let mut after_write = timer;
        if !self.wb.is_empty() {
            let wb = mem::take(&mut self.wb);
            fail_point!(
                "rfstore_before_save_on_store_1",
                self.engine.get_engine_id() == 1,
                |_| {}
            );
            let write_size = self.engine.persist(wb).unwrap();
            // This is the only raft-side progress signal used to veto fail-fast.
            self.last_raft_append_success_at_millis
                .fetch_max(monotonic_raw_now_millis(), Ordering::Relaxed);
            after_write = StdInstant::now();
            let write_raft_db_dur = after_write.saturating_duration_since(timer);
            if write_raft_db_dur > Duration::from_millis(40) {
                info!(
                    "io worker write raft db takes too long {:?}， size {}",
                    write_raft_db_dur, write_size
                );
            }
            STORE_WRITE_RAFTDB_DURATION_HISTOGRAM.observe(duration_to_sec(write_raft_db_dur));
            STORE_WRITE_TRIGGER_SIZE_HISTOGRAM.observe(write_size as f64);
        }

        // Waterfall metrics: record the timestamp when raft entries are persisted.
        let now = StdInstant::now();
        for mut task in tasks {
            observe_write_end(&mut task.raft_wb_entry_trackers, &self.metrics, now);

            for mut ready in task.readies {
                let raft_messages = mem::take(&mut ready.raft_messages);
                for msg in raft_messages {
                    debug!(
                        "follower send raft message";
                        "region_id" => msg.region_id,
                        "message_type" => %util::MsgType(&msg),
                        "from_peer_id" => msg.get_from_peer().get_id(),
                        "to_peer_id" => msg.get_to_peer().get_id(),
                    );
                    if let Err(err) = self.trans.send(msg) {
                        error!("failed to send persist raft message {:?}", err);
                    }
                }
                let region_id = ready.region_id;
                self.router.send(region_id, PeerMsg::Persisted(ready));
            }

            for (parent_id, dependent_id) in task.remove_dependents {
                remove_dependent(&self.engine, &self.router, parent_id, dependent_id);
            }
        }
        if self.trans.need_flush() {
            self.trans.flush();
        }
        let end_time = StdInstant::now();
        let handle_time = end_time.saturating_duration_since(timer);
        if self.min_write_duration > handle_time {
            let duration = self.min_write_duration - handle_time;
            std::thread::sleep(duration);
            STORE_WRITE_MIN_WRITE_PAUSE_DURATION_HISTOGRAM.observe(duration.as_secs_f64());
        }
        let send_time = duration_to_sec(end_time.saturating_duration_since(after_write));
        STORE_WRITE_SEND_DURATION_HISTOGRAM.observe(send_time);
        self.metrics.flush();
    }
}

struct SegmentTicker {
    segments: Vec<HashSet<u64>>,
    tick_interval_ms: u64,
    last_tick: Instant,
    tick_segment_idx: usize,
    /// Identifies the sweep currently being processed.
    sweep_id: u64,
    len: usize,
}

impl SegmentTicker {
    fn new(tick_interval_ms: u64, segment_count: usize) -> Self {
        Self {
            segments: vec![HashSet::default(); segment_count],
            tick_interval_ms,
            last_tick: Instant::now(),
            tick_segment_idx: 0,
            sweep_id: 0,
            len: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn tick(&mut self) -> &[HashSet<u64>] {
        let segment_count = self.segments.len();
        let tick_elapsed_millis = self.last_tick.saturating_elapsed().as_millis() as u64;
        let current_tick_seg_idx = self.tick_segment_idx;
        let next_tick_seg_idx = min(
            (tick_elapsed_millis * segment_count as u64 / self.tick_interval_ms) as usize,
            segment_count,
        );
        if next_tick_seg_idx == segment_count {
            self.sweep_id = self.sweep_id.wrapping_add(1);
            self.last_tick = Instant::now();
            self.tick_segment_idx = 0;
        } else {
            self.tick_segment_idx = next_tick_seg_idx;
        }
        &self.segments[current_tick_seg_idx..next_tick_seg_idx]
    }

    /// Ticks the next segment in order without catching up after a delayed
    /// loop.
    fn tick_next_segment(&mut self) -> Option<&HashSet<u64>> {
        let segment_interval =
            Duration::from_millis(self.tick_interval_ms) / self.segments.len() as u32;
        if self.last_tick.saturating_elapsed() < segment_interval {
            return None;
        }
        self.last_tick = Instant::now();
        let segment_idx = self.tick_segment_idx;
        self.tick_segment_idx = (segment_idx + 1) % self.segments.len();
        if self.tick_segment_idx == 0 {
            self.sweep_id = self.sweep_id.wrapping_add(1);
        }
        Some(&self.segments[segment_idx])
    }

    fn insert(&mut self, region_id: u64) -> bool {
        if self.is_empty() {
            self.last_tick = Instant::now();
            self.tick_segment_idx = 0;
        }
        let seg_idx = self.region_segment_idx(region_id);
        let inserted = self.segments[seg_idx].insert(region_id);
        if inserted {
            self.len += 1;
        }
        inserted
    }

    fn remove(&mut self, region_id: u64) {
        let seg_idx = self.region_segment_idx(region_id);
        if self.segments[seg_idx].remove(&region_id) {
            self.len -= 1;
        }
    }

    fn region_segment_idx(&self, region_id: u64) -> usize {
        crc32c::crc32c(&region_id.to_le_bytes()) as usize % self.segments.len()
    }
}

fn update_cold_deadline(
    deadlines: &mut HashMap<u64, StdInstant>,
    heap: &mut BinaryHeap<Reverse<(StdInstant, u64)>>,
    region_id: u64,
    deadline: StdInstant,
) {
    if deadlines.get(&region_id).copied() == Some(deadline) {
        return;
    }
    deadlines.insert(region_id, deadline);
    heap.push(Reverse((deadline, region_id)));
}

fn take_expired_cold_deadlines(
    deadlines: &mut HashMap<u64, StdInstant>,
    heap: &mut BinaryHeap<Reverse<(StdInstant, u64)>>,
    now: StdInstant,
    max_work_count: usize,
) -> Vec<u64> {
    let Some(&Reverse((first_deadline, _))) = heap.peek() else {
        return Vec::new();
    };
    if first_deadline > now {
        return Vec::new();
    }
    let mut expired = Vec::with_capacity(max_work_count.min(deadlines.len()));
    for _ in 0..max_work_count {
        let Some(&Reverse((deadline, region_id))) = heap.peek() else {
            break;
        };
        if deadline > now {
            break;
        }
        heap.pop();
        if deadlines.get(&region_id).copied() != Some(deadline) {
            continue;
        }
        deadlines.remove(&region_id);
        expired.push(region_id);
    }
    expired
}

fn rebuild_cold_deadline_heap_if_needed(
    deadlines: &HashMap<u64, StdInstant>,
    heap: &mut BinaryHeap<Reverse<(StdInstant, u64)>>,
) {
    let stale_entries = heap.len().saturating_sub(deadlines.len());
    let rebuild_threshold = deadlines.len().max(COLD_DEADLINE_HEAP_REBUILD_SLACK);
    if stale_entries < rebuild_threshold {
        return;
    }
    *heap = deadlines
        .iter()
        .map(|(&region_id, &deadline)| Reverse((deadline, region_id)))
        .collect();
}

const IDLE_SEGMENTS: usize = 128;

pub(crate) struct RaftIdleWorker {
    ctx: RaftContext,
    rx: Receiver<(u64, Box<PeerMsg>)>,
    apply_pool: FuturePool,
    idle_peers: HashMap<u64, PeerInbox>,
    ticker: SegmentTicker,
    metrics: StoreWriteMetrics,
}

impl RaftIdleWorker {
    fn new(ctx: RaftContext, rx: Receiver<(u64, Box<PeerMsg>)>, apply_pool: FuturePool) -> Self {
        let mut idle_tick_interval = ctx.cfg.raft_base_tick_interval.as_millis();
        let waterfall_metrics = ctx.cfg.waterfall_metrics;
        if ctx.cfg.idle_worker_tick_slow {
            // Slow down the idle ticker by double the base tick interval to reduce the
            // heartbeat overhead.
            idle_tick_interval *= 2;
        }
        let ticker = SegmentTicker::new(idle_tick_interval, IDLE_SEGMENTS);
        RaftIdleWorker {
            ctx,
            rx,
            apply_pool,
            idle_peers: HashMap::default(),
            ticker,
            metrics: StoreWriteMetrics::new(waterfall_metrics),
        }
    }

    fn need_wake_up(idle_peer: &PeerInbox) -> Option<String> {
        idle_peer
            .msgs
            .iter()
            .find(|msg| !Self::is_heartbeat(msg))
            .map(|msg| msg.type_str().to_string())
    }

    fn is_heartbeat(msg: &PeerMsg) -> bool {
        match msg {
            PeerMsg::RaftMessage(raft_msg) => matches!(
                raft_msg.get_message().get_msg_type(),
                MessageType::MsgHeartbeat | MessageType::MsgHeartbeatResponse
            ),
            _ => {
                debug!("not heartbeat msg {:?}", msg);
                false
            }
        }
    }

    fn peer_should_leave_idle_worker(idle_peer: &PeerInbox) -> bool {
        let peer_fsm = idle_peer.peer.peer_fsm.lock().unwrap();
        peer_fsm.stopped || peer_fsm.peer.is_cold()
    }

    fn run(&mut self) {
        let mut update_regions = HashSet::new();
        let mut departed_regions = Vec::new();
        loop {
            self.ctx.maybe_refresh_raft_config();
            let loop_start = match self.receive_msgs(&mut update_regions) {
                Ok(start_time) => start_time,
                Err(_) => return,
            };
            for region_id in &update_regions {
                let idle_peer = self.idle_peers.get(region_id).unwrap();
                if let Some(msg_type) = Self::need_wake_up(idle_peer) {
                    let store_id = self.ctx.store_id();
                    let idle_peer = self.idle_peers.remove(region_id).unwrap();
                    self.ticker.remove(*region_id);
                    let mut peer_fsm = idle_peer.peer.peer_fsm.lock().unwrap();
                    peer_fsm.peer.last_active_time = tikv_util::time::Instant::now_coarse();
                    drop(peer_fsm);
                    info!("{}:{}: wake up by {}", store_id, region_id, msg_type);
                    self.ctx
                        .global
                        .router
                        .send(*region_id, PeerMsg::WakeUp(idle_peer));
                }
            }
            for segment in self.ticker.tick() {
                for region_id in segment {
                    if let Some(idle_peer) = self.idle_peers.get_mut(region_id) {
                        idle_peer.msgs.push(Box::new(PeerMsg::Tick));
                        idle_peer.process(&mut self.ctx, &self.apply_pool, None);
                        update_regions.remove(region_id);
                        if Self::peer_should_leave_idle_worker(idle_peer) {
                            departed_regions.push(*region_id);
                        }
                    }
                }
            }
            for region_id in update_regions.drain() {
                if let Some(idle_peer) = self.idle_peers.get_mut(&region_id) {
                    idle_peer.process(&mut self.ctx, &self.apply_pool, None);
                    if Self::peer_should_leave_idle_worker(idle_peer) {
                        departed_regions.push(region_id);
                    }
                }
            }
            for region_id in departed_regions.drain(..) {
                let mut idle_peer = self.idle_peers.remove(&region_id).unwrap();
                self.ticker.remove(region_id);
                if idle_peer.peer.peer_fsm.lock().unwrap().stopped {
                    idle_peer.handle_msgs_for_removed_peer(&self.ctx.global.router, region_id);
                    continue;
                }
                debug!(
                    "cold peer leaves idle worker";
                    "store_id" => self.ctx.store_id(),
                    "region_id" => region_id,
                );
                self.ctx
                    .global
                    .router
                    .send(region_id, PeerMsg::WakeUp(idle_peer));
            }
            IDLE_PEER_COUNT.set(self.idle_peers.len() as i64);
            flush_idle_raft_write_batch(
                &self.ctx.global.engines.raft,
                &mut self.ctx.raft_wb,
                &mut self.ctx.raft_wb_entry_trackers,
                &mut self.metrics,
                &self.ctx.global.last_raft_append_success_at_millis,
            );
            let process_duration = loop_start.saturating_elapsed();
            if self.ctx.global.trans_idle.need_flush() {
                self.ctx.global.trans_idle.flush();
            }
            let loop_duration = loop_start.saturating_elapsed();
            if loop_duration > Duration::from_millis(100) {
                info!(
                    "raft idle worker batch loop takes {:?}, process {:?}",
                    loop_duration, process_duration
                );
            }
        }
    }

    fn receive_msgs(
        &mut self,
        update_regions: &mut HashSet<u64>,
    ) -> Result<tikv_util::time::Instant, RecvTimeoutError> {
        let res = self.rx.recv_timeout(Duration::from_millis(10));
        let receive_time = tikv_util::time::Instant::now();
        let mut messages = vec![];
        match res {
            Ok((region_id, msg)) => {
                let mut batch_size = msg.size();
                messages.push((region_id, msg));

                let msg_len = self.rx.len();
                for _ in 0..msg_len {
                    if batch_size > self.ctx.cfg.raft_worker_max_batch_size.0 as usize {
                        break;
                    }
                    let (region_id, msg) = self.rx.recv()?;
                    batch_size += msg.size();
                    messages.push((region_id, msg));
                }
            }
            Err(RecvTimeoutError::Disconnected) => return Err(RecvTimeoutError::Disconnected),
            Err(RecvTimeoutError::Timeout) => {}
        }
        for (region_id, message) in messages {
            // Idle hands an inbox from the main worker to this idle worker.
            // Remove any stopped inbox for the same Region before installing the new one.
            // Otherwise the new inbox would be queued inside the old inbox and dropped
            // when the main worker rejects the old peer's WakeUp.
            if matches!(*message, PeerMsg::Idle(_))
                && self
                    .idle_peers
                    .get(&region_id)
                    .is_some_and(|idle_peer| idle_peer.peer.peer_fsm.lock().unwrap().stopped)
            {
                let mut old_inbox = self.idle_peers.remove(&region_id).unwrap();
                self.ticker.remove(region_id);
                old_inbox.handle_msgs_for_removed_peer(&self.ctx.global.router, region_id);
            }
            if let Some(idle_peer) = self.idle_peers.get_mut(&region_id) {
                idle_peer.msgs.push(message);
                update_regions.insert(region_id);
            } else if let PeerMsg::Idle(idle_peer) = *message {
                self.idle_peers.insert(region_id, idle_peer);
                self.ticker.insert(region_id);
                IDLE_PEER_COUNT.set(self.idle_peers.len() as i64);
            } else {
                // The peer has been waked up, resend the message to main thread.
                match *message {
                    PeerMsg::StoreMsgForWakeUp(store_msg) => {
                        self.ctx.global.router.send_store(store_msg);
                    }
                    msg => {
                        self.ctx.global.router.send(region_id, msg);
                    }
                }
            }
        }
        Ok(receive_time)
    }
}

#[cfg(test)]
mod tests {
    use rfengine::RfEngineConfig;
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn test_stopped_idle_peer_is_released_without_incoming_messages() {
        use std::thread;

        use tikv_util::yatp_pool::{DefaultTicker, YatpPoolBuilder};

        use crate::store::tests::{new_test_engines, new_test_peer_fsm, new_test_raft_ctx};

        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let (engines, _tmp_dir) = new_test_engines();
        let fsm = new_test_peer_fsm(engines.clone(), &initial_region(1, 1, 1)).unwrap();
        let peer = PeerStates::new(Applier::new_from_peer(&fsm), fsm);
        let weak_fsm = Arc::downgrade(&peer.peer_fsm);
        let weak_applier = Arc::downgrade(&peer.applier);
        let mut ctx = new_test_raft_ctx(engines, None);
        ctx.worker_type = WorkerType::Idle;
        ctx.cfg.raft_base_tick_interval = tikv_util::config::ReadableDuration::millis(10);
        ctx.cfg.idle_worker_tick_slow = false;
        ctx.cfg.cold_region.policy = ColdRegionPolicy::Disabled;
        let apply_pool = YatpPoolBuilder::new(DefaultTicker)
            .name_prefix("test-stopped-idle-peer")
            .thread_count(1, 1, 1)
            .build_future_pool();
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let mut worker = RaftIdleWorker::new(ctx, receiver, apply_pool);
        sender
            .send((1, Box::new(PeerMsg::Idle(PeerInbox::new(peer.clone())))))
            .unwrap();
        // Admit the peer through the real handoff path, then model merge-source
        // destruction before allowing any periodic tick to process it.
        worker.receive_msgs(&mut HashSet::new()).unwrap();
        assert_eq!(Arc::strong_count(&peer.peer_fsm), 2);
        peer.peer_fsm.lock().unwrap().stop();
        drop(peer);
        let handle = thread::spawn(move || {
            tikv_util::thread_group::set_properties(Some(
                tikv_util::thread_group::GroupProperties::default(),
            ));
            worker.run();
            worker
        });

        // No external message wakes the peer. Periodic ticking must release both
        // the FSM and applier rather than retaining the peer and growing its inbox.
        let deadline = StdInstant::now() + Duration::from_secs(3);
        while weak_fsm.strong_count() != 0 && StdInstant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }
        let released = weak_fsm.strong_count() == 0 && weak_applier.strong_count() == 0;
        drop(sender);
        let worker = handle.join().unwrap();
        assert!(released, "stopped idle peer is still retained");
        assert!(worker.idle_peers.is_empty());
        assert!(worker.ticker.is_empty());
    }

    fn new_test_peer_and_context() -> (PeerStates, RaftContext, TempDir) {
        use crate::store::tests::{new_test_engines, new_test_peer_fsm, new_test_raft_ctx};

        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let (engines, tmp_dir) = new_test_engines();
        let fsm = new_test_peer_fsm(engines.clone(), &initial_region(1, 1, 1)).unwrap();
        let peer = PeerStates::new(Applier::new_from_peer(&fsm), fsm);
        (peer, new_test_raft_ctx(engines, None), tmp_dir)
    }

    fn new_test_apply_pool() -> FuturePool {
        tikv_util::yatp_pool::YatpPoolBuilder::new(tikv_util::yatp_pool::DefaultTicker)
            .name_prefix("test-idle-peer-cleanup")
            .thread_count(1, 1, 1)
            .build_future_pool()
    }

    #[test]
    fn test_stopped_peer_inbox_finishes_callbacks_and_forwards_store_messages() {
        let (peer, mut ctx, _tmp_dir) = new_test_peer_and_context();
        peer.peer_fsm.lock().unwrap().stop();
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
        ctx.global.router = RaftRouter::new(peer_sender, store_sender);
        let (response_sender, response_receiver) = std::sync::mpsc::channel();
        let command_sender = response_sender.clone();
        let command = RaftCommand::new(
            kvproto::raft_cmdpb::RaftCmdRequest::default(),
            Default::default(),
            Callback::write(Box::new(move |response| {
                command_sender.send(response.response).unwrap();
            })),
        );
        let engine_sender = response_sender.clone();
        let casual_sender = response_sender.clone();
        let capture_sender = response_sender.clone();
        let mut inbox = PeerInbox::new(peer);
        inbox.msgs = vec![
            Box::new(PeerMsg::Tick),
            Box::new(PeerMsg::RaftCommand(command)),
            Box::new(PeerMsg::GenerateEngineChangeSet(
                kvenginepb::ChangeSet::default(),
                Callback::write(Box::new(move |response| {
                    engine_sender.send(response.response).unwrap();
                })),
            )),
            Box::new(PeerMsg::CasualMessage(CasualMessage::IngestFiles {
                cs: kvenginepb::ChangeSet::default(),
                callback: Callback::write(Box::new(move |response| {
                    casual_sender.send(response.response).unwrap();
                })),
            })),
            Box::new(PeerMsg::SignificantMsg(SignificantMsg::CaptureChange {
                cmd: raftstore::store::fsm::ChangeObserver::from_cdc(
                    1,
                    raftstore::coprocessor::ObserveHandle::new(),
                ),
                region_epoch: Default::default(),
                callback: Callback::read(Box::new(move |response| {
                    capture_sender.send(response.response).unwrap();
                })),
                can_apply: true,
            })),
            Box::new(PeerMsg::SignificantMsg(SignificantMsg::LeaderCallback(
                Callback::read(Box::new(move |response| {
                    response_sender.send(response.response).unwrap();
                })),
            ))),
            Box::new(PeerMsg::StoreMsgForWakeUp(StoreMsg::DependentsEmpty(1))),
            Box::new(PeerMsg::RaftMessage(
                kvproto::raft_serverpb::RaftMessage::default(),
            )),
        ];
        let pool = new_test_apply_pool();
        inbox.process(&mut ctx, &pool, None);
        assert!(inbox.msgs.is_empty());
        for _ in 0..5 {
            let response = response_receiver
                .recv_timeout(Duration::from_secs(1))
                .unwrap();
            assert!(response.get_header().get_error().has_region_not_found());
            assert_eq!(
                response
                    .get_header()
                    .get_error()
                    .get_region_not_found()
                    .get_region_id(),
                1
            );
        }
        assert!(matches!(
            store_receiver.try_recv().unwrap(),
            StoreMsg::DependentsEmpty(1)
        ));
        assert!(matches!(
            store_receiver.try_recv().unwrap(),
            StoreMsg::RaftMessage(_)
        ));
        assert!(
            peer_receiver.is_empty(),
            "old messages must not reach a replacement peer"
        );

        // Repeated processing cannot retain even one periodic Tick.
        for _ in 0..10 {
            inbox.msgs.push(Box::new(PeerMsg::Tick));
            inbox.process(&mut ctx, &pool, None);
            assert!(inbox.msgs.is_empty());
        }
    }

    #[test]
    fn test_idle_snapshot_ready_replay_handles_current_and_removed_peers() {
        use std::thread;

        for remove_before_replay in [false, true] {
            let (peer, mut ctx, _tmp_dir) = new_test_peer_and_context();
            {
                let fsm = peer.peer_fsm.lock().unwrap();
                ctx.global
                    .readers
                    .pin()
                    .insert(1, ReadDelegate::from_peer(&fsm.peer));
            }
            let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
            let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
            let router = RaftRouter::new(peer_sender, store_sender);
            ctx.global.router = router.clone();
            let store_fsm = StoreFsm::new(store_receiver, &ctx.cfg);
            let startup = StartupBatchState::new(&ctx.cfg, []);
            let mut store_ctx =
                StoreContext::new(ctx, Arc::new(Mutex::new(StoreMeta::new(0))), startup);
            store_ctx.insert_peer(1, peer.clone());
            store_ctx.idle_regions.insert(1);
            store_ctx.set_peer_regular_tick(1, false);
            let (idle_sender, idle_receiver) = tikv_util::mpsc::unbounded();
            store_ctx.idle_sender = Some(idle_sender);
            let apply_pool = new_test_apply_pool();
            let idle_ctx = RaftContext::new(store_ctx.global.clone(), WorkerType::Idle);
            let mut idle_worker = RaftIdleWorker::new(idle_ctx, idle_receiver, apply_pool.clone());
            let (io_sender, _io_receiver) = tikv_util::mpsc::unbounded();
            let mut worker = RaftWorker::new(
                store_ctx,
                peer_receiver,
                router,
                io_sender,
                store_fsm,
                CpuUtilCollector::new("test-snapshot-ready-replay".to_owned()).get_cpu_util_ref(),
                apply_pool.clone(),
            );

            // Admit the inbox before the Store defers its snapshot notification.
            worker
                .ctx
                .idle_sender
                .as_ref()
                .unwrap()
                .send((1, Box::new(PeerMsg::Idle(PeerInbox::new(peer.clone())))))
                .unwrap();
            idle_worker.receive_msgs(&mut HashSet::new()).unwrap();
            assert!(
                StoreMsgHandler::new(&mut worker.store_fsm, &mut worker.ctx)
                    .handle_msg(StoreMsg::SnapshotReady(1))
                    .is_none()
            );
            if remove_before_replay {
                let mut fsm = peer.peer_fsm.lock().unwrap();
                fsm.stop();
                worker.ctx.remove_peer(1);
            }

            // Run the real idle loop, then consume its WakeUp on the main worker.
            let handle = thread::spawn(move || {
                tikv_util::thread_group::set_properties(Some(
                    tikv_util::thread_group::GroupProperties::default(),
                ));
                idle_worker.run();
                idle_worker
            });
            let (region_id, message) = worker
                .receiver
                .recv_timeout(Duration::from_secs(3))
                .unwrap();
            worker.ctx.idle_sender.take();
            let idle_worker = handle.join().unwrap();
            assert!(idle_worker.idle_peers.is_empty());
            assert!(idle_worker.ticker.is_empty());
            assert!(matches!(*message, PeerMsg::WakeUp(_)));
            let mut inboxes = Inboxes::new();
            worker.append_msg(&mut inboxes, region_id, message);
            // Replay the wrapper through the peer dispatcher; Ready is handled at the
            // Store.
            for (_, mut inbox) in inboxes.inboxes.drain() {
                let mut fsm = inbox.peer.peer_fsm.lock().unwrap();
                PeerMsgHandler::new(&mut fsm, &mut worker.ctx.raft_ctx)
                    .handle_msgs(&mut inbox.msgs);
            }

            // Consume the notification at the Store, not just at the channel boundary.
            assert!(worker.ctx.persist_readies.is_empty());
            assert!(worker.ctx.apply_msgs.msgs.is_empty());
            if !remove_before_replay {
                assert!(peer.peer_fsm.lock().unwrap().peer.raft_group.has_ready());
            }
            let replayed = worker.store_fsm.receiver.try_recv().unwrap();
            assert!(matches!(replayed, StoreMsg::SnapshotReady(1)));
            let apply_region =
                StoreMsgHandler::new(&mut worker.store_fsm, &mut worker.ctx).handle_msg(replayed);
            assert!(!worker.ctx.idle_regions.contains(&1));
            if remove_before_replay {
                assert!(apply_region.is_none());
                assert!(worker.ctx.try_get_peer(1).is_none());
                assert!(worker.ctx.apply_msgs.msgs.is_empty());
                assert!(worker.ctx.persist_readies.is_empty());
            } else {
                assert_eq!(apply_region, Some(1));
                assert!(!worker.ctx.apply_msgs.msgs.is_empty());
                assert_eq!(worker.ctx.persist_readies.len(), 1);
                assert!(Arc::ptr_eq(
                    &worker.ctx.get_peer(1).peer_fsm,
                    &peer.peer_fsm,
                ));
            }
        }
    }

    #[test]
    fn test_stale_idle_wakeup_does_not_replace_current_peer() {
        let (old_peer, ctx, _tmp_dir) = new_test_peer_and_context();
        let current_fsm = crate::store::tests::new_test_peer_fsm(
            ctx.global.engines.clone(),
            &initial_region(1, 1, 1),
        )
        .unwrap();
        let current_peer = PeerStates::new(Applier::new_from_peer(&current_fsm), current_fsm);
        old_peer.peer_fsm.lock().unwrap().stop();

        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        let store_fsm = StoreFsm::new(store_receiver, &ctx.cfg);
        let startup = StartupBatchState::new(&ctx.cfg, []);
        let mut store_ctx =
            StoreContext::new(ctx, Arc::new(Mutex::new(StoreMeta::new(0))), startup);
        store_ctx.insert_peer(1, current_peer.clone());
        store_ctx.idle_regions.insert(1);
        store_ctx.set_peer_regular_tick(1, false);
        let (io_sender, _io_receiver) = tikv_util::mpsc::unbounded();
        let mut worker = RaftWorker::new(
            store_ctx,
            peer_receiver,
            router,
            io_sender,
            store_fsm,
            CpuUtilCollector::new("test-stale-wakeup".to_owned()).get_cpu_util_ref(),
            new_test_apply_pool(),
        );
        let mut inboxes = Inboxes::new();
        inboxes
            .inboxes
            .insert(1, PeerInbox::new(current_peer.clone()));
        let (sender, receiver) = std::sync::mpsc::channel();
        let command = RaftCommand::new(
            kvproto::raft_cmdpb::RaftCmdRequest::default(),
            Default::default(),
            Callback::write(Box::new(move |response| {
                sender.send(response.response).unwrap()
            })),
        );
        let mut old_inbox = PeerInbox::new(old_peer);
        old_inbox.msgs.push(Box::new(PeerMsg::RaftCommand(command)));
        worker.append_msg(&mut inboxes, 1, Box::new(PeerMsg::WakeUp(old_inbox)));
        assert!(Arc::ptr_eq(
            &inboxes.inboxes[&1].peer.peer_fsm,
            &current_peer.peer_fsm,
        ));
        assert!(worker.ctx.idle_regions.contains(&1));
        assert!(
            (0..PEER_SEGMENTS).all(|segment| !worker.ctx.active_tick_regions(segment).contains(&1))
        );
        assert_eq!(worker.batch_msg_count, 0);
        let response = receiver.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(response.get_header().get_error().has_region_not_found());

        // A valid handoff still restores the current peer's normal tick schedule.
        let mut current_inbox = PeerInbox::new(current_peer.clone());
        current_inbox.msgs.push(Box::new(PeerMsg::Tick));
        worker.append_msg(&mut inboxes, 1, Box::new(PeerMsg::WakeUp(current_inbox)));
        assert!(!worker.ctx.idle_regions.contains(&1));
        assert!(
            (0..PEER_SEGMENTS).any(|segment| worker.ctx.active_tick_regions(segment).contains(&1))
        );
        assert!(Arc::ptr_eq(
            &inboxes.inboxes[&1].peer.peer_fsm,
            &current_peer.peer_fsm,
        ));
        assert_eq!(inboxes.inboxes[&1].msgs.len(), 1);
        assert_eq!(worker.batch_msg_count, 1);
    }

    #[test]
    fn test_new_idle_handoff_replaces_stopped_inbox_before_its_tick() {
        let (old_peer, ctx, _tmp_dir) = new_test_peer_and_context();
        let current_fsm = crate::store::tests::new_test_peer_fsm(
            ctx.global.engines.clone(),
            &initial_region(1, 1, 1),
        )
        .unwrap();
        let current_peer = PeerStates::new(Applier::new_from_peer(&current_fsm), current_fsm);
        old_peer.peer_fsm.lock().unwrap().stop();
        let weak_old_fsm = Arc::downgrade(&old_peer.peer_fsm);
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        let mut worker = RaftIdleWorker::new(ctx, receiver, new_test_apply_pool());
        let (callback_sender, callback_receiver) = std::sync::mpsc::channel();
        let mut old_inbox = PeerInbox::new(old_peer);
        old_inbox
            .msgs
            .push(Box::new(PeerMsg::GenerateEngineChangeSet(
                kvenginepb::ChangeSet::default(),
                Callback::write(Box::new(move |response| {
                    callback_sender.send(response.response).unwrap();
                })),
            )));
        worker.idle_peers.insert(1, old_inbox);
        worker.ticker.insert(1);
        sender
            .send((
                1,
                Box::new(PeerMsg::Idle(PeerInbox::new(current_peer.clone()))),
            ))
            .unwrap();
        worker.receive_msgs(&mut HashSet::new()).unwrap();

        assert_eq!(weak_old_fsm.strong_count(), 0);
        assert!(Arc::ptr_eq(
            &worker.idle_peers[&1].peer.peer_fsm,
            &current_peer.peer_fsm,
        ));
        assert!(worker.idle_peers[&1].msgs.is_empty());
        assert_eq!(worker.ticker.len, 1);
        let response = callback_receiver
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        assert!(response.get_header().get_error().has_region_not_found());
    }

    fn new_test_rf_engine() -> (rfengine::RfEngine, TempDir) {
        let tmp_dir = tempfile::tempdir().unwrap();
        let data_dir = tmp_dir.path();
        let mut cfg = RfEngineConfig::default();
        cfg.wal_sync_dir = format!("{}/wal", data_dir.display());
        let engine = rfengine::RfEngine::open(
            data_dir.join("rfengine").as_path(),
            &cfg,
            Some(data_dir),
            None,
        )
        .unwrap();
        (engine, tmp_dir)
    }

    #[test]
    fn test_flush_idle_raft_write_batch_clears_empty_trackers() {
        let (engine, _tmp_dir) = new_test_rf_engine();
        let mut raft_wb = WriteBatch::new();
        let mut trackers = vec![vec![], vec![]];
        let mut metrics = StoreWriteMetrics::new(false);
        let last_success_at = AtomicU64::new(0);

        flush_idle_raft_write_batch(
            &engine,
            &mut raft_wb,
            &mut trackers,
            &mut metrics,
            &last_success_at,
        );

        assert!(raft_wb.is_empty());
        assert!(trackers.is_empty());
        assert_eq!(last_success_at.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_flush_idle_raft_write_batch_persists_and_clears_trackers() {
        let (engine, _tmp_dir) = new_test_rf_engine();
        let mut raft_wb = WriteBatch::new();
        raft_wb.append_raft_log(
            1,
            1,
            1,
            &raft_proto::eraftpb::Entry {
                index: 1,
                term: 1,
                ..Default::default()
            },
        );
        let mut trackers = vec![vec![TimeTracker::default()]];
        let mut metrics = StoreWriteMetrics::new(true);
        let last_success_at = AtomicU64::new(0);

        flush_idle_raft_write_batch(
            &engine,
            &mut raft_wb,
            &mut trackers,
            &mut metrics,
            &last_success_at,
        );

        assert!(raft_wb.is_empty());
        assert!(trackers.is_empty());
        assert_ne!(last_success_at.load(Ordering::Relaxed), 0);
        assert_eq!(engine.get_raft_entry(1, 1).unwrap().index, 1);
    }

    #[test]
    fn test_startup_peer_state_requires_activation_before_connected() {
        let state = StartupPeerState::default();
        assert!(!state.is_inactive());
        assert!(!state.maybe_mark_connected());

        state.manage_as_inactive();
        assert!(state.is_inactive());
        assert!(!state.maybe_mark_connected());

        assert!(state.activate());
        assert!(!state.is_inactive());
        assert!(state.maybe_mark_connected());
        assert!(!state.maybe_mark_connected());
    }

    #[test]
    fn test_segment_ticker_restarts_epoch_after_empty_period() {
        let mut ticker = SegmentTicker::new(60_000, 16);
        ticker.last_tick = Instant::now() - Duration::from_secs(120);
        ticker.tick_segment_idx = 8;

        assert!(ticker.insert(42));
        assert_eq!(ticker.tick_segment_idx, 0);
        assert!(ticker.tick().is_empty());

        ticker.last_tick = Instant::now() - Duration::from_secs(60);
        assert_eq!(ticker.tick().len(), 16);
        assert_eq!(ticker.sweep_id, 1);
    }

    #[test]
    fn test_segment_ticker_ticks_next_segment_after_slow_loop() {
        let mut ticker = SegmentTicker::new(60_000, 16);
        ticker.segments[0].insert(1);
        ticker.segments[1].insert(2);
        ticker.last_tick = Instant::now() - Duration::from_secs(30);

        assert!(ticker.tick_next_segment().unwrap().contains(&1));
        assert_eq!(ticker.tick_segment_idx, 1);
        assert!(ticker.tick_next_segment().is_none());

        ticker.last_tick = Instant::now() - Duration::from_secs(30);
        assert!(ticker.tick_next_segment().unwrap().contains(&2));
        assert_eq!(ticker.tick_segment_idx, 2);

        ticker.tick_segment_idx = 15;
        ticker.last_tick = Instant::now() - Duration::from_secs(30);
        let sweep_id = ticker.sweep_id;
        ticker.tick_next_segment().unwrap();
        assert_eq!(sweep_id, 0);
        assert_eq!(ticker.tick_segment_idx, 0);
        assert_eq!(ticker.sweep_id, 1);
    }

    #[test]
    fn test_expired_cold_deadlines_respect_limit() {
        let now = StdInstant::now();
        let deadline = now - Duration::from_secs(1);
        let mut deadlines = HashMap::default();
        let mut heap = BinaryHeap::default();
        for region_id in 1..=3 {
            update_cold_deadline(&mut deadlines, &mut heap, region_id, deadline);
        }

        let first = take_expired_cold_deadlines(&mut deadlines, &mut heap, now, 2);
        assert_eq!(first.len(), 2);
        assert_eq!(deadlines.len(), 1);

        let second = take_expired_cold_deadlines(&mut deadlines, &mut heap, now, 2);
        assert_eq!(second.len(), 1);
        assert!(deadlines.is_empty());
    }
}

pub(crate) struct ApplyTask {
    pub(crate) msgs: Vec<ApplyMsg>,
    pub(crate) send_time: Instant,
    pub(crate) estimated_size: usize,
}

#[derive(Default)]
pub(crate) struct ApplyTaskState {
    pub(crate) pending_msgs: VecDeque<ApplyTask>,
    /// Indicates whether the corresponding `ApplyFuture` to this region is
    /// currently running.
    ///
    /// **Lifecycle & Responsibility:**
    /// - The `PeerWorker` must **only** set this to `true` and spawn a new
    ///   `ApplyFuture` when its current value is `false`.
    /// - The `ApplyFuture` itself **must** reset this flag to `false` upon
    ///   completion.
    pub(crate) is_running: bool,
}

thread_local! {
    pub(crate) static APPLY_CTX_STATE: RefCell<MaybeUninit<ApplyContext>> = const { RefCell::new(MaybeUninit::uninit()) };
}

#[pin_project]
pub(crate) struct ApplyFuture {
    pub(crate) applier: Arc<Mutex<Applier>>,
    apply_task_state: Arc<Mutex<ApplyTaskState>>,
}

impl std::future::Future for ApplyFuture {
    type Output = ();
    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.project();

        APPLY_CTX_STATE.with_borrow_mut(|c| {
            // SAFETY: this call is safe because we have already init the ApplyContext when
            // build the apply pool.
            let apply_ctx = unsafe { c.assume_init_mut() };

            let start = Instant::now_coarse();
            let mut count = 0;
            let mut res = Poll::Ready(());
            loop {
                let mut batch = {
                    let mut pending_state = this.apply_task_state.lock().unwrap();
                    assert_eq!(pending_state.is_running, true);
                    match pending_state.pending_msgs.pop_front() {
                        Some(t) => {
                            // explicitly reschedule if this task runs for too long and there are
                            // still pending tasks.
                            if count > 0
                                && start.saturating_elapsed() > APPLY_FUTURE_RESCHEDURE_DURATION
                            {
                                // TODO: shall we support both tokio and yatp automically?
                                // let mut reschedule_fut = tokio::task::yield_now();
                                let reschedule_fut = yatp::task::future::reschedule();
                                if std::pin::pin!(reschedule_fut).poll(cx).is_pending() {
                                    pending_state.pending_msgs.push_front(t);
                                    drop(pending_state);
                                    res = Poll::Pending;
                                    break;
                                }
                            }
                            t
                        }
                        None => {
                            pending_state.is_running = false;
                            break;
                        }
                    }
                };
                count += 1;

                let mut applier = this.applier.lock().unwrap();

                MEMTRACE_APPLY_INFLIGHT.trace(TraceEvent::Sub(batch.estimated_size));
                let timer = Instant::now();
                apply_ctx.apply_wait.observe(duration_to_sec(
                    timer.saturating_duration_since(batch.send_time),
                ));
                tikv_util::set_current_region(applier.region_id());
                for msg in batch.msgs.drain(..) {
                    applier.handle_msg(apply_ctx, msg);
                }

                applier.update_memory_trace(&mut Default::default());
                apply_ctx.maybe_flush_metrics();
            }
            let total_duration = start.saturating_elapsed_secs();
            apply_ctx.fut_handle_batch_count.observe(count as f64);
            apply_ctx.future_exec_dur.observe(total_duration);
            res
        })
    }
}
