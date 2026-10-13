// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::RefCell,
    cmp::{Reverse, min},
    collections::{BinaryHeap, HashMap, HashSet, VecDeque, hash_map::Entry},
    fmt::Debug,
    mem::{self, MaybeUninit},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
    time::{Duration, Instant as StdInstant},
};

use crossbeam::channel::RecvTimeoutError;
use fail::fail_point;
use kvproto::{errorpb, raft_cmdpb::RaftCmdResponse};
use memory::MEMTRACE_APPLY_INFLIGHT;
use pin_project::pin_project;
use prometheus::Histogram;
use raft_proto::eraftpb::MessageType;
use raftstore::store::{
    local_metrics::{RaftMetrics, StoreWriteMetrics, TimeTracker},
    metrics::{
        STORE_WRITE_MIN_WRITE_PAUSE_DURATION_HISTOGRAM, STORE_WRITE_RAFTDB_DURATION_HISTOGRAM,
        STORE_WRITE_SEND_DURATION_HISTOGRAM, STORE_WRITE_TRIGGER_SIZE_HISTOGRAM,
    },
    util,
};
use rfengine::WriteBatch;
use tikv_alloc::TraceEvent;
use tikv_util::{
    debug, error, info,
    mpsc::{Receiver, Sender},
    sys::{SysQuota, thread::StdThreadBuildWrapper},
    time::{Instant, InstantExt, duration_to_sec},
    warn,
    yatp_pool::FuturePool,
};

use super::*;
use crate::{
    RaftRouter,
    store::metrics::{
        COLD_LEADER_PROBE_PENDING_COUNT, IDLE_PEER_COUNT, IO_BATCH_KEYSPACE_COUNT,
        IO_BATCH_UNIT_COUNT, IO_FAIR_ACTIVE_KEYSPACES, IO_FAIR_BARRIERS, IO_FAIR_CHARGED_BYTES,
        IO_FAIR_PENDING_UNITS, IO_UNIT_ESTIMATED_SIZE, IO_UNIT_STAGE_DURATION,
        STORE_PROC_MSGS_DURATION_HISTOGRAM, STORE_RAFT_APPLY_AHEAD_PERSIST_HISTOGRAM,
        STORE_RECV_MSGS_COUNT_HISTOGRAM, STORE_RECV_MSGS_DURATION_HISTOGRAM,
        STORE_RECV_MSGS_SIZE_HISTOGRAM, STORE_SEND_AUX_TASK_DURATION_HISTOGRAM,
        STORE_STORE_MSG_DURATION_HISTOGRAM,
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
    receiver: Receiver<(u64, Box<PeerMsg>)>,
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
        receiver: Receiver<(u64, Box<PeerMsg>)>,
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
        if let PeerMsg::RaftCommand(cmd) = msg.as_ref() {
            for tracker in cmd.callback.write_trackers() {
                if let Some(attempt) = &tracker.write_path {
                    attempt.mark(tracker::write_path::WriteEvent::Dequeued, StdInstant::now());
                }
            }
        }
        if let PeerMsg::WakeUp(idle_peer) = *msg {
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
        match *msg {
            PeerMsg::RaftMessage(msg) => {
                self.router.send_store(StoreMsg::RaftMessage(msg));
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
            PeerMsg::CasualMessage(_) => {}
            PeerMsg::SignificantMsg(_) => {}
            PeerMsg::GenerateEngineChangeSet(_, cb) => {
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
            PeerMsg::StoreMsgForWakeUp(_) => unreachable!("included in wakeup"),
        }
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
    let persist_barrier = mem::take(&mut ctx.persist_barrier);
    ctx.global.engines.raft.apply(&raft_wb);
    let raft_wb_entry_trackers = mem::take(&mut ctx.raft_wb_entry_trackers);
    let readies = mem::take(&mut ctx.persist_readies);
    for tracker in raft_wb_entry_trackers.iter().flatten() {
        if let Some(attempt) = &tracker.write_path {
            attempt.mark(
                tracker::write_path::WriteEvent::IoEnqueued,
                StdInstant::now(),
            );
        }
    }
    let mut units = build_persist_units(
        raft_wb,
        readies,
        remove_dependents,
        raft_wb_entry_trackers,
        ctx.global.engines.kv.write_pressure.wal.start(),
        Instant::now(),
        ctx.cfg.io_worker_keyspace_fairness,
        persist_barrier,
    );
    let feedback = &ctx.global.engines.kv.write_pressure.raft_io;
    let bytes = units.iter().map(|unit| unit.raft_wb.estimated_size()).sum();
    let ticket = feedback.start(units.len(), bytes);
    for unit in &mut units {
        unit.io_ticket = Some(ticket.clone());
    }
    drop(ticket);
    if !ctx.cfg.io_worker_metrics_keyspaces.is_empty() {
        let channel_send_time = Instant::now();
        for unit in &mut units {
            unit.channel_send_time = Some(channel_send_time);
        }
    }
    io_sender
        .send(Some(IoWorkerTask::PersistUnits(units)))
        .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn build_persist_units(
    raft_wb: WriteBatch,
    readies: Vec<PersistReady>,
    remove_dependents: Vec<(u64, u64)>,
    raft_wb_entry_trackers: Vec<Vec<TimeTracker>>,
    pressure_ticket: kvengine::write_pressure::WorkTicket,
    send_time: Instant,
    fairness_enabled: bool,
    persist_barrier: bool,
) -> Vec<PersistUnit> {
    let requires_barrier = !fairness_enabled
        || persist_barrier
        || !remove_dependents.is_empty()
        || readies.len() != raft_wb_entry_trackers.len();
    if requires_barrier {
        return vec![PersistUnit {
            keyspace_id: None,
            pressure_ticket,
            readies,
            raft_wb,
            remove_dependents,
            raft_wb_entry_trackers,
            send_time,
            io_ticket: None,
            control_receive_time: None,
            channel_send_time: None,
            receive_time: None,
            selected_time: None,
        }];
    }

    let mut ready_keyspaces = HashMap::new();
    let mut keyspace_conflict = false;
    for ready in &readies {
        if let Some(old) = ready_keyspaces.insert(ready.peer_id, ready.keyspace_id)
            && old != ready.keyspace_id
        {
            keyspace_conflict = true;
            break;
        }
    }

    let peer_batches = raft_wb.split_by_peer();
    let has_unknown_keyspace = peer_batches.iter().any(|(peer_id, keyspace_id, _)| {
        let ready_keyspace = ready_keyspaces.get(peer_id).copied();
        match (*keyspace_id, ready_keyspace) {
            (Some(batch), Some(ready)) => batch != ready,
            (None, None) => true,
            _ => false,
        }
    });
    if keyspace_conflict || has_unknown_keyspace {
        let mut raft_wb = WriteBatch::new();
        for (_, _, peer_batch) in peer_batches {
            raft_wb.merge_write_batch(peer_batch);
        }
        return vec![PersistUnit {
            keyspace_id: None,
            pressure_ticket,
            readies,
            raft_wb,
            remove_dependents,
            raft_wb_entry_trackers,
            send_time,
            io_ticket: None,
            control_receive_time: None,
            channel_send_time: None,
            receive_time: None,
            selected_time: None,
        }];
    }

    let mut peer_batches: HashMap<_, _> = peer_batches
        .into_iter()
        .map(|(peer_id, keyspace_id, batch)| (peer_id, (keyspace_id, batch)))
        .collect();
    let mut unit_positions: HashMap<u64, usize> = HashMap::new();
    let mut units: Vec<PersistUnit> = Vec::new();
    for (ready, trackers) in readies.into_iter().zip(raft_wb_entry_trackers) {
        if let Some(&position) = unit_positions.get(&ready.peer_id) {
            units[position].readies.push(ready);
            units[position].raft_wb_entry_trackers.push(trackers);
            continue;
        }

        let peer_id = ready.peer_id;
        let keyspace_id = ready.keyspace_id;
        let raft_wb = peer_batches
            .remove(&peer_id)
            .map(|(_, batch)| batch)
            .unwrap_or_default();
        unit_positions.insert(peer_id, units.len());
        units.push(PersistUnit {
            keyspace_id: Some(keyspace_id),
            pressure_ticket: pressure_ticket.clone(),
            readies: vec![ready],
            raft_wb,
            remove_dependents: vec![],
            raft_wb_entry_trackers: vec![trackers],
            send_time,
            io_ticket: None,
            control_receive_time: None,
            channel_send_time: None,
            receive_time: None,
            selected_time: None,
        });
    }

    let mut remaining: Vec<_> = peer_batches.into_iter().collect();
    remaining.sort_unstable_by_key(|(peer_id, _)| *peer_id);
    for (_, (keyspace_id, raft_wb)) in remaining {
        units.push(PersistUnit {
            keyspace_id,
            pressure_ticket: pressure_ticket.clone(),
            readies: vec![],
            raft_wb,
            remove_dependents: vec![],
            raft_wb_entry_trackers: vec![],
            send_time,
            io_ticket: None,
            control_receive_time: None,
            channel_send_time: None,
            receive_time: None,
            selected_time: None,
        });
    }
    units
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
) {
    let mut trackers = mem::take(raft_wb_entry_trackers);
    if !raft_wb.is_empty() {
        // It is possible the idle peers did raft log gc, we should persist it.
        observe_before_write(&mut trackers, metrics, StdInstant::now());
        let wb = mem::take(raft_wb);
        engine.write(wb).unwrap();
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

const IO_FAIR_LEDGER_TTL: Duration = Duration::from_secs(300);
const IO_FAIR_LEDGER_CLEANUP_INTERVAL: u64 = 1024;

struct ScheduledPersist<T> {
    sequence: u64,
    cost: u64,
    value: T,
}

struct KeyspacePersistQueue<T> {
    virtual_time: u64,
    tasks: VecDeque<ScheduledPersist<T>>,
    last_active: StdInstant,
}

struct VirtualTimeFairQueue<T> {
    keyspaces: HashMap<u32, KeyspacePersistQueue<T>>,
    barriers: VecDeque<ScheduledPersist<T>>,
    next_sequence: u64,
    max_virtual_time: u64,
    min_cost: u64,
    max_rejoin_lag: u64,
    len: usize,
    pushes_since_cleanup: u64,
}

impl<T> VirtualTimeFairQueue<T> {
    fn new(min_cost: usize, max_rejoin_lag: usize) -> Self {
        Self {
            keyspaces: HashMap::new(),
            barriers: VecDeque::new(),
            next_sequence: 0,
            max_virtual_time: 0,
            min_cost: min_cost as u64,
            max_rejoin_lag: max_rejoin_lag as u64,
            len: 0,
            pushes_since_cleanup: 0,
        }
    }

    fn push(&mut self, keyspace_id: Option<u32>, cost: usize, value: T) {
        let task = ScheduledPersist {
            sequence: self.next_sequence,
            cost: cost as u64,
            value,
        };
        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.len += 1;
        self.pushes_since_cleanup += 1;

        if let Some(keyspace_id) = keyspace_id {
            let now = StdInstant::now();
            let rejoin_virtual_time = self.max_virtual_time.saturating_sub(self.max_rejoin_lag);
            let queue = self
                .keyspaces
                .entry(keyspace_id)
                .or_insert_with(|| KeyspacePersistQueue {
                    virtual_time: rejoin_virtual_time,
                    tasks: VecDeque::new(),
                    last_active: now,
                });
            if queue.tasks.is_empty() {
                queue.virtual_time = queue.virtual_time.max(rejoin_virtual_time);
            }
            queue.last_active = now;
            queue.tasks.push_back(task);
        } else {
            self.barriers.push_back(task);
        }

        if self.pushes_since_cleanup >= IO_FAIR_LEDGER_CLEANUP_INTERVAL {
            self.pushes_since_cleanup = 0;
            self.keyspaces.retain(|_, queue| {
                !queue.tasks.is_empty() || queue.last_active.elapsed() <= IO_FAIR_LEDGER_TTL
            });
        }
    }

    fn pop(&mut self) -> Option<(T, bool, u64)> {
        let barrier_sequence = self
            .barriers
            .front()
            .map(|task| task.sequence)
            .unwrap_or(u64::MAX);
        let selected_keyspace = self
            .keyspaces
            .iter()
            .filter_map(|(&keyspace_id, queue)| {
                let task = queue.tasks.front()?;
                (task.sequence < barrier_sequence).then_some((
                    queue.virtual_time,
                    task.sequence,
                    keyspace_id,
                ))
            })
            .min();

        if let Some((_, _, keyspace_id)) = selected_keyspace {
            let queue = self.keyspaces.get_mut(&keyspace_id).unwrap();
            let task = queue.tasks.pop_front().unwrap();
            let charged_cost = task.cost.max(self.min_cost);
            // Charge the full selected cost before choosing another unit. An
            // oversized write therefore retains its complete virtual-time debt.
            queue.virtual_time = queue.virtual_time.saturating_add(charged_cost);
            queue.last_active = StdInstant::now();
            self.max_virtual_time = self.max_virtual_time.max(queue.virtual_time);
            self.len -= 1;
            return Some((task.value, false, charged_cost));
        }

        let task = self.barriers.pop_front()?;
        self.len -= 1;
        Some((task.value, true, task.cost.max(self.min_cost)))
    }

    fn active_keyspaces(&self) -> usize {
        self.keyspaces
            .values()
            .filter(|queue| !queue.tasks.is_empty())
            .count()
    }
}

enum PersistQueue {
    Fifo(VecDeque<PersistUnit>),
    Fair(VirtualTimeFairQueue<PersistUnit>),
}

#[derive(Clone, Copy)]
enum IoUnitStage {
    Prepare,
    Channel,
    Pending,
    Batch,
    Persist,
}

impl IoUnitStage {
    fn label(self) -> &'static str {
        match self {
            Self::Prepare => "prepare",
            Self::Channel => "channel",
            Self::Pending => "pending",
            Self::Batch => "batch",
            Self::Persist => "persist",
        }
    }
}

struct IoUnitMetrics {
    stages: [Histogram; 5],
    size: Histogram,
}

/// Only configured keyspaces get per-unit histograms; the default path does
/// not register labels or take a metrics lock for every persistence unit.
struct IoDiagnostics {
    units: HashMap<u32, IoUnitMetrics>,
}

impl IoDiagnostics {
    fn new(keyspaces: &[u32]) -> Self {
        let units = keyspaces
            .iter()
            .map(|&id| {
                let label = id.to_string();
                let stages = [
                    IoUnitStage::Prepare,
                    IoUnitStage::Channel,
                    IoUnitStage::Pending,
                    IoUnitStage::Batch,
                    IoUnitStage::Persist,
                ]
                .map(|stage| IO_UNIT_STAGE_DURATION.with_label_values(&[&label, stage.label()]));
                let size = IO_UNIT_ESTIMATED_SIZE.with_label_values(&[&label]);
                (id, IoUnitMetrics { stages, size })
            })
            .collect();
        Self { units }
    }

    fn observe(&self, keyspace_id: Option<u32>, stage: IoUnitStage, duration: Duration) {
        if let Some(metrics) = keyspace_id.and_then(|id| self.units.get(&id)) {
            metrics.stages[stage as usize].observe(duration.as_secs_f64());
        }
    }

    fn observe_size(&self, keyspace_id: Option<u32>, size: usize) {
        if let Some(metrics) = keyspace_id.and_then(|id| self.units.get(&id)) {
            metrics.size.observe(size as f64);
        }
    }

    fn enabled(&self) -> bool {
        !self.units.is_empty()
    }
}

impl PersistQueue {
    fn push(&mut self, unit: PersistUnit) {
        match self {
            Self::Fifo(queue) => queue.push_back(unit),
            Self::Fair(queue) => {
                let cost = unit.raft_wb.estimated_size();
                queue.push(unit.keyspace_id, cost, unit);
            }
        }
    }

    fn pop(&mut self) -> Option<(PersistUnit, bool, u64, bool)> {
        match self {
            Self::Fifo(queue) => queue.pop_front().map(|unit| (unit, false, 0, false)),
            Self::Fair(queue) => queue
                .pop()
                .map(|(unit, barrier, cost)| (unit, barrier, cost, true)),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Fifo(queue) => queue.len(),
            Self::Fair(queue) => queue.len,
        }
    }

    fn active_keyspaces(&self) -> usize {
        match self {
            Self::Fifo(_) => 0,
            Self::Fair(queue) => queue.active_keyspaces(),
        }
    }

    fn is_fair(&self) -> bool {
        matches!(self, Self::Fair(_))
    }
}

pub(crate) struct IoWorker {
    engine: rfengine::RfEngine,
    wal_pressure: kvengine::write_pressure::WorkTracker,
    io_feedback: kvengine::write_pressure::RaftIoFeedback,
    receiver: Receiver<Option<IoWorkerTask>>,
    router: RaftRouter,
    trans: Box<dyn Transport>,
    wb: WriteBatch,
    max_batch_size: usize,
    // min write duration is used to avoid too frequent write to raft db to avoid write
    // amplification.
    min_write_duration: Duration,
    pending: PersistQueue,
    pending_limit: usize,
    diagnostics: IoDiagnostics,

    metrics: StoreWriteMetrics,
}

impl IoWorker {
    pub(crate) fn new(
        engines: Engines,
        router: RaftRouter,
        trans: Box<dyn Transport>,
        max_batch_size: usize,
        min_write_duration: Duration,
        io_notify_capacity: usize,
        waterfall_metrics: bool,
        keyspace_fairness: bool,
        fairness_min_cost: usize,
        fairness_max_vt_lag: usize,
        metrics_keyspaces: &[u32],
    ) -> (Self, Sender<Option<IoWorkerTask>>) {
        let (sender, receiver) = if io_notify_capacity == 0 {
            // Represents that there is no limit for io notification channel.
            tikv_util::mpsc::unbounded()
        } else {
            tikv_util::mpsc::bounded(io_notify_capacity)
        };
        (
            Self {
                engine: engines.raft,
                wal_pressure: engines.kv.write_pressure.wal.clone(),
                io_feedback: engines.kv.write_pressure.raft_io.clone(),
                receiver,
                router,
                trans,
                wb: Default::default(),
                max_batch_size,
                min_write_duration,
                pending: if keyspace_fairness {
                    PersistQueue::Fair(VirtualTimeFairQueue::new(
                        fairness_min_cost,
                        fairness_max_vt_lag,
                    ))
                } else {
                    PersistQueue::Fifo(VecDeque::new())
                },
                pending_limit: if io_notify_capacity == 0 {
                    usize::MAX
                } else {
                    io_notify_capacity
                },
                diagnostics: IoDiagnostics::new(metrics_keyspaces),
                metrics: StoreWriteMetrics::new(waterfall_metrics),
            },
            sender,
        )
    }

    fn handle_io_task(&self, mut io_task: PersistUnit, tasks: &mut Vec<PersistUnit>) -> usize {
        let now = StdInstant::now();
        if let Some(received) = io_task
            .control_receive_time
            .filter(|_| io_task.io_ticket.is_some())
        {
            self.io_feedback
                .select(received, io_task.raft_wb.estimated_size());
        }
        if self.diagnostics.enabled() {
            let diagnostic_now = Instant::now();
            let receive_time = io_task
                .receive_time
                .expect("IO task must be received before selection");
            let channel_send_time = io_task
                .channel_send_time
                .expect("diagnostic IO task must have a channel send time");
            io_task.selected_time = Some(diagnostic_now);
            self.diagnostics.observe(
                io_task.keyspace_id,
                IoUnitStage::Prepare,
                channel_send_time.saturating_duration_since(io_task.send_time),
            );
            self.diagnostics.observe(
                io_task.keyspace_id,
                IoUnitStage::Channel,
                receive_time.saturating_duration_since(channel_send_time),
            );
            self.diagnostics.observe(
                io_task.keyspace_id,
                IoUnitStage::Pending,
                diagnostic_now.saturating_duration_since(receive_time),
            );
        }
        for tracker in io_task.raft_wb_entry_trackers.iter().flatten() {
            if let Some(attempt) = &tracker.write_path {
                attempt.mark(tracker::write_path::WriteEvent::IoDequeued, now);
            }
        }
        self.metrics
            .task_wait
            .observe(duration_to_sec(io_task.send_time.saturating_elapsed()));

        let size = io_task.raft_wb.estimated_size();
        if self.diagnostics.enabled() {
            self.diagnostics.observe_size(io_task.keyspace_id, size);
        }
        tasks.push(io_task);
        size
    }

    pub(crate) fn run(&mut self) {
        if self.pending.is_fair() {
            self.run_fair();
        } else {
            self.run_fifo();
        }
        IO_FAIR_PENDING_UNITS.set(0);
        IO_FAIR_ACTIVE_KEYSPACES.set(0);
    }

    fn run_fifo(&mut self) {
        while let Ok(Some(task)) = self.receiver.recv() {
            let IoWorkerTask::PersistUnits(units) = task else {
                if let IoWorkerTask::UpdateConfig {
                    max_batch_size,
                    min_write_duration,
                } = task
                {
                    self.update_config(max_batch_size, min_write_duration);
                }
                continue;
            };

            let mut tasks = Vec::new();
            let mut total_estimated_size = 0;
            self.append_fifo_units(units, Instant::now(), &mut tasks, &mut total_estimated_size);
            let available = self.receiver.len();
            for _ in 0..available {
                if total_estimated_size >= self.max_batch_size {
                    break;
                }
                match self.receiver.recv() {
                    Ok(Some(IoWorkerTask::PersistUnits(units))) => {
                        self.append_fifo_units(
                            units,
                            Instant::now(),
                            &mut tasks,
                            &mut total_estimated_size,
                        );
                    }
                    Ok(Some(IoWorkerTask::UpdateConfig {
                        max_batch_size,
                        min_write_duration,
                    })) => self.update_config(max_batch_size, min_write_duration),
                    Ok(None) | Err(_) => {
                        if !tasks.is_empty() {
                            self.handle_tasks(tasks);
                        }
                        return;
                    }
                }
            }
            if !tasks.is_empty() {
                self.handle_tasks(tasks);
            }
        }
    }

    fn append_fifo_units(
        &mut self,
        mut units: Vec<PersistUnit>,
        receive_time: Instant,
        tasks: &mut Vec<PersistUnit>,
        total_estimated_size: &mut usize,
    ) {
        let control_now = StdInstant::now();
        for unit in &mut units {
            if let Some(ticket) = &unit.io_ticket {
                ticket.receive(control_now);
            }
            unit.control_receive_time = Some(control_now);
        }
        for mut unit in units {
            if *total_estimated_size >= self.max_batch_size && !tasks.is_empty() {
                self.handle_tasks(mem::take(tasks));
                *total_estimated_size = 0;
            }
            if self.diagnostics.enabled() {
                unit.receive_time = Some(receive_time);
            }
            *total_estimated_size += self.handle_io_task(unit, tasks);
        }
    }

    fn run_fair(&mut self) {
        let mut stopping = false;
        loop {
            if self.pending.len() == 0 && !stopping {
                match self.receiver.recv() {
                    Ok(Some(task)) => self.enqueue(task),
                    Ok(None) | Err(_) => stopping = true,
                }
            }

            let available = self
                .receiver
                .len()
                .min(self.pending_limit.saturating_sub(self.pending.len()));
            for _ in 0..available {
                match self.receiver.recv() {
                    Ok(Some(task)) => self.enqueue(task),
                    Ok(None) | Err(_) => {
                        stopping = true;
                        break;
                    }
                }
            }

            if self.pending.len() == 0 {
                if stopping {
                    break;
                }
                continue;
            }

            let mut tasks = Vec::new();
            let mut total_estimated_size = 0;
            while total_estimated_size < self.max_batch_size || tasks.is_empty() {
                let Some((unit, barrier, charged_cost, fair)) = self.pending.pop() else {
                    break;
                };
                if fair {
                    IO_FAIR_CHARGED_BYTES.inc_by(charged_cost);
                    if barrier {
                        IO_FAIR_BARRIERS.inc();
                    }
                }
                total_estimated_size += self.handle_io_task(unit, &mut tasks);
                if barrier {
                    break;
                }
            }
            self.refresh_fair_queue_metrics();
            self.handle_tasks(tasks);
        }
    }

    fn enqueue(&mut self, task: IoWorkerTask) {
        match task {
            IoWorkerTask::PersistUnits(units) => {
                let receive_time = self.diagnostics.enabled().then(Instant::now);
                let control_now = StdInstant::now();
                for mut unit in units {
                    if let Some(ticket) = &unit.io_ticket {
                        ticket.receive(control_now);
                    }
                    unit.control_receive_time = Some(control_now);
                    unit.receive_time = receive_time;
                    self.pending.push(unit);
                }
                self.refresh_fair_queue_metrics();
            }
            IoWorkerTask::UpdateConfig {
                max_batch_size,
                min_write_duration,
            } => self.update_config(max_batch_size, min_write_duration),
        }
    }

    fn refresh_fair_queue_metrics(&self) {
        if self.pending.is_fair() {
            IO_FAIR_PENDING_UNITS.set(self.pending.len() as i64);
            IO_FAIR_ACTIVE_KEYSPACES.set(self.pending.active_keyspaces() as i64);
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

    fn handle_tasks(&mut self, mut tasks: Vec<PersistUnit>) {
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
        let batch_start = self.diagnostics.enabled().then(Instant::now);
        let mut after_write = timer;
        let persisted = !self.wb.is_empty();
        if persisted {
            if self.diagnostics.enabled() {
                IO_BATCH_UNIT_COUNT.observe(tasks.len() as f64);
                let keyspaces: HashSet<_> =
                    tasks.iter().filter_map(|unit| unit.keyspace_id).collect();
                IO_BATCH_KEYSPACE_COUNT.observe(keyspaces.len() as f64);
            }
            let wb = mem::take(&mut self.wb);
            fail_point!(
                "rfstore_before_save_on_store_1",
                self.engine.get_engine_id() == 1,
                |_| {}
            );
            self.io_feedback.begin_persist();
            let write_size = self.engine.persist(wb).unwrap();
            after_write = StdInstant::now();
            let write_raft_db_dur = after_write.saturating_duration_since(timer);
            self.io_feedback
                .finish_persist(write_raft_db_dur, write_size);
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
            if self.diagnostics.enabled() {
                let selected_time = task
                    .selected_time
                    .expect("IO task must be selected before persistence");
                self.diagnostics.observe(
                    task.keyspace_id,
                    IoUnitStage::Batch,
                    batch_start
                        .expect("diagnostic batch start must be recorded")
                        .saturating_duration_since(selected_time),
                );
                if persisted {
                    self.diagnostics.observe(
                        task.keyspace_id,
                        IoUnitStage::Persist,
                        after_write.saturating_duration_since(timer),
                    );
                }
            }
            for tracker in task.raft_wb_entry_trackers.iter().flatten() {
                if let Some(attempt) = &tracker.write_path {
                    if !persisted {
                        continue;
                    }
                    attempt.mark(tracker::write_path::WriteEvent::PersistStarted, timer);
                    attempt.mark(tracker::write_path::WriteEvent::Persisted, after_write);
                }
            }
            drop(task.pressure_ticket);
            drop(task.io_ticket);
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
            self.wal_pressure.record_batching_pause(duration);
            self.io_feedback.record_batching_pause(duration);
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

    fn peer_is_cold(idle_peer: &PeerInbox) -> bool {
        idle_peer.peer.peer_fsm.lock().unwrap().peer.is_cold()
    }

    fn run(&mut self) {
        let mut update_regions = HashSet::new();
        let mut cold_regions = Vec::new();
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
                        if Self::peer_is_cold(idle_peer) {
                            cold_regions.push(*region_id);
                        }
                    }
                }
            }
            for region_id in update_regions.drain() {
                if let Some(idle_peer) = self.idle_peers.get_mut(&region_id) {
                    idle_peer.process(&mut self.ctx, &self.apply_pool, None);
                    if Self::peer_is_cold(idle_peer) {
                        cold_regions.push(region_id);
                    }
                }
            }
            for region_id in cold_regions.drain(..) {
                let idle_peer = self.idle_peers.remove(&region_id).unwrap();
                self.ticker.remove(region_id);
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

        flush_idle_raft_write_batch(&engine, &mut raft_wb, &mut trackers, &mut metrics);

        assert!(raft_wb.is_empty());
        assert!(trackers.is_empty());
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

        flush_idle_raft_write_batch(&engine, &mut raft_wb, &mut trackers, &mut metrics);

        assert!(raft_wb.is_empty());
        assert!(trackers.is_empty());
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

    #[test]
    fn test_virtual_time_queue_charges_size_before_next_selection() {
        let mut queue = VirtualTimeFairQueue::new(1, 100);
        queue.push(Some(1), 100, "large");
        queue.push(Some(1), 1, "offender-next");
        queue.push(Some(2), 1, "victim-1");
        queue.push(Some(2), 1, "victim-2");

        assert_eq!(queue.pop().unwrap().0, "large");
        assert_eq!(queue.pop().unwrap().0, "victim-1");
        assert_eq!(queue.pop().unwrap().0, "victim-2");
        assert_eq!(queue.pop().unwrap().0, "offender-next");
    }

    #[test]
    fn test_virtual_time_queue_preserves_barrier_order() {
        let mut queue = VirtualTimeFairQueue::new(1, 100);
        queue.push(Some(1), 10, "before");
        queue.push(None, 0, "barrier");
        queue.push(Some(2), 1, "after");

        assert_eq!(queue.pop().unwrap(), ("before", false, 10));
        assert_eq!(queue.pop().unwrap(), ("barrier", true, 1));
        assert_eq!(queue.pop().unwrap(), ("after", false, 1));
    }

    #[test]
    fn test_virtual_time_queue_bounds_idle_credit_and_keeps_oversize_debt() {
        let mut queue = VirtualTimeFairQueue::new(1, 10);
        queue.push(Some(1), 100, "large");
        assert_eq!(queue.pop().unwrap().0, "large");

        queue.push(Some(1), 1, "same-keyspace");
        queue.push(Some(2), 1, "new-keyspace");
        assert_eq!(queue.keyspaces[&1].virtual_time, 100);
        assert_eq!(queue.keyspaces[&2].virtual_time, 90);
        assert_eq!(queue.pop().unwrap().0, "new-keyspace");
    }

    #[test]
    fn test_build_persist_units_splits_by_ready_keyspace() {
        let mut raft_wb = WriteBatch::new();
        for (peer_id, region_id, keyspace_id) in [(20, 2, 2), (10, 1, 1)] {
            raft_wb.append_raft_log(
                peer_id,
                region_id,
                keyspace_id,
                &raft_proto::eraftpb::Entry {
                    index: 1,
                    term: 1,
                    ..Default::default()
                },
            );
        }
        let readies = vec![
            PersistReady {
                region_id: 2,
                peer_id: 20,
                keyspace_id: 2,
                ready_number: 1,
                _commit_idx: 1,
                raft_messages: vec![],
            },
            PersistReady {
                region_id: 1,
                peer_id: 10,
                keyspace_id: 1,
                ready_number: 1,
                _commit_idx: 1,
                raft_messages: vec![],
            },
        ];
        let pressure = kvengine::write_pressure::WorkTracker::default();

        let units = build_persist_units(
            raft_wb,
            readies,
            vec![],
            vec![vec![], vec![]],
            pressure.start(),
            Instant::now(),
            true,
            false,
        );

        assert_eq!(units.len(), 2);
        assert_eq!(units[0].keyspace_id, Some(2));
        assert_eq!(units[0].raft_wb.len(), 1);
        assert_eq!(units[1].keyspace_id, Some(1));
        assert_eq!(units[1].raft_wb.len(), 1);
    }

    #[test]
    fn test_build_persist_units_keeps_cross_peer_barrier_atomic() {
        let mut raft_wb = WriteBatch::new();
        raft_wb.append_raft_log(
            10,
            1,
            1,
            &raft_proto::eraftpb::Entry {
                index: 1,
                term: 1,
                ..Default::default()
            },
        );
        raft_wb.append_raft_log(
            20,
            2,
            2,
            &raft_proto::eraftpb::Entry {
                index: 1,
                term: 1,
                ..Default::default()
            },
        );
        let pressure = kvengine::write_pressure::WorkTracker::default();

        let units = build_persist_units(
            raft_wb,
            vec![],
            vec![(10, 20)],
            vec![],
            pressure.start(),
            Instant::now(),
            true,
            true,
        );

        assert_eq!(units.len(), 1);
        assert_eq!(units[0].keyspace_id, None);
        assert_eq!(units[0].raft_wb.len(), 2);
        assert_eq!(units[0].remove_dependents, vec![(10, 20)]);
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
                                let mut reschedule_fut = yatp::task::future::reschedule();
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
