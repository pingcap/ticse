// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::RefCell,
    cmp::{Reverse, min},
    collections::{BinaryHeap, HashMap, HashSet, VecDeque, hash_map::Entry},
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
use prometheus::{Histogram, IntCounter};
use raftstore::store::{
    local_metrics::{RaftMetrics, StoreWriteMetrics, TimeTracker},
    metrics::{
        LOAD_BASE_SPLIT_EVENT, STORE_WRITE_MIN_WRITE_PAUSE_DURATION_HISTOGRAM,
        STORE_WRITE_RAFTDB_DURATION_HISTOGRAM, STORE_WRITE_SEND_DURATION_HISTOGRAM,
        STORE_WRITE_TRIGGER_SIZE_HISTOGRAM,
    },
    util,
};
use rfengine::{RaftIoBatchObserver, WriteBatch};
use tikv_alloc::TraceEvent;
use tikv_util::{
    debug, error, info,
    mpsc::{Receiver, Sender},
    sys::{SysQuota, thread::StdThreadBuildWrapper},
    time::{Instant, InstantExt, duration_to_sec, monotonic_raw_now_millis},
    warn,
    yatp_pool::FuturePool,
};

mod fair_metrics;
mod persist;
#[cfg(test)]
mod persistence_fault_model;
#[cfg(test)]
mod persistence_wal_recovery;

pub(crate) use persist::{BarrierReason, PersistBatch};

use self::fair_metrics::PersistKind;
use super::{recovery_dependency::DependencyRelease, *};
use crate::{
    RaftRouter, RaftRouterReceiver,
    store::metrics::{
        COLD_LEADER_PROBE_PENDING_COUNT, IO_BATCH_NOTIFY_DURATION, IO_BATCH_RECEIVE_DURATION,
        IO_BATCH_SELECTION_DURATION, IO_CHANNEL_ENVELOPES, IO_CHANNEL_PENDING_TASKS,
        IO_DELIVERY_STAGE_DURATION, IO_DRAIN_STOP, IO_FAIR_ACTIVE_KEYSPACES, IO_FAIR_BARRIERS,
        IO_FAIR_CHARGED_BYTES, IO_FAIR_ENABLED, IO_FAIR_PENDING_UNITS, IO_MIN_WRITE_OVERSLEEP,
        IO_PENDING_LIMIT_HITS, IO_PENDING_UNITS_AT_SELECTION, IO_PERSIST_BATCH_DURATION,
        IO_PERSIST_BATCH_TARGET_BYTES, IO_PERSIST_UNIT_DURATION, IO_PERSIST_UNIT_EVENTS,
        IO_PERSIST_UNIT_HANDOFF, IO_PERSIST_UNIT_PENDING, IO_SEND_BLOCKED, IO_SEND_CALL_DURATION,
        IO_WORKER_IDLE, STORE_PROC_MSGS_DURATION_HISTOGRAM,
        STORE_RAFT_APPLY_AHEAD_PERSIST_HISTOGRAM, STORE_RECV_MSGS_COUNT_HISTOGRAM,
        STORE_RECV_MSGS_DURATION_HISTOGRAM, STORE_RECV_MSGS_SIZE_HISTOGRAM,
        STORE_SEND_AUX_TASK_DURATION_HISTOGRAM, STORE_STORE_MSG_DURATION_HISTOGRAM,
        STORE_SYNC_AUX_WORKER_DURATION_HISTOGRAM,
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
pub(crate) struct PeerInbox {
    pub(crate) peer: PeerStates,
    pub(crate) msgs: Vec<Box<PeerMsg>>,
}

impl PeerInbox {
    pub(crate) fn process(
        &mut self,
        ctx: &mut RaftContext,
        apply_pool: &FuturePool,
        statistics: &mut [InboxPeerStat],
    ) {
        if self.msgs.is_empty() {
            return;
        }
        let mut peer_fsm = self.peer.peer_fsm.lock().unwrap();
        if peer_fsm.stopped {
            return;
        }
        let msg_len = self.msgs.len();
        ctx.raft_metrics.peer_msg_len.observe(msg_len as f64);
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
        if was_cold || peer_fsm.peer.is_cold() {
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
                inbox.process(&mut self.ctx, &self.apply_pool, &mut inbox_peer_stats);
            });
            self.apply_peer_tick_schedule_updates();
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
        if self.active_aux_count == 0 {
            return;
        }
        if inboxes.len() <= 1 {
            // The aux worker is helpful only when the main raft worker is busy.
            // When there only one inbox, redirect the task to aux worker doesn't
            // have any benefit but increase the latency.
            return;
        }
        if self.ctx.persist.has_work() {
            if self.ctx.persist.has_non_ready_work() {
                return;
            }
            // Queue the main worker's Ready before an auxiliary worker can
            // submit the next Ready for the same peer.
            persist_states(&mut self.ctx, &self.io_sender);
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
        let mut start = None;
        for i in 0..self.sent_aux_task.len() {
            if self.sent_aux_task[i] {
                start.get_or_insert_with(Instant::now_coarse);
                let updates = self.aux_res_receivers[i].recv().unwrap();
                self.ctx.peer_tick_schedule_updates.extend(updates);
                self.sent_aux_task[i] = false;
            }
        }
        if let Some(start) = start {
            STORE_SYNC_AUX_WORKER_DURATION_HISTOGRAM.observe(start.saturating_elapsed_secs());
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
            PeerMsg::CasualMessage(CasualMessage::SplitRegion {
                source: SplitSource::Load { .. },
                ..
            }) => {
                LOAD_BASE_SPLIT_EVENT.split_failed.inc();
                warn!("load split target peer is missing"; "region_id" => region_id);
            }
            PeerMsg::CasualMessage(CasualMessage::HalfSplitKeyRange { .. }) => {
                LOAD_BASE_SPLIT_EVENT.fallback_dispatch_failed.inc();
                warn!("CPU range split target peer is missing"; "region_id" => region_id);
            }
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
        let ctx = RaftContext::new(ctx);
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
                inbox.process(&mut self.ctx, &self.apply_pool, &mut inbox_peer_stats);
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

/// IO queue units can only be built after the live batch has been sealed.
/// Fields stay private to the persistence worker so producers cannot forge
/// independently schedulable work from an unclassified raw write batch.
pub(crate) struct PersistUnits(Vec<PersistUnit>);

/// Observation-only delivery timestamps for one persistence unit.
///
/// `sent_at` is recorded immediately before the producer send call, so the
/// handoff stage covers the blocking send, channel residency and receive. It is
/// deliberately not the receiver's start time. A stage is published only when
/// every timestamp it needs exists, which keeps synthetic test units silent.
#[derive(Clone, Copy, Default)]
struct DeliveryTiming {
    /// Envelope construction to the finished unit split.
    ///
    /// Measured on the producer clock (`send_time`) to avoid mixing clock
    /// domains; the remaining stages use this thread's monotonic clock.
    prepare: Option<Duration>,
    /// Envelope first write to the unit split on the producer clock.
    queued_at: Option<Instant>,
    /// Immediately before the producer sends the containing envelope.
    sent_at: Option<StdInstant>,
    /// When the consumer took this envelope off the channel.
    ///
    /// Shared by all units of one envelope; the per-unit push time is
    /// `enqueued_at`.
    received_at: Option<StdInstant>,
    /// The unit has been pushed into the fair or FIFO queue.
    enqueued_at: Option<StdInstant>,
}

/// One scheduling unit; a missing owner marks an indivisible ordering barrier.
struct PersistUnit {
    barrier_reason: Option<BarrierReason>,
    keyspace_id: Option<u32>,
    peer_id: Option<u64>,
    // Populated by the final log-header check for independently scheduled peers.
    mvcc_entries: u64,
    readies: Vec<PersistReady>,
    raft_wb: WriteBatch,
    remove_dependents: Vec<DependencyRelease>,
    raft_wb_entry_trackers: Vec<Vec<TimeTracker>>,
    send_time: Instant,
    // Delivery timing is measured without changing the selection order.
    delivery: DeliveryTiming,
    // Fixed before queue insertion; overflow units keep `other` through completion.
    metric_keyspace: Option<u32>,
    /// Set only when an observed ordinary unit is selected for a batch.
    io_sample: Option<PersistUnitIoSample>,
}

fn persist_states(ctx: &mut RaftContext, io_sender: &Sender<Option<IoWorkerTask>>) {
    if !ctx.persist.has_work() {
        return;
    }
    let fairness_enabled = ctx.cfg.io_worker_keyspace_fairness;
    let batch = mem::replace(
        &mut ctx.persist,
        PersistBatch::with_delivery_timing(fairness_enabled),
    );
    ctx.global.engines.raft.apply(&batch);
    let mut units = build_persist_units(batch, fairness_enabled);
    if fairness_enabled {
        let sent_at = StdInstant::now();
        for unit in &mut units.0 {
            unit.delivery.sent_at = Some(sent_at);
        }
    }
    let send_started = StdInstant::now();
    io_sender
        .send(Some(IoWorkerTask::PersistUnits(units)))
        .unwrap();
    let send_call = send_started.saturating_elapsed();
    IO_SEND_CALL_DURATION.observe(send_call.as_secs_f64());
    if send_call >= Duration::from_millis(1) {
        IO_SEND_BLOCKED.inc();
    }
}

/// Consume all writes and notifications together. A producer cannot recover a
/// raw batch and independently claim that it was classified.
fn build_persist_units(batch: PersistBatch, fairness_enabled: bool) -> PersistUnits {
    let parts = batch.into_parts();
    let original = PersistUnit {
        barrier_reason: None,
        metric_keyspace: None,
        io_sample: None,
        keyspace_id: None,
        peer_id: None,
        mvcc_entries: 0,
        readies: parts.readies,
        raft_wb: parts.raft_wb,
        remove_dependents: parts.remove_dependents,
        raft_wb_entry_trackers: parts.raft_wb_entry_trackers,
        send_time: Instant::now(),
        delivery: DeliveryTiming::default(),
    };
    let send_time = original.send_time;
    let mut units = build_envelope_units(
        original,
        fairness_enabled,
        parts.barrier,
        &parts.maintenance_entries,
    );
    if fairness_enabled {
        // The split cost is identical for every unit of one envelope.
        let prepare = send_time.saturating_elapsed();
        for unit in &mut units {
            unit.delivery.prepare = Some(prepare);
            unit.delivery.queued_at = parts.first_write_at;
        }
    }
    PersistUnits(units)
}

/// Split an envelope only when all of these conditions hold:
/// - Fairness is enabled, with no explicit barrier or dependency removals.
/// - Every Ready has a matching tracker group, and all Readies for one peer
///   agree on its keyspace.
/// - Every appended log explicitly permits independent-peer persistence.
/// - Each write-only peer has a known keyspace. For peers with Readies, known
///   write-batch ownership must match; unknown ownership uses the Ready's ID.
///
/// Otherwise retain the complete envelope, including Ready/tracker order, as
/// a global barrier. A known default keyspace (0) is not unknown ownership.
/// This private structural check runs only after the live batch's mutation
/// policy has been sealed. Ownership alone never grants producer permission.
fn build_envelope_units(
    mut original: PersistUnit,
    fairness_enabled: bool,
    persist_barrier: Option<BarrierReason>,
    maintenance_entries: &[(u64, u64)],
) -> Vec<PersistUnit> {
    if !fairness_enabled {
        return vec![original];
    }
    let reason = if !original.remove_dependents.is_empty() {
        persist_barrier.max(Some(BarrierReason::DependencyRelease))
    } else if original.readies.len() != original.raft_wb_entry_trackers.len() {
        persist_barrier.max(Some(BarrierReason::ReadyMismatch))
    } else {
        persist_barrier
    };
    if let Some(reason) = reason {
        original.barrier_reason = Some(reason);
        return vec![original];
    }
    try_split_peer_persist_units(original, maintenance_entries)
        .unwrap_or_else(|original| vec![original])
}

/// Return the original envelope unless ownership and log permissions are known.
fn try_split_peer_persist_units(
    mut original: PersistUnit,
    maintenance_entries: &[(u64, u64)],
) -> Result<Vec<PersistUnit>, PersistUnit> {
    let mut unit_positions: HashMap<u64, usize> = HashMap::new();
    let mut units: Vec<PersistUnit> = Vec::new();
    // Borrow the Readies until validation succeeds, so a barrier fallback keeps
    // their original global order, including interleaved peers.
    for ready in &original.readies {
        match unit_positions.entry(ready.peer_id) {
            Entry::Occupied(position) => {
                if units[*position.get()].keyspace_id != Some(ready.keyspace_id) {
                    original.barrier_reason = Some(BarrierReason::UnknownOwnership);
                    return Err(original);
                }
            }
            Entry::Vacant(position) => {
                position.insert(units.len());
                units.push(PersistUnit {
                    barrier_reason: None,
                    metric_keyspace: None,
                    io_sample: None,
                    keyspace_id: Some(ready.keyspace_id),
                    peer_id: Some(ready.peer_id),
                    mvcc_entries: 0,
                    readies: Vec::with_capacity(1),
                    raft_wb: WriteBatch::new(),
                    remove_dependents: vec![],
                    raft_wb_entry_trackers: Vec::with_capacity(1),
                    send_time: original.send_time,
                    delivery: DeliveryTiming::default(),
                });
            }
        }
    }

    let peer_batches = mem::take(&mut original.raft_wb).split_by_peer();
    let barrier_reason = peer_batches
        .iter()
        .find_map(|(peer_id, keyspace_id, batch)| {
            let position = unit_positions.entry(*peer_id);
            let ready_keyspace = match &position {
                Entry::Occupied(position) => units[*position.get()].keyspace_id,
                Entry::Vacant(_) => None,
            };
            let ownership_matches = match (*keyspace_id, ready_keyspace) {
                (Some(batch), Some(ready)) => batch == ready,
                (Some(_), None) | (None, Some(_)) => true,
                (None, None) => false,
            };
            if !ownership_matches {
                return Some(BarrierReason::UnknownOwnership);
            }
            // Retain a final header check in addition to the live mutation policy.
            // Raw batches already carry a veto, including when they have no logs.
            // Raw context shape was checked before conversion to RaftLogOp.
            let mut mvcc_entries = 0;
            for log in batch.raft_logs() {
                if log.e_type != raft_proto::eraftpb::EntryType::EntryNormal as u8 {
                    return Some(BarrierReason::UnpermittedEntry);
                }
                let context = [log.context];
                if ProposalContext::is_independent_mvcc(&context) {
                    mvcc_entries += 1;
                } else if !(ProposalContext::is_independent_switch(&context)
                    || (ProposalContext::is_maintenance_candidate(&context)
                        && maintenance_entries.contains(&(*peer_id, log.index))))
                {
                    return Some(BarrierReason::UnpermittedEntry);
                }
            }
            // split_by_peer yields sorted peer IDs, so write-only units are
            // appended in that order after the Ready units.
            let position = *position.or_insert_with(|| {
                let position = units.len();
                units.push(PersistUnit {
                    barrier_reason: None,
                    keyspace_id: *keyspace_id,
                    peer_id: Some(*peer_id),
                    mvcc_entries: 0,
                    readies: vec![],
                    raft_wb: WriteBatch::new(),
                    remove_dependents: vec![],
                    raft_wb_entry_trackers: vec![],
                    send_time: original.send_time,
                    delivery: DeliveryTiming::default(),
                    metric_keyspace: None,
                    io_sample: None,
                });
                position
            });
            units[position].mvcc_entries = mvcc_entries;
            None
        });
    if let Some(reason) = barrier_reason {
        original.barrier_reason = Some(reason);
        for (_, _, peer_batch) in peer_batches {
            original.raft_wb.merge_write_batch(peer_batch);
        }
        return Err(original);
    }
    for (ready, trackers) in original
        .readies
        .into_iter()
        .zip(original.raft_wb_entry_trackers)
    {
        let unit = &mut units[unit_positions[&ready.peer_id]];
        unit.readies.push(ready);
        unit.raft_wb_entry_trackers.push(trackers);
    }
    for (peer_id, _, raft_wb) in peer_batches {
        units[unit_positions[&peer_id]].raft_wb = raft_wb;
    }
    Ok(units)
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

// Charge the per-unit overhead even when the encoded write batch is tiny or
// empty.
const IO_FAIR_MIN_UNIT_COST: usize = 4 * 1024;
// Bound an idle keyspace's catch-up credit in scheduling bytes, without
// forgiving debt.
const IO_FAIR_MAX_REJOIN_LAG: usize = 1024 * 1024;
const IO_FAIR_LEDGER_TTL: Duration = Duration::from_secs(300);
const IO_FAIR_LEDGER_CLEANUP_INTERVAL: u64 = 1024;
// Sample one batch in eight for keyspace stage timings, without retaining
// per-entry state or adding keyspace lookup to every selected unit.
const IO_STAGE_SAMPLE_INTERVAL: u64 = 8;

struct ScheduledPersist<T> {
    sequence: u64,
    peer_id: Option<u64>,
    cost: u64,
    value: T,
    blocked_since: Option<StdInstant>,
    barrier_wait: Option<Duration>,
}

struct KeyspacePersistQueue<T> {
    // Cumulative charged bytes, not an observed bytes-per-second rate.
    throughput: u64,
    tasks: VecDeque<ScheduledPersist<T>>,
    last_active: StdInstant,
}

struct PendingPeer {
    keyspace_id: u32,
    units: usize,
}

/// Observation-only snapshot of one fair selection.
///
/// Candidates and the winner come from the same `pop`, so their counts are
/// directly comparable. Virtual time is the cumulative charged bytes the queue
/// already maintains; it is not a measured rate.
struct SelectionSample {
    /// keyspace, charged head cost, virtual time before selection, fenced
    pub(super) candidates: Vec<(u32, u64, u64, bool)>,
    pub(super) winner: Option<u32>,
    pub(super) winner_throughput: u64,
    pub(super) max_throughput: u64,
}

struct ThroughputFairQueue<T> {
    keyspaces: HashMap<u32, KeyspacePersistQueue<T>>,
    pending_peers: HashMap<u64, PendingPeer>,
    barriers: VecDeque<ScheduledPersist<T>>,
    blocked_heads: Vec<u32>,
    next_sequence: u64,
    max_throughput: u64,
    min_cost: u64,
    max_rejoin_lag: u64,
    len: usize,
    pushes_since_cleanup: u64,
}

impl<T> ThroughputFairQueue<T> {
    fn new(min_cost: usize, max_rejoin_lag: usize) -> Self {
        Self {
            keyspaces: HashMap::new(),
            pending_peers: HashMap::new(),
            barriers: VecDeque::new(),
            blocked_heads: vec![],
            next_sequence: 0,
            max_throughput: 0,
            min_cost: min_cost as u64,
            max_rejoin_lag: max_rejoin_lag as u64,
            len: 0,
            pushes_since_cleanup: 0,
        }
    }

    // Returns whether this unit entered an ordinary keyspace queue.
    fn push(&mut self, owner: Option<(u64, u32)>, cost: usize, value: T) -> bool {
        let mut keyspace_id = None;
        if let Some((peer_id, new_keyspace_id)) = owner {
            let pending = self.pending_peers.entry(peer_id).or_insert(PendingPeer {
                keyspace_id: new_keyspace_id,
                units: 0,
            });
            // A live peer can change keyspace after split/merge/snapshot apply,
            // independently of the earlier preprocessing barrier. Fence its
            // first unit in the new keyspace behind all already queued work.
            // This also covers write-batch-only and Ready-only ownership.
            if pending.keyspace_id == new_keyspace_id {
                keyspace_id = Some(new_keyspace_id);
            }
            pending.keyspace_id = new_keyspace_id;
            pending.units += 1;
        }
        let task = ScheduledPersist {
            sequence: self.next_sequence,
            peer_id: owner.map(|(peer_id, _)| peer_id),
            cost: cost as u64,
            value,
            blocked_since: None,
            barrier_wait: None,
        };
        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.len += 1;
        self.pushes_since_cleanup += 1;

        if let Some(keyspace_id) = keyspace_id {
            let now = StdInstant::now();
            let rejoin_throughput = self.max_throughput.saturating_sub(self.max_rejoin_lag);
            let queue = self
                .keyspaces
                .entry(keyspace_id)
                .or_insert_with(|| KeyspacePersistQueue {
                    throughput: rejoin_throughput,
                    tasks: VecDeque::new(),
                    last_active: now,
                });
            if queue.tasks.is_empty() {
                queue.throughput = queue.throughput.max(rejoin_throughput);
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
        keyspace_id.is_some()
    }

    fn barrier_sequence(&self) -> u64 {
        self.barriers.front().map_or(u64::MAX, |task| task.sequence)
    }

    // An empty batch has no remaining-byte limit, so even an oversized unit
    // can make progress. Otherwise leave a non-fitting winner in the queue.
    #[cfg(test)]
    fn pop(&mut self, remaining_bytes: Option<u64>) -> Option<(T, bool, u64, Option<Duration>)> {
        self.pop_sampled(remaining_bytes, false).0
    }

    fn pop_sampled(
        &mut self,
        remaining_bytes: Option<u64>,
        sampled: bool,
    ) -> (
        Option<(T, bool, u64, Option<Duration>)>,
        Option<SelectionSample>,
    ) {
        let barrier_sequence = self.barrier_sequence();
        let mut best_blocked = None;
        let mut candidates = Vec::new();
        let selected_keyspace = self
            .keyspaces
            .iter()
            .filter_map(|(&keyspace_id, queue)| {
                let task = queue.tasks.front()?;
                let priority = (queue.throughput, task.sequence, keyspace_id);
                let blocked = task.sequence >= barrier_sequence;
                if sampled {
                    candidates.push((
                        keyspace_id,
                        task.cost.max(self.min_cost),
                        queue.throughput,
                        blocked,
                    ));
                }
                if !blocked {
                    Some((priority, task.cost))
                } else {
                    if best_blocked.is_none_or(|best| priority < best) {
                        best_blocked = Some(priority);
                    }
                    None
                }
            })
            .min();
        let selected_size = selected_keyspace
            .map(|(_, cost)| cost)
            .or_else(|| self.barriers.front().map(|task| task.cost));
        let Some(selected_size) = selected_size else {
            return (
                None,
                sampled.then(|| self.selection_sample(candidates, None)),
            );
        };
        if remaining_bytes.is_some_and(|remaining| selected_size > remaining) {
            return (
                None,
                sampled.then(|| self.selection_sample(candidates, None)),
            );
        }

        // Count only a queue head that would have won this selection with the
        // sequence check lifted. The diagnostic does not change the winner.
        if let Some(blocked) = best_blocked
            .filter(|&blocked| selected_keyspace.is_none_or(|(priority, _)| blocked < priority))
        {
            let head = self
                .keyspaces
                .get_mut(&blocked.2)
                .unwrap()
                .tasks
                .front_mut()
                .unwrap();
            if head.blocked_since.is_none() {
                head.blocked_since = Some(StdInstant::now());
                self.blocked_heads.push(blocked.2);
            }
        }

        if let Some(((_, _, keyspace_id), _)) = selected_keyspace {
            let queue = self.keyspaces.get_mut(&keyspace_id).unwrap();
            let task = queue.tasks.pop_front().unwrap();
            let charged_cost = task.cost.max(self.min_cost);
            // Charge the full selected cost before choosing another unit. An
            // oversized write therefore retains its complete throughput debt.
            queue.throughput = queue.throughput.saturating_add(charged_cost);
            queue.last_active = StdInstant::now();
            self.max_throughput = self.max_throughput.max(queue.throughput);
            self.len -= 1;
            self.finish_selection(task.peer_id);
            let sample = sampled.then(|| self.selection_sample(candidates, Some(keyspace_id)));
            return (
                Some((task.value, false, charged_cost, task.barrier_wait)),
                sample,
            );
        }

        let Some(task) = self.barriers.pop_front() else {
            return (
                None,
                sampled.then(|| self.selection_sample(candidates, None)),
            );
        };
        self.len -= 1;
        self.finish_selection(task.peer_id);
        (
            Some((task.value, true, task.cost.max(self.min_cost), None)),
            sampled.then(|| self.selection_sample(candidates, None)),
        )
    }

    fn selection_sample(
        &self,
        candidates: Vec<(u32, u64, u64, bool)>,
        winner: Option<u32>,
    ) -> SelectionSample {
        let winner_throughput = winner
            .and_then(|keyspace_id| self.keyspaces.get(&keyspace_id))
            .map_or(0, |queue| queue.throughput);
        SelectionSample {
            candidates,
            winner,
            winner_throughput,
            max_throughput: self.max_throughput,
        }
    }

    /// Why a pop with this budget returned nothing. Read-only; the queue state
    /// is not modified, so callers can report the reason after a failed pop.
    ///
    /// A failed pop with units queued is always a byte-budget mismatch: a
    /// fenced head is preceded by a barrier, and `pop` selects that barrier
    /// instead.
    fn selection_blocker(&self, _remaining_bytes: Option<u64>) -> &'static str {
        if self.len == 0 {
            "queue_empty"
        } else {
            "head_exceeds_remaining"
        }
    }

    /// Release waits only after the barrier's physical batch completes.
    fn finish_barrier(&mut self, now: StdInstant) {
        let next_barrier = self.barrier_sequence();
        let keyspaces = &mut self.keyspaces;
        self.blocked_heads.retain(|keyspace_id| {
            let head = keyspaces
                .get_mut(keyspace_id)
                .unwrap()
                .tasks
                .front_mut()
                .unwrap();
            if head.sequence >= next_barrier {
                return true;
            }
            let started = head.blocked_since.take().unwrap();
            head.barrier_wait = Some(now.saturating_duration_since(started));
            false
        });
    }

    fn finish_selection(&mut self, peer_id: Option<u64>) {
        if let Some(peer_id) = peer_id {
            let pending = self.pending_peers.get_mut(&peer_id).unwrap();
            pending.units -= 1;
            if pending.units == 0 {
                self.pending_peers.remove(&peer_id);
            }
        }
        // Selection and physical persistence finish before the IO worker can
        // enqueue again, so no ownership history is needed for drained peers.
    }

    fn active_keyspaces(&self) -> usize {
        self.keyspaces
            .values()
            .filter(|queue| !queue.tasks.is_empty())
            .count()
    }

    #[cfg(test)]
    fn reset_for_test(&mut self) {
        self.keyspaces.clear();
        self.pending_peers.clear();
        self.barriers.clear();
        self.blocked_heads.clear();
        self.next_sequence = 0;
        self.max_throughput = 0;
        self.len = 0;
        self.pushes_since_cleanup = 0;
    }
}

enum PersistQueue {
    Fifo(VecDeque<PersistUnit>),
    Fair(ThroughputFairQueue<PersistUnit>),
}

impl PersistQueue {
    fn push(&mut self, unit: PersistUnit) -> bool {
        match self {
            Self::Fifo(queue) => {
                queue.push_back(unit);
                false
            }
            Self::Fair(queue) => {
                let cost = unit.raft_wb.estimated_size();
                queue.push(unit.peer_id.zip(unit.keyspace_id), cost, unit)
            }
        }
    }

    fn pop_sampled(
        &mut self,
        remaining_bytes: Option<u64>,
        sampled: bool,
    ) -> (
        Option<(PersistUnit, bool, u64, Option<Duration>)>,
        Option<SelectionSample>,
    ) {
        match self {
            Self::Fifo(queue) => (queue.pop_front().map(|unit| (unit, false, 0, None)), None),
            Self::Fair(queue) => queue.pop_sampled(remaining_bytes, sampled),
        }
    }

    fn selection_blocker(&self, remaining_bytes: Option<u64>) -> &'static str {
        match self {
            Self::Fifo(queue) if queue.is_empty() => "queue_empty",
            Self::Fifo(_) => "head_exceeds_remaining",
            Self::Fair(queue) => queue.selection_blocker(remaining_bytes),
        }
    }

    fn finish_barrier(&mut self) {
        if let Self::Fair(queue) = self {
            queue.finish_barrier(StdInstant::now());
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

// A nonempty per-peer unit is attributable only when its Readies agree on
// ownership and local role. A write-only unit has no Ready role to observe.
fn persist_unit_metric_key(unit: &PersistUnit) -> Option<(u32, PersistUnitRole)> {
    let keyspace_id = unit.keyspace_id?;
    let peer_id = unit.peer_id?;
    if unit.raft_wb.is_empty() || !unit.remove_dependents.is_empty() {
        return None;
    }
    let role = unit.readies.first()?.io_metrics_role?;
    unit.readies
        .iter()
        .all(|ready| {
            ready.keyspace_id == keyspace_id
                && ready.peer_id == peer_id
                && ready.io_metrics_role == Some(role)
        })
        .then_some((keyspace_id, role))
}

struct IoPersistUnitMetrics {
    submitted: IntCounter,
    selected: IntCounter,
    persisted: IntCounter,
    pending: Histogram,
    handoff: Histogram,
    // Create each dominant-stage histogram group on its first completion.
    durations: [Option<[Histogram; 3]>; 2],
}

impl IoPersistUnitMetrics {
    fn new(keyspace: &str, role: PersistUnitRole) -> Self {
        let role = role.label();
        let events = |stage| IO_PERSIST_UNIT_EVENTS.with_label_values(&[keyspace, role, stage]);
        Self {
            submitted: events("submitted"),
            selected: events("selected"),
            persisted: events("persisted"),
            pending: IO_PERSIST_UNIT_PENDING.with_label_values(&[keyspace, role]),
            handoff: IO_PERSIST_UNIT_HANDOFF.with_label_values(&[keyspace, role]),
            durations: [None, None],
        }
    }

    fn observe_persisted(&mut self, keyspace: &str, sample: PersistUnitIoSample, total: Duration) {
        let after_selection = total.saturating_sub(sample.queue_wait);
        let dominant = usize::from(after_selection > sample.queue_wait);
        let [queue, selected_to_persisted, submit_to_persisted] = self.durations[dominant]
            .get_or_insert_with(|| {
                let role = sample.role.label();
                let dominant_stage = ["queue_wait", "selected_to_persisted"][dominant];
                ["queue_wait", "selected_to_persisted", "submit_to_persisted"].map(|stage| {
                    IO_PERSIST_UNIT_DURATION.with_label_values(&[
                        keyspace,
                        role,
                        stage,
                        dominant_stage,
                    ])
                })
            });
        queue.observe(sample.queue_wait.as_secs_f64());
        selected_to_persisted.observe(after_selection.as_secs_f64());
        submit_to_persisted.observe(total.as_secs_f64());
        self.handoff.observe(sample.handoff.as_secs_f64());
        self.persisted.inc();
    }
}

// Match StoreLimiter's bounded, idle-reclaiming metric registration. These
// entries describe observation only and never affect the fair scheduling
// ledger.
const MAX_IO_METRIC_TENANTS: usize = 128;
const IO_METRIC_IDLE_TTL: Duration = Duration::from_secs(300);
const IO_METRIC_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

struct IoMetricTenant {
    label: String,
    roles: [Option<IoPersistUnitMetrics>; 2],
    active_units: usize,
    last_activity: StdInstant,
}

impl IoMetricTenant {
    fn new(label: String, now: StdInstant) -> Self {
        Self {
            label,
            roles: [None, None],
            active_units: 0,
            last_activity: now,
        }
    }
}

impl Drop for IoMetricTenant {
    fn drop(&mut self) {
        for role in [PersistUnitRole::Leader, PersistUnitRole::Follower] {
            let Some(metrics) = &self.roles[role as usize] else {
                continue;
            };
            let labels = [self.label.as_str(), role.label()];
            for stage in ["submitted", "selected", "persisted"] {
                let _ = IO_PERSIST_UNIT_EVENTS.remove_label_values(&[labels[0], labels[1], stage]);
            }
            let _ = IO_PERSIST_UNIT_PENDING.remove_label_values(&labels);
            let _ = IO_PERSIST_UNIT_HANDOFF.remove_label_values(&labels);
            for (dominant, durations) in ["queue_wait", "selected_to_persisted"]
                .iter()
                .zip(&metrics.durations)
            {
                if durations.is_some() {
                    for stage in ["queue_wait", "selected_to_persisted", "submit_to_persisted"] {
                        let _ = IO_PERSIST_UNIT_DURATION
                            .remove_label_values(&[labels[0], labels[1], stage, dominant]);
                    }
                }
            }
        }
    }
}

struct IoUnitMetricRegistry {
    tenants: HashMap<u32, IoMetricTenant>,
    other: IoMetricTenant,
    last_sweep: StdInstant,
}

impl IoUnitMetricRegistry {
    fn new(now: StdInstant) -> Self {
        Self {
            tenants: HashMap::new(),
            other: IoMetricTenant::new("other".to_owned(), now),
            last_sweep: now,
        }
    }

    // Only the IO thread accesses this registry. Choose before insertion, then
    // record submission only if the unit remains eligible after queue checks.
    fn label_for_offer(&mut self, keyspace: u32, now: StdInstant) -> Option<u32> {
        self.sweep(now);
        (self.tenants.contains_key(&keyspace) || self.tenants.len() < MAX_IO_METRIC_TENANTS)
            .then_some(keyspace)
    }

    fn submitted(&mut self, keyspace: Option<u32>, role: PersistUnitRole, now: StdInstant) {
        let tenant = match keyspace {
            Some(keyspace) => self
                .tenants
                .entry(keyspace)
                .or_insert_with(|| IoMetricTenant::new(keyspace.to_string(), now)),
            None => &mut self.other,
        };
        tenant.active_units += 1;
        tenant.last_activity = now;
        let label = tenant.label.as_str();
        tenant.roles[role as usize]
            .get_or_insert_with(|| IoPersistUnitMetrics::new(label, role))
            .submitted
            .inc();
    }

    fn metrics(&self, keyspace: Option<u32>, role: PersistUnitRole) -> &IoPersistUnitMetrics {
        let tenant = match keyspace {
            Some(keyspace) => &self.tenants[&keyspace],
            None => &self.other,
        };
        tenant.roles[role as usize].as_ref().unwrap()
    }

    fn complete(&mut self, sample: PersistUnitIoSample, total: Duration, now: StdInstant) {
        let tenant = match sample.keyspace_id {
            Some(keyspace) => self.tenants.get_mut(&keyspace).unwrap(),
            None => &mut self.other,
        };
        tenant.roles[sample.role as usize]
            .as_mut()
            .unwrap()
            .observe_persisted(&tenant.label, sample, total);
        tenant.active_units -= 1;
        tenant.last_activity = now;
    }

    fn sweep(&mut self, now: StdInstant) {
        if now.saturating_duration_since(self.last_sweep) < IO_METRIC_SWEEP_INTERVAL {
            return;
        }
        self.last_sweep = now;
        // A pending or in-flight unit pins its label, including across long IO
        // stalls. Dropping an idle entry also removes all its Prometheus series.
        self.tenants.retain(|_, tenant| {
            tenant.active_units != 0
                || now.saturating_duration_since(tenant.last_activity) < IO_METRIC_IDLE_TTL
        });
    }
}

struct SelectedIoBatch {
    estimated_bytes: usize,
    special: bool,
    queued_after_selection: bool,
    selected_queue_age: Duration,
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
    pending: PersistQueue,
    pending_limit: usize,
    keyspace_write_metrics: fair_metrics::KeyspaceWriteMetrics,
    persist_sizes: fair_metrics::PersistSizeMetrics,
    batch_seq: u64,
    sampled_readies: Vec<(u32, f64)>,
    #[cfg(test)]
    fair_metrics_refresh_count: std::cell::Cell<usize>,

    metrics: StoreWriteMetrics,
    last_raft_append_success_at_millis: Arc<AtomicU64>,
    unit_metrics: IoUnitMetricRegistry,
    batch_observer: Option<Arc<RaftIoBatchObserver>>,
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
        keyspace_fairness: bool,
    ) -> (Self, Sender<Option<IoWorkerTask>>) {
        let (sender, receiver) = if io_notify_capacity == 0 {
            // Represents that there is no limit for io notification channel.
            tikv_util::mpsc::unbounded()
        } else {
            tikv_util::mpsc::bounded(io_notify_capacity)
        };
        let batch_observer = keyspace_fairness.then(|| engine.enable_raft_io_batch_shadow());
        (
            Self {
                engine,
                receiver,
                router,
                trans,
                wb: Default::default(),
                max_batch_size,
                min_write_duration,
                pending: if keyspace_fairness {
                    PersistQueue::Fair(ThroughputFairQueue::new(
                        IO_FAIR_MIN_UNIT_COST,
                        IO_FAIR_MAX_REJOIN_LAG,
                    ))
                } else {
                    PersistQueue::Fifo(VecDeque::new())
                },
                pending_limit: if io_notify_capacity == 0 {
                    usize::MAX
                } else {
                    io_notify_capacity
                },
                keyspace_write_metrics: fair_metrics::KeyspaceWriteMetrics::default(),
                persist_sizes: fair_metrics::PersistSizeMetrics::default(),
                batch_seq: 0,
                sampled_readies: Vec::new(),
                #[cfg(test)]
                fair_metrics_refresh_count: std::cell::Cell::new(0),
                metrics: StoreWriteMetrics::new(waterfall_metrics),
                last_raft_append_success_at_millis,
                batch_observer,
                unit_metrics: IoUnitMetricRegistry::new(StdInstant::now()),
            },
            sender,
        )
    }

    fn handle_io_task(
        &self,
        mut io_task: PersistUnit,
        tasks: &mut Vec<PersistUnit>,
        kind: PersistKind,
    ) -> (usize, Duration) {
        let queue_wait = io_task.send_time.saturating_elapsed();
        self.metrics.task_wait.observe(duration_to_sec(queue_wait));
        let pending_wait = io_task
            .delivery
            .enqueued_at
            .map(|enqueued_at| enqueued_at.saturating_elapsed());
        if let Some(pending) = pending_wait {
            IO_DELIVERY_STAGE_DURATION
                .with_label_values(&["pending"])
                .observe(pending.as_secs_f64());
        }
        // Only an ordinary fair-queue unit is attributable to a keyspace; a
        // barrier carries several peers and cannot be observed as one.
        if matches!(kind, PersistKind::Fair) {
            if let Some((_, role)) = persist_unit_metric_key(&io_task) {
                let metrics = self.unit_metrics.metrics(io_task.metric_keyspace, role);
                metrics.selected.inc();
                if let Some(pending) = pending_wait {
                    metrics.pending.observe(pending.as_secs_f64());
                }
                // Use the enqueue-time identity for the same completed-unit cohort.
                let handoff = match (io_task.delivery.received_at, io_task.delivery.sent_at) {
                    (Some(received_at), Some(sent_at)) => {
                        received_at.saturating_duration_since(sent_at)
                    }
                    _ => Duration::ZERO,
                };
                io_task.io_sample = Some(PersistUnitIoSample {
                    keyspace_id: io_task.metric_keyspace,
                    role,
                    queue_wait,
                    handoff,
                });
            }
        }

        let size = io_task.raft_wb.estimated_size();
        self.persist_sizes.observe_unit(kind, size);
        tasks.push(io_task);
        (size, pending_wait.unwrap_or_default())
    }

    pub(crate) fn run(&mut self) {
        IO_FAIR_ENABLED.set(i64::from(self.pending.is_fair()));
        IO_PERSIST_BATCH_TARGET_BYTES.set(self.max_batch_size as i64);
        if self.pending.is_fair() {
            self.run_fair();
        } else {
            self.run_fifo();
        }
        IO_FAIR_PENDING_UNITS.set(0);
        IO_FAIR_ACTIVE_KEYSPACES.set(0);
        IO_CHANNEL_PENDING_TASKS.set(0);
        self.keyspace_write_metrics
            .observe_pending(std::iter::empty());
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
            self.append_fifo_units(units, &mut tasks, &mut total_estimated_size);
            let available = self.receiver.len();
            for _ in 0..available {
                if total_estimated_size >= self.max_batch_size {
                    break;
                }
                match self.receiver.recv() {
                    Ok(Some(IoWorkerTask::PersistUnits(units))) => {
                        self.append_fifo_units(units, &mut tasks, &mut total_estimated_size);
                    }
                    Ok(Some(IoWorkerTask::UpdateConfig {
                        max_batch_size,
                        min_write_duration,
                    })) => self.update_config(max_batch_size, min_write_duration),
                    Ok(None) | Err(_) => {
                        if !tasks.is_empty() {
                            self.handle_tasks(tasks, total_estimated_size, PersistKind::Fifo, None);
                        }
                        return;
                    }
                }
            }
            if !tasks.is_empty() {
                self.handle_tasks(tasks, total_estimated_size, PersistKind::Fifo, None);
            }
        }
    }

    fn append_fifo_units(
        &mut self,
        units: PersistUnits,
        tasks: &mut Vec<PersistUnit>,
        total_estimated_size: &mut usize,
    ) {
        for unit in units.0 {
            if *total_estimated_size >= self.max_batch_size && !tasks.is_empty() {
                self.handle_tasks(
                    mem::take(tasks),
                    *total_estimated_size,
                    PersistKind::Fifo,
                    None,
                );
                *total_estimated_size = 0;
            }
            *total_estimated_size += self.handle_io_task(unit, tasks, PersistKind::Fifo).0;
        }
    }

    fn run_fair(&mut self) {
        let mut stopping = false;
        loop {
            self.unit_metrics.sweep(StdInstant::now());
            // Receive and expand work for this round. The receive timestamp of
            // one envelope is shared by all of its units, so per-envelope cost
            // is not charged to later units.
            let mut receive_work = Duration::ZERO;
            if self.pending.len() == 0 && !stopping {
                let idle_started = StdInstant::now();
                let received = self.receiver.recv_timeout(IO_METRIC_SWEEP_INTERVAL);
                IO_WORKER_IDLE.inc_by(idle_started.saturating_elapsed().as_secs_f64());
                match received {
                    Ok(Some(task)) => {
                        let started = StdInstant::now();
                        self.enqueue(task);
                        receive_work += started.saturating_elapsed();
                    }
                    Err(RecvTimeoutError::Timeout) => continue,
                    Ok(None) | Err(RecvTimeoutError::Disconnected) => stopping = true,
                }
            }

            #[cfg(feature = "failpoints")]
            if self.engine.get_engine_id() == 1 {
                fail_point!("rfstore_before_io_fair_lookahead_on_store_1");
            }
            let available = self
                .receiver
                .len()
                .min(self.pending_limit.saturating_sub(self.pending.len()));
            for _ in 0..available {
                match self.receiver.recv() {
                    Ok(Some(task)) => {
                        let started = StdInstant::now();
                        self.enqueue(task);
                        receive_work += started.saturating_elapsed();
                        // The channel is bounded in batch messages, while one
                        // message can expand into many per-peer units. Stop as
                        // soon as the unit limit is reached instead of draining
                        // the rest of the message snapshot.
                        if self.pending.len() >= self.pending_limit {
                            break;
                        }
                    }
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

            IO_BATCH_RECEIVE_DURATION.observe(receive_work.as_secs_f64());
            IO_CHANNEL_ENVELOPES.set(self.receiver.len() as i64);
            IO_PENDING_UNITS_AT_SELECTION
                .with_label_values(&["before"])
                .observe(self.pending.len() as f64);
            let receive_stop = if self.pending.len() >= self.pending_limit {
                IO_PENDING_LIMIT_HITS.inc();
                "pending_limit"
            } else if stopping {
                "channel_closed"
            } else {
                "snapshot_exhausted"
            };
            IO_DRAIN_STOP
                .with_label_values(&["receive", receive_stop])
                .inc();

            let selection_started = StdInstant::now();
            // One batch in `IO_STAGE_SAMPLE_INTERVAL` records the candidates
            // and the winner of the same pop. The sample never changes the
            // winner.
            let mut sample_next = self.batch_seq.is_multiple_of(IO_STAGE_SAMPLE_INTERVAL);
            let mut selection_stop = None;
            let mut tasks = Vec::new();
            let mut total_estimated_size = 0;
            let mut ends_at_barrier = false;
            let mut batch_started = false;
            let mut batch_special = false;
            let mut selected_queue_age = Duration::ZERO;
            while total_estimated_size < self.max_batch_size || tasks.is_empty() {
                let remaining_bytes = (!tasks.is_empty())
                    .then(|| (self.max_batch_size - total_estimated_size) as u64);
                let (popped, sample) = self.pending.pop_sampled(remaining_bytes, sample_next);
                sample_next = false;
                if let Some(sample) = sample {
                    self.keyspace_write_metrics
                        .observe_selection_sample(&sample);
                }
                let Some((unit, barrier, charged_cost, barrier_wait)) = popped else {
                    selection_stop = Some(self.pending.selection_blocker(remaining_bytes));
                    break;
                };
                let has_writes = !unit.raft_wb.is_empty();
                if let Some(observer) = &self.batch_observer {
                    if !batch_started && has_writes {
                        observer.begin(StdInstant::now());
                        batch_started = true;
                    }
                    if barrier && batch_started {
                        observer.mark_special();
                        batch_special = true;
                    }
                }
                IO_FAIR_CHARGED_BYTES.inc_by(charged_cost);
                let kind = if barrier {
                    IO_FAIR_BARRIERS.inc();
                    fair_metrics::observe_barrier(&unit);
                    PersistKind::Barrier
                } else {
                    if let Some(keyspace_id) = unit.keyspace_id {
                        self.keyspace_write_metrics
                            .observe_charge(keyspace_id, charged_cost);
                        #[cfg(feature = "failpoints")]
                        if charged_cost > IO_FAIR_MAX_REJOIN_LAG as u64 {
                            let store = self.engine.get_engine_id();
                            let peer = unit.peer_id.unwrap();
                            for log in unit.raft_wb.raft_logs() {
                                fail_point!(&format!(
                                    "rfstore_fair_charge_over_rejoin_lag_{store}_{keyspace_id}_{peer}_{}",
                                    log.index
                                ));
                            }
                        }
                    }
                    self.keyspace_write_metrics.observe(&unit, barrier_wait);
                    PersistKind::Fair
                };
                let (size, pending_wait) = self.handle_io_task(unit, &mut tasks, kind);
                total_estimated_size += size;
                if batch_started && has_writes && !barrier {
                    selected_queue_age = selected_queue_age.max(pending_wait);
                }
                if barrier {
                    ends_at_barrier = true;
                    break;
                }
            }
            self.refresh_fair_queue_metrics();
            let kind = if ends_at_barrier {
                PersistKind::Barrier
            } else {
                PersistKind::Fair
            };
            IO_BATCH_SELECTION_DURATION
                .observe(selection_started.saturating_elapsed().as_secs_f64());
            IO_PENDING_UNITS_AT_SELECTION
                .with_label_values(&["after"])
                .observe(self.pending.len() as f64);
            // Reported where the round actually stopped: a barrier, the batch
            // byte budget, an exhausted queue, or a head that does not fit the
            // remaining bytes.
            let selection_stop = if ends_at_barrier {
                "barrier"
            } else if let Some(reason) = selection_stop {
                reason
            } else if total_estimated_size >= self.max_batch_size {
                "batch_size"
            } else {
                "queue_empty"
            };
            IO_DRAIN_STOP
                .with_label_values(&["selection", selection_stop])
                .inc();
            let batch = batch_started.then(|| SelectedIoBatch {
                estimated_bytes: total_estimated_size,
                special: batch_special,
                queued_after_selection: self.pending.len() != 0 || !self.receiver.is_empty(),
                selected_queue_age,
            });
            self.handle_tasks(tasks, total_estimated_size, kind, batch);
            if ends_at_barrier {
                self.pending.finish_barrier();
            }
        }
    }

    fn enqueue(&mut self, task: IoWorkerTask) {
        match task {
            IoWorkerTask::PersistUnits(units) => {
                // One receive timestamp per envelope: later units must not
                // absorb the handling time of earlier units.
                let received_at = StdInstant::now();
                for mut unit in units.0 {
                    if let Some(queued_at) = unit.delivery.queued_at {
                        IO_DELIVERY_STAGE_DURATION
                            .with_label_values(&["sender_accumulate"])
                            .observe(
                                unit.send_time
                                    .saturating_duration_since(queued_at)
                                    .as_secs_f64(),
                            );
                    }
                    if let Some(prepare) = unit.delivery.prepare {
                        IO_DELIVERY_STAGE_DURATION
                            .with_label_values(&["prepare"])
                            .observe(prepare.as_secs_f64());
                    }
                    if let Some(sent_at) = unit.delivery.sent_at {
                        IO_DELIVERY_STAGE_DURATION
                            .with_label_values(&["handoff"])
                            .observe(received_at.saturating_duration_since(sent_at).as_secs_f64());
                    }
                    unit.delivery.received_at = Some(received_at);
                    let key = persist_unit_metric_key(&unit);
                    // Stamp the push time per unit: later units of one envelope
                    // must not absorb this unit's expansion work into pending.
                    let enqueued_at = StdInstant::now();
                    IO_DELIVERY_STAGE_DURATION
                        .with_label_values(&["receive_to_enqueue"])
                        .observe(
                            enqueued_at
                                .saturating_duration_since(received_at)
                                .as_secs_f64(),
                        );
                    unit.delivery.enqueued_at = Some(enqueued_at);
                    // Choose a stable label before ownership checks can turn the
                    // unit into a barrier, but register only accepted fair units.
                    let metric_keyspace = key.and_then(|(keyspace, _)| {
                        self.unit_metrics.label_for_offer(keyspace, enqueued_at)
                    });
                    unit.metric_keyspace = metric_keyspace;
                    let pushed = self.pending.push(unit);
                    if let Some((_, role)) = key.filter(|_| pushed) {
                        self.unit_metrics
                            .submitted(metric_keyspace, role, enqueued_at);
                    }
                }
            }
            IoWorkerTask::UpdateConfig {
                max_batch_size,
                min_write_duration,
            } => self.update_config(max_batch_size, min_write_duration),
        }
    }

    fn refresh_fair_queue_metrics(&mut self) {
        IO_FAIR_ACTIVE_KEYSPACES.set(self.pending.active_keyspaces() as i64);
        if let PersistQueue::Fair(queue) = &self.pending {
            #[cfg(test)]
            self.fair_metrics_refresh_count
                .set(self.fair_metrics_refresh_count.get() + 1);
            IO_FAIR_PENDING_UNITS.set(queue.len as i64);
            self.keyspace_write_metrics.observe_pending(
                queue
                    .keyspaces
                    .iter()
                    .map(|(id, queue)| (*id, queue.tasks.len())),
            );
        }
    }

    fn update_config(
        &mut self,
        max_batch_size: Option<usize>,
        min_write_duration: Option<Duration>,
    ) {
        fail::fail_point!("rfstore_io_worker_update_cfg");
        let config_changed = max_batch_size.is_some_and(|size| size != self.max_batch_size)
            || min_write_duration.is_some_and(|duration| duration != self.min_write_duration);
        if config_changed {
            if let Some(observer) = &self.batch_observer {
                observer.reset();
            }
        }
        if let Some(batch_size) = max_batch_size {
            self.max_batch_size = batch_size;
            IO_PERSIST_BATCH_TARGET_BYTES.set(batch_size as i64);
        }
        if let Some(dur) = min_write_duration {
            self.min_write_duration = dur;
        }
        IO_CHANNEL_PENDING_TASKS.set(self.receiver.len() as i64);
    }

    fn handle_tasks(
        &mut self,
        mut tasks: Vec<PersistUnit>,
        selected: usize,
        kind: PersistKind,
        batch: Option<SelectedIoBatch>,
    ) {
        IO_CHANNEL_PENDING_TASKS.set(self.receiver.len() as i64);
        self.batch_seq = self.batch_seq.wrapping_add(1);
        let sample_at = self
            .batch_seq
            .is_multiple_of(IO_STAGE_SAMPLE_INTERVAL)
            .then(Instant::now);
        let now = StdInstant::now();
        let mut observed_batch = false;
        for task in &mut tasks {
            if let Some(at) = sample_at {
                let queued = at.saturating_duration_since(task.send_time).as_secs_f64();
                self.sampled_readies.extend(
                    fair_metrics::marked_ready_keyspaces(task)
                        .map(|keyspace_id| (keyspace_id, queued)),
                );
            }
            observed_batch |= task.io_sample.is_some();
            if !task.raft_wb.is_empty() {
                let wb = mem::take(&mut task.raft_wb);
                self.wb.merge_write_batch(wb);
            }
            // Waterfall metrics: record the timestamp right before persisting raft entries.
            observe_before_write(&mut task.raft_wb_entry_trackers, &self.metrics, now);
        }

        if !self.wb.is_empty() {
            self.persist_sizes
                .observe_batch(kind, selected, self.wb.estimated_size());
        }
        let timer = StdInstant::now();
        let mut after_write = timer;
        let mut persisted_at = None;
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
            let batch_finished = batch.as_ref().map(|_| StdInstant::now());
            persisted_at = observed_batch.then(Instant::now);
            if let (Some(observer), Some(selected), Some(finished)) =
                (&self.batch_observer, batch, batch_finished)
            {
                let duration = observer.persisted(
                    finished,
                    selected.estimated_bytes,
                    selected.special,
                    selected.queued_after_selection,
                    !self.receiver.is_empty(),
                    selected.selected_queue_age,
                );
                let kind = if selected.special {
                    "special"
                } else {
                    "ordinary"
                };
                IO_PERSIST_BATCH_DURATION
                    .with_label_values(&[kind])
                    .observe(duration.as_secs_f64());
            }
            fail_point!(
                "rfstore_after_save_on_store_1",
                self.engine.get_engine_id() == 1,
                |_| {}
            );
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
        let notify_started = StdInstant::now();
        if !self.sampled_readies.is_empty() {
            let persisted = after_write.saturating_duration_since(timer).as_secs_f64();
            for (keyspace_id, queued) in self.sampled_readies.drain(..) {
                self.keyspace_write_metrics
                    .observe_io(keyspace_id, after_write, queued, persisted);
            }
        }

        // Waterfall metrics: record the timestamp when raft entries are persisted.
        let now = StdInstant::now();
        for mut task in tasks {
            if let (Some(sample), Some(persisted_at)) = (task.io_sample, persisted_at) {
                self.unit_metrics.complete(
                    sample,
                    persisted_at.saturating_duration_since(task.send_time),
                    now,
                );
            }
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

            for release in task.remove_dependents {
                let edge = release.edge;
                if remove_dependent(&self.engine, &self.router, edge.split_dependency()) {
                    edge.log(
                        self.engine.get_engine_id(),
                        "released_after_persist",
                        release.cause,
                    );
                }
            }
        }
        if self.trans.need_flush() {
            self.trans.flush();
        }
        IO_BATCH_NOTIFY_DURATION.observe(notify_started.saturating_elapsed().as_secs_f64());
        let end_time = StdInstant::now();
        let handle_time = end_time.saturating_duration_since(timer);
        if self.min_write_duration > handle_time {
            let duration = self.min_write_duration - handle_time;
            let pause_started = StdInstant::now();
            std::thread::sleep(duration);
            let paused = pause_started.saturating_elapsed();
            IO_MIN_WRITE_OVERSLEEP.observe(paused.saturating_sub(duration).as_secs_f64());
            STORE_WRITE_MIN_WRITE_PAUSE_DURATION_HISTOGRAM.observe(duration.as_secs_f64());
        }
        let send_time = duration_to_sec(end_time.saturating_duration_since(after_write));
        STORE_WRITE_SEND_DURATION_HISTOGRAM.observe(send_time);
        self.metrics.flush();
        self.persist_sizes.flush();
        IO_CHANNEL_PENDING_TASKS.set(self.receiver.len() as i64);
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

/// Runs a write-bearing ordinary unit through the fair IO worker, with a
/// controlled enqueue timestamp so selection age does not depend on the host.
#[cfg(feature = "testexport")]
pub fn test_persist_aged_unit(engine: rfengine::RfEngine, age: Duration) {
    #[derive(Clone)]
    struct NoopTransport;

    impl Transport for NoopTransport {
        fn send(&mut self, _: kvproto::raft_serverpb::RaftMessage) -> crate::Result<()> {
            unreachable!("the fixture has no outbound Raft messages")
        }

        fn need_flush(&self) -> bool {
            false
        }

        fn flush(&mut self) {}
    }

    let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
    let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
    let (mut worker, sender) = IoWorker::new(
        engine.clone(),
        RaftRouter::new(peer_sender, store_sender),
        Box::new(NoopTransport),
        usize::MAX,
        Duration::ZERO,
        0,
        false,
        Arc::new(AtomicU64::new(0)),
        true,
    );
    let mut batch = PersistBatch::new();
    let entry = raft_proto::eraftpb::Entry {
        index: 1,
        term: 1,
        context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
        data: b"ordinary write".to_vec().into(),
        ..Default::default()
    };
    batch.append_raft_log(10, 100, 1, &entry);
    batch.record_ready(
        PersistReady {
            check_merge_after_persist: false,
            io_metrics_role: None,
            region_id: 100,
            peer_id: 10,
            keyspace_id: 1,
            ready_number: 1,
            _commit_idx: 1,
            raft_messages: vec![],
        },
        vec![],
    );
    engine.apply(&batch);
    let PersistUnits(units) = build_persist_units(batch, true);
    assert_eq!(units.len(), 1);
    let mut unit = units.into_iter().next().unwrap();
    unit.delivery.enqueued_at = Some(StdInstant::now() - age);
    assert!(worker.pending.push(unit));
    drop(sender);
    worker.run();
}

#[cfg(test)]
mod tests {
    use kvproto::metapb;
    use tempfile::TempDir;

    use super::*;

    fn new_test_worker() -> (RaftWorker, PeerStates, TempDir) {
        new_test_worker_with_region(&initial_region(1, 1, 1))
    }

    fn new_test_worker_with_region(region: &metapb::Region) -> (RaftWorker, PeerStates, TempDir) {
        use crate::store::tests::{
            new_test_engines_with_options, new_test_peer_fsm, new_test_raft_ctx,
        };

        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let (engines, tmp_dir) = new_test_engines_with_options(region, |_| {});
        let fsm = new_test_peer_fsm(engines.clone(), region).unwrap();
        let peer = PeerStates::new(Applier::new_from_peer(&fsm), fsm);
        let mut ctx = new_test_raft_ctx(engines, None);
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        ctx.global.router = router.clone();
        let store_fsm = StoreFsm::new(store_receiver, &ctx.cfg);
        let startup = StartupBatchState::new(&ctx.cfg, []);
        let mut store_ctx =
            StoreContext::new(ctx, Arc::new(Mutex::new(StoreMeta::new(0))), startup);
        store_ctx.insert_peer(1, peer.clone());
        let (io_sender, _) = tikv_util::mpsc::unbounded();
        let apply_pool =
            tikv_util::yatp_pool::YatpPoolBuilder::new(tikv_util::yatp_pool::DefaultTicker)
                .name_prefix("test-peer-scheduling")
                .thread_count(1, 1, 1)
                .build_future_pool();
        let worker = RaftWorker::new(
            store_ctx,
            peer_receiver,
            router,
            io_sender,
            store_fsm,
            CpuUtilCollector::new("test-peer-scheduling".to_owned()).get_cpu_util_ref(),
            apply_pool,
        );
        (worker, peer, tmp_dir)
    }

    fn test_inbox(peer: PeerStates) -> PeerInbox {
        PeerInbox {
            peer,
            msgs: vec![Box::new(PeerMsg::ColdReadIndexTimeout)],
        }
    }

    #[rstest::rstest]
    #[case::fifo(false)]
    #[case::fair(true)]
    fn test_aux_handoff_submits_ready_notifications_in_peer_order(#[case] fairness: bool) {
        let mut region = initial_region(1, 1, 1);
        region.mut_peers().push(tikv_util::store::new_peer(2, 2));
        let (mut worker, peer, _dir) = new_test_worker_with_region(&region);
        let (_other_worker, other_peer, _other_dir) =
            new_test_worker_with_region(&initial_region(1, 2, 2));
        let (mut io, io_sender) = IoWorker::new(
            worker.ctx.global.engines.raft.clone(),
            worker.router.clone(),
            worker.ctx.global.trans.clone(),
            usize::MAX,
            Duration::ZERO,
            0,
            false,
            worker.ctx.global.last_raft_append_success_at_millis.clone(),
            fairness,
        );
        worker.io_sender = io_sender.clone();
        worker.ctx.cfg.io_worker_keyspace_fairness = fairness;
        let (mut aux, aux_done) = RaftAuxWorker::new(
            worker.ctx.global.clone(),
            io_sender.clone(),
            worker.apply_pool.clone(),
        );
        aux.ctx.cfg.io_worker_keyspace_fairness = fairness;
        worker.aux_task_senders.push(aux.task_tx.clone());
        worker.aux_res_receivers.push(aux_done);
        worker.sent_aux_task.push(false);
        worker.batch_msg_count = 2;

        // Two ACKs from the same follower produce consecutive notification-only
        // Readies.
        {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            fsm.peer.raft_group.raft.leader_id = 2;
            fsm.peer.ack_transfer_leader_msg();
            fsm.peer.handle_raft_ready(&mut worker.ctx, None);
            assert!(worker.ctx.persist.has_work());
            assert!(worker.ctx.persist.is_empty());
            fsm.peer.ack_transfer_leader_msg();
        }
        let mut inboxes = vec![test_inbox(other_peer)];
        worker.active_aux_count = 1;
        worker.try_send_aux_task(&mut inboxes);
        assert_eq!(inboxes.len(), 1);
        assert!(worker.ctx.persist.has_work());
        inboxes.push(test_inbox(peer));
        worker.active_aux_count = 0;
        worker.try_send_aux_task(&mut inboxes);
        assert_eq!(inboxes.len(), 2);
        assert!(worker.ctx.persist.has_work());

        // Run the delegated peer to completion before the main worker ends its round.
        worker.active_aux_count = 1;
        worker.try_send_aux_task(&mut inboxes);
        assert_eq!(inboxes.len(), 1);
        assert_eq!(inboxes[0].peer.peer_fsm.lock().unwrap().region_id(), 2);
        let props = tikv_util::thread_group::current_properties();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                tikv_util::thread_group::set_properties(props);
                aux.run();
            });
            worker.sync_aux_worker();
            worker.aux_task_senders[0].send(vec![]).unwrap();
        });
        persist_states(&mut worker.ctx, &io_sender);
        io_sender.send(None).unwrap();
        io.run();

        let mut notifications = Vec::new();
        while let Ok((region_id, msg)) = worker.receiver.try_recv() {
            if let PeerMsg::Persisted(ready) = *msg {
                notifications.push((region_id, ready.peer_id, ready.ready_number));
            }
        }
        assert_eq!(notifications, [(1, 1, 1), (1, 1, 2)]);
    }

    #[test]
    fn test_aux_handoff_keeps_pending_writes_releases_and_barriers_on_main() {
        let (mut worker, peer, _dir) = new_test_worker();
        let (_other_worker, other_peer, _other_dir) =
            new_test_worker_with_region(&initial_region(1, 2, 2));
        let mut inboxes = vec![test_inbox(peer), test_inbox(other_peer)];
        let (tx, rx) = tikv_util::mpsc::bounded(1);
        worker.aux_task_senders.push(tx);
        worker.sent_aux_task.push(false);
        worker.active_aux_count = 1;
        worker.batch_msg_count = 2;

        let mut writes = PersistBatch::new();
        writes.append_raft_log(1, 1, 0, &peer_migration_entry(1, false));
        let mut release = PersistBatch::new();
        release.defer_remove_dependent(DependencyRelease::test_release(1, 2));
        let mut barrier = PersistBatch::new();
        barrier.require_barrier(BarrierReason::Split);
        for batch in [writes, release, barrier] {
            worker.ctx.persist = batch;
            worker.try_send_aux_task(&mut inboxes);
            assert!(worker.ctx.persist.has_work());
            assert_eq!(inboxes.len(), 2);
            assert!(rx.try_recv().is_err());
        }
    }

    #[test]
    fn test_cold_transition_changes_tick_schedule_without_transferring_peer() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let segment = worker.cold_region_ticker.region_segment_idx(1);
        let regular_segment = crc32c::crc32c(&1_u64.to_le_bytes()) as usize % PEER_SEGMENTS;
        let mut inboxes = Inboxes::new();
        assert_eq!(
            worker.append_peer_ticks_for_segment(&mut inboxes, regular_segment),
            1
        );
        assert!(matches!(*inboxes.inboxes[&1].msgs[0], PeerMsg::Tick));
        inboxes.inboxes.clear();

        // Cold peers keep the same owner but receive only segmented cold ticks.
        worker.set_peer_tick_schedule(1, true);
        assert_eq!(
            worker.append_peer_ticks_for_segment(&mut inboxes, regular_segment),
            0
        );
        worker.cold_region_ticker.tick_segment_idx = segment;
        worker.cold_region_ticker.last_tick = Instant::now() - Duration::from_secs(600);
        assert_eq!(worker.append_cold_region_ticks(&mut inboxes), Some(1));
        assert!(matches!(
            *inboxes.inboxes[&1].msgs[0],
            PeerMsg::ColdRegionTick(_)
        ));
        assert!(Arc::ptr_eq(
            &inboxes.inboxes[&1].peer.peer_fsm,
            &peer.peer_fsm
        ));
        inboxes.inboxes.clear();

        // Foreground activity restores regular ticking without an inbox handoff.
        worker.set_peer_tick_schedule(1, false);
        assert!(worker.cold_region_ticker.is_empty());
        assert_eq!(
            worker.append_peer_ticks_for_segment(&mut inboxes, regular_segment),
            1
        );
        assert!(Arc::ptr_eq(
            &worker.ctx.get_peer(1).peer_fsm,
            &peer.peer_fsm
        ));
    }

    #[rstest::rstest]
    #[case::prepare_merge(true)]
    #[case::engine_change(false)]
    fn test_store_proposal_wake_restores_regular_ticks(#[case] prepare_merge: bool) {
        use api_version::ApiV2;
        use kvproto::raft_cmdpb::{AdminCmdType, RaftCmdRequest};
        use tikv_util::codec::bytes::encode_bytes;

        let mut region = initial_region(1, 1, 1);
        region.mut_peers().push(tikv_util::store::new_peer(2, 2));
        region.mut_peers().push(tikv_util::store::new_peer(3, 3));
        let (start, end) = ApiV2::get_txn_keyspace_range(1);
        region.set_start_key(encode_bytes(&start));
        region.set_end_key(encode_bytes(&end));
        let (mut worker, peer, _tmp_dir) = new_test_worker_with_region(&region);
        worker.ctx.cfg.cold_region.policy = ColdRegionPolicy::Enabled;
        {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            fsm.peer.saturate_election_elapsed();
            fsm.refresh_cold_state(&worker.ctx);
            assert!(fsm.peer.is_cold());
        }
        worker.set_peer_tick_schedule(1, true);
        let regular_segment = crc32c::crc32c(&1_u64.to_le_bytes()) as usize % PEER_SEGMENTS;
        let mut inboxes = Inboxes::new();

        // Both Store proposal paths bypass PeerInbox. Even a rejected proposal
        // wakes the peer before validation and must retire cold-only deadlines.
        let deadline = StdInstant::now() + Duration::from_secs(60);
        worker.cold_read_timeout_deadlines.insert(1, deadline);
        worker.cold_leader_probe_deadlines.insert(1, deadline);
        let msg = if prepare_merge {
            let mut request = RaftCmdRequest::default();
            request
                .mut_admin_request()
                .set_cmd_type(AdminCmdType::PrepareMerge);
            StoreMsg::PrepareMerge {
                region_id: 1,
                req: request,
                callback: Callback::None,
            }
        } else {
            StoreMsg::ProposeEngineChangeSet {
                region_id: 1,
                cs: kvenginepb::ChangeSet::default(),
                expected_region_epoch: None,
                callback: Callback::None,
            }
        };
        StoreMsgHandler::new(&mut worker.store_fsm, &mut worker.ctx).handle_msg(msg);
        assert_eq!(
            peer.peer_fsm.lock().unwrap().peer.cold_state(),
            ColdPeerState::Regular
        );
        worker.apply_peer_tick_schedule_updates();
        assert!(worker.cold_region_ticker.is_empty());
        assert!(worker.cold_read_timeout_deadlines.is_empty());
        assert!(worker.cold_leader_probe_deadlines.is_empty());
        assert_eq!(
            worker.append_peer_ticks_for_segment(&mut inboxes, regular_segment),
            1
        );
        inboxes.inboxes.clear();

        // Model an already-lost registration with an outstanding merge. A cold
        // sweep must repair it even though the peer was non-Cold before the inbox.
        peer.peer_fsm.lock().unwrap().peer.pending_merge_state = Some(Default::default());
        worker.set_peer_tick_schedule(1, true);
        worker.cold_region_ticker.tick_segment_idx =
            worker.cold_region_ticker.region_segment_idx(1);
        worker.cold_region_ticker.last_tick = Instant::now() - Duration::from_secs(600);
        assert_eq!(worker.append_cold_region_ticks(&mut inboxes), Some(1));
        for (_, mut inbox) in inboxes.inboxes.drain() {
            inbox.process(&mut worker.ctx, &worker.apply_pool, &mut []);
        }
        worker.apply_peer_tick_schedule_updates();
        assert_eq!(
            peer.peer_fsm.lock().unwrap().peer.cold_state(),
            ColdPeerState::Regular
        );
        assert!(worker.cold_region_ticker.is_empty());
        assert_eq!(
            worker.append_peer_ticks_for_segment(&mut inboxes, regular_segment),
            1
        );
    }

    #[test]
    fn test_removed_peer_is_released_after_its_last_inbox_batch() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let weak_fsm = Arc::downgrade(&peer.peer_fsm);
        let weak_applier = Arc::downgrade(&peer.applier);
        let mut inboxes = Inboxes::new();
        worker.append_msg(&mut inboxes, 1, Box::new(PeerMsg::Tick));
        worker.set_peer_tick_schedule(1, true);
        peer.peer_fsm.lock().unwrap().stop();
        worker.ctx.remove_peer(1);
        drop(peer);

        // An already received batch may still reference the removed peer. Its
        // processing returns immediately, and completing the batch releases it.
        for (_, mut inbox) in inboxes.inboxes.drain() {
            inbox.process(&mut worker.ctx, &worker.apply_pool, &mut []);
        }
        assert_eq!(weak_fsm.strong_count(), 0);
        assert_eq!(weak_applier.strong_count(), 0);

        // Neither tick source can recreate an inbox after Store removal.
        let regular_segment = crc32c::crc32c(&1_u64.to_le_bytes()) as usize % PEER_SEGMENTS;
        assert_eq!(
            worker.append_peer_ticks_for_segment(&mut inboxes, regular_segment),
            0
        );
        worker.cold_region_ticker.tick_segment_idx =
            worker.cold_region_ticker.region_segment_idx(1);
        worker.cold_region_ticker.last_tick = Instant::now() - Duration::from_secs(600);
        assert_eq!(worker.append_cold_region_ticks(&mut inboxes), Some(0));
        assert!(worker.cold_region_ticker.is_empty());
        assert!(inboxes.inboxes.is_empty());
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
        assert!(ticker.tick_next_segment().is_none());

        ticker.last_tick = Instant::now() - Duration::from_secs(60);
        assert!(ticker.tick_next_segment().is_some());
        assert_eq!(ticker.tick_segment_idx, 1);
        assert_eq!(ticker.sweep_id, 0);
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
    fn test_throughput_queue_charges_size_before_next_selection() {
        let mut queue = ThroughputFairQueue::new(1, 100);
        queue.push(Some((1, 1)), 100, "large");
        queue.push(Some((1, 1)), 1, "offender-next");
        queue.push(Some((2, 2)), 1, "victim-1");
        queue.push(Some((2, 2)), 1, "victim-2");

        assert_eq!(queue.pop(None).unwrap().0, "large");
        assert_eq!(queue.pop(None).unwrap().0, "victim-1");
        assert_eq!(queue.pop(None).unwrap().0, "victim-2");
        assert_eq!(queue.pop(None).unwrap().0, "offender-next");
    }

    #[test]
    fn test_throughput_queue_defers_nonfitting_winner_without_charging() {
        let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
        queue.push(Some((1, 1)), 256 * 1024, "first");
        queue.push(Some((2, 2)), 300 * 1024, "winner");
        queue.push(Some((3, 3)), 1, "smaller");

        assert_eq!(queue.pop(None).unwrap().0, "first");
        assert!(queue.pop(Some(256 * 1024)).is_none());
        assert_eq!(queue.len, 2);
        assert_eq!(queue.keyspaces[&2].throughput, 0);
        assert_eq!(queue.pending_peers[&2].units, 1);
        assert_eq!(queue.pop(None).unwrap().0, "winner");
        assert_eq!(
            queue.pop(Some(1)).unwrap(),
            ("smaller", false, IO_FAIR_MIN_UNIT_COST as u64, None)
        );
    }

    #[test]
    fn test_throughput_queue_serves_four_light_keyspaces_before_busy_keyspace_resumes() {
        let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
        queue.push(Some((10, 0)), 1024 * 1024, (0, 0));
        queue.push(Some((10, 0)), 64 * 1024, (0, 1));
        for keyspace in 1..=4 {
            for request in 0..2 {
                queue.push(
                    Some((10 + keyspace as u64, keyspace)),
                    1,
                    (keyspace, request),
                );
            }
        }
        assert_eq!(queue.active_keyspaces(), 5);
        assert_eq!(queue.pop(None).unwrap().0, (0, 0));
        assert_eq!(queue.keyspaces[&0].throughput, 1024 * 1024);
        for request in 0..2 {
            for keyspace in 1..=4 {
                assert_eq!(queue.pop(Some(4096)).unwrap().0, (keyspace, request));
            }
        }
        assert_eq!(queue.pop(None).unwrap().0, (0, 1));
        assert!(queue.pending_peers.is_empty());
        assert_eq!(queue.len, 0);
    }

    #[test]
    fn test_throughput_queue_charges_empty_units_before_next_selection() {
        let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
        queue.push(Some((1, 1)), 0, "empty-first");
        queue.push(Some((1, 1)), 0, "empty-next");
        queue.push(Some((2, 2)), 0, "other-keyspace");

        assert_eq!(
            queue.pop(None).unwrap(),
            ("empty-first", false, IO_FAIR_MIN_UNIT_COST as u64, None)
        );
        assert_eq!(
            queue.pop(None).unwrap(),
            ("other-keyspace", false, IO_FAIR_MIN_UNIT_COST as u64, None)
        );
        assert_eq!(
            queue.pop(None).unwrap(),
            ("empty-next", false, IO_FAIR_MIN_UNIT_COST as u64, None)
        );
    }

    #[test]
    fn test_selection_blocker_attributes_a_short_batch_to_the_byte_budget() {
        let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
        assert_eq!(queue.selection_blocker(None), "queue_empty");

        // Two 300 KiB heads under a 512 KiB batch: the second does not fit the
        // remaining bytes, which must not be reported as an empty selection.
        queue.push(Some((10, 1)), 300 * 1024, "first");
        queue.push(Some((20, 2)), 300 * 1024, "second");
        assert!(queue.pop(Some(512 * 1024)).is_some());
        assert!(queue.pop(Some(212 * 1024)).is_none());
        assert_eq!(
            queue.selection_blocker(Some(212 * 1024)),
            "head_exceeds_remaining"
        );
    }

    #[test]
    fn test_sampled_pop_reports_candidates_and_winner_of_one_selection() {
        let mut queue = ThroughputFairQueue::new(IO_FAIR_MIN_UNIT_COST, IO_FAIR_MAX_REJOIN_LAG);
        queue.push(Some((10, 1)), 8 * 1024, "one");
        queue.push(Some((20, 2)), 8 * 1024, "two");

        let (popped, sample) = queue.pop_sampled(None, true);
        let winner = popped.expect("a head is selectable").0;
        let sample = sample.expect("sampling is enabled");
        let winner_keyspace = if winner == "one" { 1 } else { 2 };

        // Candidates and the winner come from the same pop, so exactly one
        // candidate is the winner.
        assert_eq!(sample.candidates.len(), 2);
        assert_eq!(sample.winner, Some(winner_keyspace));
        assert_eq!(
            sample
                .candidates
                .iter()
                .filter(|candidate| candidate.0 == winner_keyspace)
                .count(),
            1
        );
        let before = sample
            .candidates
            .iter()
            .find(|candidate| candidate.0 == winner_keyspace)
            .unwrap()
            .2;
        assert!(sample.winner_throughput >= before);
        assert!(sample.max_throughput >= sample.winner_throughput);
    }

    #[test]
    fn test_envelope_units_share_one_producer_timestamp() {
        let mut batch = PersistBatch::with_delivery_timing(true);
        for (peer_id, region_id, keyspace_id) in [(10, 100, 1), (20, 200, 2)] {
            let entry = raft_proto::eraftpb::Entry {
                index: 1,
                term: 1,
                context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                data: b"payload".to_vec().into(),
                ..Default::default()
            };
            batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
            batch.record_ready(
                PersistReady {
                    check_merge_after_persist: false,
                    io_metrics_role: None,
                    region_id,
                    peer_id,
                    keyspace_id,
                    ready_number: 1,
                    _commit_idx: 1,
                    raft_messages: vec![],
                },
                vec![],
            );
        }
        let units = build_persist_units(batch, true);
        assert_eq!(units.0.len(), 2);
        let first = units.0[0].delivery;
        assert!(first.queued_at.is_some(), "the producer stamp is recorded");
        assert!(first.prepare.is_some(), "the split cost is recorded");
        for unit in &units.0 {
            assert_eq!(unit.delivery.queued_at, first.queued_at);
            assert_eq!(unit.delivery.sent_at, None);
            assert_eq!(unit.delivery.enqueued_at, None);
        }
    }

    #[test]
    fn test_fifo_submission_omits_fair_delivery_timing() {
        let (mut worker, _peer, _tmp_dir) = new_test_worker();
        let ctx = &mut worker.ctx.raft_ctx;
        assert!(!ctx.cfg.io_worker_keyspace_fairness);
        ctx.persist
            .unclassified_writes()
            .set_state(1, 1, 1, b"k", b"v");
        let batch = mem::take(&mut ctx.persist);
        assert!(batch.into_parts().first_write_at.is_none());
        ctx.persist
            .unclassified_writes()
            .set_state(1, 1, 1, b"k", b"v");
        let (sender, receiver) = tikv_util::mpsc::unbounded();

        persist_states(ctx, &sender);
        let Some(IoWorkerTask::PersistUnits(units)) = receiver.try_recv().unwrap() else {
            panic!("expected a FIFO persistence unit");
        };
        assert_eq!(units.0.len(), 1);
        let timing = units.0[0].delivery;
        assert!(timing.queued_at.is_none());
        assert!(timing.prepare.is_none());
        assert!(timing.sent_at.is_none());
    }

    #[test]
    fn test_io_worker_stamps_each_enqueue_after_expanding_its_unit() {
        use crate::store::tests::{MockTransport, new_test_engines};

        let (engines, _dir) = new_test_engines();
        let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let (mut worker, _sender) = IoWorker::new(
            engines.raft.clone(),
            RaftRouter::new(peer_sender, store_sender),
            Box::new(MockTransport::new()),
            1024 * 1024,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
            true,
        );

        let mut batch = PersistBatch::new();
        for (peer_id, region_id, keyspace_id) in [(10, 100, 1), (20, 200, 2)] {
            let entry = raft_proto::eraftpb::Entry {
                index: 1,
                term: 1,
                context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                data: b"payload".to_vec().into(),
                ..Default::default()
            };
            batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
            batch.record_ready(
                PersistReady {
                    check_merge_after_persist: false,
                    io_metrics_role: None,
                    region_id,
                    peer_id,
                    keyspace_id,
                    ready_number: 1,
                    _commit_idx: 1,
                    raft_messages: vec![],
                },
                vec![],
            );
        }
        let mut units = build_persist_units(batch, true);
        assert_eq!(units.0.len(), 2);
        let sent_at = std::time::Instant::now();
        for unit in &mut units.0 {
            unit.delivery.sent_at = Some(sent_at);
        }
        worker.enqueue(IoWorkerTask::PersistUnits(units));

        let PersistQueue::Fair(queue) = &worker.pending else {
            panic!("keyspace fairness is enabled");
        };
        let first = queue
            .keyspaces
            .get(&1)
            .unwrap()
            .tasks
            .front()
            .unwrap()
            .value
            .delivery;
        let second = queue
            .keyspaces
            .get(&2)
            .unwrap()
            .tasks
            .front()
            .unwrap()
            .value
            .delivery;

        // One receipt time is shared by the envelope, while each unit is
        // stamped when it is actually pushed, so a later unit cannot absorb an
        // earlier unit's expansion time into its pending wait.
        assert_eq!(first.received_at, second.received_at);
        let received_at = first.received_at.unwrap();
        let first_enqueued = first.enqueued_at.unwrap();
        let second_enqueued = second.enqueued_at.unwrap();
        assert!(first_enqueued >= received_at);
        assert!(second_enqueued >= first_enqueued);
    }

    #[test]
    fn test_throughput_queue_preserves_barrier_order() {
        let mut queue = ThroughputFairQueue::new(1, 100);
        queue.push(Some((1, 1)), 10, "before");
        queue.push(None, 0, "barrier");
        queue.push(Some((2, 2)), 1, "after");

        assert_eq!(queue.pop(None).unwrap(), ("before", false, 10, None));
        assert_eq!(queue.pop(None).unwrap(), ("barrier", true, 1, None));
        assert_eq!(queue.pop(None).unwrap(), ("after", false, 1, None));
    }

    #[test]
    fn test_barrier_wait_tracks_a_skipped_head_through_the_last_older_barrier() {
        let mut queue = ThroughputFairQueue::new(1, 1024);
        queue.push(Some((10, 1)), 100, "prime");
        assert_eq!(queue.pop(None).unwrap().0, "prime");
        queue.push(Some((10, 1)), 10, "older");
        queue.push(None, 1, "first-fence");
        queue.push(None, 1, "last-fence");
        queue.push(Some((20, 2)), 1, "victim");
        queue.push(Some((21, 2)), 1, "same-keyspace-successor");

        assert_eq!(queue.pop(None).unwrap(), ("older", false, 10, None));
        let started = queue.keyspaces[&2].tasks[0].blocked_since.unwrap();
        assert!(queue.keyspaces[&2].tasks[1].blocked_since.is_none());
        assert_eq!(queue.pop(None).unwrap(), ("first-fence", true, 1, None));
        queue.finish_barrier(started + Duration::from_millis(3));
        assert!(queue.keyspaces[&2].tasks[0].barrier_wait.is_none());

        assert_eq!(queue.pop(None).unwrap(), ("last-fence", true, 1, None));
        queue.finish_barrier(started + Duration::from_millis(5));
        assert_eq!(
            queue.pop(None).unwrap(),
            ("victim", false, 1, Some(Duration::from_millis(5)))
        );
        assert_eq!(
            queue.pop(None).unwrap(),
            ("same-keyspace-successor", false, 1, None)
        );
    }

    #[test]
    fn test_throughput_queue_bounds_idle_credit_and_keeps_oversize_debt() {
        let mut queue = ThroughputFairQueue::new(1, 10);
        queue.push(Some((1, 1)), 100, "large");
        assert_eq!(queue.pop(None).unwrap().0, "large");

        queue.push(Some((1, 1)), 1, "same-keyspace");
        queue.push(Some((2, 2)), 1, "new-keyspace");
        assert_eq!(queue.keyspaces[&1].throughput, 100);
        assert_eq!(queue.keyspaces[&2].throughput, 90);
        assert_eq!(queue.pop(None).unwrap().0, "new-keyspace");
    }

    #[test]
    fn test_throughput_queue_fences_repeated_peer_keyspace_changes() {
        let mut queue = ThroughputFairQueue::new(1, 10);
        queue.push(Some((7, 42)), 100, "prime");
        assert_eq!(queue.pop(None).unwrap().0, "prime");
        assert!(queue.pending_peers.is_empty());

        queue.push(Some((7, 42)), 1, "old");
        queue.push(Some((7, 44)), 1, "new");
        queue.push(Some((7, 42)), 1, "back");
        queue.push(None, 0, "unknown-owner");
        queue.push(Some((7, 44)), 1, "new-again");
        assert_eq!(queue.pending_peers[&7].units, 4);
        for (value, barrier) in [
            ("old", false),
            ("new", true),
            ("back", true),
            ("unknown-owner", true),
            ("new-again", true),
        ] {
            assert_eq!(queue.pop(None).unwrap(), (value, barrier, 1, None));
        }
        assert!(queue.pending_peers.is_empty());
        assert_eq!(queue.len, 0);

        // A fully drained peer needs neither ownership history nor a fence.
        queue.push(Some((7, 42)), 1, "after-drain");
        assert_eq!(queue.pop(None).unwrap(), ("after-drain", false, 1, None));
        assert!(queue.pending_peers.is_empty());
    }

    #[test]
    fn test_throughput_queue_preserves_dependencies_in_all_bounded_interleavings() {
        const UNITS: usize = 5;
        const ALPHABET: usize = 7; // Two peers, three keyspaces (including 0), or a barrier.

        fn interleavings(
            pushed: usize,
            popped: usize,
            plan: &mut [bool; UNITS * 2],
            plans: &mut Vec<[bool; UNITS * 2]>,
        ) {
            if popped == UNITS {
                plans.push(*plan);
                return;
            }
            let position = pushed + popped;
            if pushed < UNITS {
                plan[position] = true;
                interleavings(pushed + 1, popped, plan, plans);
            }
            if popped < pushed {
                plan[position] = false;
                interleavings(pushed, popped + 1, plan, plans);
            }
        }

        fn is_canonical_owners(owners: &[Option<(u64, u32)>; UNITS]) -> bool {
            let mut max_peer = 0_u64;
            let mut next_keyspace = 0_u32;
            for &(peer, keyspace) in owners.iter().flatten() {
                if peer > max_peer + 1 {
                    return false;
                }
                max_peer = max_peer.max(peer);
                if keyspace > next_keyspace {
                    return false;
                }
                if keyspace == next_keyspace {
                    next_keyspace += 1;
                }
            }
            true
        }

        let mut plans = Vec::new();
        interleavings(0, 0, &mut [false; UNITS * 2], &mut plans);
        assert_eq!(plans.len(), 42);
        let cost_patterns = [[0; UNITS], [1, 64, 4, 128, 0], [128, 4, 64, 1, 0]];
        let mut traces = 0;
        let mut observed_independent_reordering = false;
        let mut observed_refused_unit = false;
        let mut observed_oversized_unit = false;
        let mut observed_exact_fit = false;
        // Peer IDs and keyspace IDs are symmetric under relabeling (task sequence
        // numbers are strictly unique, so keyspace ID tie-breaking is never
        // reached). Testing only canonical owner sequences covers every
        // distinct interleaving equivalence class.
        let mut queue = ThroughputFairQueue::new(4, 8);
        let barrier_now = StdInstant::now();
        for mut encoded in 0..ALPHABET.pow(UNITS as u32) {
            let mut owners = [None; UNITS];
            for owner in &mut owners {
                let symbol = encoded % ALPHABET;
                encoded /= ALPHABET;
                if symbol < ALPHABET - 1 {
                    *owner = Some((1 + symbol as u64 / 3, symbol as u32 % 3));
                }
            }
            if !is_canonical_owners(&owners) {
                continue;
            }
            for costs in cost_patterns {
                for plan in &plans {
                    for limit in [0_u64, 4, 64, 128, u64::MAX] {
                        // Costs straddle both precharge and rejoin-credit thresholds.
                        // The oracle below uses only semantic predecessor relations;
                        // it does not reproduce ledger selection or migration fencing.
                        queue.reset_for_test();
                        let mut pushed = 0;
                        let mut batch_bytes = 0_u64;
                        let mut batch_units = 0;
                        let mut persisted = [false; UNITS];
                        for &push in plan {
                            if push {
                                queue.push(owners[pushed], costs[pushed], pushed);
                                pushed += 1;
                                continue;
                            }
                            let remaining = (batch_units > 0).then(|| limit - batch_bytes);
                            let queued = queue.len;
                            let selection = queue.pop(remaining);
                            let refused = selection.is_none();
                            let (selected, barrier, ..) = selection.unwrap_or_else(|| {
                                assert!(batch_units > 0);
                                assert_eq!(queue.len, queued);
                                observed_refused_unit = true;
                                batch_bytes = 0;
                                batch_units = 0;
                                queue.pop(None).unwrap()
                            });
                            if refused {
                                assert!(costs[selected] as u64 > remaining.unwrap());
                            }
                            batch_bytes += costs[selected] as u64;
                            batch_units += 1;
                            if batch_bytes > limit {
                                assert_eq!(batch_units, 1);
                                observed_oversized_unit = true;
                            }
                            observed_exact_fit |= batch_bytes == limit && limit > 0;
                            assert!(selected < pushed);
                            assert!(!persisted[selected], "duplicate selection");
                            for earlier in 0..selected {
                                let same_peer = owners[earlier].zip(owners[selected]).is_some_and(
                                    |((old_peer, _), (new_peer, _))| old_peer == new_peer,
                                );
                                if same_peer
                                    || owners[earlier].is_none()
                                    || owners[selected].is_none()
                                {
                                    assert!(
                                        persisted[earlier],
                                        "dependency {} -> {}; owners={:?}, costs={:?}, plan={:?}",
                                        earlier, selected, owners, costs, plan
                                    );
                                }
                            }
                            if owners[selected].is_none() {
                                assert!(barrier);
                            }
                            observed_independent_reordering |=
                                persisted[..selected].contains(&false);
                            persisted[selected] = true;
                            if barrier {
                                queue.finish_barrier(barrier_now);
                            }
                            if barrier || batch_bytes >= limit {
                                batch_bytes = 0;
                                batch_units = 0;
                            }
                        }
                        assert!(persisted.iter().all(|done| *done));
                        assert!(queue.pop(None).is_none());
                        assert!(queue.pending_peers.is_empty());
                        traces += 1;
                    }
                }
            }
        }
        assert_eq!(traces, 921_060);
        assert!(observed_refused_unit);
        assert!(observed_oversized_unit);
        assert!(observed_exact_fit);
        assert!(observed_independent_reordering);
    }

    #[test]
    fn test_memtable_switch_permission_respects_barriers_and_mvcc_accounting() {
        let mut entry = peer_migration_entry(2, false);
        entry.context = ProposalContext::INDEPENDENT_MEMTABLE_SWITCH.to_vec().into();
        for reason in [None, Some(BarrierReason::Flush)] {
            let mut batch = PersistBatch::new();
            batch.append_raft_log(10, 100, 1, &entry);
            if let Some(reason) = reason {
                batch.require_barrier(reason);
            }
            batch.record_ready(
                PersistReady {
                    io_metrics_role: None,
                    region_id: 100,
                    peer_id: 10,
                    keyspace_id: 1,
                    ready_number: 2,
                    check_merge_after_persist: false,
                    _commit_idx: 2,
                    raft_messages: vec![],
                },
                vec![],
            );
            let units = build_persist_units(batch, true).0;
            assert_eq!(units.len(), 1);
            let switch = &units[0];
            assert_eq!(switch.barrier_reason, reason);
            assert_eq!(switch.keyspace_id, reason.is_none().then_some(1));
            assert_eq!(fair_metrics::marked_ready_keyspaces(switch).count(), 0);
        }
    }

    #[test]
    fn test_live_batch_unclassified_metadata_cannot_borrow_log_permission() {
        for metadata_first in [false, true] {
            for merge_batches in [false, true] {
                let mut batch = PersistBatch::new();
                let add_metadata = |batch: &mut PersistBatch| {
                    if merge_batches {
                        let mut metadata = WriteBatch::new();
                        metadata.set_state(20, 200, 2, b"global", b"value");
                        batch.unclassified_writes().merge_write_batch(metadata);
                    } else {
                        batch
                            .unclassified_writes()
                            .set_state(20, 200, 2, b"global", b"value");
                    }
                };
                if metadata_first {
                    add_metadata(&mut batch);
                }
                batch.append_raft_log(10, 100, 1, &peer_migration_entry(1, false));
                if !metadata_first {
                    add_metadata(&mut batch);
                }
                batch.record_ready(
                    PersistReady {
                        region_id: 100,
                        peer_id: 10,
                        keyspace_id: 1,
                        ready_number: 1,
                        check_merge_after_persist: false,
                        _commit_idx: 1,
                        raft_messages: vec![],
                        io_metrics_role: None,
                    },
                    vec![TimeTracker::default()],
                );
                let units = build_persist_units(batch, true).0;
                assert_eq!(units.len(), 1);
                assert_eq!(units[0].peer_id, None);
                assert_eq!(units[0].keyspace_id, None);
                assert_eq!(
                    units[0].raft_wb.get_state(20, b"global"),
                    Some(&b"value"[..])
                );
                assert_eq!(units[0].readies.len(), 1);
                assert_eq!(units[0].raft_wb_entry_trackers[0].len(), 1);
                units[0]
                    .raft_wb
                    .read_peer_logs(10, |logs| assert_eq!(logs.len(), 1));
            }
        }
    }

    #[test]
    fn test_live_batch_metadata_only_with_known_ownership_is_barrier() {
        let mut batch = PersistBatch::new();
        batch
            .unclassified_writes()
            .set_state(10, 100, 1, b"shared", b"left");
        batch
            .unclassified_writes()
            .set_state(20, 200, 2, b"shared", b"right");
        let units = build_persist_units(batch, true).0;
        assert_eq!(units.len(), 1);
        assert_eq!(units[0].peer_id, None);
        assert_eq!(units[0].raft_wb.len(), 2);
        assert_eq!(
            units[0].raft_wb.get_state(10, b"shared"),
            Some(&b"left"[..])
        );
        assert_eq!(
            units[0].raft_wb.get_state(20, b"shared"),
            Some(&b"right"[..])
        );
    }

    #[test]
    fn test_io_worker_unclassified_metadata_barrier_delimits_wal_batches() {
        assert_io_worker_metadata_barrier_batch_boundary(true);
    }

    #[test]
    fn test_io_worker_persists_nonfitting_barrier_in_separate_wal_batch() {
        assert_io_worker_metadata_barrier_batch_boundary(false);
    }

    #[test]
    fn test_io_worker_byte_limit_preserves_oversized_units_and_barriers_on_shutdown() {
        use crate::store::tests::{MockTransport, new_test_engines};

        const LIMIT: usize = 512 * 1024;
        for send_stop in [false, true] {
            let (engines, dir) = new_test_engines();
            let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
            let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
            let (mut worker, sender) = IoWorker::new(
                engines.raft.clone(),
                RaftRouter::new(peer_sender, store_sender),
                Box::new(MockTransport::new()),
                LIMIT,
                Duration::ZERO,
                0,
                false,
                Arc::new(AtomicU64::new(0)),
                true,
            );
            let (epoch, _) = engines.raft.get_epoch_offset();
            let mut expected_entries = Vec::new();

            // Small writes cross the batch limit, followed by a Ready-only
            // unit and an indivisible oversized write across five keyspaces.
            for (peer, keyspace, payload_bytes) in [
                (10, 0, 200 * 1024),
                (20, 1, 200 * 1024),
                (30, 2, 200 * 1024),
                (40, 3, 0),
                (50, 4, 1024 * 1024),
            ] {
                let entries = if payload_bytes == 0 {
                    vec![]
                } else {
                    let mut entry = peer_migration_entry(1, false);
                    entry.data = vec![peer as u8; payload_bytes].into();
                    expected_entries.push((peer, entry.clone()));
                    vec![entry]
                };
                let units = peer_migration_units(
                    &engines.raft,
                    peer,
                    peer * 10,
                    keyspace,
                    entries,
                    Some(1),
                    true,
                );
                sender
                    .send(Some(IoWorkerTask::PersistUnits(units)))
                    .unwrap();
            }

            // An oversized cross-peer barrier must remain one durable batch.
            let mut barrier = PersistBatch::new();
            for (peer, keyspace) in [(70, 0), (80, 1)] {
                barrier.unclassified_writes().set_state(
                    peer,
                    peer * 10,
                    keyspace,
                    b"atomic",
                    &vec![peer as u8; 400 * 1024],
                );
            }
            engines.raft.apply(&barrier);
            sender
                .send(Some(IoWorkerTask::PersistUnits(build_persist_units(
                    barrier, true,
                ))))
                .unwrap();
            let mut tail = peer_migration_entry(1, false);
            tail.data = vec![60; 200 * 1024].into();
            expected_entries.push((60, tail.clone()));
            sender
                .send(Some(IoWorkerTask::PersistUnits(peer_migration_units(
                    &engines.raft,
                    60,
                    600,
                    0,
                    vec![tail],
                    Some(1),
                    true,
                ))))
                .unwrap();
            if send_stop {
                sender.send(None).unwrap();
            }
            drop(sender);
            worker.run();
            assert_eq!(worker.pending.len(), 0);
            let mut notified = Vec::new();
            while let Ok((_, message)) = peer_receiver.try_recv() {
                let PeerMsg::Persisted(ready) = *message else {
                    panic!("unexpected IO worker notification");
                };
                notified.push(ready.peer_id);
            }
            assert_eq!(notified, [10, 20, 30, 40, 50, 60]);

            // Read the physical WAL before reopen so live engine state cannot
            // conceal an oversized co-batch or a partially persisted barrier.
            let raft_dir = engines.raft.dir.clone();
            let mut cfg = rfengine::RfEngineConfig::default();
            cfg.wal_sync_dir = engines
                .raft
                .wal_sync_dir
                .as_ref()
                .unwrap()
                .display()
                .to_string();
            assert_eq!(engines.raft.get_epoch_offset().0, epoch);
            drop(worker);
            engines.kv.close();
            engines.raft.stop_worker(false);
            drop(engines);
            let wal_file = std::path::Path::new(&cfg.wal_sync_dir)
                .join(format!("{}.wal", epoch as usize % cfg.epoch_rotate_len));
            let mut iterator = rfengine::iterator::WalIterator::new_from_reader(
                std::io::BufReader::new(std::fs::File::open(wal_file).unwrap()),
                epoch,
                0,
            );
            let mut batches = Vec::new();
            iterator
                .iterate_write_batch(|batch| {
                    let mut peers: Vec<_> = batch.get_region_peer_map().into_values().collect();
                    peers.sort_unstable();
                    // Engine bootstrap records predate this workload.
                    if peers.iter().all(|&peer| peer < 10) {
                        return;
                    }
                    if batch.estimated_size() > LIMIT {
                        assert!(peers == [50] || peers == [70, 80]);
                    }
                    batches.push(peers);
                })
                .unwrap();
            assert_eq!(
                batches,
                [vec![10, 20], vec![30], vec![50], vec![70, 80], vec![60]]
            );
            let reopened =
                rfengine::RfEngine::open(&raft_dir, &cfg, Some(dir.path()), None).unwrap();
            for (peer, entry) in expected_entries {
                assert_eq!(reopened.get_raft_entry(peer, 1), Some(entry));
            }
            for peer in [70, 80] {
                assert_eq!(
                    reopened.get_state(peer, b"atomic").unwrap().as_ref(),
                    vec![peer as u8; 400 * 1024]
                );
            }
            reopened.stop_worker(false);
        }
    }

    fn assert_io_worker_metadata_barrier_batch_boundary(barrier_fits: bool) {
        use crate::store::tests::{MockTransport, new_test_engines};

        let (engines, dir) = new_test_engines();
        let (epoch, _) = engines.raft.get_epoch_offset();
        let mut before = PersistBatch::new();
        before.append_raft_log(10, 100, 1, &peer_migration_entry(1, false));
        let mut barrier = PersistBatch::new();
        barrier
            .unclassified_writes()
            .set_state(20, 200, 2, b"cross-peer", b"left");
        barrier
            .unclassified_writes()
            .set_state(30, 300, 3, b"cross-peer", b"right");
        let mut after = PersistBatch::new();
        after.append_raft_log(40, 400, 4, &peer_migration_entry(1, false));
        let units = [before, barrier, after].map(|batch| {
            engines.raft.apply(&batch);
            build_persist_units(batch, true)
        });
        let combined_size =
            units[0].0[0].raft_wb.estimated_size() + units[1].0[0].raft_wb.estimated_size();
        let max_batch_size = if barrier_fits {
            combined_size
        } else {
            combined_size - 1
        };
        let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let (mut worker, sender) = IoWorker::new(
            engines.raft.clone(),
            RaftRouter::new(peer_sender, store_sender),
            Box::new(MockTransport::new()),
            max_batch_size,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
            true,
        );
        for units in units {
            sender
                .send(Some(IoWorkerTask::PersistUnits(units)))
                .unwrap();
        }
        sender.send(None).unwrap();
        worker.run();
        let raft_dir = engines.raft.dir.clone();
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.wal_sync_dir = engines
            .raft
            .wal_sync_dir
            .as_ref()
            .unwrap()
            .display()
            .to_string();
        assert_eq!(engines.raft.get_epoch_offset().0, epoch);
        drop(worker);
        engines.kv.close();
        engines.raft.stop_worker(false);
        drop(engines);
        let wal_file = std::path::Path::new(&cfg.wal_sync_dir)
            .join(format!("{}.wal", epoch as usize % cfg.epoch_rotate_len));
        let mut iterator = rfengine::iterator::WalIterator::new_from_reader(
            std::io::BufReader::new(std::fs::File::open(wal_file).unwrap()),
            epoch,
            0,
        );
        let mut batches = Vec::new();
        iterator
            .iterate_write_batch(|batch| {
                let mut before = false;
                let mut after = false;
                batch.read_peer_logs(10, |logs| before = !logs.is_empty());
                batch.read_peer_logs(40, |logs| after = !logs.is_empty());
                let left = batch.get_state(20, b"cross-peer").is_some();
                let right = batch.get_state(30, b"cross-peer").is_some();
                if before || after || left || right {
                    batches.push((before, left, right, after));
                }
            })
            .unwrap();
        // The predecessor shares the barrier's persist only when both fit.
        // Both metadata participants stay together, before the successor.
        if barrier_fits {
            assert_eq!(
                batches,
                [(true, true, true, false), (false, false, false, true)]
            );
        } else {
            assert_eq!(
                batches,
                [
                    (true, false, false, false),
                    (false, true, true, false),
                    (false, false, false, true)
                ]
            );
        }
        let reopened = rfengine::RfEngine::open(&raft_dir, &cfg, Some(dir.path()), None).unwrap();
        assert_eq!(
            reopened.get_raft_entry(10, 1),
            Some(peer_migration_entry(1, false))
        );
        assert_eq!(
            reopened.get_raft_entry(40, 1),
            Some(peer_migration_entry(1, false))
        );
        assert_eq!(
            reopened.get_state(20, b"cross-peer").as_deref(),
            Some(&b"left"[..])
        );
        assert_eq!(
            reopened.get_state(30, b"cross-peer").as_deref(),
            Some(&b"right"[..])
        );
        reopened.stop_worker(false);
    }

    #[test]
    fn test_build_persist_units_retains_peer_for_ready_only_and_write_only_work() {
        for ready_only in [false, true] {
            let mut batch = WriteBatch::new();
            let mut readies = Vec::new();
            if ready_only {
                readies.push(PersistReady {
                    region_id: 100,
                    peer_id: 10,
                    keyspace_id: 42,
                    ready_number: 1,
                    check_merge_after_persist: false,
                    _commit_idx: 0,
                    raft_messages: vec![],
                    io_metrics_role: None,
                });
            } else {
                batch.append_raft_log(
                    10,
                    100,
                    42,
                    &raft_proto::eraftpb::Entry {
                        index: 1,
                        term: 1,
                        context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                        ..Default::default()
                    },
                );
            }
            let trackers = vec![vec![]; readies.len()];
            let units = build_envelope_units(
                PersistUnit {
                    barrier_reason: None,
                    keyspace_id: None,
                    peer_id: None,
                    mvcc_entries: 0,
                    readies,
                    raft_wb: batch,
                    remove_dependents: vec![],
                    raft_wb_entry_trackers: trackers,
                    send_time: Instant::now(),
                    delivery: DeliveryTiming::default(),
                    metric_keyspace: None,
                    io_sample: None,
                },
                true,
                None,
                &[],
            );
            assert_eq!(units.len(), 1);
            assert_eq!(units[0].peer_id, Some(10));
            assert_eq!(units[0].keyspace_id, Some(42));
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum MigrationUnitContents {
        LogsAndReady,
        ReadyOnly,
        WriteBatchOnly,
    }

    fn peer_migration_units(
        engine: &rfengine::RfEngine,
        peer_id: u64,
        region_id: u64,
        keyspace_id: u32,
        entries: Vec<raft_proto::eraftpb::Entry>,
        ready_number: Option<u64>,
        fairness_enabled: bool,
    ) -> PersistUnits {
        let commit_index = entries.last().map_or(0, |entry| entry.index);
        let mut batch = PersistBatch::new();
        for entry in entries {
            batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
        }
        if let Some(ready_number) = ready_number {
            batch.record_ready(
                PersistReady {
                    region_id,
                    peer_id,
                    keyspace_id,
                    ready_number,
                    check_merge_after_persist: false,
                    _commit_idx: commit_index,
                    raft_messages: vec![],
                    io_metrics_role: None,
                },
                vec![],
            );
        }
        engine.apply(&batch);
        build_persist_units(batch, fairness_enabled)
    }

    fn peer_migration_entry(
        index: u64,
        persisted_before_worker: bool,
    ) -> raft_proto::eraftpb::Entry {
        let prefix = if persisted_before_worker {
            "persisted"
        } else {
            "pending"
        };
        raft_proto::eraftpb::Entry {
            index,
            term: 1,
            context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
            data: format!("{prefix}-{index}").into_bytes().into(),
            ..Default::default()
        }
    }

    fn assert_io_worker_preserves_peer_order_across_keyspaces(
        max_batch_size: usize,
        fairness_enabled: bool,
    ) {
        use crate::store::tests::{MockTransport, new_test_engines};

        const PEER_ID: u64 = 10;
        const REGION_ID: u64 = 100;
        const FIRST_PENDING_INDEX: u64 = 100;
        const LAST_INDEX: u64 = 111;

        for (old_contents, new_contents) in [
            (
                MigrationUnitContents::LogsAndReady,
                MigrationUnitContents::LogsAndReady,
            ),
            (
                MigrationUnitContents::ReadyOnly,
                MigrationUnitContents::LogsAndReady,
            ),
            (
                MigrationUnitContents::WriteBatchOnly,
                MigrationUnitContents::LogsAndReady,
            ),
            (
                MigrationUnitContents::LogsAndReady,
                MigrationUnitContents::ReadyOnly,
            ),
            (
                MigrationUnitContents::LogsAndReady,
                MigrationUnitContents::WriteBatchOnly,
            ),
        ] {
            let (engines, tmp_dir) = new_test_engines();
            let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
            let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
            let (mut worker, sender) = IoWorker::new(
                engines.raft.clone(),
                RaftRouter::new(peer_sender, store_sender),
                Box::new(MockTransport::new()),
                max_batch_size,
                Duration::ZERO,
                0,
                false,
                Arc::new(AtomicU64::new(0)),
                fairness_enabled,
            );
            assert_eq!(worker.batch_observer.is_some(), fairness_enabled);
            assert_eq!(
                engines.raft.raft_io_batch_observer().is_some(),
                fairness_enabled
            );

            // Start from genuinely durable logs. A reversed append after a gap must
            // not be allowed to erase this prefix during WAL replay.
            let persisted_end = if old_contents == MigrationUnitContents::ReadyOnly {
                LAST_INDEX - 1
            } else {
                FIRST_PENDING_INDEX - 1
            };
            let mut persisted = WriteBatch::new();
            for index in 1..=persisted_end {
                persisted.append_raft_log(
                    PEER_ID,
                    REGION_ID,
                    42,
                    &peer_migration_entry(index, true),
                );
            }
            engines.raft.write(persisted).unwrap();
            let (wal_epoch, _) = engines.raft.get_epoch_offset();

            // Charge KS42 through the real worker, without seeding private ledger
            // state. All envelopes are queued before run(), so both keyspaces are
            // admitted before this earlier unit raises KS42's throughput charge.
            let primer = raft_proto::eraftpb::Entry {
                index: 1,
                term: 1,
                context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                data: vec![b'd'; 2 * 1024 * 1024].into(),
                ..Default::default()
            };
            let prime_units = peer_migration_units(
                &engines.raft,
                90,
                900,
                42,
                vec![primer],
                Some(1),
                fairness_enabled,
            );
            sender
                .send(Some(IoWorkerTask::PersistUnits(prime_units)))
                .unwrap();

            let old_end = if new_contents == MigrationUnitContents::ReadyOnly {
                LAST_INDEX + 1
            } else {
                LAST_INDEX
            };
            let old_indexes: Vec<_> = if old_contents == MigrationUnitContents::ReadyOnly {
                vec![]
            } else {
                (FIRST_PENDING_INDEX..old_end).collect()
            };
            let new_indexes: Vec<_> = if new_contents == MigrationUnitContents::ReadyOnly {
                vec![]
            } else {
                vec![LAST_INDEX]
            };
            let old_ready = (old_contents != MigrationUnitContents::WriteBatchOnly).then_some(100);
            let new_ready = (new_contents != MigrationUnitContents::WriteBatchOnly).then_some(111);
            let old_units = peer_migration_units(
                &engines.raft,
                PEER_ID,
                REGION_ID,
                42,
                old_indexes
                    .iter()
                    .map(|&index| peer_migration_entry(index, false))
                    .collect(),
                old_ready,
                fairness_enabled,
            );
            let new_units = peer_migration_units(
                &engines.raft,
                PEER_ID,
                REGION_ID,
                44,
                new_indexes
                    .iter()
                    .map(|&index| peer_migration_entry(index, false))
                    .collect(),
                new_ready,
                fairness_enabled,
            );
            sender
                .send(Some(IoWorkerTask::PersistUnits(old_units)))
                .unwrap();
            sender
                .send(Some(IoWorkerTask::PersistUnits(new_units)))
                .unwrap();
            sender.send(None).unwrap();

            worker.run();
            let mut notifications = Vec::new();
            while let Ok((region_id, message)) = peer_receiver.try_recv() {
                let PeerMsg::Persisted(ready) = *message else {
                    panic!("unexpected IO worker notification");
                };
                if ready.peer_id == PEER_ID {
                    assert_eq!(region_id, REGION_ID);
                    notifications.push((ready.keyspace_id, ready.ready_number));
                }
            }

            // The live rfengine view was applied in producer order before enqueue;
            // only a real reopen can reveal an out-of-order durable append.
            let (end_epoch, _) = engines.raft.get_epoch_offset();
            let mut cfg = rfengine::RfEngineConfig::default();
            cfg.wal_sync_dir = engines
                .raft
                .wal_sync_dir
                .as_ref()
                .unwrap()
                .display()
                .to_string();
            let raft_dir = engines.raft.dir.clone();
            drop(worker);
            engines.kv.close();
            engines.raft.stop_worker(false);
            drop(engines);
            // Observe actual physical WAL batches, rather than assuming the target
            // caused a flush. Seed entries have a distinct payload marker.
            assert_eq!(end_epoch, wal_epoch);
            let wal_file = std::path::Path::new(&cfg.wal_sync_dir)
                .join(format!("{}.wal", wal_epoch as usize % cfg.epoch_rotate_len));
            let mut iterator = rfengine::iterator::WalIterator::new_from_reader(
                std::io::BufReader::new(std::fs::File::open(wal_file).unwrap()),
                wal_epoch,
                0,
            );
            let mut pending_batches = Vec::new();
            iterator
                .iterate_write_batch(|batch| {
                    batch.read_peer_logs(PEER_ID, |logs| {
                        let indexes: Vec<_> = logs
                            .iter()
                            .filter(|entry| entry.data.starts_with(b"pending-"))
                            .map(|entry| entry.index)
                            .collect();
                        if !indexes.is_empty() {
                            pending_batches.push(indexes);
                        }
                    });
                })
                .unwrap();

            let reopened =
                rfengine::RfEngine::open(&raft_dir, &cfg, Some(tmp_dir.path()), None).unwrap();
            for index in 1..=LAST_INDEX {
                let expected = peer_migration_entry(index, index <= persisted_end);
                let actual = reopened.get_raft_entry(PEER_ID, index).unwrap_or_else(|| {
                    panic!(
                        "lost peer log {} for migration {:?} -> {:?}",
                        index, old_contents, new_contents
                    )
                });
                assert_eq!(
                    actual, expected,
                    "migration {:?} -> {:?}",
                    old_contents, new_contents
                );
            }
            assert_eq!(
                reopened.get_region_peer_map().get(&REGION_ID),
                Some(&PEER_ID)
            );

            let expected_notifications: Vec<_> = old_ready
                .into_iter()
                .map(|number| (42, number))
                .chain(new_ready.into_iter().map(|number| (44, number)))
                .collect();
            assert_eq!(
                notifications, expected_notifications,
                "migration {:?} -> {:?}",
                old_contents, new_contents
            );
            let expected_batches = if max_batch_size == usize::MAX {
                vec![
                    old_indexes
                        .into_iter()
                        .chain(new_indexes)
                        .collect::<Vec<_>>(),
                ]
            } else {
                vec![old_indexes, new_indexes]
                    .into_iter()
                    .filter(|indexes| !indexes.is_empty())
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                pending_batches, expected_batches,
                "migration {:?} -> {:?}",
                old_contents, new_contents
            );
            reopened.stop_worker(false);
        }
    }

    #[test]
    fn test_io_worker_preserves_peer_order_across_keyspaces_in_one_persist_batch() {
        assert_io_worker_preserves_peer_order_across_keyspaces(usize::MAX, true);
    }

    #[test]
    fn test_io_worker_preserves_peer_order_across_keyspaces_in_separate_persist_batches() {
        assert_io_worker_preserves_peer_order_across_keyspaces(1, true);
    }

    #[test]
    fn test_io_worker_fifo_preserves_peer_order_across_keyspaces() {
        assert_io_worker_preserves_peer_order_across_keyspaces(usize::MAX, false);
        assert_io_worker_preserves_peer_order_across_keyspaces(1, false);
    }

    #[test]
    fn test_io_worker_recovers_log_rewrites_truncation_and_metadata_across_keyspaces() {
        use crate::store::tests::{MockTransport, new_test_engines};

        for (fairness_enabled, max_batch_size) in [
            (false, 1),
            (false, usize::MAX),
            (true, 1),
            (true, usize::MAX),
        ] {
            let (engines, dir) = new_test_engines();
            let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
            let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
            let (mut worker, sender) = IoWorker::new(
                engines.raft.clone(),
                RaftRouter::new(peer_sender, store_sender),
                Box::new(MockTransport::new()),
                max_batch_size,
                Duration::ZERO,
                0,
                false,
                Arc::new(AtomicU64::new(0)),
                fairness_enabled,
            );
            let mut seed = WriteBatch::new();
            for index in 1..=5 {
                seed.append_raft_log(10, 100, 42, &peer_migration_entry(index, true));
            }
            engines.raft.write(seed).unwrap();
            let prime = peer_migration_units(
                &engines.raft,
                90,
                900,
                42,
                vec![raft_proto::eraftpb::Entry {
                    index: 1,
                    term: 1,
                    context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                    data: vec![b'd'; 2 * 1024 * 1024].into(),
                    ..Default::default()
                }],
                Some(1),
                fairness_enabled,
            );
            sender
                .send(Some(IoWorkerTask::PersistUnits(prime)))
                .unwrap();

            // An overwrite of an uncommitted suffix and a later snapshot-like
            // truncation are legitimate per-peer operations, not append-only IO.
            for (number, keyspace_id, truncate, term, indexes) in [
                (1u64, 42u32, None, 1, vec![6, 7]),
                (2, 44, None, 2, vec![6]),
                (3, 42, Some(4), 2, vec![7]),
                (4, 0, Some(9), 3, vec![10]),
                (5, 42, None, 3, vec![11]),
            ] {
                let mut batch = PersistBatch::new();
                let raft_wb = batch.unclassified_writes();
                if let Some(index) = truncate {
                    raft_wb.truncate_raft_log(10, 100, keyspace_id, index);
                }
                for index in indexes {
                    let mut entry = peer_migration_entry(index, false);
                    entry.term = term;
                    raft_wb.append_raft_log(10, 100, keyspace_id, &entry);
                }
                raft_wb.set_state(10, 100, keyspace_id, b"last-unit", &number.to_le_bytes());
                raft_wb.set_state(
                    10,
                    100,
                    keyspace_id,
                    format!("seen-{number}").as_bytes(),
                    &number.to_le_bytes(),
                );
                let mut state = kvproto::raft_serverpb::RegionLocalState::default();
                state.mut_region().set_id(100);
                if keyspace_id != 0 {
                    state.mut_region().set_start_key(
                        txn_types::Key::from_raw(&api_version::ApiV2::get_txn_keyspace_prefix(
                            keyspace_id,
                        ))
                        .into_encoded(),
                    );
                }
                // Region metadata makes keyspace 0 known rather than unknown.
                crate::store::write_peer_state(
                    raft_wb,
                    10,
                    state.get_region(),
                    kvproto::raft_serverpb::PeerState::Normal,
                    None,
                );
                batch.record_ready(
                    PersistReady {
                        region_id: 100,
                        peer_id: 10,
                        keyspace_id,
                        ready_number: number,
                        check_merge_after_persist: false,
                        _commit_idx: 0,
                        raft_messages: vec![],
                        io_metrics_role: None,
                    },
                    vec![],
                );
                engines.raft.apply(&batch);
                let units = build_persist_units(batch, fairness_enabled);
                assert_eq!(units.0[0].keyspace_id, None);
                sender
                    .send(Some(IoWorkerTask::PersistUnits(units)))
                    .unwrap();
            }
            sender.send(None).unwrap();
            worker.run();
            let mut notifications = Vec::new();
            while let Ok((_, message)) = peer_receiver.try_recv() {
                if let PeerMsg::Persisted(ready) = *message {
                    if ready.peer_id == 10 {
                        notifications.push(ready.ready_number);
                    }
                }
            }
            assert_eq!(notifications, [1, 2, 3, 4, 5]);

            let mut cfg = rfengine::RfEngineConfig::default();
            cfg.wal_sync_dir = engines
                .raft
                .wal_sync_dir
                .as_ref()
                .unwrap()
                .display()
                .to_string();
            let raft_dir = engines.raft.dir.clone();
            drop(worker);
            engines.kv.close();
            engines.raft.stop_worker(false);
            drop(engines);
            let reopened =
                rfengine::RfEngine::open(&raft_dir, &cfg, Some(dir.path()), None).unwrap();
            for index in 1..=9 {
                assert!(reopened.get_raft_entry(10, index).is_none());
            }
            for index in [10, 11] {
                let mut expected = peer_migration_entry(index, false);
                expected.term = 3;
                assert_eq!(reopened.get_raft_entry(10, index), Some(expected));
            }
            assert_eq!(
                reopened.get_state(10, b"last-unit").as_deref(),
                Some(&5u64.to_le_bytes()[..])
            );
            for number in 1u64..=5 {
                assert_eq!(
                    reopened
                        .get_state(10, format!("seen-{number}").as_bytes())
                        .as_deref(),
                    Some(&number.to_le_bytes()[..])
                );
            }
            assert_eq!(
                crate::store::load_last_peer_state(&reopened, 10)
                    .unwrap()
                    .get_region()
                    .start_key,
                txn_types::Key::from_raw(&api_version::ApiV2::get_txn_keyspace_prefix(42))
                    .into_encoded()
            );
            assert_eq!(
                reopened.get_raft_entry(90, 1).unwrap().data.len(),
                2 * 1024 * 1024
            );
            reopened.stop_worker(false);
        }
    }

    fn assert_io_worker_drains_persist_units(
        keyspace_fairness: bool,
        send_stop: bool,
        max_batch_size: usize,
    ) {
        use crate::store::tests::{MockTransport, new_test_engines};

        let (engines, tmp_dir) = new_test_engines();
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        let persist_progress = Arc::new(AtomicU64::new(0));
        let (mut worker, sender) = IoWorker::new(
            engines.raft.clone(),
            router,
            Box::new(MockTransport::new()),
            max_batch_size,
            Duration::ZERO,
            0,
            false,
            persist_progress.clone(),
            keyspace_fairness,
        );
        let expected = [
            (10, 100, 1, 1),
            (10, 100, 1, 2),
            (20, 200, 2, 1),
            (10, 100, 1, 3),
            (20, 200, 2, 2),
        ];

        // Use production unit construction: FIFO envelopes remain unattributed
        // barriers.
        for group in expected.chunks(3) {
            let mut batch = PersistBatch::new();
            for &(peer_id, region_id, keyspace_id, index) in group {
                let entry = raft_proto::eraftpb::Entry {
                    index,
                    term: 1,
                    context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                    data: format!("peer-{peer_id}-entry-{index}").into_bytes().into(),
                    ..Default::default()
                };
                batch.append_raft_log(peer_id, region_id, keyspace_id, &entry);
                batch.record_ready(
                    PersistReady {
                        region_id,
                        peer_id,
                        keyspace_id,
                        ready_number: index,
                        check_merge_after_persist: false,
                        _commit_idx: index,
                        raft_messages: vec![],
                        io_metrics_role: None,
                    },
                    vec![],
                );
            }
            engines.raft.apply(&batch);
            let units = build_persist_units(batch, keyspace_fairness);
            sender
                .send(Some(IoWorkerTask::PersistUnits(units)))
                .unwrap();
        }
        if send_stop {
            sender.send(None).unwrap();
        } else {
            drop(sender);
        }

        // The real worker must notify every accepted Ready before either shutdown path
        // exits.
        worker.run();
        assert!(persist_progress.load(Ordering::Relaxed) > 0);
        let mut notified = Vec::new();
        while let Ok((region_id, message)) = peer_receiver.try_recv() {
            let PeerMsg::Persisted(ready) = *message else {
                panic!("unexpected peer message from IO worker");
            };
            notified.push((ready.peer_id, region_id, ready.ready_number));
        }
        let expected_notifications: Vec<_> = expected
            .iter()
            .map(|&(peer_id, region_id, _, index)| (peer_id, region_id, index))
            .collect();
        assert_eq!(notified.len(), expected_notifications.len());
        for peer_id in [10, 20] {
            let actual: Vec<_> = notified.iter().filter(|ready| ready.0 == peer_id).collect();
            let expected: Vec<_> = expected_notifications
                .iter()
                .filter(|ready| ready.0 == peer_id)
                .collect();
            assert_eq!(actual, expected);
        }
        if !keyspace_fairness {
            assert_eq!(notified, expected_notifications);
        }

        // Reopen the WAL so prior in-memory apply cannot hide a lost persist operation.
        let raft_dir = engines.raft.dir.clone();
        let mut cfg = rfengine::RfEngineConfig::default();
        cfg.wal_sync_dir = engines
            .raft
            .wal_sync_dir
            .as_ref()
            .unwrap()
            .display()
            .to_string();
        drop(worker);
        engines.kv.close();
        engines.raft.stop_worker(false);
        drop(engines);
        let reopened =
            rfengine::RfEngine::open(&raft_dir, &cfg, Some(tmp_dir.path()), None).unwrap();
        for (peer_id, region_id, _, index) in expected {
            let entry = reopened.get_raft_entry(peer_id, index).unwrap();
            assert_eq!(entry.term, 1);
            assert_eq!(entry.index, index);
            assert_eq!(
                entry.data.as_ref(),
                format!("peer-{peer_id}-entry-{index}").as_bytes()
            );
            assert_eq!(
                reopened.get_region_peer_map().get(&region_id),
                Some(&peer_id)
            );
        }
    }

    #[test]
    fn test_io_worker_stop_drains_queued_persist_units() {
        for keyspace_fairness in [false, true] {
            assert_io_worker_drains_persist_units(keyspace_fairness, true, usize::MAX);
        }
    }

    #[test]
    fn test_io_worker_disconnect_drains_multiple_persist_batches() {
        for keyspace_fairness in [false, true] {
            assert_io_worker_drains_persist_units(keyspace_fairness, false, 1);
        }
    }

    #[test]
    fn test_persist_states_submits_deferred_removal_without_writes() {
        let (mut worker, _peer, _tmp_dir) = new_test_worker();
        let ctx = &mut worker.ctx.raft_ctx;
        ctx.cfg.io_worker_keyspace_fairness = true;
        let release = DependencyRelease::test_release(100, 200);
        ctx.defer_remove_dependent(release);
        let (sender, receiver) = tikv_util::mpsc::unbounded();

        persist_states(ctx, &sender);
        let Some(IoWorkerTask::PersistUnits(units)) = receiver.try_recv().unwrap() else {
            panic!("expected a dependency-removal fence");
        };
        assert_eq!(units.0.len(), 1);
        assert_eq!(units.0[0].keyspace_id, None);
        assert!(units.0[0].raft_wb.is_empty());
        assert_eq!(units.0[0].remove_dependents, [release]);
        assert!(!ctx.persist.has_work());
        assert!(!ctx.persist.is_barrier());

        persist_states(ctx, &sender);
        assert!(receiver.try_recv().is_err());
    }

    #[test]
    fn test_io_worker_stale_flush_release_preserves_resplit_self_dependency() {
        use crate::store::recovery_dependency::RecoveryDependency;

        const REGION: u64 = 100;
        let flush_release = |parent_version| {
            let mut meta = kvenginepb::ChangeSet::default();
            meta.set_shard_id(REGION);
            meta.set_shard_ver(parent_version + 1);
            meta.mut_parent().set_shard_id(REGION);
            meta.mut_parent().set_shard_ver(parent_version);
            DependencyRelease::new(
                RecoveryDependency::from_change_set(&meta).unwrap(),
                "initial_flush",
            )
        };
        let first = flush_release(7);
        let second = flush_release(8);
        for fairness in [false, true] {
            let (mut worker, _peer, _dir) = new_test_worker();
            let ctx = &mut worker.ctx.raft_ctx;
            ctx.cfg.io_worker_keyspace_fairness = fairness;
            let raft = ctx.global.engines.raft.clone();
            let (mut io, sender) = IoWorker::new(
                raft.clone(),
                ctx.global.router.clone(),
                ctx.global.trans.clone(),
                usize::MAX,
                Duration::ZERO,
                0,
                false,
                ctx.global.last_raft_append_success_at_millis.clone(),
                fairness,
            );
            // A stop marker lets the real worker finish exactly the submitted work.
            let mut drain = || {
                sender.send(None).unwrap();
                io.run();
            };

            // Leave the first flush in the IO channel until the resplit replaces its edge.
            assert!(raft.add_dependent(first.edge.split_dependency()));
            ctx.defer_remove_dependent(first);
            persist_states(ctx, &sender);
            assert!(raft.add_dependent(second.edge.split_dependency()));
            drain();
            assert_eq!(raft.dependent_version(REGION, REGION), Some(8));

            // The matching flush must release that same edge through the same IO path.
            ctx.defer_remove_dependent(second);
            persist_states(ctx, &sender);
            drain();
            assert_eq!(raft.dependent_version(REGION, REGION), None);
        }
    }

    #[test]
    fn test_io_worker_refreshes_fair_metrics_once_per_drained_batch() {
        use crate::store::tests::{MockTransport, new_test_engines};

        const ENVELOPE_COUNT: u64 = 4096;
        let (engines, _tmp_dir) = new_test_engines();
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let progress = Arc::new(AtomicU64::new(0));
        let (mut worker, sender) = IoWorker::new(
            engines.raft.clone(),
            RaftRouter::new(peer_sender, store_sender),
            Box::new(MockTransport::new()),
            usize::MAX,
            Duration::ZERO,
            0,
            false,
            progress.clone(),
            true,
        );

        // Ready-only envelopes keep this regression independent of disk speed
        // and allow the worker to drain all input in one scheduling round.
        for ready_number in 1..=ENVELOPE_COUNT {
            let mut batch = PersistBatch::new();
            batch.record_ready(
                PersistReady {
                    region_id: 100,
                    peer_id: 10,
                    keyspace_id: 42,
                    ready_number,
                    check_merge_after_persist: false,
                    _commit_idx: 0,
                    raft_messages: vec![],
                    io_metrics_role: None,
                },
                vec![],
            );
            sender
                .send(Some(IoWorkerTask::PersistUnits(build_persist_units(
                    batch, true,
                ))))
                .unwrap();
        }
        sender.send(None).unwrap();
        worker.run();

        // Telemetry scans once per selection round, rather than once per
        // envelope. Enqueue-time refreshes would raise this count to 4097.
        assert_eq!(worker.fair_metrics_refresh_count.get(), 1);
        for ready_number in 1..=ENVELOPE_COUNT {
            let (region_id, message) = peer_receiver.try_recv().unwrap();
            let PeerMsg::Persisted(ready) = *message else {
                panic!("unexpected IO worker notification");
            };
            assert_eq!(region_id, 100);
            assert_eq!(ready.ready_number, ready_number);
        }
        peer_receiver.try_recv().unwrap_err();
        assert_eq!(progress.load(Ordering::Relaxed), 0);
        drop(worker);
        engines.kv.close();
        engines.raft.stop_worker(false);
    }

    fn persist_envelope_with_interleaved_readies() -> PersistUnit {
        let mut raft_wb = WriteBatch::new();
        // The write-only peers are deliberately inserted out of order. Peer 50
        // has legacy metadata, so its Ready must supply the keyspace.
        for (peer_id, keyspace_id) in [(70, 7), (50, 0), (30, 3), (10, 1)] {
            for index in 1..=2 {
                raft_wb.append_raft_log(
                    peer_id,
                    peer_id + 100,
                    keyspace_id,
                    &raft_proto::eraftpb::Entry {
                        index,
                        term: 1,
                        context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                        data: format!("peer-{peer_id}-{index}").into_bytes().into(),
                        ..Default::default()
                    },
                );
            }
            raft_wb.truncate_raft_log(peer_id, peer_id + 100, keyspace_id, 1);
            raft_wb.set_state(peer_id, peer_id + 100, keyspace_id, b"marker", b"value");
        }
        let readies = [(50, 5, 1), (30, 3, 1), (50, 5, 2), (90, 9, 1)]
            .iter()
            .map(|&(peer_id, keyspace_id, ready_number)| PersistReady {
                io_metrics_role: None,
                region_id: peer_id + 100,
                peer_id,
                keyspace_id,
                ready_number,
                check_merge_after_persist: false,
                _commit_idx: 2,
                raft_messages: vec![kvproto::raft_serverpb::RaftMessage {
                    region_id: peer_id + ready_number,
                    ..Default::default()
                }],
            })
            .collect();
        PersistUnit {
            barrier_reason: None,
            metric_keyspace: None,
            io_sample: None,
            keyspace_id: None,
            peer_id: None,
            mvcc_entries: 0,
            readies,
            raft_wb,
            remove_dependents: vec![],
            raft_wb_entry_trackers: (1..=4)
                .map(|len| vec![TimeTracker::default(); len])
                .collect(),
            send_time: Instant::now(),
            delivery: DeliveryTiming::default(),
        }
    }

    #[test]
    fn test_io_unit_metrics_bound_tenants_and_preserve_overflow_identity() {
        use prometheus::core::Collector;

        let now = StdInstant::now();
        let mut registry = IoUnitMetricRegistry::new(now);
        let leader = PersistUnitRole::Leader;
        let follower = PersistUnitRole::Follower;
        let first = 91_000;
        for keyspace in first..first + MAX_IO_METRIC_TENANTS as u32 {
            let label = registry.label_for_offer(keyspace, now);
            assert_eq!(label, Some(keyspace));
            registry.submitted(label, leader, now);
        }
        // Both roles share one tenant slot. Pending units pin it across long stalls.
        registry.submitted(Some(first), follower, now);
        let later = now + IO_METRIC_IDLE_TTL + IO_METRIC_SWEEP_INTERVAL;
        let overflow = first + MAX_IO_METRIC_TENANTS as u32;
        let original_label = registry.label_for_offer(overflow, later);
        assert_eq!(original_label, None);
        registry.submitted(original_label, follower, later);
        assert_eq!(registry.tenants.len(), MAX_IO_METRIC_TENANTS);
        assert_eq!(registry.tenants[&first].active_units, 2);

        let sample = |keyspace_id, role| PersistUnitIoSample {
            keyspace_id,
            role,
            queue_wait: Duration::from_millis(1),
            handoff: Duration::from_micros(100),
        };
        registry.complete(sample(Some(first), leader), Duration::from_millis(2), later);
        registry.sweep(later + IO_METRIC_IDLE_TTL);
        assert_eq!(registry.tenants[&first].active_units, 1);
        // Exercise both dominant-stage groups before reclaiming every series.
        registry.complete(
            sample(Some(first), follower),
            Duration::from_millis(3),
            later,
        );
        let expired = later + IO_METRIC_IDLE_TTL + IO_METRIC_SWEEP_INTERVAL;
        assert_eq!(registry.label_for_offer(overflow, expired), Some(overflow));
        assert!(!registry.tenants.contains_key(&first));
        let first_label = first.to_string();
        for family in [
            IO_PERSIST_UNIT_EVENTS.collect(),
            IO_PERSIST_UNIT_PENDING.collect(),
            IO_PERSIST_UNIT_HANDOFF.collect(),
            IO_PERSIST_UNIT_DURATION.collect(),
        ]
        .iter()
        .flatten()
        {
            assert!(family.get_metric().iter().all(|metric| {
                metric.get_label().iter().all(|label| {
                    label.get_name() != "keyspace_id" || label.get_value() != first_label
                })
            }));
        }

        // A newly available named slot cannot capture an older overflow completion.
        registry.submitted(Some(overflow), follower, expired);
        registry.complete(
            sample(original_label, follower),
            Duration::from_millis(2),
            expired,
        );
        assert_eq!(registry.metrics(None, follower).persisted.get(), 1);
        assert_eq!(
            registry.metrics(Some(overflow), follower).persisted.get(),
            0
        );
        assert_eq!(registry.tenants[&overflow].active_units, 1);
        registry.complete(
            sample(Some(overflow), follower),
            Duration::from_millis(2),
            expired,
        );
        let returned = expired + IO_METRIC_IDLE_TTL + IO_METRIC_SWEEP_INTERVAL;
        assert_eq!(registry.label_for_offer(first, returned), Some(first));
        registry.submitted(Some(first), leader, returned);
        assert_eq!(registry.metrics(Some(first), leader).submitted.get(), 1);
        assert_eq!(registry.metrics(Some(first), leader).persisted.get(), 0);
        assert_eq!(registry.tenants.len(), MAX_IO_METRIC_TENANTS);
    }

    #[test]
    fn test_io_worker_persist_unit_metrics_follow_completed_cohort() {
        use crate::store::tests::{MockTransport, new_test_engines};

        let (engines, _tmp_dir) = new_test_engines();
        let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let (mut worker, sender) = IoWorker::new(
            engines.raft.clone(),
            RaftRouter::new(peer_sender, store_sender),
            Box::new(MockTransport::new()),
            usize::MAX,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
            true,
        );
        assert!(worker.unit_metrics.tenants.is_empty());
        assert!(worker.batch_observer.is_some());
        assert!(engines.raft.raft_io_batch_observer().is_some());

        // Peers 50 and 30 have ordinary writes. Peer 90 is Ready-only,
        // while peers 10 and 70 have writes but no Ready role.
        let mut original = persist_envelope_with_interleaved_readies();
        for ready in &mut original.readies {
            ready.io_metrics_role = Some(if ready.peer_id == 50 {
                PersistUnitRole::Leader
            } else {
                PersistUnitRole::Follower
            });
        }
        engines.raft.apply(&original.raft_wb);
        let mut units = PersistUnits(build_envelope_units(original, true, None, &[]));
        let leader = units.0.iter_mut().find(|u| u.peer_id == Some(50)).unwrap();
        leader.readies[1].io_metrics_role = Some(PersistUnitRole::Follower);
        assert_eq!(persist_unit_metric_key(leader), None);
        leader.readies[1].io_metrics_role = Some(PersistUnitRole::Leader);
        worker.enqueue(IoWorkerTask::PersistUnits(units));

        // Moving peer 30 to another keyspace while its old unit is pending
        // makes the new unit a consumer-side barrier despite its valid role.
        let mut raft_wb = WriteBatch::new();
        raft_wb.append_raft_log(30, 130, 4, &peer_migration_entry(3, false));
        engines.raft.apply(&raft_wb);
        let migration = PersistUnit {
            mvcc_entries: 0,
            barrier_reason: None,
            keyspace_id: Some(4),
            peer_id: Some(30),
            readies: vec![PersistReady {
                check_merge_after_persist: false,
                region_id: 130,
                peer_id: 30,
                keyspace_id: 4,
                io_metrics_role: Some(PersistUnitRole::Follower),
                ready_number: 2,
                _commit_idx: 3,
                raft_messages: vec![],
            }],
            raft_wb,
            remove_dependents: vec![],
            raft_wb_entry_trackers: vec![vec![]],
            send_time: Instant::now(),
            delivery: DeliveryTiming::default(),
            metric_keyspace: None,
            io_sample: None,
        };
        assert_eq!(
            persist_unit_metric_key(&migration),
            Some((4, PersistUnitRole::Follower))
        );
        worker.enqueue(IoWorkerTask::PersistUnits(PersistUnits(vec![migration])));

        assert_eq!(worker.unit_metrics.tenants.len(), 2);
        for (keyspace, role) in [(5, PersistUnitRole::Leader), (3, PersistUnitRole::Follower)] {
            let metrics = worker.unit_metrics.metrics(Some(keyspace), role);
            assert_eq!(metrics.submitted.get(), 1);
            assert_eq!(metrics.selected.get(), 0);
            assert_eq!(metrics.persisted.get(), 0);
            assert!(metrics.durations.iter().all(Option::is_none));
        }
        sender.send(None).unwrap();
        worker.run();

        for tenant in worker.unit_metrics.tenants.values() {
            assert_eq!(tenant.active_units, 0);
            for metrics in tenant.roles.iter().flatten() {
                assert_eq!(metrics.selected.get(), 1);
                assert_eq!(metrics.persisted.get(), 1);
                let mut durations =
                    metrics
                        .durations
                        .iter()
                        .enumerate()
                        .filter_map(|(dominant, stages)| {
                            stages.as_ref().map(|stages| (dominant, stages))
                        });
                let (dominant, [queue, after_selection, total]) = durations.next().unwrap();
                assert!(durations.next().is_none());
                assert_eq!(total.get_sample_count(), 1);
                assert_eq!(queue.get_sample_count(), 1);
                assert_eq!(after_selection.get_sample_count(), 1);
                let queue_sum = queue.get_sample_sum();
                let after_sum = after_selection.get_sample_sum();
                assert!((total.get_sample_sum() - queue_sum - after_sum).abs() < 1e-9);
                assert_eq!(dominant, usize::from(after_sum > queue_sum));
            }
        }
        drop(worker);
        engines.kv.close();
        engines.raft.stop_worker(false);
    }

    fn assert_persist_builder_peer_writes(batch: &WriteBatch, peer_id: u64) {
        assert_eq!(batch.get_state(peer_id, b"marker"), Some(&b"value"[..]));
        assert_eq!(batch.get_truncated_idx(peer_id), Some(1));
        batch.read_peer_logs(peer_id, |logs| {
            assert_eq!(logs.len(), 1);
            assert_eq!(logs[0].index, 2);
            assert_eq!(logs[0].term, 1);
            assert_eq!(&logs[0].data[..], format!("peer-{peer_id}-2").as_bytes());
        });
    }

    #[test]
    fn test_build_persist_units_requires_permission_for_every_log() {
        use raft_proto::eraftpb::EntryType::{EntryConfChange, EntryNormal};

        let permitted = ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec();
        let maintenance =
            (ProposalContext::PRE_PROCESS | ProposalContext::MAINTENANCE_CANDIDATE).to_vec();
        for (context, entry_type, approval, permitted_log) in [
            (permitted.clone(), EntryNormal, None, true),
            (vec![], EntryNormal, None, false),
            (vec![0], EntryNormal, None, false),
            (vec![permitted[0] | 0x80], EntryNormal, None, false),
            (permitted, EntryConfChange, None, false),
            (maintenance.clone(), EntryNormal, Some((30, 3)), false),
            (maintenance.clone(), EntryNormal, Some((70, 4)), false),
            (maintenance, EntryNormal, Some((70, 3)), true),
        ] {
            let mut original = persist_envelope_with_interleaved_readies();
            // A write-only peer, absent from the Readies, must not bypass the
            // common gate. One unsafe log vetoes all independent peer fragments.
            original.raft_wb.append_raft_log(
                70,
                170,
                7,
                &raft_proto::eraftpb::Entry {
                    index: 3,
                    term: 1,
                    entry_type,
                    context: context.into(),
                    data: b"new-log-kind".to_vec().into(),
                    ..Default::default()
                },
            );
            let send_time = original.send_time;
            let units = build_envelope_units(original, true, None, approval.as_slice());
            if permitted_log {
                assert_eq!(units.len(), 5);
            } else {
                assert_eq!(units.len(), 1);
                assert_eq!(
                    units[0].barrier_reason,
                    Some(BarrierReason::UnpermittedEntry)
                );
                assert_eq!(units[0].peer_id, None);
                assert_eq!(units[0].keyspace_id, None);
                assert_eq!(units[0].raft_wb.len(), 4);
                assert_eq!(units[0].send_time, send_time);
                assert_eq!(units[0].readies.len(), 4);
                assert_eq!(units[0].raft_wb_entry_trackers.len(), 4);
                units[0].raft_wb.read_peer_logs(70, |logs| {
                    assert_eq!(logs.back().unwrap().data.as_ref(), b"new-log-kind");
                });
            }
        }
    }

    #[test]
    fn test_build_persist_units_preserves_ready_trackers_and_write_only_order() {
        let original = persist_envelope_with_interleaved_readies();
        let send_time = original.send_time;
        let units = build_envelope_units(original, true, None, &[]);
        assert_eq!(
            units.iter().map(|unit| unit.peer_id).collect::<Vec<_>>(),
            vec![Some(50), Some(30), Some(90), Some(10), Some(70)]
        );
        assert_eq!(
            units
                .iter()
                .map(|unit| unit.mvcc_entries)
                .collect::<Vec<_>>(),
            [1, 1, 0, 1, 1]
        );
        assert_eq!(
            units
                .iter()
                .map(|unit| unit.keyspace_id)
                .collect::<Vec<_>>(),
            vec![Some(5), Some(3), Some(9), Some(1), Some(7)]
        );
        assert_eq!(
            units
                .iter()
                .map(|unit| unit.readies.len())
                .collect::<Vec<_>>(),
            vec![2, 1, 1, 0, 0]
        );
        assert_eq!(
            units[0]
                .readies
                .iter()
                .map(|ready| ready.ready_number)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            units
                .iter()
                .map(|unit| unit
                    .raft_wb_entry_trackers
                    .iter()
                    .map(Vec::len)
                    .collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            vec![vec![1, 3], vec![2], vec![4], vec![], vec![]]
        );
        for unit in &units {
            assert_eq!(unit.send_time, send_time);
            assert!(unit.remove_dependents.is_empty());
            for ready in &unit.readies {
                assert_eq!(Some(ready.peer_id), unit.peer_id);
                assert_eq!(ready.region_id, ready.peer_id + 100);
                assert_eq!(ready._commit_idx, 2);
                assert_eq!(ready.raft_messages.len(), 1);
                assert_eq!(
                    ready.raft_messages[0].region_id,
                    ready.peer_id + ready.ready_number
                );
            }
            if unit.peer_id == Some(90) {
                assert!(unit.raft_wb.is_empty());
            } else {
                assert_eq!(unit.raft_wb.len(), 1);
                assert_persist_builder_peer_writes(&unit.raft_wb, unit.peer_id.unwrap());
            }
        }
    }

    #[test]
    fn test_build_persist_units_fallback_preserves_interleaved_envelope() {
        #[derive(Debug)]
        enum Fallback {
            FairnessOff,
            ExplicitBarrier,
            RemoveDependents,
            MissingTrackers,
            ExtraTrackers,
            ConflictingReadies,
            ConflictingWriteBatch,
            UnknownWriteOnlyPeer,
        }
        for reason in [
            Fallback::FairnessOff,
            Fallback::ExplicitBarrier,
            Fallback::RemoveDependents,
            Fallback::MissingTrackers,
            Fallback::ExtraTrackers,
            Fallback::ConflictingReadies,
            Fallback::ConflictingWriteBatch,
            Fallback::UnknownWriteOnlyPeer,
        ] {
            let mut original = persist_envelope_with_interleaved_readies();
            let mut fairness_enabled = true;
            let mut persist_barrier = false;
            match reason {
                Fallback::FairnessOff => fairness_enabled = false,
                Fallback::ExplicitBarrier => persist_barrier = true,
                Fallback::RemoveDependents => original
                    .remove_dependents
                    .push(DependencyRelease::test_release(50, 30)),
                Fallback::MissingTrackers => {
                    original.raft_wb_entry_trackers.pop();
                }
                Fallback::ExtraTrackers => original.raft_wb_entry_trackers.push(vec![]),
                Fallback::ConflictingReadies => original.readies[2].keyspace_id = 6,
                Fallback::ConflictingWriteBatch => {
                    original.raft_wb.set_state(30, 130, 4, b"marker", b"value")
                }
                Fallback::UnknownWriteOnlyPeer => {
                    original.raft_wb.set_state(10, 110, 0, b"marker", b"value")
                }
            }
            let expected_readies: Vec<_> = original
                .readies
                .iter()
                .map(|ready| (ready.peer_id, ready.keyspace_id, ready.ready_number))
                .collect();
            let expected_trackers: Vec<_> = original
                .raft_wb_entry_trackers
                .iter()
                .map(Vec::len)
                .collect();
            let expected_removals = original.remove_dependents.clone();
            let send_time = original.send_time;
            let units = build_envelope_units(
                original,
                fairness_enabled,
                persist_barrier.then_some(BarrierReason::UnclassifiedWrite),
                &[],
            );
            assert_eq!(units.len(), 1, "{reason:?}");
            let unit = &units[0];
            assert_eq!(unit.keyspace_id, None, "{reason:?}");
            assert_eq!(unit.peer_id, None, "{reason:?}");
            assert_eq!(
                unit.readies
                    .iter()
                    .map(|ready| (ready.peer_id, ready.keyspace_id, ready.ready_number))
                    .collect::<Vec<_>>(),
                expected_readies,
                "{reason:?}"
            );
            assert_eq!(
                unit.raft_wb_entry_trackers
                    .iter()
                    .map(Vec::len)
                    .collect::<Vec<_>>(),
                expected_trackers,
                "{reason:?}"
            );
            assert_eq!(unit.remove_dependents, expected_removals);
            assert_eq!(unit.send_time, send_time);
            assert_eq!(unit.raft_wb.len(), 4);
            for peer_id in [10, 30, 50, 70] {
                assert_persist_builder_peer_writes(&unit.raft_wb, peer_id);
            }
        }
    }

    #[test]
    fn test_build_persist_units_requires_unambiguous_keyspace_ownership() {
        use protobuf::Message;

        // Exercise both sources of ownership independently. Some(0) is a
        // known default/API-v1 peer; None has no usable ownership metadata.
        for (batch_keyspace, ready_keyspace, expected_keyspace) in [
            (None, None, None),
            (None, Some(0), Some(0)),
            (None, Some(7), Some(7)),
            (Some(0), None, Some(0)),
            (Some(7), None, Some(7)),
            (Some(0), Some(0), Some(0)),
            (Some(7), Some(7), Some(7)),
            (Some(0), Some(7), None),
            (Some(7), Some(0), None),
            (Some(7), Some(8), None),
        ] {
            let mut original = PersistUnit {
                barrier_reason: None,
                metric_keyspace: None,
                io_sample: None,
                keyspace_id: None,
                peer_id: None,
                mvcc_entries: 0,
                readies: vec![],
                raft_wb: WriteBatch::new(),
                remove_dependents: vec![],
                raft_wb_entry_trackers: vec![],
                send_time: Instant::now(),
                delivery: DeliveryTiming::default(),
            };
            let keyspace_id = batch_keyspace.unwrap_or_default();
            original
                .raft_wb
                .set_state(10, 100, keyspace_id, b"marker", b"value");
            original.raft_wb.append_raft_log(
                10,
                100,
                keyspace_id,
                &raft_proto::eraftpb::Entry {
                    index: 1,
                    term: 1,
                    context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                    data: b"preserved-log".to_vec().into(),
                    ..Default::default()
                },
            );
            if batch_keyspace == Some(0) {
                let mut state = kvproto::raft_serverpb::RegionLocalState::default();
                state.mut_region().set_id(100);
                original.raft_wb.set_state(
                    10,
                    100,
                    0,
                    &rfengine::region_state_key(1),
                    &state.write_to_bytes().unwrap(),
                );
            }
            if let Some(keyspace_id) = ready_keyspace {
                original.readies.push(PersistReady {
                    io_metrics_role: None,
                    region_id: 100,
                    peer_id: 10,
                    keyspace_id,
                    ready_number: 1,
                    check_merge_after_persist: false,
                    _commit_idx: 0,
                    raft_messages: vec![],
                });
                original
                    .raft_wb_entry_trackers
                    .push(vec![TimeTracker::default()]);
            }
            let expected_size = original.raft_wb.estimated_size();
            let send_time = original.send_time;
            let units = build_envelope_units(original, true, None, &[]);
            assert_eq!(units.len(), 1);
            assert_eq!(
                units[0].keyspace_id, expected_keyspace,
                "batch={batch_keyspace:?}, Ready={ready_keyspace:?}"
            );
            assert_eq!(units[0].peer_id, expected_keyspace.map(|_| 10));
            assert_eq!(units[0].send_time, send_time);
            assert_eq!(units[0].raft_wb.estimated_size(), expected_size);
            assert_eq!(
                units[0].readies.len(),
                usize::from(ready_keyspace.is_some())
            );
            assert_eq!(
                units[0].raft_wb_entry_trackers.len(),
                units[0].readies.len()
            );
            if let Some(ready) = units[0].readies.first() {
                assert_eq!(Some(ready.keyspace_id), ready_keyspace);
                assert_eq!(ready.ready_number, 1);
                assert_eq!(units[0].raft_wb_entry_trackers[0].len(), 1);
            }
            assert_eq!(
                units[0].raft_wb.get_state(10, b"marker"),
                Some(&b"value"[..])
            );
            units[0].raft_wb.read_peer_logs(10, |logs| {
                assert_eq!(logs.len(), 1);
                assert_eq!(logs[0].index, 1);
                assert_eq!(&logs[0].data[..], b"preserved-log");
            });
        }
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
                    context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                    ..Default::default()
                },
            );
        }
        let readies = vec![
            PersistReady {
                io_metrics_role: None,
                region_id: 2,
                peer_id: 20,
                keyspace_id: 2,
                ready_number: 1,
                check_merge_after_persist: false,
                _commit_idx: 1,
                raft_messages: vec![],
            },
            PersistReady {
                io_metrics_role: None,
                region_id: 1,
                peer_id: 10,
                keyspace_id: 1,
                ready_number: 1,
                check_merge_after_persist: false,
                _commit_idx: 1,
                raft_messages: vec![],
            },
        ];
        let units = build_envelope_units(
            PersistUnit {
                barrier_reason: None,
                metric_keyspace: None,
                io_sample: None,
                keyspace_id: None,
                peer_id: None,
                mvcc_entries: 0,
                readies,
                raft_wb,
                remove_dependents: vec![],
                raft_wb_entry_trackers: vec![vec![], vec![]],
                send_time: Instant::now(),
                delivery: DeliveryTiming::default(),
            },
            true,
            None,
            &[],
        );

        assert_eq!(units.len(), 2);
        assert_eq!(units[0].keyspace_id, Some(2));
        assert_eq!(units[0].peer_id, Some(20));
        assert_eq!(units[0].raft_wb.len(), 1);
        assert_eq!(units[1].keyspace_id, Some(1));
        assert_eq!(units[1].peer_id, Some(10));
        assert_eq!(units[1].raft_wb.len(), 1);
    }

    #[test]
    fn test_build_persist_units_keeps_cross_peer_barrier_atomic() {
        // Either independent barrier reason must preserve atomicity on its own.
        for (explicit_barrier, remove_dependents) in [
            (true, vec![]),
            (false, vec![DependencyRelease::test_release(10, 20)]),
        ] {
            let mut raft_wb = WriteBatch::new();
            raft_wb.append_raft_log(
                10,
                1,
                1,
                &raft_proto::eraftpb::Entry {
                    index: 1,
                    term: 1,
                    context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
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
                    context: ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec().into(),
                    ..Default::default()
                },
            );
            let units = build_envelope_units(
                PersistUnit {
                    barrier_reason: None,
                    metric_keyspace: None,
                    io_sample: None,
                    keyspace_id: None,
                    peer_id: None,
                    mvcc_entries: 0,
                    readies: vec![],
                    raft_wb,
                    remove_dependents: remove_dependents.clone(),
                    raft_wb_entry_trackers: vec![],
                    send_time: Instant::now(),
                    delivery: DeliveryTiming::default(),
                },
                true,
                explicit_barrier.then_some(BarrierReason::UnclassifiedWrite),
                &[],
            );

            assert_eq!(units.len(), 1);
            assert_eq!(units[0].keyspace_id, None);
            assert_eq!(units[0].raft_wb.len(), 2);
            assert_eq!(units[0].remove_dependents, remove_dependents);
        }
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
                let mut trim_for_cold = false;
                for msg in batch.msgs.drain(..) {
                    trim_for_cold |= matches!(msg, ApplyMsg::TrimForCold);
                    applier.handle_msg(apply_ctx, msg);
                }
                if trim_for_cold {
                    let mut pending_state = this.apply_task_state.lock().unwrap();
                    if pending_state.pending_msgs.is_empty() {
                        pending_state.pending_msgs.shrink_to_fit();
                    }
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
