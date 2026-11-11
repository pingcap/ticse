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
        mpsc::{Receiver as StdReceiver, TryRecvError as StdTryRecvError, sync_channel},
    },
    task::Poll,
    time::{Duration, Instant as StdInstant},
};

use crossbeam::channel::RecvTimeoutError;
use fail::fail_point;
use kvproto::{errorpb, raft_cmdpb::RaftCmdResponse};
use memory::MEMTRACE_APPLY_INFLIGHT;
use pin_project::pin_project;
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

use super::{
    witness_drain::{
        DrainOwnerState, DrainPhase, DrainSeal, DrainSelection, DrainWriteToken, StoreDrainOwner,
        valid_owner_store_state,
    },
    *,
};
use crate::{
    RaftRouter, RaftRouterReceiver,
    store::metrics::{
        COLD_LEADER_PROBE_PENDING_COUNT, STORE_PROC_MSGS_DURATION_HISTOGRAM,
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
const WITNESS_PRE_STEP_TIMEOUT: Duration = Duration::from_secs(30);
const WITNESS_RECLAIM_POLL_INTERVAL: Duration = Duration::from_secs(1);
const WITNESS_LOCAL_ADMISSION_RETRY: Duration = Duration::from_secs(1);

const STARTUP_PEER_STATE_UNMANAGED: u8 = 0;
const STARTUP_PEER_STATE_INACTIVE: u8 = 1;
const STARTUP_PEER_STATE_ACTIVE: u8 = 2;
const STARTUP_PEER_STATE_CONNECTED: u8 = 3;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WitnessPreStepOutcome {
    Admitted {
        fence: WitnessPreStepFence,
        owner: uuid::Uuid,
    },
    Rejected {
        fence: WitnessPreStepFence,
        reason: &'static str,
    },
    OrphanedOwner {
        owner: uuid::Uuid,
        reason: &'static str,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WitnessPreStepState {
    Open,
    Pending {
        generation: u64,
        fence: WitnessPreStepFence,
        started_at: StdInstant,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum WitnessPreStepKind {
    #[default]
    FullPlan,
    LocalRecovery,
}

enum WitnessPreStepWork {
    AwaitingIoBarrier {
        kind: WitnessPreStepKind,
        generation: u64,
        fence: WitnessPreStepFence,
        request: witness_suffix::WitnessSuffixRequest,
        completion_tx: Sender<WitnessPreStepCompletion>,
        barrier_rx: StdReceiver<()>,
    },
    AwaitingSuffix {
        kind: WitnessPreStepKind,
        generation: u64,
        fence: WitnessPreStepFence,
        request: witness_suffix::WitnessSuffixRequest,
        completion_tx: Sender<WitnessPreStepCompletion>,
        suffix_rx: StdReceiver<witness_suffix::WitnessSuffixFetch>,
    },
}

/// A single Store main-worker frontier. Selection completion uses its own
/// channel so parked Store and peer messages cannot block the completion that
/// releases them. The production LogOnly selector drains the pending Store
/// Raft write batch, waits for an ordered IO barrier, reads the bounded suffix
/// asynchronously, and reserves the complete finite owner before dispatch.
/// Denial, timeout, and a stale peer discard the triggering Raft input and
/// reopen the frontier. The leader will retransmit it; admitting the parked
/// input without a complete IO ticket would be unsafe.
pub(crate) struct WitnessPreStepFrontier {
    state: WitnessPreStepState,
    next_generation: u64,
    last_admitted: Option<(u64, uuid::Uuid)>,
    completion_tx: Sender<WitnessPreStepCompletion>,
    completion_rx: Receiver<WitnessPreStepCompletion>,
}

impl WitnessPreStepFrontier {
    fn new() -> Self {
        let (completion_tx, completion_rx) = tikv_util::mpsc::bounded(1);
        Self {
            state: WitnessPreStepState::Open,
            next_generation: 1,
            last_admitted: None,
            completion_tx,
            completion_rx,
        }
    }

    /// Begin before any Store validation, peer creation, Raft step, tick, or
    /// apply-result dispatch for the triggering message. The caller retains
    /// that message until the versioned completion arrives.
    pub(crate) fn begin(
        &mut self,
        fence: WitnessPreStepFence,
    ) -> Option<(u64, Sender<WitnessPreStepCompletion>)> {
        if self.state != WitnessPreStepState::Open {
            return None;
        }
        let generation = self.next_generation;
        self.next_generation = generation
            .checked_add(1)
            .expect("witness pre-step generation exhausted");
        self.state = WitnessPreStepState::Pending {
            generation,
            fence,
            started_at: StdInstant::now(),
        };
        Some((generation, self.completion_tx.clone()))
    }

    fn is_blocked(&self) -> bool {
        self.state != WitnessPreStepState::Open
    }

    /// Region whose admission slot is currently pending, if any.
    fn pending_region(&self) -> Option<u64> {
        match self.state {
            WitnessPreStepState::Pending { fence, .. } => Some(fence.region_id),
            _ => None,
        }
    }

    /// Reject the pending slot immediately. A Region that cannot interpret its
    /// committed control entry can never turn this admission into a usable
    /// owner, and the slot is Store-wide: holding it would park every other
    /// Region's persistent input until the timeout fires.
    fn reject_pending(&mut self, region_id: u64) -> Option<WitnessPreStepOutcome> {
        let WitnessPreStepState::Pending {
            generation, fence, ..
        } = self.state
        else {
            return None;
        };
        if fence.region_id != region_id {
            return None;
        }
        self.accept_completion(WitnessPreStepCompletion {
            generation,
            fence,
            result: WitnessPreStepResult::Denied,
        })
    }

    /// Poll before either normal receiver. A denied or timed-out selection
    /// explicitly rejects its parked input; it is never mistaken for approval.
    fn poll_completion(&mut self) -> Vec<WitnessPreStepOutcome> {
        let mut outcomes = Vec::new();
        if let WitnessPreStepState::Pending {
            fence, started_at, ..
        } = self.state
        {
            if started_at.elapsed() >= WITNESS_PRE_STEP_TIMEOUT {
                self.state = WitnessPreStepState::Open;
                outcomes.push(WitnessPreStepOutcome::Rejected {
                    fence,
                    reason: "witness pre-step admission timed out",
                });
            }
        }
        if matches!(self.state, WitnessPreStepState::Pending { .. }) {
            // No Store or peer receiver is drained while selection is
            // pending. Wait on this independent channel to avoid a busy loop.
            if let Ok(completion) = self.completion_rx.recv_timeout(Duration::from_millis(10)) {
                outcomes.extend(self.accept_completion(completion));
            }
        }
        while let Ok(completion) = self.completion_rx.try_recv() {
            outcomes.extend(self.accept_completion(completion));
        }
        outcomes
    }

    fn accept_completion(
        &mut self,
        completion: WitnessPreStepCompletion,
    ) -> Option<WitnessPreStepOutcome> {
        if let WitnessPreStepState::Pending {
            generation, fence, ..
        } = self.state
        {
            if completion.generation == generation && completion.fence == fence {
                self.state = WitnessPreStepState::Open;
                return Some(match completion.result {
                    WitnessPreStepResult::Admitted(owner) => {
                        self.last_admitted = Some((generation, owner));
                        WitnessPreStepOutcome::Admitted { fence, owner }
                    }
                    WitnessPreStepResult::Denied => WitnessPreStepOutcome::Rejected {
                        fence,
                        reason: "witness pre-step admission denied",
                    },
                });
            }
        }
        let WitnessPreStepResult::Admitted(owner) = completion.result else {
            return None;
        };
        if self.last_admitted == Some((completion.generation, owner)) {
            return None;
        }
        Some(WitnessPreStepOutcome::OrphanedOwner {
            owner,
            reason: "witness pre-step completion arrived after its frontier closed",
        })
    }
}

fn raft_message_matches_witness_pre_step(
    message: &kvproto::raft_serverpb::RaftMessage,
    fence: WitnessPreStepFence,
) -> bool {
    message.get_region_id() == fence.region_id
        && message.get_to_peer().get_id() == fence.peer_id
        && message.get_to_peer().get_is_witness()
        && message.get_message().get_term() >= fence.term
        && match message.get_message().get_msg_type() {
            raft::eraftpb::MessageType::MsgAppend => {
                !message.get_message().get_entries().is_empty()
            }
            raft::eraftpb::MessageType::MsgHeartbeat => {
                message.get_message().get_entries().is_empty()
            }
            _ => false,
        }
        && message.get_region_epoch().get_version() == fence.version
        && message.get_region_epoch().get_conf_ver() == fence.conf_ver
}

fn raft_message_requests_witness_owner(message: &kvproto::raft_serverpb::RaftMessage) -> bool {
    if !message.get_to_peer().get_is_witness()
        || !message.has_witness_log_pressure()
        || message.get_witness_log_pressure().get_response()
        || !message.get_witness_log_pressure().has_drain_plan()
    {
        return false;
    }
    match message.get_message().get_msg_type() {
        raft::eraftpb::MessageType::MsgAppend => !message.get_message().get_entries().is_empty(),
        raft::eraftpb::MessageType::MsgHeartbeat => message.get_message().get_entries().is_empty(),
        _ => false,
    }
}

/// Inputs that may produce persistent Raft/control state. Resource samples and
/// diagnostics must remain runnable while an unfunded input waits for a quote.
fn witness_local_control_input(message: &PeerMsg) -> bool {
    !matches!(
        message,
        PeerMsg::CasualMessage(
            CasualMessage::WitnessResources { .. } | CasualMessage::WitnessE2eRegionState { .. }
        ) | PeerMsg::Start
            | PeerMsg::ColdRegionTick(_)
            | PeerMsg::ColdReadIndexTimeout
            | PeerMsg::ColdLeaderProbeTimeout
            | PeerMsg::SignificantMsg(SignificantMsg::LeaderCallback(_))
    )
}

fn witness_election_input(message: &PeerMsg) -> bool {
    matches!(message, PeerMsg::RaftMessage(message) if matches!(message.get_message().get_msg_type(),
        raft::eraftpb::MessageType::MsgRequestVote | raft::eraftpb::MessageType::MsgRequestPreVote
        | raft::eraftpb::MessageType::MsgRequestVoteResponse | raft::eraftpb::MessageType::MsgRequestPreVoteResponse
        | raft::eraftpb::MessageType::MsgTimeoutNow))
}

fn valid_witness_election(message: &PeerMsg, peer: &Peer) -> bool {
    if !witness_election_input(message) {
        return false;
    }
    let PeerMsg::RaftMessage(message) = message else {
        return false;
    };
    let raft = message.get_message();
    !message.get_is_tombstone()
        && !message.has_merge_target()
        && peer.is_witness()
        && peer.is_initialized()
        && message.get_region_id() == peer.region_id
        && message.get_to_peer() == &peer.peer
        && message.get_region_epoch() == peer.region().get_region_epoch()
        && raft.get_to() == peer.peer_id()
        && raft.get_from() == message.get_from_peer().get_id()
        && raft.get_term() >= peer.term()
        && raft.get_entries().is_empty()
        && !raft.has_snapshot()
        && peer
            .region()
            .get_peers()
            .iter()
            .any(|member| member == message.get_from_peer())
}

struct WitnessDeferredControl {
    fence: WitnessPreStepFence,
    inbox: PeerInbox,
}

/// Keep topology recovery and temporary leadership in the held window even
/// after disk relief. A candidate without parent/dependent obligations can
/// instead use ordinary prepaid IO with fresh Normal resource evidence.
fn needs_held_witness_recovery_window(
    peer: &Peer,
    owner: &StoreDrainOwner,
    election_input: bool,
) -> bool {
    if !owner.has_idle_bundle() {
        return false;
    }
    if peer.get_role() == raft::StateRole::Leader {
        return true;
    }
    let storage = peer.get_store();
    let has_topology_dependency = storage
        .shard_meta
        .as_ref()
        .is_some_and(|meta| meta.parent.is_some())
        || storage.engines.raft.has_dependents(peer.region_id);
    // A dependent candidate must not take the bundle while its ancestor
    // needs to apply the split before transfer. Reserving before either can
    // become leader also avoids creating an unpriced topology/control backlog.
    has_topology_dependency
        && (election_input || peer.need_campaign || peer.get_role() != raft::StateRole::Follower)
}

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
        if peer_fsm.peer.is_witness() {
            PeerMsgHandler::new(&mut peer_fsm, ctx).try_advance_witness_owner();
        }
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
    witness_pre_step: WitnessPreStepFrontier,
    witness_pre_step_work: Option<WitnessPreStepWork>,
    deferred_store_msg: Option<StoreMsg>,
    deferred_peer_inboxes: VecDeque<PeerInbox>,
    deferred_peer_trigger: Option<usize>,
    deferred_peer_trigger_kind: WitnessPreStepKind,
    local_witness_retry_at: HashMap<u64, StdInstant>,
    deferred_owner_store_msgs: VecDeque<StoreMsg>,
    deferred_witness_control: Option<WitnessDeferredControl>,
    admitted_witness_trigger: Option<(WitnessPreStepFence, uuid::Uuid)>,
    admitted_witness_owner: Option<uuid::Uuid>,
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
        mut ctx: StoreContext,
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
        ctx.raft_ctx.owner_io_sender = Some(io_sender.clone());
        Self {
            ctx,
            receiver,
            router,
            io_sender,
            last_tick: StdInstant::now(),
            tick_seg_idx: 0,
            tick_millis,
            store_fsm,
            witness_pre_step: WitnessPreStepFrontier::new(),
            witness_pre_step_work: None,
            deferred_store_msg: None,
            deferred_peer_inboxes: VecDeque::new(),
            deferred_peer_trigger: None,
            deferred_peer_trigger_kind: WitnessPreStepKind::FullPlan,
            local_witness_retry_at: HashMap::new(),
            deferred_owner_store_msgs: VecDeque::new(),
            deferred_witness_control: None,
            admitted_witness_trigger: None,
            admitted_witness_owner: None,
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
        // LogOnly's Store-wide admission must see one ordered pending state
        // frontier. Until auxiliary workers share that frontier, keep all of
        // its Raft state transitions and IO publication on the main worker.
        let max_aux_worker_count = if self.ctx.cfg.store_capability == StoreCapability::LogOnly {
            0
        } else {
            SysQuota::cpu_cores_quota().ceil() as usize
        };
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
            self.drive_witness_pre_step();
            // Open frontiers still drain late completions so a selection that
            // finished after timeout cannot strand an unpublished owner.
            self.poll_witness_pre_step_completion();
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
            self.process_received_inboxes(inboxes_vec, &mut inbox_peer_stats);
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
        self.active_aux_count = if new_cfg.store_capability == StoreCapability::LogOnly {
            0
        } else {
            self.active_aux_count.min(new_cfg.aux_worker_count)
        };
        self.ctx.cfg = new_cfg;
    }

    fn complete_witness_pre_step(
        generation: u64,
        fence: WitnessPreStepFence,
        completion: &Sender<WitnessPreStepCompletion>,
        result: WitnessPreStepResult,
    ) {
        let _ = completion.try_send(WitnessPreStepCompletion {
            generation,
            fence,
            result,
        });
    }

    /// Advance the slow admission stages without draining Store or peer input.
    /// The IO barrier makes every older Store batch visible in RFEngine; the
    /// suffix worker then performs bounded reads; only the short projection
    /// stage runs on the Raft worker under the Store metadata frontier.
    fn drive_witness_pre_step(&mut self) {
        let Some(work) = self.witness_pre_step_work.take() else {
            return;
        };
        match work {
            WitnessPreStepWork::AwaitingIoBarrier {
                kind,
                generation,
                fence,
                request,
                completion_tx,
                barrier_rx,
            } => match barrier_rx.try_recv() {
                Ok(()) => {
                    let (suffix_tx, suffix_rx) = sync_channel(1);
                    let task = ReadTask::WitnessSuffixEvidence {
                        request: request.clone(),
                        completion: suffix_tx,
                    };
                    if self.ctx.global.read_scheduler.schedule(task).is_err() {
                        warn!(
                            "deny witness owner because suffix read scheduling failed";
                            "region_id" => fence.region_id,
                            "peer_id" => fence.peer_id,
                        );
                        Self::complete_witness_pre_step(
                            generation,
                            fence,
                            &completion_tx,
                            WitnessPreStepResult::Denied,
                        );
                    } else {
                        self.witness_pre_step_work = Some(WitnessPreStepWork::AwaitingSuffix {
                            kind,
                            generation,
                            fence,
                            request,
                            completion_tx,
                            suffix_rx,
                        });
                    }
                }
                Err(StdTryRecvError::Empty) => {
                    self.witness_pre_step_work = Some(WitnessPreStepWork::AwaitingIoBarrier {
                        kind,
                        generation,
                        fence,
                        request,
                        completion_tx,
                        barrier_rx,
                    });
                }
                Err(StdTryRecvError::Disconnected) => {
                    warn!(
                        "deny witness owner because IO barrier completion was lost";
                        "region_id" => fence.region_id,
                        "peer_id" => fence.peer_id,
                    );
                    Self::complete_witness_pre_step(
                        generation,
                        fence,
                        &completion_tx,
                        WitnessPreStepResult::Denied,
                    );
                }
            },
            WitnessPreStepWork::AwaitingSuffix {
                kind,
                generation,
                fence,
                request,
                completion_tx,
                suffix_rx,
            } => match suffix_rx.try_recv() {
                Ok(fetch) => self.finish_witness_pre_step_projection(
                    kind,
                    generation,
                    fence,
                    request,
                    completion_tx,
                    fetch,
                ),
                Err(StdTryRecvError::Empty) => {
                    self.witness_pre_step_work = Some(WitnessPreStepWork::AwaitingSuffix {
                        kind,
                        generation,
                        fence,
                        request,
                        completion_tx,
                        suffix_rx,
                    });
                }
                Err(StdTryRecvError::Disconnected) => {
                    warn!(
                        "deny witness owner because suffix read completion was lost";
                        "region_id" => fence.region_id,
                        "peer_id" => fence.peer_id,
                    );
                    Self::complete_witness_pre_step(
                        generation,
                        fence,
                        &completion_tx,
                        WitnessPreStepResult::Denied,
                    );
                }
            },
        }
    }

    fn finish_witness_pre_step_projection(
        &mut self,
        kind: WitnessPreStepKind,
        generation: u64,
        fence: WitnessPreStepFence,
        request: witness_suffix::WitnessSuffixRequest,
        completion_tx: Sender<WitnessPreStepCompletion>,
        fetch: witness_suffix::WitnessSuffixFetch,
    ) {
        let input = self
            .deferred_peer_trigger
            .and_then(|trigger| self.deferred_peer_inboxes.front()?.msgs.get(trigger));
        let full_message = input.and_then(|message| match message.as_ref() {
            PeerMsg::RaftMessage(message)
                if raft_message_matches_witness_pre_step(message, fence)
                    && raft_message_requests_witness_owner(message) =>
            {
                Some(message.clone())
            }
            _ => None,
        });
        if self.deferred_peer_trigger_kind != kind
            || match kind {
                WitnessPreStepKind::FullPlan => full_message.is_none(),
                WitnessPreStepKind::LocalRecovery => input.is_none(),
            }
        {
            warn!(
                "deny witness owner because parked leader message changed";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
            );
            Self::complete_witness_pre_step(
                generation,
                fence,
                &completion_tx,
                WitnessPreStepResult::Denied,
            );
            return;
        }
        let Some(peer) = self.ctx.try_get_peer(fence.region_id) else {
            warn!(
                "deny witness owner because parked peer disappeared";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
            );
            Self::complete_witness_pre_step(
                generation,
                fence,
                &completion_tx,
                WitnessPreStepResult::Denied,
            );
            return;
        };
        let raft = self.ctx.global.engines.raft.clone();
        let cfg = self.ctx.cfg.clone();
        let destroying = self.ctx.global.destroying.clone();
        let admission = self.ctx.global.witness_metadata_admission.clone();
        let plan = {
            let mut peer_fsm = peer.peer_fsm.lock().unwrap();
            let Some(suffix) = fetch.into_entries_if_identity_current(&request, &peer_fsm.peer)
            else {
                warn!(
                    "deny witness owner because bounded suffix identity changed";
                    "region_id" => fence.region_id,
                    "peer_id" => fence.peer_id,
                );
                Self::complete_witness_pre_step(
                    generation,
                    fence,
                    &completion_tx,
                    WitnessPreStepResult::Denied,
                );
                return;
            };
            let frontier = admission.capture(|_| {});
            match kind {
                WitnessPreStepKind::FullPlan => {
                    witness_admission::project_witness_pre_step_message(
                        &mut peer_fsm.peer,
                        &raft,
                        &cfg,
                        &destroying,
                        &frontier,
                        suffix,
                        full_message.as_ref().unwrap(),
                    )
                    .map(|plan| plan.into_candidate())
                }
                WitnessPreStepKind::LocalRecovery => {
                    witness_admission::project_witness_local_recovery(
                        &mut peer_fsm,
                        &raft,
                        &cfg,
                        &destroying,
                        &frontier,
                        suffix,
                    )
                }
            }
        };
        let plan = match plan {
            Ok(plan) => plan,
            Err(error) => {
                warn!(
                    "deny witness owner because metadata projection failed";
                    "region_id" => fence.region_id,
                    "peer_id" => fence.peer_id,
                    "error" => %error,
                );
                Self::complete_witness_pre_step(
                    generation,
                    fence,
                    &completion_tx,
                    WitnessPreStepResult::Denied,
                );
                return;
            }
        };
        let task = IoWorkerTask::SelectWitnessOwner {
            candidate: plan,
            generation,
            fence,
            completion: completion_tx.clone(),
        };
        if self.io_sender.send(Some(task)).is_err() {
            warn!(
                "deny witness owner because IO selection scheduling failed";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
            );
            Self::complete_witness_pre_step(
                generation,
                fence,
                &completion_tx,
                WitnessPreStepResult::Denied,
            );
        }
    }

    fn poll_witness_pre_step_completion(&mut self) {
        if let Some(region_id) = self.witness_pre_step.pending_region() {
            let blocked = self
                .ctx
                .try_get_peer(region_id)
                .is_some_and(|peer| peer.peer_fsm.lock().unwrap().peer.blocked_index.is_some());
            if blocked {
                let outcomes: Vec<_> = self
                    .witness_pre_step
                    .reject_pending(region_id)
                    .into_iter()
                    .collect();
                self.apply_witness_pre_step_outcomes(outcomes);
            }
        }
        let outcomes = self.witness_pre_step.poll_completion();
        self.apply_witness_pre_step_outcomes(outcomes);
    }

    fn apply_witness_pre_step_outcomes(&mut self, outcomes: Vec<WitnessPreStepOutcome>) {
        for outcome in outcomes {
            match outcome {
                WitnessPreStepOutcome::Admitted { fence, owner }
                    if self.witness_pre_step_fence_is_current(fence)
                        && self.witness_pre_step_owner_is_current(fence, owner) =>
                {
                    self.admitted_witness_owner = Some(owner);
                    self.admitted_witness_trigger = (self.deferred_peer_trigger_kind
                        == WitnessPreStepKind::FullPlan)
                        .then_some((fence, owner));
                    self.deferred_peer_trigger = None;
                    self.local_witness_retry_at.remove(&fence.region_id);
                }
                WitnessPreStepOutcome::Admitted { fence, owner } => {
                    self.cancel_unpublished_witness_owner(owner, "stale admitted pre-step");
                    self.reject_witness_pre_step_input(
                        fence,
                        "witness pre-step peer or owner identity changed before dispatch",
                    );
                }
                WitnessPreStepOutcome::Rejected { fence, reason } => {
                    self.reject_witness_pre_step_input(fence, reason)
                }
                WitnessPreStepOutcome::OrphanedOwner { owner, reason } => {
                    self.cancel_unpublished_witness_owner(owner, reason)
                }
            }
        }
    }

    fn witness_pre_step_owner_is_current(
        &self,
        fence: WitnessPreStepFence,
        owner_id: uuid::Uuid,
    ) -> bool {
        if self.ctx.cfg.store_capability != StoreCapability::LogOnly {
            // Unit fixtures exercise the frontier without enabling the
            // LogOnly Store controller. Production selection is LogOnly-only.
            return true;
        }
        self.ctx
            .global
            .witness_drain_owner
            .as_ref()
            .and_then(|owner| owner.record().map(|record| (owner, record)))
            .is_some_and(|(owner, record)| {
                record.id() == owner_id
                    && record.region_id() == fence.region_id
                    && record.peer_id() == fence.peer_id
                    && owner.phase(owner_id) == Some(DrainPhase::Active)
            })
    }

    fn cancel_unpublished_witness_owner(&self, owner_id: uuid::Uuid, reason: &'static str) {
        let Some(owner) = self.ctx.global.witness_drain_owner.as_ref() else {
            assert_ne!(
                self.ctx.cfg.store_capability,
                StoreCapability::LogOnly,
                "LogOnly pre-step completion has no Store drain owner"
            );
            return;
        };
        assert!(
            owner
                .cancel_unpublished(owner_id)
                .unwrap_or_else(|error| panic!("cannot cancel {}: {}", reason, error)),
            "cannot cancel {}: selected owner identity changed",
            reason,
        );
    }

    /// Reject only retransmittable Raft network input. Local ticks, apply
    /// results and callbacks in the same already-received inbox remain queued.
    /// Appends and other state-changing messages at or after the trigger are
    /// dropped: a later Append may extend the unfunded trigger and must pass a
    /// fresh pre-step itself. A current, non-advancing leader heartbeat is
    /// retained because it cannot consume owner IO and preserves quorum. Its
    /// denied drain plan is removed so the same heartbeat cannot immediately
    /// re-enter owner admission; the pressure request itself remains intact.
    fn reject_witness_pre_step_input(&mut self, fence: WitnessPreStepFence, reason: &'static str) {
        if self.deferred_peer_trigger_kind == WitnessPreStepKind::LocalRecovery {
            self.local_witness_retry_at.insert(
                fence.region_id,
                StdInstant::now() + WITNESS_LOCAL_ADMISSION_RETRY,
            );
        }
        if self.deferred_peer_trigger.is_none() && self.deferred_store_msg.take().is_some() {
            warn!(
                "discarding rejected witness pre-step Store input";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
                "reason" => reason,
            );
            return;
        }
        let Some(trigger) = self.deferred_peer_trigger.take() else {
            error!(
                "witness pre-step rejection has no parked input";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
                "reason" => reason,
            );
            return;
        };
        let Some(inbox) = self.deferred_peer_inboxes.front_mut() else {
            error!(
                "witness pre-step rejection lost its peer inbox";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
                "reason" => reason,
            );
            return;
        };
        let (term, leader_id, committed, last_index) = {
            let peer_fsm = inbox.peer.peer_fsm.lock().unwrap();
            (
                peer_fsm.peer.term(),
                peer_fsm.peer.leader_id(),
                peer_fsm.peer.raft_group.raft.raft_log.committed,
                peer_fsm.peer.raft_group.raft.raft_log.last_index(),
            )
        };
        let mut position = 0usize;
        let local_recovery = self.deferred_peer_trigger_kind == WitnessPreStepKind::LocalRecovery;
        inbox.msgs.retain_mut(|msg| {
            let rejected_tick =
                local_recovery && position == trigger && matches!(msg.as_ref(), PeerMsg::Tick);
            let keep = !rejected_tick
                && (position < trigger
                    || match msg.as_mut() {
                        PeerMsg::RaftMessage(message) => {
                            let raft = message.get_message();
                            let keep_heartbeat = raft.get_msg_type()
                                == raft::eraftpb::MessageType::MsgHeartbeat
                                && raft.get_term() == term
                                && raft.get_from() == leader_id
                                && min(raft.get_commit(), last_index) <= committed;
                            if keep_heartbeat
                                && message.has_witness_log_pressure()
                                && message.get_witness_log_pressure().has_drain_plan()
                            {
                                message.mut_witness_log_pressure().clear_drain_plan();
                            }
                            keep_heartbeat
                        }
                        _ => true,
                    });
            position += 1;
            keep
        });
        warn!(
            "discarding rejected witness pre-step Raft input";
            "region_id" => fence.region_id,
            "peer_id" => fence.peer_id,
            "reason" => reason,
        );
    }

    fn witness_pre_step_fence_is_current(&self, fence: WitnessPreStepFence) -> bool {
        if let Some(peer) = self.ctx.try_get_peer(fence.region_id) {
            let peer_fsm = peer.peer_fsm.lock().unwrap();
            let epoch = peer_fsm.peer.region().get_region_epoch();
            return peer_fsm.peer.peer_id() == fence.peer_id
                && peer_fsm.peer.term() == fence.term
                && epoch.get_version() == fence.version
                && epoch.get_conf_ver() == fence.conf_ver;
        }
        // A first-message peer has no local FSM yet. Its triggering message
        // must remain parked and exactly match the selected identity.
        let Some(StoreMsg::RaftMessage(message)) = self.deferred_store_msg.as_ref() else {
            return false;
        };
        let epoch = message.get_region_epoch();
        message.get_region_id() == fence.region_id
            && message.get_to_peer().get_id() == fence.peer_id
            && message.get_message().get_term() == fence.term
            && epoch.get_version() == fence.version
            && epoch.get_conf_ver() == fence.conf_ver
    }

    /// Keep the triggering Store message on this worker before starting an
    /// async selection. In particular, new-peer creation has not yet reached
    /// `check_msg` or `maybe_create_peer`.
    #[allow(dead_code)] // Reserved for a future valid first-message plan path.
    fn park_store_msg_for_witness_pre_step(
        &mut self,
        message: StoreMsg,
        fence: WitnessPreStepFence,
    ) -> std::result::Result<(u64, Sender<WitnessPreStepCompletion>), StoreMsg> {
        if self.deferred_store_msg.is_some()
            || !matches!(
                &message,
                StoreMsg::RaftMessage(message)
                    if raft_message_matches_witness_pre_step(message, fence)
            )
        {
            return Err(message);
        }
        let Some(selection) = self.witness_pre_step.begin(fence) else {
            return Err(message);
        };
        self.deferred_store_msg = Some(message);
        self.deferred_peer_trigger_kind = WitnessPreStepKind::FullPlan;
        Ok(selection)
    }

    /// Keep one already received peer batch before `handle_msgs` or Ready.
    /// `receive_msgs` stops draining the peer channel until the independent
    /// selection completion releases this bounded batch.
    #[allow(dead_code)] // Tests the generic parking primitive directly.
    fn park_peer_inbox_for_witness_pre_step(
        &mut self,
        inbox: PeerInbox,
        trigger: usize,
        fence: WitnessPreStepFence,
    ) -> std::result::Result<(u64, Sender<WitnessPreStepCompletion>), PeerInbox> {
        if !self.deferred_peer_inboxes.is_empty()
            || self.deferred_peer_trigger.is_some()
            || inbox.msgs.get(trigger).is_none_or(|msg| {
                !matches!(
                    msg.as_ref(),
                    PeerMsg::RaftMessage(message)
                        if raft_message_matches_witness_pre_step(message, fence)
                )
            })
        {
            return Err(inbox);
        }
        let Some(selection) = self.witness_pre_step.begin(fence) else {
            return Err(inbox);
        };
        self.deferred_peer_inboxes.push_back(inbox);
        self.deferred_peer_trigger = Some(trigger);
        self.deferred_peer_trigger_kind = WitnessPreStepKind::FullPlan;
        Ok(selection)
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
    }

    fn handle_store_msg(&mut self) {
        let mut previously_deferred = mem::take(&mut self.deferred_owner_store_msgs);
        loop {
            let msg = match self.deferred_store_msg.take() {
                Some(msg) => msg,
                None => match previously_deferred.pop_front() {
                    Some(msg) => msg,
                    None => match self.store_fsm.receiver.try_recv() {
                        Ok(msg) => msg,
                        Err(_) => break,
                    },
                },
            };
            if self.witness_pre_step.is_blocked() {
                // Park only the first Store message. Admission completion is
                // delivered by a separate channel, not behind this receiver.
                self.deferred_store_msg = Some(msg);
                break;
            }
            if self.defer_store_msg_for_witness_owner(&msg) {
                if !matches!(&msg, StoreMsg::Tick | StoreMsg::RaftMessage(_)) {
                    self.deferred_owner_store_msgs.push_back(msg);
                }
                continue;
            }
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
        self.deferred_owner_store_msgs.extend(previously_deferred);
        if !self.witness_pre_step.is_blocked()
            && self.store_fsm.start_time.is_some()
            && self.store_fsm.last_tick.saturating_elapsed().as_millis() as u64
                > self.store_fsm.tick_millis
        {
            let mut store_handler = StoreMsgHandler::new(&mut self.store_fsm, &mut self.ctx);
            store_handler.handle_msg(StoreMsg::Tick);
            self.store_fsm.last_tick = Instant::now();
        }
    }

    fn has_unconfirmed_witness_owner(&self) -> bool {
        self.ctx
            .global
            .witness_drain_owner
            .as_ref()
            .and_then(|owner| owner.record())
            .is_some_and(|record| {
                record.io_used().ready_batches == 0
                    && self.admitted_witness_owner != Some(record.id())
            })
    }

    /// Do not let an unrelated Store message hide the owned apply completion
    /// behind it. Reliable work goes to a separate queue; network retries and
    /// optional periodic ticks can be regenerated.
    fn defer_store_msg_for_witness_owner(&mut self, message: &StoreMsg) -> bool {
        if self.has_unconfirmed_witness_owner() {
            return !matches!(
                message,
                StoreMsg::Tick
                    | StoreMsg::StoreUnreachable { .. }
                    | StoreMsg::GetRegionsInRange { .. }
                    | StoreMsg::GetRegionById { .. }
                    | StoreMsg::LatencyInspect { .. }
                    | StoreMsg::Stop
            );
        }
        let owner = self
            .ctx
            .global
            .witness_drain_owner
            .as_ref()
            .and_then(|owner| owner.record().map(|record| (owner, record)));
        if let Some((owner, record)) = owner.as_ref() {
            return match message {
                StoreMsg::ApplyResult { region_id, peer_id } => {
                    (*region_id, *peer_id) != (record.region_id(), record.peer_id())
                        || owner.phase(record.id()) != Some(DrainPhase::Active)
                }
                StoreMsg::Tick
                | StoreMsg::StoreUnreachable { .. }
                | StoreMsg::PeerStartupActivated(_)
                | StoreMsg::PeerStartupConnected(_)
                | StoreMsg::GetRegionsInRange { .. }
                | StoreMsg::GetRegionById { .. }
                | StoreMsg::LatencyInspect { .. }
                | StoreMsg::Start { .. }
                | StoreMsg::Stop => false,
                #[cfg(any(test, feature = "testexport"))]
                StoreMsg::QueryColdPeerStates { .. } | StoreMsg::PdStoreHeartbeatTick => false,
                _ => true,
            };
        }
        if let StoreMsg::ApplyResult { region_id, .. } = message {
            if let Some(peer) = self.ctx.try_get_peer(*region_id) {
                if self.needs_local_witness_admission(&peer) {
                    if !self.deferred_peer_inboxes.iter().any(|inbox| {
                        inbox.peer.peer_fsm.lock().unwrap().peer.region_id == *region_id
                    }) {
                        self.deferred_peer_inboxes.push_back(PeerInbox {
                            peer,
                            msgs: vec![Box::new(PeerMsg::Tick)],
                        });
                    }
                    return true;
                }
            }
        }
        false
    }

    /// return true means channel is disconnected, return outer loop.
    fn receive_msgs(&mut self, inboxes: &mut Inboxes) -> std::result::Result<(), RecvTimeoutError> {
        if self.witness_pre_step.is_blocked() {
            return Ok(());
        }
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

    /// Begin admission for the first message in an existing peer inbox. The
    /// inbox itself remains in the caller's deferred queue. Returning false
    /// means an existing owner can process it through its funded Ready path,
    /// or fresh local resource relief has made the drain plan obsolete.
    /// Whether the witness still holds a checkpointed prefix it may reclaim.
    /// A pressure verdict only authorizes work while this is true.
    fn witness_gc_pending(&self, peer: &Peer) -> bool {
        let store = peer.get_store();
        store.witness_gc_limit().unwrap_or_default() > store.truncated_index()
    }

    fn try_begin_witness_pre_step(&mut self, inbox: &mut PeerInbox) -> bool {
        let Some(input) = inbox.msgs.first().map(|message| message.as_ref()) else {
            return false;
        };
        let mut peer_fsm = inbox.peer.peer_fsm.lock().unwrap();
        let epoch = peer_fsm.peer.region().get_region_epoch();
        let fence = WitnessPreStepFence {
            region_id: peer_fsm.peer.region_id,
            peer_id: peer_fsm.peer.peer_id(),
            term: peer_fsm.peer.term(),
            version: epoch.get_version(),
            conf_ver: epoch.get_conf_ver(),
        };
        let full_plan = matches!(input, PeerMsg::RaftMessage(message)
            if raft_message_matches_witness_pre_step(message, fence)
                && raft_message_requests_witness_owner(message));
        let owner = self
            .ctx
            .global
            .witness_drain_owner
            .as_ref()
            .and_then(|owner| owner.record().map(|record| (owner, record)));
        if owner.as_ref().is_some_and(|(_, record)| {
            record.region_id() == fence.region_id && record.peer_id() == fence.peer_id
        }) {
            // Active owners use their prepaid Ready path. Frozen owners let
            // the peer classify each packet: current, non-advancing leader
            // heartbeats preserve quorum, while persistent work is rejected.
            return false;
        }
        let pressure_progress = peer_fsm.peer.get_store().witness_pressure_progress();
        let normal_resources = peer_fsm
            .peer
            .witness_pressure
            .as_ref()
            .is_some_and(|pressure| {
                pressure.has_normal_resources(pressure_progress, &self.ctx.cfg)
            });
        let local_window_needed = self
            .ctx
            .global
            .witness_drain_owner
            .as_ref()
            .is_some_and(|owner| owner.has_idle_bundle())
            || witness_election_input(input)
            || peer_fsm.peer.need_campaign
            || peer_fsm.peer.get_role() != raft::StateRole::Follower
            || peer_fsm
                .peer
                .raft_group
                .raft
                .election_elapsed
                .saturating_add(1)
                >= self.ctx.cfg.raft_election_timeout_ticks
            || (self.witness_gc_pending(&peer_fsm.peer)
                && peer_fsm
                    .peer
                    .witness_pressure
                    .as_ref()
                    .is_some_and(|pressure| pressure.should_gc_checkpointed_prefix(&self.ctx.cfg)));
        // Pressure alone is not work: with nothing left to reclaim and no
        // election to fund, the window would be handed off immediately and
        // re-opened by the next heartbeat, sealing the store on every message.
        let pressure_work_pending = self.witness_gc_pending(&peer_fsm.peer)
            || witness_election_input(input)
            || peer_fsm.peer.need_campaign
            || peer_fsm.peer.get_role() != raft::StateRole::Follower
            || peer_fsm
                .peer
                .raft_group
                .raft
                .election_elapsed
                .saturating_add(1)
                >= self.ctx.cfg.raft_election_timeout_ticks;
        let local_recovery = !full_plan
            && owner.is_none()
            && ((!normal_resources && pressure_work_pending)
                || self
                    .ctx
                    .global
                    .witness_drain_owner
                    .as_ref()
                    .is_some_and(|owner| {
                        needs_held_witness_recovery_window(
                            &peer_fsm.peer,
                            owner,
                            witness_election_input(input),
                        )
                    }))
            && local_window_needed
            && peer_fsm.peer.is_witness()
            && witness_local_control_input(input);
        if !full_plan && !local_recovery {
            return false;
        }
        if full_plan && owner.is_none() && normal_resources {
            // Full can still be retransmitting the previous plan while its
            // last report says an owner is retiring. Do not select another
            // owner after physical clear when a fresh local sample proves
            // relief. Preserve the nonce so the ordinary heartbeat publishes
            // Normal and lets Full reopen business admission.
            drop(peer_fsm);
            for message in &mut inbox.msgs {
                if let PeerMsg::RaftMessage(message) = message.as_mut() {
                    if raft_message_matches_witness_pre_step(message, fence)
                        && raft_message_requests_witness_owner(message)
                    {
                        message.mut_witness_log_pressure().clear_drain_plan();
                    }
                }
            }
            return false;
        }
        let kind = if local_recovery {
            WitnessPreStepKind::LocalRecovery
        } else {
            WitnessPreStepKind::FullPlan
        };
        if local_recovery {
            peer_fsm
                .peer
                .schedule_witness_pressure_sample(&self.ctx.raft_ctx);
        }
        let request = owner.is_none().then(|| match kind {
            WitnessPreStepKind::FullPlan => witness_suffix::WitnessSuffixRequest::capture(
                &peer_fsm.peer,
                witness_suffix::MAX_WITNESS_SUFFIX_ENTRIES,
                witness_suffix::MAX_WITNESS_SUFFIX_ENCODED_BYTES,
            ),
            WitnessPreStepKind::LocalRecovery => {
                witness_suffix::WitnessSuffixRequest::capture_recovery(
                    &peer_fsm.peer,
                    witness_suffix::MAX_WITNESS_SUFFIX_ENTRIES,
                    witness_suffix::MAX_WITNESS_SUFFIX_ENCODED_BYTES,
                )
            }
        });
        drop(peer_fsm);

        let Some((generation, completion_tx)) = self.witness_pre_step.begin(fence) else {
            return false;
        };
        assert!(self.deferred_peer_trigger.replace(0).is_none());
        self.deferred_peer_trigger_kind = kind;
        let Some(request) = request.flatten() else {
            warn!(
                "deny witness owner because Store is busy or suffix cannot be captured";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
                "store_owner_busy" => owner.is_some(),
            );
            Self::complete_witness_pre_step(
                generation,
                fence,
                &completion_tx,
                WitnessPreStepResult::Denied,
            );
            return true;
        };

        // Publish every earlier Store batch before the barrier. LogOnly Stores
        // have no auxiliary Raft workers, so its completion is the complete
        // durable metadata frontier for this selector.
        persist_states(&mut self.ctx, &self.io_sender);
        let (barrier_tx, barrier_rx) = sync_channel(1);
        if self
            .io_sender
            .send(Some(IoWorkerTask::Barrier {
                completion: barrier_tx,
            }))
            .is_err()
        {
            Self::complete_witness_pre_step(
                generation,
                fence,
                &completion_tx,
                WitnessPreStepResult::Denied,
            );
        } else {
            self.witness_pre_step_work = Some(WitnessPreStepWork::AwaitingIoBarrier {
                kind,
                generation,
                fence,
                request,
                completion_tx,
                barrier_rx,
            });
        }
        true
    }

    fn needs_local_witness_admission(&self, peer: &PeerStates) -> bool {
        let Some(owner) = self.ctx.global.witness_drain_owner.as_ref() else {
            return false;
        };
        if owner.record().is_some() {
            return false;
        }
        let fsm = peer.peer_fsm.lock().unwrap();
        if !fsm.peer.is_witness() {
            return false;
        }
        let pressure_progress = fsm.peer.get_store().witness_pressure_progress();
        (!fsm.peer.witness_pressure.as_ref().is_some_and(|pressure| {
            pressure.has_normal_resources(pressure_progress, &self.ctx.cfg)
        }) || needs_held_witness_recovery_window(&fsm.peer, owner, false))
            && (owner.has_idle_bundle()
                || fsm.peer.need_campaign
                || fsm.peer.get_role() != raft::StateRole::Follower
                || fsm.peer.raft_group.raft.election_elapsed.saturating_add(1)
                    >= self.ctx.cfg.raft_election_timeout_ticks
                || fsm
                    .peer
                    .witness_pressure
                    .as_ref()
                    .is_some_and(|pressure| pressure.should_gc_checkpointed_prefix(&self.ctx.cfg)))
    }

    /// Keep reliable callbacks for other Regions without blocking this
    /// owner's independent IO/apply completions. Inspect each queued inbox at
    /// most once per round so a deferred Region cannot spin at the head.
    fn defer_peer_input_for_witness_owner(&mut self, inbox: &mut PeerInbox) -> bool {
        let record = self
            .ctx
            .global
            .witness_drain_owner
            .as_ref()
            .and_then(|owner| owner.record().map(|record| (owner, record)));
        let mut fsm = inbox.peer.peer_fsm.lock().unwrap();
        let region_id = fsm.peer.region_id;
        let blocked = if let Some((owner, record)) = record.as_ref() {
            (record.region_id(), record.peer_id()) != (region_id, fsm.peer.peer_id())
                || owner.phase(record.id()) != Some(DrainPhase::Active)
        } else {
            self.local_witness_retry_at
                .get(&region_id)
                .is_some_and(|deadline| StdInstant::now() < *deadline)
                && self
                    .ctx
                    .global
                    .witness_drain_owner
                    .as_ref()
                    .is_some_and(|owner| owner.record().is_none())
        };
        if !blocked {
            return false;
        }
        let normal = fsm.peer.witness_pressure.as_ref().is_some_and(|pressure| {
            let pressure_progress = fsm.peer.get_store().witness_pressure_progress();
            pressure.has_normal_resources(pressure_progress, &self.ctx.cfg)
        });
        if record.is_none() && normal {
            self.local_witness_retry_at.remove(&region_id);
            return false;
        }
        // Foreign/frozen peers cannot run the ticks that normally refresh
        // resources. Keep this read-only, coalesced sampling alive while their
        // persistent work waits, so an expired healthy sample does not force
        // another recovery owner immediately after physical clear.
        if fsm.peer.is_witness() && !fsm.stopped && !fsm.peer.pending_remove {
            fsm.peer.schedule_witness_pressure_sample(&self.ctx);
        }
        let mut runnable = Vec::new();
        let mut deferred = Vec::new();
        let dependent_owner = record.as_ref().filter(|(owner, record)| {
            record.is_recovery_only()
                && owner.phase(record.id()) == Some(DrainPhase::Active)
                && record.region_id() != region_id
                && self
                    .ctx
                    .try_get_peer(record.region_id())
                    .is_some_and(|source| {
                        let source = source.peer_fsm.lock().unwrap();
                        source.peer.peer_id() == record.peer_id()
                            && witness_admission::witness_has_parent_region(&source.peer, region_id)
                    })
        });
        for mut input in mem::take(&mut inbox.msgs) {
            let safe = match input.as_mut() {
                PeerMsg::CasualMessage(
                    CasualMessage::WitnessResources { .. }
                    | CasualMessage::WitnessE2eRegionState { .. },
                ) => true,
                PeerMsg::RaftMessage(message) => {
                    let safe = !message.get_is_tombstone()
                        && !message.has_merge_target()
                        && !message.has_extra_msg()
                        && fsm.peer.is_initialized()
                        && message.get_to_peer().get_id() == fsm.peer.peer_id()
                        // A missing ConfChange may introduce this Full leader.
                        // ACK activity at the frozen commit while retaining the
                        // exact Region range and rejecting stale configuration.
                        && message.get_region_epoch().get_version()
                            == fsm.peer.region().get_region_epoch().get_version()
                        && message.get_region_epoch().get_conf_ver()
                            >= fsm.peer.region().get_region_epoch().get_conf_ver()
                        && fsm
                            .peer
                            .prepare_frozen_witness_heartbeat(message.mut_message());
                    if safe && message.has_witness_log_pressure() {
                        message.mut_witness_log_pressure().clear_drain_plan();
                    }
                    safe
                }
                _ => false,
            };
            if safe {
                runnable.push(input);
            } else if valid_witness_election(input.as_ref(), &fsm.peer)
                || (matches!(input.as_ref(), PeerMsg::Tick)
                    && fsm.peer.is_witness()
                    && fsm.peer.is_leader()
                    && !fsm.stopped
                    && !fsm.peer.pending_remove
                    && dependent_owner.is_some())
            {
                // An ancestor demand takes priority over an unrelated vote
                // retained during seal. Otherwise that bounded slot could
                // prevent the dependent owner from yielding at all.
                let ancestor = self
                    .deferred_witness_control
                    .as_ref()
                    .is_none_or(|pending| pending.fence.region_id != region_id)
                    && dependent_owner.is_some_and(|(owner, record)| {
                        owner.request_parent_recovery(record.id(), region_id)
                    });
                let frozen = self.deferred_witness_control.is_none()
                    && record.as_ref().is_some_and(|(owner, record)| {
                        owner.phase(record.id()) != Some(DrainPhase::Active)
                    });
                if ancestor || frozen {
                    info!("retain witness recovery control until physical owner clear";
                        "region_id" => region_id,
                        "ancestor_handoff" => ancestor);
                    let epoch = fsm.peer.region().get_region_epoch();
                    self.deferred_witness_control = Some(WitnessDeferredControl {
                        fence: WitnessPreStepFence {
                            region_id,
                            peer_id: fsm.peer.peer_id(),
                            term: fsm.peer.term(),
                            version: epoch.get_version(),
                            conf_ver: epoch.get_conf_ver(),
                        },
                        inbox: PeerInbox {
                            peer: inbox.peer.clone(),
                            msgs: vec![input],
                        },
                    });
                }
            } else if !matches!(input.as_ref(), PeerMsg::Tick | PeerMsg::RaftMessage(_)) {
                deferred.push(input);
            }
        }
        drop(fsm);
        drop(record);
        if !runnable.is_empty() {
            PeerInbox {
                peer: inbox.peer.clone(),
                msgs: runnable,
            }
            .process(&mut self.ctx, &self.apply_pool, &mut []);
        }
        inbox.msgs = deferred;
        true
    }

    /// Keep the immutable owner quote valid before raft-rs can append or
    /// overwrite anything. Duplicate entries must match the already funded
    /// local term, except a funded recovery no-op may replace an uncommitted
    /// suffix. New entries are limited to recovery no-ops or the exact
    /// SwitchMemTable/flush command family priced by the Full drain plan.
    /// Invalid Appends and incoming snapshots are dropped individually so
    /// election and transfer messages in the same inbox can still make
    /// progress without PD.
    fn filter_active_witness_owner_messages(&mut self, inbox: &mut PeerInbox) {
        let Some((owner, record)) = self
            .ctx
            .global
            .witness_drain_owner
            .as_ref()
            .and_then(|owner| owner.record().map(|record| (owner, record)))
        else {
            return;
        };
        if owner.phase(record.id()) != Some(DrainPhase::Active) {
            return;
        }
        let peer_fsm = inbox.peer.peer_fsm.lock().unwrap();
        if peer_fsm.peer.region_id != record.region_id()
            || peer_fsm.peer.peer_id() != record.peer_id()
        {
            return;
        }
        let region_id = record.region_id();
        let peer_id = record.peer_id();
        let mut accepted_through = record.accepted_through();
        let mut committed = peer_fsm.peer.raft_group.raft.raft_log.committed;
        let mut control_remaining = record.remaining_full_control_entries();
        let mut recovery_logs_remaining = record.remaining_recovery_log_entries();
        let mut staged_terms = HashMap::<u64, u64>::new();
        let admitted_trigger = self.admitted_witness_trigger.filter(|(fence, owner_id)| {
            *owner_id == record.id() && fence.region_id == region_id && fence.peer_id == peer_id
        });
        let mut trigger_released = false;
        inbox.msgs.retain(|message| {
            let PeerMsg::RaftMessage(message) = message.as_ref() else {
                return true;
            };
            if message.get_region_id() != region_id || message.get_to_peer().get_id() != peer_id {
                return true;
            }
            let raft_message = message.get_message();
            if admitted_trigger.is_some_and(|(fence, _)| {
                !trigger_released
                    && raft_message_matches_witness_pre_step(message, fence)
                    && raft_message_requests_witness_owner(message)
            }) {
                // This exact packet was projected before owner selection. It
                // may legitimately overwrite the pre-owner uncommitted tail.
                trigger_released = true;
                if raft_message.get_term() >= peer_fsm.peer.term() {
                    committed = committed.max(raft_message.get_commit().min(accepted_through));
                }
                return true;
            }
            if raft_message.get_msg_type() == raft::eraftpb::MessageType::MsgSnapshot {
                warn!(
                    "drop snapshot after witness owner selection";
                    "region_id" => region_id,
                    "peer_id" => peer_id,
                    "from" => raft_message.get_from(),
                );
                return false;
            }
            if raft_message.get_msg_type() != raft::eraftpb::MessageType::MsgAppend
                || raft_message.get_entries().is_empty()
            {
                if raft_message.get_msg_type() == raft::eraftpb::MessageType::MsgHeartbeat
                    && raft_message.get_term() >= peer_fsm.peer.term()
                {
                    // Later packets in this inbox must not overwrite a prefix
                    // that an earlier heartbeat could have committed.
                    committed = committed.max(raft_message.get_commit().min(accepted_through));
                } else if raft_message.get_msg_type() == raft::eraftpb::MessageType::MsgAppend
                    && raft_message.get_term() >= peer_fsm.peer.term()
                {
                    committed = committed.max(
                        raft_message.get_commit().min(raft_message.get_index()).min(accepted_through),
                    );
                }
                return true;
            }

            let mut next_accepted = accepted_through;
            let mut next_control = control_remaining;
            let mut next_recovery = recovery_logs_remaining;
            let mut additions = Vec::new();
            let mut overwritten_from = None;
            if raft_message.get_entries().windows(2).any(|pair| {
                pair[0].get_index().checked_add(1) != Some(pair[1].get_index())
            }) {
                return false;
            }
            let allowed = raft_message.get_entries().iter().all(|entry| {
                if entry.get_index() <= next_accepted {
                    let term = staged_terms.get(&entry.get_index()).copied().or_else(|| {
                        peer_fsm
                            .peer
                            .raft_group
                            .raft
                            .raft_log
                            .term(entry.get_index())
                            .ok()
                    });
                    if term == Some(entry.get_term()) {
                        return true;
                    }
                    if entry.get_index() <= committed
                        || !super::witness_pressure::is_witness_recovery_noop(entry)
                    {
                        return false;
                    }
                    // Raft discards the entire conflicting tail. Its physical
                    // debt stays charged, while the replacement consumes a new
                    // protected log entry. Do not treat the discarded terms as
                    // free retries in a later packet from the same inbox.
                    next_accepted = entry.get_index() - 1;
                    overwritten_from = Some(entry.get_index());
                }
                if entry.get_index() != next_accepted.saturating_add(1) {
                    return false;
                }
                let recovery_noop = super::witness_pressure::is_witness_recovery_noop(entry);
                if recovery_noop {
                    let Some(remaining) = next_recovery.checked_sub(1) else {
                        return false;
                    };
                    next_recovery = remaining;
                } else if super::witness_pressure::is_witness_drain_control_entry(entry) {
                    let Some(remaining) = next_control.checked_sub(1) else {
                        return false;
                    };
                    next_control = remaining;
                } else {
                    return false;
                }
                next_accepted = entry.get_index();
                additions.push((entry.get_index(), entry.get_term()));
                true
            });
            if !allowed {
                let first = raft_message.get_entries().first();
                warn!(
                    "drop unquoted Append after witness owner selection";
                    "region_id" => region_id,
                    "peer_id" => peer_id,
                    "from" => raft_message.get_from(),
                    "term" => raft_message.get_term(),
                    "accepted_through" => accepted_through,
                    "control_remaining" => control_remaining,
                    "recovery_logs_remaining" => recovery_logs_remaining,
                    "append_prev_index" => raft_message.get_index(),
                    "first_index" => first.map(|entry| entry.get_index()),
                    "last_index" => raft_message.get_entries().last().map(|entry| entry.get_index()),
                    "first_entry_type" => ?first.map(|entry| entry.get_entry_type()),
                    "first_entry_data_bytes" => first.map(|entry| entry.get_data().len()),
                    "first_entry_context_bytes" => first.map(|entry| entry.get_context().len()),
                    "first_entry_is_business" => first.map(super::witness_pressure::is_business_entry),
                    "first_entry_is_drain_control" => first.map(super::witness_pressure::is_witness_drain_control_entry),
                );
                return false;
            }
            accepted_through = next_accepted;
            control_remaining = next_control;
            recovery_logs_remaining = next_recovery;
            if let Some(from) = overwritten_from {
                staged_terms.retain(|index, _| *index < from);
            }
            staged_terms.extend(additions);
            if raft_message.get_term() >= peer_fsm.peer.term() {
                // Append commits only through the last entry it matched, not
                // through an unrelated retained suffix beyond this packet.
                committed = committed.max(
                    raft_message.get_commit().min(
                        raft_message.get_entries().last().unwrap().get_index(),
                    ),
                );
            }
            true
        });
        if trigger_released {
            self.admitted_witness_trigger = None;
        }
    }

    fn process_inboxes(
        &mut self,
        inboxes: &mut VecDeque<PeerInbox>,
        statistics: &mut [InboxPeerStat],
    ) {
        let mut remaining = inboxes.len();
        while remaining != 0 {
            remaining -= 1;
            let mut inbox = inboxes.pop_front().unwrap();
            if self.witness_pre_step.is_blocked() {
                inboxes.push_front(inbox);
                break;
            }
            if self.ctx.cfg.store_capability == StoreCapability::LogOnly {
                if self.has_unconfirmed_witness_owner() {
                    // A timed-out selector may finish IO before its late
                    // completion is drained. Do not publish its first marker
                    // until that exact completion is accepted or cancelled.
                    inboxes.push_front(inbox);
                    break;
                }
                if self.defer_peer_input_for_witness_owner(&mut inbox) {
                    if !inbox.msgs.is_empty() {
                        inboxes.push_back(inbox);
                    }
                    continue;
                }
                self.filter_active_witness_owner_messages(&mut inbox);
                let local_admission = self.needs_local_witness_admission(&inbox.peer);
                let trigger = inbox.msgs.iter().position(|message| {
                    (local_admission && witness_local_control_input(message))
                        || witness_election_input(message)
                        || matches!(
                            message.as_ref(),
                            PeerMsg::RaftMessage(message)
                                if raft_message_requests_witness_owner(message)
                        )
                });
                if let Some(trigger) = trigger {
                    if trigger > 0 {
                        let tail = inbox.msgs.split_off(trigger);
                        let peer = inbox.peer.clone();
                        inbox.process(&mut self.ctx, &self.apply_pool, statistics);
                        inboxes.push_front(PeerInbox { peer, msgs: tail });
                        remaining += 1;
                        continue;
                    }
                    if self.try_begin_witness_pre_step(&mut inbox) {
                        inboxes.push_front(inbox);
                        break;
                    }
                }
            }
            inbox.process(&mut self.ctx, &self.apply_pool, statistics);
        }
    }

    /// Answer status commands without stepping Raft or polling Ready. They
    /// must remain observable while a selector or physical owner parks all
    /// persistent input, including an earlier command in the same inbox.
    fn process_witness_status_commands(&mut self, inboxes: &mut VecDeque<PeerInbox>) {
        for inbox in inboxes.iter_mut() {
            if !inbox.msgs.iter().any(|input| {
                matches!(input.as_ref(), PeerMsg::RaftCommand(cmd) if cmd.request.has_status_request())
            }) {
                continue;
            }
            let mut fsm = inbox.peer.peer_fsm.lock().unwrap();
            let mut remaining = Vec::with_capacity(inbox.msgs.len());
            for input in inbox.msgs.drain(..) {
                if !matches!(input.as_ref(), PeerMsg::RaftCommand(cmd) if cmd.request.has_status_request())
                {
                    remaining.push(input);
                    continue;
                }
                let PeerMsg::RaftCommand(command) = *input else {
                    unreachable!();
                };
                if fsm.stopped || fsm.peer.pending_remove {
                    notify_req_region_removed(fsm.region_id(), command.callback);
                    continue;
                }
                let result = PeerMsgHandler::new(&mut fsm, &mut self.ctx)
                    .pre_propose_raft_command(&command.request);
                let response = match result {
                    Ok(Some(response)) => response,
                    Err(error) => cmd_resp::new_error(error),
                    Ok(None) => unreachable!("status commands never enter Raft"),
                };
                command.callback.invoke_with_response(response);
            }
            inbox.msgs = remaining;
        }
        inboxes.retain(|inbox| !inbox.msgs.is_empty());
    }

    fn process_received_inboxes(
        &mut self,
        inboxes: Vec<PeerInbox>,
        statistics: &mut [InboxPeerStat],
    ) {
        if self.ctx.cfg.store_capability == StoreCapability::LogOnly
            || self.witness_pre_step.is_blocked()
            || !self.deferred_peer_inboxes.is_empty()
        {
            let mut pending = mem::take(&mut self.deferred_peer_inboxes);
            self.discard_stale_witness_inboxes(&mut pending);
            if let Some(inbox) = self.take_deferred_witness_control() {
                pending.push_front(inbox);
            }
            pending.extend(inboxes);
            if self.ctx.cfg.store_capability == StoreCapability::LogOnly {
                self.process_witness_status_commands(&mut pending);
            }
            self.process_inboxes(&mut pending, statistics);
            self.deferred_peer_inboxes = pending;
        } else {
            // Preserve the existing allocation-free hot path until a finite
            // owner plan enables selection in production.
            inboxes.into_iter().for_each(|mut inbox| {
                inbox.process(&mut self.ctx, &self.apply_pool, statistics);
            });
        }
    }

    /// A deferred inbox can outlive removal or split-time replacement, even
    /// when the replacement uses the same peer ID. Wait for admission and
    /// owner completions before releasing that inbox and its callbacks.
    fn discard_stale_witness_inboxes(&mut self, pending: &mut VecDeque<PeerInbox>) {
        if pending.is_empty()
            || self.ctx.cfg.store_capability != StoreCapability::LogOnly
            || self.witness_pre_step.is_blocked()
            || self.witness_pre_step_work.is_some()
            || self.deferred_peer_trigger.is_some()
            || self
                .ctx
                .global
                .witness_drain_owner
                .as_ref()
                .is_some_and(|owner| owner.record().is_some())
        {
            return;
        }

        pending.retain_mut(|inbox| {
            let region_id = inbox.peer.peer_fsm.lock().unwrap().region_id();
            if self
                .ctx
                .try_get_peer(region_id)
                .is_some_and(|current| Arc::ptr_eq(&current.peer_fsm, &inbox.peer.peer_fsm))
            {
                return true;
            }
            for message in inbox.msgs.drain(..) {
                self.handle_missing_peer_message(region_id, *message);
            }
            false
        });
    }

    /// The retained recovery control gets the first input after physical clear,
    /// before another peer can take the idle ticket again. Ancestor recovery
    /// takes priority over an unrelated election retained during seal.
    /// A replaced peer or changed Raft image cannot reuse an old demand.
    fn take_deferred_witness_control(&mut self) -> Option<PeerInbox> {
        if self
            .ctx
            .global
            .witness_drain_owner
            .as_ref()
            .is_some_and(|owner| owner.record().is_some())
        {
            return None;
        }
        let demand = self.deferred_witness_control.take()?;
        let current = self.ctx.try_get_peer(demand.fence.region_id)?;
        if !Arc::ptr_eq(&current.peer_fsm, &demand.inbox.peer.peer_fsm) {
            return None;
        }
        let fsm = current.peer_fsm.lock().unwrap();
        let epoch = fsm.peer.region().get_region_epoch();
        if fsm.stopped
            || fsm.peer.peer_id() != demand.fence.peer_id
            || fsm.peer.term() != demand.fence.term
            || epoch.get_version() != demand.fence.version
            || epoch.get_conf_ver() != demand.fence.conf_ver
        {
            return None;
        }
        Some(demand.inbox)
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
        self.handle_missing_peer_message(region_id, *msg);
    }

    fn handle_missing_peer_message(&mut self, region_id: u64, msg: PeerMsg) {
        match msg {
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
                source: SplitSource::Load,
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
        if cfg.store_capability == StoreCapability::LogOnly || cfg.aux_worker_count == 0 {
            self.active_aux_count = 0;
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
        let mut ctx = RaftContext::new(ctx);
        ctx.owner_io_sender = Some(io_sender.clone());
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

fn persist_states(ctx: &mut RaftContext, io_sender: &Sender<Option<IoWorkerTask>>) {
    if ctx.persist_readies.is_empty()
        && ctx.raft_wb.is_empty()
        && ctx.drain_token.is_none()
        && ctx.dfs_file_adoptions.is_empty()
        && ctx.add_dependents.borrow().is_empty()
        && ctx.remove_dependents.is_empty()
    {
        return;
    }
    let mut raft_wb = mem::take(&mut ctx.raft_wb);
    let readies = mem::take(&mut ctx.persist_readies);
    let drain_token = ctx.drain_token.take();
    let dfs_file_adoptions = mem::take(&mut ctx.dfs_file_adoptions);
    let add_dependents = mem::take(ctx.add_dependents.get_mut());
    let remove_dependents = mem::take(&mut ctx.remove_dependents);
    prepare_and_apply_raft_batch(
        &ctx.global.engines.raft,
        &mut raft_wb,
        drain_token.as_ref(),
        &readies,
        &dfs_file_adoptions,
        &add_dependents,
        &remove_dependents,
    );
    let raft_wb_entry_trackers = mem::take(&mut ctx.raft_wb_entry_trackers);
    let io_task = IoTask {
        dfs_file_adoptions,
        raft_wb,
        drain_token,
        readies,
        add_dependents,
        remove_dependents,
        raft_wb_entry_trackers,
        send_time: Instant::now(),
    };
    io_sender.send(Some(IoWorkerTask::IoTask(io_task))).unwrap();
}

impl RaftContext {
    /// Publish optional state cleanup only after its exact ordinary IO quote
    /// is funded. It neither joins an earlier Store batch nor borrows a drain
    /// owner's allowance. Denial leaves metadata unchanged for a later retry.
    pub(crate) fn try_publish_optional_state(&mut self, mut batch: WriteBatch) -> bool {
        if batch.is_empty()
            || self
                .global
                .witness_drain_owner
                .as_ref()
                .is_some_and(|owner| owner.record().is_some())
            || !self.raft_wb.is_empty()
            || !self.persist_readies.is_empty()
            || self.drain_token.is_some()
            || !self.dfs_file_adoptions.is_empty()
            || !self.add_dependents.borrow().is_empty()
            || !self.remove_dependents.is_empty()
            || !self.raft_wb_entry_trackers.is_empty()
        {
            return false;
        }
        let Some(sender) = self.owner_io_sender.as_ref() else {
            return false;
        };
        validate_prepaid_owner_batch(&batch, None, &[], &[], &[], &[])
            .expect("optional cleanup must not contain owner state");
        let raft = &self.global.engines.raft;
        if let Err(error) = raft.prepare_io(&mut batch) {
            debug!("defer optional Raft state cleanup"; "error" => %error);
            return false;
        }
        raft.apply(&batch);
        sender
            .send(Some(IoWorkerTask::IoTask(IoTask {
                dfs_file_adoptions: Vec::new(),
                readies: Vec::new(),
                raft_wb: batch,
                drain_token: None,
                add_dependents: Vec::new(),
                remove_dependents: Vec::new(),
                raft_wb_entry_trackers: Vec::new(),
                send_time: Instant::now(),
            })))
            .expect("publish funded optional state cleanup");
        true
    }

    /// Flush earlier Store/peer writes before an owner state-only publication.
    /// A pending write for this owner without a ticket is a programming error:
    /// publishing its new applied cursor could otherwise certify old debt.
    /// Root state and another peer image for the same Region are ambiguous
    /// owner side effects, so defer those shapes until they have their own
    /// owner publication protocol.
    pub(crate) fn flush_before_owner_state(&mut self, owner_region_id: u64, owner_peer_id: u64) {
        let has_unfunded_owner_write = self.drain_token.is_none()
            && (self
                .dfs_file_adoptions
                .iter()
                .any(|change_set| change_set.get_shard_id() == owner_region_id)
                || self
                    .add_dependents
                    .borrow()
                    .iter()
                    .any(|(parent, dependent)| {
                        *parent == owner_region_id || *dependent == owner_region_id
                    })
                || self.remove_dependents.iter().any(|(parent, dependent)| {
                    *parent == owner_region_id || *dependent == owner_region_id
                })
                || (!self.raft_wb.is_empty() && {
                    // The map can collapse two peer IDs for one Region; compare
                    // its size with the batch to reject that ambiguous shape.
                    let peers = self.raft_wb.get_region_peer_map();
                    self.raft_wb.get_truncated_idx(owner_peer_id).is_some()
                        || self.raft_wb.get_truncated_idx(0).is_some()
                        || peers.contains_key(&owner_region_id)
                        || peers.len() != self.raft_wb.len()
                }));
        // A Ready with no persistent work still needs an ordered callback
        // (for example a follower heartbeat). Its identity alone is not owner
        // IO: only the actual batch and ordered effects above need funding.
        // Flushing that callback before a state publication/seal is safe even
        // if an unrelated peer's batch precedes it in this Store loop.
        assert!(
            !has_unfunded_owner_write,
            "unfunded owner peer write precedes post-apply publication"
        );
        let sender = self
            .owner_io_sender
            .as_ref()
            .expect("LogOnly owner has no Raft IO sender")
            .clone();
        persist_states(self, &sender);
        assert!(self.raft_wb.is_empty() && self.persist_readies.is_empty());
        assert!(self.dfs_file_adoptions.is_empty() && self.remove_dependents.is_empty());
        assert!(self.add_dependents.borrow().is_empty());
        assert!(self.raft_wb_entry_trackers.is_empty());
    }

    /// Publish exactly the batch prepaid by StoreDrainOwner. The producer
    /// mutates no other Raft write batch between preparation and this call.
    pub(crate) fn publish_owner_state(&mut self, batch: WriteBatch, token: DrainWriteToken) {
        assert!(self.raft_wb.is_empty() && self.persist_readies.is_empty());
        assert!(self.dfs_file_adoptions.is_empty() && self.remove_dependents.is_empty());
        assert!(self.add_dependents.borrow().is_empty());
        assert!(self.raft_wb_entry_trackers.is_empty());
        assert!(self.drain_token.is_none());
        let (owner_region_id, owner_peer_id) = token.peer();
        self.raft_wb = batch;
        self.drain_token = Some(token);
        self.flush_before_owner_state(owner_region_id, owner_peer_id);
    }

    /// Replace a validated online Ready with its identical prepaid projection
    /// and publish the writes, Ready callback, and ordered topology effects as
    /// one isolated IO task. Dependency additions have already installed their
    /// conservative GC pins; IO retains their identities but never replays
    /// them.
    pub(crate) fn publish_owner_ready(
        &mut self,
        batch: WriteBatch,
        effects: witness_admission::WitnessReadyEffects,
        token: DrainWriteToken,
    ) {
        assert!(self.drain_token.is_none());
        assert_eq!(self.persist_readies.len(), 1);
        assert_eq!(self.raft_wb_entry_trackers.len(), 1);
        let (owner_region_id, owner_peer_id) = token.peer();
        assert_eq!(
            (
                self.persist_readies[0].region_id,
                self.persist_readies[0].peer_id
            ),
            (owner_region_id, owner_peer_id)
        );
        let witness_admission::WitnessReadyEffects {
            dfs_file_adoptions,
            add_dependents,
            remove_dependents,
        } = effects;
        self.raft_wb = batch;
        self.dfs_file_adoptions = dfs_file_adoptions;
        *self.add_dependents.get_mut() = add_dependents;
        self.remove_dependents = remove_dependents;
        self.drain_token = Some(token);
        self.flush_before_owner_state(owner_region_id, owner_peer_id);
    }
}

// The token can only come from StoreDrainOwner::prepare_ready,
// prepare_projected_ready, or prepare_state_write. Each token captures the
// finalized logical writes; projected tokens additionally bind the private
// projection's ordered topology effects. Do not run generic prepare_io over
// the Store marker.
pub(crate) fn validate_prepaid_owner_batch(
    wb: &WriteBatch,
    drain_token: Option<&DrainWriteToken>,
    readies: &[PersistReady],
    dfs_file_adoptions: &[kvenginepb::ChangeSet],
    add_dependents: &[(u64, u64)],
    remove_dependents: &[(u64, u64)],
) -> std::result::Result<bool, &'static str> {
    let Some(token) = drain_token else {
        if wb.get_state(0, rfengine::DRAIN_OWNER_STATE_KEY).is_some() {
            return Err("Store drain marker is missing its task token");
        }
        return Ok(false);
    };
    let (region_id, peer_id) = token.peer();
    if wb
        .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
        .is_none_or(|marker| marker.is_empty())
    {
        return Err("Store drain Ready is missing its marker");
    }
    if token.authorizes_projected_ready() {
        if !valid_owner_store_state(wb, true) {
            return Err("projected Store drain Ready contains invalid Store state");
        }
        if !token.validates_task(
            wb,
            readies,
            dfs_file_adoptions,
            add_dependents,
            remove_dependents,
        ) {
            return Err("projected Store drain Ready changed after prepayment");
        }
        return Ok(true);
    }
    if readies.len() > 1
        || !dfs_file_adoptions.is_empty()
        || !add_dependents.is_empty()
        || !remove_dependents.is_empty()
    {
        return Err("Store drain write must have an isolated IO task");
    }
    if readies
        .first()
        .is_some_and(|ready| (ready.region_id, ready.peer_id) != (region_id, peer_id))
    {
        return Err("Store drain Ready belongs to another peer");
    }
    let peers = wb.get_region_peer_map();
    if !valid_owner_store_state(wb, true)
        || peers.len() != wb.len()
        || peers.into_iter().any(|(region_id, peer_id)| {
            (region_id, peer_id) != (0, 0) && (region_id, peer_id) != token.peer()
        })
    {
        return Err("Store drain write contains unrelated peer state");
    }
    if !token.validates_task(
        wb,
        readies,
        dfs_file_adoptions,
        add_dependents,
        remove_dependents,
    ) {
        return Err("Store drain write changed after prepayment");
    }
    Ok(true)
}

fn prepare_and_apply_raft_batch(
    engine: &rfengine::RfEngine,
    wb: &mut WriteBatch,
    drain_token: Option<&DrainWriteToken>,
    readies: &[PersistReady],
    dfs_file_adoptions: &[kvenginepb::ChangeSet],
    add_dependents: &[(u64, u64)],
    remove_dependents: &[(u64, u64)],
) {
    let prepaid = validate_prepaid_owner_batch(
        wb,
        drain_token,
        readies,
        dfs_file_adoptions,
        add_dependents,
        remove_dependents,
    )
    .expect("validate Store drain write isolation before apply");
    if wb.is_empty() {
        return;
    }
    if !prepaid {
        engine
            .prepare_io(wb)
            .unwrap_or_else(|error| panic!("reserve Raft Ready IO before apply: {}", error));
    }
    // RFEngine validates the exact funding ticket, marker length, peer images
    // and metadata shapes here and again on the IO worker before persistence.
    engine.apply(wb);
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

pub(crate) struct IoWorker {
    engine: rfengine::RfEngine,
    witness_drain_owner: Option<Arc<StoreDrainOwner>>,
    witness_reclaimer: WitnessReclaimer,
    dfs: Arc<dyn kvengine::dfs::Dfs>,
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

/// Driven by the joined IO worker, including when the removed peer no longer
/// has a mailbox. Pending asynchronous callbacks never hold up Store shutdown;
/// individual backend sync writes retain their usual blocking IO semantics.
struct WitnessReclaimer {
    seal: Option<DrainSeal>,
    refresh: Option<tokio::sync::oneshot::Receiver<()>>,
    next_poll: StdInstant,
    observed_phase: Option<(uuid::Uuid, DrainPhase)>,
}

impl WitnessReclaimer {
    fn new() -> Self {
        Self {
            seal: None,
            refresh: None,
            next_poll: StdInstant::now(),
            observed_phase: None,
        }
    }

    fn has_work(&self, owner: &StoreDrainOwner) -> bool {
        owner.record().is_some_and(|record| {
            matches!(
                owner.phase(record.id()),
                Some(
                    DrainPhase::CheckpointSealing
                        | DrainPhase::Sealing
                        | DrainPhase::Sealed
                        | DrainPhase::Clearing
                )
            ) || (record.state() == DrainOwnerState::Tombstoned
                && owner.phase(record.id()) == Some(DrainPhase::Tombstoned))
        })
    }

    fn start_active_seal(
        &mut self,
        owner_id: uuid::Uuid,
        owner: &StoreDrainOwner,
        engine: &rfengine::RfEngine,
    ) -> crate::Result<()> {
        if self.seal.is_some() {
            return Err(tikv_util::box_err!(
                "witness owner already has an in-flight seal"
            ));
        }
        self.seal = owner.begin_frozen_seal(owner_id, engine)?;
        if self.seal.is_none() && owner.phase(owner_id) != Some(DrainPhase::Sealed) {
            return Err(tikv_util::box_err!(
                "witness owner was not frozen before IO seal"
            ));
        }
        self.next_poll = StdInstant::now();
        Ok(())
    }

    fn poll(&mut self, owner: &StoreDrainOwner, engine: &rfengine::RfEngine) -> crate::Result<()> {
        use tokio::sync::oneshot::error::TryRecvError;

        self.next_poll = StdInstant::now() + WITNESS_RECLAIM_POLL_INTERVAL;
        if let Some(mut seal) = self.seal.take() {
            match seal.completion.try_recv() {
                Ok(result) => {
                    owner.on_sealed(seal.token, result)?;
                }
                Err(TryRecvError::Empty) => self.seal = Some(seal),
                Err(TryRecvError::Closed) => {
                    owner.on_sealed(
                        seal.token,
                        Err(rfengine::Error::Other(
                            "witness owner seal callback was lost".into(),
                        )),
                    )?;
                }
            }
        }
        if let Some(mut refresh) = self.refresh.take() {
            match refresh.try_recv() {
                Ok(()) => {}
                Err(TryRecvError::Empty) => self.refresh = Some(refresh),
                Err(TryRecvError::Closed) => {
                    return Err(tikv_util::box_err!(
                        "witness owner reclamation refresh callback was lost"
                    ));
                }
            }
        }
        let Some(record) = owner.record() else {
            self.observed_phase = None;
            return Ok(());
        };
        let id = record.id();
        let phase = owner.phase(id);
        if phase.is_some_and(|phase| self.observed_phase != Some((id, phase))) {
            info!(
                "witness owner reclamation phase changed";
                "owner_id" => %id,
                "peer_id" => record.peer_id(),
                "region_id" => record.region_id(),
                "phase" => ?phase.unwrap(),
            );
            self.observed_phase = phase.map(|phase| (id, phase));
        }
        match phase {
            Some(DrainPhase::Tombstoned) => {
                self.seal = owner.begin_tombstone_seal(id, engine)?;
            }
            Some(DrainPhase::Sealed) if self.refresh.is_none() => {
                match owner.begin_reclamation(id, engine) {
                    Ok(true) => {}
                    // Retrying physical retirement or capacity must not consume
                    // another seal round or release the original owner claim.
                    Ok(false) => {
                        owner.reopen_checkpoint_handoff(id);
                        self.refresh = Some(engine.refresh_owner_reclamation());
                    }
                    Err(error)
                        if owner.phase(id) == Some(DrainPhase::Sealed)
                            && matches!(
                                error,
                                crate::Error::RfEngineError(rfengine::Error::DiskBudget(
                                    rfengine::disk_budget::BudgetError::UnknownSpace(_)
                                        | rfengine::disk_budget::BudgetError::Exhausted(_)
                                ))
                            ) =>
                    {
                        owner.reopen_checkpoint_handoff(id);
                        self.refresh = Some(engine.refresh_owner_reclamation());
                    }
                    Err(error) => return Err(error),
                }
            }
            Some(DrainPhase::Clearing) => {
                owner.finish_reclamation(id)?;
            }
            // Active owners require a frozen main-worker admission frontier;
            // observing their current engine indices cannot establish it.
            _ => {}
        }
        Ok(())
    }
}

// Settle the Store-owned durability fence before delivering the peer callback.
// A removed or replaced peer may never receive PeerMsg::Persisted, but its
// persisted owner debt must still be acknowledged by the Store.
fn settle_witness_drain_write(
    owner: Option<&StoreDrainOwner>,
    token: &mut Option<DrainWriteToken>,
) -> std::result::Result<(), &'static str> {
    if token.is_none() {
        return Ok(());
    }
    let owner = owner.ok_or("witness drain write persisted without a Store owner")?;
    owner.on_persisted(token.take().unwrap());
    Ok(())
}

impl IoWorker {
    pub(crate) fn new(
        engine: rfengine::RfEngine,
        witness_drain_owner: Option<Arc<StoreDrainOwner>>,
        dfs: Arc<dyn kvengine::dfs::Dfs>,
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
                witness_drain_owner,
                witness_reclaimer: WitnessReclaimer::new(),
                dfs,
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

    fn select_witness_owner(
        &self,
        candidate: witness_drain::DrainOwnerRecord,
        generation: u64,
        fence: WitnessPreStepFence,
        completion: Sender<WitnessPreStepCompletion>,
    ) {
        let Some(owner) = self.witness_drain_owner.as_deref() else {
            warn!(
                "deny witness owner because IO worker has no Store owner controller";
                "region_id" => fence.region_id,
                "peer_id" => fence.peer_id,
            );
            let _ = completion.try_send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Denied,
            });
            return;
        };
        let selection = owner.try_select(candidate, &self.engine);
        let (result, selected) = match selection {
            Ok(DrainSelection::Selected(owner_id)) => {
                (WitnessPreStepResult::Admitted(owner_id), Some(owner_id))
            }
            Ok(DrainSelection::Existing(_) | DrainSelection::Busy) => {
                warn!(
                    "deny witness owner because Store owner slot is already occupied";
                    "region_id" => fence.region_id,
                    "peer_id" => fence.peer_id,
                );
                (WitnessPreStepResult::Denied, None)
            }
            Err(error) => {
                warn!("cannot reserve witness drain owner: {}", error);
                (WitnessPreStepResult::Denied, None)
            }
        };
        if completion
            .try_send(WitnessPreStepCompletion {
                generation,
                fence,
                result,
            })
            .is_err()
        {
            if let Some(owner_id) = selected {
                assert!(
                    owner
                        .cancel_unpublished(owner_id)
                        .expect("cancel undeliverable witness owner"),
                    "undeliverable witness owner identity changed"
                );
            }
        }
    }

    pub(crate) fn run(&mut self) {
        super::file_refs::ensure_immutable_gc_mode(&self.engine, self.dfs.as_ref()).unwrap();
        loop {
            let pending = self
                .witness_drain_owner
                .as_deref()
                .is_some_and(|owner| self.witness_reclaimer.has_work(owner));
            let task = if pending {
                if StdInstant::now() >= self.witness_reclaimer.next_poll {
                    self.witness_reclaimer
                        .poll(self.witness_drain_owner.as_deref().unwrap(), &self.engine)
                        .expect("advance witness owner reclamation");
                }
                match self.receiver.recv_timeout(
                    self.witness_reclaimer
                        .next_poll
                        .saturating_duration_since(StdInstant::now()),
                ) {
                    Ok(task) => task,
                    Err(RecvTimeoutError::Timeout) => continue,
                    Err(RecvTimeoutError::Disconnected) => break,
                }
            } else {
                match self.receiver.recv() {
                    Ok(task) => task,
                    Err(_) => break,
                }
            };
            let Some(t) = task else {
                break;
            };
            match t {
                IoWorkerTask::IoTask(io_task) => {
                    let len = self.receiver.len();
                    let mut tasks = Vec::with_capacity(len + 1);
                    let mut barrier = None;
                    let mut owner_selection = None;
                    let mut owner_seal = None;
                    let mut stop_after_batch = false;

                    let mut total_estimated_size = self.handle_io_task(io_task, &mut tasks);
                    for _ in 0..len {
                        if total_estimated_size >= self.max_batch_size {
                            break;
                        }

                        let task = self.receiver.recv().unwrap();
                        let Some(task) = task else {
                            // Shutdown is FIFO. Every task received before the
                            // sentinel must reach stable storage before this
                            // worker exits.
                            stop_after_batch = true;
                            break;
                        };
                        match task {
                            IoWorkerTask::IoTask(io_task) => {
                                total_estimated_size += self.handle_io_task(io_task, &mut tasks);
                            }
                            IoWorkerTask::Barrier { completion } => {
                                barrier = Some(completion);
                                break;
                            }
                            IoWorkerTask::SelectWitnessOwner {
                                candidate,
                                generation,
                                fence,
                                completion,
                            } => {
                                owner_selection = Some((candidate, generation, fence, completion));
                                break;
                            }
                            IoWorkerTask::SealWitnessOwner { owner_id } => {
                                owner_seal = Some(owner_id);
                                break;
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
                    if let Some(completion) = barrier {
                        // A dropped or full one-shot receiver means its parked
                        // admission was abandoned. Never block the IO worker.
                        let _ = completion.try_send(());
                    }
                    if let Some((candidate, generation, fence, completion)) = owner_selection {
                        self.select_witness_owner(candidate, generation, fence, completion);
                    }
                    if let Some(owner_id) = owner_seal {
                        self.witness_reclaimer
                            .start_active_seal(
                                owner_id,
                                self.witness_drain_owner.as_deref().expect(
                                    "active witness owner seal requires a Store controller",
                                ),
                                &self.engine,
                            )
                            .expect("start active witness owner seal");
                    }
                    if stop_after_batch {
                        return;
                    }
                }
                IoWorkerTask::Barrier { completion } => {
                    // FIFO receipt proves all earlier tasks were handled by a
                    // previous loop iteration. Do not consume later tasks.
                    let _ = completion.try_send(());
                }
                IoWorkerTask::SelectWitnessOwner {
                    candidate,
                    generation,
                    fence,
                    completion,
                } => self.select_witness_owner(candidate, generation, fence, completion),
                IoWorkerTask::SealWitnessOwner { owner_id } => self
                    .witness_reclaimer
                    .start_active_seal(
                        owner_id,
                        self.witness_drain_owner
                            .as_deref()
                            .expect("active witness owner seal requires a Store controller"),
                        &self.engine,
                    )
                    .expect("start active witness owner seal"),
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
        let mut snapshots = Vec::new();
        for task in &mut tasks {
            validate_prepaid_owner_batch(
                &task.raft_wb,
                task.drain_token.as_ref(),
                &task.readies,
                &task.dfs_file_adoptions,
                &task.add_dependents,
                &task.remove_dependents,
            )
            .expect("validate Store drain IO task before merge");
            if !task.raft_wb.is_empty() {
                let wb = mem::take(&mut task.raft_wb);
                self.wb.merge_write_batch(wb);
            }
            snapshots.append(&mut task.dfs_file_adoptions);
            // Waterfall metrics: record the timestamp right before persisting raft entries.
            observe_before_write(&mut task.raft_wb_entry_trackers, &self.metrics, now);
        }

        let timer = StdInstant::now();
        let mut after_write = timer;
        if !self.wb.is_empty() {
            let wb = mem::take(&mut self.wb);
            self.dfs
                .get_runtime()
                .block_on(super::file_refs::protect_write_batch_references(
                    self.dfs.as_ref(),
                    &wb,
                    &snapshots,
                ))
                .unwrap_or_else(|err| {
                    panic!("protect DFS references before Raft persistence: {:?}", err)
                });
            fail_point!(
                "rfstore_before_save_on_store_1",
                self.engine.get_engine_id() == 1,
                |_| {}
            );
            // Keep append IO running so W can receive the committed ChangeSet;
            // pause only its metadata batch in persistence-boundary tests.
            fail_point!(
                "rfstore_before_save_metadata_on_store_2",
                self.engine.get_engine_id() == 2
                    && [
                        rfengine::KV_ENGINE_META_KEY,
                        rfengine::KV_ENGINE_META_DIFF_KEY,
                        rfengine::KV_ENGINE_META_SNAP_DIFF_KEY
                    ]
                    .iter()
                    .any(|key| wb.get_state(2, key).is_some()),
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
            settle_witness_drain_write(self.witness_drain_owner.as_deref(), &mut task.drain_token)
                .expect("witness drain persistence callback");

            for mut ready in task.readies {
                let raft_messages = mem::take(&mut ready.raft_messages);
                for msg in raft_messages {
                    // Snapshot roots must be durable before sending, but the
                    // Peer FSM still owns snapshot ACK tracking, timeout and
                    // synchronous transport-failure handling. Route snapshots
                    // back in the persisted callback; follower ACKs stay here.
                    if msg.get_message().get_msg_type() == raft::eraftpb::MessageType::MsgSnapshot {
                        ready.raft_messages.push(msg);
                        continue;
                    }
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

#[cfg(test)]
#[path = "tests/test_witness_poison_owner.rs"]
mod test_witness_poison_owner;

#[cfg(test)]
mod tests {
    use std::sync::{atomic::AtomicBool, mpsc::sync_channel};

    use kvproto::{metapb::Region, raft_serverpb::PeerState};
    use protobuf::Message;
    use raft_proto::eraftpb::Entry;
    use rfengine::{IoAdmissionConfig, OwnerIoLimits, RfEngine, RfEngineConfig};
    use tempfile::TempDir;

    use super::*;
    use crate::store::witness_drain::{
        DrainLimits, DrainOwnerRecord, DrainReady, DrainReclaimProgress, DrainSelection, DrainStart,
    };

    fn open_test_drain_engine(path: &std::path::Path) -> RfEngine {
        RfEngine::open_with_io_budget(
            path,
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: 0,
            },
        )
        .unwrap()
    }

    fn new_test_drain_owner() -> (TempDir, RfEngine, Arc<StoreDrainOwner>, Region) {
        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let directory = tempfile::tempdir().unwrap();
        let engine = open_test_drain_engine(directory.path());
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let candidate = DrainOwnerRecord::candidate(
            &region,
            1,
            6,
            DrainStart {
                data_persisted_index: 0,
                truncated_index: 0,
                last_index: 0,
            },
            DrainLimits {
                business_bytes: 1024,
                io: OwnerIoLimits {
                    uncompressed_bytes: 1 << 20,
                    log_entries: 64,
                    peer_images: 2,
                    ready_batches: 16,
                    manifest_growth_bytes: 1 << 20,
                },
                recovery_io: OwnerIoLimits {
                    uncompressed_bytes: 1 << 17,
                    log_entries: 16,
                    peer_images: 2,
                    ready_batches: 4,
                    manifest_growth_bytes: 1 << 17,
                },
                full_control_entries: 8,
            },
        )
        .unwrap();
        let id = candidate.id();
        let owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
        assert_eq!(
            owner.try_select(candidate, &engine).unwrap(),
            DrainSelection::Selected(id)
        );
        // Keep the directory binding before the engine: the engine's async
        // compaction worker must finish before its files are removed.
        (directory, engine, owner, region)
    }

    fn prepare_test_drain_ready(
        owner: &StoreDrainOwner,
        region: &Region,
        number: u64,
        term: u64,
        entries: &[Entry],
    ) -> (WriteBatch, PersistReady, DrainWriteToken) {
        let mut batch = WriteBatch::new();
        for entry in entries {
            batch.append_raft_log(1, 1, 0, entry);
        }
        let token = owner
            .prepare_ready(
                owner.record().unwrap().id(),
                DrainReady {
                    number,
                    term,
                    epoch: region.get_region_epoch(),
                    entries,
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        (
            batch,
            PersistReady {
                region_id: 1,
                peer_id: 1,
                ready_number: number,
                _commit_idx: 0,
                raft_messages: Vec::new(),
            },
            token,
        )
    }

    fn test_drain_progress() -> DrainReclaimProgress {
        DrainReclaimProgress {
            data_persisted_index: 1,
            control_applied_index: 1,
            truncated_index: 1,
            has_parent: false,
            has_dependents: false,
        }
    }

    fn new_test_drain_io_worker(
        engine: &RfEngine,
        owner: &Arc<StoreDrainOwner>,
    ) -> (IoWorker, Sender<Option<IoWorkerTask>>) {
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        drop(peer_receiver);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        IoWorker::new(
            engine.clone(),
            Some(owner.clone()),
            Arc::new(kvengine::dfs::InMemFs::new()),
            RaftRouter::new(peer_sender, store_sender),
            Box::new(crate::store::tests::MockTransport::new()),
            1 << 20,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
        )
    }

    fn prepare_test_terminal_task(owner: &StoreDrainOwner, region: &Region) -> IoTask {
        let mut batch = WriteBatch::new();
        write_peer_state(&mut batch, 1, region, PeerState::Tombstone, None);
        batch.truncate_raft_log(1, 1, 0, rfengine::TRUNCATE_ALL_INDEX);
        let token = owner
            .prepare_tombstone_write(owner.record().unwrap().id(), &mut batch)
            .unwrap();
        IoTask {
            dfs_file_adoptions: Vec::new(),
            readies: Vec::new(),
            raft_wb: batch,
            drain_token: Some(token),
            add_dependents: Vec::new(),
            remove_dependents: Vec::new(),
            raft_wb_entry_trackers: Vec::new(),
            send_time: Instant::now(),
        }
    }

    fn wait_for_drain(condition: impl Fn() -> bool) {
        let deadline = StdInstant::now() + Duration::from_secs(15);
        while !condition() {
            assert!(
                StdInstant::now() < deadline,
                "witness owner did not advance"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn persist_test_active_owner(owner: &StoreDrainOwner, engine: &RfEngine, region: &Region) {
        let (batch, _ready, token) = prepare_test_drain_ready(owner, region, 1, 6, &[]);
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        assert!(owner.logical_reclaim_ready(owner.record().unwrap().id(), test_drain_progress()));
    }

    #[test]
    fn test_active_drain_reclaims_after_frozen_io_handoff() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        persist_test_active_owner(&owner, &engine, &region);
        let id = owner.record().unwrap().id();
        assert!(owner.freeze_for_seal(id, test_drain_progress()).unwrap());

        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        sender
            .send(Some(IoWorkerTask::SealWitnessOwner { owner_id: id }))
            .unwrap();
        wait_for_drain(|| owner.record().is_none());
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_local_recovery_retires_control_claim_without_truncating_shared_baseline() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        let previous = owner.record().unwrap();
        assert!(owner.cancel_unpublished(previous.id()).unwrap());

        // Existing logs, metadata roots and topology dependencies predate the
        // control loan. Its retirement must preserve every one of them.
        let mut original = Entry::default();
        original.set_index(1);
        original.set_term(6);
        original.set_data(vec![1; 32].into());
        let mut roots = kvenginepb::ChangeSets::default();
        let mut snapshot = kvenginepb::ChangeSet::default();
        snapshot.set_shard_id(1);
        snapshot.mut_snapshot().set_data_sequence(1);
        roots.mut_change_sets().push(snapshot);
        let roots = roots.write_to_bytes().unwrap();
        let mut root_key = vec![rfengine::RECOVERY_SNAPSHOT_ROOT_KEY_PREFIX];
        root_key.extend_from_slice(&1u64.to_be_bytes());
        root_key.extend_from_slice(&2u64.to_be_bytes());
        let mut baseline = WriteBatch::new();
        baseline.append_raft_log(1, 1, 0, &original);
        baseline.set_state(0, 0, 0, &root_key, &roots);
        baseline.set_state(
            1,
            1,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(1, 6).marshal(),
        );
        engine.write(baseline).unwrap();
        engine.add_dependent(1, 99);
        let candidate = DrainOwnerRecord::recovery_candidate(
            &region,
            1,
            6,
            DrainStart {
                data_persisted_index: 1,
                truncated_index: 0,
                last_index: 1,
            },
            previous.limits().io,
        )
        .unwrap();
        let id = candidate.id();
        assert_eq!(
            owner.try_select(candidate, &engine).unwrap(),
            DrainSelection::Selected(id)
        );
        let mut noop = Entry::default();
        noop.set_index(2);
        noop.set_term(7);
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &noop);
        let token = owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 1,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[noop.clone()],
                    recovery_control: false,
                },
                &mut batch,
            )
            .unwrap();
        let progress = DrainReclaimProgress {
            data_persisted_index: 1,
            control_applied_index: 1,
            truncated_index: 0,
            has_parent: true,
            has_dependents: true,
        };
        assert!(!owner.logical_reclaim_ready(id, progress));
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        // The election no-op remains uncommitted. Waiting for its control
        // apply would prevent Full from overwriting this retained suffix.
        assert!(!owner.logical_reclaim_ready(id, progress));
        assert!(!owner.begin_reclamation(id, &engine).unwrap());
        assert!(owner.freeze_for_recovery_handoff(id, progress, 1).unwrap());
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        sender
            .send(Some(IoWorkerTask::SealWitnessOwner { owner_id: id }))
            .unwrap();
        wait_for_drain(|| owner.record().is_none());
        sender.send(None).unwrap();
        worker_thread.join().unwrap();

        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );
        assert_eq!(
            engine.get_state(0, &root_key).unwrap().as_ref(),
            roots.as_slice()
        );
        assert_eq!(engine.get_raft_entry(1, 1).unwrap(), original);
        assert_eq!(engine.get_raft_entry(1, 2).unwrap(), noop);
        assert_eq!(
            crate::store::load_witness_apply_state(&engine, 1)
                .unwrap()
                .unwrap()
                .get_applied_index(),
            1
        );
        assert_eq!(engine.get_peer_stats(1).truncated_idx, 0);
        assert!(engine.has_dependents(1));
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_checkpoint_seal_reuses_completed_revision_for_retirement() {
        check_checkpoint_seal_preserves_recovery(CheckpointSealOutcome::Retire);
    }

    #[test]
    fn test_checkpoint_seal_preserves_protected_recovery_io() {
        check_checkpoint_seal_preserves_recovery(CheckpointSealOutcome::Recover);
    }

    #[test]
    fn test_checkpoint_seal_restores_recovery_window_after_restart() {
        check_checkpoint_seal_preserves_recovery(CheckpointSealOutcome::RestartAndRecover);
    }

    #[test]
    fn test_checkpoint_seal_hands_prepaid_window_to_another_region() {
        check_checkpoint_seal_preserves_recovery(CheckpointSealOutcome::Handoff);
    }

    #[test]
    fn test_checkpoint_seal_keeps_recovery_when_handoff_space_is_unknown() {
        check_checkpoint_seal_preserves_recovery(CheckpointSealOutcome::FailedHandoffRecover);
    }

    enum CheckpointSealOutcome {
        Retire,
        Recover,
        RestartAndRecover,
        Handoff,
        FailedHandoffRecover,
    }

    fn check_checkpoint_seal_preserves_recovery(outcome: CheckpointSealOutcome) {
        let (directory, mut engine, mut owner, region) = new_test_drain_owner();
        persist_test_active_owner(&owner, &engine, &region);
        let id = owner.record().unwrap().id();
        let marker = engine
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            .unwrap();
        let used = owner.record().unwrap().io_used();
        let recovery_logs = owner.record().unwrap().remaining_recovery_log_entries();
        let limits = owner.record().unwrap().limits();
        assert!(
            !owner
                .freeze_for_checkpoint_handoff(id, test_drain_progress())
                .unwrap()
        );

        // Keep the original owner and its recovery partition while physically
        // compacting the checkpoint, even without a fresh healthy disk sample.
        assert!(
            owner
                .freeze_for_checkpoint_seal(id, test_drain_progress())
                .unwrap()
        );
        assert_eq!(owner.phase(id), Some(DrainPhase::CheckpointSealing));
        assert!(owner.is_peer_frozen(1, 1));
        assert!(!owner.is_peer_frozen(2, 2));
        assert!(!owner.begin_reclamation(id, &engine).unwrap());
        let mut rejected = WriteBatch::new();
        owner
            .prepare_ready(
                id,
                DrainReady {
                    number: 2,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[],
                    recovery_control: true,
                },
                &mut rejected,
            )
            .expect_err("checkpoint seal must freeze new Ready IO");
        assert!(rejected.is_empty());
        let (mut worker, mut sender) = new_test_drain_io_worker(&engine, &owner);
        let mut worker_thread = Some(std::thread::spawn(move || worker.run()));
        sender
            .send(Some(IoWorkerTask::SealWitnessOwner { owner_id: id }))
            .unwrap();
        wait_for_drain(|| owner.phase(id) == Some(DrainPhase::Active));
        assert!(!owner.is_peer_frozen(1, 1));
        assert_eq!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .unwrap(),
            marker
        );
        assert_eq!(owner.record().unwrap().io_used(), used);
        assert_eq!(
            owner.record().unwrap().remaining_recovery_log_entries(),
            recovery_logs
        );
        assert!(
            !owner
                .freeze_for_checkpoint_seal(id, test_drain_progress())
                .unwrap()
        );

        if matches!(outcome, CheckpointSealOutcome::FailedHandoffRecover) {
            // Make the physical sample unknown after the completed seal. The
            // actual IO reclaimer must reopen this same recovery window when
            // the next complete plan cannot be funded, without clearing it.
            sender.send(None).unwrap();
            worker_thread.take().unwrap().join().unwrap();
            assert!(
                owner
                    .freeze_for_checkpoint_handoff(id, test_drain_progress())
                    .unwrap()
            );
            let (mut worker, new_sender) = new_test_drain_io_worker(&engine, &owner);
            worker
                .witness_reclaimer
                .start_active_seal(id, &owner, &engine)
                .unwrap();
            assert_eq!(owner.phase(id), Some(DrainPhase::Sealed));
            {
                let unavailable = directory.path().with_extension("unavailable");
                std::fs::rename(directory.path(), &unavailable).unwrap();
                tikv_util::defer!(std::fs::rename(&unavailable, directory.path()).unwrap());
                worker.witness_reclaimer.poll(&owner, &engine).unwrap();
            }
            assert_eq!(owner.phase(id), Some(DrainPhase::Active));
            assert!(!owner.is_peer_frozen(1, 1));
            assert_eq!(owner.record().unwrap().io_used(), used);
            assert_eq!(
                owner.record().unwrap().remaining_recovery_log_entries(),
                recovery_logs
            );
            assert_eq!(
                engine
                    .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                    .unwrap(),
                marker
            );
            sender = new_sender;
            worker_thread = Some(std::thread::spawn(move || worker.run()));
        }

        if matches!(outcome, CheckpointSealOutcome::RestartAndRecover) {
            // Only durable ownership and usage survive restart. Reconstruct
            // the original finite claim; a RAM-only seal cannot authorize clear.
            sender.send(None).unwrap();
            worker_thread.take().unwrap().join().unwrap();
            drop(owner);
            drop(engine);
            engine = open_test_drain_engine(directory.path());
            owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
            owner.restore_bundle(id, &engine).unwrap();
            assert_eq!(owner.phase(id), Some(DrainPhase::Active));
            assert_eq!(owner.record().unwrap().io_used(), used);
            assert_eq!(
                owner.record().unwrap().remaining_recovery_log_entries(),
                recovery_logs
            );
            let (mut worker, new_sender) = new_test_drain_io_worker(&engine, &owner);
            sender = new_sender;
            worker_thread = Some(std::thread::spawn(move || worker.run()));
        }

        if !matches!(
            outcome,
            CheckpointSealOutcome::Retire | CheckpointSealOutcome::Handoff
        ) {
            // A later election spends the still-protected partition and
            // invalidates the old physical checkpoint. PD is not involved.
            let mut batch = WriteBatch::new();
            let token = owner
                .prepare_ready(
                    id,
                    DrainReady {
                        number: 2,
                        term: 7,
                        epoch: region.get_region_epoch(),
                        entries: &[],
                        recovery_control: true,
                    },
                    &mut batch,
                )
                .unwrap();
            engine.write(batch).unwrap();
            owner.on_persisted(token);
            assert!(owner.record().unwrap().recovery_started());
            assert_eq!(
                owner.record().unwrap().io_used().ready_batches,
                used.ready_batches + 1
            );
        }

        // Unchanged checkpoint reuse must not spend another physical round.
        // New/recovered write revisions must establish their own durable seal.
        if matches!(outcome, CheckpointSealOutcome::Handoff) {
            assert!(
                owner
                    .freeze_for_checkpoint_handoff(id, test_drain_progress())
                    .unwrap()
            );
        } else {
            assert!(owner.freeze_for_seal(id, test_drain_progress()).unwrap());
        }
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealing));
        sender
            .send(Some(IoWorkerTask::SealWitnessOwner { owner_id: id }))
            .unwrap();
        wait_for_drain(|| owner.record().is_none());
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );
        sender.send(None).unwrap();
        worker_thread.take().unwrap().join().unwrap();

        if matches!(outcome, CheckpointSealOutcome::Handoff) {
            // Reuse the backend's already prepaid next plan for a different
            // Region. It must fund and persist a real Ready, not just clear the
            // old owner in memory or return its reservation to generic IO.
            let mut next_region = region.clone();
            next_region.set_id(2);
            next_region.mut_peers()[0].set_id(2);
            let next = DrainOwnerRecord::candidate(
                &next_region,
                2,
                6,
                DrainStart {
                    data_persisted_index: 0,
                    truncated_index: 0,
                    last_index: 0,
                },
                limits,
            )
            .unwrap();
            let next_id = next.id();
            assert_eq!(
                owner.try_select(next, &engine).unwrap(),
                DrainSelection::Selected(next_id)
            );
            let mut batch = WriteBatch::new();
            let token = owner
                .prepare_ready(
                    next_id,
                    DrainReady {
                        number: 1,
                        term: 6,
                        epoch: next_region.get_region_epoch(),
                        entries: &[],
                        recovery_control: false,
                    },
                    &mut batch,
                )
                .unwrap();
            engine.write(batch).unwrap();
            owner.on_persisted(token);
            assert_eq!(owner.record().unwrap().region_id(), 2);
            assert_eq!(owner.record().unwrap().io_used().ready_batches, 1);
        }
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_active_drain_restart_retries_lost_frozen_handoff() {
        let (directory, engine, owner, region) = new_test_drain_owner();
        persist_test_active_owner(&owner, &engine, &region);
        let id = owner.record().unwrap().id();
        assert!(owner.freeze_for_seal(id, test_drain_progress()).unwrap());
        drop(owner);
        drop(engine);

        // The in-memory freeze may be lost before its FIFO IO task starts.
        // The durable Active record must restore the full claim and permit the
        // same bounded retirement episode to retry from the beginning.
        let engine = open_test_drain_engine(directory.path());
        let owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
        owner.restore_bundle(id, &engine).unwrap();
        assert_eq!(owner.phase(id), Some(DrainPhase::Active));
        assert!(owner.freeze_for_seal(id, test_drain_progress()).unwrap());
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        sender
            .send(Some(IoWorkerTask::SealWitnessOwner { owner_id: id }))
            .unwrap();
        wait_for_drain(|| owner.record().is_none());
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_terminal_drain_reclaims_without_live_peer_or_more_io() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        let mut task = prepare_test_terminal_task(&owner, &region);
        prepare_and_apply_raft_batch(
            &engine,
            &mut task.raft_wb,
            task.drain_token.as_ref(),
            &[],
            &[],
            &[],
            &[],
        );
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        sender.send(Some(IoWorkerTask::IoTask(task))).unwrap();
        wait_for_drain(|| owner.record().is_none());
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_io_barrier_completes_after_prior_persistence() {
        let (_directory, engine, owner, _region) = new_test_drain_owner();
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());

        let mut batch = WriteBatch::new();
        batch.set_state(2, 2, 0, b"before-barrier", b"persisted");
        prepare_and_apply_raft_batch(&engine, &mut batch, None, &[], &[], &[], &[]);
        sender
            .send(Some(IoWorkerTask::IoTask(IoTask {
                dfs_file_adoptions: Vec::new(),
                readies: Vec::new(),
                raft_wb: batch,
                drain_token: None,
                add_dependents: Vec::new(),
                remove_dependents: Vec::new(),
                raft_wb_entry_trackers: Vec::new(),
                send_time: Instant::now(),
            })))
            .unwrap();
        let (completion, completed) = sync_channel(1);
        sender
            .send(Some(IoWorkerTask::Barrier { completion }))
            .unwrap();

        completed.recv_timeout(Duration::from_secs(3)).unwrap();
        assert_eq!(
            engine.get_state(2, b"before-barrier").as_deref(),
            Some(&b"persisted"[..])
        );

        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_io_shutdown_persists_prior_batch() {
        let (directory, engine, owner, _region) = new_test_drain_owner();
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);

        let mut batch = WriteBatch::new();
        batch.set_state(2, 2, 0, b"before-shutdown", b"persisted");
        prepare_and_apply_raft_batch(&engine, &mut batch, None, &[], &[], &[], &[]);
        sender
            .send(Some(IoWorkerTask::IoTask(IoTask {
                dfs_file_adoptions: Vec::new(),
                readies: Vec::new(),
                raft_wb: batch,
                drain_token: None,
                add_dependents: Vec::new(),
                remove_dependents: Vec::new(),
                raft_wb_entry_trackers: Vec::new(),
                send_time: Instant::now(),
            })))
            .unwrap();
        // Queue shutdown before the worker starts so it deterministically
        // observes both messages in the same receive batch.
        sender.send(None).unwrap();
        let worker_thread = std::thread::spawn(move || worker.run());
        worker_thread.join().unwrap();
        drop(owner);
        drop(engine);

        let engine = open_test_drain_engine(directory.path());
        assert_eq!(
            engine.get_state(2, b"before-shutdown").as_deref(),
            Some(&b"persisted"[..])
        );
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_terminal_drain_restart_recovers_lost_persist_callback() {
        let (directory, engine, owner, region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        // Persist the terminal batch but lose its IO callback, as at a crash.
        let task = prepare_test_terminal_task(&owner, &region);
        engine.write(task.raft_wb).unwrap();
        let _ = task.drain_token;
        drop(owner);
        drop(engine);

        let engine = open_test_drain_engine(directory.path());
        let owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
        owner.restore_bundle(id, &engine).unwrap();
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        wait_for_drain(|| owner.record().is_none());
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        drop(owner);
        drop(engine);

        // Successful clear survives another restart without recreating a peer.
        let engine = open_test_drain_engine(directory.path());
        assert!(StoreDrainOwner::load(&engine).unwrap().record().is_none());
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_terminal_drain_retries_failed_unlink_while_idle() {
        let (directory, engine, owner, region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        // A canonical orphan path is discovered by the first MANIFEST update.
        // Making it a directory causes real unlink failure without failpoints.
        let retired = directory
            .path()
            .join("0000000000000001_0000000000000001_0000000000000001.rlog");
        std::fs::create_dir(&retired).unwrap();
        let task = prepare_test_terminal_task(&owner, &region);
        engine.write(task.raft_wb).unwrap();
        owner.on_persisted(task.drain_token.unwrap());
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        wait_for_drain(|| owner.phase(id) == Some(DrainPhase::Sealed));
        std::thread::sleep(WITNESS_RECLAIM_POLL_INTERVAL + Duration::from_millis(100));
        assert_eq!(owner.phase(id), Some(DrainPhase::Sealed));
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_some()
        );

        // No new Ready or WAL write follows. The joined worker must request
        // another physical retirement attempt without another seal rotation.
        std::fs::remove_dir(retired).unwrap();
        wait_for_drain(|| owner.record().is_none());
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_terminal_drain_shutdown_does_not_wait_for_backend_callback() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        let task = prepare_test_terminal_task(&owner, &region);
        engine.write(task.raft_wb).unwrap();
        owner.on_persisted(task.drain_token.unwrap());
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let (_callback, pending) = tokio::sync::oneshot::channel();
        worker.witness_reclaimer.refresh = Some(pending);
        sender.send(None).unwrap();
        let (finished, completion) = std::sync::mpsc::channel();
        let worker_thread = std::thread::spawn(move || {
            worker.run();
            finished.send(()).unwrap();
        });
        completion.recv_timeout(Duration::from_secs(5)).unwrap();
        worker_thread.join().unwrap();
        assert!(owner.record().is_some());
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_some()
        );
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_terminal_drain_restart_retains_failed_retirement() {
        let (directory, engine, owner, region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        let retired = directory
            .path()
            .join("0000000000000001_0000000000000001_0000000000000001.rlog");
        std::fs::create_dir(&retired).unwrap();
        let task = prepare_test_terminal_task(&owner, &region);
        engine.write(task.raft_wb).unwrap();
        owner.on_persisted(task.drain_token.unwrap());
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        wait_for_drain(|| owner.phase(id) == Some(DrainPhase::Sealed));
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        drop(owner);
        drop(engine);

        // The durable terminal marker and orphan debt both survive losing the
        // in-memory seal/proof handles. Restart must reacquire the full claim.
        let engine = open_test_drain_engine(directory.path());
        let owner = Arc::new(StoreDrainOwner::load(&engine).unwrap());
        owner.restore_bundle(id, &engine).unwrap();
        assert_eq!(owner.phase(id), Some(DrainPhase::Tombstoned));
        let (mut worker, sender) = new_test_drain_io_worker(&engine, &owner);
        let worker_thread = std::thread::spawn(move || worker.run());
        wait_for_drain(|| owner.phase(id) == Some(DrainPhase::Sealed));
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_some()
        );
        std::fs::remove_dir(retired).unwrap();
        wait_for_drain(|| owner.record().is_none());
        sender.send(None).unwrap();
        worker_thread.join().unwrap();
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_persisted_drain_ready_settles_when_peer_is_gone() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        let mut entry = Entry::default();
        entry.set_index(1);
        entry.set_term(6);
        entry.set_data(vec![1; 16].into());
        let (mut batch, ready, token) = prepare_test_drain_ready(&owner, &region, 1, 6, &[entry]);
        assert!(!owner.logical_reclaim_ready(id, test_drain_progress()));

        // The peer receiver may already be gone by the time the IO worker
        // finishes persistence. Store debt still advances before routing.
        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        drop(peer_receiver);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        let (mut worker, _sender) = IoWorker::new(
            engine.clone(),
            Some(owner.clone()),
            Arc::new(kvengine::dfs::InMemFs::new()),
            router,
            Box::new(crate::store::tests::MockTransport::new()),
            1 << 20,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
        );
        prepare_and_apply_raft_batch(
            &engine,
            &mut batch,
            Some(&token),
            std::slice::from_ref(&ready),
            &[],
            &[],
            &[],
        );
        assert!(!owner.logical_reclaim_ready(id, test_drain_progress()));
        worker.handle_tasks(vec![IoTask {
            dfs_file_adoptions: Vec::new(),
            readies: vec![ready],
            raft_wb: batch,
            drain_token: Some(token),
            add_dependents: Vec::new(),
            remove_dependents: Vec::new(),
            raft_wb_entry_trackers: Vec::new(),
            send_time: Instant::now(),
        }]);
        assert!(owner.logical_reclaim_ready(id, test_drain_progress()));
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_persisted_state_only_drain_task_settles_without_ready() {
        let (_directory, engine, owner, _region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        let mut ordinary = WriteBatch::new();
        ordinary.set_state(2, 2, 0, b"other-peer", b"value");
        prepare_and_apply_raft_batch(&engine, &mut ordinary, None, &[], &[], &[], &[]);
        let mut batch = WriteBatch::new();
        batch.set_state(1, 1, 0, b"control-cursor", b"1");
        let token = owner.prepare_state_write(id, &mut batch).unwrap();
        prepare_and_apply_raft_batch(&engine, &mut batch, Some(&token), &[], &[], &[], &[]);
        assert!(!owner.logical_reclaim_ready(id, test_drain_progress()));

        let (peer_sender, _peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, _store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        let (mut worker, _sender) = IoWorker::new(
            engine.clone(),
            Some(owner.clone()),
            Arc::new(kvengine::dfs::InMemFs::new()),
            router,
            Box::new(crate::store::tests::MockTransport::new()),
            1 << 20,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
        );
        worker.handle_tasks(vec![
            IoTask {
                dfs_file_adoptions: Vec::new(),
                readies: Vec::new(),
                raft_wb: ordinary,
                drain_token: None,
                add_dependents: Vec::new(),
                remove_dependents: Vec::new(),
                raft_wb_entry_trackers: Vec::new(),
                send_time: Instant::now(),
            },
            IoTask {
                dfs_file_adoptions: Vec::new(),
                readies: Vec::new(),
                raft_wb: batch,
                drain_token: Some(token),
                add_dependents: Vec::new(),
                remove_dependents: Vec::new(),
                raft_wb_entry_trackers: Vec::new(),
                send_time: Instant::now(),
            },
        ]);
        assert_eq!(
            engine.get_state(2, b"other-peer").unwrap().as_ref(),
            &b"value"[..]
        );
        assert_eq!(
            engine.get_state(1, b"control-cursor").unwrap().as_ref(),
            &b"1"[..]
        );
        assert!(owner.logical_reclaim_ready(id, test_drain_progress()));
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_owner_ready_rejects_mixed_peer_state_before_apply() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        let (mut batch, ready, token) = prepare_test_drain_ready(&owner, &region, 1, 6, &[]);
        assert_eq!(
            validate_prepaid_owner_batch(
                &batch,
                Some(&token),
                std::slice::from_ref(&ready),
                &[],
                &[],
                &[]
            ),
            Ok(true)
        );
        let marker = batch
            .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
            .unwrap()
            .to_vec();
        batch.set_state(0, 0, 0, rfengine::DRAIN_OWNER_STATE_KEY, b"changed");
        assert_eq!(
            validate_prepaid_owner_batch(
                &batch,
                Some(&token),
                std::slice::from_ref(&ready),
                &[],
                &[],
                &[]
            ),
            Err("Store drain write changed after prepayment")
        );
        batch.set_state(0, 0, 0, rfengine::DRAIN_OWNER_STATE_KEY, &marker);
        assert_eq!(
            validate_prepaid_owner_batch(&batch, None, &[], &[], &[], &[]),
            Err("Store drain marker is missing its task token")
        );
        assert_eq!(
            validate_prepaid_owner_batch(
                &batch,
                Some(&token),
                std::slice::from_ref(&ready),
                &[],
                &[(1, 2)],
                &[],
            ),
            Err("Store drain write must have an isolated IO task")
        );
        assert_eq!(
            validate_prepaid_owner_batch(
                &WriteBatch::new(),
                Some(&token),
                std::slice::from_ref(&ready),
                &[],
                &[],
                &[]
            ),
            Err("Store drain Ready is missing its marker")
        );
        batch.set_state(2, 2, 0, b"other-peer", b"unfunded");
        assert_eq!(
            validate_prepaid_owner_batch(
                &batch,
                Some(&token),
                std::slice::from_ref(&ready),
                &[],
                &[],
                &[]
            ),
            Err("Store drain write contains unrelated peer state")
        );
        batch.clear_peer(2);
        batch.set_state(2, 1, 0, b"same-region-peer", b"unfunded");
        assert_eq!(
            validate_prepaid_owner_batch(
                &batch,
                Some(&token),
                std::slice::from_ref(&ready),
                &[],
                &[],
                &[]
            ),
            Err("Store drain write contains unrelated peer state")
        );
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );
        let mut ordinary = WriteBatch::new();
        ordinary.set_state(2, 2, 0, b"ordinary", b"value");
        prepare_and_apply_raft_batch(&engine, &mut ordinary, None, &[], &[], &[], &[]);
        assert_eq!(
            engine.get_state(2, b"ordinary").as_deref(),
            Some(&b"value"[..])
        );
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_persist_states_carries_dependency_additions_without_writes() {
        let (engines, _directory) = crate::store::tests::new_test_engines();
        let mut context = crate::store::tests::new_test_raft_ctx(engines, None);
        context.add_dependents.borrow_mut().extend([(7, 8), (7, 9)]);
        let (sender, receiver) = tikv_util::mpsc::unbounded();

        persist_states(&mut context, &sender);

        let Some(IoWorkerTask::IoTask(task)) = receiver.recv().unwrap() else {
            panic!("dependency effects must cross the Store IO boundary");
        };
        assert_eq!(task.add_dependents, vec![(7, 8), (7, 9)]);
        assert!(task.raft_wb.is_empty());
        assert!(task.readies.is_empty());
        assert!(context.add_dependents.borrow().is_empty());
    }

    #[test]
    fn test_stale_drain_ready_cannot_acknowledge_restored_owner() {
        let (_directory, engine, owner, region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        let mut entry = Entry::default();
        entry.set_index(1);
        entry.set_term(6);
        let (batch, _ready, stale_token) =
            prepare_test_drain_ready(&owner, &region, 1, 6, &[entry]);
        engine.write(batch).unwrap();
        drop(owner);

        let restored = StoreDrainOwner::load(&engine).unwrap();
        restored.restore_bundle(id, &engine).unwrap();
        let (batch, _ready, current_token) =
            prepare_test_drain_ready(&restored, &region, 1, 7, &[]);
        engine.write(batch).unwrap();
        settle_witness_drain_write(Some(&restored), &mut Some(stale_token)).unwrap();
        assert!(!restored.logical_reclaim_ready(id, test_drain_progress()));
        settle_witness_drain_write(Some(&restored), &mut Some(current_token)).unwrap();
        assert!(restored.logical_reclaim_ready(id, test_drain_progress()));
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_drain_ready_without_store_owner_fails_closed() {
        assert_eq!(settle_witness_drain_write(None, &mut None), Ok(()));

        let (_directory, engine, owner, region) = new_test_drain_owner();
        let (batch, _ready, token) = prepare_test_drain_ready(&owner, &region, 1, 6, &[]);
        engine.write(batch).unwrap();
        let mut token = Some(token);
        assert_eq!(
            settle_witness_drain_write(None, &mut token),
            Err("witness drain write persisted without a Store owner")
        );
        assert!(token.is_some());
        assert!(!owner.logical_reclaim_ready(owner.record().unwrap().id(), test_drain_progress()));
        tikv_util::thread_group::mark_shutdown();
    }

    fn new_test_worker() -> (RaftWorker, PeerStates, TempDir) {
        use crate::store::tests::{new_test_engines, new_test_peer_fsm, new_test_raft_ctx};

        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let (engines, tmp_dir) = new_test_engines();
        let fsm = new_test_peer_fsm(engines.clone(), &initial_region(1, 1, 1)).unwrap();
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

    #[test]
    fn test_witness_status_bypasses_selector_and_frozen_owner_without_ready_io() {
        use kvproto::raft_cmdpb::{RaftCmdRequest, StatusCmdType};
        use trace_event::types::TraceContext;

        enum Wait {
            Selector,
            UnconfirmedOwner,
            FrozenOwner,
        }

        for wait in [Wait::Selector, Wait::UnconfirmedOwner, Wait::FrozenOwner] {
            let (mut worker, peer, _directory) = new_test_worker();
            worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
            let (_owner_directory, owner_engine, owner, region) = new_test_drain_owner();
            let id = owner.record().unwrap().id();
            let mut fsm = peer.peer_fsm.lock().unwrap();
            fsm.peer.peer.set_is_witness(true);
            let witness = fsm.peer.peer.clone();
            fsm.peer.insert_peer_cache(witness);
            fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
            fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
            fsm.peer.need_campaign = true;
            let store_id = fsm.peer.peer.get_store_id();
            let term = fsm.peer.term();
            let last_index = fsm.peer.get_store().last_index();
            let epoch = fsm.peer.region().get_region_epoch();
            if matches!(wait, Wait::Selector) {
                worker.witness_pre_step.state = WitnessPreStepState::Pending {
                    generation: 41,
                    fence: WitnessPreStepFence {
                        region_id: fsm.region_id(),
                        peer_id: fsm.peer.peer_id(),
                        term,
                        version: epoch.get_version(),
                        conf_ver: epoch.get_conf_ver(),
                    },
                    started_at: StdInstant::now(),
                };
            } else {
                worker.ctx.global.witness_drain_owner = Some(owner.clone());
                if matches!(wait, Wait::FrozenOwner) {
                    persist_test_active_owner(&owner, &owner_engine, &region);
                    worker.admitted_witness_owner = Some(id);
                    assert!(
                        owner
                            .freeze_for_checkpoint_seal(id, test_drain_progress())
                            .unwrap()
                    );
                }
            }
            drop(fsm);
            let owner_used = owner.record().unwrap().io_used();
            // Status behind an unfunded Tick remains observable. Neither
            // valid queries nor invalid requests can release that Tick.
            let mut messages = vec![Box::new(PeerMsg::Tick)];
            let mut responses = Vec::new();
            for (status, wrong_store) in [
                (StatusCmdType::RegionLeader, false),
                (StatusCmdType::RegionDetail, false),
                (StatusCmdType::InvalidStatus, false),
                (StatusCmdType::RegionLeader, true),
            ] {
                let mut request = RaftCmdRequest::default();
                request.mut_header().set_region_id(1);
                request
                    .mut_header()
                    .mut_peer()
                    .set_store_id(store_id + u64::from(wrong_store));
                request.mut_status_request().set_cmd_type(status);
                let (sender, receiver) = sync_channel(1);
                messages.push(Box::new(PeerMsg::RaftCommand(RaftCommand::new(
                    request,
                    TraceContext::default(),
                    Callback::read(Box::new(move |response| {
                        sender.send(response).unwrap();
                    })),
                ))));
                responses.push((status, wrong_store, receiver));
            }
            worker.process_received_inboxes(
                vec![PeerInbox {
                    peer: peer.clone(),
                    msgs: messages,
                }],
                &mut [],
            );
            for (status, wrong_store, receiver) in responses {
                let response = receiver.recv_timeout(Duration::from_secs(1)).unwrap();
                assert!(response.snapshot.is_none());
                let response = response.response;
                assert_eq!(
                    response.get_header().has_error(),
                    wrong_store || status == StatusCmdType::InvalidStatus,
                    "{:?}",
                    response
                );
                if !wrong_store && status == StatusCmdType::RegionLeader {
                    assert!(
                        response
                            .get_status_response()
                            .get_region_leader()
                            .get_leader()
                            .get_is_witness()
                    );
                }
            }
            let fsm = peer.peer_fsm.lock().unwrap();
            assert!(fsm.peer.need_campaign);
            assert_eq!(fsm.peer.get_role(), raft::StateRole::Leader);
            assert_eq!(fsm.peer.term(), term);
            assert_eq!(fsm.peer.get_store().last_index(), last_index);
            assert!(worker.ctx.raft_wb.is_empty());
            assert!(worker.ctx.apply_msgs.msgs.is_empty());
            assert_eq!(owner.record().unwrap().io_used(), owner_used);
            tikv_util::thread_group::mark_shutdown();
        }
    }

    #[test]
    fn test_retired_snapshot_budget_cleanup_waits_for_owner_retirement_and_prepaid_io() {
        use crate::store::file_refs::{
            MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET, RecoverySnapshotPlan,
            plan_recovery_snapshot_pin, recovery_snapshot_key, valid_recovery_snapshot_budget,
        };

        let (mut worker, _peer, _directory) = new_test_worker();
        let (directory, engine, owner, region) = new_test_drain_owner();
        let path = directory.path().to_path_buf();
        let record = owner.record().unwrap();
        let id = record.id();
        worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
        worker.ctx.global.engines.raft = engine.clone();
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        worker.ctx.owner_io_sender = Some(sender);

        // Exhaust a real owner's snapshot allowance in a funded state batch.
        let mut pinned = WriteBatch::new();
        for sequence in 1..=MAX_RECOVERY_SNAPSHOT_ROOTS_PER_TARGET as u64 {
            let mut snapshot = kvenginepb::ChangeSet::default();
            snapshot.set_shard_id(1);
            snapshot.set_sequence(sequence);
            snapshot.mut_snapshot().set_data_sequence(10);
            assert_eq!(
                plan_recovery_snapshot_pin(&engine, &mut pinned, 1, 2, 10, &snapshot, Some(id))
                    .unwrap(),
                RecoverySnapshotPlan::Pinned
            );
        }
        let mut counter_key = None;
        pinned.iterate_peer_states_bytes(0, |key, value| {
            if valid_recovery_snapshot_budget(key, value) {
                counter_key = Some(key.clone());
            }
        });
        let counter_key = counter_key.unwrap();
        write_peer_state(&mut pinned, 1, &region, PeerState::Normal, None);
        let token = owner.prepare_state_write(id, &mut pinned).unwrap();
        engine.write(pinned).unwrap();
        owner.on_persisted(token);
        let counter = engine.get_state(0, &counter_key).unwrap();
        let root_key = recovery_snapshot_key(1, 2);
        let roots = engine.get_state(0, &root_key).unwrap();

        // A queued cleanup cannot refund an active or frozen owner, even if
        // its handler is called without the worker's normal message fence.
        for frozen in [false, true] {
            if frozen {
                assert!(owner.freeze_for_seal(id, test_drain_progress()).unwrap());
            }
            assert!(worker.defer_store_msg_for_witness_owner(&StoreMsg::GcRetiredSnapshotBudgets));
            StoreMsgHandler::new(&mut worker.store_fsm, &mut worker.ctx)
                .handle_msg(StoreMsg::GcRetiredSnapshotBudgets);
            assert_eq!(engine.get_state(0, &counter_key), Some(counter.clone()));
            assert!(receiver.try_recv().is_err());
        }
        let (mut io_worker, io_sender) = new_test_drain_io_worker(&engine, &owner);
        let io_thread = std::thread::spawn(move || io_worker.run());
        io_sender
            .send(Some(IoWorkerTask::SealWitnessOwner { owner_id: id }))
            .unwrap();
        wait_for_drain(|| owner.record().is_none());
        io_sender.send(None).unwrap();
        io_thread.join().unwrap();
        assert!(
            engine
                .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                .is_none()
        );

        // Selection that wins before the queued maintenance keeps it deferred.
        let next = DrainOwnerRecord::candidate(
            &region,
            1,
            6,
            DrainStart {
                data_persisted_index: 0,
                truncated_index: 0,
                last_index: 0,
            },
            record.limits(),
        )
        .unwrap();
        let next_id = next.id();
        assert_ne!(next_id, id);
        assert_eq!(
            owner.try_select(next, &engine).unwrap(),
            DrainSelection::Selected(next_id)
        );
        StoreMsgHandler::new(&mut worker.store_fsm, &mut worker.ctx)
            .handle_msg(StoreMsg::GcRetiredSnapshotBudgets);
        assert_eq!(engine.get_state(0, &counter_key), Some(counter.clone()));
        assert!(receiver.try_recv().is_err());
        assert!(owner.cancel_unpublished(next_id).unwrap());

        // Ordinary work already in the frontier cannot share this cleanup's
        // prepayment; retry only after that work has left the context.
        worker.ctx.raft_wb.set_state(1, 1, 0, b"pending", b"value");
        StoreMsgHandler::new(&mut worker.store_fsm, &mut worker.ctx)
            .handle_msg(StoreMsg::GcRetiredSnapshotBudgets);
        assert_eq!(engine.get_state(0, &counter_key), Some(counter));
        assert!(receiver.try_recv().is_err());
        let _pending = mem::take(&mut worker.ctx.raft_wb);
        worker.router.send_store(StoreMsg::GcRetiredSnapshotBudgets);
        worker.handle_store_msg();
        let Some(IoWorkerTask::IoTask(task)) = receiver.try_recv().unwrap() else {
            panic!("expected isolated prepaid snapshot budget cleanup");
        };
        assert!(task.drain_token.is_none());
        assert!(task.readies.is_empty());
        assert!(engine.get_state(0, &counter_key).is_none());
        assert_eq!(engine.get_state(0, &root_key), Some(roots.clone()));
        engine.persist(task.raft_wb).unwrap();
        drop(worker);
        drop(owner);
        drop(engine);
        let reopened = open_test_drain_engine(&path);
        assert!(reopened.get_state(0, &counter_key).is_none());
        assert_eq!(reopened.get_state(0, &root_key), Some(roots));
        drop(reopened);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_optional_state_cleanup_is_prepaid_and_durable() {
        let (mut worker, _peer, directory) = new_test_worker();
        let path = directory.path().join("optional-state");
        let engine = open_test_drain_engine(&path);
        worker.ctx.global.engines.raft = engine.clone();
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        worker.ctx.owner_io_sender = Some(sender);
        let mut batch = WriteBatch::new();
        batch.set_state(1, 1, 0, b"optional", b"value");
        assert!(worker.ctx.try_publish_optional_state(batch));
        assert_eq!(engine.get_state(1, b"optional").unwrap().as_ref(), b"value");
        assert!(worker.ctx.raft_wb.is_empty());
        let IoWorkerTask::IoTask(task) = receiver.try_recv().unwrap().unwrap() else {
            panic!("expected isolated optional state write");
        };
        assert!(task.drain_token.is_none());
        assert!(task.readies.is_empty());
        engine.persist(task.raft_wb).unwrap();
        drop(worker);
        drop(engine);
        let reopened = open_test_drain_engine(&path);
        assert_eq!(
            reopened.get_state(1, b"optional").unwrap().as_ref(),
            b"value"
        );
        drop(reopened);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_optional_state_cleanup_denial_leaves_metadata_unchanged() {
        let (mut worker, _peer, directory) = new_test_worker();
        let engine = RfEngine::open_with_io_budget(
            &directory.path().join("optional-denied"),
            &RfEngineConfig::default(),
            None,
            None,
            IoAdmissionConfig {
                minimum_free: 0,
                admission_headroom: u64::MAX,
            },
        )
        .unwrap();
        worker.ctx.global.engines.raft = engine.clone();
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        worker.ctx.owner_io_sender = Some(sender);
        let mut batch = WriteBatch::new();
        batch.set_state(1, 1, 0, b"optional", b"value");
        assert!(!worker.ctx.try_publish_optional_state(batch));
        assert!(engine.get_state(1, b"optional").is_none());
        assert!(worker.ctx.raft_wb.is_empty());
        assert!(receiver.try_recv().is_err());
        drop(worker);
        drop(engine);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_optional_state_cleanup_cannot_borrow_full_or_local_owner() {
        let (mut worker, _peer, _directory) = new_test_worker();
        let (_owner_directory, engine, owner, region) = new_test_drain_owner();
        worker.ctx.global.engines.raft = engine.clone();
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let (sender, receiver) = tikv_util::mpsc::unbounded();
        worker.ctx.owner_io_sender = Some(sender);
        let limits = owner.record().unwrap().limits().io;
        for recovery_only in [false, true] {
            if recovery_only {
                let candidate = DrainOwnerRecord::recovery_candidate(
                    &region,
                    1,
                    6,
                    DrainStart {
                        data_persisted_index: 0,
                        truncated_index: 0,
                        last_index: 0,
                    },
                    limits,
                )
                .unwrap();
                owner.try_select(candidate, &engine).unwrap();
            }
            let record = owner.record().unwrap();
            assert_eq!(record.is_recovery_only(), recovery_only);
            let mut batch = WriteBatch::new();
            batch.set_state(1, 1, 0, b"optional", b"value");
            assert!(!worker.ctx.try_publish_optional_state(batch));
            assert!(engine.get_state(1, b"optional").is_none());
            assert_eq!(owner.record().unwrap().io_used(), record.io_used());
            assert!(receiver.try_recv().is_err());
            assert!(owner.cancel_unpublished(record.id()).unwrap());
        }
        tikv_util::thread_group::mark_shutdown();
    }

    fn test_pre_step_fence(region_id: u64, peer_id: u64) -> WitnessPreStepFence {
        WitnessPreStepFence {
            region_id,
            peer_id,
            term: 1,
            version: 1,
            conf_ver: 1,
        }
    }

    fn test_pre_step_fence_for_peer(peer: &PeerStates) -> WitnessPreStepFence {
        let peer_fsm = peer.peer_fsm.lock().unwrap();
        let epoch = peer_fsm.peer.region().get_region_epoch();
        WitnessPreStepFence {
            region_id: peer_fsm.peer.region_id,
            peer_id: peer_fsm.peer.peer_id(),
            term: peer_fsm.peer.term(),
            version: epoch.get_version(),
            conf_ver: epoch.get_conf_ver(),
        }
    }

    #[test]
    fn test_ancestor_election_rejects_stale_and_unrelated_raft_envelopes() {
        let (_worker, peer, _directory) = new_test_worker();
        let mut fsm = peer.peer_fsm.lock().unwrap();
        fsm.peer.peer.set_is_witness(true);
        let mut region = fsm.peer.region().clone();
        region.mut_peers()[0] = fsm.peer.peer.clone();
        region.mut_peers().push(tikv_util::store::new_peer(2, 2));
        fsm.peer.mut_store().set_region(region.clone());
        let mut message = kvproto::raft_serverpb::RaftMessage::default();
        message.set_region_id(region.get_id());
        message.set_region_epoch(region.get_region_epoch().clone());
        message.set_to_peer(fsm.peer.peer.clone());
        message.set_from_peer(region.get_peers()[1].clone());
        message
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgTimeoutNow);
        message.mut_message().set_term(fsm.peer.term());
        message.mut_message().set_from(2);
        message.mut_message().set_to(fsm.peer.peer_id());
        assert!(valid_witness_election(
            &PeerMsg::RaftMessage(message.clone()),
            &fsm.peer
        ));
        let mut stale_epoch = message.clone();
        stale_epoch.mut_region_epoch().set_version(0);
        let mut stale_term = message.clone();
        stale_term.mut_message().set_term(fsm.peer.term() - 1);
        let mut wrong_target = message.clone();
        wrong_target.mut_to_peer().set_store_id(9);
        let mut foreign_sender = message.clone();
        foreign_sender.mut_from_peer().set_id(9);
        foreign_sender.mut_message().set_from(9);
        let mut tombstone = message.clone();
        tombstone.set_is_tombstone(true);
        let mut with_entry = message.clone();
        with_entry
            .mut_message()
            .mut_entries()
            .push(Entry::default());
        let mut with_snapshot = message;
        with_snapshot
            .mut_message()
            .mut_snapshot()
            .mut_metadata()
            .set_index(5);
        for invalid in [
            stale_epoch,
            stale_term,
            wrong_target,
            foreign_sender,
            tombstone,
            with_entry,
            with_snapshot,
        ] {
            assert!(!valid_witness_election(
                &PeerMsg::RaftMessage(invalid),
                &fsm.peer
            ));
        }
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_retained_ancestor_control_waits_for_clear_and_checks_peer_identity() {
        let (mut worker, peer, _directory) = new_test_worker();
        let (_owner_directory, _engine, owner, _region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let fence = test_pre_step_fence_for_peer(&peer);
        worker.deferred_witness_control = Some(WitnessDeferredControl {
            fence,
            inbox: PeerInbox {
                peer: peer.clone(),
                msgs: vec![Box::new(PeerMsg::Tick)],
            },
        });
        assert!(worker.take_deferred_witness_control().is_none());
        assert!(worker.deferred_witness_control.is_some());
        assert!(owner.cancel_unpublished(id).unwrap());
        assert!(worker.take_deferred_witness_control().is_some());
        assert!(worker.take_deferred_witness_control().is_none());
        for stale in [
            WitnessPreStepFence {
                term: fence.term + 1,
                ..fence
            },
            WitnessPreStepFence {
                version: fence.version + 1,
                ..fence
            },
            WitnessPreStepFence {
                conf_ver: fence.conf_ver + 1,
                ..fence
            },
            WitnessPreStepFence {
                peer_id: fence.peer_id + 1,
                ..fence
            },
        ] {
            worker.deferred_witness_control = Some(WitnessDeferredControl {
                fence: stale,
                inbox: PeerInbox {
                    peer: peer.clone(),
                    msgs: vec![Box::new(PeerMsg::Tick)],
                },
            });
            assert!(worker.take_deferred_witness_control().is_none());
        }
        let (_replacement_worker, replacement, _replacement_directory) = new_test_worker();
        worker.ctx.insert_peer(fence.region_id, replacement);
        worker.deferred_witness_control = Some(WitnessDeferredControl {
            fence,
            inbox: PeerInbox {
                peer,
                msgs: vec![Box::new(PeerMsg::Tick)],
            },
        });
        assert!(worker.take_deferred_witness_control().is_none());
        tikv_util::thread_group::mark_shutdown();
    }

    fn test_pre_step_append(fence: WitnessPreStepFence) -> kvproto::raft_serverpb::RaftMessage {
        let mut message = kvproto::raft_serverpb::RaftMessage::default();
        message.set_region_id(fence.region_id);
        message.mut_to_peer().set_id(fence.peer_id);
        message.mut_to_peer().set_is_witness(true);
        message.mut_region_epoch().set_version(fence.version);
        message.mut_region_epoch().set_conf_ver(fence.conf_ver);
        message.mut_message().set_term(fence.term);
        message
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgAppend);
        let mut entry = raft::eraftpb::Entry::default();
        entry.set_index(1);
        entry.set_term(fence.term);
        message.mut_message().mut_entries().push(entry);
        message
    }

    fn test_pre_step_heartbeat_with_plan(
        peer: &PeerStates,
    ) -> (kvproto::raft_serverpb::RaftMessage, uuid::Uuid) {
        let peer_fsm = peer.peer_fsm.lock().unwrap();
        let source = peer_fsm.peer.get_store().last_index();
        let plan_id = uuid::Uuid::new_v4();
        let mut plan = kvproto::raft_serverpb::WitnessDrainPlan::default();
        plan.set_format_version(witness_drain_plan::WITNESS_DRAIN_PLAN_FORMAT_VERSION);
        plan.set_plan_id(plan_id.as_bytes().to_vec());
        plan.set_source_applied_index(source);
        plan.set_source_commit_index(source);
        plan.set_source_last_index(source);
        plan.set_flush_ledger_incarnation(1);
        plan.set_flush_ledger_revision(1);
        plan.set_writable_generation(1);
        plan.set_writable_write_sequence(1);
        plan.set_flush_change_sets(1);
        plan.set_flush_change_set_bytes(1024);
        plan.set_flush_l0_files(1);
        plan.set_max_flush_change_set_bytes(1024);
        let mut pressure = kvproto::raft_serverpb::WitnessLogPressure::default();
        pressure.set_session_id(uuid::Uuid::new_v4().as_bytes().to_vec());
        pressure.set_request_id(1);
        pressure.set_drain_plan(plan);

        let mut raft = raft::eraftpb::Message::default();
        raft.set_msg_type(raft::eraftpb::MessageType::MsgHeartbeat);
        raft.set_from(2);
        raft.set_to(peer_fsm.peer.peer_id());
        raft.set_term(peer_fsm.peer.term());
        raft.set_commit(source);
        let mut message = kvproto::raft_serverpb::RaftMessage::default();
        message.set_region_id(peer_fsm.peer.region_id);
        message.set_region_epoch(peer_fsm.peer.region().get_region_epoch().clone());
        message.set_from_peer(peer_fsm.peer.region().get_peers()[1].clone());
        message.set_to_peer(peer_fsm.peer.peer.clone());
        message.set_message(raft);
        message.set_witness_log_pressure(pressure);
        (message, plan_id)
    }

    #[test]
    fn test_reclaimed_owner_ignores_retransmitted_plan_after_resource_relief() {
        let (mut worker, peer, _directory) = new_test_worker();
        let fence = test_pre_step_fence_for_peer(&peer);
        let mut pressure = Box::new(witness_pressure::WitnessPressure::default());
        let (sample_id, received) = pressure.start_sample(Duration::ZERO).unwrap();
        let checkpoint = peer
            .peer_fsm
            .lock()
            .unwrap()
            .peer
            .get_store()
            .data_persisted_log_index()
            .unwrap_or_default();
        pressure.complete_sample(
            sample_id,
            received,
            witness_pressure::WitnessResourceSample {
                usage: Some(rfengine::RetainedLogUsage {
                    checkpoint_index: checkpoint,
                    ..Default::default()
                }),
                available: Some(worker.ctx.cfg.witness_control_reserve.0 * 4),
                used_percent: Some(10),
            },
        );
        // The last response still described the old owner, but the Store has
        // now physically cleared it. Local resource relief ignores that old
        // session fence rather than allocating another owner for its retry.
        pressure.retain_drain_owner(Some(uuid::Uuid::new_v4()));
        peer.peer_fsm.lock().unwrap().peer.witness_pressure = Some(pressure);

        let mut append = test_pre_step_append(fence);
        let mut request = kvproto::raft_serverpb::WitnessLogPressure::default();
        request.set_session_id(uuid::Uuid::new_v4().as_bytes().to_vec());
        request.set_request_id(7);
        request.set_drain_plan(kvproto::raft_serverpb::WitnessDrainPlan::default());
        append.set_witness_log_pressure(request.clone());
        let mut heartbeat = append.clone();
        heartbeat
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgHeartbeat);
        heartbeat.mut_message().clear_entries();
        let mut inbox = PeerInbox {
            peer,
            msgs: vec![
                Box::new(PeerMsg::RaftMessage(heartbeat)),
                Box::new(PeerMsg::RaftMessage(append)),
            ],
        };
        assert!(!worker.try_begin_witness_pre_step(&mut inbox));
        assert!(!worker.witness_pre_step.is_blocked());
        for message in inbox.msgs {
            let PeerMsg::RaftMessage(message) = *message else {
                panic!("expected original Raft message");
            };
            let mut expected = request.clone();
            expected.clear_drain_plan();
            assert_eq!(message.get_witness_log_pressure(), &expected);
        }
    }

    #[test]
    fn test_local_recovery_owner_never_acknowledges_full_flush_plan() {
        let (mut worker, peer, _worker_directory) = new_test_worker();
        let (_owner_directory, engine, owner, _region) = new_test_drain_owner();
        let previous = owner.record().unwrap();
        assert!(owner.cancel_unpublished(previous.id()).unwrap());
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            let mut region = fsm.peer.region().clone();
            region.mut_peers()[0].set_is_witness(true);
            region.mut_peers().push(tikv_util::store::new_peer(2, 2));
            fsm.peer.peer.set_is_witness(true);
            fsm.peer.mut_store().set_region(region);
            fsm.peer.witness_pressure = Some(Box::default());
        }
        let (mut message, plan_id) = test_pre_step_heartbeat_with_plan(&peer);
        let mut fsm = peer.peer_fsm.lock().unwrap();
        let region = fsm.peer.region().clone();
        let term = fsm.peer.term();
        let pressure = fsm.peer.witness_pressure.as_mut().unwrap();
        pressure.receive_request(
            term,
            region.get_region_epoch(),
            message.get_witness_log_pressure(),
        );
        assert!(pressure.record_drain_owner(
            term,
            region.get_region_epoch(),
            plan_id,
            previous.id()
        ));
        let candidate = DrainOwnerRecord::recovery_candidate(
            &region,
            1,
            term,
            DrainStart {
                data_persisted_index: 0,
                truncated_index: 0,
                last_index: fsm.peer.get_store().last_index(),
            },
            previous.limits().io,
        )
        .unwrap();
        owner.try_select(candidate, &engine).unwrap();
        assert!(fsm.peer.bind_witness_drain_owner(&worker.ctx, &mut message));
        let response = fsm
            .peer
            .witness_pressure
            .as_ref()
            .unwrap()
            .response(
                term,
                region.get_region_epoch(),
                5,
                fsm.peer.get_store().witness_pressure_progress(),
                &worker.ctx.cfg,
            )
            .unwrap();
        assert!(response.get_accepted_drain_plan_id().is_empty());
        assert!(response.get_drain_owner_id().is_empty());
        assert_ne!(
            response.get_level(),
            kvproto::raft_serverpb::WitnessLogPressureLevel::PressureNormal
        );
        drop(fsm);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_witness_pre_step_selector_reserves_and_binds_heartbeat_owner() {
        exercise_witness_selector(TestWitnessSelectorInput::FullPlan);
    }

    #[test]
    fn test_witness_tick_selects_idle_recovery_budget_before_campaign_without_pd() {
        exercise_witness_selector(TestWitnessSelectorInput::LocalTick);
    }

    #[test]
    fn test_witness_normal_campaign_keeps_idle_budget_without_selecting_owner() {
        exercise_witness_selector(TestWitnessSelectorInput::HealthyLocalTick);
    }

    #[test]
    fn test_witness_normal_vote_persists_without_selecting_idle_recovery_owner() {
        exercise_witness_selector(TestWitnessSelectorInput::HealthyLocalVote);
    }

    #[test]
    fn test_witness_temporary_leader_keeps_idle_budget_after_resource_relief() {
        exercise_witness_selector(TestWitnessSelectorInput::HealthyLeaderTick);
    }

    #[test]
    fn test_witness_topology_timeout_now_selects_idle_budget_before_campaign() {
        exercise_witness_selector(TestWitnessSelectorInput::HealthyTopologyTimeoutNow);
    }

    #[test]
    fn test_witness_vote_selects_recovery_budget_before_term_change_without_pd() {
        exercise_witness_selector(TestWitnessSelectorInput::LocalVote);
    }

    #[derive(Clone, Copy)]
    enum TestWitnessSelectorInput {
        FullPlan,
        LocalTick,
        HealthyLocalTick,
        HealthyLocalVote,
        HealthyLeaderTick,
        HealthyTopologyTimeoutNow,
        LocalVote,
    }

    fn exercise_witness_selector(input: TestWitnessSelectorInput) {
        use crate::store::tests::{new_test_engines_with_io_budget, new_test_raft_ctx};

        ::test_util::init_log_for_test();
        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        region.mut_peers().push(tikv_util::store::new_peer(2, 2));
        region.mut_peers().push(tikv_util::store::new_peer(3, 3));
        let (engines, directory) = new_test_engines_with_io_budget(&region);
        engines.kv.remove_shard(1);
        let mut batch = WriteBatch::new();
        write_peer_state(&mut batch, 1, &region, PeerState::Normal, None);
        batch.set_state(
            1,
            1,
            0,
            rfengine::WITNESS_APPLY_STATE_KEY,
            &RaftApplyState::new(RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM).marshal(),
        );
        let metadata = load_engine_meta(&engines.raft, 1, 1).unwrap();
        write_engine_meta(&mut batch, 1, &metadata);
        engines.raft.write(batch).unwrap();

        let mut cfg = Config::default();
        cfg.store_capability = StoreCapability::LogOnly;
        let mut ctx = new_test_raft_ctx(engines.clone(), None);
        ctx.cfg = cfg.clone();
        ctx.global.cfg = Arc::new(tikv_util::config::VersionTrack::new(cfg.clone()));
        ctx.global.store.set_id(1);
        // `new_test_raft_ctx` returns only a scheduler, so its short-lived
        // worker pool is already gone. Keep a real read worker alive for the
        // asynchronous suffix stage exercised by this integrated test.
        let read_worker = tikv_util::worker::Worker::new("test-witness-selector-read");
        ctx.global.read_scheduler = read_worker.start(
            "test-witness-selector-read",
            crate::store::worker::ReadRunner::new(engines.raft.clone(), ctx.global.router.clone()),
        );
        let fsm = PeerFsm::create(
            1,
            &cfg,
            engines.clone(),
            &region,
            ctx.global.read_scheduler.clone(),
        )
        .unwrap();
        assert!(
            witness_suffix::WitnessSuffixRequest::capture(
                &fsm.peer,
                witness_suffix::MAX_WITNESS_SUFFIX_ENTRIES,
                witness_suffix::MAX_WITNESS_SUFFIX_ENCODED_BYTES,
            )
            .is_some(),
            "selector fixture must expose a stable follower-W suffix"
        );
        let peer = PeerStates::new(Applier::new_from_peer(&fsm), fsm);
        let owner = Arc::new(StoreDrainOwner::load(&engines.raft).unwrap());
        if matches!(
            input,
            TestWitnessSelectorInput::LocalTick
                | TestWitnessSelectorInput::HealthyLocalTick
                | TestWitnessSelectorInput::HealthyLocalVote
                | TestWitnessSelectorInput::HealthyLeaderTick
                | TestWitnessSelectorInput::HealthyTopologyTimeoutNow
        ) {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            let request = witness_suffix::WitnessSuffixRequest::capture_recovery(
                &fsm.peer,
                witness_suffix::MAX_WITNESS_SUFFIX_ENTRIES,
                witness_suffix::MAX_WITNESS_SUFFIX_ENCODED_BYTES,
            )
            .unwrap();
            let suffix = request
                .clone()
                .fetch(&engines.raft)
                .into_entries_if_identity_current(&request, &fsm.peer)
                .unwrap();
            let admission = witness_admission::WitnessMetadataAdmission::default();
            let frontier = admission.capture(|_| {});
            let candidate = witness_admission::project_witness_local_recovery(
                &mut fsm,
                &engines.raft,
                &cfg,
                &Default::default(),
                &frontier,
                suffix,
            )
            .unwrap();
            let id = candidate.id();
            assert_eq!(
                owner.try_select(candidate, &engines.raft).unwrap(),
                DrainSelection::Selected(id)
            );
            assert!(owner.cancel_unpublished(id).unwrap());
            assert!(owner.has_idle_bundle());
            fsm.peer.need_campaign = !matches!(
                input,
                TestWitnessSelectorInput::HealthyLocalVote
                    | TestWitnessSelectorInput::HealthyLeaderTick
                    | TestWitnessSelectorInput::HealthyTopologyTimeoutNow
            );
            if matches!(input, TestWitnessSelectorInput::HealthyLeaderTick) {
                // Preserve the stable durable frontier while exercising a
                // temporary leader that already finished its election Ready.
                fsm.peer.raft_group.raft.state = raft::StateRole::Leader;
                fsm.peer.raft_group.raft.leader_id = fsm.peer.peer_id();
            }
            if matches!(input, TestWitnessSelectorInput::HealthyTopologyTimeoutNow) {
                engines.raft.add_dependent(1, 100);
            }
            fsm.ticker.schedule(crate::store::ticker::PEER_TICK_RAFT);
            if matches!(
                input,
                TestWitnessSelectorInput::HealthyLocalTick
                    | TestWitnessSelectorInput::HealthyLocalVote
                    | TestWitnessSelectorInput::HealthyLeaderTick
                    | TestWitnessSelectorInput::HealthyTopologyTimeoutNow
            ) {
                let mut pressure = witness_pressure::WitnessPressure::default();
                let (sample_id, received) = pressure.start_sample(Duration::ZERO).unwrap();
                pressure.complete_sample(
                    sample_id,
                    received,
                    witness_pressure::WitnessResourceSample {
                        usage: Some(rfengine::RetainedLogUsage {
                            checkpoint_index: fsm
                                .peer
                                .get_store()
                                .witness_pressure_progress()
                                .retention_boundary(),
                            ..Default::default()
                        }),
                        available: Some(cfg.witness_control_reserve.0 * 4),
                        used_percent: Some(10),
                    },
                );
                fsm.peer.witness_pressure = Some(Box::new(pressure));
            }
        }
        ctx.global.witness_drain_owner = Some(owner.clone());

        let (peer_sender, peer_receiver) = crate::raft_router_peer_channel(0);
        let (store_sender, store_receiver) = tikv_util::mpsc::unbounded();
        let router = RaftRouter::new(peer_sender, store_sender);
        ctx.global.router = router.clone();
        let store_fsm = StoreFsm::new(store_receiver, &cfg);
        let startup = StartupBatchState::new(&cfg, []);
        let mut store_ctx =
            StoreContext::new(ctx, Arc::new(Mutex::new(StoreMeta::new(0))), startup);
        store_ctx.insert_peer(1, peer.clone());
        let (mut io_worker, io_sender) = IoWorker::new(
            engines.raft.clone(),
            Some(owner.clone()),
            Arc::new(kvengine::dfs::InMemFs::new()),
            router.clone(),
            Box::new(crate::store::tests::MockTransport::new()),
            1 << 20,
            Duration::ZERO,
            0,
            false,
            Arc::new(AtomicU64::new(0)),
        );
        let props = tikv_util::thread_group::current_properties();
        let io_thread = std::thread::Builder::new()
            .name("test-witness-selector-io".to_owned())
            .spawn_wrapper(move || {
                tikv_util::thread_group::set_properties(props);
                io_worker.run();
            })
            .unwrap();
        #[derive(Clone)]
        struct TestApplyPoolContext {
            engine: kvengine::Engine,
            router: RaftRouter,
        }

        // SAFETY: `RaftRouter::clone` creates the per-thread sender state used
        // by the new apply worker. The shared closure only clones this context,
        // matching the production apply-pool initialization contract.
        unsafe impl Sync for TestApplyPoolContext {}

        let apply_context = TestApplyPoolContext {
            engine: engines.kv.clone(),
            router: router.clone(),
        };
        let apply_props = tikv_util::thread_group::current_properties();
        let apply_pool =
            tikv_util::yatp_pool::YatpPoolBuilder::new(tikv_util::yatp_pool::DefaultTicker)
                .name_prefix("test-witness-selector")
                .thread_count(1, 1, 1)
                .after_start(move || {
                    tikv_util::thread_group::set_properties(apply_props.clone());
                    let apply_ctx = ApplyContext::new(
                        apply_context.engine.clone(),
                        Some(apply_context.router.clone()),
                        None,
                        None,
                    );
                    APPLY_CTX_STATE.with_borrow_mut(|state| {
                        state.write(apply_ctx);
                    });
                })
                .before_stop(|| {
                    APPLY_CTX_STATE.with_borrow_mut(|state| {
                        // SAFETY: `after_start` initializes this thread-local
                        // context exactly once for every apply worker.
                        unsafe { state.assume_init_drop() };
                    });
                })
                .build_future_pool();
        let mut worker = RaftWorker::new(
            store_ctx,
            peer_receiver,
            router,
            io_sender.clone(),
            store_fsm,
            CpuUtilCollector::new("test-witness-selector".to_owned()).get_cpu_util_ref(),
            apply_pool,
        );
        let (trigger, plan_id) = match input {
            TestWitnessSelectorInput::FullPlan => {
                let (heartbeat, plan) = test_pre_step_heartbeat_with_plan(&peer);
                (PeerMsg::RaftMessage(heartbeat), Some(plan))
            }
            TestWitnessSelectorInput::LocalTick
            | TestWitnessSelectorInput::HealthyLocalTick
            | TestWitnessSelectorInput::HealthyLeaderTick => (PeerMsg::Tick, None),
            TestWitnessSelectorInput::LocalVote
            | TestWitnessSelectorInput::HealthyLocalVote
            | TestWitnessSelectorInput::HealthyTopologyTimeoutNow => {
                let fsm = peer.peer_fsm.lock().unwrap();
                let mut message = kvproto::raft_serverpb::RaftMessage::default();
                message.set_region_id(1);
                message.set_region_epoch(fsm.peer.region().get_region_epoch().clone());
                message.set_to_peer(fsm.peer.peer.clone());
                message.set_from_peer(fsm.peer.region().get_peers()[1].clone());
                let raft = message.mut_message();
                if matches!(input, TestWitnessSelectorInput::HealthyTopologyTimeoutNow) {
                    assert_eq!(fsm.peer.get_role(), raft::StateRole::Follower);
                    assert!(!fsm.peer.need_campaign);
                    assert!(engines.raft.has_dependents(1));
                    raft.set_msg_type(raft::eraftpb::MessageType::MsgTimeoutNow);
                    raft.set_term(fsm.peer.term());
                } else {
                    raft.set_msg_type(raft::eraftpb::MessageType::MsgRequestVote);
                    raft.set_term(fsm.peer.term() + 1);
                }
                raft.set_from(2);
                raft.set_to(1);
                raft.set_index(fsm.peer.get_store().last_index());
                raft.set_log_term(fsm.peer.get_store().last_term());
                (PeerMsg::RaftMessage(message), None)
            }
        };
        worker.process_received_inboxes(
            vec![PeerInbox {
                peer: peer.clone(),
                msgs: vec![Box::new(trigger)],
            }],
            &mut [],
        );
        if matches!(
            input,
            TestWitnessSelectorInput::HealthyLocalTick | TestWitnessSelectorInput::HealthyLocalVote
        ) {
            assert!(!worker.witness_pre_step.is_blocked());
            assert!(worker.deferred_peer_inboxes.is_empty());
            assert!(owner.record().is_none());
            assert!(owner.has_idle_bundle());
            // Ordinary Readies are batched until the worker's loop boundary;
            // owner Readies publish immediately through their funded window.
            persist_states(&mut worker.ctx, &io_sender);
            let (persisted_tx, persisted_rx) = sync_channel(1);
            io_sender
                .send(Some(IoWorkerTask::Barrier {
                    completion: persisted_tx,
                }))
                .unwrap();
            persisted_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            if matches!(input, TestWitnessSelectorInput::HealthyLocalVote) {
                let state =
                    crate::store::peer_storage::load_last_raft_state(&engines.raft, 1).unwrap();
                assert_eq!(state.term, RAFT_INIT_LOG_TERM + 1);
                assert_eq!(state.vote, 2);
            } else {
                assert!(matches!(
                    peer.peer_fsm.lock().unwrap().peer.get_role(),
                    raft::StateRole::PreCandidate | raft::StateRole::Candidate
                ));
            }
            assert!(
                engines
                    .raft
                    .get_state(0, rfengine::DRAIN_OWNER_STATE_KEY)
                    .is_none()
            );
            io_sender.send(None).unwrap();
            io_thread.join().unwrap();
            drop(worker);
            read_worker.stop();
            drop(directory);
            tikv_util::thread_group::mark_shutdown();
            return;
        }
        assert!(worker.witness_pre_step.is_blocked());
        assert_eq!(worker.deferred_peer_inboxes.len(), 1);

        let deadline = StdInstant::now() + Duration::from_secs(5);
        while worker.witness_pre_step.is_blocked() {
            assert!(StdInstant::now() < deadline, "selector did not complete");
            worker.drive_witness_pre_step();
            worker.poll_witness_pre_step_completion();
            std::thread::sleep(Duration::from_millis(10));
        }
        let owner_record = owner.record().unwrap();
        assert_eq!(owner_record.region_id(), 1);
        assert_eq!(owner_record.peer_id(), 1);
        assert_eq!(owner.phase(owner_record.id()), Some(DrainPhase::Active));
        assert!(worker.deferred_peer_trigger.is_none());

        // A temporary leader's later canonical no-op is funded by the held
        // window. Candidate/vote paths with fresh Normal evidence above keep
        // that same idle bundle untouched and use ordinary prepaid IO instead.
        if matches!(input, TestWitnessSelectorInput::HealthyLeaderTick) {
            peer.peer_fsm
                .lock()
                .unwrap()
                .peer
                .raft_group
                .propose(vec![], vec![])
                .unwrap();
        }
        // Dispatching the exact parked Heartbeat records the plan/owner pair
        // before Raft step, so the next pressure response can acknowledge it.
        worker.process_received_inboxes(vec![], &mut []);
        assert!(worker.deferred_peer_inboxes.is_empty());
        let peer_fsm = peer.peer_fsm.lock().unwrap();
        if let Some(plan_id) = plan_id {
            let response = peer_fsm
                .peer
                .witness_pressure
                .as_ref()
                .unwrap()
                .response(
                    peer_fsm.peer.term(),
                    peer_fsm.peer.region().get_region_epoch(),
                    peer_fsm.peer.raft_group.raft.raft_log.persisted,
                    peer_fsm.peer.get_store().witness_pressure_progress(),
                    &cfg,
                )
                .unwrap();
            assert_eq!(response.get_accepted_drain_plan_id(), plan_id.as_bytes());
            assert_eq!(response.get_drain_owner_id(), owner_record.id().as_bytes());
        } else {
            assert!(owner_record.is_recovery_only());
            assert_eq!(owner_record.limits().business_bytes, 0);
            assert_eq!(owner_record.limits().full_control_entries, 0);
            assert!(worker.admitted_witness_trigger.is_none());
            match input {
                TestWitnessSelectorInput::LocalTick
                | TestWitnessSelectorInput::HealthyTopologyTimeoutNow => assert!(matches!(
                    peer_fsm.peer.get_role(),
                    raft::StateRole::PreCandidate | raft::StateRole::Candidate
                )),
                TestWitnessSelectorInput::HealthyLeaderTick => {
                    assert_eq!(peer_fsm.peer.get_role(), raft::StateRole::Leader)
                }
                TestWitnessSelectorInput::LocalVote => {
                    assert_eq!(peer_fsm.peer.term(), RAFT_INIT_LOG_TERM + 1)
                }
                TestWitnessSelectorInput::HealthyLocalTick
                | TestWitnessSelectorInput::HealthyLocalVote
                | TestWitnessSelectorInput::FullPlan => unreachable!(),
            }
        }
        drop(peer_fsm);

        let (persisted_tx, persisted_rx) = sync_channel(1);
        io_sender
            .send(Some(IoWorkerTask::Barrier {
                completion: persisted_tx,
            }))
            .unwrap();
        persisted_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        if plan_id.is_none() {
            assert_eq!(
                witness_drain::DrainOwnerRecord::durable_snapshot_owner(&engines.raft, 1).unwrap(),
                Some(owner_record.id())
            );
            assert!(owner.record().unwrap().io_used().ready_batches > 0);
        }
        if matches!(input, TestWitnessSelectorInput::HealthyLeaderTick) {
            // Its persisted no-op still exceeds control apply. Resource relief
            // must not make that live temporary-leader window reclaimable.
            assert!(
                !owner
                    .freeze_for_checkpoint_seal(
                        owner_record.id(),
                        witness_drain::DrainReclaimProgress {
                            data_persisted_index: RAFT_INIT_LOG_INDEX,
                            control_applied_index: RAFT_INIT_LOG_INDEX,
                            truncated_index: RAFT_INIT_LOG_INDEX,
                            has_parent: false,
                            has_dependents: false,
                        },
                    )
                    .unwrap()
            );
            assert_eq!(owner.phase(owner_record.id()), Some(DrainPhase::Active));
        }
        if matches!(
            input,
            TestWitnessSelectorInput::LocalTick | TestWitnessSelectorInput::FullPlan
        ) {
            let control_result = || MsgApplyResult {
                peer_id: 1,
                apply_generation: 0,
                results: VecDeque::new(),
                apply_state: RaftApplyState::new(RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM),
                metrics: Default::default(),
                bucket_stat: None,
                encryption_paused_index: None,
            };

            // A second peer on the same engine cannot campaign or publish an
            // apply cursor through this Store's selected physical claim.
            let mut foreign = PeerFsm::replicate(
                1,
                &cfg,
                engines.clone(),
                2,
                peer.peer_fsm
                    .lock()
                    .unwrap()
                    .peer
                    .region()
                    .get_region_epoch()
                    .clone(),
                tikv_util::store::new_witness_peer(1, 21),
                worker.ctx.global.read_scheduler.clone(),
            )
            .unwrap();
            foreign.peer.need_campaign = true;
            let foreign = PeerStates::new(Applier::new_from_peer(&foreign), foreign);
            worker.ctx.insert_peer(2, foreign.clone());
            let observed = Arc::new(AtomicBool::new(false));
            let observer = observed.clone();
            let mut foreign_apply = control_result();
            foreign_apply.peer_id = 21;
            worker.process_received_inboxes(
                vec![PeerInbox {
                    peer: foreign.clone(),
                    msgs: vec![
                        Box::new(PeerMsg::Tick),
                        Box::new(PeerMsg::ApplyResult(foreign_apply)),
                        Box::new(PeerMsg::CasualMessage(
                            CasualMessage::WitnessE2eRegionState {
                                callback: Box::new(move |_| {
                                    observer.store(true, Ordering::SeqCst);
                                }),
                            },
                        )),
                    ],
                }],
                &mut [],
            );
            assert!(observed.load(Ordering::SeqCst));
            assert!(foreign.peer_fsm.lock().unwrap().peer.need_campaign);
            assert_eq!(worker.deferred_peer_inboxes.len(), 1);
            assert!(matches!(
                worker.deferred_peer_inboxes[0].msgs[0].as_ref(),
                PeerMsg::ApplyResult(_)
            ));

            // An unrelated Store completion must not hide the owned cursor
            // publication queued behind it, even with ordinary IO fenced.
            peer.peer_fsm
                .lock()
                .unwrap()
                .peer
                .pending_apply_results
                .push(control_result());
            let before = owner.record().unwrap().io_used().ready_batches;
            worker.router.send_store(StoreMsg::ApplyResult {
                region_id: 2,
                peer_id: 2,
            });
            worker.router.send_store(StoreMsg::ApplyResult {
                region_id: 1,
                peer_id: 1,
            });
            worker.handle_store_msg();
            assert_eq!(worker.deferred_owner_store_msgs.len(), 1);
            assert!(owner.record().unwrap().io_used().ready_batches > before);
            let (done_tx, done_rx) = sync_channel(1);
            io_sender
                .send(Some(IoWorkerTask::Barrier {
                    completion: done_tx,
                }))
                .unwrap();
            done_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            // Freeze the persisted revision. A reliable apply callback waits,
            // while diagnostics behind it remain observable without new IO.
            assert!(
                owner
                    .freeze_for_checkpoint_seal(
                        owner_record.id(),
                        witness_drain::DrainReclaimProgress {
                            data_persisted_index: RAFT_INIT_LOG_INDEX,
                            control_applied_index: RAFT_INIT_LOG_INDEX,
                            truncated_index: RAFT_INIT_LOG_INDEX,
                            has_parent: false,
                            has_dependents: false,
                        }
                    )
                    .unwrap()
            );
            let observed = Arc::new(AtomicBool::new(false));
            let observer = observed.clone();
            let before = owner.record().unwrap().io_used().ready_batches;
            worker.process_received_inboxes(
                vec![PeerInbox {
                    peer: peer.clone(),
                    msgs: vec![
                        Box::new(PeerMsg::ApplyResult(control_result())),
                        Box::new(PeerMsg::CasualMessage(
                            CasualMessage::WitnessE2eRegionState {
                                callback: Box::new(move |_| {
                                    observer.store(true, Ordering::SeqCst);
                                }),
                            },
                        )),
                    ],
                }],
                &mut [],
            );
            assert!(observed.load(Ordering::SeqCst));
            assert_eq!(worker.deferred_peer_inboxes.len(), 2);
            let owned_inbox = worker
                .deferred_peer_inboxes
                .iter()
                .find(|inbox| inbox.peer.peer_fsm.lock().unwrap().region_id() == 1)
                .unwrap();
            assert!(matches!(
                owned_inbox.msgs[0].as_ref(),
                PeerMsg::ApplyResult(_)
            ));
            assert_eq!(owner.record().unwrap().io_used().ready_batches, before);

            // Periodic Store heartbeats have no RFEngine write. A frozen
            // window must not hide Store liveness from PD or spend owner IO.
            let (pd_scheduler, mut pd_tasks) = tikv_util::worker::dummy_scheduler();
            worker.ctx.global.pd_scheduler = pd_scheduler;
            worker.ctx.cfg.pd_store_heartbeat_tick_interval =
                worker.ctx.cfg.raft_base_tick_interval;
            worker.store_fsm.start_time = Some(tikv_util::time::get_time());
            worker.store_fsm.last_tick = Instant::now() - Duration::from_secs(5);
            worker.handle_store_msg();
            assert!(matches!(
                pd_tasks.recv_timeout(Duration::from_secs(1)).unwrap(),
                Some(PdTask::StoreHeartbeat { .. })
            ));
            assert_eq!(owner.record().unwrap().io_used().ready_batches, before);
            assert_eq!(worker.deferred_owner_store_msgs.len(), 1);
        }
        io_sender.send(None).unwrap();
        io_thread.join().unwrap();

        let deadline = StdInstant::now() + Duration::from_secs(5);
        loop {
            let apply_idle = {
                let state = peer.apply_task_state.lock().unwrap();
                !state.is_running && state.pending_msgs.is_empty()
            };
            if apply_idle {
                break;
            }
            assert!(StdInstant::now() < deadline, "apply worker did not drain");
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(worker);
        read_worker.stop();
        drop(directory);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_witness_pre_step_open_keeps_normal_store_and_peer_dispatch() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let store_called = Arc::new(AtomicBool::new(false));
        let store_called_for_callback = store_called.clone();
        worker.router.send_store(StoreMsg::GetRegionById {
            region_id: 1,
            callback: Box::new(move |_| {
                store_called_for_callback.store(true, Ordering::Release);
            }),
        });
        worker.handle_store_msg();
        assert!(store_called.load(Ordering::Acquire));
        assert!(worker.deferred_store_msg.is_none());

        // This minimal fixture does not register a data-serving peer. A
        // stopped inbox exercises the original Open dispatch branch without
        // entering unrelated Ready and apply side effects.
        peer.peer_fsm.lock().unwrap().stop();
        worker.process_received_inboxes(
            vec![PeerInbox {
                peer,
                msgs: vec![Box::new(PeerMsg::Tick)],
            }],
            &mut [],
        );
        assert!(worker.deferred_peer_inboxes.is_empty());
        assert!(!worker.witness_pre_step.is_blocked());
    }

    #[test]
    fn test_active_owner_filters_unquoted_append_before_raft_step() {
        let (mut worker, peer, _worker_directory) = new_test_worker();
        let (_owner_directory, _owner_engine, owner, _region) = new_test_drain_owner();
        worker.ctx.global.witness_drain_owner = Some(owner.clone());

        let append = |entry: Entry| {
            let mut message = kvproto::raft_serverpb::RaftMessage::default();
            message.set_region_id(1);
            message.mut_to_peer().set_id(1);
            message
                .mut_message()
                .set_msg_type(raft::eraftpb::MessageType::MsgAppend);
            message.mut_message().mut_entries().push(entry);
            Box::new(PeerMsg::RaftMessage(message))
        };

        let mut business = Entry::default();
        business.set_index(1);
        business.set_term(6);
        business.set_data(vec![1; 32].into());

        let mut recovery_noop = Entry::default();
        recovery_noop.set_index(1);
        recovery_noop.set_term(6);

        // SwitchMemTable may be encrypted. CONTROL is injected only after the
        // Full proposer validates it as maintenance work.
        let mut flush_control = Entry::default();
        flush_control.set_index(2);
        flush_control.set_term(6);
        flush_control.set_data(vec![2; 32].into());
        flush_control.set_context(
            (ProposalContext::CONTROL | ProposalContext::ENCRYPTED)
                .to_vec()
                .into(),
        );

        let mut conflicting_retry = Entry::default();
        conflicting_retry.set_index(1);
        conflicting_retry.set_term(7);

        let mut snapshot = kvproto::raft_serverpb::RaftMessage::default();
        snapshot.set_region_id(1);
        snapshot.mut_to_peer().set_id(1);
        snapshot
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgSnapshot);

        let mut inbox = PeerInbox {
            peer,
            msgs: vec![
                append(business),
                append(recovery_noop),
                append(flush_control),
                append(conflicting_retry),
                Box::new(PeerMsg::RaftMessage(snapshot)),
                Box::new(PeerMsg::Tick),
            ],
        };
        worker.filter_active_witness_owner_messages(&mut inbox);

        assert_eq!(inbox.msgs.len(), 3);
        let retained_indices: Vec<_> = inbox
            .msgs
            .iter()
            .filter_map(|message| match message.as_ref() {
                PeerMsg::RaftMessage(message) => message
                    .get_message()
                    .get_entries()
                    .first()
                    .map(|entry| entry.get_index()),
                _ => None,
            })
            .collect();
        assert_eq!(retained_indices, vec![1, 2]);
        assert!(matches!(inbox.msgs.last().unwrap().as_ref(), PeerMsg::Tick));
        assert_eq!(owner.record().unwrap().accepted_through(), 0);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_active_owner_recovers_uncommitted_tail_without_refunding_debt() {
        let (mut worker, peer, _worker_directory) = new_test_worker();
        let (_owner_directory, engine, owner, region) = new_test_drain_owner();
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let entries: Vec<_> = (6..=8)
            .map(|index| {
                let mut entry = Entry::default();
                entry.set_index(index);
                entry.set_term(6);
                entry.set_data(vec![1; 32].into());
                entry
            })
            .collect();
        let (batch, _, token) = prepare_test_drain_ready(&owner, &region, 1, 6, &entries);
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            fsm.peer.raft_group.raft.become_follower(6, 2);
            fsm.peer.raft_group.raft.raft_log.append(&entries);
            fsm.peer.raft_group.raft.raft_log.commit_to(6);
        }

        let mut replacement = Entry::default();
        replacement.set_index(7);
        replacement.set_term(7);
        let append = |entry: Entry| {
            let mut message = kvproto::raft_serverpb::RaftMessage::default();
            message.set_region_id(1);
            message.mut_to_peer().set_id(1);
            let raft = message.mut_message();
            raft.set_msg_type(raft::eraftpb::MessageType::MsgAppend);
            raft.set_from(2);
            raft.set_to(1);
            raft.set_term(entry.get_term());
            raft.set_index(entry.get_index() - 1);
            raft.set_log_term(6);
            raft.set_commit(6);
            raft.mut_entries().push(entry);
            Box::new(PeerMsg::RaftMessage(message))
        };
        let mut committed_replacement = replacement.clone();
        committed_replacement.set_index(6);
        let mut with_context = replacement.clone();
        with_context.set_context(vec![0; 8192].into());
        let mut with_unknown = replacement.clone();
        with_unknown
            .mut_unknown_fields()
            .add_length_delimited(100, vec![0; 8192]);
        let mut business_replacement = replacement.clone();
        business_replacement.set_data(vec![2; 32].into());
        let mut inbox = PeerInbox {
            peer: peer.clone(),
            msgs: vec![
                append(committed_replacement),
                append(with_context),
                append(with_unknown),
                append(business_replacement),
                append(replacement.clone()),
                append(replacement.clone()),
                // The discarded business tail is no longer a free duplicate.
                append(entries[2].clone()),
            ],
        };
        worker.filter_active_witness_owner_messages(&mut inbox);
        assert_eq!(inbox.msgs.len(), 2);
        let PeerMsg::RaftMessage(message) = *inbox.msgs.remove(0) else {
            panic!("expected funded recovery Append");
        };
        {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            fsm.peer
                .raft_group
                .step(message.get_message().clone())
                .unwrap();
            assert_eq!(fsm.peer.raft_group.raft.raft_log.last_index(), 7);
            assert_eq!(fsm.peer.raft_group.raft.raft_log.term(7).unwrap(), 7);
            assert_eq!(fsm.peer.raft_group.raft.raft_log.committed, 6);
        }

        // The persisted owner uses its original protected ticket for the
        // replacement. Physical bytes spent on the discarded suffix remain
        // charged across restart; only its required data boundary shrinks.
        let before = owner.record().unwrap();
        let mut batch = WriteBatch::new();
        batch.append_raft_log(1, 1, 0, &replacement);
        let token = owner
            .prepare_ready(
                before.id(),
                DrainReady {
                    number: 2,
                    term: 7,
                    epoch: region.get_region_epoch(),
                    entries: &[replacement],
                    recovery_control: true,
                },
                &mut batch,
            )
            .unwrap();
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        let recovered = StoreDrainOwner::load(&engine).unwrap().record().unwrap();
        assert_eq!(recovered.id(), before.id());
        assert_eq!(recovered.business_used(), before.business_used());
        assert!(recovered.io_used().uncompressed_bytes > before.io_used().uncompressed_bytes);
        assert_eq!(recovered.required_data_index(), 6);
        assert_eq!(recovered.accepted_through(), 7);
        assert_eq!(
            recovered.remaining_recovery_log_entries() + 1,
            before.remaining_recovery_log_entries()
        );
        let remaining = recovered.remaining_recovery_log_entries();
        let mut inbox = PeerInbox {
            peer,
            msgs: (8..=8 + remaining)
                .map(|term| {
                    let mut entry = Entry::default();
                    entry.set_index(7);
                    entry.set_term(term);
                    append(entry)
                })
                .collect(),
        };
        worker.filter_active_witness_owner_messages(&mut inbox);
        assert_eq!(inbox.msgs.len() as u64, remaining);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_active_owner_inbox_does_not_overwrite_newly_committed_recovery_noop() {
        for commit_type in [
            None,
            Some(raft::eraftpb::MessageType::MsgHeartbeat),
            Some(raft::eraftpb::MessageType::MsgAppend),
        ] {
            check_active_owner_inbox_committed_noop(commit_type);
        }
    }

    fn check_active_owner_inbox_committed_noop(commit_type: Option<raft::eraftpb::MessageType>) {
        let (mut worker, peer, _worker_directory) = new_test_worker();
        let (_owner_directory, engine, owner, region) = new_test_drain_owner();
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let mut retained = Entry::default();
        retained.set_index(6);
        retained.set_term(6);
        let (batch, _, token) =
            prepare_test_drain_ready(&owner, &region, 1, 6, &[retained.clone()]);
        engine.write(batch).unwrap();
        owner.on_persisted(token);
        {
            let mut fsm = peer.peer_fsm.lock().unwrap();
            fsm.peer.raft_group.raft.become_follower(6, 2);
            fsm.peer.raft_group.raft.raft_log.append(&[retained]);
        }
        let append = |term, commit| {
            let mut entry = Entry::default();
            entry.set_index(7);
            entry.set_term(term);
            let mut message = kvproto::raft_serverpb::RaftMessage::default();
            message.set_region_id(1);
            message.mut_to_peer().set_id(1);
            message
                .mut_message()
                .set_msg_type(raft::eraftpb::MessageType::MsgAppend);
            message.mut_message().set_from(2);
            message.mut_message().set_to(1);
            message.mut_message().set_term(term);
            message.mut_message().set_index(6);
            message.mut_message().set_log_term(6);
            message.mut_message().set_commit(commit);
            message.mut_message().mut_entries().push(entry);
            Box::new(PeerMsg::RaftMessage(message))
        };
        // Commit either in the nonempty Append itself, or in a subsequent
        // heartbeat/empty Append before the next leader replaces the tail.
        let mut messages = vec![append(7, 7)];
        if let Some(commit_type) = commit_type {
            let PeerMsg::RaftMessage(first) = messages[0].as_mut() else {
                unreachable!();
            };
            first.mut_message().set_commit(6);
            let mut commit = kvproto::raft_serverpb::RaftMessage::default();
            commit.set_region_id(1);
            commit.mut_to_peer().set_id(1);
            commit.mut_message().set_msg_type(commit_type);
            commit.mut_message().set_from(2);
            commit.mut_message().set_to(1);
            commit.mut_message().set_term(7);
            commit.mut_message().set_index(7);
            commit.mut_message().set_log_term(7);
            commit.mut_message().set_commit(7);
            messages.push(Box::new(PeerMsg::RaftMessage(commit)));
        }
        let retained_count = messages.len();
        messages.push(append(8, 7));
        let mut inbox = PeerInbox {
            peer: peer.clone(),
            msgs: messages,
        };
        worker.filter_active_witness_owner_messages(&mut inbox);
        assert_eq!(inbox.msgs.len(), retained_count);
        let mut fsm = peer.peer_fsm.lock().unwrap();
        for message in inbox.msgs {
            let PeerMsg::RaftMessage(message) = *message else {
                unreachable!();
            };
            fsm.peer
                .raft_group
                .step(message.get_message().clone())
                .unwrap();
        }
        assert_eq!(fsm.peer.raft_group.raft.raft_log.committed, 7);
        assert_eq!(fsm.peer.raft_group.raft.raft_log.term(7).unwrap(), 7);
        drop(fsm);
        tikv_util::thread_group::mark_shutdown();
    }

    #[test]
    fn test_witness_pre_step_parks_store_and_peer_dispatch_until_separate_completion() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let fence = test_pre_step_fence_for_peer(&peer);
        let (generation, completion_tx) = worker
            .park_store_msg_for_witness_pre_step(
                StoreMsg::RaftMessage(test_pre_step_append(fence)),
                fence,
            )
            .unwrap();
        worker.router.send_store(StoreMsg::ApplyResult {
            region_id: 1,
            peer_id: 1,
        });
        worker.handle_store_msg();
        assert!(matches!(
            &worker.deferred_store_msg,
            Some(StoreMsg::RaftMessage(_))
        ));

        // An entire received inbox, including its tick and Raft message, is
        // held before handle_msgs and Ready can mutate the peer.
        let mut inboxes = VecDeque::from([PeerInbox {
            peer: peer.clone(),
            msgs: vec![
                Box::new(PeerMsg::Tick),
                Box::new(PeerMsg::RaftMessage(
                    kvproto::raft_serverpb::RaftMessage::default(),
                )),
            ],
        }]);
        worker.process_inboxes(&mut inboxes, &mut []);
        assert_eq!(inboxes.len(), 1);
        assert_eq!(inboxes.front().unwrap().msgs.len(), 2);
        assert_eq!(peer.peer_fsm.lock().unwrap().ticker.tick_flag, 0);

        // A stale async result cannot release the Store frontier, even when
        // it has the same Region ID.
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence: test_pre_step_fence(1, 4),
                result: WitnessPreStepResult::Admitted(uuid::Uuid::new_v4()),
            })
            .unwrap();
        worker.poll_witness_pre_step_completion();
        assert!(worker.witness_pre_step.is_blocked());
        worker.handle_store_msg();
        assert!(worker.deferred_store_msg.is_some());

        // Completion has its own channel, so the parked Store message does
        // not have to execute to unblock the pending selection.
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Admitted(uuid::Uuid::new_v4()),
            })
            .unwrap();
        worker.poll_witness_pre_step_completion();
        worker.handle_store_msg();
        assert!(worker.deferred_store_msg.is_none());
        peer.peer_fsm.lock().unwrap().stop();
        worker.process_inboxes(&mut inboxes, &mut []);
        assert!(inboxes.is_empty());
    }

    #[test]
    fn test_witness_pre_step_parks_received_peer_batch_before_tick() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let fence = test_pre_step_fence_for_peer(&peer);
        let inbox = PeerInbox {
            peer: peer.clone(),
            msgs: vec![
                Box::new(PeerMsg::Tick),
                Box::new(PeerMsg::RaftMessage(test_pre_step_append(fence))),
            ],
        };
        let (generation, completion_tx) = worker
            .park_peer_inbox_for_witness_pre_step(inbox, 1, fence)
            .unwrap_or_else(|_| panic!("failed to park peer inbox"));
        assert_eq!(worker.deferred_peer_inboxes.len(), 1);
        assert_eq!(worker.deferred_peer_inboxes.front().unwrap().msgs.len(), 2);
        assert_eq!(peer.peer_fsm.lock().unwrap().ticker.tick_flag, 0);

        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Admitted(uuid::Uuid::new_v4()),
            })
            .unwrap();
        worker.poll_witness_pre_step_completion();
        let mut pending = mem::take(&mut worker.deferred_peer_inboxes);
        peer.peer_fsm.lock().unwrap().stop();
        worker.process_inboxes(&mut pending, &mut []);
        assert!(pending.is_empty());
    }

    #[test]
    fn test_witness_pre_step_parks_new_peer_before_store_validation() {
        let (mut worker, _peer, _tmp_dir) = new_test_worker();
        let fence = WitnessPreStepFence {
            region_id: 2,
            peer_id: 4,
            term: 9,
            version: 7,
            conf_ver: 3,
        };
        let (generation, completion_tx) = worker
            .park_store_msg_for_witness_pre_step(
                StoreMsg::RaftMessage(test_pre_step_append(fence)),
                fence,
            )
            .unwrap();
        worker.handle_store_msg();
        assert!(worker.ctx.try_get_peer(2).is_none());
        assert!(matches!(
            &worker.deferred_store_msg,
            Some(StoreMsg::RaftMessage(_))
        ));

        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Admitted(uuid::Uuid::new_v4()),
            })
            .unwrap();
        worker.poll_witness_pre_step_completion();
        // The test stops at the pre-step frontier; normal creation will still
        // validate Store ID, epoch and capability when this message dispatches.
    }

    #[test]
    fn test_witness_pre_step_denial_and_timeout_reopen_frontier() {
        let fence = test_pre_step_fence(1, 1);
        let mut frontier = WitnessPreStepFrontier::new();
        let (generation, completion_tx) = frontier.begin(fence).unwrap();
        assert!(frontier.begin(test_pre_step_fence(2, 2)).is_none());
        let orphaned_owner = uuid::Uuid::new_v4();
        completion_tx
            .send(WitnessPreStepCompletion {
                generation: generation + 1,
                fence,
                result: WitnessPreStepResult::Admitted(orphaned_owner),
            })
            .unwrap();
        assert_eq!(
            frontier.poll_completion(),
            vec![WitnessPreStepOutcome::OrphanedOwner {
                owner: orphaned_owner,
                reason: "witness pre-step completion arrived after its frontier closed",
            }]
        );
        assert!(frontier.is_blocked());
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Denied,
            })
            .unwrap();
        assert_eq!(
            frontier.poll_completion(),
            vec![WitnessPreStepOutcome::Rejected {
                fence,
                reason: "witness pre-step admission denied",
            }]
        );
        assert!(!frontier.is_blocked());
        assert!(frontier.begin(fence).is_some());

        let mut timed_out = WitnessPreStepFrontier::new();
        let (generation, completion_tx) = timed_out.begin(fence).unwrap();
        timed_out.state = WitnessPreStepState::Pending {
            generation,
            fence,
            started_at: StdInstant::now() - WITNESS_PRE_STEP_TIMEOUT,
        };
        let late_owner = uuid::Uuid::new_v4();
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Admitted(late_owner),
            })
            .unwrap();
        assert_eq!(
            timed_out.poll_completion(),
            vec![
                WitnessPreStepOutcome::Rejected {
                    fence,
                    reason: "witness pre-step admission timed out",
                },
                WitnessPreStepOutcome::OrphanedOwner {
                    owner: late_owner,
                    reason: "witness pre-step completion arrived after its frontier closed",
                },
            ]
        );
        assert!(!timed_out.is_blocked());
    }

    #[test]
    fn test_witness_pre_step_denial_drops_store_append_and_keeps_later_store_work() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let fence = test_pre_step_fence_for_peer(&peer);
        let (generation, completion_tx) = worker
            .park_store_msg_for_witness_pre_step(
                StoreMsg::RaftMessage(test_pre_step_append(fence)),
                fence,
            )
            .unwrap();
        let callback_called = Arc::new(AtomicBool::new(false));
        let callback_result = callback_called.clone();
        worker.router.send_store(StoreMsg::GetRegionById {
            region_id: fence.region_id,
            callback: Box::new(move |_| callback_result.store(true, Ordering::Release)),
        });
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Denied,
            })
            .unwrap();

        worker.poll_witness_pre_step_completion();
        assert!(!worker.witness_pre_step.is_blocked());
        assert!(worker.deferred_store_msg.is_none());
        worker.handle_store_msg();
        assert!(callback_called.load(Ordering::Acquire));
    }

    #[test]
    fn test_witness_pre_step_denial_keeps_non_advancing_leader_heartbeat() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let fence = test_pre_step_fence_for_peer(&peer);
        let committed = {
            let mut peer_fsm = peer.peer_fsm.lock().unwrap();
            peer_fsm.peer.raft_group.raft.leader_id = 2;
            let last_index = peer_fsm.peer.raft_group.raft.raft_log.last_index();
            peer_fsm.peer.raft_group.raft.raft_log.committed = last_index;
            last_index
        };
        let mut heartbeat = test_pre_step_append(fence);
        heartbeat
            .mut_message()
            .set_msg_type(raft::eraftpb::MessageType::MsgHeartbeat);
        heartbeat.mut_message().clear_entries();
        heartbeat.mut_message().set_from(2);
        heartbeat.mut_message().set_commit(committed + 1);
        let mut pressure = kvproto::raft_serverpb::WitnessLogPressure::default();
        pressure.set_drain_plan(kvproto::raft_serverpb::WitnessDrainPlan::default());
        heartbeat.set_witness_log_pressure(pressure);
        assert!(raft_message_requests_witness_owner(&heartbeat));
        let inbox = PeerInbox {
            peer,
            msgs: vec![
                Box::new(PeerMsg::RaftMessage(heartbeat)),
                Box::new(PeerMsg::RaftMessage(test_pre_step_append(fence))),
                Box::new(PeerMsg::Tick),
            ],
        };
        let (generation, completion_tx) = worker
            .park_peer_inbox_for_witness_pre_step(inbox, 0, fence)
            .unwrap_or_else(|_| panic!("failed to park peer inbox"));
        // Store work received while peer admission is blocked is unrelated to
        // the triggering peer packet and must remain queued.
        worker.deferred_store_msg = Some(StoreMsg::Tick);
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Denied,
            })
            .unwrap();

        worker.poll_witness_pre_step_completion();

        assert!(worker.deferred_peer_trigger.is_none());
        assert!(matches!(worker.deferred_store_msg, Some(StoreMsg::Tick)));
        let pending = worker.deferred_peer_inboxes.front().unwrap();
        assert_eq!(pending.msgs.len(), 2);
        let PeerMsg::RaftMessage(heartbeat) = pending.msgs[0].as_ref() else {
            panic!("expected retained heartbeat");
        };
        assert_eq!(
            heartbeat.get_message().get_msg_type(),
            raft::eraftpb::MessageType::MsgHeartbeat
        );
        assert!(heartbeat.has_witness_log_pressure());
        assert!(!heartbeat.get_witness_log_pressure().has_drain_plan());
        assert!(!raft_message_requests_witness_owner(heartbeat));
        assert!(matches!(pending.msgs[1].as_ref(), PeerMsg::Tick));
    }

    #[test]
    fn test_unconfirmed_owner_cannot_dispatch_after_selector_timeout() {
        let (mut worker, peer, _directory) = new_test_worker();
        let (_owner_directory, _engine, owner, _region) = new_test_drain_owner();
        let id = owner.record().unwrap().id();
        worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        peer.peer_fsm.lock().unwrap().peer.need_campaign = true;
        assert!(worker.has_unconfirmed_witness_owner());
        let before = peer.peer_fsm.lock().unwrap().peer.term();
        worker.process_received_inboxes(
            vec![PeerInbox {
                peer: peer.clone(),
                msgs: vec![Box::new(PeerMsg::Tick)],
            }],
            &mut [],
        );
        assert_eq!(worker.deferred_peer_inboxes.len(), 1);
        assert!(peer.peer_fsm.lock().unwrap().peer.need_campaign);
        assert_eq!(peer.peer_fsm.lock().unwrap().peer.term(), before);
        assert_eq!(owner.record().unwrap().io_used().ready_batches, 0);
        worker.admitted_witness_owner = Some(uuid::Uuid::new_v4());
        assert!(worker.has_unconfirmed_witness_owner());
        worker.admitted_witness_owner = Some(id);
        assert!(!worker.has_unconfirmed_witness_owner());
        assert!(owner.cancel_unpublished(id).unwrap());
    }

    #[test]
    fn test_witness_pre_step_late_success_cancels_unpublished_owner_after_timeout() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let (_owner_directory, _owner_engine, owner, _) = new_test_drain_owner();
        let owner_id = owner.record().unwrap().id();
        worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let fence = test_pre_step_fence_for_peer(&peer);
        let inbox = PeerInbox {
            peer,
            msgs: vec![
                Box::new(PeerMsg::RaftMessage(test_pre_step_append(fence))),
                Box::new(PeerMsg::Tick),
            ],
        };
        let (generation, completion_tx) = worker
            .park_peer_inbox_for_witness_pre_step(inbox, 0, fence)
            .unwrap_or_else(|_| panic!("failed to park peer inbox"));
        worker.witness_pre_step.state = WitnessPreStepState::Pending {
            generation,
            fence,
            started_at: StdInstant::now() - WITNESS_PRE_STEP_TIMEOUT,
        };
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Admitted(owner_id),
            })
            .unwrap();

        worker.poll_witness_pre_step_completion();
        assert!(!worker.witness_pre_step.is_blocked());
        assert!(owner.record().is_none());
        let pending = worker.deferred_peer_inboxes.front().unwrap();
        assert_eq!(pending.msgs.len(), 1);
        assert!(matches!(pending.msgs[0].as_ref(), PeerMsg::Tick));
    }

    #[test]
    fn test_witness_pre_step_rejects_completion_after_peer_removal() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        let (_owner_directory, _owner_engine, owner, _) = new_test_drain_owner();
        let owner_id = owner.record().unwrap().id();
        worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
        worker.ctx.global.witness_drain_owner = Some(owner.clone());
        let fence = test_pre_step_fence_for_peer(&peer);
        let inbox = PeerInbox {
            peer,
            msgs: vec![
                Box::new(PeerMsg::Tick),
                Box::new(PeerMsg::RaftMessage(test_pre_step_append(fence))),
                Box::new(PeerMsg::RaftMessage(test_pre_step_append(fence))),
                Box::new(PeerMsg::Tick),
            ],
        };
        let (generation, completion_tx) = worker
            .park_peer_inbox_for_witness_pre_step(inbox, 1, fence)
            .unwrap_or_else(|_| panic!("failed to park peer inbox"));
        worker.ctx.remove_peer(fence.region_id);
        completion_tx
            .send(WitnessPreStepCompletion {
                generation,
                fence,
                result: WitnessPreStepResult::Admitted(owner_id),
            })
            .unwrap();
        worker.poll_witness_pre_step_completion();
        assert!(!worker.witness_pre_step.is_blocked());
        assert!(worker.deferred_peer_trigger.is_none());
        assert!(owner.record().is_none());
        let pending = worker.deferred_peer_inboxes.front().unwrap();
        assert_eq!(pending.msgs.len(), 2);
        assert!(
            pending
                .msgs
                .iter()
                .all(|msg| matches!(msg.as_ref(), PeerMsg::Tick))
        );
    }

    #[test]
    fn test_log_only_store_clears_aux_workers_after_config_update() {
        let (mut worker, peer, _tmp_dir) = new_test_worker();
        worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
        worker.ctx.cfg.aux_worker_count = 4;
        worker.active_aux_count = 2;

        worker.update_active_aux_count();
        assert_eq!(worker.active_aux_count, 0);

        let mut inboxes = vec![
            PeerInbox {
                peer: peer.clone(),
                msgs: vec![Box::new(PeerMsg::Tick)],
            },
            PeerInbox {
                peer,
                msgs: vec![Box::new(PeerMsg::Tick)],
            },
        ];
        worker.batch_msg_count = 2;
        worker.try_send_aux_task(&mut inboxes);
        assert_eq!(inboxes.len(), 2);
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
    fn test_stale_witness_inbox_releases_replaced_peer_and_completes_callback() {
        use kvproto::raft_cmdpb::RaftCmdRequest;
        use trace_event::types::TraceContext;

        for replacement_id in [None, Some(1), Some(4)] {
            let (mut worker, original, _directory) = new_test_worker();
            worker.ctx.cfg.store_capability = StoreCapability::LogOnly;
            worker.ctx.global.engines.kv.remove_shard(1);
            worker.ctx.remove_peer(1);
            drop(original);
            let mut region = initial_region(1, 1, 1);
            region.mut_peers()[0].set_is_witness(true);
            region.mut_peers().push(tikv_util::store::new_peer(2, 2));
            region.mut_peers().push(tikv_util::store::new_peer(3, 3));
            let make_peer = |region: &Region| {
                let fsm = PeerFsm::create(
                    1,
                    &worker.ctx.cfg,
                    worker.ctx.global.engines.clone(),
                    region,
                    worker.ctx.global.read_scheduler.clone(),
                )
                .unwrap();
                PeerStates::new(Applier::new_from_peer(&fsm), fsm)
            };
            let old = make_peer(&region);
            let weak = Arc::downgrade(&old.peer_fsm);
            let replacement = replacement_id.map(|peer_id| {
                let mut region = region.clone();
                region.mut_peers()[0].set_id(peer_id);
                region.mut_region_epoch().set_version(2);
                // Split preprocessing installs the child's Raft and shard
                // metadata before the Store registers the new instance.
                let engines = &worker.ctx.global.engines;
                prepare_bootstrap_cluster(engines, &region, peer_id).unwrap();
                engines.kv.remove_shard(region.get_id());
                make_peer(&region)
            });
            worker.ctx.insert_peer(1, old.clone());
            worker.ctx.global.witness_drain_owner = Some(Arc::new(
                StoreDrainOwner::load(&worker.ctx.global.engines.raft).unwrap(),
            ));
            worker
                .local_witness_retry_at
                .insert(1, StdInstant::now() + Duration::from_secs(60));
            let (sender, receiver) = sync_channel(1);
            let mut request = RaftCmdRequest::default();
            request.mut_header().set_region_id(1);
            request.mut_header().set_peer(region.get_peers()[0].clone());
            worker.deferred_peer_inboxes.push_back(PeerInbox {
                peer: old,
                msgs: vec![Box::new(PeerMsg::RaftCommand(RaftCommand::new(
                    request,
                    TraceContext::default(),
                    Callback::write(Box::new(move |response| {
                        sender.send(response.response).unwrap();
                    })),
                )))],
            });

            // Split can replace an uninitialized placeholder with the same
            // peer ID. Removing it or installing a different peer is stale too.
            worker.ctx.remove_peer(1);
            if let Some(replacement) = replacement {
                worker.ctx.insert_peer(1, replacement);
            }
            worker.process_received_inboxes(vec![], &mut []);
            assert_eq!(weak.strong_count(), 0, "replacement {:?}", replacement_id);
            assert!(worker.deferred_peer_inboxes.is_empty());
            assert!(
                receiver
                    .try_recv()
                    .unwrap()
                    .get_header()
                    .get_error()
                    .has_region_not_found()
            );
            assert!(!worker.witness_pre_step.is_blocked());
        }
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
