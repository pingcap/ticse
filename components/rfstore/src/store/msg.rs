// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(any(test, feature = "testexport"))]
use std::collections::HashSet;
use std::{
    borrow::Cow,
    collections::VecDeque,
    fmt,
    fmt::Debug,
    sync::Arc,
    time::{Duration, Instant as StdInstant},
};

use cloud_encryption::EncryptionState;
use health_controller::{InspectFactor, LatencyInspector};
use kvengine::{
    FilePrepareType,
    table::{TxnFile, schema_file::SchemaFile},
};
use kvenginepb::TxnFileRef;
use kvproto::{
    kvrpcpb::ExtraOp as TxnExtraOp,
    metapb, pdpb,
    raft_cmdpb::{RaftCmdRequest, RaftCmdResponse},
    raft_serverpb as rspb,
    raft_serverpb::RaftMessage,
};
use pd_client::{BucketMeta, BucketStat};
use protobuf::Message;
use raft_proto::eraftpb;
use raftstore::store::{
    fsm::ChangeObserver,
    local_metrics::{RaftMetrics, TimeTracker},
};
use smallvec::{SmallVec, smallvec};
use tikv_util::time::Instant;
use tracker::{TrackerToken, get_tls_tracker_token};
use uuid::Uuid;

use super::{Peer, RaftApplyState};
use crate::store::{
    ApplyMetrics, ExecResult, Proposal, RegionIdVer, RegionSnapshot, TrimOverBoundParameter,
    util::KeysInfoFormatter,
};

#[derive(Debug)]
pub enum PeerMsg {
    RaftMessage(rspb::RaftMessage),
    RaftCommand(RaftCommand),
    Tick,
    Start,
    ApplyResult(MsgApplyResult),
    CasualMessage(CasualMessage),
    /// Message that can't be lost but rarely created. If they are lost, real
    /// bad things happen like some peers will be considered dead in the
    /// group.
    SignificantMsg(SignificantMsg),
    GenerateEngineChangeSet(kvenginepb::ChangeSet, Callback),
    ApplySnapshotResult(kvenginepb::ChangeSet),
    PrepareChangeSetResult(
        kvengine::Result<kvengine::ChangeSet>,
        u64, // peer_id
    ),
    PrepareCommitMergeResult(
        kvengine::Result<kvengine::ChangeSet>,
        u64, // commit index
    ),
    PrepareTxnFileResult {
        entry_index: u64,
        peer_id: u64,
        apply_generation: u64,
        txn_file: TxnFile,
    },
    Persisted(PersistReady),
    RaftlogFetched(crate::store::worker::FetchedLogs),
    ColdRegionTick(u64 /* sweep id */),
    ColdReadIndexTimeout,
    ColdLeaderProbeTimeout,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ColdCampaignReason {
    ReadIndexTimeout,
    LeaderUnknown,
    LeaderStoreDown,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ColdLeaderProbeTask {
    /// Time at which the follower may campaign if the probe has not completed.
    pub(crate) deadline: StdInstant,
    pub(crate) probe_id: Uuid,
    pub(crate) leader_id: u64,
    pub(crate) campaign_reason: ColdCampaignReason,
}

impl PeerMsg {
    pub(crate) fn size(&self) -> usize {
        match self {
            PeerMsg::RaftMessage(msg) => {
                let entries = msg.get_message().get_entries();
                let mut size = 0;
                for entry in entries {
                    size += entry.data.len();
                }
                size
            }
            PeerMsg::RaftCommand(cmd) => cmd.request_size,
            PeerMsg::RaftlogFetched(res) => {
                if let Ok(ents) = &res.logs.ents {
                    let mut size = 0;
                    for entry in ents.iter() {
                        size += entry.data.len();
                    }
                    return size;
                }
                0
            }
            _ => 0,
        }
    }

    pub(crate) fn work_kind(&self) -> &'static str {
        match self {
            Self::RaftMessage(_) => "raft_message",
            Self::RaftCommand(_) => "raft_command",
            Self::GenerateEngineChangeSet(cs, _) => {
                match super::peer_worker_metrics::change_set_kind(cs) {
                    "flush" => "generate_flush",
                    "compaction" => "generate_compaction",
                    _ => "generate_other",
                }
            }
            Self::PrepareChangeSetResult(Ok(cs), _) => {
                match super::peer_worker_metrics::change_set_kind(cs) {
                    "flush" => "prepared_flush",
                    "compaction" => "prepared_compaction",
                    _ => "prepared_other",
                }
            }
            Self::PrepareChangeSetResult(Err(_), _) => "prepare_error",
            Self::ApplyResult(_) => "apply_result",
            Self::Persisted(_) => "persisted",
            Self::Tick | Self::ColdRegionTick(_) => "tick",
            Self::RaftlogFetched(_) => "raftlog_fetched",
            _ => "other",
        }
    }

    pub(crate) fn type_code(&self) -> u8 {
        match self {
            PeerMsg::RaftMessage(_) => 1,
            PeerMsg::RaftCommand(_) => 2,
            PeerMsg::Tick => 3,
            PeerMsg::Start => 4,
            PeerMsg::ApplyResult(_) => 5,
            PeerMsg::CasualMessage(_) => 6,
            PeerMsg::SignificantMsg(_) => 7,
            PeerMsg::GenerateEngineChangeSet(..) => 8,
            PeerMsg::ApplySnapshotResult(_) => 9,
            PeerMsg::PrepareChangeSetResult(..) => 10,
            PeerMsg::PrepareCommitMergeResult(..) => 11,
            PeerMsg::PrepareTxnFileResult { .. } => 12,
            PeerMsg::Persisted(_) => 13,
            PeerMsg::RaftlogFetched(_) => 17,
            PeerMsg::ColdRegionTick(_) => 18,
            PeerMsg::ColdReadIndexTimeout => 19,
            PeerMsg::ColdLeaderProbeTimeout => 20,
        }
    }
}

#[derive(Debug)]
pub(crate) enum ApplyMsg {
    Apply {
        start: std::time::Instant,
        apply: MsgApply,
    },
    Registration(MsgRegistration),
    PendingSplit(kvenginepb::ChangeSet),
    ApplyChangeSet(kvengine::ChangeSet),
    PrepareChangeSet {
        cs: kvenginepb::ChangeSet,
        encryption_state: EncryptionState,
        reload_snap: Option<kvenginepb::Snapshot>, /* The snap contains the current files that
                                                    * need to be reloaded. */
        prepare_type: FilePrepareType,
    },
    PrepareMerge,
    PrepareCommitMerge {
        source: kvenginepb::ChangeSet,
        commit_index: u64,
    },
    ResumeCommitMerge {
        source: kvengine::ChangeSet,
        commit_index: u64,
    },
    PrepareRollbackMerge(u64 /* initial flush sequence */),
    UnsafeDestroy {
        region_id: u64,
    },
    Maintenance {
        region_id: u64,
    },
    PrepareTxnFile {
        txn_file_ref: TxnFileRef,
        commit_index: u64,
        encryption_state: EncryptionState,
    },
    ResumeTxnFile {
        commit_index: u64,
        apply_generation: u64,
        txn_file: TxnFile,
    },
    TriggerRefreshShardStates,
    Change {
        cmd: ChangeObserver,
        region_epoch: metapb::RegionEpoch,
        cb: Callback,
    },
}

impl ApplyMsg {
    pub fn estimated_size(&self) -> usize {
        match self {
            // Currently only MsgApply (potentially large) is
            // considered.
            ApplyMsg::Apply { apply: m, .. } => m.estimated_size(),
            _ => 0,
        }
    }

    pub fn on_schedule(&mut self, metrics: &RaftMetrics, now: std::time::Instant) {
        if let ApplyMsg::Apply { apply: m, .. } = self {
            for cb in &mut m.cbs {
                for tracker in cb.cb.write_trackers_mut() {
                    if let Some(attempt) = &tracker.write_path {
                        attempt.mark(tracker::write_path::WriteEvent::ApplyEnqueued, now);
                    }
                    tracker.observe(now, &metrics.store_time, |t| {
                        t.metrics.write_instant = Some(now);
                        &mut t.metrics.store_time_nanos
                    });
                    tracker.reset(now);
                }
            }
        }
    }
}

pub enum StoreMsg {
    Tick,
    Start {
        store: metapb::Store,
    },
    StoreUnreachable {
        store_id: u64,
    },
    GenerateEngineChangeSet(kvenginepb::ChangeSet, Callback),
    ProposeEngineChangeSet {
        region_id: u64,
        cs: kvenginepb::ChangeSet,
        expected_region_epoch: Option<metapb::RegionEpoch>,
        callback: Callback,
    },
    RaftMessage(kvproto::raft_serverpb::RaftMessage),
    SnapshotReady(u64),
    GetRegionsInRange {
        start: Vec<u8>,
        end: Vec<u8>,
        callback: Box<dyn FnOnce(Vec<RegionIdVer>) + Send>,
    },
    GetRegionById {
        region_id: u64,
        callback: Box<dyn FnOnce(Option<metapb::Region>) + Send>,
    },
    ApplyResult {
        region_id: u64,
        peer_id: u64,
    },
    PeerStartupActivated(u64 /* region id */),
    PeerStartupConnected(u64 /* region id */),
    DependentsEmpty(u64 /* region id */),
    PrepareMerge {
        region_id: u64,
        req: RaftCmdRequest,
        callback: Callback,
    },
    CheckMerge(u64),
    /// Inspect the latency of rfstore.
    LatencyInspect {
        factor: InspectFactor,
        send_time: Instant,
        // Maximum allowed delay between dispatch and actual execution in
        // DiskCheckRunner. Stale inspect tasks are dropped instead of
        // reporting a late callback.
        ttl: Duration,
        inspector: LatencyInspector,
    },
    Stop,
    #[cfg(any(test, feature = "testexport"))]
    QueryColdPeerStates {
        region_ids: Arc<HashSet<u64>>,
        callback: Box<dyn FnOnce(ColdPeerStateSnapshot) + Send>,
    },
    #[cfg(any(test, feature = "testexport"))]
    PdStoreHeartbeatTick,
}

/// Observable non-Cold states exposed only to tests.
#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ColdPeerStateKind {
    Regular,
    TempRegular,
}

/// Identifies a tracked peer that is not currently Cold.
#[cfg(any(test, feature = "testexport"))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NonColdPeerState {
    /// Region containing the peer.
    pub region_id: u64,
    /// Peer ID local to the region.
    pub peer_id: u64,
    /// Current non-Cold scheduling state.
    pub state: ColdPeerStateKind,
}

/// Aggregate Cold state for the tracked peers on one store.
#[cfg(any(test, feature = "testexport"))]
#[derive(Debug, Default)]
pub struct ColdPeerStateSnapshot {
    /// Number of tracked peers found on the store.
    pub peer_count: usize,
    /// Number of tracked peers in Cold.
    pub cold_count: usize,
    /// Number of tracked peers in Regular.
    pub regular_count: usize,
    /// Number of tracked peers in TempRegular.
    pub temp_regular_count: usize,
    /// Details for Regular and TempRegular peers.
    pub non_cold_peers: Vec<NonColdPeerState>,
}

impl StoreMsg {
    pub(crate) fn work_kind(&self) -> &'static str {
        match self {
            Self::GenerateEngineChangeSet(cs, _) | Self::ProposeEngineChangeSet { cs, .. } => {
                super::peer_worker_metrics::change_set_kind(cs)
            }
            Self::ApplyResult { .. } => "apply_result",
            Self::RaftMessage(_) => "raft_message",
            Self::Tick => "tick",
            Self::GetRegionsInRange { .. } | Self::GetRegionById { .. } => "region_query",
            _ => "other",
        }
    }
}

impl fmt::Debug for StoreMsg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // dummy implementation for debug peer message.
        write!(f, "StoreMsg")
    }
}

#[derive(Debug)]
pub struct PersistReady {
    pub(crate) region_id: u64,
    pub(crate) peer_id: u64,
    pub(crate) keyspace_id: u32,
    pub(crate) ready_number: u64,
    pub(crate) _commit_idx: u64,
    pub(crate) raft_messages: Vec<RaftMessage>,
}

/// One independently schedulable unit of Raft persistence work.
pub(crate) struct PersistUnit {
    /// `None` marks an ordering barrier that must retain its position relative
    /// to all surrounding persistence work.
    pub(crate) keyspace_id: Option<u32>,
    pub(crate) pressure_ticket: kvengine::write_pressure::WorkTicket,
    pub(crate) io_ticket: Option<kvengine::write_pressure::RaftIoTicket>,
    pub(crate) control_receive_time: Option<StdInstant>,
    pub(crate) readies: Vec<PersistReady>,
    pub(crate) raft_wb: rfengine::WriteBatch,
    pub(crate) remove_dependents: Vec<(u64 /* parent_id */, u64 /* dependent_id */)>,
    pub(crate) raft_wb_entry_trackers: Vec<Vec<TimeTracker>>,
    pub(crate) send_time: Instant,
    /// Set immediately before sending the completed units to the IO channel.
    pub(crate) channel_send_time: Option<Instant>,
    /// Set when the IO worker removes this unit's envelope from the channel.
    pub(crate) receive_time: Option<Instant>,
    /// Set when the IO worker selects this unit for a physical WAL batch.
    pub(crate) selected_time: Option<Instant>,
}

pub(crate) enum IoWorkerTask {
    PersistUnits(Vec<PersistUnit>),
    UpdateConfig {
        max_batch_size: Option<usize>,
        min_write_duration: Option<Duration>,
    },
}

#[derive(Debug)]
pub struct RaftCommand {
    pub send_time: Instant,
    pub(crate) request: RaftCmdRequest,
    pub callback: Callback,
    request_size: usize,
}

impl RaftCommand {
    pub fn new(request: RaftCmdRequest, callback: Callback) -> Self {
        let send_time = Instant::now();
        let request_size = request.compute_size() as usize;
        for tracker in callback.write_trackers() {
            if let Some(attempt) = &tracker.write_path {
                attempt
                    .metrics
                    .observe_size(tracker::write_path::SizeUnit::RaftBytes, request_size);
                attempt.mark(
                    tracker::write_path::WriteEvent::Enqueued,
                    std::time::Instant::now(),
                );
            }
        }
        Self {
            request,
            callback,
            send_time,
            request_size,
        }
    }
}

#[derive(Debug)]
pub struct MsgApply {
    // Shared across split batches and retained through paused apply.
    pub(crate) pressure_ticket: Option<kvengine::write_pressure::WorkTicket>,
    pub(crate) term: u64,
    pub(crate) entries: Vec<eraftpb::Entry>,
    pub(crate) new_role: Option<raft::StateRole>,
    pub(crate) cbs: Vec<Proposal>,
    pub(crate) bucket_meta: Option<Arc<BucketMeta>>,
}

impl MsgApply {
    /// Split off [-, raft-index). The rest [raft-index, +) is left in `self`.
    pub fn split_off(&mut self, raft_idx: u64) -> Option<MsgApply> {
        let pos = self
            .entries
            .iter()
            .position(|e| e.get_index() >= raft_idx)
            .unwrap_or(self.entries.len());
        if pos == 0 {
            return None;
        }
        let mut split_entries = self.entries.split_off(pos);
        std::mem::swap(&mut split_entries, &mut self.entries);

        let cbs_pos = self
            .cbs
            .iter()
            .position(|cb| cb.index >= raft_idx)
            .unwrap_or(self.cbs.len());
        let mut split_cbs = self.cbs.split_off(cbs_pos);
        std::mem::swap(&mut split_cbs, &mut self.cbs);

        Some(MsgApply {
            pressure_ticket: self.pressure_ticket.clone(),
            term: self.term,
            entries: split_entries,
            new_role: self.new_role,
            cbs: split_cbs,
            bucket_meta: self.bucket_meta.clone(),
        })
    }

    /// Return `None` when there is no entry.
    #[inline]
    pub fn first_raft_index(&self) -> Option<u64> {
        self.entries.first().map(|e| e.get_index())
    }

    /// Return `None` when there is no entry.
    #[inline]
    pub fn last_raft_index(&self) -> Option<u64> {
        self.entries.last().map(|e| e.get_index())
    }

    pub fn new_for_replication(
        entries: Vec<eraftpb::Entry>,
        pressure_ticket: Option<kvengine::write_pressure::WorkTicket>,
    ) -> Self {
        Self {
            pressure_ticket,
            term: 1,
            entries,
            new_role: None,
            cbs: vec![],
            bucket_meta: None,
        }
    }

    pub fn estimated_size(&self) -> usize {
        let entries_size: usize = self.entries.iter().map(|e| e.data.len()).sum();
        entries_size
    }
}

#[derive(Debug)]
pub struct MsgApplyResult {
    pub(crate) peer_id: u64,
    pub(crate) results: VecDeque<ExecResult>,
    pub(crate) apply_state: RaftApplyState,
    pub(crate) metrics: ApplyMetrics,
    pub(crate) bucket_stat: Option<Box<BucketStat>>,
    pub(crate) encryption_paused_index: Option<u64>,
}

#[derive(Derivative)]
#[derivative(Debug)]
pub struct MsgRegistration {
    pub(crate) peer: metapb::Peer,
    pub(crate) term: u64,
    pub(crate) apply_generation: u64,
    pub(crate) apply_state: RaftApplyState,
    pub(crate) region: metapb::Region,
    #[derivative(Debug = "ignore")]
    pub(crate) encryption_state: EncryptionState,
}

impl MsgRegistration {
    pub(crate) fn new(peer: &Peer) -> Self {
        Self {
            peer: peer.peer.clone(),
            term: peer.term(),
            apply_generation: peer.apply_generation,
            apply_state: peer.get_store().apply_state(),
            region: peer.get_store().region().clone(),
            encryption_state: peer.encryption_state.clone(),
        }
    }
}

#[derive(Debug)]
pub struct ReadResponse {
    pub response: RaftCmdResponse,
    pub snapshot: Option<RegionSnapshot>,
    pub txn_extra_op: TxnExtraOp,
}

#[derive(Debug)]
pub struct WriteResponse {
    pub response: RaftCmdResponse,

    // Used for split_region only.
    pub key_errors: Option<Vec<kvproto::kvrpcpb::KeyError>>,
}

pub type ReadCallback = Box<dyn FnOnce(ReadResponse) + Send>;
pub type WriteCallback = Box<dyn FnOnce(WriteResponse) + Send>;
pub type ExtCallback = Box<dyn FnOnce() + Send>;

/// Variants of callbacks for `Msg`.
///  - `Read`: a callback for read only requests including `StatusRequest`,
///    `GetRequest` and `SnapRequest`
///  - `Write`: a callback for write only requests including `AdminRequest`
///    `PutRequest`, `DeleteRequest` and `DeleteRangeRequest`.
pub enum Callback {
    /// No callback.
    None,
    /// Read callback.
    Read {
        cb: ReadCallback,

        tracker: TrackerToken,
    },
    /// Write callback.
    Write {
        cb: WriteCallback,
        /// `proposed_cb` is called after a request is proposed to the raft
        /// group successfully. It's used to notify the caller to move
        /// on early because it's very likely the request
        /// will be applied to the raftstore.
        proposed_cb: Option<ExtCallback>,
        /// `committed_cb` is called after a request is committed and before
        /// it's being applied, and it's guaranteed that the request
        /// will be successfully applied soon.
        committed_cb: Option<ExtCallback>,

        trackers: SmallVec<[TimeTracker; 4]>,
    },
}

impl Callback {
    pub fn read(cb: ReadCallback) -> Self {
        let tracker = get_tls_tracker_token();
        Callback::Read { cb, tracker }
    }

    pub fn write(cb: WriteCallback) -> Self {
        Self::write_ext(cb, None, None)
    }

    pub fn write_ext(
        cb: WriteCallback,
        proposed_cb: Option<ExtCallback>,
        committed_cb: Option<ExtCallback>,
    ) -> Self {
        let tracker = TimeTracker::default();
        Callback::Write {
            cb,
            proposed_cb,
            committed_cb,
            trackers: smallvec![tracker],
        }
    }

    pub fn invoke_with_response(self, resp: RaftCmdResponse) {
        self.invoke_with_response_ext(resp, None);
    }

    pub fn invoke_with_response_ext(
        self,
        resp: RaftCmdResponse,
        key_errs: Option<Vec<kvproto::kvrpcpb::KeyError>>,
    ) {
        match self {
            Callback::None => (),
            Callback::Read { cb, .. } => {
                let resp = ReadResponse {
                    response: resp,
                    snapshot: None,
                    txn_extra_op: TxnExtraOp::Noop,
                };
                cb(resp);
            }
            Callback::Write { cb, .. } => {
                let resp = WriteResponse {
                    response: resp,
                    key_errors: key_errs,
                };
                cb(resp);
            }
        }
    }

    pub fn has_proposed_cb(&mut self) -> bool {
        if let Callback::Write { proposed_cb, .. } = self {
            proposed_cb.is_some()
        } else {
            false
        }
    }

    pub fn invoke_proposed(&mut self) {
        if let Callback::Write { proposed_cb, .. } = self {
            if let Some(cb) = proposed_cb.take() {
                cb()
            }
        }
    }

    pub fn invoke_committed(&mut self) {
        if let Callback::Write { committed_cb, .. } = self {
            if let Some(cb) = committed_cb.take() {
                cb()
            }
        }
    }

    pub fn invoke_read(self, args: ReadResponse) {
        match self {
            Callback::Read { cb, .. } => cb(args),
            other => panic!("expect Callback::Read(..), got {:?}", other),
        }
    }

    pub fn is_none(&self) -> bool {
        matches!(self, Callback::None)
    }

    pub fn read_tracker(&self) -> Option<TrackerToken> {
        let Callback::Read { tracker, .. } = self else {
            return None;
        };
        Some(*tracker)
    }

    #[inline]
    pub fn write_trackers(&self) -> &[TimeTracker] {
        match self {
            Callback::Write { trackers, .. } => trackers,
            _ => &[],
        }
    }

    #[inline]
    pub fn write_trackers_mut(&mut self) -> &mut [TimeTracker] {
        match self {
            Callback::Write { trackers, .. } => trackers.as_mut(),
            _ => &mut [],
        }
    }
}

impl fmt::Debug for Callback {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Callback::None => write!(fmt, "Callback::None"),
            Callback::Read { .. } => write!(fmt, "Callback::Read(..)"),
            Callback::Write { .. } => write!(fmt, "Callback::Write(..)"),
        }
    }
}

/// Some significant messages sent to raftstore. Raftstore will dispatch these
/// messages to Raft groups to update some important internal status.
#[derive(Debug)]
pub enum SignificantMsg {
    StoreUnreachable {
        store_id: u64,
    },
    /// Capture changes of a region.
    CaptureChange {
        cmd: ChangeObserver,
        region_epoch: metapb::RegionEpoch,
        callback: Callback,
        can_apply: bool,
    },
    LeaderCallback(Callback),
}

/// Message that will be sent to a peer.
///
/// These messages are not significant and can be dropped occasionally.
pub enum CasualMessage {
    /// Split the target region into several partitions.
    SplitRegion {
        region_epoch: metapb::RegionEpoch,
        // It's an encoded key.
        // TODO: support meta key.
        split_keys: Vec<Vec<u8>>,
        callback: Callback,
        source: Cow<'static, str>,
    },

    /// Half split the target region.
    HalfSplitRegion {
        region_epoch: metapb::RegionEpoch,
        policy: pdpb::CheckPolicy,
        source: &'static str,
    },
    DeletePrefix {
        region_version: u64,
        prefix: Vec<u8>,
        callback: Callback,
    },
    /// IngestFiles from load_data worker.
    IngestFiles {
        cs: kvenginepb::ChangeSet,
        callback: Callback,
    },
    /// Restore from backup data.
    RestoreShard {
        cs: kvenginepb::ChangeSet,
        /// Expected target membership captured when the RestoreShard payload
        /// was generated. `None` preserves compatibility for offline restore.
        expected_conf_ver: Option<u64>,
        callback: Callback,
    },
    TriggerTrimOverBound(TrimOverBoundParameter),
    MajorCompact {
        major_compact: bool,
        columnar: bool,
        callback: Callback,
    },
    UpdateSchemaFile(SchemaFile),
    CheckLeader {
        shard_ver: u64,
        callback: Callback,
    },
    ClearColumnar {
        restore_version: Option<u64>,
    },
    ClearFtsIndex,
    TriggerRefreshShardStates,
    ForceSwitchMemTable {
        current_size: u64,
        callback: Callback,
    },
}

impl fmt::Debug for CasualMessage {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CasualMessage::SplitRegion {
                ref split_keys,
                source,
                ..
            } => write!(
                fmt,
                "Split region with {} from {}",
                KeysInfoFormatter(split_keys.iter()),
                source,
            ),
            CasualMessage::HalfSplitRegion { source, .. } => {
                write!(fmt, "Half Split from {}", source)
            }
            CasualMessage::DeletePrefix { prefix, .. } => {
                write!(fmt, "delete prefix {:?}", prefix)
            }
            CasualMessage::IngestFiles { cs, .. } => {
                write!(fmt, "ingest files {:?}", cs)
            }
            CasualMessage::RestoreShard { cs, .. } => {
                write!(fmt, "restore shard from {:?}", cs)
            }
            CasualMessage::TriggerTrimOverBound(param) => {
                write!(fmt, "trigger trim over bound {:?}", param)
            }
            CasualMessage::MajorCompact {
                major_compact,
                columnar,
                ..
            } => {
                write!(
                    fmt,
                    "major compact {:?}, columnar: {}",
                    major_compact, columnar
                )
            }
            CasualMessage::UpdateSchemaFile(schema_file) => {
                write!(
                    fmt,
                    "update schema file id:{}, ver:{}",
                    schema_file.get_file_id(),
                    schema_file.get_version()
                )
            }
            CasualMessage::CheckLeader { shard_ver, .. } => {
                write!(fmt, "check leader with version {}", shard_ver)
            }
            CasualMessage::ClearColumnar { restore_version } => {
                write!(
                    fmt,
                    "clear columnar, restore_version: {:?}",
                    restore_version
                )
            }
            CasualMessage::ClearFtsIndex => {
                write!(fmt, "clear fts index")
            }
            CasualMessage::TriggerRefreshShardStates => {
                write!(fmt, "trigger refresh shard states")
            }
            CasualMessage::ForceSwitchMemTable { .. } => {
                write!(fmt, "manual flush")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use kvproto::raft_cmdpb::{CmdType, Request};

    use super::*;

    #[test]
    fn test_apply_pressure_retains_original_batch_across_split_and_pause() {
        let pressure = kvengine::write_pressure::WorkTracker::default();
        let mut message = MsgApply {
            pressure_ticket: Some(pressure.start()),
            term: 1,
            entries: (1..=3)
                .map(|index| {
                    let mut entry = eraftpb::Entry::default();
                    entry.set_index(index);
                    entry
                })
                .collect(),
            new_role: None,
            cbs: vec![],
            bucket_meta: None,
        };
        let prefix = message.split_off(2).unwrap();
        drop(prefix);
        let now = std::time::Instant::now();
        let sample = pressure.sample(now + std::time::Duration::from_secs(1));
        assert_eq!(sample.pending, 1);
        assert!(sample.peak >= std::time::Duration::from_secs(1));
        // Pausing the suffix must not create a new timestamp or lose the ticket.
        let paused = message.pressure_ticket.take();
        drop(message);
        assert_eq!(pressure.sample(now).pending, 1);
        drop(paused);
        assert_eq!(pressure.sample(now).pending, 0);
    }

    #[test]
    fn test_raft_command_size_includes_normal_write_value() {
        let value = vec![b'x'; 1024 * 1024];
        let mut request = Request::default();
        request.set_cmd_type(CmdType::Put);
        request.mut_put().set_key(b"key".to_vec());
        request.mut_put().set_value(value.clone());
        let mut command = RaftCmdRequest::default();
        command.set_requests(vec![request].into());
        let expected_size = command.compute_size() as usize;

        let message = PeerMsg::RaftCommand(RaftCommand::new(command, Callback::None));
        assert_eq!(message.size(), expected_size);
        assert!(message.size() >= value.len());
    }
}
