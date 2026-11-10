// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::{RefCell, RefMut},
    cmp::min,
    collections::{HashMap, VecDeque, vec_deque},
    fmt::{self, Debug, Formatter},
    mem,
    ops::RangeBounds,
    sync::Arc,
    time::Duration,
    vec::Drain,
};

use api_version::{ApiV2, api_v2::is_whole_keyspace_range};
use bytes::{Buf, Bytes};
use cloud_encryption::{
    EncryptionKeyError, EncryptionState, ToEncryptionState, encryption_state_from_meta_bytes,
};
use engine_traits::{CF_LOCK, CF_WRITE};
use fail::fail_point;
use kvengine::{
    ChangeSet, ENCRYPTION_KEY, ENCRYPTION_META_KEY, EXTRA_CF, Engine, FilePrepareType, IoType,
    LOCK_CF, PendingFileType, PrepareOpts, STORAGE_CLASS_KEY, SnapAccess, TRIM_OVER_BOUND,
    TRIM_OVER_BOUND_ENABLE, TXN_FILE_REF, UserMeta, WRITE_CF, WriteBatch,
    encode_extra_txn_status_key, encryption_state_from_shard_properties, mvcc,
    table::{
        BoundedDataSet, EntryChecker, InnerKey, PessimisticAction, TxnFile,
        memtable::WriteBatchEntry,
    },
    util::PropertiesHelper,
};
use kvenginepb::{TxnFileRef, TxnFileRefs};
use kvproto::{
    kvrpcpb::ExtraOp as TxnExtraOp,
    metapb,
    metapb::{PeerRole, Region},
    raft_cmdpb::{
        AdminCmdType, AdminRequest, AdminResponse, BatchSplitRequest, BatchSplitResponse,
        ChangePeerRequest, CmdType, DeleteRequest, PutRequest, RaftCmdRequest, RaftCmdResponse,
        RaftRequestHeader, RaftResponseHeader, Request,
    },
};
use log_wrappers::Value;
use pd_client::{BucketStat, new_bucket_write_stats};
use prometheus::local::LocalHistogram;
use protobuf::{Message, RepeatedField};
use raft::{
    StateRole,
    eraftpb::{ConfChange, ConfChangeType, ConfChangeV2, EntryType},
};
use raft_proto::eraftpb;
use raftstore::{
    coprocessor::{
        CdcExtra, Cmd, CmdBatch, CmdObserveInfo, CoprocessorHost, ObserveHandle, TxnFileCdcRecord,
    },
    store::{
        fsm::{ChangeObserver, ObserverType, apply::confchange_cmd_metric, metrics::*},
        metrics::*,
        util,
        util::{ChangePeerI, ConfChangeKind},
    },
};
use rand::Rng;
use tidb_query_datatype::codec::table::is_index_key;
use tikv_alloc::TraceEvent;
use tikv_util::{
    Either, box_err, debug, error, info,
    memory::HeapSize,
    spawn_anonymous_thread_with,
    store::{find_peer, find_peer_mut, remove_peer},
    sys::thread::StdThreadBuildWrapper,
    time::{Instant, InstantExt, Timespec, duration_to_sec},
    txn_debug, warn,
    worker::Scheduler,
};
use tracker::GLOBAL_TRACKERS;
use txn_types::{Key, LockType, Write, WriteRef, WriteType};

use self::memory::MEMTRACE_APPLYS;
use super::*;
use crate::{
    RaftRouter, RaftStoreRouter,
    errors::*,
    store::{
        apply::memtrace::ApplyMemoryTrace,
        cmd_resp::{bind_term, err_resp},
        metrics::{
            APPLY_CDC_DEFERRED_CALLBACK_DURATION_HISTOGRAM, APPLY_HANDLE_BATCH_COUNT_HISTOGRAM,
            APPLY_POLL_DURATION_HISTOGRAM, LOCK_CACHE_CAPCITY, LOCK_CACHE_LEN,
            RAFT_TXN_FILE_COLLECT_PESSIMISTIC_LOCK_DUR, STORE_PROPOSE_SWITCH_MEM_TABLE_COUNTER,
            WITNESS_LOG_ONLY_APPLIED_ENTRIES,
        },
        worker::SchemaTask,
    },
};

const TXN_FILE_AVERAGE_ENTRY_SIZE: usize = 1024; // 1KB

struct DeferredCallback {
    callback: Callback,
    response: RaftCmdResponse,
    deferred_at: std::time::Instant,
}

pub(crate) struct PendingCmd {
    pub(crate) index: u64,
    pub(crate) term: u64,
    pub(crate) cb: Callback,
}

impl PendingCmd {
    pub(crate) fn new(index: u64, term: u64, cb: Callback) -> Self {
        Self { index, term, cb }
    }
}

#[derive(Default)]
pub(crate) struct PendingCmdQueue {
    pub(crate) normals: VecDeque<PendingCmd>,
    pub(crate) conf_change: Option<PendingCmd>,
}

impl PendingCmdQueue {
    pub(crate) fn pop_normal(&mut self, index: u64, term: u64) -> Option<PendingCmd> {
        self.normals.pop_front().and_then(|cmd| {
            if (cmd.term, cmd.index) > (term, index) {
                self.normals.push_front(cmd);
                return None;
            }
            Some(cmd)
        })
    }

    pub(crate) fn append_normal(&mut self, cmd: PendingCmd) {
        self.normals.push_back(cmd)
    }

    pub(crate) fn take_conf_change(&mut self) -> Option<PendingCmd> {
        // conf change will not be affected when changing between follower and leader,
        // so there is no need to check term.
        self.conf_change.take()
    }

    // TODO: seems we don't need to separate conf change from normal entries.
    pub(crate) fn set_conf_change(&mut self, cmd: PendingCmd) {
        self.conf_change = Some(cmd)
    }
}

#[derive(Default, Debug)]
pub struct ChangePeer {
    pub index: u64,
    // The proposed ConfChangeV2 or (legacy) ConfChange
    // ConfChange (if it is) will convert to ConfChangeV2
    pub conf_change: ConfChangeV2,
    // The change peer requests come along with ConfChangeV2
    // or (legacy) ConfChange, for ConfChange, it only contains
    // one element
    pub changes: Vec<ChangePeerRequest>,
    pub region: Region,
}

pub struct Range {
    pub cf: String,
    pub start_key: Vec<u8>,
    pub end_key: Vec<u8>,
}

impl Debug for Range {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{{ cf: {:?}, start_key: {:?}, end_key: {:?} }}",
            self.cf,
            log_wrappers::Value::key(&self.start_key),
            log_wrappers::Value::key(&self.end_key)
        )
    }
}

#[allow(unused)]
impl Range {
    fn new(cf: String, start_key: Vec<u8>, end_key: Vec<u8>) -> Range {
        Range {
            cf,
            start_key,
            end_key,
        }
    }
}

#[derive(Debug, Clone)]
pub struct NewSplitPeer {
    pub peer_id: u64,
    // `None` => success,
    // `Some(s)` => fail due to `s`.
    pub result: Option<String>,
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum ExecResult {
    ChangePeer(ChangePeer),
    SplitRegion {
        regions: Vec<Region>,
    },
    DeleteRange {
        ranges: Vec<Range>,
    },
    UnsafeDestroy,
    PrepareMerge {
        region: Region,
    },
    CommitMerge {
        index: u64,
        region: Region,
        source: Region,
    },
    RollbackMerge {
        region: Region,
        commit: u64,
    },
    RestoreShard {
        cs: kvenginepb::ChangeSet,
    },
    TransferLeader {
        term: u64,
    },
    SyncEncryptionMeta {
        region_id: u64,
    },
}

#[allow(clippy::large_enum_variant)]
pub enum ApplyResult {
    None,
    /// Additional result that needs to be sent back to raftstore.
    Res(ExecResult),
}

#[derive(Debug)]
pub(crate) struct Proposal {
    pub(crate) is_conf_change: bool,
    pub(crate) index: u64,
    pub(crate) term: u64,
    pub(crate) cb: Callback,

    pub(crate) trace_ctx: TraceContext,

    /// `propose_time` is set to the last time when a peer starts to renew
    /// lease.
    pub propose_time: Option<Timespec>,
    pub must_pass_epoch_check: bool,
}

#[derive(Default)]
pub struct ApplyMsgs {
    pub(crate) msgs: Vec<ApplyMsg>,
}

impl ApplyMsgs {
    pub fn get_last_change_set(&self) -> Option<kvenginepb::ChangeSet> {
        let last = self.msgs.last()?;
        match last {
            ApplyMsg::PendingSplit(pending_split) => Some(pending_split.cs.clone()),
            ApplyMsg::PrepareCommitMerge { source, .. } => Some(source.clone()),
            ApplyMsg::PrepareChangeSet { cs, .. } => Some(cs.clone()),
            _ => None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.msgs.is_empty()
    }

    pub fn len(&self) -> usize {
        self.msgs.len()
    }

    pub fn clear(&mut self) {
        self.msgs.clear();
    }
}

/// The Applier of a Region which is responsible for handling committed
/// raft log entries of a Region.
///
/// `Apply` is a term of Raft, which means executing the actual commands.
/// In Raft, once some log entries are committed, for every peer of the Raft
/// group will apply the logs one by one. For write commands, it does write or
/// delete to local engine; for admin commands, it does some meta change of the
/// Raft group.
///
/// The raft worker receives all the apply tasks of different Regions
/// located at this store, and it will get the corresponding applier to
/// handle the apply task to make the code logic more clear.
pub struct Applier {
    pub(crate) peer: metapb::Peer,
    pub(crate) term: u64,
    /// Runtime-only token identifying the current in-memory applier lifetime.
    pub(crate) apply_generation: u64,
    pub(crate) region: metapb::Region,

    /// If the applier should be stopped from polling.
    /// A applier can be stopped in conf change, merge or requested by destroy
    /// message.
    pub(crate) stopped: bool,
    /// Set to true when removing itself because of
    /// `ConfChangeType::RemoveNode`, and then any following committed logs
    /// in same Ready should be applied failed.
    pub(crate) pending_remove: bool,

    /// The commands waiting to be committed and applied
    pub(crate) pending_cmds: PendingCmdQueue,

    pub(crate) apply_state: RaftApplyState,

    pub(crate) lock_cache: HashMap<Vec<u8>, Vec<u8>>,
    last_lock_cache_len: i64,
    last_lock_cache_cap: i64,

    pub(crate) snap: Option<SnapAccess>,

    pub(crate) metrics: ApplyMetrics,

    pub(crate) pending_split: HashMap<u64, PendingSplit>,

    /// Successful topology preprocessing waiting for its ordered control entry.
    /// Keep this rare state indirect so ordinary Full peers pay one pointer.
    #[allow(clippy::box_collection)] // Avoid a map-sized field on every idle Full applier.
    pending_log_only_topology: Option<Box<HashMap<u64, ExecResult>>>,

    pub(crate) commit_merge_source_tables: HashMap<u64, ChangeSet>,

    pub(crate) paused_apply_queue: PausedApplyQueue,

    // The ChangeSetType is used to decide whether to pause the apply task for split/merge.
    pub(crate) scheduled_change_sets: VecDeque<ScheduledChangeSet>,

    pub(crate) prepared_change_sets: HashMap<u64, kvengine::ChangeSet>,
    prepared_txn_files: PreparedTxnFileQueue,

    pub(crate) role: raft::StateRole,

    mem_table_state: Option<MemTableState>,

    last_property_term: u64,

    buckets: Option<BucketStat>,

    encryption_state: EncryptionState,
    decryption_buf: Vec<u8>,
    encryption_pause: Option<EncryptionApplyPause>,

    /// Shard is waiting to be active/inactive until the raft logs of previous
    /// term are all been preprocessed, so that all change sets proposed by
    /// the previous leader are scheduled.
    ///
    /// Note that the `role` of applier is NOT pending.
    shard_pending_active: Option<(
        u64,  // current term
        bool, // is_active
    )>,

    trace: ApplyMemoryTrace,
    /// Info about cmd observer.
    observe_info: CmdObserveInfo,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum ChangeSetType {
    Normal,
    Snapshot,
    TrimOverBound,
    InitialFlush,
    DestroyRange,
    Compaction { shard_ver: u64 },
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct EncryptionApplyPause {
    raft_index: u64,
    encryption_header: u32,
}

fn encrypted_entry_header(data: &[u8], context: &[u8]) -> u32 {
    let proposal_ctx = ProposalContext::from_bytes(context);
    if !proposal_ctx.contains(ProposalContext::ENCRYPTED) {
        return 0;
    }
    let mut data = data;
    if data.remaining() >= std::mem::size_of::<u32>() {
        data.get_u32()
    } else {
        0
    }
}

#[derive(Debug)]
pub(crate) enum ApplyLogError {
    Error(Error),
    EncryptionPause(EncryptionApplyPause),
}

impl From<Error> for ApplyLogError {
    fn from(err: Error) -> Self {
        Self::Error(err)
    }
}

fn take_new_role_for_paused_suffix(
    apply: &mut MsgApply,
    applied_count: usize,
) -> Option<StateRole> {
    // `process_apply_msg` applies `new_role` after this function returns. If
    // encryption pauses before any entry is applied, keep the role change with
    // the queued suffix so it is applied only after retry. If a prefix was
    // applied, keep the existing behavior and let the role change apply with
    // that prefix.
    if applied_count == 0 {
        apply.new_role.take()
    } else {
        None
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ScheduledChangeSet {
    sequence: u64,
    change_set_type: ChangeSetType,
}

impl ChangeSetType {
    fn from_change_set(cs: &kvenginepb::ChangeSet) -> Self {
        if cs.has_snapshot() {
            ChangeSetType::Snapshot
        } else if cs.has_trim_over_bound() {
            ChangeSetType::TrimOverBound
        } else if cs.has_initial_flush() {
            ChangeSetType::InitialFlush
        } else if cs.has_destroy_range() {
            ChangeSetType::DestroyRange
        } else if cs.has_compaction()
            || cs.has_major_compaction()
            || cs.has_columnar_compaction()
            || cs.has_update_vector_index()
            || cs.has_fts_update()
        {
            // `update_vector_index` and `fts_update` are also generated by background
            // compaction tasks (remote compactor) and can race with leader change.
            //
            // Treat them as compaction so leader activation can pause new compactions
            // until all scheduled updates are applied, avoiding duplicated indexing.
            ChangeSetType::Compaction {
                shard_ver: cs.shard_ver,
            }
        } else {
            ChangeSetType::Normal
        }
    }

    fn should_pause_for_split(&self) -> bool {
        matches!(
            self,
            ChangeSetType::InitialFlush | ChangeSetType::DestroyRange
        )
    }
}

/// Frees the table of an emptied map holding change sets. Such maps are used
/// only around split, merge and change set apply, so on a store with many
/// small regions an idle table of large entries per peer adds up.
fn release_if_empty<K: Eq + std::hash::Hash, V>(map: &mut HashMap<K, V>) {
    if map.is_empty() {
        map.shrink_to_fit();
    }
}

fn is_storage_class_change_set(cs: &kvenginepb::ChangeSet) -> bool {
    cs.get_property_key() == STORAGE_CLASS_KEY
}

#[inline]
fn should_skip_duplicated_keyspace_prefix_for_rollback(tag: PeerTag, key: &[u8]) -> bool {
    if !ApiV2::has_duplicated_keyspace_prefix(key) {
        return false;
    }
    warn!(
        "{} rollback: skip duplicated keyspace prefix",
        tag;
        "key" => %Value::key(key),
    );
    true
}

impl Applier {
    pub(crate) fn new_from_peer(peer: &PeerFsm) -> Self {
        let reg = MsgRegistration::new(&peer.peer);
        Self::new_from_reg(reg)
    }

    pub fn new_from_reg(reg: MsgRegistration) -> Self {
        let mut applier = Self::default(reg.peer, reg.region, reg.apply_state);
        applier.encryption_state = reg.encryption_state;
        applier.term = reg.term;
        applier.apply_generation = reg.apply_generation;
        applier
    }

    pub fn new_for_test() -> Self {
        let mut region = metapb::Region::default();
        region.id = 1;
        Self {
            peer: metapb::Peer::default(),
            term: 1,
            apply_generation: 0,
            region,
            apply_state: RaftApplyState {
                applied_index: 5,
                applied_index_term: 1,
            },
            encryption_state: EncryptionState::Disabled,
            decryption_buf: vec![],
            encryption_pause: None,
            shard_pending_active: None,
            trace: ApplyMemoryTrace::default(),
            stopped: false,
            pending_remove: false,
            pending_cmds: PendingCmdQueue::default(),
            lock_cache: HashMap::default(),
            last_lock_cache_len: 0,
            last_lock_cache_cap: 0,
            snap: None,
            metrics: ApplyMetrics::default(),
            pending_split: HashMap::default(),
            pending_log_only_topology: None,
            commit_merge_source_tables: HashMap::default(),
            paused_apply_queue: PausedApplyQueue::default(),
            scheduled_change_sets: VecDeque::new(),
            prepared_change_sets: HashMap::new(),
            prepared_txn_files: PreparedTxnFileQueue::default(),
            role: raft::StateRole::Follower,
            mem_table_state: None,
            last_property_term: 0,
            buckets: None,
            observe_info: CmdObserveInfo::default(),
        }
    }

    pub fn is_paused(&self) -> bool {
        self.paused_apply_queue.paused_sequence().is_some()
    }

    pub fn encryption_paused_index(&self) -> Option<u64> {
        self.encryption_pause.map(|pause| pause.raft_index)
    }

    pub fn get_apply_state(&self) -> RaftApplyState {
        self.apply_state
    }

    fn tag(&self) -> PeerTag {
        let id_ver = RegionIdVer::new(self.region.id, self.region.get_region_epoch().version);
        PeerTag::new(self.peer.store_id, id_ver)
    }

    #[inline]
    fn is_witness(&self) -> bool {
        self.peer.get_is_witness()
    }

    fn pause_for_encryption(
        &self,
        raft_index: u64,
        encryption_header: u32,
    ) -> EncryptionApplyPause {
        EncryptionApplyPause {
            raft_index,
            encryption_header,
        }
    }

    fn pause_for_parse_error(
        &self,
        entry: &eraftpb::Entry,
        _err: EncryptionKeyError,
    ) -> EncryptionApplyPause {
        let encryption_header = encrypted_entry_header(entry.get_data(), entry.get_context());
        self.pause_for_encryption(entry.get_index(), encryption_header)
    }

    fn checked_snap_for_apply(
        &self,
        kv: &kvengine::Engine,
        log_index: u64,
    ) -> std::result::Result<SnapAccess, EncryptionApplyPause> {
        match kv.try_get_snap_access(self.region_id(), self.region_version()) {
            Ok(Some(snap)) => Ok(snap),
            Ok(None) => panic!(
                "{} snapshot missing while applying log {}, region version {}",
                self.tag(),
                log_index,
                self.region_version()
            ),
            Err(kvengine::Error::EncryptionKeyUnavailable(_)) => Err(self.pause_for_encryption(
                log_index,
                self.encryption_state.encryption_header().unwrap_or(0),
            )),
            Err(err) => panic!(
                "{} failed to get checked snapshot while applying log {}, err {:?}",
                self.tag(),
                log_index,
                err
            ),
        }
    }

    pub(crate) fn new_for_recover(
        store_id: u64,
        region: metapb::Region,
        snap: SnapAccess,
        apply_state: RaftApplyState,
    ) -> Self {
        let peer = find_peer(&region, store_id)
            .unwrap_or_else(|| {
                // When recover a shard in restore, it's possible that the peer is just removed
                // from the region, to avoid panic, we change the peer to the first
                // one. This change is safe because in recover applier, peer is only
                // used for logging.
                let tag = PeerTag::new(store_id, RegionIdVer::from_region(&region));
                warn!(
                    "{} peer is not in region {:?}, change to the first one",
                    tag, region
                );
                region.get_peers().first().unwrap()
            })
            .clone();
        let encryption_key = snap.get_encryption_key();
        let mut applier = Self::default(peer, region, apply_state);
        applier.encryption_state = encryption_key.to_encryption_state();
        applier.snap = Some(snap);
        applier.term = RAFT_INIT_LOG_TERM;
        applier
    }

    pub fn new_for_replication(
        region: metapb::Region,
        encryption_state: EncryptionState,
        apply_state: RaftApplyState,
    ) -> Self {
        let peer = region.peers.first().cloned().unwrap();
        let mut applier = Self::default(peer, region, apply_state);
        applier.encryption_state = encryption_state;
        applier.term = apply_state.applied_index_term;
        applier.apply_generation = 0;
        applier
    }

    fn default(peer: metapb::Peer, region: metapb::Region, apply_state: RaftApplyState) -> Self {
        Self {
            peer,
            term: 0,
            apply_generation: 0,
            region,
            apply_state,
            snap: None,
            encryption_state: EncryptionState::Disabled,
            decryption_buf: vec![],
            encryption_pause: None,
            shard_pending_active: None,
            trace: ApplyMemoryTrace::default(),
            stopped: false,
            pending_remove: false,
            pending_cmds: PendingCmdQueue::default(),
            lock_cache: HashMap::default(),
            last_lock_cache_len: 0,
            last_lock_cache_cap: 0,
            metrics: ApplyMetrics::default(),
            pending_split: HashMap::default(),
            pending_log_only_topology: None,
            commit_merge_source_tables: HashMap::default(),
            paused_apply_queue: PausedApplyQueue::default(),
            scheduled_change_sets: VecDeque::new(),
            prepared_change_sets: HashMap::new(),
            prepared_txn_files: PreparedTxnFileQueue::default(),
            role: raft::StateRole::Follower,
            mem_table_state: None,
            last_property_term: 0,
            buckets: None,
            observe_info: CmdObserveInfo::default(),
        }
    }

    fn clear_caches(&mut self) {
        self.snap.take();
        self.lock_cache = HashMap::new();
        self.mem_table_state.take();
    }

    fn discard_prepared_txn_files_le(&mut self, watermark: u64) {
        self.prepared_txn_files.discard_le(watermark);
    }

    fn take_prepared_txn_file(&mut self, log_index: u64) -> Option<TxnFile> {
        self.discard_prepared_txn_files_le(log_index.saturating_sub(1));
        self.prepared_txn_files.take(log_index)
    }

    fn update_lock_cache_metrics(&mut self) {
        let current_len = self.lock_cache.len() as i64;
        let len_diff = current_len - self.last_lock_cache_len;
        self.last_lock_cache_len = current_len;
        if len_diff != 0 {
            LOCK_CACHE_LEN.add(len_diff);
        }
        let current_cap = self.lock_cache.capacity() as i64;
        let cap_diff = current_cap - self.last_lock_cache_cap;
        self.last_lock_cache_cap = current_cap;
        if cap_diff != 0 {
            LOCK_CACHE_CAPCITY.add(cap_diff);
        }
    }

    pub(crate) fn get_peer(&self) -> &metapb::Peer {
        &self.peer
    }

    pub(crate) fn id(&self) -> u64 {
        self.get_peer().get_id()
    }

    pub fn region_id(&self) -> u64 {
        self.region.get_id()
    }

    pub fn region_version(&self) -> u64 {
        self.region.get_region_epoch().version
    }

    fn commit_lock(
        &mut self,
        kv: &kvengine::Engine,
        wb: &mut kvengine::WriteBatch,
        key: &[u8],
        commit_ts: u64,
        log_index: u64,
    ) -> std::result::Result<(), EncryptionApplyPause> {
        let lock_val = self.get_lock_for_commit(kv, key, commit_ts, log_index)?;
        if lock_val.is_empty() {
            return Ok(());
        }
        // Shared-lock lifecycle batches must replay through SharedLockModifies.
        // If shared-lock bytes reach this legacy compact commit path, panic so
        // apply keeps the existing fatal invariant handling.
        let lock = match txn_types::parse_lock(&lock_val).unwrap_or_else(|err| {
            panic!(
                "unexpected legacy commit replay error: expected an ordinary lock value in lock CF for key {:?}, commit_ts {}, log_index {}; seen malformed lock value, value_len {}, parse_err {:?}",
                Value::key(key),
                commit_ts,
                log_index,
                lock_val.len(),
                err
            );
        }) {
            Either::Left(lock) => lock,
            Either::Right(_) => {
                panic!(
                    "unexpected legacy commit replay error: expected an ordinary lock value in lock CF for key {:?}, commit_ts {}, log_index {}; seen shared-lock bytes, which must replay through SharedLockModifies",
                    Value::key(key),
                    commit_ts,
                    log_index
                );
            }
        };
        let start_ts = lock.ts.into_inner();
        let user_meta = &UserMeta::new(start_ts, commit_ts).to_array()[..];
        match lock.lock_type {
            LockType::Lock | LockType::Pessimistic => {
                let op_lock_key = mvcc::encode_extra_txn_status_key(key, start_ts);
                wb.put(
                    mvcc::EXTRA_CF,
                    op_lock_key.chunk(),
                    &[0],
                    0,
                    user_meta,
                    commit_ts,
                )
            }
            LockType::Put => {
                let val = lock.short_value.unwrap();
                wb.put(mvcc::WRITE_CF, key, &val, 0, user_meta, commit_ts);
            }
            LockType::Delete => {
                wb.put(mvcc::WRITE_CF, key, &[], 0, user_meta, commit_ts);
            }
            LockType::Shared => {
                panic!(
                    "unexpected legacy commit replay error: expected ordinary lock type Lock/Pessimistic/Put/Delete for key {:?}, commit_ts {}, log_index {}; seen top-level LockType::Shared",
                    Value::key(key),
                    commit_ts,
                    log_index
                );
            }
        }
        wb.delete(mvcc::LOCK_CF, key, 0);
        Ok(())
    }

    fn get_lock_for_commit(
        &mut self,
        kv: &kvengine::Engine,
        key: &[u8],
        commit_ts: u64,
        log_index: u64,
    ) -> std::result::Result<Vec<u8>, EncryptionApplyPause> {
        if let Some((_, v)) = self.lock_cache.remove_entry(key) {
            return Ok(v);
        }
        if self.snap.is_none() {
            self.snap = Some(self.checked_snap_for_apply(kv, log_index)?);
        }
        let mut snap = self.snap.clone().unwrap();
        let item = snap.get(mvcc::LOCK_CF, key, u64::MAX);
        if item.value_len() > 0 {
            return Ok(item.get_value().to_vec());
        }
        // Maybe snap is stale, try to get snap access again.
        snap = self.checked_snap_for_apply(kv, log_index)?;
        self.snap = Some(snap.clone());
        // If the lock is txn file, the commit will be executed in exec_txn_file_ref.
        // So we don't need to read the txn files here.
        let item = snap.get_non_txn_file_lock(key);
        if item.value_len() > 0 {
            return Ok(item.get_value().to_vec());
        }
        // TODO: investigate why there is duplicated commit.
        if snap.has_unloaded_tables() {
            // Currently only WRITE_CF data would be unloaded.
            // TODO: save which data is unloaded for more general.
            kv.load_unloaded_tables(
                snap.get_id(),
                snap.get_version(),
                false,
                IoType::ForegroundWrite,
            )
            .unwrap_or_else(|err| {
                panic!(
                    "{} failed to load unloaded tables, snap_write_sequence: {}, snap_files: {:?}, log_index:{}, err:{:?}",
                    snap.get_tag(),
                    snap.get_write_sequence(),
                    snap.get_all_sst_files(),
                    log_index,
                    err,
                );
            });
            snap = self.checked_snap_for_apply(kv, log_index)?;
            self.snap = Some(snap.clone());
        }
        let item = snap.get(mvcc::WRITE_CF, key, u64::MAX);
        let old_commit_ts = if item.user_meta_len() == 0 {
            0
        } else {
            UserMeta::from_slice(item.user_meta()).commit_ts
        };
        if old_commit_ts != commit_ts {
            panic!(
                "{} failed to get lock for key {:?}, snap_write_sequence: {}, snap_files: {:?}, log_index:{}",
                snap.get_tag(),
                key,
                snap.get_write_sequence(),
                snap.get_all_sst_files(),
                log_index,
            );
        }
        warn!("duplicated commit for key {:?}, {}", key, snap.get_tag());
        Ok(vec![])
    }

    pub(crate) fn rollback(
        &mut self,
        wb: &mut kvengine::WriteBatch,
        key: &[u8],
        start_ts: u64,
        delete_lock: bool,
    ) {
        if should_skip_duplicated_keyspace_prefix_for_rollback(self.tag(), key) {
            return;
        }
        if start_ts == 0 {
            // start_ts == 0 means delete_lock only. cloud_server also reuses
            // this existing encoding when a `kv_commit` request needs to clean
            // up a stale pessimistic lock without creating a write record.
            assert!(delete_lock);
        } else {
            let rollback_key = mvcc::encode_extra_txn_status_key(key, start_ts);
            let user_meta = &mvcc::UserMeta::new(start_ts, 0).to_array()[..];
            wb.put(
                mvcc::EXTRA_CF,
                rollback_key.chunk(),
                &[0],
                0,
                user_meta,
                start_ts,
            );
        }
        if delete_lock {
            wb.delete(mvcc::LOCK_CF, key, 0);
            self.lock_cache.remove(key);
        }
    }

    fn apply_shared_lock_write_put(
        &mut self,
        kv: &kvengine::Engine,
        wb: &mut kvengine::WriteBatch,
        key: &[u8],
        commit_ts: u64,
        value: &[u8],
        log_index: u64,
    ) -> std::result::Result<(), EncryptionApplyPause> {
        let write = WriteRef::parse(value).unwrap_or_else(|err| {
            panic!(
                "{} unexpected shared-lock write-put replay error: expected a valid WriteRef payload for key {:?}, commit_ts {}; seen malformed value, value_len {}, parse_err {:?}",
                self.tag(),
                Value::key(key),
                commit_ts,
                value.len(),
                err
            );
        });
        let start_ts = write.start_ts.into_inner();
        match write.write_type {
            WriteType::Lock => {
                let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
                let op_lock_key = mvcc::encode_extra_txn_status_key(key, start_ts);
                wb.put(
                    mvcc::EXTRA_CF,
                    op_lock_key.chunk(),
                    &[0],
                    0,
                    &user_meta,
                    commit_ts,
                );
            }
            WriteType::Rollback => {
                if commit_ts != start_ts {
                    panic!(
                        "{} unexpected shared-lock write-put replay error: expected rollback WriteRef commit_ts to equal start_ts for key {:?}; seen commit_ts {}, start_ts {}",
                        self.tag(),
                        Value::key(key),
                        commit_ts,
                        start_ts
                    );
                }
                self.rollback(wb, key, start_ts, false);
            }
            WriteType::Delete => {
                let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
                wb.put(mvcc::WRITE_CF, key, &[], 0, &user_meta, commit_ts);
            }
            WriteType::Put => {
                let Some(short_value) = write.short_value else {
                    // Shared-lock replay can carry a normal commit entry from a mixed
                    // transaction batch. Reuse the compact commit path so ordinary Put
                    // commits keep their existing lock-based apply behavior.
                    self.commit_lock(kv, wb, key, commit_ts, log_index)?;
                    return Ok(());
                };
                let user_meta = UserMeta::new(start_ts, commit_ts).to_array();
                wb.put(mvcc::WRITE_CF, key, short_value, 0, &user_meta, commit_ts);
            }
        }
        Ok(())
    }

    fn apply_shared_lock_modify(
        &mut self,
        kv: &kvengine::Engine,
        wb: &mut kvengine::WriteBatch,
        modify: SharedLockModifyRef<'_>,
        log_index: u64,
    ) -> std::result::Result<(), EncryptionApplyPause> {
        match modify {
            SharedLockModifyRef::WritePut {
                key,
                commit_ts,
                value,
            } => self.apply_shared_lock_write_put(kv, wb, key, commit_ts, value, log_index)?,
            SharedLockModifyRef::LockPut { key, value } => {
                wb.put(mvcc::LOCK_CF, key, value, 0, &[], 0);
                self.lock_cache.insert(key.to_vec(), value.to_vec());
            }
            SharedLockModifyRef::LockDelete { key } => {
                wb.delete(mvcc::LOCK_CF, key, 0);
                self.lock_cache.remove(key);
            }
        }
        Ok(())
    }

    fn delete_pessimistic_locks_from_txn_file(
        &self,
        snap: &SnapAccess,
        wb: &mut kvengine::WriteBatch,
        txn_file: &TxnFile,
    ) {
        let start = Instant::now_coarse();
        let mut checker = CollectPessimisticLockChecker::default();
        txn_file.iter_check_entries(snap.data_bound(), &mut checker);
        let count = checker.locks.len();
        let dur = start.saturating_elapsed();
        RAFT_TXN_FILE_COLLECT_PESSIMISTIC_LOCK_DUR.observe(dur.as_secs_f64());
        info!("apply txn_file final phase, collect pessimistic locks"; "tag" => self.tag(), "count" => count, "dur" => ?dur);
        for lock in checker.locks {
            wb.delete_with_inner_key(LOCK_CF, InnerKey::from_inner_buf(&lock), 0);
        }
    }

    pub(crate) fn exec_txn_file_ref(
        &mut self,
        engine: &Engine,
        wb: &mut kvengine::WriteBatch,
        txn_file_ref: TxnFileRef,
        prepared_txn_file: Option<TxnFile>,
        log_index: u64,
    ) -> std::result::Result<(), EncryptionApplyPause> {
        debug!("{} apply txn file ref {:?}", self.tag(), txn_file_ref);
        if !txn_file_ref.user_meta.is_empty() {
            let txn_file_um = UserMeta::from_slice(&txn_file_ref.user_meta);
            let snap = self.checked_snap_for_apply(engine, log_index)?;
            let start_ts = txn_file_ref.start_ts;
            let lock_txn_file_opt = snap.get_lock_txn_file(start_ts);
            if lock_txn_file_opt.is_none() {
                error!("{} lock txn file not found, maybe duplicated", self.tag());
                // TODO: verify it is duplicated
                return Ok(());
            }
            let lock_txn_file = lock_txn_file_opt.unwrap();
            let lock =
                txn_types::parse_non_shared_lock(lock_txn_file.get_lock_val_prefix()).unwrap();
            // Cleanup pessimistic locks in the txn-file final phase so prewrite
            // does not create a same-version lock tombstone.
            if !lock.for_update_ts.is_zero() {
                self.delete_pessimistic_locks_from_txn_file(&snap, wb, &lock_txn_file);
            }
            let primary_key = lock.primary.as_slice();
            let is_primary = lock_txn_file.contains_key(InnerKey::from_outer_key(primary_key));
            if is_primary {
                if txn_file_um.is_rollback() {
                    let rollback_key = encode_extra_txn_status_key(primary_key, start_ts);
                    let user_meta = UserMeta::new(start_ts, 0).to_array();
                    wb.put(
                        EXTRA_CF,
                        rollback_key.chunk(),
                        &[0],
                        0,
                        &user_meta,
                        start_ts,
                    );
                } else {
                    let item = snap.get(LOCK_CF, primary_key, 0);
                    let primary_lock =
                        txn_types::parse_non_shared_lock(item.get_value()).unwrap_or_else(|err| {
                            panic!(
                                "{} apply txn file ref: parse lock error: {:?}, value {}, primary_key {}, start_ts {}, lock_txn_file {:?}",
                                self.tag(),
                                err,
                                &Value::value(item.get_value()),
                                &Value::key(primary_key),
                                start_ts,
                                lock_txn_file,
                            );
                        });
                    // NOTE: we only need to write the lock info for primary lock because we do not
                    // use async_commit for txn file, so there is no need to
                    // write the secondary locks.
                    if primary_lock.lock_type == LockType::Lock {
                        let op_lock_key = encode_extra_txn_status_key(primary_key, start_ts);
                        let user_meta = UserMeta::new(start_ts, txn_file_um.commit_ts).to_array();
                        wb.put(
                            EXTRA_CF,
                            op_lock_key.chunk(),
                            &[0],
                            0,
                            &user_meta,
                            txn_file_um.commit_ts,
                        );
                    }
                }
            }

            if txn_file_um.is_commit() {
                self.record_write_stat_txn_file(&lock_txn_file);
            }
        }
        let mut txn_file_refs = TxnFileRefs::new();
        txn_file_refs.mut_txn_file_refs().push(txn_file_ref);
        if let Some(txn_file) = prepared_txn_file {
            wb.set_prepared_txn_file(txn_file);
        }
        wb.set_property(TXN_FILE_REF, &txn_file_refs.write_to_bytes().unwrap());
        Ok(())
    }

    fn exec_admin_cmd(
        &mut self,
        ctx: &mut ApplyContext,
        req: &RaftCmdRequest,
    ) -> Result<(RaftCmdResponse, ApplyResult)> {
        let request = req.get_admin_request();
        let cmd_type = request.get_cmd_type();
        if cmd_type != AdminCmdType::CompactLog {
            info!(
                "execute admin command";
                "tag" => self.tag(),
                "peer_id" => self.id(),
                "term" => ctx.exec_log_term,
                "index" => ctx.exec_log_index,
                "command" => ?request,
            );
        }

        let (mut response, exec_result) = match cmd_type {
            AdminCmdType::ChangePeer => self.exec_change_peer(ctx, request),
            AdminCmdType::ChangePeerV2 => self.exec_change_peer_v2(ctx, request),
            AdminCmdType::BatchSplit => self.exec_split(ctx, request),
            AdminCmdType::TransferLeader => self.exec_transfer_leader(request, ctx.exec_log_term),
            AdminCmdType::PrepareMerge => self.exec_prepare_merge(ctx),
            AdminCmdType::RollbackMerge => self.exec_rollback_merge(ctx, req.get_admin_request()),
            AdminCmdType::CommitMerge => self.exec_commit_merge(ctx, req.get_admin_request()),
            // TODO: is it backward compatible to add new cmd_type?
            _ => Err(box_err!("unsupported admin command type")),
        }?;
        response.set_cmd_type(cmd_type);
        if let Some(observer) = &mut ctx.observer {
            let region_id = req.get_header().get_region_id();
            let region_version = req.get_header().get_region_epoch().get_version();
            observer.on_apply_admin(region_id, region_version, ctx.exec_log_index, request);
        }

        let mut resp = RaftCmdResponse::default();
        if !req.get_header().get_uuid().is_empty() {
            let uuid = req.get_header().get_uuid().to_vec();
            resp.mut_header().set_uuid(uuid);
        }
        resp.set_admin_response(response);
        Ok((resp, exec_result))
    }

    fn record_write_stat(&mut self, k: &[u8], v: &[u8]) {
        self.metrics.written_keys += 1;
        self.metrics.written_bytes += (k.len() + v.len()) as u64;
        if let Some(s) = self.buckets.as_mut() {
            s.write_key(k, v.len() as u64);
        }
    }

    fn record_write_stat_txn_file(&mut self, txn_file: &kvengine::table::TxnFile) {
        let size = txn_file.size();
        // Txn file does not have easy way to get keys count, so we estimate it here.
        let estimated_keys = (size / TXN_FILE_AVERAGE_ENTRY_SIZE).max(1);
        self.metrics.written_keys += estimated_keys as u64;
        self.metrics.written_bytes += size as u64;
    }

    pub fn exec_custom_log(
        &mut self,
        ctx: &mut ApplyContext,
        trace_ctx: TraceContext,
        cl: &CustomRaftLog<'_>,
        cs: Option<kvenginepb::ChangeSet>,
    ) -> Result<(RaftCmdResponse, ApplyResult, Vec<Request>, CdcExtra)> {
        match self.exec_custom_log_may_pause(ctx, trace_ctx, cl, cs) {
            Ok(res) => Ok(res),
            Err(ApplyLogError::Error(err)) => Err(err),
            Err(ApplyLogError::EncryptionPause(_)) => Err(box_err!(
                "[CMEK] {} cannot execute custom log because KMS key is unavailable at index {}",
                self.tag(),
                ctx.exec_log_index
            )),
        }
    }

    pub(crate) fn exec_custom_log_may_pause(
        &mut self,
        ctx: &mut ApplyContext,
        trace_ctx: TraceContext,
        cl: &CustomRaftLog<'_>,
        cs: Option<kvenginepb::ChangeSet>,
    ) -> std::result::Result<(RaftCmdResponse, ApplyResult, Vec<Request>, CdcExtra), ApplyLogError>
    {
        let mut observer = ctx.observer.take();
        let mut wb_ref = ctx.get_engine_wb(self.region.get_id());
        let wb = &mut wb_ref;
        let engine = &ctx.engine;
        let log_index = ctx.exec_log_index;
        wb.set_sequence(log_index);
        let should_update_term_property = ctx.exec_log_term != self.last_property_term;
        if should_update_term_property {
            wb.set_property(TERM_KEY, &ctx.exec_log_term.to_le_bytes());
        }
        let log_type = cl.get_type();
        inc_apply_custom_log_metric(log_type);
        txn_debug!(trace_ctx: trace_ctx, trace_event::types::Category::WriteDetails,
            "Applier::exec_custom_log called";
            "region_id" => self.region_id(),
            "region_ver" => self.region.get_region_epoch().version,
            "region_conf_ver" => self.region.get_region_epoch().conf_ver,
            "term" => self.term,
            "log_index" => log_index,
            "log_type" => ?log_type,
            "log" => format!("{}", cl)
        );
        let timer = Instant::now();
        let mut sync_encryption_meta = false;
        let mut encryption_pause = None;
        match log_type {
            CustomRaftLogType::Prewrite => cl.iterate_lock(|k, v| {
                wb.put(mvcc::LOCK_CF, k, v, 0, &[], 0);
                self.record_write_stat(k, v);
                self.lock_cache.insert(k.to_vec(), v.to_vec());
            }),
            CustomRaftLogType::PessimisticLock => cl.iterate_lock(|k, v| {
                wb.put(mvcc::LOCK_CF, k, v, 0, &[], 0);
            }),
            CustomRaftLogType::Commit => cl.iterate_commit(|k, commit_ts| {
                if encryption_pause.is_none() {
                    encryption_pause = self.commit_lock(engine, wb, k, commit_ts, log_index).err();
                }
            }),
            CustomRaftLogType::SharedLockModifies => cl.iterate_shared_lock_modifies(|modify| {
                if encryption_pause.is_none() {
                    encryption_pause = self
                        .apply_shared_lock_modify(engine, wb, modify, log_index)
                        .err();
                }
            }),
            CustomRaftLogType::OnePc => {
                cl.iterate_one_pc(|k, v, is_extra, del_lock, start_ts, commit_ts| {
                    self.record_write_stat(k, v);
                    let user_meta = mvcc::UserMeta::new(start_ts, commit_ts).to_array();
                    if is_extra {
                        let op_lock_key = mvcc::encode_extra_txn_status_key(k, start_ts);
                        wb.put(mvcc::EXTRA_CF, &op_lock_key, &[0], 0, &user_meta, commit_ts);
                    } else {
                        wb.put(mvcc::WRITE_CF, k, v, 0, &user_meta, commit_ts);
                    }
                    if del_lock {
                        wb.delete(mvcc::LOCK_CF, k, 0);
                    }
                })
            }
            CustomRaftLogType::Rollback => cl.iterate_rollback(|k, start_ts, del_lock| {
                self.rollback(wb, k, start_ts, del_lock);
            }),
            CustomRaftLogType::PessimisticRollback => {
                cl.iterate_del_lock(|k| {
                    wb.delete(mvcc::LOCK_CF, k, 0);
                    self.lock_cache.remove(k);
                });
            }
            CustomRaftLogType::EngineMeta => {
                let cs = cs.unwrap_or_else(|| cl.get_change_set().unwrap());
                // Checking kind of change set is duplicated, but it ensures the consistency of
                // online and recovery process.
                // Besides, some change sets (e.g. restore shard) do not have the same version
                // with `self.region`.
                if is_change_set_affect_mem_table(&cs) {
                    let current_ver = self.region.get_region_epoch().version;
                    if cs.shard_ver == current_ver {
                        if is_property_change_set(&cs) {
                            wb.set_property(cs.get_property_key(), cs.get_property_value());
                            if cs.get_property_key() == ENCRYPTION_META_KEY {
                                self.encryption_state = encryption_state_from_meta_bytes(
                                    ctx.engine.get_encryption_key_manager(),
                                    cs.get_property_value(),
                                    ApiV2::get_u32_keyspace_id_by_key(self.region.get_start_key()),
                                );
                                info!(
                                    "{} exec custom log: encryption_key updated after sync",
                                    self.tag();
                                    "log_index" => log_index,
                                );
                                sync_encryption_meta = true;
                            }
                        }
                    } else {
                        warn!("{} exec custom log: shard version not match", self.tag();
                            "cs.ver" => cs.shard_ver, "log_index" => log_index);
                    }
                }
            }
            CustomRaftLogType::ResolveLock => {
                cl.iterate_resolve_lock_entries(|entry| match entry {
                    ResolveLockLogEntry::Commit { key, commit_ts } => {
                        if encryption_pause.is_none() {
                            encryption_pause = self
                                .commit_lock(engine, wb, key, commit_ts, log_index)
                                .err();
                        }
                    }
                    ResolveLockLogEntry::Rollback {
                        key,
                        start_ts,
                        delete_lock,
                    } => {
                        if encryption_pause.is_none() {
                            self.rollback(wb, key, start_ts, delete_lock);
                        }
                    }
                    ResolveLockLogEntry::SharedLockModify(modify) => {
                        if encryption_pause.is_none() {
                            encryption_pause = self
                                .apply_shared_lock_modify(engine, wb, modify, log_index)
                                .err();
                        }
                    }
                })
            }
            CustomRaftLogType::SwitchMemTable => {
                let switch_mem_table_size = cl.get_switch_mem_table();
                if self.mut_mem_table_state(engine).mem_table_size >= switch_mem_table_size {
                    wb.set_switch_mem_table();
                }
            }
            CustomRaftLogType::TriggerTrimOverBound => {
                let parameter = cl.get_trigger_trim_over_bound();
                self.trigger_trim_over_bound(parameter, wb, engine, ctx.router.as_ref());
            }
            CustomRaftLogType::TxnFileRef => {
                let txn_file_ref = cl.get_txn_file_ref().unwrap();
                let prepared_txn_file = self.take_prepared_txn_file(log_index);
                encryption_pause = self
                    .exec_txn_file_ref(engine, wb, txn_file_ref, prepared_txn_file, log_index)
                    .err();
            }
            CustomRaftLogType::SharedLockWritePut
            | CustomRaftLogType::SharedLockLockPut
            | CustomRaftLogType::SharedLockLockDelete => {
                encryption_pause = self
                    .apply_shared_lock_modify(engine, wb, cl.get_shared_lock_modify(), log_index)
                    .err();
            }
        }
        if let Some(pause) = encryption_pause {
            drop(wb_ref);
            self.clear_caches();
            ctx.observer = observer;
            return Err(ApplyLogError::EncryptionPause(pause));
        }
        let writable_mem_tbl_state = match ctx.engine.write_checked(wb, cl.get_raw()) {
            Ok(state) => state,
            Err(kvengine::Error::EncryptionKeyUnavailable(_)) => {
                drop(wb_ref);
                self.clear_caches();
                ctx.observer = observer;
                return Err(ApplyLogError::EncryptionPause(self.pause_for_encryption(
                    log_index,
                    self.encryption_state.encryption_header().unwrap_or(0),
                )));
            }
            Err(err) => {
                drop(wb_ref);
                ctx.observer = observer;
                panic!(
                    "{} failed to write custom raft log at index {}, err {:?}",
                    self.tag(),
                    log_index,
                    err
                );
            }
        };
        if should_update_term_property {
            self.last_property_term = ctx.exec_log_term;
        }
        if let Some(observer) = &mut observer {
            observer.on_apply(self.region_id(), self.region_version(), log_index, wb);
        }
        let mut kv_requests = vec![];
        let mut cdc_extra = CdcExtra::default();
        if self.observe_info.cdc_id.is_observing() {
            let shard = ctx.engine.get_shard(self.region_id()).unwrap_or_else(|| {
                panic!(
                    "shard for region <{:?}> not found right after writting",
                    self.region
                )
            });
            let reqs = wb_to_requests(wb, shard.keyspace_id);
            kv_requests = reqs;
            cdc_extra.txn_file = wb_to_txn_file_cdc_record(wb, self.region_version());
        }
        drop(wb_ref);
        ctx.observer = observer;
        let mem_states = self.mut_mem_table_state(engine);
        if writable_mem_tbl_state.is_none() {
            mem_states.set_switch_time(timer);
        }
        let (mem_table_size, unpersisted_props_size) = writable_mem_tbl_state.unwrap_or_default();
        mem_states.update(mem_table_size, unpersisted_props_size);
        self.maybe_propose_switch_mem_table(ctx, timer);
        let elapsed = timer.saturating_elapsed_secs();
        STORE_APPLY_LOG_HISTOGRAM.observe(elapsed);
        // self.metrics.written_bytes += wb.estimated_size() as u64;
        // self.metrics.written_keys += wb.num_entries() as u64;
        let mut resp = RaftCmdResponse::default();
        let header = RaftResponseHeader::default();
        resp.set_header(header);
        let apply_result = if sync_encryption_meta {
            ApplyResult::Res(ExecResult::SyncEncryptionMeta {
                region_id: self.region_id(),
            })
        } else {
            ApplyResult::None
        };
        Ok((resp, apply_result, kv_requests, cdc_extra))
    }

    /// Applies raft command.
    ///
    /// An apply operation can fail in the following situations:
    ///   1. it encounters an error that will occur on all stores, it can
    ///      continue applying next entry safely, like epoch not match for
    ///      example;
    ///   2. it encounters an error that may not occur on all stores, in this
    ///      case we should try to apply the entry again or panic. Considering
    ///      that this usually due to disk operation fail, which is rare, so
    ///      just panic is ok.
    fn apply_raft_log(
        &mut self,
        ctx: &mut ApplyContext,
        trace_ctx: TraceContext,
        mut req: RaftCmdRequest,
        index: u64,
        term: u64,
    ) -> std::result::Result<(Cmd, ApplyResult), EncryptionApplyPause> {
        if let Err(err) = check_region_epoch(&req, &self.region, true) {
            let mut check_in_region_worker = false;
            if let Some(custom) = rlog::get_custom_log(&req) {
                if custom.get_type() == rlog::CustomRaftLogType::EngineMeta {
                    check_in_region_worker = true;
                }
            }
            if !check_in_region_worker {
                return Ok((
                    Cmd::new(index, term, req, err_resp(err, ctx.exec_log_term)),
                    ApplyResult::None,
                ));
            }
        }
        let mut cdc_extra = CdcExtra::default();
        let (resp, result) = if req.has_admin_request() {
            match self.exec_admin_cmd(ctx, &req) {
                Ok((resp, result)) => (resp, result),
                Err(e) => (err_resp(e, ctx.exec_log_term), ApplyResult::None),
            }
        } else {
            let custom = rlog::get_custom_log(&req).unwrap();
            match self.exec_custom_log_may_pause(ctx, trace_ctx, &custom, None) {
                Ok((resp, res, requests, cdc_extra_out)) => {
                    req.set_requests(requests.into());
                    cdc_extra = cdc_extra_out;
                    (resp, res)
                }
                Err(ApplyLogError::Error(e)) => (err_resp(e, ctx.exec_log_term), ApplyResult::None),
                Err(ApplyLogError::EncryptionPause(pause)) => return Err(pause),
            }
        };
        Ok((
            Cmd::new_with_extra(index, term, req, resp, cdc_extra),
            result,
        ))
    }

    /// Handles the result of one applied command. When the pass-entry CDC
    /// observation snapshot sets `defer_callbacks_for_cdc`, a matched
    /// callback is queued in the context so the outer loop can release it
    /// after the terminal observer flush; otherwise it is invoked here.
    fn handle_apply_result(
        &mut self,
        ctx: &mut ApplyContext,
        mut cmd: Cmd,
        result: &ApplyResult,
        is_conf_change: bool,
    ) {
        self.apply_state.applied_index = ctx.exec_log_index;
        self.apply_state.applied_index_term = ctx.exec_log_term;
        if let ApplyResult::Res(exec_result) = result {
            match exec_result {
                ExecResult::ChangePeer(cp) => {
                    self.region = cp.region.clone();
                    if let Some(new_peer) =
                        cp.region.get_peers().iter().find(|p| p.id == self.peer.id)
                    {
                        self.peer = new_peer.clone();
                    } else {
                        self.pending_remove = true;
                    }
                }
                ExecResult::SplitRegion { regions } => {
                    self.region = regions.last().unwrap().clone();
                }
                ExecResult::DeleteRange { .. } => {}
                ExecResult::UnsafeDestroy => {}
                ExecResult::PrepareMerge { region } => {
                    self.region = region.clone();
                }
                ExecResult::CommitMerge { region, .. } => {
                    self.region = region.clone();
                }
                ExecResult::RollbackMerge { region, .. } => {
                    self.region = region.clone();
                }
                ExecResult::RestoreShard { cs } => {
                    // Full restore completes through prepared files. A witness
                    // consumes the preprocessed transition at the log entry.
                    debug_assert!(self.is_witness());
                    self.region.mut_region_epoch().set_version(cs.shard_ver + 1);
                }
                ExecResult::TransferLeader { .. } => {
                    // TransferLeader doesn't modify region state.
                    // It's handled by store_fsm to send ack message.
                }
                ExecResult::SyncEncryptionMeta { .. } => {}
            }
        }
        // TODO: if we have exec_result, maybe we should return this callback too. Outer
        // store will call it after handing exec result.
        bind_term(&mut cmd.response, ctx.exec_log_term);
        let cmd_cb = self.find_callback(ctx.exec_log_index, ctx.exec_log_term, is_conf_change);
        let response = cmd.response.clone();

        if !self.is_witness() && ctx.coprocessor_host.is_some() {
            debug_assert_eq!(ctx.cmd_batch.len(), 1);
            ctx.cmd_batch[0].push(&self.observe_info, self.region_id(), cmd);
        }

        if let Some(cmd_cb) = cmd_cb {
            let now = std::time::Instant::now();
            for tracker in cmd_cb.write_trackers() {
                tracker.observe(now, &ctx.apply_time, |t| &mut t.metrics.apply_time_nanos);
            }
            if ctx.defer_callbacks_for_cdc {
                ctx.deferred_cbs.push(DeferredCallback {
                    callback: cmd_cb,
                    response,
                    deferred_at: now,
                });
            } else {
                cmd_cb.invoke_with_response(response);
            }
        }
    }

    fn find_callback(&mut self, index: u64, term: u64, is_conf_change: bool) -> Option<Callback> {
        if is_conf_change {
            if let Some(cmd) = self.pending_cmds.take_conf_change() {
                if cmd.index == index && cmd.term == term {
                    return Some(cmd.cb);
                }
                notify_stale_req(term, cmd.cb, "conf change term not match");
            }
            return None;
        }
        while let Some(head) = self.pending_cmds.pop_normal(index, term) {
            if head.term == term {
                if head.index == index {
                    return Some(head.cb);
                } else {
                    panic!(
                        "{} unexpected callback at term {}, found index {}, expected {}",
                        self.tag(),
                        term,
                        head.index,
                        index
                    );
                }
            } else {
                // Because of the lack of original RaftCmdRequest, we skip calling
                // coprocessor here.
                notify_stale_req(term, head.cb, "term not match");
            }
        }
        None
    }

    pub(crate) fn parse_cmd(
        &mut self,
        entry: &eraftpb::Entry,
    ) -> std::result::Result<RaftCmdRequest, EncryptionKeyError> {
        crate::store::util::try_parse_raft_cmd_with_encryption_state(
            self.tag(),
            entry,
            &mut self.encryption_state,
            &mut self.decryption_buf,
        )
    }

    fn handle_raft_entry_normal(
        &mut self,
        ctx: &mut ApplyContext,
        trace_ctx: TraceContext,
        entry: &eraftpb::Entry,
    ) -> std::result::Result<ApplyResult, EncryptionApplyPause> {
        // fail_point!(
        // "yield_apply_first_region",
        // self.region.get_start_key().is_empty() &&
        // !self.region.get_end_key().is_empty(), |_| ApplyResult::Yield
        // );

        let index = entry.get_index();
        let term = entry.get_term();

        if !entry.get_data().is_empty() {
            let cmd = match self.parse_cmd(entry) {
                Ok(cmd) => cmd,
                Err(err) => {
                    return Err(self.pause_for_parse_error(entry, err));
                }
            };
            assert!(index > 0);
            // if pending remove, apply should be aborted already.
            assert!(!self.pending_remove);
            let (resp, result) = self.apply_raft_log(ctx, trace_ctx, cmd, index, term)?;
            self.handle_apply_result(ctx, resp, &result, false);
            return Ok(result);
        }
        self.apply_state.applied_index = index;
        self.apply_state.applied_index_term = term;
        assert!(term > 0);
        // when a peer become leader, it will send an empty entry.
        // apparently, all the callbacks whose term is less than entry's term are stale.
        while let Some(cmd) = self.pending_cmds.pop_normal(u64::MAX, term - 1) {
            cmd.cb
                .invoke_with_response(err_resp(Error::StaleCommand, term));
        }
        Ok(ApplyResult::None)
    }

    pub(crate) fn exec_change_peer(
        &mut self,
        ctx: &mut ApplyContext,
        request: &AdminRequest,
    ) -> Result<(AdminResponse, ApplyResult)> {
        let star_time = Instant::now();
        assert!(request.has_change_peer());
        let request = request.get_change_peer();
        let change_type = request.get_change_type();

        fail_point!(
            "apply_on_conf_change_1_3_1",
            (self.id() == 1 || self.id() == 3) && self.region_id() == 1,
            |_| panic!("should not use return")
        );
        fail_point!(
            "apply_on_conf_change_3_1",
            self.id() == 3 && self.region_id() == 1,
            |_| panic!("should not use return")
        );
        fail_point!(
            "apply_on_conf_change_all_1",
            self.region_id() == 1,
            |_| panic!("should not use return")
        );
        info!(
            "exec ConfChange";
            "tag" => self.tag(),
            "peer_id" => self.id(),
            "type" => util::conf_change_type_str(change_type),
            "epoch" => ?self.region.get_region_epoch(),
        );

        let changes = vec![request.clone()];
        let region = region_apply_conf_change(&self.region, &changes, self.id(), self.tag(), true)?;

        let mut resp = AdminResponse::default();
        resp.mut_change_peer().set_region(region.clone());

        RF_PEER_ADMIN_CMD_HISTOGRAM
            .change_peer
            .observe(duration_to_sec(star_time.saturating_elapsed()));
        Ok((
            resp,
            ApplyResult::Res(ExecResult::ChangePeer(ChangePeer {
                index: ctx.exec_log_index,
                conf_change: Default::default(),
                changes,
                region,
            })),
        ))
    }

    fn exec_change_peer_v2(
        &mut self,
        ctx: &mut ApplyContext,
        request: &AdminRequest,
    ) -> Result<(AdminResponse, ApplyResult)> {
        assert!(request.has_change_peer_v2());
        let star_time = Instant::now();
        let changes = request.get_change_peer_v2().get_change_peers().to_vec();

        info!(
            "exec ConfChangeV2";
            "tag" => self.tag(),
            "peer_id" => self.id(),
            "kind" => ?ConfChangeKind::confchange_kind(changes.len()),
            "epoch" => ?self.region.get_region_epoch(),
        );

        let region = region_apply_conf_change(
            &self.region,
            changes.as_slice(),
            self.id(),
            self.tag(),
            true,
        )?;

        let mut resp = AdminResponse::default();
        resp.mut_change_peer().set_region(region.clone());
        RF_PEER_ADMIN_CMD_HISTOGRAM
            .change_peer_v2
            .observe(duration_to_sec(star_time.saturating_elapsed()));
        Ok((
            resp,
            ApplyResult::Res(ExecResult::ChangePeer(ChangePeer {
                index: ctx.exec_log_index,
                conf_change: Default::default(),
                changes,
                region,
            })),
        ))
    }

    fn exec_transfer_leader(
        &self,
        request: &AdminRequest,
        term: u64,
    ) -> Result<(AdminResponse, ApplyResult)> {
        let resp = AdminResponse::default();
        let peer = request.get_transfer_leader().get_peer();
        // Only execute TransferLeader if the expected new leader is self.
        // This produces ExecResult::TransferLeader which triggers
        // ack_transfer_leader_msg on the follower that will become the new
        // leader.
        if peer.get_id() == self.id() {
            Ok((resp, ApplyResult::Res(ExecResult::TransferLeader { term })))
        } else {
            Ok((resp, ApplyResult::None))
        }
    }

    fn handle_raft_entry_conf_change(
        &mut self,
        ctx: &mut ApplyContext,
        trace_ctx: TraceContext,
        entry: &eraftpb::Entry,
    ) -> ApplyResult {
        // Although conf change can't yield in normal case, it is convenient to
        // simulate yield before applying a conf change log.
        // fail_point!("yield_apply_conf_change_3", self.id() == 3, |_| {
        // ApplyResult::Yield
        // });
        let index = entry.get_index();
        let term = entry.get_term();
        let (cmd, conf_change) = parse_conf_change_cmd(entry, self.tag());
        let (resp, result) = self
            .apply_raft_log(ctx, trace_ctx, cmd, index, term)
            .unwrap_or_else(|pause| {
                panic!(
                    "{} unexpected encryption apply pause on conf change at index {}, pause {:?}",
                    self.tag(),
                    index,
                    pause
                )
            });
        self.handle_apply_result(ctx, resp, &result, true);
        match result {
            ApplyResult::None => {
                // If failed, tell Raft that the `ConfChange` was aborted.
                ApplyResult::Res(ExecResult::ChangePeer(Default::default()))
            }
            ApplyResult::Res(mut res) => {
                if let ExecResult::ChangePeer(ref mut cp) = res {
                    cp.conf_change = conf_change;
                } else {
                    panic!(
                        "{} unexpected result {:?} for conf change {:?} at {}",
                        self.tag(),
                        res,
                        conf_change,
                        index
                    );
                }
                ApplyResult::Res(res)
            }
        }
    }

    fn exec_split(
        &mut self,
        ctx: &mut ApplyContext,
        request: &AdminRequest,
    ) -> Result<(AdminResponse, ApplyResult)> {
        fail_point!(
            "apply_before_split_1_3",
            self.id() == 3 && self.region_id() == 1,
            |_| { unreachable!() }
        );
        let star_time = Instant::now();
        PEER_ADMIN_CMD_COUNTER.batch_split.all.inc();
        // Write the engine before run finish split, or we will get shard not match
        // error.
        let pending_split = self.pending_split.remove(&ctx.exec_log_index);
        release_if_empty(&mut self.pending_split);
        if pending_split.is_none() {
            return Err(box_err!("split conflict with conf change"));
        }
        let PendingSplit {
            cs,
            skip_new_shard_ids,
        } = pending_split.unwrap();
        // Applier `encryption_key` should be updated after split to a whole keyspace
        // with encryption enabled.
        let encryption_state = if self.is_witness() {
            EncryptionState::Disabled
        } else if let Some(properties) = cs
            .get_split()
            .get_new_shards()
            .iter()
            .find(|s| s.get_shard_id() == self.region_id())
        {
            encryption_state_from_shard_properties(
                properties,
                ctx.engine.get_encryption_key_manager(),
                &ctx.engine.get_master_key(),
                ApiV2::get_u32_keyspace_id_by_key(self.region.get_start_key()),
            )
        } else {
            EncryptionState::Disabled
        };
        let mut resp = AdminResponse::default();
        if !self.is_witness() {
            if let Err(err) = ctx
                .engine
                .split(cs, RAFT_INIT_LOG_INDEX, &skip_new_shard_ids)
            {
                // A Full follower must finish preparing split files before apply.
                panic!(
                    "region {} failed to execute split operation, error {:?}",
                    self.tag(),
                    err
                );
            }
        }
        // Witness child ShardMeta and initial Raft state were written together
        // during preprocessing. Only publish the Region lifecycle below.
        self.encryption_state = encryption_state;

        self.snap.take(); // snapshot is outdated.
        // clear the cache here or the locks doesn't belong to the new range would never
        // have chance to delete.
        self.lock_cache.clear();
        let mut splits = BatchSplitResponse::default();
        let regions =
            split_gen_new_region_metas(self.peer.store_id, &self.region, request.get_splits())
                .unwrap();
        splits.set_regions(RepeatedField::from(regions.clone()));
        resp.set_splits(splits);
        let result = ApplyResult::Res(ExecResult::SplitRegion { regions });
        RF_PEER_ADMIN_CMD_HISTOGRAM
            .batch_split
            .observe(duration_to_sec(star_time.saturating_elapsed()));
        PEER_ADMIN_CMD_COUNTER.batch_split.success.inc();
        Ok((resp, result))
    }

    fn exec_prepare_merge(
        &mut self,
        ctx: &mut ApplyContext,
    ) -> Result<(AdminResponse, ApplyResult)> {
        let star_time = Instant::now();
        PEER_ADMIN_CMD_COUNTER.prepare_merge.all.inc();
        ctx.engine.prepare_merge(
            self.region_id(),
            self.region.get_region_epoch().get_version(),
            ctx.exec_log_index,
        )?;
        let mut region = self.region.clone();
        let epoch = region.mut_region_epoch();
        epoch.version += 1;
        // Change conf version only when there are multiple peers, to meet the
        // requirement of merged engine which has no conf change.
        if self.region.get_peers().len() > 1 {
            epoch.conf_ver += 1;
        }
        RF_PEER_ADMIN_CMD_HISTOGRAM
            .prepare_merge
            .observe(duration_to_sec(star_time.saturating_elapsed()));
        PEER_ADMIN_CMD_COUNTER.prepare_merge.success.inc();
        Ok((
            AdminResponse::default(),
            ApplyResult::Res(ExecResult::PrepareMerge { region }),
        ))
    }

    fn exec_rollback_merge(
        &mut self,
        ctx: &mut ApplyContext,
        request: &AdminRequest,
    ) -> Result<(AdminResponse, ApplyResult)> {
        fail_point!("on_follower_exec_rollback_merge", !self.is_leader(), |_| {
            unimplemented!()
        });
        let star_time = Instant::now();
        PEER_ADMIN_CMD_COUNTER.rollback_merge.all.inc();
        ctx.engine.rollback_merge(
            self.region_id(),
            self.region.get_region_epoch().version,
            ctx.exec_log_index,
        );
        let mut region = self.region.clone();
        let epoch = region.mut_region_epoch();
        epoch.version += 1;
        let commit = request.get_rollback_merge().commit;
        RF_PEER_ADMIN_CMD_HISTOGRAM
            .rollback_merge
            .observe(duration_to_sec(star_time.saturating_elapsed()));
        PEER_ADMIN_CMD_COUNTER.rollback_merge.success.inc();
        Ok((
            AdminResponse::default(),
            ApplyResult::Res(ExecResult::RollbackMerge { region, commit }),
        ))
    }

    fn exec_commit_merge(
        &mut self,
        ctx: &mut ApplyContext,
        request: &AdminRequest,
    ) -> Result<(AdminResponse, ApplyResult)> {
        let star_time = Instant::now();
        PEER_ADMIN_CMD_COUNTER.commit_merge.all.inc();
        let source_id = request.get_commit_merge().get_source().get_id();
        let source_tables = self
            .commit_merge_source_tables
            .remove(&source_id)
            .unwrap_or_else(|| panic!("{} source_id not exists {}", self.tag(), source_id));
        release_if_empty(&mut self.commit_merge_source_tables);
        let region_ver = self.region.get_region_epoch().get_version();
        ctx.engine.commit_merge(
            self.region_id(),
            region_ver,
            &source_tables,
            ctx.exec_log_index,
        )?;
        let source = request.get_commit_merge().get_source().clone();
        let region = new_merged_region(&source, &self.region);
        RF_PEER_ADMIN_CMD_HISTOGRAM
            .commit_merge
            .observe(duration_to_sec(star_time.saturating_elapsed()));
        PEER_ADMIN_CMD_COUNTER.commit_merge.success.inc();
        Ok((
            AdminResponse::default(),
            ApplyResult::Res(ExecResult::CommitMerge {
                index: ctx.exec_log_index,
                region,
                source,
            }),
        ))
    }

    /// Handles proposals, and appends the commands to the apply delegate.
    fn append_proposal(&mut self, props_drainer: Drain<'_, Proposal>) {
        let propose_num = props_drainer.len();
        if self.stopped {
            for p in props_drainer {
                notify_stale_req(p.term, p.cb, "stopped");
            }
            return;
        }
        for p in props_drainer {
            let cmd = PendingCmd::new(p.index, p.term, p.cb);
            if p.is_conf_change {
                if let Some(cmd) = self.pending_cmds.take_conf_change() {
                    // if it loses leadership before conf change is replicated, there may be
                    // a stale pending conf change before next conf change is applied. If it
                    // becomes leader again with the stale pending conf change, will enter
                    // this block, so we notify leadership may have been changed.
                    notify_stale_req(self.term, cmd.cb, "pending conf change");
                }
                self.pending_cmds.set_conf_change(cmd);
            } else {
                self.pending_cmds.append_normal(cmd);
            }
        }

        // TODO: observe it in batch.
        APPLY_PROPOSAL.observe(propose_num as f64);
    }

    /// Handles all the committed entries in `apply`, namely, applies the
    /// entries.
    fn handle_raft_committed_entries(
        &mut self,
        ctx: &mut ApplyContext,
        apply: &mut MsgApply,
        trace_ctxs: Vec<(u64, TraceContext)>,
    ) {
        if apply.entries.is_empty() {
            return;
        }
        if self.is_witness() {
            self.handle_log_only_committed_entries(ctx, apply);
            return;
        }
        // Use one callback policy for the whole apply pass. This handle may only
        // transition from observing to stopped concurrently; a new observing handle
        // is installed by a serialized ApplyMsg::Change, while ApplyMsg::Registration
        // replaces the whole applier through the same serialized queue. A false
        // snapshot therefore cannot miss CDC becoming active in this pass. Keeping a
        // true snapshot after a stop only defers matched callbacks conservatively.
        ctx.defer_callbacks_for_cdc = self.observe_info.cdc_id.is_observing();
        debug_assert!(ctx.deferred_cbs.is_empty());
        if ctx.coprocessor_host.is_some() {
            ctx.cmd_batch
                .push(CmdBatch::new(&self.observe_info, self.region_id()));
        }

        let mut trace_ctxs = trace_ctxs.into_iter().peekable();

        // If we send multiple ConfChange commands, only first one will be proposed
        // correctly, others will be saved as a normal entry with no data, so we
        // must re-propose these commands again.
        let mut results = VecDeque::<ExecResult>::new();
        let mut applied_count = 0usize;
        let mut encryption_pause = None;
        for (pos, entry) in apply.entries.iter().enumerate() {
            let mut trace_ctx = None;
            while let Some(next_trace_ctx) = trace_ctxs.peek() {
                // Defensive logic for the case that trance_ctxs containing redundant elements.
                if next_trace_ctx.0 < entry.get_index() {
                    trace_ctxs.next();
                    continue;
                }

                if next_trace_ctx.0 == entry.get_index() {
                    trace_ctx = trace_ctxs.next().map(|(_, trace_ctx)| trace_ctx);
                }
                break;
            }
            let trace_ctx = trace_ctx.unwrap_or_default();

            if self.pending_remove {
                // This peer is about to be destroyed, skip everything.
                break;
            }
            let expected_index = self.apply_state.applied_index + 1;
            if expected_index != entry.get_index() {
                panic!(
                    "{} expect index {}, but got {}",
                    self.tag(),
                    expected_index,
                    entry.get_index()
                );
            }
            ctx.exec_log_index = entry.index;
            ctx.exec_log_term = entry.term;
            let result = match entry.get_entry_type() {
                eraftpb::EntryType::EntryNormal => {
                    match self.handle_raft_entry_normal(ctx, trace_ctx, entry) {
                        Ok(res) => res,
                        Err(pause) => {
                            encryption_pause = Some(pause);
                            break;
                        }
                    }
                }
                eraftpb::EntryType::EntryConfChange | eraftpb::EntryType::EntryConfChangeV2 => {
                    self.handle_raft_entry_conf_change(ctx, trace_ctx, entry)
                }
            };
            match result {
                ApplyResult::None => {}
                ApplyResult::Res(res) => {
                    results.push_back(res);
                }
            }
            applied_count = pos + 1;
        }

        if let Some(pause) = encryption_pause {
            let pause_seq = pause.raft_index;
            self.paused_apply_queue
                .pause_encryption(pause_seq, &format!("[CMEK] {} encryption", self.tag()));
            // Keep the failed entry and everything after it in the paused queue.
            // Maintenance will retry key resolution in `maybe_resume_encryption_apply`.
            // Once KMS becomes available, it unpauses this queue and apply restarts
            // from `pause_seq`, so the encrypted raft entry is parsed again with a
            // ready data key.
            let remaining_entries = apply.entries.split_off(applied_count);
            debug_assert!(
                apply.cbs.is_empty(),
                "callbacks must be moved into pending_cmds before entries are executed"
            );
            let paused_apply = MsgApply {
                term: apply.term,
                entries: remaining_entries,
                new_role: take_new_role_for_paused_suffix(apply, applied_count),
                // Callbacks for this entry suffix are already in `pending_cmds`.
                // They stay pending until their raft indexes are actually applied.
                cbs: vec![],
                bucket_meta: apply.bucket_meta.clone(),
            };
            self.paused_apply_queue.queue.push_front(paused_apply);
            self.encryption_pause = Some(pause);
            apply.entries.clear();
        } else if applied_count > 0 {
            // Drop entries that were consumed by this apply pass. If we paused,
            // the unconsumed suffix was moved into `paused_apply_queue` above.
            apply.entries.drain(..applied_count);
        }

        if let Some(host) = &ctx.coprocessor_host {
            let batches = std::mem::take(&mut ctx.cmd_batch);
            if !batches.is_empty() {
                host.on_flush_applied_cmd_batch(batches[0].level, batches);
            }
        }
        // Matched callbacks of an active-CDC pass are released only after the
        // observer flush above; the pass-entry snapshot keeps this ordering
        // even if the shared observing bit stops mid-pass.
        let cb_time = std::time::Instant::now();
        for deferred_cb in ctx.deferred_cbs.drain(..) {
            let dur = cb_time
                .saturating_duration_since(deferred_cb.deferred_at)
                .as_secs_f64();
            ctx.deferred_cbs_duration.observe(dur);
            deferred_cb
                .callback
                .invoke_with_response(deferred_cb.response);
        }
        ctx.defer_callbacks_for_cdc = false;
        ctx.finish_for(self, results);
    }

    /// Applies the witness control state machine without touching kvengine.
    /// Engine-meta entries were already reflected in ShardMeta by raft-thread
    /// preprocessing. User-data entries only advance the control cursor, while
    /// membership changes and typed leader transfer keep their Raft effects.
    fn handle_log_only_committed_entries(&mut self, ctx: &mut ApplyContext, apply: &mut MsgApply) {
        debug_assert!(self.is_witness());
        let mut results = VecDeque::new();
        let mut applied_count = 0;

        for (pos, entry) in apply.entries.iter().enumerate() {
            if self.pending_remove {
                break;
            }
            let expected_index = self.apply_state.applied_index + 1;
            if entry.get_index() != expected_index {
                error!(
                    "LogOnly apply index is not contiguous";
                    "tag" => self.tag(),
                    "expected" => expected_index,
                    "actual" => entry.get_index(),
                );
                break;
            }
            ctx.exec_log_index = entry.index;
            ctx.exec_log_term = entry.term;

            let result = match entry.get_entry_type() {
                eraftpb::EntryType::EntryConfChange | eraftpb::EntryType::EntryConfChangeV2 => {
                    self.handle_log_only_conf_change(ctx, entry)
                }
                eraftpb::EntryType::EntryNormal => self.handle_log_only_normal_entry(ctx, entry),
            };
            if let ApplyResult::Res(result) = result {
                results.push_back(result);
            }
            WITNESS_LOG_ONLY_APPLIED_ENTRIES.inc();
            applied_count = pos + 1;
        }
        apply.entries.drain(..applied_count);
        ctx.finish_for(self, results);
    }

    fn handle_log_only_conf_change(
        &mut self,
        ctx: &mut ApplyContext,
        entry: &eraftpb::Entry,
    ) -> ApplyResult {
        let index = entry.get_index();
        let term = entry.get_term();
        let (cmd, conf_change) = parse_conf_change_cmd(entry, self.tag());
        let Ok((resp, result)) =
            self.apply_raft_log(ctx, TraceContext::default(), cmd, index, term)
        else {
            error!(
                "unexpected encryption pause for LogOnly conf change";
                "tag" => self.tag(),
                "index" => index,
            );
            return self.finish_skipped_log_only_entry(index, term, true);
        };
        self.handle_apply_result(ctx, resp, &result, true);
        match result {
            ApplyResult::Res(ExecResult::ChangePeer(mut change_peer)) => {
                change_peer.conf_change = conf_change;
                ApplyResult::Res(ExecResult::ChangePeer(change_peer))
            }
            _ => ApplyResult::Res(ExecResult::ChangePeer(Default::default())),
        }
    }

    fn handle_log_only_normal_entry(
        &mut self,
        ctx: &mut ApplyContext,
        entry: &eraftpb::Entry,
    ) -> ApplyResult {
        let index = entry.get_index();
        let term = entry.get_term();
        if entry.get_data().is_empty() {
            self.apply_state = RaftApplyState::new(index, term);
            while let Some(cmd) = self.pending_cmds.pop_normal(u64::MAX, term - 1) {
                cmd.cb
                    .invoke_with_response(err_resp(Error::StaleCommand, term));
            }
            return ApplyResult::None;
        }

        let proposal_ctx = ProposalContext::from_bytes(entry.get_context());
        if proposal_ctx.contains(ProposalContext::ENCRYPTED) {
            // Encrypted entries contain user data only. A witness intentionally
            // does not decrypt or execute them.
            return self.finish_skipped_log_only_entry(index, term, false);
        }

        let req = match self.parse_cmd(entry) {
            Ok(req) => req,
            Err(err) => {
                error!(
                    "failed to parse LogOnly entry, skipping its data effect";
                    "tag" => self.tag(),
                    "index" => index,
                    "err" => %err,
                );
                return self.finish_skipped_log_only_entry(index, term, false);
            }
        };
        if let Some(result) = self.take_log_only_topology(index) {
            // The result is produced only after successful preprocessing. In
            // particular, a rejected PrepareMerge must not advance the epoch.
            // After restart, durable Region metadata may already contain this
            // transition; the old request then fails its epoch check and merely
            // advances the control cursor.
            let validation = match &result {
                // EngineMeta is fenced by its ChangeSet version, as on Full
                // peers. Internal replay records need not carry a request epoch.
                ExecResult::RestoreShard { cs }
                    if cs.shard_ver != self.region.get_region_epoch().get_version() =>
                {
                    Err(Error::EpochNotMatch(
                        "LogOnly restore control version".to_owned(),
                        vec![self.region.clone()],
                    ))
                }
                ExecResult::RestoreShard { .. } => Ok(()),
                _ => check_region_epoch(&req, &self.region, true),
            };
            let (response, result) = match validation {
                Ok(()) => (RaftCmdResponse::default(), ApplyResult::Res(result)),
                Err(error) => (err_resp(error, term), ApplyResult::None),
            };
            let cmd = Cmd::new(index, term, req, response);
            self.handle_apply_result(ctx, cmd, &result, false);
            return result;
        }
        if req.has_admin_request() {
            let cmd_type = req.get_admin_request().get_cmd_type();
            if matches!(
                cmd_type,
                AdminCmdType::BatchSplit | AdminCmdType::TransferLeader | AdminCmdType::CompactLog
            ) {
                match self.apply_raft_log(ctx, TraceContext::default(), req, index, term) {
                    Ok((cmd, result)) => {
                        self.handle_apply_result(ctx, cmd, &result, false);
                        return result;
                    }
                    Err(_) => {
                        error!(
                            "unexpected encryption pause for LogOnly admin command";
                            "tag" => self.tag(),
                            "index" => index,
                        );
                        return self.finish_skipped_log_only_entry(index, term, false);
                    }
                }
            }

            error!(
                "unsupported admin command committed to witness, skipping its data effect";
                "tag" => self.tag(),
                "index" => index,
                "command" => ?cmd_type,
            );
            let response = err_resp(
                Error::Other(box_err!(
                    "admin command {:?} is not supported by a LogOnly peer",
                    cmd_type
                )),
                term,
            );
            let cmd = Cmd::new(index, term, req, response);
            let result = ApplyResult::None;
            self.handle_apply_result(ctx, cmd, &result, false);
            return result;
        }

        // ChangeSet and ordinary KV entries have no witness-local data effect.
        // Preprocessing has already persisted any ShardMeta transition.
        let cmd = Cmd::new(index, term, req, RaftCmdResponse::default());
        let result = ApplyResult::None;
        self.handle_apply_result(ctx, cmd, &result, false);
        result
    }

    fn take_log_only_topology(&mut self, index: u64) -> Option<ExecResult> {
        let pending = self.pending_log_only_topology.as_mut()?;
        let result = pending.remove(&index);
        if pending.is_empty() {
            self.pending_log_only_topology = None;
        }
        result
    }

    fn finish_skipped_log_only_entry(
        &mut self,
        index: u64,
        term: u64,
        is_conf_change: bool,
    ) -> ApplyResult {
        self.apply_state = RaftApplyState::new(index, term);
        if let Some(cmd) = self.find_callback(index, term, is_conf_change) {
            notify_stale_req(term, cmd, "witness skipped a data entry");
        }
        ApplyResult::None
    }

    fn on_role_changed(&mut self, new_role: StateRole) {
        self.role = new_role;
        self.shard_pending_active = (!self.is_witness()).then_some((self.term, self.is_leader()));
    }

    fn set_shard_active(&self, ctx: &ApplyContext, active: bool) {
        debug_assert_eq!(self.is_leader(), active);
        let region_id = self.region.get_id();
        if active {
            if let Some((seq, shard_ver)) = self.last_scheduled_compaction() {
                let id_ver = kvengine::IdVer::new(region_id, shard_ver);
                ctx.engine.pause_compaction(id_ver, seq);
            }
        }
        ctx.engine.set_shard_active(region_id, active);
    }

    fn is_leader(&self) -> bool {
        self.role == StateRole::Leader
    }

    fn handle_apply(&mut self, ctx: &mut ApplyContext, apply: MsgApply) {
        if (apply.entries.is_empty() && apply.new_role.is_none())
            || self.pending_remove
            || self.stopped
        {
            return;
        }

        fail_point!("rfstore_on_handle_apply", |_| {});
        fail_point!("on_handle_apply_1003", self.peer.id == 1003, |_| {});
        fail_point!("on_handle_apply_2", self.peer.id == 2, |_| {});

        if self.paused_apply_queue.must_not_paused() {
            self.process_apply_msg(ctx, apply);
        } else if let Some(split_apply) = self.paused_apply_queue.push(apply) {
            self.process_apply_msg(ctx, split_apply);
        }
    }

    fn process_apply_msg(&mut self, ctx: &mut ApplyContext, mut apply: MsgApply) {
        self.metrics = ApplyMetrics::default();
        if !self.is_witness() {
            if let Some(meta) = apply.bucket_meta.clone() {
                let bucket_stats = new_bucket_write_stats(&meta);
                self.buckets = Some(BucketStat::new(meta, bucket_stats));
            }
        }
        self.term = apply.term;
        let trace_ctxs = apply
            .cbs
            .iter()
            .map(|cb| (cb.index, cb.trace_ctx.clone()))
            .collect();
        self.append_proposal(apply.cbs.drain(..));
        self.handle_raft_committed_entries(ctx, &mut apply, trace_ctxs);
        self.snap.take();
        if let Some(state) = apply.new_role {
            self.on_role_changed(state);
        }
        if let Some((pending_term, is_active)) = self.shard_pending_active {
            if self.apply_state.applied_index_term >= pending_term {
                self.set_shard_active(ctx, is_active);
                self.shard_pending_active = None;
            }
        }
        if self.pending_remove {
            self.destroy();
        }
    }

    fn resume_handle_apply(&mut self, ctx: &mut ApplyContext) {
        while let Some(apply) = self.paused_apply_queue.take_next() {
            self.process_apply_msg(ctx, apply);
        }
    }

    fn handle_apply_change_set(&mut self, ctx: &mut ApplyContext, cs: ChangeSet) {
        let change_set_tp = ChangeSetType::from_change_set(&cs.change_set);
        if !self.scheduled_change_sets.iter().any(|scheduled| {
            scheduled.sequence == cs.sequence && scheduled.change_set_type == change_set_tp
        }) {
            info!(
                "{} discard outdated change set {:?}",
                self.tag(),
                &cs.change_set
            );
            return;
        }
        self.prepared_change_sets.insert(cs.sequence, cs);
        self.apply_prepared_change_set(ctx);
    }

    fn apply_prepared_change_set(&mut self, ctx: &mut ApplyContext) {
        let mut exec_results = VecDeque::<ExecResult>::new();
        while let Some(cs) = self.take_prepared_change_set() {
            let seq = cs.sequence;
            let label = change_set_label(&cs.change_set);
            let region_id = cs.shard_id;
            let cs_pb = cs.change_set.clone();
            let notify_storage_class_transition = is_storage_class_change_set(&cs_pb);
            let result = if cs.has_snapshot() {
                PEER_WRITE_CMD_COUNTER.ingest_shard.inc();
                // The lock may already committed in the snapshot.
                // clear_caches to avoid memory leak.
                self.clear_caches();
                self.apply_state = RaftApplyState::from_snapshot(cs.get_snapshot());
                self.discard_prepared_txn_files_le(self.apply_state.applied_index);
                ctx.engine.ingest(cs, false)
            } else {
                PEER_WRITE_CMD_COUNTER.change_set.inc();
                ctx.engine.apply_change_set(&cs)
            };

            match result {
                Ok(()) => {
                    self.handle_apply_change_set_result(ctx, cs_pb, &mut exec_results);
                    if notify_storage_class_transition {
                        self.notify_storage_class_transition_applied(ctx, region_id);
                    }
                }
                Err(err) => warn!(
                    "{} failed to apply change set to kvengine, err {:?}, change set {:?}",
                    self.tag(),
                    err,
                    cs_pb
                ),
            }

            if self
                .paused_apply_queue
                .try_unpause(seq, &format!("{} {}", self.tag(), label))
            {
                if !exec_results.is_empty() {
                    ctx.finish_for(self, mem::take(&mut exec_results));
                }
                self.resume_handle_apply(ctx);
            }
        }
        if !exec_results.is_empty() {
            ctx.finish_for(self, exec_results);
        }
    }

    fn handle_apply_change_set_result(
        &mut self,
        ctx: &mut ApplyContext,
        cs: kvenginepb::ChangeSet,
        exec_results: &mut VecDeque<ExecResult>,
    ) {
        if cs.has_snapshot() {
            if !exec_results.is_empty() {
                ctx.finish_for(self, std::mem::take(exec_results));
            }

            let router = ctx.router.as_ref().unwrap();
            router.send(self.region_id(), PeerMsg::ApplySnapshotResult(cs));
        } else if cs.has_restore_shard() {
            debug_assert_eq!(self.region.get_region_epoch().get_version(), cs.shard_ver);
            // Applier encryption_key may be updated after branching with encryption
            // enabled.
            let snap = cs.get_restore_shard();
            self.encryption_state = encryption_state_from_shard_properties(
                snap.get_properties(),
                ctx.engine.get_encryption_key_manager(),
                &ctx.engine.get_master_key(),
                ApiV2::get_u32_keyspace_id_by_key(snap.get_outer_start()),
            );
            self.region.mut_region_epoch().set_version(cs.shard_ver + 1);
            exec_results.push_back(ExecResult::RestoreShard { cs });
        }
    }

    fn notify_storage_class_transition_applied(&self, ctx: &ApplyContext, region_id: u64) {
        let Some(schema_scheduler) = &ctx.schema_scheduler else {
            return;
        };
        if let Err(err) =
            schema_scheduler.schedule(SchemaTask::StorageClassTransitionApplied { region_id })
        {
            warn!(
                "{} failed to notify schema worker that storage class transition applied",
                self.tag();
                "region_id" => region_id,
                "err" => ?err,
            );
        }
    }

    fn take_prepared_change_set(&mut self) -> Option<ChangeSet> {
        if let Some(scheduled) = self.scheduled_change_sets.front().copied() {
            let sequence = scheduled.sequence;
            if let Some(paused_seq) = self
                .paused_apply_queue
                .change_set_blocked_by_pause_sequence(sequence)
            {
                debug!(
                    "{} prepared change set is hold by paused, sequence {}, paused_seq {}",
                    self.tag(),
                    sequence,
                    paused_seq,
                );
                return None;
            }

            if let Some(cs) = self.prepared_change_sets.remove(&sequence) {
                release_if_empty(&mut self.prepared_change_sets);
                self.scheduled_change_sets.pop_front();
                return Some(cs);
            }
        }
        None
    }

    fn clear_all_commands_as_stale(&mut self) {
        for mut apply in self.paused_apply_queue.drain(..) {
            for proposal in apply.cbs.drain(..) {
                notify_stale_req(self.term, proposal.cb, "reregistration");
            }
        }
        for cmd in self.pending_cmds.normals.drain(..) {
            notify_stale_req(self.term, cmd.cb, "reregistration");
        }
        if let Some(cmd) = self.pending_cmds.conf_change.take() {
            notify_stale_req(self.term, cmd.cb, "reregistration");
        }
    }

    /// Handles peer registration. When a peer is created, it will register an
    /// apply delegate.
    fn handle_registration(&mut self, reg: MsgRegistration) {
        info!(
            "re-register to applier";
            "tag" => self.tag(),
            "peer_id" => self.get_peer().get_id(),
            "term" => reg.term,
            "reg_region_id" => reg.region.get_id(),
        );
        assert_eq!(self.get_peer().get_id(), reg.peer.id);
        if self.apply_state.applied_index > reg.apply_state.applied_index {
            // A registration older than what this applier already produced
            // cannot be honoured: rewinding would silently re-apply or lose
            // entries. Refuse it instead of panicking on the apply worker, and
            // stop serving so the inconsistency is visible instead of silent.
            error!(
                "refusing stale applier registration";
                "tag" => self.tag(),
                "applier_applied" => self.apply_state.applied_index,
                "registration_applied" => reg.apply_state.applied_index,
                "registration_generation" => reg.apply_generation,
            );
            self.stopped = true;
            return;
        }
        self.term = reg.term;
        self.clear_all_commands_as_stale();
        *self = Applier::new_from_reg(reg);
    }

    pub(crate) fn destroy(&mut self) {
        let peer_id = self.get_peer().get_id();
        fail_point!("before_peer_destroy_1003", peer_id == 1003, |_| {});
        info!(
            "remove applier";
            "tag" => self.tag(),
            "peer_id" => peer_id,
        );
        self.stopped = true;
        self.lock_cache = HashMap::new();
        for mut apply in self.paused_apply_queue.drain(..) {
            for proposal in apply.cbs.drain(..) {
                notify_req_region_removed(self.region.get_id(), proposal.cb);
            }
        }
        for cmd in self.pending_cmds.normals.drain(..) {
            notify_req_region_removed(self.region.get_id(), cmd.cb);
        }
        if let Some(cmd) = self.pending_cmds.conf_change.take() {
            notify_req_region_removed(self.region.get_id(), cmd.cb);
        }

        self.pending_cmds.normals.clear();
        self.pending_cmds.normals.shrink_to_fit();
        self.prepared_txn_files.clear();
        self.pending_log_only_topology = None;
        let mut event = TraceEvent::default();
        if let Some(e) = self.trace.reset(ApplyMemoryTrace::default()) {
            event = event + e;
        }
        MEMTRACE_APPLYS.trace(event);
    }

    fn handle_unsafe_destroy(&mut self, ctx: &mut ApplyContext, region_id: u64) {
        assert_eq!(region_id, self.region.get_id());
        if !self.stopped {
            let mut results = VecDeque::new();
            results.push_back(ExecResult::UnsafeDestroy);
            self.destroy();
            ctx.finish_for(self, results);
        }
    }

    fn handle_prepare_change_set(
        &mut self,
        ctx: &mut ApplyContext,
        cs: kvenginepb::ChangeSet,
        encryption_state: EncryptionState,
        reload_snap: Option<kvenginepb::Snapshot>, /* The snap contains the current files that
                                                    * need to be reloaded. */
        prepare_type: FilePrepareType,
    ) {
        if cs.has_ingest_files() {
            self.paused_apply_queue
                .pause(cs.sequence, &format!("{} ingest", self.tag()));
        } else if cs.has_restore_shard() {
            self.handle_prepare_restore_shard(&cs);
        }
        let cs_tp = ChangeSetType::from_change_set(&cs);
        self.scheduled_change_sets.push_back(ScheduledChangeSet {
            sequence: cs.sequence,
            change_set_type: cs_tp,
        });
        let engine = ctx.engine.clone();
        let router = ctx.router.clone().unwrap();
        let is_leader = self.is_leader();
        let peer_id = self.id();
        spawn_anonymous_thread_with!(move || {
            let id = cs.shard_id;
            tikv_util::set_current_region(id);
            let res = engine.prepare_change_set(
                cs,
                PrepareOpts {
                    use_direct_io: !is_leader,
                    io_type: IoType::Replication,
                    prepare_type,
                    reload_snap,
                    encryption_state,
                    ..Default::default()
                },
            );
            router.send(id, PeerMsg::PrepareChangeSetResult(res, peer_id));
        });
    }

    fn mut_mem_table_state(&mut self, engine: &Engine) -> &mut MemTableState {
        let region_id = self.region_id();
        self.mem_table_state.get_or_insert_with(|| {
            let shard = engine.get_shard(region_id).unwrap();
            let max_mem_table_size = engine.opts.max_mem_table_size;
            let (size, unpersisted_props_size) = shard.get_writable_mem_table_state();
            MemTableState::new(size, unpersisted_props_size, max_mem_table_size)
        })
    }

    fn maybe_propose_switch_mem_table(&mut self, ctx: &mut ApplyContext, now: Instant) {
        if !self.is_leader() {
            return;
        }
        let tag = self.tag();
        let mem_state = self.mut_mem_table_state(&ctx.engine);
        if mem_state.need_switch(&tag, now) {
            let mut custom_builder = CustomBuilder::new();
            // Only set `mem_table_size` for backward compatibility.
            custom_builder.set_switch_mem_table(mem_state.mem_table_size);
            let mut req = self.new_raft_cmd_request();
            req.set_custom_request(custom_builder.build());
            ctx.router
                .as_ref()
                .unwrap()
                .send_command(req, TraceContext::default(), Callback::None);
            self.mut_mem_table_state(&ctx.engine).proposed_time = Some(now);

            STORE_PROPOSE_SWITCH_MEM_TABLE_COUNTER.inc();
        }
    }

    fn handle_maintenance(&mut self, ctx: &mut ApplyContext, region_id: u64) {
        assert_eq!(self.region_id(), region_id);
        self.lock_cache.shrink_to_fit();
        self.maybe_propose_switch_mem_table(ctx, Instant::now());
        self.maybe_resume_encryption_apply(ctx);
    }

    fn maybe_resume_encryption_apply(&mut self, ctx: &mut ApplyContext) {
        let Some(pause) = self.encryption_pause else {
            return;
        };
        // Success means the key for the paused entry is ready. Failure keeps
        // the queue paused until a later maintenance tick.
        if self
            .encryption_state
            .switch_if_header_mismatch_and_cache(pause.encryption_header)
            .is_err()
        {
            return;
        }
        if !self.paused_apply_queue.try_unpause_encryption(
            pause.raft_index,
            &format!("[CMEK] {} encryption", self.tag()),
        ) {
            return;
        }
        self.encryption_pause = None;
        self.resume_handle_apply(ctx);
        if self.encryption_pause.is_none() {
            self.apply_prepared_change_set(ctx);
        }
    }

    fn new_raft_cmd_request(&self) -> RaftCmdRequest {
        let mut req = RaftCmdRequest::default();
        let mut header = RaftRequestHeader::default();
        header.set_region_id(self.region_id());
        header.set_peer(self.peer.clone());
        header.set_region_epoch(self.region.get_region_epoch().clone());
        header.set_term(self.term);
        req.set_header(header);
        req
    }

    fn handle_prepare_commit_merge(
        &mut self,
        ctx: &mut ApplyContext,
        source: kvenginepb::ChangeSet,
        commit_index: u64,
    ) {
        if self.is_witness() {
            // The source's committed metadata is already owned by rfengine.
            // Preparing its files here would materialize user data on W.
            return;
        }
        self.maybe_pause_for_merge();
        let is_leader = self.is_leader();
        let engine = ctx.engine.clone();

        self.paused_apply_queue
            .pause(commit_index, &format!("{} commit merge", self.tag()));

        let region_id = self.region_id();
        let router = ctx.router.as_ref().unwrap().clone();
        let encryption_state = self.encryption_state.clone();
        spawn_anonymous_thread_with!(move || {
            tikv_util::set_current_region(source.shard_id);
            let res = engine.prepare_change_set(
                source,
                PrepareOpts {
                    use_direct_io: !is_leader,
                    io_type: IoType::Replication,
                    prepare_type: FilePrepareType::Local {
                        transit_from_ia: false,
                    }, // reset by snapshot
                    encryption_state,
                    ..Default::default()
                },
            );
            router.send(
                region_id,
                PeerMsg::PrepareCommitMergeResult(res, commit_index),
            );
        });
    }

    // When region split, the leader must have already initial flushed, but the
    // follower may not. To avoid the follower diverge too much from the leader,
    // we need to make sure the follower already initial flushed before apply
    // split.
    // TODO: Confirm that destroy range can be skipped or not.
    fn maybe_pause_for_split(&mut self) {
        for scheduled in &self.scheduled_change_sets {
            if scheduled.change_set_type.should_pause_for_split() {
                self.paused_apply_queue.pause(
                    scheduled.sequence,
                    &format!("{} {:?}", self.tag(), scheduled.change_set_type),
                );
            }
        }
        self.paused_apply_queue.sort_and_dedup_paused_seqs();
    }

    // For prepare & commit merge, we must wait for all change sets as any of them
    // may remove over bound data.
    fn maybe_pause_for_merge(&mut self) {
        if let Some(scheduled) = &self.scheduled_change_sets.back() {
            self.paused_apply_queue.pause(
                scheduled.sequence,
                &format!("{} {:?}", self.tag(), scheduled.change_set_type),
            );
            self.paused_apply_queue.sort_and_dedup_paused_seqs();
        }
    }

    fn last_scheduled_compaction(&self) -> Option<(u64 /* seq */, u64 /* shard_ver */)> {
        self.scheduled_change_sets
            .iter()
            .rev()
            .find_map(|scheduled| match scheduled.change_set_type {
                ChangeSetType::Compaction { shard_ver } => Some((scheduled.sequence, shard_ver)),
                _ => None,
            })
    }

    fn handle_resume_commit_merge(
        &mut self,
        ctx: &mut ApplyContext,
        source: ChangeSet,
        commit_index: u64,
    ) {
        // Resume commit merge would be stale after restore snapshot.
        if self.apply_state.applied_index >= commit_index {
            info!(
                "{} ignore stale resume commit merge, applied_index {}, commit_index {}",
                self.tag(),
                self.apply_state.applied_index,
                commit_index
            );
            return;
        }

        self.commit_merge_source_tables
            .insert(source.shard_id, source);

        if !self
            .paused_apply_queue
            .pick_unpause(commit_index, &format!("{} commit merge", self.tag()))
        {
            panic!(
                "{} commit merge unpause seq {} not found",
                self.tag(),
                commit_index
            )
        }
        self.resume_handle_apply(ctx);
        self.apply_prepared_change_set(ctx);
    }

    fn handle_prepare_rollback_merge(&mut self, ctx: &mut ApplyContext, initial_flush_seq: u64) {
        if self.is_witness() {
            return;
        }
        let shard = ctx.engine.get_shard(self.region_id()).unwrap();
        if shard.get_meta_sequence() < initial_flush_seq {
            // Wait for initial flush before apply rollback merge.
            self.paused_apply_queue
                .pause(initial_flush_seq, &format!("{} rollback merge", self.tag()));
        }
    }

    fn handle_prepare_txn_file(
        &mut self,
        ctx: &mut ApplyContext,
        txn_file_ref: TxnFileRef,
        entry_index: u64,
        encryption_state: EncryptionState,
    ) {
        let tag = self.tag();
        self.paused_apply_queue
            .pause(entry_index, &format!("{} txn file", tag));
        // Record GC protection before dispatching async preparation so
        // re-registration and destroy cleanup can always observe it.
        ctx.engine.track_unapplied_pending_files_txn_file(
            self.region_id(),
            entry_index,
            PendingFileType::TxnFile,
            txn_file_ref.get_chunk_ids().to_vec(),
        );
        let txn_chunk_manager = ctx.engine.get_txn_chunk_manager();
        let router = ctx.router.clone().unwrap();
        let region_id = self.region_id();
        let peer_id = self.id();
        let apply_generation = self.apply_generation;
        // Only Full's existing background preparation may scan content for a
        // flush-debt quote. W keeps metadata/log-only behavior and never gains
        // txn-file IO through this cache.
        let prepare_flush_summary = !self.is_witness()
            && self
                .region
                .get_peers()
                .iter()
                .any(|peer| peer.get_is_witness());
        let worker_pool = txn_chunk_manager.worker_pool().clone();
        let start = Instant::now();
        worker_pool.spawn_blocking(move || {
            tikv_util::set_current_region(region_id);
            PREPARE_TASK_WAIT_TIME_HISTOGRAM
                .with_label_values(&["txn"])
                .observe(duration_to_sec(start.saturating_elapsed()));
            fail_point!("before_prepare_txn_file_worker", |_| {});
            if let Err(err) = txn_chunk_manager
                .prepare_txn_chunks(
                    txn_file_ref.chunk_ids.clone(),
                    encryption_state.clone(),
                    IoType::Replication,
                )
            {
                // We can't handle the error here, just panic.
                panic!(
                    "{} failed to prepare txn chunks, err {:?}, txn_file_ref {:?}, entry_index {}",
                    tag, err, txn_file_ref, entry_index
                );
            }
            let txn_file = txn_chunk_manager
                .load_txn_file_from_ref(
                    region_id,
                    txn_file_ref.shard_ver,
                    &txn_file_ref,
                    true,
                    encryption_state,
                    IoType::Replication,
                )
                .unwrap_or_else(|err| {
                    panic!(
                        "{} failed to load txn file from ref, err {:?}, txn_file_ref {:?}, entry_index {}",
                        tag, err, txn_file_ref, entry_index
                    )
                });
            if prepare_flush_summary {
                if let Err(err) = txn_file.prepare_flush_summary() {
                    // Do not publish a partial/zero quote or change ordinary
                    // data apply. Admission remains Unknown on this file.
                    warn!("txn-file flush summary is unavailable";
                        "tag" => %tag, "entry_index" => entry_index, "error" => ?err);
                }
            }
            fail_point!("after_load_local_txn_files");
            router.send(
                region_id,
                PeerMsg::PrepareTxnFileResult {
                    entry_index,
                    peer_id,
                    apply_generation,
                    txn_file,
                },
            );
        });
    }

    fn handle_resume_txn_file(
        &mut self,
        ctx: &mut ApplyContext,
        commit_index: u64,
        apply_generation: u64,
        txn_file: TxnFile,
    ) {
        if apply_generation != self.apply_generation {
            info!(
                "ignore stale resume txn file from old applier generation";
                "tag" => %self.tag(),
                "region_id" => self.region_id(),
                "peer_id" => self.id(),
                "commit_index" => commit_index,
                "result_generation" => apply_generation,
                "current_generation" => self.apply_generation,
            );
            return;
        }

        // Resume txn file would be stale after restore snapshot.
        if self.apply_state.applied_index >= commit_index {
            info!(
                "{} ignore stale resume txn file, applied_index {}, commit_index {}",
                self.tag(),
                self.apply_state.applied_index,
                commit_index
            );
            self.discard_prepared_txn_files_le(commit_index);
            return;
        }

        self.prepared_txn_files.insert(commit_index, txn_file);
        if !self
            .paused_apply_queue
            .pick_unpause(commit_index, &format!("{} txn file", self.tag()))
        {
            panic!(
                "{} txn file unpause seq {} not found",
                self.tag(),
                commit_index
            )
        }
        self.resume_handle_apply(ctx);
        self.apply_prepared_change_set(ctx);
    }

    fn handle_change(
        &mut self,
        ctx: &mut ApplyContext,
        cmd: ChangeObserver,
        region_epoch: metapb::RegionEpoch,
        cb: Callback,
    ) {
        if self.is_witness() {
            cb.invoke_with_response(cmd_resp::new_error(Error::NotLeader(
                self.region_id(),
                None,
            )));
            return;
        }
        let ChangeObserver { region_id, ty } = cmd;

        let is_stale_cmd = match ty {
            ObserverType::Cdc(ObserveHandle { id, .. }) => self.observe_info.cdc_id.id > id,
            ObserverType::Rts(ObserveHandle { id, .. }) => self.observe_info.rts_id.id > id,
            ObserverType::Pitr(ObserveHandle { id, .. }) => self.observe_info.pitr_id.id > id,
        };
        if is_stale_cmd {
            notify_stale_req_with_msg(
                self.term,
                format!(
                    "stale observe id {:?}, current id: {:?}",
                    ty.handle().id,
                    self.observe_info.pitr_id.id
                ),
                cb,
            );
            return;
        }

        assert_eq!(self.region_id(), region_id);
        let resp = match compare_region_epoch(
            &region_epoch,
            &self.region,
            false, // check_conf_ver
            true,  // check_ver
            true,  // include_region
        )
        .and_then(|_| {
            let shard = ctx
                .engine
                .get_shard(region_id)
                .ok_or(Error::KvEngineError(kvengine::Error::ShardNotFound))?;
            shard.try_new_snap_access().map_err(Error::from)
        }) {
            Ok(s) => ReadResponse {
                response: Default::default(),
                snapshot: Some(RegionSnapshot::from_snapshot(
                    s,
                    ctx.engine.get_value_cache(),
                    Some(Arc::new(self.region.clone())),
                )),
                txn_extra_op: TxnExtraOp::Noop,
            },
            Err(e) => {
                // Return error if epoch not match
                cb.invoke_read(ReadResponse {
                    response: cmd_resp::new_error(e),
                    snapshot: None,
                    txn_extra_op: TxnExtraOp::Noop,
                });
                return;
            }
        };

        match ty {
            ObserverType::Cdc(id) => {
                self.observe_info.cdc_id = id;
            }
            ObserverType::Rts(id) => {
                self.observe_info.rts_id = id;
            }
            ObserverType::Pitr(id) => {
                self.observe_info.pitr_id = id;
            }
        }
        cb.invoke_read(resp);
    }

    pub(crate) fn handle_msg(&mut self, ctx: &mut ApplyContext, msg: ApplyMsg) {
        if self.stopped {
            info!("{} skip apply msg {:?}", self.tag(), msg);
            return;
        }

        match msg {
            ApplyMsg::Apply { start, apply } => {
                let apply_wait = start.saturating_elapsed();
                ctx.apply_wait.observe(apply_wait.as_secs_f64());
                for tracker in apply
                    .cbs
                    .iter()
                    .flat_map(|p| p.cb.write_trackers())
                    .flat_map(|ts| ts.as_tracker_token())
                {
                    GLOBAL_TRACKERS.with_tracker(tracker, |t| {
                        t.metrics.apply_wait_nanos = apply_wait.as_nanos() as u64;
                    });
                }
                self.handle_apply(ctx, apply);
            }
            ApplyMsg::Registration(reg) => {
                self.handle_registration(reg);
            }
            ApplyMsg::UnsafeDestroy { region_id } => {
                self.handle_unsafe_destroy(ctx, region_id);
            }
            ApplyMsg::PendingSplit(pending_split) => {
                self.pending_split
                    .insert(pending_split.cs.sequence, pending_split);
                self.maybe_pause_for_split();
            }
            ApplyMsg::PrepareChangeSet {
                cs,
                encryption_state,
                reload_snap,
                prepare_type,
            } => {
                self.handle_prepare_change_set(
                    ctx,
                    cs,
                    encryption_state,
                    reload_snap,
                    prepare_type,
                );
            }
            ApplyMsg::FinishLogOnlySnapshot(cs) => {
                debug_assert!(self.peer.get_is_witness());
                debug_assert!(cs.has_snapshot());
                self.clear_caches();
                self.apply_state = RaftApplyState::from_snapshot(cs.get_snapshot());
                let router = ctx.router.as_ref().unwrap();
                router.send(self.region_id(), PeerMsg::ApplySnapshotResult(cs));
            }
            ApplyMsg::ApplyChangeSet(cs) => {
                self.handle_apply_change_set(ctx, cs);
            }
            ApplyMsg::Maintenance { region_id } => {
                self.handle_maintenance(ctx, region_id);
            }
            ApplyMsg::LogOnlyTopology { index, result } => {
                debug_assert!(self.is_witness());
                if index > self.apply_state.applied_index {
                    self.pending_log_only_topology
                        .get_or_insert_with(Default::default)
                        .insert(index, result);
                }
            }
            ApplyMsg::PrepareMerge => {
                if !self.is_witness() {
                    self.maybe_pause_for_merge();
                }
            }
            ApplyMsg::PrepareCommitMerge {
                source,
                commit_index,
            } => {
                self.handle_prepare_commit_merge(ctx, source, commit_index);
            }
            ApplyMsg::ResumeCommitMerge {
                source,
                commit_index,
            } => {
                self.handle_resume_commit_merge(ctx, source, commit_index);
            }
            ApplyMsg::PrepareRollbackMerge(initial_flush_seq) => {
                self.handle_prepare_rollback_merge(ctx, initial_flush_seq);
            }
            ApplyMsg::PrepareTxnFile {
                txn_file_ref,
                commit_index,
                encryption_state,
            } => {
                self.handle_prepare_txn_file(ctx, txn_file_ref, commit_index, encryption_state);
            }
            ApplyMsg::ResumeTxnFile {
                commit_index,
                apply_generation,
                txn_file,
            } => {
                self.handle_resume_txn_file(ctx, commit_index, apply_generation, txn_file);
            }
            ApplyMsg::TriggerRefreshShardStates => {
                self.trigger_refresh_shard_states(ctx);
            }
            ApplyMsg::Change {
                cmd,
                region_epoch,
                cb,
            } => {
                self.handle_change(ctx, cmd, region_epoch, cb);
            }
        }
        self.update_lock_cache_metrics();
    }

    fn trigger_trim_over_bound(
        &self,
        parameter: TrimOverBoundParameter,
        wb: &mut kvengine::WriteBatch,
        engine: &Engine,
        router: Option<&RaftRouter>,
    ) {
        info!(
            "{} apply trigger_trim_over_bound: {:?}",
            self.tag(),
            parameter
        );

        let shard_id = self.region.get_id();
        if parameter.is_for_shard(shard_id) {
            let shard = engine.get_shard(shard_id).unwrap();
            if !shard.get_trim_over_bound() && shard.has_over_bound_data() {
                wb.set_property(TRIM_OVER_BOUND, TRIM_OVER_BOUND_ENABLE);
            }
        }

        match (parameter.target_shard, router) {
            (Some(target), Some(router)) if target.id != shard_id => {
                if let Some(target_shard) = engine.get_shard(target.id) {
                    if !target_shard.get_trim_over_bound() && target_shard.has_over_bound_data() {
                        info!(
                            "{} send trigger_trim_over_bound to {:?}",
                            self.tag(),
                            target
                        );
                        router.send(
                            target.id,
                            PeerMsg::CasualMessage(CasualMessage::TriggerTrimOverBound(parameter)),
                        );
                    }
                };
            }
            _ => {}
        }
    }

    fn trigger_refresh_shard_states(&self, ctx: &mut ApplyContext) {
        info!("{} apply trigger_refresh_shard_states", self.tag());
        let engine = &ctx.engine;
        let Some(shard) = engine.get_shard(self.region_id()) else {
            return;
        };
        engine.refresh_shard_states(&shard);
    }

    /// Sequence of applying:
    ///
    /// 1. Preprocess restore shard
    /// 2. Prepare restore shard, pause applying of custom logs (until seq of
    ///    restore shard)
    /// 3. Apply custom logs before seq of restore shard
    /// 4. Apply restore shard, resume applying of custom logs
    /// 5. Apply custom logs after seq of restore shard
    ///
    /// Without the pause, `apply_restore_shard` would clear the mem-table on
    /// different apply index with other peer, and lead to data inconsistency.
    fn handle_prepare_restore_shard(&mut self, cs: &kvenginepb::ChangeSet) {
        // Invalidate caches, otherwise they would be inconsistent with restored data.
        self.clear_caches();

        // Will resume after `apply_restore_shard`. See `apply_prepared_change_set`.
        self.paused_apply_queue
            .pause(cs.sequence, &format!("{} restore_shard", self.tag()));
    }

    pub(crate) fn update_memory_trace(&mut self, event: &mut TraceEvent) {
        let pending_cmds = self.pending_cmds.approximate_heap_size();
        let task = ApplyMemoryTrace { pending_cmds };

        if let Some(e) = self.trace.reset(task) {
            *event = *event + e;
        }
        MEMTRACE_APPLYS.trace(*event);
    }
}

pub(crate) fn is_property_change_set(cs: &kvenginepb::ChangeSet) -> bool {
    !cs.get_property_key().is_empty()
        && !cs.has_destroy_range()
        && !cs.has_truncate_ts()
        && !cs.has_trim_over_bound()
        && !cs.has_update_schema_meta()
}

// Used in recover. These change sets have side effect of switch mem-table.
pub(crate) fn is_change_set_affect_mem_table(cs: &kvenginepb::ChangeSet) -> bool {
    is_property_change_set(cs)
}

struct MemTableState {
    mem_table_size: u64,
    unpersisted_props_size: usize,
    max_mem_table_size: u64,
    init_time: Instant,
    last_switch_time: Option<Instant>,
    proposed_time: Option<Instant>,
}

const BYTES_MB: u64 = 1024 * 1024;

// 128MB mem-table flush at 10 seconds.
// 32MB mem-table flush at 40 seconds.
// 4MB mem-table flush at 320 seconds.
// 1MB mem-table flush at 1280 seconds.
// 256KB mem-table flush at 5120 seconds.
// 64KB mem-table flush at 20480 seconds.
const STANDARD_MEMORY_SIZE_DURATION: u64 = 128 * BYTES_MB * 10;

const MAX_SWITCH_SECONDS: u64 = 24 * 60 * 60;
const MAX_JITTER_SECONDS: u64 = 4096;
const PROPOSE_SWITCH_TIMEOUT: Duration = Duration::from_secs(10);

impl MemTableState {
    fn new(mem_table_size: u64, unpersisted_props_size: usize, max_mem_table_size: u64) -> Self {
        Self {
            mem_table_size,
            unpersisted_props_size,
            max_mem_table_size,
            init_time: Instant::now(),
            last_switch_time: None,
            proposed_time: None,
        }
    }

    fn update(&mut self, mem_table_size: u64, unpersisted_props_size: usize) {
        self.mem_table_size = mem_table_size;
        self.unpersisted_props_size = unpersisted_props_size;
    }

    fn need_switch(&self, tag: &PeerTag, now: Instant) -> bool {
        let total_size = self.mem_table_size + self.unpersisted_props_size as u64;
        if total_size == 0 {
            return false;
        }
        if let Some(proposed_time) = self.proposed_time {
            if now.saturating_duration_since(proposed_time) < PROPOSE_SWITCH_TIMEOUT {
                return false;
            }
            // The proposal maybe failed for some reason, propose again.
            warn!("{} propose switch mem-table expired, propose again", tag);
        }
        if cfg!(debug_assertions) && self.max_mem_table_size < BYTES_MB {
            // running in test mode, use probability algorithm to switch for better
            // coverage.
            let size_ratio = total_size as f64 / self.max_mem_table_size as f64;
            return size_ratio > 0.75 && rand::thread_rng().gen_bool(0.1);
        }
        // Avoid too many mem-tables flush at the same time.
        let jitter_seconds = total_size % MAX_JITTER_SECONDS;
        // We don't need to propose on hard limit, it is handled by the engine.
        let duration_secs_to_switch = min(
            STANDARD_MEMORY_SIZE_DURATION / total_size,
            MAX_SWITCH_SECONDS + jitter_seconds,
        );
        self.get_duration_since_last_switch(now).as_secs() > duration_secs_to_switch
    }

    fn get_duration_since_last_switch(&self, now: Instant) -> Duration {
        self.last_switch_time
            .map(|time| now.saturating_duration_since(time))
            .unwrap_or_else(|| now.saturating_duration_since(self.init_time))
    }

    fn set_switch_time(&mut self, t: Instant) {
        self.last_switch_time = Some(t);
        self.proposed_time = None;
    }
}

pub fn get_peer_idx_by_store_id(region: &metapb::Region, store_id: u64) -> usize {
    let mut peer_idx = region.peers.len();
    for (i, peer) in region.peers.iter().enumerate() {
        if peer.store_id == store_id {
            peer_idx = i;
            break;
        }
    }
    peer_idx
}

pub fn get_peer_id_by_store_id(region: &metapb::Region, store_id: u64) -> Option<u64> {
    region
        .peers
        .iter()
        .find(|x| x.store_id == store_id)
        .map(|x| x.id)
}

pub fn get_peer_idx_by_peer_id(region: &metapb::Region, peer_id: u64) -> usize {
    let mut peer_idx = region.peers.len();
    for (i, peer) in region.peers.iter().enumerate() {
        if peer.get_id() == peer_id {
            peer_idx = i;
            break;
        }
    }
    peer_idx
}

pub fn is_conf_change_cmd(msg: &RaftCmdRequest) -> bool {
    if !msg.has_admin_request() {
        return false;
    }
    let req = msg.get_admin_request();
    req.has_change_peer() || req.has_change_peer_v2()
}

pub(crate) fn split_gen_new_region_metas(
    store_id: u64,
    old_region: &metapb::Region,
    splits: &BatchSplitRequest,
) -> Result<Vec<metapb::Region>> {
    let requests = splits.get_requests();
    if requests.is_empty() {
        return Err(box_err!("missing split key"));
    }
    let new_region_cnt = requests.len();
    let tag = PeerTag::new(store_id, RegionIdVer::from_region(old_region));

    let mut keys = Vec::with_capacity(new_region_cnt + 1);
    keys.push(old_region.start_key.clone());
    for request in requests {
        let split_key = &request.split_key;
        if split_key.is_empty() {
            return Err(box_err!("missing split key"));
        }
        if split_key <= keys.last().unwrap() {
            return Err(box_err!(
                "invalid split requests {:?}, old region {} start_key {:?}, end_key {:?}",
                splits,
                tag,
                old_region.start_key.clone(),
                old_region.end_key.clone()
            ));
        }
        if request.new_peer_ids.len() != old_region.peers.len() {
            return Err(box_err!(
                "invalid new id peer count need {} but got {}",
                old_region.peers.len(),
                request.new_peer_ids.len()
            ));
        }
        keys.push(split_key.clone());
    }
    let end_key = &old_region.end_key;
    if !end_key.is_empty() && end_key <= keys.last().unwrap() {
        return Err(box_err!("invalid split requests {:?}", splits));
    }
    keys.push(end_key.clone());

    let mut derived = old_region.clone();
    let mut new_regions = Vec::with_capacity(new_region_cnt + 1);
    let old_version = old_region.get_region_epoch().get_version();
    info!("split region"; "region" => tag);
    derived
        .mut_region_epoch()
        .set_version(old_version + new_region_cnt as u64);

    // Note that the split requests only contain ids for new regions, so we need
    // to handle new regions and old region separately.
    for (i, req) in requests.iter().enumerate() {
        let mut new_region = metapb::Region::new();
        new_region.set_id(req.new_region_id);
        new_region.set_region_epoch(derived.get_region_epoch().clone());
        new_region.set_start_key(keys[i].clone());
        new_region.set_end_key(keys[i + 1].clone());
        for j in 0..derived.peers.len() {
            let mut new_peer = metapb::Peer::new();
            new_peer.set_id(req.new_peer_ids[j]);
            new_peer.set_store_id(derived.peers[j].get_store_id());
            new_peer.set_role(derived.peers[j].get_role());
            new_peer.set_is_witness(derived.peers[j].get_is_witness());
            new_region.mut_peers().push(new_peer);
        }
        new_regions.push(new_region);
    }
    derived.start_key = keys[keys.len() - 2].clone();
    new_regions.push(derived);
    Ok(new_regions)
}

pub(crate) fn build_split_pb(
    region_id: u64,
    new_regions: &Vec<metapb::Region>,
    term: u64,
    header: &RaftRequestHeader,
    parent_encryption_key: Option<Bytes>,
    parent_encryption_meta: Option<Bytes>,
    properties_helper: &PropertiesHelper,
) -> kvenginepb::Split {
    let mut split = kvenginepb::Split::new();
    let mut keyspace_encryption_keys = HashMap::new();
    let mut keyspace_encryption_metas = HashMap::new();
    let flag_data = header.get_flag_data();
    if !flag_data.is_empty() {
        let mut flag_reader = flag_data;
        match flag_reader.get_u64() {
            SPLIT_FLAG_ENCRYPTION_KEYS => {
                keyspace_encryption_keys = decode_split_flag_encryption_keys(flag_data);
            }
            SPLIT_FLAG_ENCRYPTION_METAS => {
                keyspace_encryption_metas = decode_split_flag_encryption_metas(flag_data);
            }
            flag => {
                panic!(
                    "unexpected split encryption flag {} for region {}",
                    flag, region_id
                );
            }
        }
    }
    for new_region in new_regions {
        let raw_start = raw_start_key(new_region);
        let raw_end = raw_end_key(new_region);

        let mut props = kvenginepb::Properties::new();
        props.set_shard_id(new_region.get_id());
        props.mut_keys().push(TERM_KEY.to_string());
        if new_region.get_id() == region_id {
            props.mut_values().push(term.to_le_bytes().to_vec());
        } else {
            props
                .mut_values()
                .push(RAFT_INIT_LOG_TERM.to_le_bytes().to_vec());
        }

        if let Some(encryption_meta) = parent_encryption_meta.as_ref() {
            props.mut_keys().push(ENCRYPTION_META_KEY.to_string());
            props.mut_values().push(encryption_meta.to_vec());
        } else if let Some(encryption_key) = parent_encryption_key.as_ref() {
            props.mut_keys().push(ENCRYPTION_KEY.to_string());
            props.mut_values().push(encryption_key.to_vec());
        } else if is_whole_keyspace_range(&raw_start, &raw_end) {
            let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(&raw_start).unwrap_or_default();
            if let Some(encryption_meta) = keyspace_encryption_metas.remove(&keyspace_id) {
                props.mut_keys().push(ENCRYPTION_META_KEY.to_string());
                props
                    .mut_values()
                    .push(encryption_meta.write_to_bytes().unwrap());
            } else if let Some(encryption_key) = keyspace_encryption_keys.remove(&keyspace_id) {
                props.mut_keys().push(ENCRYPTION_KEY.to_string());
                props.mut_values().push(encryption_key);
            }
        }
        properties_helper.split_to_properties(&raw_start, &raw_end, &mut props);

        split.mut_new_shards().push(props);
    }
    for new_region in &new_regions[1..] {
        split.mut_keys().push(raw_start_key(new_region));
    }
    split
}

pub(crate) fn parse_conf_change_cmd(
    entry: &eraftpb::Entry,
    tag: PeerTag,
) -> (RaftCmdRequest, ConfChangeV2) {
    let (index, _) = (entry.get_index(), entry.get_term());
    let conf_change: ConfChangeV2 = match entry.get_entry_type() {
        EntryType::EntryConfChange => {
            let conf_change: ConfChange = parse_data_at(entry.get_data(), index, tag);
            use raft_proto::ConfChangeI;
            conf_change.into_v2()
        }
        EntryType::EntryConfChangeV2 => parse_data_at(entry.get_data(), index, tag),
        _ => unreachable!(),
    };
    let cmd = parse_data_at(conf_change.get_context(), index, tag);
    (cmd, conf_change)
}

pub(crate) fn region_apply_conf_change(
    old_region: &Region,
    changes: &[ChangePeerRequest],
    peer_id: u64,
    tag: PeerTag,
    record_metrics: bool,
) -> Result<Region> {
    let kind = ConfChangeKind::confchange_kind(changes.len());
    let mut region = old_region.clone();
    if kind == ConfChangeKind::LeaveJoint {
        let mut change_num = 0;
        for peer in region.mut_peers().iter_mut() {
            match peer.get_role() {
                PeerRole::IncomingVoter => peer.set_role(PeerRole::Voter),
                PeerRole::DemotingVoter => peer.set_role(PeerRole::Learner),
                _ => continue,
            }
            change_num += 1;
        }
        if change_num == 0 {
            panic!(
                "{} can't leave a non-joint config, region: {:?}",
                tag, old_region
            );
        }
        let conf_ver = region.get_region_epoch().get_conf_ver() + change_num;
        region.mut_region_epoch().set_conf_ver(conf_ver);
        return Ok(region);
    }
    for cp in changes.iter() {
        let (change_type, peer) = (cp.get_change_type(), cp.get_peer());
        let store_id = peer.get_store_id();

        if record_metrics {
            confchange_cmd_metric::inc_all(change_type);
        }

        if let Some(exist_peer) = find_peer(&region, store_id) {
            let r = exist_peer.get_role();
            if r == PeerRole::IncomingVoter || r == PeerRole::DemotingVoter {
                panic!(
                    "{} can't apply confchange because configuration is still in joint state, confchange: {:?}, region: {:?}",
                    tag, cp, old_region
                );
            }
        }
        match (find_peer_mut(&mut region, store_id), change_type) {
            (None, ConfChangeType::AddNode) => {
                let mut peer = peer.clone();
                match kind {
                    ConfChangeKind::Simple => peer.set_role(PeerRole::Voter),
                    ConfChangeKind::EnterJoint => peer.set_role(PeerRole::IncomingVoter),
                    _ => unreachable!(),
                }
                region.mut_peers().push(peer);
            }
            (None, ConfChangeType::AddLearnerNode) => {
                let mut peer = peer.clone();
                peer.set_role(PeerRole::Learner);
                region.mut_peers().push(peer);
            }
            (None, ConfChangeType::RemoveNode) => {
                error!(
                    "remove missing peer";
                    "tag" => tag,
                    "peer_id" => peer_id,
                    "peer" => ?peer,
                    "region" => ?old_region,
                );
                return Err(box_err!(
                    "remove missing peer {:?} from region {:?}",
                    peer,
                    old_region
                ));
            }
            // Add node
            (Some(exist_peer), ConfChangeType::AddNode)
            | (Some(exist_peer), ConfChangeType::AddLearnerNode) => {
                let (role, exist_id, incoming_id) =
                    (exist_peer.get_role(), exist_peer.get_id(), peer.get_id());

                if exist_id != incoming_id // Add peer with different id to the same store
                    // The peer is already the requested role
                    || (role, change_type) == (PeerRole::Voter, ConfChangeType::AddNode)
                    || (role, change_type) == (PeerRole::Learner, ConfChangeType::AddLearnerNode)
                {
                    error!(
                        "can't add duplicated peer";
                        "tag" => tag,
                        "peer_id" => peer_id,
                        "peer" => ?peer,
                        "exist peer" => ?exist_peer,
                        "confchnage type" => ?change_type,
                        "region" => ?old_region
                    );
                    return Err(box_err!(
                        "can't add duplicated peer {:?} to region {:?}, duplicated with exist peer {:?}",
                        peer,
                        old_region,
                        exist_peer
                    ));
                }
                match (role, change_type) {
                    (PeerRole::Voter, ConfChangeType::AddLearnerNode) => match kind {
                        ConfChangeKind::Simple => exist_peer.set_role(PeerRole::Learner),
                        ConfChangeKind::EnterJoint => exist_peer.set_role(PeerRole::DemotingVoter),
                        _ => unreachable!(),
                    },
                    (PeerRole::Learner, ConfChangeType::AddNode) => match kind {
                        ConfChangeKind::Simple => exist_peer.set_role(PeerRole::Voter),
                        ConfChangeKind::EnterJoint => exist_peer.set_role(PeerRole::IncomingVoter),
                        _ => unreachable!(),
                    },
                    _ => unreachable!(),
                }
            }
            // Remove node
            (Some(exist_peer), ConfChangeType::RemoveNode) => {
                if kind == ConfChangeKind::EnterJoint && exist_peer.get_role() == PeerRole::Voter {
                    error!(
                        "can't remove voter directly";
                        "tag" => tag,
                        "peer_id" => peer_id,
                        "peer" => ?peer,
                        "region" => ?old_region
                    );
                    return Err(box_err!(
                        "can not remove voter {:?} directly from region {:?}",
                        peer,
                        old_region
                    ));
                }
                match remove_peer(&mut region, store_id) {
                    Some(p) => {
                        if &p != peer {
                            error!(
                                "ignore remove unmatched peer";
                                "tag" => tag,
                                "peer_id" => peer_id,
                                "expect_peer" => ?peer,
                                "get_peeer" => ?p
                            );
                            return Err(box_err!(
                                "remove unmatched peer: expect: {:?}, get {:?}, ignore",
                                peer,
                                p
                            ));
                        }
                    }
                    None => unreachable!(),
                }
            }
        }
        if record_metrics {
            confchange_cmd_metric::inc_success(change_type);
        }
    }
    let conf_ver = region.get_region_epoch().get_conf_ver() + changes.len() as u64;
    region.mut_region_epoch().set_conf_ver(conf_ver);
    Ok(region)
}

pub use kvengine::shard::TERM_KEY;
use trace_event::types::TraceContext;

pub trait ApplyObserver: Send {
    fn on_apply(&mut self, region_id: u64, region_version: u64, log_index: u64, wb: &WriteBatch);

    fn on_apply_admin(
        &mut self,
        region_id: u64,
        region_version: u64,
        log_index: u64,
        admin: &AdminRequest,
    );

    fn flush(&mut self);

    fn flush_region(&mut self, region_id: u64);
}

pub struct ApplyContext {
    pub(crate) engine: kvengine::Engine,
    pub(crate) router: Option<RaftRouter>, // None in recover mode.
    pub(crate) schema_scheduler: Option<Scheduler<SchemaTask>>,
    pub exec_log_index: u64,
    pub(crate) exec_log_term: u64,
    // NOTE: `wb` must be `reset` before use.
    // Use `RefCell` to work around the borrow check.
    wb: RefCell<WriteBatch>,
    pub(crate) apply_wait: LocalHistogram,
    pub(crate) apply_time: LocalHistogram,
    pub(crate) fut_handle_batch_count: LocalHistogram,
    pub(crate) future_exec_dur: LocalHistogram,
    // a counter used for flushing local metrics.
    pub(crate) handle_counter: u64,
    pub(crate) observer: Option<Box<dyn ApplyObserver>>,
    pub(crate) coprocessor_host: Option<CoprocessorHost>,
    pub(crate) cmd_batch: Vec<CmdBatch>,
    // Pass-local CDC fence state, drained and reset at the committed-entry tail
    // before this worker context can be reused by another region.
    defer_callbacks_for_cdc: bool,
    deferred_cbs: Vec<DeferredCallback>,
    deferred_cbs_duration: LocalHistogram,
}

impl ApplyContext {
    pub fn new(
        engine: kvengine::Engine,
        router: Option<RaftRouter>,
        schema_scheduler: Option<Scheduler<SchemaTask>>,
        coprocessor_host: Option<CoprocessorHost>,
    ) -> Self {
        Self {
            engine,
            router,
            schema_scheduler,
            exec_log_index: Default::default(),
            exec_log_term: Default::default(),
            wb: RefCell::new(WriteBatch::default()),
            apply_wait: APPLY_TASK_WAIT_TIME_HISTOGRAM.local(),
            apply_time: APPLY_TIME_HISTOGRAM.local(),
            fut_handle_batch_count: APPLY_HANDLE_BATCH_COUNT_HISTOGRAM.local(),
            future_exec_dur: APPLY_POLL_DURATION_HISTOGRAM.local(),
            handle_counter: 0,
            observer: None,
            coprocessor_host,
            cmd_batch: vec![],
            defer_callbacks_for_cdc: false,
            deferred_cbs: vec![],
            deferred_cbs_duration: APPLY_CDC_DEFERRED_CALLBACK_DURATION_HISTOGRAM.local(),
        }
    }

    pub fn set_apply_observer(&mut self, observer: Box<dyn ApplyObserver>) {
        self.observer = Some(observer);
    }

    pub fn take_apply_observer(&mut self) -> Option<Box<dyn ApplyObserver>> {
        self.observer.take()
    }

    pub fn flush_observer(&mut self) {
        if let Some(observer) = &mut self.observer {
            observer.flush();
        }
    }

    pub fn flush_observer_region(&mut self, region_id: u64) {
        if let Some(observer) = &mut self.observer {
            observer.flush_region(region_id);
        }
    }

    pub(crate) fn get_engine_wb(&self, region_id: u64) -> RefMut<'_, WriteBatch> {
        let mut wb = self.wb.borrow_mut();
        wb.reset(region_id);
        wb
    }

    pub(crate) fn finish_for(&self, applier: &mut Applier, results: VecDeque<ExecResult>) {
        if let Some(router) = &self.router {
            let apply_res = MsgApplyResult {
                peer_id: applier.id(),
                apply_generation: applier.apply_generation,
                results,
                apply_state: applier.apply_state,
                metrics: applier.metrics.clone(),
                bucket_stat: applier.buckets.take().map(Box::new),
                encryption_paused_index: applier.encryption_paused_index(),
            };
            let region_id = applier.region.get_id();
            let msg = Box::new(PeerMsg::ApplyResult(apply_res));
            if let Err(err) = router.peer_sender.force_send((region_id, msg)) {
                warn!("send apply result error {:?}", err);
            }
        }
    }

    pub(crate) fn maybe_flush_metrics(&mut self) {
        const METRICS_FLUSH_INTERVAL: u64 = 128;
        self.handle_counter += 1;
        if self.handle_counter >= METRICS_FLUSH_INTERVAL {
            self.handle_counter = 0;
            self.apply_wait.flush();
            self.apply_time.flush();
            self.fut_handle_batch_count.flush();
            self.future_exec_dur.flush();
            self.deferred_cbs_duration.flush();
        }
    }
}

#[derive(Default, Clone, Debug, PartialEq)]
pub struct ApplyMetrics {
    pub approximate_size: u64,
    pub written_bytes: u64,
    pub written_keys: u64,
    pub lock_cf_written_bytes: u64,
}

#[derive(Default)]
pub(crate) struct PausedApplyQueue {
    queue: VecDeque<MsgApply>,
    paused_sequences: Vec<u64>,
    encryption_pause_seq: Option<u64>,
}

impl PausedApplyQueue {
    /// Note that if `must_not_paused` is false, there would be part of entries
    /// can be applied.
    pub fn must_not_paused(&self) -> bool {
        let not_paused = self.effective_pause_seq().is_none();
        if not_paused {
            // If queue is not empty, the entries in it would have no chance to apply.
            // It should be caused by missing to call `resume_handle_apply` after unpause.
            debug_assert!(
                self.queue.is_empty(),
                "PausedApplyQueue must be empty when not paused: {:?}",
                self.queue
            );
        }
        not_paused
    }

    pub fn paused_sequence(&self) -> Option<u64> {
        self.effective_pause_seq()
    }

    pub fn pause(&mut self, seq: u64, label: &str) {
        info!("{} pause apply at {}", label, seq);
        self.paused_sequences.push(seq);
    }

    pub fn pause_encryption(&mut self, seq: u64, label: &str) {
        info!("{} pause apply at {}", label, seq);
        self.encryption_pause_seq = Some(seq);
    }

    pub fn unpause(&mut self, label: &str) -> Option<u64> {
        if self.paused_sequences.is_empty() {
            return None;
        }
        let paused_seq = self.paused_sequences.remove(0);
        info!("{} unpause apply at {:?}", label, paused_seq);
        Some(paused_seq)
    }

    /// Unpause by picking the expected seq in queue, and return true if found.
    /// Otherwise return false.
    pub fn pick_unpause(&mut self, expected_seq: u64, label: &str) -> bool {
        // `paused_sequences` must be small, so it's ok to use `contain` & `retain`.
        let found = self.paused_sequences.contains(&expected_seq);
        if found {
            self.paused_sequences.retain(|&seq| seq != expected_seq);
            info!("{} unpause apply at {}", label, expected_seq);
        }
        found
    }

    /// Return true when the seq is un-paused.
    /// Otherwise false.
    pub fn try_unpause(&mut self, seq: u64, label: &str) -> bool {
        if self.effective_pause_seq() == Some(seq) {
            self.unpause(label);
            true
        } else {
            false
        }
    }

    pub fn try_unpause_encryption(&mut self, seq: u64, label: &str) -> bool {
        if self.encryption_pause_seq == Some(seq) {
            self.encryption_pause_seq = None;
            info!("{} unpause apply at {}", label, seq);
            true
        } else {
            false
        }
    }

    /// Push would return part of msg that is not paused.
    #[inline]
    pub fn push(&mut self, msg: MsgApply) -> Option<MsgApply> {
        self.queue.push_back(msg);
        self.take_next()
    }

    pub fn take_next(&mut self) -> Option<MsgApply> {
        if self.queue.is_empty() {
            return None;
        }
        if let Some(seq) = self.effective_pause_seq() {
            let front = self.queue.front_mut().unwrap();
            // Treat message with empty entries as not paused.
            // Otherwise, this message would block following available entries.
            if front
                .last_raft_index()
                .is_none_or(|idx| !Self::index_should_pause(idx, seq))
            {
                self.queue.pop_front()
            } else if Self::index_should_pause(front.first_raft_index().unwrap(), seq) {
                None
            } else {
                front.split_off(seq)
            }
        } else {
            self.queue.pop_front()
        }
    }

    #[inline]
    fn index_should_pause(raft_idx: u64, pause_seq: u64) -> bool {
        raft_idx >= pause_seq
    }

    /// Drain all elements in the queue regardless of the pause state.
    /// Used on destroy only.
    pub fn drain<R>(&mut self, range: R) -> vec_deque::Drain<'_, MsgApply>
    where
        R: RangeBounds<usize>,
    {
        self.queue.drain(range)
    }

    pub fn sort_and_dedup_paused_seqs(&mut self) {
        self.paused_sequences.sort();
        self.paused_sequences.dedup();
    }

    fn effective_pause_seq(&self) -> Option<u64> {
        match (
            self.paused_sequences.first().copied(),
            self.encryption_pause_seq,
        ) {
            (Some(seq), Some(encryption_seq)) => Some(std::cmp::min(seq, encryption_seq)),
            (Some(seq), None) => Some(seq),
            (None, Some(encryption_seq)) => Some(encryption_seq),
            (None, None) => None,
        }
    }

    fn change_set_blocked_by_pause_sequence(&self, sequence: u64) -> Option<u64> {
        if let Some(encryption_seq) = self.encryption_pause_seq {
            if sequence >= encryption_seq {
                return Some(encryption_seq);
            }
        }
        if let Some(paused_seq) = self.paused_sequences.first().copied() {
            if sequence > paused_seq {
                return Some(paused_seq);
            }
        }
        None
    }
}

#[derive(Default)]
struct CollectPessimisticLockChecker {
    locks: Vec<Vec<u8>>,
}

#[maybe_async::async_trait]
impl EntryChecker for CollectPessimisticLockChecker {
    fn should_check(&self, _op: u8, action: u8) -> bool {
        action == PessimisticAction::DoCheck as u8
    }

    #[maybe_async]
    async fn check(&mut self, _op: u8, action: u8, key: InnerKey<'_>) -> bool {
        if action == PessimisticAction::DoCheck as u8 {
            self.locks.push(key.to_vec());
        }
        true
    }
}

// Only for ChangeSets will pause/unpause apply queue.
fn change_set_label(cs: &kvenginepb::ChangeSet) -> &'static str {
    if cs.has_initial_flush() {
        "initial_flush"
    } else if cs.has_ingest_files() {
        "ingest_files"
    } else if cs.has_restore_shard() {
        "restore_shard"
    } else {
        "other"
    }
}

mod memtrace {
    use memory_trace_macros::MemoryTraceHelper;
    use tikv_util::memory::HeapSize;

    use super::*;

    #[derive(MemoryTraceHelper, Default, Debug)]
    pub struct ApplyMemoryTrace {
        pub pending_cmds: usize,
        // todo: there `pub merge_yield: usize` in
        // `components/raftstore/fsm/apply.rs` but not here, maybe we need to
        // figure out where `merge_yield` went.
    }

    impl HeapSize for PendingCmdQueue {
        fn approximate_heap_size(&self) -> usize {
            self.normals.capacity() * mem::size_of::<PendingCmd>()
        }
    }
}

fn inc_apply_custom_log_metric(tp: CustomRaftLogType) {
    match tp {
        CustomRaftLogType::Prewrite => {
            PEER_WRITE_CMD_COUNTER.prewrite.inc();
        }
        CustomRaftLogType::Commit => {
            PEER_WRITE_CMD_COUNTER.commit.inc();
        }
        CustomRaftLogType::Rollback => {
            PEER_WRITE_CMD_COUNTER.rollback.inc();
        }
        CustomRaftLogType::PessimisticLock => {
            PEER_WRITE_CMD_COUNTER.pessimistic_lock.inc();
        }
        CustomRaftLogType::PessimisticRollback => {
            PEER_WRITE_CMD_COUNTER.pessimistic_rollback.inc();
        }
        CustomRaftLogType::OnePc => {
            PEER_WRITE_CMD_COUNTER.one_pc.inc();
        }
        CustomRaftLogType::EngineMeta => {
            PEER_WRITE_CMD_COUNTER.engine_meta.inc();
        }
        CustomRaftLogType::ResolveLock => {
            PEER_WRITE_CMD_COUNTER.resolve_lock.inc();
        }
        CustomRaftLogType::SwitchMemTable => {
            PEER_WRITE_CMD_COUNTER.switch_mem_table.inc();
        }
        CustomRaftLogType::TriggerTrimOverBound => {
            PEER_WRITE_CMD_COUNTER.trigger_trim_over_bound.inc();
        }
        CustomRaftLogType::SharedLockModifies
        | CustomRaftLogType::SharedLockWritePut
        | CustomRaftLogType::SharedLockLockPut
        | CustomRaftLogType::SharedLockLockDelete => {}
        CustomRaftLogType::TxnFileRef => {
            PEER_WRITE_CMD_COUNTER.txn_file_ref.inc();
        }
    }
}

fn to_request(
    cf: usize,
    entry: &WriteBatchEntry,
    buf: &[u8],
    value: &[u8],
    requests: &mut Vec<Request>,
    keyspace_id: u32,
) {
    let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
    key.extend_from_slice(entry.key(buf));
    let key = match cf {
        WRITE_CF => Key::from_raw(&key)
            .append_ts(entry.version.into())
            .into_encoded(),
        LOCK_CF => Key::from_raw(&key).into_encoded(),
        EXTRA_CF => {
            // Maybe remove it after we figured out why.
            if entry.key(buf).len() < 8 {
                warn!("there is a key in CF_EXTRA without ts, will skip it.";
                    "key" => %log_wrappers::Value::key(&key),
                    "raw_key" => log_wrappers::Value::key(entry.key(buf)));
                return;
            }

            Key::from_raw(Key::truncate_ts_for(&key).unwrap_or_else(|err| {
                panic!(
                    "CF_EXTRA has a key {} without ts: {}",
                    log_wrappers::Value::key(&key),
                    err
                )
            }))
            .into_encoded()
        }
        _ => unreachable!(),
    };
    let is_delete = value.is_empty();

    match (is_delete, cf) {
        (true, WRITE_CF) => {
            let mut req = Request::default();
            let mut del_put_req = PutRequest::default();
            let user_meta = entry.user_meta(buf);
            let user_meta = UserMeta::from_slice(user_meta);
            let write = Write::new(WriteType::Delete, user_meta.start_ts.into(), None);
            del_put_req.set_cf(CF_WRITE.to_string());
            del_put_req.set_key(key);
            del_put_req.set_value(write.as_ref().to_bytes());
            req.set_put(del_put_req);
            req.set_cmd_type(CmdType::Put);
            requests.push(req);
        }
        (false, WRITE_CF) => {
            let mut req = Request::default();
            let mut put_req = PutRequest::default();
            let user_meta = entry.user_meta(buf);
            let user_meta = UserMeta::from_slice(user_meta);
            let has_default = entry.val_len >= u8::MAX as u32;
            if has_default {
                let mut key = ApiV2::get_keyspace_prefix_by_id(keyspace_id);
                key.extend_from_slice(entry.key(buf));
                let mut default_req = Request::default();
                let mut default_put_req = PutRequest::default();
                let default_key = Key::from_raw(&key).append_ts(user_meta.start_ts.into());

                default_put_req.set_key(default_key.into_encoded());
                default_put_req.set_value(value.to_vec());
                default_req.set_cmd_type(CmdType::Put);
                default_req.set_put(default_put_req);
                requests.push(default_req);
            }
            let write = Write::new(
                txn_types::WriteType::Put,
                user_meta.start_ts.into(),
                (!has_default).then(|| value.to_vec()),
            );
            put_req.set_cf(CF_WRITE.to_string());
            put_req.set_key(key);
            put_req.set_value(write.as_ref().to_bytes());
            req.set_cmd_type(CmdType::Put);
            req.set_put(put_req);
            requests.push(req);
        }
        (false, LOCK_CF) => {
            let mut req = Request::default();
            let mut put_req = PutRequest::default();
            put_req.set_cf(CF_LOCK.to_string());
            put_req.set_key(key);
            put_req.set_value(value.to_vec());
            req.set_cmd_type(CmdType::Put);
            req.set_put(put_req);
            requests.push(req);
        }
        (true, LOCK_CF) => {
            let mut req = Request::default();
            let mut del_req = DeleteRequest::default();
            del_req.set_cf(CF_LOCK.to_string());
            del_req.set_key(key);
            req.set_cmd_type(CmdType::Delete);
            req.set_delete(del_req);
            requests.push(req);
        }
        (false, EXTRA_CF) => {
            let mut req = Request::default();
            // From `CloudReader::get_extras`.
            let um = UserMeta::from_slice(entry.user_meta(buf));
            let (ts, write_type) = if um.commit_ts == 0 {
                (um.start_ts, WriteType::Rollback)
            } else {
                (um.commit_ts, WriteType::Lock)
            };
            let mut put_req = PutRequest::new();
            let write = Write::new(write_type, um.start_ts.into(), None);
            let key_with_ts = Key::from_encoded(key).append_ts(ts.into()).into_encoded();
            put_req.set_cf(CF_WRITE.to_string());
            put_req.set_key(key_with_ts);
            put_req.set_value(write.as_ref().to_bytes());
            req.set_put(put_req);
            req.set_cmd_type(CmdType::Put);
            requests.push(req);
        }
        _ => unreachable!(),
    }
}

fn wb_to_requests(wb: &WriteBatch, keyspace_id: u32) -> Vec<Request> {
    let write_cf = wb.get_cf(WRITE_CF);
    let lock_cf = wb.get_cf(LOCK_CF);
    let extra_cf = wb.get_cf(EXTRA_CF);
    let mut requests = Vec::with_capacity(write_cf.len() + lock_cf.len());
    write_cf.iterate(|entry, buf, value| {
        if is_index_key(entry.key(buf)) {
            // Skip index keys as CDC does not need them.
            return;
        }
        to_request(WRITE_CF, entry, buf, value, &mut requests, keyspace_id);
    });
    lock_cf.iterate(|entry, buf, value| {
        let entry_key = entry.key(buf);
        if is_index_key(entry_key) {
            // Skip index keys as CDC does not need them.
            return;
        }
        to_request(LOCK_CF, entry, buf, value, &mut requests, keyspace_id);
    });
    extra_cf.iterate(|entry, buf, value| {
        let entry_key = entry.key(buf);
        if is_index_key(entry_key) {
            // Skip index keys as CDC does not need them.
            return;
        }
        to_request(EXTRA_CF, entry, buf, value, &mut requests, keyspace_id);
    });
    requests
}

fn wb_to_txn_file_cdc_record(wb: &WriteBatch, region_version: u64) -> Option<TxnFileCdcRecord> {
    wb.get_property(TXN_FILE_REF)
        .map(|txn_file_refs| TxnFileCdcRecord::new(region_version, txn_file_refs.clone()))
}

#[derive(Default)]
struct PreparedTxnFileQueue {
    entries: VecDeque<(u64, TxnFile)>,
}

impl PreparedTxnFileQueue {
    fn insert(&mut self, commit_index: u64, txn_file: TxnFile) {
        match self
            .entries
            .iter()
            .position(|(idx, _)| *idx >= commit_index)
        {
            Some(pos) if self.entries[pos].0 == commit_index => {
                self.entries[pos] = (commit_index, txn_file);
            }
            Some(pos) => self.entries.insert(pos, (commit_index, txn_file)),
            None => self.entries.push_back((commit_index, txn_file)),
        }
    }

    fn discard_le(&mut self, watermark: u64) {
        while self
            .entries
            .front()
            .is_some_and(|(idx, _)| *idx <= watermark)
        {
            self.entries.pop_front();
        }
    }

    fn take(&mut self, log_index: u64) -> Option<TxnFile> {
        if self
            .entries
            .front()
            .is_some_and(|(idx, _)| *idx == log_index)
        {
            return self.entries.pop_front().map(|(_, txn_file)| txn_file);
        }
        None
    }

    fn clear(&mut self) {
        self.entries.clear();
    }

    #[cfg(test)]
    fn iter(&self) -> vec_deque::Iter<'_, (u64, TxnFile)> {
        self.entries.iter()
    }
}

#[cfg(any(test, feature = "testexport"))]
pub mod test_util {
    use super::*;

    pub(crate) fn new_test_txn_file_ref(chunk_ids: Vec<u64>) -> TxnFileRef {
        let mut txn_file_ref = TxnFileRef::default();
        txn_file_ref.set_start_ts(123);
        txn_file_ref.set_shard_ver(1);
        txn_file_ref.set_chunk_ids(chunk_ids);
        txn_file_ref
    }

    pub(crate) fn new_test_apply_ctx(engine: Engine) -> ApplyContext {
        let (peer_sender, _) = crate::raft_router_peer_channel(0);
        let (store_sender, _) = tikv_util::mpsc::unbounded();
        ApplyContext::new(
            engine,
            Some(RaftRouter::new(peer_sender, store_sender)),
            None,
            None,
        )
    }

    fn new_test_txn_file(start_ts: u64) -> TxnFile {
        TxnFile::new(
            kvengine::table::TxnFileId::new(1, 1, start_ts),
            vec![],
            kvengine::table::TxnCtx::new(
                vec![].into(),
                vec![].into(),
                start_ts,
                InnerKey::from_inner_buf(b"a"),
                InnerKey::from_inner_buf(b"z"),
            ),
        )
        .unwrap()
    }

    struct ScopedFailPoint(&'static str);

    impl ScopedFailPoint {
        fn new(name: &'static str, actions: &str) -> Self {
            fail::cfg(name, actions).unwrap();
            Self(name)
        }
    }

    impl Drop for ScopedFailPoint {
        fn drop(&mut self) {
            fail::remove(self.0);
        }
    }

    /// Test helper that verifies a stale txn-file result from the old
    /// applier generation is ignored after re-registration and does not touch
    /// the new generation's paused state or pending-file tracking.
    pub fn assert_stale_prepare_txn_file_result_is_ignored_after_registration() {
        let _guard = ScopedFailPoint::new("before_prepare_txn_file_worker", "return");

        let (test_engine, _applier_tx) = kvengine::test_engine::new_test_engine();
        let engine = test_engine.engine.clone();
        let mut ctx = new_test_apply_ctx(engine.clone());
        let mut applier = Applier::new_for_test();

        applier.handle_prepare_txn_file(
            &mut ctx,
            new_test_txn_file_ref(vec![11, 12]),
            9,
            EncryptionState::Disabled,
        );
        let old_generation = applier.apply_generation;

        let reg = MsgRegistration {
            peer: applier.peer.clone(),
            term: applier.term + 1,
            apply_generation: old_generation + 1,
            apply_state: applier.apply_state,
            region: applier.region.clone(),
            encryption_state: EncryptionState::Disabled,
        };
        applier.handle_registration(reg);

        applier.handle_prepare_txn_file(
            &mut ctx,
            new_test_txn_file_ref(vec![21, 22]),
            12,
            EncryptionState::Disabled,
        );
        applier.handle_resume_txn_file(&mut ctx, 9, old_generation, new_test_txn_file(9));

        assert!(applier.prepared_txn_files.entries.is_empty());
        assert_eq!(applier.paused_apply_queue.paused_sequences, vec![12]);
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, sync::Mutex};

    use kvengine::{
        GLOBAL_SHARD_END_KEY,
        dfs::FileType,
        table::{
            InnerKey, OP_LOCK, PessimisticAction, TXN_FILE_FORMAT_V2, TxnChunkBuilder, TxnCtx,
            TxnFile, TxnFileId,
        },
    };
    use kvenginepb::TxnFileRef;
    use raft_proto::eraftpb::Entry;
    use raftstore::coprocessor::{BoxCmdObserver, CmdObserver, Coprocessor, ObserveLevel};

    use super::*;
    use crate::store::tests::new_test_engines;

    #[test]
    fn test_capture_change_requires_full_capability_even_with_a_user_shard() {
        let (engines, _directory) = new_test_engines();
        let constructors: [fn(u64, ObserveHandle) -> ChangeObserver; 3] = [
            ChangeObserver::from_cdc,
            ChangeObserver::from_rts,
            ChangeObserver::from_pitr,
        ];
        for witness in [false, true] {
            for construct in constructors {
                let mut ctx = test_util::new_test_apply_ctx(engines.kv.clone());
                let mut applier = Applier::new_for_test();
                applier.peer.set_is_witness(witness);
                let before = (
                    applier.observe_info.cdc_id.id,
                    applier.observe_info.rts_id.id,
                    applier.observe_info.pitr_id.id,
                );
                let epoch = applier.region.get_region_epoch().clone();
                let (sender, receiver) = std::sync::mpsc::channel();
                applier.handle_msg(
                    &mut ctx,
                    ApplyMsg::Change {
                        cmd: construct(1, ObserveHandle::new()),
                        region_epoch: epoch,
                        cb: Callback::read(Box::new(move |response| {
                            sender.send(response).unwrap();
                        })),
                    },
                );
                let response = receiver.recv_timeout(Duration::from_secs(1)).unwrap();
                if witness {
                    let error = response.response.get_header().get_error();
                    assert!(error.has_not_leader());
                    assert!(!error.get_not_leader().has_leader());
                    assert!(response.snapshot.is_none());
                    assert_eq!(
                        (
                            applier.observe_info.cdc_id.id,
                            applier.observe_info.rts_id.id,
                            applier.observe_info.pitr_id.id,
                        ),
                        before
                    );
                } else {
                    assert!(!response.response.get_header().has_error());
                    assert!(response.snapshot.is_some());
                }
            }
        }
    }

    #[test]
    fn test_witness_advances_control_cursor_without_applying_user_data() {
        let (engines, _tmp_dir) = new_test_engines();
        let shard = engines.kv.get_shard(1).unwrap();
        let initial_sequence = shard.get_write_sequence();
        let mut ctx = test_util::new_test_apply_ctx(engines.kv.clone());
        let mut applier = Applier::new_for_test();
        applier.peer.set_is_witness(true);

        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::Prewrite);
        builder.append_lock(b"k", b"lock");
        let mut req = RaftCmdRequest::default();
        req.mut_header().set_region_id(1);
        req.set_custom_request(builder.build());
        let normal_data_entry = Entry {
            index: 6,
            term: 1,
            data: req.write_to_bytes().unwrap().into(),
            ..Default::default()
        };
        let encrypted_data_entry = Entry {
            index: 7,
            term: 1,
            data: vec![1, 2, 3].into(),
            context: ProposalContext::ENCRYPTED.to_vec().into(),
            ..Default::default()
        };
        // Nonexistent chunks make accidental W preparation/download visible:
        // txn-file business entries must stay opaque on the log-only path.
        let mut txn_builder = crate::store::rlog::CustomBuilder::new();
        txn_builder.set_txn_file(&test_util::new_test_txn_file_ref(vec![u64::MAX]));
        let mut txn_request = RaftCmdRequest::default();
        txn_request.mut_header().set_region_id(1);
        txn_request.set_custom_request(txn_builder.build());
        let txn_entry = Entry {
            index: 8,
            term: 1,
            data: txn_request.write_to_bytes().unwrap().into(),
            context: ProposalContext::PRE_PROCESS.to_vec().into(),
            ..Default::default()
        };
        let apply = MsgApply {
            term: 1,
            entries: vec![normal_data_entry, encrypted_data_entry, txn_entry],
            new_role: None,
            cbs: vec![],
            bucket_meta: None,
        };

        applier.handle_apply(&mut ctx, apply);

        assert_eq!(applier.apply_state, RaftApplyState::new(8, 1));
        assert!(applier.prepared_txn_files.entries.is_empty());
        assert!(applier.paused_apply_queue.paused_sequences.is_empty());
        assert_eq!(shard.get_write_sequence(), initial_sequence);
        assert!(applier.metrics.written_keys == 0 && applier.metrics.written_bytes == 0);
    }

    fn build_pessimistic_txn_chunk(engine: &kvengine::Engine, chunk_id: u64, keys: &[&[u8]]) {
        let mut chunk_builder = TxnChunkBuilder::new(chunk_id, 64, None, TXN_FILE_FORMAT_V2);
        for key in keys {
            chunk_builder.add_entry(
                InnerKey::from_outer_key(key),
                OP_LOCK,
                PessimisticAction::DoCheck,
                &[],
            );
        }

        let mut buf = vec![];
        chunk_builder.finish(&mut buf);
        let runtime = engine.fs.get_runtime();
        let fs = engine.fs.clone();
        let opts = kvengine::dfs::Options::default().with_type(FileType::TxnChunk);
        runtime
            .block_on(fs.create(chunk_id, buf.into(), opts))
            .unwrap();
        engine
            .get_txn_chunk_manager()
            .prepare(chunk_id, EncryptionState::Disabled, IoType::Other)
            .unwrap();
    }

    fn make_txn_file_lock_prefix(primary: Vec<u8>, start_ts: u64, for_update_ts: u64) -> Vec<u8> {
        let mut lock = txn_types::Lock::new(
            LockType::Put,
            primary,
            start_ts.into(),
            3000,
            None,
            for_update_ts.into(),
            2,
            (start_ts + 1).into(),
        );
        lock.is_txn_file = true;
        lock.to_bytes()
    }

    fn make_txn_file_ref(
        start_ts: u64,
        chunk_ids: Vec<u64>,
        lock_val_prefix: Vec<u8>,
        user_meta: Vec<u8>,
    ) -> TxnFileRef {
        let mut txn_file_ref = TxnFileRef::new();
        txn_file_ref.set_shard_ver(1);
        txn_file_ref.set_start_ts(start_ts);
        txn_file_ref.set_chunk_ids(chunk_ids);
        if !lock_val_prefix.is_empty() {
            txn_file_ref.set_lock_val_prefix(lock_val_prefix);
        }
        if !user_meta.is_empty() {
            txn_file_ref.set_user_meta(user_meta);
        }
        txn_file_ref.set_inner_lower_bound(vec![]);
        txn_file_ref.set_inner_upper_bound(GLOBAL_SHARD_END_KEY.to_vec());
        txn_file_ref
    }

    fn write_txn_file_ref(
        applier: &mut Applier,
        engine: &kvengine::Engine,
        txn_file_ref: TxnFileRef,
    ) {
        let mut wb = WriteBatch::default();
        wb.reset(1);
        applier
            .exec_txn_file_ref(engine, &mut wb, txn_file_ref, None, 1)
            .unwrap();
        engine.write(&mut wb, &[]);
    }

    fn new_test_txn_file(start_ts: u64) -> TxnFile {
        TxnFile::new(
            TxnFileId::new(1, 1, start_ts),
            vec![],
            TxnCtx::new(
                vec![].into(),
                vec![].into(),
                start_ts,
                InnerKey::from_inner_buf(b"a"),
                InnerKey::from_inner_buf(b"z"),
            ),
        )
        .unwrap()
    }

    #[test]
    fn test_change_set_type_compaction_includes_fts_and_vector_index_update() {
        let mut cs = kvenginepb::ChangeSet::default();
        cs.set_shard_ver(7);

        let mut vec = kvenginepb::UpdateVectorIndex::default();
        vec.set_snap_version(1);
        cs.set_update_vector_index(vec);
        assert_eq!(
            ChangeSetType::from_change_set(&cs),
            ChangeSetType::Compaction { shard_ver: 7 }
        );

        let mut cs = kvenginepb::ChangeSet::default();
        cs.set_shard_ver(9);
        cs.set_fts_update(kvenginepb::FtsUpdate::default());
        assert_eq!(
            ChangeSetType::from_change_set(&cs),
            ChangeSetType::Compaction { shard_ver: 9 }
        );
    }

    #[test]
    fn test_mem_table_state() {
        // Test that
        #[derive(Clone, Copy, Debug)]
        struct Case {
            size_kb: u64,
            propose_time: Option<u64>,
            switch_time: Option<u64>,
            check_time: u64,
            check_result: bool,
        }
        impl Case {
            fn new(size_kb: u64) -> Self {
                Case {
                    size_kb,
                    propose_time: None,
                    switch_time: None,
                    check_time: 0,
                    check_result: false,
                }
            }

            fn propose_at(&self, secs: u64) -> Self {
                let mut c = *self;
                c.propose_time = Some(secs);
                c
            }

            fn switch_at(&self, secs: u64) -> Self {
                let mut c = *self;
                c.switch_time = Some(secs);
                c
            }

            fn check_at(&self, secs: u64) -> Self {
                let mut c = *self;
                c.check_time = secs;
                c
            }

            fn result(&self, b: bool) -> Self {
                let mut c = *self;
                c.check_result = b;
                c
            }
        }

        let cases = vec![
            // check mem size bound
            Case::new(0).result(false),
            // check propose
            Case::new(129 * 1024)
                .propose_at(0)
                .check_at(3)
                .result(false),
            Case::new(129 * 1024)
                .propose_at(0)
                .check_at(11)
                .result(true),
            // check switched
            Case::new(32 * 1024).check_at(39).result(false),
            Case::new(32 * 1024).check_at(41).result(true),
            Case::new(8 * 1024)
                .switch_at(100)
                .check_at(259)
                .result(false),
            Case::new(8 * 1024)
                .switch_at(100)
                .check_at(261)
                .result(true),
            Case::new(4 * 1024).check_at(319).result(false),
            Case::new(4 * 1024).check_at(321).result(true),
            Case::new(2 * 1024).check_at(639).result(false),
            Case::new(2 * 1024).check_at(641).result(true),
            Case::new(1024).check_at(1279).result(false),
            Case::new(1024).check_at(1281).result(true),
            Case::new(256).check_at(5119).result(false),
            Case::new(256).check_at(5121).result(true),
            Case::new(64).check_at(20479).result(false),
            Case::new(64).check_at(20481).result(true),
            Case::new(1).check_at(23 * 60 * 60).result(false),
            Case::new(1).check_at(25 * 60 * 60).result(true),
        ];
        for case in cases {
            let mut states = MemTableState::new(case.size_kb * 1024, 0usize, BYTES_MB);
            states.proposed_time = case
                .propose_time
                .map(|secs| Instant::now() + Duration::from_secs(secs));
            states.last_switch_time = case
                .switch_time
                .map(|secs| Instant::now() + Duration::from_secs(secs));
            let check_time = Instant::now() + Duration::from_secs(case.check_time);
            assert_eq!(
                states.need_switch(&PeerTag::default(), check_time),
                case.check_result,
                "{:?}",
                case
            );
        }
    }

    #[test]
    fn test_paused_apply_queue() {
        fn new_msg(entry_indexes: &[u64], cb_indexes: &[u64]) -> MsgApply {
            let entries = entry_indexes
                .iter()
                .map(|&index| Entry {
                    index,
                    ..Default::default()
                })
                .collect();
            let cbs = cb_indexes
                .iter()
                .map(|&index| Proposal {
                    is_conf_change: false,
                    index,
                    term: 0,
                    cb: Callback::None,
                    trace_ctx: TraceContext::default(),
                    propose_time: None,
                    must_pass_epoch_check: false,
                })
                .collect();
            MsgApply {
                term: 0,
                entries,
                new_role: None,
                cbs,
                bucket_meta: None,
            }
        }

        fn clone_msg(msg: &MsgApply) -> MsgApply {
            new_msg(
                msg.entries
                    .iter()
                    .map(|e| e.index)
                    .collect::<Vec<_>>()
                    .as_slice(),
                msg.cbs
                    .iter()
                    .map(|cb| cb.index)
                    .collect::<Vec<_>>()
                    .as_slice(),
            )
        }

        #[must_use]
        fn msg_is_equal(msg1: &MsgApply, msg2: &MsgApply) -> bool {
            msg1.entries == msg2.entries
                && msg1.cbs.len() == msg2.cbs.len()
                && msg1
                    .cbs
                    .iter()
                    .zip(msg2.cbs.iter())
                    .all(|(cb1, cb2)| cb1.index == cb2.index)
        }

        let mut queue = PausedApplyQueue::default();
        assert!(queue.must_not_paused());

        let msg0 = new_msg(&[0], &[0]);
        let msg1 = new_msg(&[1, 2, 3], &[1, 2, 3]);
        let msg2 = new_msg(&[4, 5, 6], &[4, 5, 6]);
        let msg3 = new_msg(&[7, 8, 9], &[7, 8, 9]);
        let msg4 = new_msg(&[10, 11, 12], &[10, 11, 12]);
        let msg5_empty = new_msg(&[], &[]);
        let msg6 = new_msg(&[13, 14, 15], &[13, 14, 15]);
        let msg7 = new_msg(&[16, 17, 18], &[16, 17, 18]);

        // Test push
        assert!(msg_is_equal(&queue.push(clone_msg(&msg0)).unwrap(), &msg0));
        assert_eq!(queue.paused_sequence(), None);
        queue.pause(1, "");
        assert_eq!(queue.paused_sequence(), Some(1));

        assert!(queue.push(clone_msg(&msg1)).is_none());
        assert!(queue.pick_unpause(1, ""));
        queue.pause(4, "");
        assert!(msg_is_equal(&queue.push(clone_msg(&msg2)).unwrap(), &msg1));
        assert!(queue.push(clone_msg(&msg3)).is_none());

        // Test take_next
        queue.pause(7, "");
        assert!(!queue.try_unpause(3, ""));
        assert!(queue.pick_unpause(4, ""));
        assert!(msg_is_equal(&queue.take_next().unwrap(), &msg2));
        assert!(queue.take_next().is_none());
        assert!(queue.try_unpause(7, ""));
        assert!(!queue.pick_unpause(7, ""));
        assert!(msg_is_equal(&queue.take_next().unwrap(), &msg3));
        assert!(queue.must_not_paused());

        // Test split
        queue.pause(11, "");
        assert!(msg_is_equal(
            &queue.push(clone_msg(&msg4)).unwrap(),
            &new_msg(&[10], &[10])
        ));
        assert!(queue.take_next().is_none());
        assert!(queue.push(clone_msg(&msg5_empty)).is_none());
        assert!(queue.push(clone_msg(&msg6)).is_none());

        assert!(queue.pick_unpause(11, ""));
        queue.pause(13, "");
        assert!(msg_is_equal(
            &queue.push(clone_msg(&msg7)).unwrap(),
            &new_msg(&[11, 12], &[11, 12])
        ));

        // Test empty entries
        assert!(msg_is_equal(&queue.take_next().unwrap(), &msg5_empty));

        // Test drain
        let mut drained_entries = vec![];
        for msg in queue.drain(..) {
            drained_entries.extend(msg.entries.iter().map(|e| e.get_index()));
        }
        assert_eq!(drained_entries, (13..=18).collect::<Vec<_>>());
    }

    #[test]
    fn test_paused_apply_queue_pick_unpause() {
        let mut queue = PausedApplyQueue::default();
        assert!(queue.must_not_paused());
        assert!(!queue.pick_unpause(1, ""));

        queue.pause(1, "");
        assert!(queue.pick_unpause(1, ""));
        assert!(!queue.pick_unpause(1, ""));
        assert!(queue.must_not_paused());

        queue.pause(2, "");
        queue.pause(4, "");
        queue.pause(6, "");
        assert!(!queue.pick_unpause(1, ""));
        assert!(!queue.pick_unpause(5, ""));
        assert!(!queue.pick_unpause(7, ""));
        assert!(queue.pick_unpause(4, ""));
        assert!(!queue.pick_unpause(4, ""));
        assert!(queue.pick_unpause(6, ""));
        assert!(!queue.pick_unpause(6, ""));
        assert!(queue.pick_unpause(2, ""));
        assert!(!queue.pick_unpause(2, ""));
        assert!(queue.must_not_paused());
    }

    #[test]
    fn test_paused_apply_queue_encryption_pause_is_effective_pause() {
        let mut queue = PausedApplyQueue::default();
        assert!(queue.must_not_paused());

        queue.pause_encryption(10, "encryption");
        assert_eq!(queue.paused_sequence(), Some(10));
        assert!(!queue.must_not_paused());
        assert_eq!(queue.change_set_blocked_by_pause_sequence(9), None);
        assert_eq!(queue.change_set_blocked_by_pause_sequence(10), Some(10));

        queue.pause(20, "change set");
        assert_eq!(queue.paused_sequence(), Some(10));
        assert_eq!(queue.change_set_blocked_by_pause_sequence(20), Some(10));
        assert!(!queue.try_unpause(20, "change set"));
        assert!(queue.try_unpause_encryption(10, "encryption"));
        assert_eq!(queue.paused_sequence(), Some(20));
        assert_eq!(queue.change_set_blocked_by_pause_sequence(20), None);
        assert!(queue.try_unpause(20, "change set"));
        assert!(queue.must_not_paused());

        queue.pause(5, "change set");
        queue.pause_encryption(10, "encryption");
        assert_eq!(queue.paused_sequence(), Some(5));
        assert!(queue.try_unpause(5, "change set"));
        assert_eq!(queue.paused_sequence(), Some(10));
    }

    #[test]
    fn test_encryption_pause_new_role_follows_unapplied_suffix() {
        fn new_apply() -> MsgApply {
            MsgApply {
                term: 1,
                entries: vec![
                    Entry {
                        index: 10,
                        ..Default::default()
                    },
                    Entry {
                        index: 11,
                        ..Default::default()
                    },
                ],
                new_role: Some(StateRole::Leader),
                cbs: vec![],
                bucket_meta: None,
            }
        }

        let mut all_paused = new_apply();
        assert_eq!(
            take_new_role_for_paused_suffix(&mut all_paused, 0),
            Some(StateRole::Leader)
        );
        assert_eq!(all_paused.new_role, None);

        let mut prefix_applied = new_apply();
        assert_eq!(
            take_new_role_for_paused_suffix(&mut prefix_applied, 1),
            None
        );
        assert_eq!(prefix_applied.new_role, Some(StateRole::Leader));
    }

    #[test]
    fn test_prepared_txn_file_queue_orders_and_consumes_by_log_index() {
        let mut queue = PreparedTxnFileQueue::default();
        queue.insert(9, new_test_txn_file(9));
        queue.insert(7, new_test_txn_file(7));
        queue.insert(11, new_test_txn_file(11));
        queue.insert(9, new_test_txn_file(90));

        let indexes = queue.iter().map(|(idx, _)| *idx).collect::<Vec<_>>();
        assert_eq!(indexes, vec![7, 9, 11]);

        queue.discard_le(8);
        let indexes = queue.iter().map(|(idx, _)| *idx).collect::<Vec<_>>();
        assert_eq!(indexes, vec![9, 11]);

        let txn_file = queue.take(9).unwrap();
        assert_eq!(txn_file.start_ts(), 90);
        let indexes = queue.iter().map(|(idx, _)| *idx).collect::<Vec<_>>();
        assert_eq!(indexes, vec![11]);
    }

    #[test]
    fn test_handle_resume_txn_file_discards_stale_generation_by_exact_sequence() {
        let (test_engine, _applier_tx) = kvengine::test_engine::new_test_engine();
        let engine = test_engine.engine.clone();
        let mut ctx = test_util::new_test_apply_ctx(engine.clone());
        let mut applier = Applier::new_for_test();
        applier.apply_generation = 2;
        applier.paused_apply_queue.pause(12, "current txn file");
        applier.prepared_txn_files.insert(15, new_test_txn_file(15));

        let expected_remaining = HashSet::from([11, 12, 21, 22]);
        engine.track_unapplied_pending_files_txn_file(
            applier.region_id(),
            9,
            PendingFileType::TxnFile,
            vec![11, 12],
        );
        engine.track_unapplied_pending_files_txn_file(
            applier.region_id(),
            12,
            PendingFileType::TxnFile,
            vec![21, 22],
        );

        applier.handle_resume_txn_file(&mut ctx, 9, 1, new_test_txn_file(9));

        assert_eq!(applier.paused_apply_queue.paused_sequences, vec![12]);
        let prepared_indexes = applier
            .prepared_txn_files
            .iter()
            .map(|(idx, _)| *idx)
            .collect::<Vec<_>>();
        assert_eq!(prepared_indexes, vec![15]);
        let shard = engine.get_shard(applier.region_id()).unwrap();
        assert_eq!(shard.get_unapplied_pending_files(), expected_remaining);
    }

    #[test]
    fn test_txn_file_rollback_cleans_pessimistic_locks() {
        ::test_util::init_log_for_test();

        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let primary = b"k-primary".to_vec();
        let secondary = b"k-secondary".to_vec();
        let start_ts = 1000;
        let for_update_ts = 1001;
        let chunk_id = 42;

        let pessimistic_lock = txn_types::Lock::new(
            txn_types::LockType::Pessimistic,
            primary.clone(),
            start_ts.into(),
            3000,
            None,
            for_update_ts.into(),
            2,
            txn_types::TimeStamp::zero(),
        )
        .to_bytes();
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(LOCK_CF, &primary, &pessimistic_lock, 0, &[], 0);
        wb.put(LOCK_CF, &secondary, &pessimistic_lock, 0, &[], 0);
        engine.write(&mut wb, &[]);

        build_pessimistic_txn_chunk(
            &engine,
            chunk_id,
            &[primary.as_slice(), secondary.as_slice()],
        );

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);

        write_txn_file_ref(
            &mut applier,
            &engine,
            make_txn_file_ref(
                start_ts,
                vec![chunk_id],
                make_txn_file_lock_prefix(primary.clone(), start_ts, for_update_ts),
                vec![],
            ),
        );

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let lock =
            txn_types::parse_non_shared_lock(snap.get(LOCK_CF, &secondary, 0).get_value()).unwrap();
        assert!(lock.is_txn_file);
        assert_eq!(lock.for_update_ts, for_update_ts.into());
        assert!(snap.get_lock_txn_file(start_ts).is_some());

        write_txn_file_ref(
            &mut applier,
            &engine,
            make_txn_file_ref(
                start_ts,
                vec![chunk_id],
                vec![],
                UserMeta::new(start_ts, 0).to_array().to_vec(),
            ),
        );

        let shard = engine.get_shard(1).unwrap();
        let snap = shard.new_snap_access();
        assert!(snap.get(LOCK_CF, &primary, 0).is_value_empty());
        assert!(snap.get(LOCK_CF, &secondary, 0).is_value_empty());
        assert!(snap.get_lock_txn_file(start_ts).is_none());
        assert!(shard.get_property(TXN_FILE_REF).unwrap().is_empty());
    }

    #[test]
    fn test_apply_skips_duplicated_keyspace_prefix_for_rollback() {
        ::test_util::init_log_for_test();

        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let start_ts = 10;
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(0xaa);
        let mut key = keyspace_prefix.clone();
        key.extend_from_slice(b"table-key");
        let mut double_prefixed_key = keyspace_prefix.clone();
        double_prefixed_key.extend_from_slice(&key);
        let lock = txn_types::Lock::new(
            LockType::Put,
            double_prefixed_key.clone(),
            start_ts.into(),
            3000,
            Some(b"value".to_vec()),
            txn_types::TimeStamp::zero(),
            1,
            txn_types::TimeStamp::zero(),
        )
        .to_bytes();
        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(LOCK_CF, &double_prefixed_key, &lock, 0, &[], 0);
        engine.write(&mut wb, &[]);

        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::Rollback);
        builder.append_rollback(&double_prefixed_key, start_ts, true);
        let req = builder.build();
        let cl = crate::store::rlog::CustomRaftLog::new_from_data(req.get_data());

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);

        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        ctx.exec_log_index = 7;
        ctx.exec_log_term = 1;
        applier
            .exec_custom_log(&mut ctx, TraceContext::default(), &cl, None)
            .unwrap();

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let rollback_key = mvcc::encode_extra_txn_status_key(&key, start_ts);
        let double_prefixed_rollback_key =
            mvcc::encode_extra_txn_status_key(&double_prefixed_key, start_ts);
        assert!(snap.get(EXTRA_CF, rollback_key.chunk(), 0).is_value_empty());
        assert!(
            snap.get(EXTRA_CF, double_prefixed_rollback_key.chunk(), 0)
                .is_value_empty()
        );
        assert_eq!(
            snap.get(LOCK_CF, &double_prefixed_key, 0).get_value(),
            lock.as_slice()
        );
    }

    #[test]
    fn test_resolve_lock_skips_duplicated_keyspace_prefix_for_rollback() {
        ::test_util::init_log_for_test();

        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let start_ts = 10;
        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(0xaa);
        let mut key = keyspace_prefix.clone();
        key.extend_from_slice(b"table-key");
        let mut double_prefixed_key = keyspace_prefix.clone();
        double_prefixed_key.extend_from_slice(&key);

        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::ResolveLock);
        builder.append_type(crate::store::rlog::CustomRaftLogType::Rollback);
        builder.append_rollback(&double_prefixed_key, start_ts, false);
        let req = builder.build();
        let cl = crate::store::rlog::CustomRaftLog::new_from_data(req.get_data());

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);

        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        ctx.exec_log_index = 7;
        ctx.exec_log_term = 1;
        applier
            .exec_custom_log(&mut ctx, TraceContext::default(), &cl, None)
            .unwrap();

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        let rollback_key = mvcc::encode_extra_txn_status_key(&key, start_ts);
        let double_prefixed_rollback_key =
            mvcc::encode_extra_txn_status_key(&double_prefixed_key, start_ts);
        assert!(snap.get(EXTRA_CF, rollback_key.chunk(), 0).is_value_empty());
        assert!(
            snap.get(EXTRA_CF, double_prefixed_rollback_key.chunk(), 0)
                .is_value_empty()
        );
    }

    #[test]
    fn test_shared_lock_modifies_replay_applies_write_and_lock_updates() {
        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let primary = b"k-primary-shared-replay".to_vec();
        let shared = b"k-shared-replay".to_vec();
        let primary_start_ts = 10;
        let shared_start_ts = 20;
        let remaining_start_ts = 30;
        let commit_ts = 40;
        let value = b"value-from-prewrite-lock".to_vec();

        let primary_lock = txn_types::Lock::new(
            LockType::Put,
            primary.clone(),
            primary_start_ts.into(),
            3000,
            Some(value.clone()),
            txn_types::TimeStamp::zero(),
            2,
            txn_types::TimeStamp::zero(),
        );
        let mut initial_shared_locks = txn_types::SharedLocks::new();
        initial_shared_locks
            .insert_lock(txn_types::Lock::new(
                LockType::Lock,
                b"primary-1".to_vec(),
                shared_start_ts.into(),
                3000,
                None,
                txn_types::TimeStamp::zero(),
                2,
                txn_types::TimeStamp::zero(),
            ))
            .unwrap();
        initial_shared_locks
            .insert_lock(txn_types::Lock::new(
                LockType::Lock,
                b"primary-2".to_vec(),
                remaining_start_ts.into(),
                3000,
                None,
                txn_types::TimeStamp::zero(),
                2,
                txn_types::TimeStamp::zero(),
            ))
            .unwrap();
        let mut remaining_shared_locks = txn_types::SharedLocks::new();
        remaining_shared_locks
            .insert_lock(txn_types::Lock::new(
                LockType::Lock,
                b"primary-2".to_vec(),
                remaining_start_ts.into(),
                3000,
                None,
                txn_types::TimeStamp::zero(),
                2,
                txn_types::TimeStamp::zero(),
            ))
            .unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(LOCK_CF, &primary, &primary_lock.to_bytes(), 0, &[], 0);
        wb.put(
            LOCK_CF,
            &shared,
            &initial_shared_locks.to_bytes(),
            0,
            &[],
            0,
        );
        engine.write(&mut wb, &[]);

        let primary_write = Write::new(WriteType::Put, primary_start_ts.into(), None)
            .as_ref()
            .to_bytes();
        let shared_write = Write::new(WriteType::Lock, shared_start_ts.into(), None)
            .as_ref()
            .to_bytes();
        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::SharedLockModifies);
        builder.append_shared_lock_modify_write_put(&primary, commit_ts, &primary_write);
        builder.append_shared_lock_modify_lock_delete(&primary);
        builder.append_shared_lock_modify_write_put(&shared, commit_ts, &shared_write);
        builder.append_shared_lock_modify_lock_put(&shared, &remaining_shared_locks.to_bytes());
        let req = builder.build();
        let cl = crate::store::rlog::CustomRaftLog::new_from_data(req.get_data());

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);
        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        ctx.exec_log_index = 7;
        ctx.exec_log_term = 1;
        applier
            .exec_custom_log(&mut ctx, TraceContext::default(), &cl, None)
            .unwrap();
        {
            let mut wb = ctx.wb.borrow_mut();
            engine.write(&mut wb, &[]);
        }

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        assert!(snap.get(LOCK_CF, &primary, 0).is_value_empty());

        let primary_item = snap.get(WRITE_CF, &primary, u64::MAX);
        assert_eq!(primary_item.get_value(), value.as_slice());
        let primary_meta = UserMeta::from_slice(primary_item.user_meta());
        assert_eq!(primary_meta.start_ts, primary_start_ts);
        assert_eq!(primary_meta.commit_ts, commit_ts);

        let shared_lock =
            match txn_types::parse_lock(snap.get(LOCK_CF, &shared, 0).get_value()).unwrap() {
                Either::Right(shared_locks) => shared_locks,
                Either::Left(lock) => panic!("expected remaining shared locks, got {:?}", lock),
            };
        assert!(!shared_lock.contains_start_ts(shared_start_ts.into()));
        assert!(shared_lock.contains_start_ts(remaining_start_ts.into()));

        let extra_key = mvcc::encode_extra_txn_status_key(&shared, shared_start_ts);
        let extra_item = snap.get(EXTRA_CF, extra_key.chunk(), u64::MAX);
        assert_eq!(extra_item.get_value(), &[0]);
        let extra_meta = UserMeta::from_slice(extra_item.user_meta());
        assert_eq!(extra_meta.start_ts, shared_start_ts);
        assert_eq!(extra_meta.commit_ts, commit_ts);
    }

    #[test]
    fn test_top_level_shared_lock_modify_replay_applies_lock_updates() {
        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let key = b"k-top-level-shared-lock-replay".to_vec();
        let start_ts = 10;

        let mut shared_locks = txn_types::SharedLocks::new();
        shared_locks
            .insert_lock(txn_types::Lock::new(
                LockType::Lock,
                b"primary".to_vec(),
                start_ts.into(),
                3000,
                None,
                txn_types::TimeStamp::zero(),
                1,
                txn_types::TimeStamp::zero(),
            ))
            .unwrap();

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);
        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::SharedLockLockPut);
        builder.append_shared_lock_lock_put(&key, &shared_locks.to_bytes());
        let req = builder.build();
        let cl = crate::store::rlog::CustomRaftLog::new_from_data(req.get_data());

        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        ctx.exec_log_index = 7;
        ctx.exec_log_term = 1;
        applier
            .exec_custom_log(&mut ctx, TraceContext::default(), &cl, None)
            .unwrap();
        {
            let mut wb = ctx.wb.borrow_mut();
            engine.write(&mut wb, &[]);
        }

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        match txn_types::parse_lock(snap.get(LOCK_CF, &key, 0).get_value()).unwrap() {
            Either::Right(shared_locks) => {
                assert!(shared_locks.contains_start_ts(start_ts.into()));
            }
            Either::Left(lock) => panic!("expected shared locks, got {:?}", lock),
        }

        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::SharedLockLockDelete);
        builder.append_shared_lock_lock_delete(&key);
        let req = builder.build();
        let cl = crate::store::rlog::CustomRaftLog::new_from_data(req.get_data());

        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        ctx.exec_log_index = 8;
        ctx.exec_log_term = 1;
        applier
            .exec_custom_log(&mut ctx, TraceContext::default(), &cl, None)
            .unwrap();
        {
            let mut wb = ctx.wb.borrow_mut();
            engine.write(&mut wb, &[]);
        }

        let snap = engine.get_shard(1).unwrap().new_snap_access();
        assert!(snap.get(LOCK_CF, &key, 0).is_value_empty());
    }

    #[test]
    fn test_legacy_commit_replay_rejects_shared_lock_bytes() {
        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let key = b"k-shared-commit".to_vec();

        let mut shared_locks = txn_types::SharedLocks::new();
        shared_locks
            .insert_lock(txn_types::Lock::new(
                LockType::Lock,
                b"primary".to_vec(),
                5.into(),
                3000,
                None,
                txn_types::TimeStamp::zero(),
                1,
                txn_types::TimeStamp::zero(),
            ))
            .unwrap();

        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.put(LOCK_CF, &key, &shared_locks.to_bytes(), 0, &[], 0);
        engine.write(&mut wb, &[]);

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);

        let mut builder = crate::store::rlog::CustomBuilder::new();
        builder.set_type(crate::store::rlog::CustomRaftLogType::Commit);
        builder.append_commit(&key, 10);
        let req = builder.build();
        let cl = crate::store::rlog::CustomRaftLog::new_from_data(req.get_data());

        let mut ctx = ApplyContext::new(engine, None, None, None);
        ctx.exec_log_index = 6;
        ctx.exec_log_term = 1;

        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = applier.exec_custom_log(&mut ctx, TraceContext::default(), &cl, None);
        }))
        .unwrap_err();
        let panic_message = if let Some(msg) = panic.downcast_ref::<String>() {
            msg.as_str()
        } else if let Some(msg) = panic.downcast_ref::<&str>() {
            msg
        } else {
            panic!("unexpected panic payload: {:?}", panic);
        };
        assert!(
            panic_message.contains("unexpected legacy commit replay error"),
            "unexpected panic: {:?}",
            panic_message
        );
    }

    #[test]
    fn test_cdc_callback_policy_uses_pass_snapshot() {
        use std::sync::{Arc, Mutex};

        // Records the order of observer `on_apply` calls and matched callback
        // invocations across one apply pass.
        #[derive(Debug, PartialEq, Eq)]
        enum Event {
            Apply(u64),
            Callback(u64),
        }

        // Stops the shared CDC observing bit while the first entry of a pass
        // is being applied, i.e. after the pass snapshotted the bit and
        // before any matched callback of the pass is returned.
        struct StopCdcOnFirstApply {
            cdc_id: raftstore::coprocessor::ObserveHandle,
            events: Arc<Mutex<Vec<Event>>>,
            stopped: bool,
        }

        impl ApplyObserver for StopCdcOnFirstApply {
            fn on_apply(
                &mut self,
                _region_id: u64,
                _region_version: u64,
                log_index: u64,
                _wb: &WriteBatch,
            ) {
                self.events.lock().unwrap().push(Event::Apply(log_index));
                if !self.stopped {
                    self.stopped = true;
                    self.cdc_id.stop_observing();
                }
            }

            fn on_apply_admin(
                &mut self,
                _region_id: u64,
                _region_version: u64,
                _log_index: u64,
                _admin: &AdminRequest,
            ) {
            }

            fn flush(&mut self) {}

            fn flush_region(&mut self, _region_id: u64) {}
        }

        fn prewrite_pass(
            term: u64,
            indexes: &[u64],
            events: &Arc<Mutex<Vec<Event>>>,
            epoch: &metapb::RegionEpoch,
        ) -> MsgApply {
            let mut entries = Vec::new();
            let mut cbs = Vec::new();
            for &index in indexes {
                let key = format!("k-callback-policy-{index}").into_bytes();
                let mut builder = crate::store::rlog::CustomBuilder::new();
                builder.set_type(crate::store::rlog::CustomRaftLogType::Prewrite);
                builder.append_lock(&key, b"lock");
                let mut req = RaftCmdRequest::default();
                req.mut_header().set_region_id(1);
                req.mut_header().set_region_epoch(epoch.clone());
                req.set_custom_request(builder.build());
                entries.push(Entry {
                    index,
                    term,
                    data: req.write_to_bytes().unwrap().into(),
                    ..Default::default()
                });
                let events = Arc::clone(events);
                cbs.push(Proposal {
                    is_conf_change: false,
                    index,
                    term,
                    cb: Callback::write(Box::new(move |_| {
                        events.lock().unwrap().push(Event::Callback(index));
                    })),
                    trace_ctx: TraceContext::default(),
                    propose_time: None,
                    must_pass_epoch_check: false,
                });
            }
            MsgApply {
                term,
                entries,
                new_role: None,
                cbs,
                bucket_meta: None,
            }
        }

        let (engines, _tmp_dir) = new_test_engines();
        let engine = engines.kv.clone();
        let events = Arc::new(Mutex::new(Vec::new()));
        let cdc_id = raftstore::coprocessor::ObserveHandle::new();

        let mut applier = Applier::new_for_test();
        applier.region.mut_region_epoch().set_version(1);
        applier.observe_info.cdc_id = cdc_id.clone();
        let epoch = applier.region.get_region_epoch().clone();

        let mut ctx = test_util::new_test_apply_ctx(engine.clone());
        ctx.set_apply_observer(Box::new(StopCdcOnFirstApply {
            cdc_id,
            events: Arc::clone(&events),
            stopped: false,
        }));

        // The pass starts observing, so both matched callbacks stay deferred
        // until the common tail even though the handle stops mid-pass.
        applier.handle_apply(&mut ctx, prewrite_pass(1, &[6, 7], &events, &epoch));
        assert_eq!(
            *events.lock().unwrap(),
            [
                Event::Apply(6),
                Event::Apply(7),
                Event::Callback(6),
                Event::Callback(7)
            ],
        );

        // The next pass snapshots the stopped state and invokes immediately.
        events.lock().unwrap().clear();
        applier.handle_apply(&mut ctx, prewrite_pass(1, &[8, 9], &events, &epoch));
        assert_eq!(
            *events.lock().unwrap(),
            [
                Event::Apply(8),
                Event::Callback(8),
                Event::Apply(9),
                Event::Callback(9)
            ],
        );
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Event {
        Flush,
        Callback(u64, u64),
    }

    #[derive(Clone, Default)]
    struct Events(Arc<Mutex<Vec<Event>>>);

    impl Coprocessor for Events {}

    impl CmdObserver for Events {
        fn on_flush_applied_cmd_batch(&self, _: ObserveLevel, _: &mut Vec<CmdBatch>) {
            self.0.lock().unwrap().push(Event::Flush);
        }

        fn on_applied_current_term(&self, _: StateRole, _: &metapb::Region) {}
    }

    fn new_applier(region_id: u64, observing: bool) -> Applier {
        let mut applier = Applier::new_for_test();
        applier.region.set_id(region_id);
        applier.peer.set_id(1);
        applier.peer.set_store_id(1);
        applier.region.mut_peers().push(applier.peer.clone());
        applier.region.mut_region_epoch().set_version(1);
        if observing {
            applier.observe_info.cdc_id = ObserveHandle::new();
        }
        applier
    }

    fn new_context(engine: Engine, events: &Events) -> ApplyContext {
        let mut host = CoprocessorHost::default();
        host.registry
            .register_cmd_observer(1, BoxCmdObserver::new(events.clone()));
        ApplyContext::new(engine, None, None, Some(host))
    }

    // TransferLeader exercises successful command callbacks without requiring a
    // second engine shard for the context-reuse test.
    fn new_pass(applier: &mut Applier, events: &Events) -> MsgApply {
        let region_id = applier.region_id();
        let entries = (6..=8)
            .map(|index| {
                let mut req = RaftCmdRequest::default();
                req.mut_header().set_region_id(region_id);
                req.mut_header()
                    .set_region_epoch(applier.region.get_region_epoch().clone());
                req.mut_admin_request()
                    .set_cmd_type(AdminCmdType::TransferLeader);
                req.mut_admin_request()
                    .mut_transfer_leader()
                    .set_peer(applier.peer.clone());
                let events = events.clone();
                applier.pending_cmds.append_normal(PendingCmd {
                    index,
                    term: 1,
                    cb: Callback::write(Box::new(move |resp| {
                        assert!(!resp.response.get_header().has_error());
                        events
                            .0
                            .lock()
                            .unwrap()
                            .push(Event::Callback(region_id, index));
                    })),
                });
                Entry {
                    index,
                    term: 1,
                    data: req.write_to_bytes().unwrap().into(),
                    ..Default::default()
                }
            })
            .collect();
        MsgApply {
            term: 1,
            entries,
            new_role: None,
            cbs: vec![],
            bucket_meta: None,
        }
    }

    #[test]
    fn test_cdc_context_reuse_observing_then_unobserved_region() {
        let (engines, _tmp_dir) = new_test_engines();
        let events = Events::default();
        let mut ctx = new_context(engines.kv, &events);
        for (region_id, observing) in [(1, true), (2, false)] {
            let mut applier = new_applier(region_id, observing);
            let mut pass = new_pass(&mut applier, &events);
            applier.handle_raft_committed_entries(&mut ctx, &mut pass, vec![]);
            assert!(pass.entries.is_empty());
            assert!(ctx.deferred_cbs.is_empty());
            assert!(!ctx.defer_callbacks_for_cdc);
        }
        assert_eq!(
            *events.0.lock().unwrap(),
            [
                Event::Flush,
                Event::Callback(1, 6),
                Event::Callback(1, 7),
                Event::Callback(1, 8),
                Event::Callback(2, 6),
                Event::Callback(2, 7),
                Event::Callback(2, 8),
                Event::Flush,
            ]
        );
    }

    #[test]
    fn test_cdc_context_cleanup_after_encryption_pause() {
        let (engines, _tmp_dir) = new_test_engines();
        let events = Events::default();
        let mut ctx = new_context(engines.kv, &events);
        let mut applier = new_applier(1, true);
        let mut pass = new_pass(&mut applier, &events);
        // A nonzero encryption header cannot be resolved by Disabled encryption.
        pass.entries[1].set_context(ProposalContext::ENCRYPTED.to_vec().into());
        pass.entries[1].set_data(1u32.to_be_bytes().to_vec().into());
        applier.handle_raft_committed_entries(&mut ctx, &mut pass, vec![]);
        assert_eq!(applier.encryption_paused_index(), Some(7));
        assert!(ctx.deferred_cbs.is_empty());
        assert!(!ctx.defer_callbacks_for_cdc);
        assert_eq!(applier.apply_state.applied_index, 6);
        assert_eq!(
            *events.0.lock().unwrap(),
            [Event::Flush, Event::Callback(1, 6)]
        );
        let suffix = applier.paused_apply_queue.queue.front().unwrap();
        assert_eq!(
            suffix.entries.iter().map(|e| e.index).collect::<Vec<_>>(),
            [7, 8]
        );
        for index in [7, 8] {
            assert!(applier.find_callback(index, 1, false).is_some());
        }
    }

    #[test]
    fn test_cdc_context_cleanup_after_peer_removal() {
        let (engines, _tmp_dir) = new_test_engines();
        let events = Events::default();
        let mut ctx = new_context(engines.kv, &events);
        let mut applier = new_applier(1, true);
        let mut pass = new_pass(&mut applier, &events);
        let mut req = RaftCmdRequest::default();
        req.merge_from_bytes(&pass.entries[1].data).unwrap();
        let admin = req.mut_admin_request();
        admin.set_cmd_type(AdminCmdType::ChangePeer);
        admin
            .mut_change_peer()
            .set_change_type(eraftpb::ConfChangeType::RemoveNode);
        admin.mut_change_peer().set_peer(applier.peer.clone());
        let mut conf_change = eraftpb::ConfChange::default();
        conf_change.set_change_type(eraftpb::ConfChangeType::RemoveNode);
        conf_change.set_node_id(applier.peer.id);
        conf_change.set_context(req.write_to_bytes().unwrap().into());
        pass.entries[1].set_entry_type(eraftpb::EntryType::EntryConfChange);
        pass.entries[1].set_data(conf_change.write_to_bytes().unwrap().into());
        let cmd = applier.pending_cmds.normals.remove(1).unwrap();
        applier.pending_cmds.set_conf_change(cmd);
        applier.handle_raft_committed_entries(&mut ctx, &mut pass, vec![]);
        assert!(applier.pending_remove);
        assert!(ctx.deferred_cbs.is_empty());
        assert!(!ctx.defer_callbacks_for_cdc);
        assert_eq!(applier.apply_state.applied_index, 7);
        assert_eq!(
            *events.0.lock().unwrap(),
            [Event::Flush, Event::Callback(1, 6), Event::Callback(1, 7)]
        );
        assert_eq!(
            pass.entries.iter().map(|e| e.index).collect::<Vec<_>>(),
            [8]
        );
        assert!(applier.find_callback(8, 1, false).is_some());
    }
}

#[cfg(test)]
#[path = "tests/test_witness_apply_topology.rs"]
mod witness_topology_tests;

#[cfg(test)]
#[path = "tests/test_witness_topology_crash.rs"]
mod witness_topology_crash_tests;
