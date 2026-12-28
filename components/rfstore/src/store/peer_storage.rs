// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    time::Instant,
};

use api_version::ApiV2;
use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use cloud_encryption::EncryptionState;
use collections::HashSet;
use fail::fail_point;
use kvengine::{ShardMeta, encryption_state_from_shard_properties};
use kvproto::{
    raft_serverpb::{MergeState, PeerState, RaftMessage},
    *,
};
use protobuf::Message;
use raft::{GetEntriesContext, Ready, StorageError, util::limit_size};
use raft_proto::{
    eraftpb,
    eraftpb::{ConfState, Entry, HardState},
};
use raft_serverpb::RegionLocalState;
use raftstore::store::{util, util::conf_state_from_region};
use rfengine::{
    self, KV_ENGINE_META_DIFF_KEY, KV_ENGINE_META_KEY, KV_ENGINE_META_SNAP_DIFF_KEY,
    RAFT_STATE_KEY_BYTE, RAFT_TRUNCATED_STATE_KEY, REGION_META_KEY_PREFIX, raft_state_key,
    region_state_key,
};
use tikv_util::{box_err, debug, info, warn, worker::Scheduler};

use crate::{
    errors::*,
    store::{
        BarrierReason, Engines, PeerTag, RaftApplyState, RaftContext, RaftState,
        RaftTruncatedState, RegionIdVer, SLOW_LOG_DURATION, TERM_KEY,
        recovery_dependency::{DependencyRelease, RecoveryDependency},
        worker::ReadTask,
    },
};

// When we create a region peer, we should initialize its log term/index > 0,
// so that we can force the follower peer to sync the snapshot first.
pub const RAFT_INIT_LOG_TERM: u64 = 5;
pub const RAFT_INIT_LOG_INDEX: u64 = 5;

/// The initial region epoch version.
pub const INIT_EPOCH_VER: u64 = 1;
/// The initial region epoch conf_version.
pub const INIT_EPOCH_CONF_VER: u64 = 1;

pub const JOB_STATUS_PENDING: usize = 0;
pub const JOB_STATUS_RUNNING: usize = 1;
pub const JOB_STATUS_CANCELLING: usize = 2;
pub const JOB_STATUS_CANCELLED: usize = 3;
pub const JOB_STATUS_FINISHED: usize = 4;
pub const JOB_STATUS_FAILED: usize = 5;

/// Maximum number of async fetch retries before falling back to sync fetch
const MAX_ASYNC_FETCH_TRY_CNT: usize = 3;

/// When the last async fetch attempt hits the size limit and the remaining
/// entries are few, fall back to a hybrid fetch (use already fetched entries
/// plus a small synchronous tail fetch).
///
/// Keep aligned with the dedicated branch value (upstream was
/// `engine_traits::raft_engine::RAFT_LOG_MULTI_GET_CNT`).
const RAFT_LOG_MULTI_GET_CNT: u64 = 8;

/// Result of an async raft log fetch operation, similar to raftstore's
/// RaftlogFetchResult
#[derive(PartialEq)]
pub struct RaftlogFetchResult {
    pub ents: raft::Result<Vec<Entry>>,
    // because entries may be empty, so store the original low index that the task issued
    pub low: u64,
    // the original max size that the task issued
    pub max_size: u64,
    // if the ents hit max_size
    pub hit_size_limit: bool,
    // the times that async fetch have already tried
    pub tried_cnt: usize,
    // the term when the task issued
    pub term: u64,
}

impl std::fmt::Debug for RaftlogFetchResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // avoid dumping entries content
        f.debug_struct("RaftlogFetchResult")
            .field("low", &self.low)
            .field("max_size", &self.max_size)
            .field("hit_size_limit", &self.hit_size_limit)
            .field("tried_cnt", &self.tried_cnt)
            .field("term", &self.term)
            .finish()
    }
}

/// State of async fetch request
#[derive(Debug)]
pub enum RaftlogFetchState {
    // The Instant records the start time of the fetching.
    Fetching(Instant),
    Fetched(Box<RaftlogFetchResult>),
}

/// Possible status returned by `check_applying_snap`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CheckApplyingSnapStatus {
    /// A snapshot is just applied.
    Success,
    /// A snapshot is being applied.
    Applying,
    /// No snapshot is being applied at all or the snapshot is canceled
    Idle,
}

#[derive(Debug, PartialEq)]
pub enum SnapState {
    Relax,
    Applying,
    ApplyAborted,
}

pub struct RestoreSnapResult {
    // prev_region is the region before snapshot applied.
    pub prev_region: metapb::Region,
    pub region: metapb::Region,
    pub destroyed_regions: Vec<metapb::Region>,
    // `snap_last_index` is the last index of snapshot.
    pub snap_last_index: u64,
}

/// Statistics for tracking different types of async fetch operations
#[derive(Default)]
struct AsyncFetchStats {
    async_fetch: Cell<u64>,
    sync_fetch: Cell<u64>,
    fallback_fetch: Cell<u64>,
    fetch_invalid: Cell<u64>,
    fetch_unused: Cell<u64>,
}

impl AsyncFetchStats {
    fn flush_stats(&mut self) {
        use crate::store::metrics::RAFT_ENTRY_FETCHES;

        RAFT_ENTRY_FETCHES
            .async_fetch
            .inc_by(self.async_fetch.replace(0));
        RAFT_ENTRY_FETCHES
            .sync_fetch
            .inc_by(self.sync_fetch.replace(0));
        RAFT_ENTRY_FETCHES
            .fallback_fetch
            .inc_by(self.fallback_fetch.replace(0));
        RAFT_ENTRY_FETCHES
            .fetch_invalid
            .inc_by(self.fetch_invalid.replace(0));
        RAFT_ENTRY_FETCHES
            .fetch_unused
            .inc_by(self.fetch_unused.replace(0));
    }
}

pub(crate) struct PeerStorage {
    pub(crate) engines: Engines,

    pub(crate) peer_id: u64,
    pub(crate) store_id: u64,
    pub(crate) region: metapb::Region,
    pub(crate) keyspace_id: u32,
    // The preprocessed_region applies all the committed conf change, we should use it instead of
    // the current region to do preprocessed_split and preprocessed_conf_change because the current
    // region may be outdated due to slow apply.
    pub(crate) preprocessed_region: Option<metapb::Region>,
    pub(crate) raft_state: RaftState,
    apply_state: RaftApplyState,
    truncated_state: RaftTruncatedState,
    last_term: u64,

    pub(crate) snap_state: SnapState,

    pub(crate) shard_meta: Option<kvengine::ShardMeta>,
    /// Boxed because it's set only while a snapshot is being applied. Inline,
    /// it would push every `PeerFsm` into a larger allocation size class.
    pub(crate) restored_snapshot: Option<Box<(kvenginepb::ChangeSet, u64)>>,
    pub(crate) on_apply_snapshot_msgs: Vec<RaftMessage>,
    /// !initial_flushed peer can't generate snapshot until initial_flush change
    /// set is committed. If majority followers are created by raft msg
    /// which always request snapshot from leader, the initial_flush change
    /// set can't be committed due to snapshot not ready. It's a deadlock!
    ///
    /// Peer created by split doesn't request snapshot, so we can wait for those
    /// peer replacing peer created by raft message. We record these
    /// requesting snapshot peers to set their progress to probe manually
    /// due to raft-rs's implementation.
    pub(crate) snapshot_not_ready_peers: RefCell<HashSet<u64>>,

    /// Read scheduler for async raft log fetching
    read_scheduler: Scheduler<ReadTask>,

    /// Async fetch results storage
    async_fetch_results: RefCell<HashMap<u64, RaftlogFetchState>>,

    /// Statistics for async fetch operations
    async_fetch_stats: AsyncFetchStats,
}

impl raft::Storage for PeerStorage {
    fn initial_state(&self) -> raft::Result<raft::RaftState> {
        let hard_state = self.raft_state.get_hard_state();
        if hard_state == HardState::default() {
            assert!(
                !self.is_initialized(),
                "peer {} for region {:?} is initialized but local state {:?} has empty hard \
                 state",
                self.peer_id,
                self.region,
                self.raft_state
            );

            return Ok(raft::RaftState::new(hard_state, ConfState::default()));
        }
        Ok(raft::RaftState::new(
            hard_state,
            util::conf_state_from_region(self.region()),
        ))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<eraftpb::Entry>> {
        self.check_range(low, high)?;
        let mut ents = Vec::with_capacity((high - low) as usize);
        if low == high {
            return Ok(ents);
        }

        let max_size_bytes = max_size.into();

        // Check if async read is requested and possible
        if context.can_async() {
            // Check if there's already an async fetch in progress for this low index
            if let Some(RaftlogFetchState::Fetching(_)) =
                self.async_fetch_results.borrow().get(&low)
            {
                // Already an async fetch in flight
                return Err(raft::Error::Store(StorageError::LogTemporarilyUnavailable));
            }

            // Check if we have a completed async fetch result for this low index
            let tried_cnt = if let Some(RaftlogFetchState::Fetched(res)) =
                self.async_fetch_results.borrow_mut().remove(&low)
            {
                assert_eq!(res.low, low);
                let hit_size_limit = res.hit_size_limit;
                let res_max_size = res.max_size;
                let current_tried_cnt = res.tried_cnt;
                match res.ents {
                    Ok(mut fetched_ents) => {
                        let first = fetched_ents.first().map(|e| e.index).unwrap_or(low);
                        assert_eq!(first, low);
                        let last = fetched_ents.last().map(|e| e.index).unwrap_or(low - 1);

                        if last + 1 >= high {
                            // async fetch res covers [low, high)
                            fetched_ents.truncate((high - first) as usize);
                            assert_eq!(fetched_ents.last().map(|e| e.index).unwrap(), high - 1);
                            if let Some(max_size) = max_size_bytes {
                                if max_size < res_max_size {
                                    limit_size(&mut fetched_ents, Some(max_size));
                                }
                            }
                            fail_point!("on_async_fetch_return");
                            return Ok(fetched_ents);
                        } else if hit_size_limit
                            && max_size_bytes.is_none_or(|max_size| max_size <= res_max_size)
                        {
                            // async fetch res doesn't cover [low, high) due to hit size limit
                            if let Some(max_size) = max_size_bytes {
                                if max_size < res_max_size {
                                    limit_size(&mut fetched_ents, Some(max_size));
                                }
                            }
                            return Ok(fetched_ents);
                        } else if last + RAFT_LOG_MULTI_GET_CNT > high - 1
                            && current_tried_cnt + 1 == MAX_ASYNC_FETCH_TRY_CNT
                        {
                            // On the last try, attempt hybrid fetch: use what we have + sync fetch
                            // remaining
                            let fetched_size = fetched_ents
                                .iter()
                                .fold(0usize, |acc, e| acc + e.compute_size() as usize)
                                as u64;
                            if let Some(max_size) = max_size_bytes {
                                if max_size <= fetched_size {
                                    limit_size(&mut fetched_ents, Some(max_size));
                                    return Ok(fetched_ents);
                                }
                            }

                            // the count of left entries isn't too large, fetch the remaining
                            // entries synchronously
                            self.engines.raft.fetch_raft_entries_to(
                                self.peer_id,
                                last + 1,
                                high,
                                max_size_bytes.map(|s| (s - fetched_size) as usize),
                                &mut fetched_ents,
                                None, // Sync fetch, no context needed
                            )?;

                            return Ok(fetched_ents);
                        }
                        // The fetched result doesn't match our current request parameters,
                        // will retry with increased tried_cnt
                        self.async_fetch_stats.fetch_invalid.update(|m| m + 1);
                        info!(
                            "async fetch result mismatch, retrying";
                            "region_id" => self.region().get_id(),
                            "peer_id" => self.peer_id,
                            "first" => first,
                            "last" => last,
                            "requested_low" => low,
                            "requested_high" => high,
                            "max_size_bytes" => ?max_size_bytes,
                            "res_max_size" => res_max_size,
                            "tried_cnt" => current_tried_cnt,
                        );
                    }
                    Err(e) => {
                        warn!(
                            "async fetch failed, retrying";
                            "region_id" => self.region().get_id(),
                            "peer_id" => self.peer_id,
                            "low" => low,
                            "high" => high,
                            "tried_cnt" => current_tried_cnt,
                            "error" => ?e,
                        );
                        return Err(e);
                    }
                }
                // Return incremented tried_cnt for retry
                current_tried_cnt + 1
            } else {
                // First attempt
                1
            };

            // Check if we've exceeded max retry count
            if tried_cnt >= MAX_ASYNC_FETCH_TRY_CNT {
                // Fallback to sync fetch
                info!(
                    "async fetch retry limit reached, falling back to sync";
                    "region_id" => self.region().get_id(),
                    "peer_id" => self.peer_id,
                    "low" => low,
                    "high" => high,
                    "tried_cnt" => tried_cnt,
                );
                let peer_id = self.peer_id;
                self.engines.raft.fetch_raft_entries_to(
                    peer_id,
                    low,
                    high,
                    max_size_bytes.map(|s| s as usize),
                    &mut ents,
                    None, // Sync fetch, no context needed
                )?;
                self.async_fetch_stats.fallback_fetch.update(|m| m + 1);
                return Ok(ents);
            }

            // Check if this would require disk I/O by trying a quick fetch
            let peer_id = self.peer_id;
            match self.engines.raft.fetch_raft_entries_to(
                peer_id,
                low,
                high,
                max_size_bytes.map(|s| s as usize),
                &mut ents,
                Some(context),
            ) {
                Ok(_count) => {
                    // Entries were already in memory, return them
                    return Ok(ents);
                }
                Err(rfengine::Error::AsyncFetch(async_info)) => {
                    // Entries require disk I/O, submit async task with detailed fetch info
                    let term = self.raft_state.get_hard_state().get_term();
                    let task = ReadTask::FetchLogs {
                        region_id: async_info.region_id,
                        peer_id: async_info.peer_id,
                        context,
                        low: async_info.low,
                        high: async_info.high,
                        max_size: async_info.max_size.unwrap_or(usize::MAX),
                        tried_cnt,
                        term,
                    };
                    match self.read_scheduler.schedule(task) {
                        Ok(()) => {
                            // Record the fetching state
                            self.async_fetch_results
                                .borrow_mut()
                                .insert(low, RaftlogFetchState::Fetching(Instant::now()));
                            self.async_fetch_stats.async_fetch.update(|m| m + 1);
                            // Successfully submitted async task
                            return Err(raft::Error::Store(
                                StorageError::LogTemporarilyUnavailable,
                            ));
                        }
                        Err(e) => {
                            warn!(
                                "failed to schedule async read task, falling back to sync";
                                "region_id" => async_info.region_id,
                                "peer_id" => async_info.peer_id,
                                "async_info" => %async_info,
                                "error" => ?e,
                            );
                            // Fall through to sync fetch
                        }
                    }
                }
                Err(e) => {
                    // Other errors, convert and return
                    return Err(e.into());
                }
            }
        }

        // Sync fetch (either requested or fallback)
        let peer_id = self.peer_id;
        self.engines.raft.fetch_raft_entries_to(
            peer_id,
            low,
            high,
            max_size_bytes.map(|s| s as usize),
            &mut ents,
            None, // Sync fetch, no context needed
        )?;
        self.async_fetch_stats.sync_fetch.update(|m| m + 1);
        Ok(ents)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        if self.shard_meta.is_none() {
            return Ok(0);
        }
        if idx == self.last_index() {
            return Ok(self.last_term());
        }
        if idx == self.truncated_index() {
            return Ok(self.truncated_term());
        }
        self.check_range(idx, idx + 1)?;
        if self.truncated_term() == self.last_term {
            return Ok(self.last_term);
        }
        let peer_id = self.peer_id;
        Ok(self
            .engines
            .raft
            .get_term(peer_id, idx)
            .unwrap_or_else(|| {
                panic!(
                    "failed to get term: region {}, idx {}, first_index {}, last_index {}, applied_index {}, truncated_index {}, region_stats: {:?}",
                    self.tag(), idx, self.first_index(), self.last_index(), self.applied_index(), self.truncated_index(), self.engines.raft.get_peer_stats(peer_id)
                );
            }))
    }

    fn first_index(&self) -> raft::Result<u64> {
        Ok(self.first_index())
    }

    fn last_index(&self) -> raft::Result<u64> {
        Ok(self.last_index())
    }

    fn snapshot(&self, request_index: u64, to: u64) -> raft::Result<eraftpb::Snapshot> {
        if !self.initial_flushed() {
            info!("shard has not flushed for generating snapshot"; "region" => self.tag(), "to" => to);
            self.snapshot_not_ready_peers.borrow_mut().insert(to);
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        if !self.region_match_preprocessed() {
            // If the region is staler than preprocessed region, the preprocessed region may
            // not contain the to peer, cause the to peer panic. Or the region
            // epoch version may not equal to the shard meta version, cause
            // inconsistency.
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        let snap_index = self.snapshot_index();
        if snap_index < request_index {
            info!("requesting index is too high"; "region" => self.tag(),
                "request_index" => request_index, "snap_index" => snap_index);
            return Err(raft::Error::Store(StorageError::Unavailable));
        }
        let snap_term = self.snapshot_term();
        if snap_index == self.truncated_index() {
            debug_assert_eq!(snap_term, self.truncated_term());
        }

        let mut snap = eraftpb::Snapshot::default();
        let change_set = self.shard_meta.as_ref().unwrap().to_change_set();
        let snap_data = encode_snap_data(self.region(), &change_set);
        snap.set_data(snap_data);
        let mut snap_meta = eraftpb::SnapshotMetadata::default();
        snap_meta.set_index(snap_index);
        snap_meta.set_term(snap_term);
        let conf_state = conf_state_from_region(self.region());
        snap_meta.set_conf_state(conf_state);
        snap.set_metadata(snap_meta);
        self.snapshot_not_ready_peers.borrow_mut().remove(&to);
        Ok(snap)
    }
}

impl PeerStorage {
    pub(crate) fn new(
        engines: Engines,
        region: metapb::Region,
        peer_id: u64,
        store_id: u64,
        read_scheduler: Scheduler<ReadTask>,
    ) -> Result<PeerStorage> {
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
        let raft_state = init_raft_state(&engines.raft, peer_id, &region)?;
        let apply_state = init_apply_state(&engines.kv, &region);
        let truncated_state = init_truncated_state(&engines.raft, peer_id, &region);
        let mut shard_meta: Option<ShardMeta> = None;
        if apply_state.applied_index > 0 {
            let mut meta = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
            if let Some(edge) = RecoveryDependency::from_meta(&meta, meta.id) {
                if engines.raft.add_dependent(edge.split_dependency()) {
                    edge.log(store_id, "recovered", "peer_open");
                }
            }
            meta.recover_txn_file_locks_from_kv(&engines.kv);
            meta.fix_table_meta_offset(&engines.kv);
            shard_meta = Some(meta);
        }
        let last_term = init_last_term(&engines, peer_id, &region, raft_state)?;
        validate_states(peer_id, &region, &raft_state, &apply_state)?;
        Ok(PeerStorage {
            engines,
            peer_id,
            store_id,
            region,
            keyspace_id,
            preprocessed_region: None,
            raft_state,
            apply_state,
            truncated_state,
            last_term,
            snap_state: SnapState::Relax,
            shard_meta,
            restored_snapshot: None,
            on_apply_snapshot_msgs: vec![],
            snapshot_not_ready_peers: RefCell::default(),
            read_scheduler,
            async_fetch_results: RefCell::new(HashMap::default()),
            async_fetch_stats: AsyncFetchStats::default(),
        })
    }

    pub(crate) fn tag(&self) -> PeerTag {
        PeerTag::new(self.store_id, RegionIdVer::from_region(&self.region))
    }

    pub(crate) fn truncate_raft_log(
        &mut self,
        wb: &mut rfengine::WriteBatch,
        index: u64,
        term: u64,
    ) {
        self.truncated_state.truncated_index = index;
        self.truncated_state.truncated_index_term = term;
        wb.truncate_raft_log(self.peer_id, self.get_region_id(), self.keyspace_id, index);
        wb.set_state(
            self.peer_id,
            self.get_region_id(),
            self.keyspace_id,
            RAFT_TRUNCATED_STATE_KEY,
            &self.truncated_state.marshal(),
        );
    }

    pub(crate) fn clear_meta(&mut self, rwb: &mut rfengine::WriteBatch, truncate_logs: bool) {
        let peer_id = self.peer_id;
        let region_id = self.region().id;
        self.engines
            .raft
            .iterate_peer_states(peer_id, false, |k, _| {
                rwb.set_state(peer_id, region_id, self.keyspace_id, k, &[]);
                true
            });
        if truncate_logs {
            self.truncate_raft_log(rwb, rfengine::TRUNCATE_ALL_INDEX, self.raft_state.term);
        }
    }

    pub(crate) fn get_region_id(&self) -> u64 {
        self.region.get_id()
    }

    pub(crate) fn is_initialized(&self) -> bool {
        self.shard_meta.is_some()
    }

    pub(crate) fn initial_flushed(&self) -> bool {
        self.shard_meta
            .as_ref()
            .is_some_and(|m| m.initial_flushed())
    }

    #[inline]
    pub fn first_index(&self) -> u64 {
        self.truncated_index() + 1
    }

    #[inline]
    pub fn last_index(&self) -> u64 {
        self.raft_state.last_index
    }

    #[inline]
    pub fn last_term(&self) -> u64 {
        self.last_term
    }

    #[inline]
    pub fn set_applied_state(&mut self, apply_state: RaftApplyState) {
        self.apply_state = apply_state;
    }

    #[inline]
    pub fn apply_state(&self) -> RaftApplyState {
        self.apply_state
    }

    #[inline]
    pub fn applied_index(&self) -> u64 {
        self.apply_state.applied_index
    }

    #[inline]
    pub fn applied_index_term(&self) -> u64 {
        self.apply_state.applied_index_term
    }

    #[inline]
    pub fn commit_index(&self) -> u64 {
        self.raft_state.commit
    }

    #[inline]
    pub fn truncated_index(&self) -> u64 {
        self.truncated_state.truncated_index
    }

    #[inline]
    pub fn truncated_term(&self) -> u64 {
        self.truncated_state.truncated_index_term
    }

    pub fn snapshot_term(&self) -> u64 {
        self.shard_meta.as_ref().map_or(0, |m| {
            debug!("get property term key");
            m.get_property(TERM_KEY).unwrap().get_u64_le()
        })
    }

    pub fn snapshot_index(&self) -> u64 {
        self.shard_meta.as_ref().unwrap().data_sequence
    }

    pub fn region(&self) -> &metapb::Region {
        &self.region
    }

    pub fn set_region(&mut self, region: metapb::Region) {
        self.keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
        self.region = region;
    }

    #[inline]
    pub fn is_applying_snapshot(&self) -> bool {
        self.snap_state == SnapState::Applying
    }

    pub fn check_range(&self, low: u64, high: u64) -> raft::Result<()> {
        if low > high {
            return Err(raft::Error::Store(raft::StorageError::Other(box_err!(
                "low: {} is greater that high: {}",
                low,
                high
            ))));
        } else if low <= self.truncated_index() {
            return Err(raft::Error::Store(StorageError::Compacted));
        } else if high > self.last_index() + 1 {
            return Err(raft::Error::Store(raft::StorageError::Other(box_err!(
                "entries' high {} is out of bound lastindex {}",
                high,
                self.last_index()
            ))));
        }
        Ok(())
    }

    pub fn flush_cache_metrics(&mut self) {
        // Flush async fetch statistics to global metrics
        self.async_fetch_stats.flush_stats();
    }

    pub fn handle_raft_ready(
        &mut self,
        ctx: &mut RaftContext,
        ready: &mut raft::Ready,
        last_preprocessed_index: u64,
    ) -> Option<RestoreSnapResult> {
        let start = tikv_util::time::Instant::now_coarse();
        let mut res = None;
        let prev_raft_state = self.raft_state;
        // Check newly received entries before appending, including uncommitted
        // follower logs. A snapshot is a barrier even without a recovery parent.
        // Permission can never relax an earlier producer's ordering constraint.
        if ctx.cfg.io_worker_keyspace_fairness && !ready.snapshot().is_empty() {
            ctx.persist.require_barrier(BarrierReason::Snapshot);
        }
        if !ready.snapshot().is_empty() {
            let prev_region = self.region().clone();
            self.restore_snapshot(ready, ctx).unwrap();
            let region = self.region.clone();
            res = Some(RestoreSnapResult {
                prev_region,
                region,
                destroyed_regions: vec![],
                snap_last_index: ready.snapshot().get_metadata().get_index(),
            })
        }
        if !ready.entries().is_empty() {
            self.append(ready.take_entries(), ctx);
        }

        // Not initialized means the peer is created from raft message
        // and has not applied snapshot yet, so skip persistent hard state.
        if self.is_initialized() {
            if let Some(hs) = ready.hs() {
                self.raft_state.set_hard_state(hs);
            }
            // When there is snapshot, `self.restore_snapshot` will set
            // `last_preprocessed_index` to the last index of snapshot.
            if ready.snapshot().is_empty() {
                self.raft_state.last_preprocessed_index = last_preprocessed_index;
            }
        }
        if prev_raft_state != self.raft_state || !ready.snapshot().is_empty() {
            self.write_raft_state(ctx);
        }
        let duration = start.saturating_elapsed();
        if duration > SLOW_LOG_DURATION {
            warn!(
                "{} peer_storage handle ready takes too long {:?}",
                self.tag(),
                duration
            );
        }
        res
    }

    pub fn write_raft_state(&mut self, ctx: &mut RaftContext) {
        debug!("{} write raft state {:?}", self.tag(), self.raft_state);
        ctx.persist.write_raft_state(
            self.peer_id,
            self.shard_meta.as_ref().unwrap(),
            &self.raft_state,
        );
    }

    fn restore_snapshot(&mut self, ready: &Ready, ctx: &mut RaftContext) -> Result<()> {
        info!(
            "{} peer storage restore snapshot, ready_number {}",
            self.tag(),
            ready.number()
        );
        let snap = ready.snapshot();
        let (region, change_set) = decode_snap_data(snap.get_data())?;
        if region.get_id() != self.get_region_id() {
            return Err(box_err!(
                "mismatch region id {} != {}",
                region.get_id(),
                self.get_region_id()
            ));
        }
        // Split preprocessing may have recorded a parent for an uninitialized
        // peer created by a Raft message. Capture that dependency before
        // replacing its metadata, and release it only after persistence.
        let recovery_dependency = self.recovery_dependency(&ctx.persist);
        if self.is_initialized() {
            // we can only delete the old data when the peer is initialized.
            self.clear_meta(ctx.persist.unclassified_writes(), false);
        }
        write_peer_state(
            ctx.persist.unclassified_writes(),
            self.peer_id,
            &region,
            PeerState::Normal,
            None,
        );
        let last_index = snap.get_metadata().get_index();
        let last_term = snap.get_metadata().get_term();
        self.raft_state.last_index = last_index;
        self.raft_state.commit = last_index;
        self.raft_state.term = last_term;
        self.raft_state.last_preprocessed_index = last_index;
        self.last_term = last_term;
        self.apply_state.applied_index = last_index;
        self.apply_state.applied_index_term = last_term;
        let shard_meta = ShardMeta::new(self.store_id, &change_set);
        write_engine_meta(ctx.persist.unclassified_writes(), self.peer_id, &shard_meta);
        self.truncate_raft_log(ctx.persist.unclassified_writes(), last_index, last_term);
        if let Some(edge) = recovery_dependency {
            ctx.defer_remove_dependent(DependencyRelease::new(edge, "raft_snapshot"));
        }
        self.shard_meta = Some(shard_meta);
        self.region = region;
        self.snap_state = SnapState::Applying;
        self.restored_snapshot = Some(Box::new((change_set, ready.number())));
        Ok(())
    }

    fn append(&mut self, entries: Vec<eraftpb::Entry>, ctx: &mut RaftContext) {
        if entries.is_empty() {
            return;
        }
        for e in &entries {
            if super::peer::independent_maintenance_entry(
                e,
                &ctx.cfg,
                &self.engines.raft,
                self.shard_meta.as_ref(),
                self.region(),
                || {
                    e.index > self.raft_state.last_index
                        && self.region_match_preprocessed()
                        && !self.is_applying_snapshot()
                        && !ctx.global.destroying.contains(&self.get_region_id())
                },
            ) {
                ctx.persist.append_reorder_eligible_maintenance(
                    self.peer_id,
                    self.get_region_id(),
                    self.keyspace_id,
                    e,
                );
            } else {
                ctx.persist.append_raft_log(
                    self.peer_id,
                    self.get_region_id(),
                    self.keyspace_id,
                    e,
                );
            }
        }
        let last_entry = entries.last().unwrap();
        self.raft_state.last_index = last_entry.get_index();
        self.last_term = last_entry.get_term();
    }

    /// Returns the parent referenced by this peer's current recovery metadata.
    pub fn recovery_parent_id(&self, raft_wb: &rfengine::WriteBatch) -> Option<u64> {
        self.recovery_dependency(raft_wb).map(|edge| edge.parent.id)
    }

    /// Captures the dependency before snapshot or destroy replaces its
    /// metadata.
    ///
    /// A peer created by a Raft message can acquire split metadata before it
    /// initializes its own shard meta. Consult the current write batch or
    /// rfengine in that case so snapshot and destroy do not miss its
    /// dependency.
    pub(super) fn recovery_dependency(
        &self,
        raft_wb: &rfengine::WriteBatch,
    ) -> Option<RecoveryDependency> {
        if let Some(meta) = &self.shard_meta {
            return RecoveryDependency::from_meta(meta, self.get_region_id());
        }
        let meta = if raft_wb
            .get_state(self.peer_id, KV_ENGINE_META_KEY)
            .is_some()
        {
            load_engine_meta_from_wb(raft_wb, self.store_id, self.peer_id)
        } else {
            load_engine_meta(&self.engines.raft, self.store_id, self.peer_id)
        };
        RecoveryDependency::from_meta(meta.as_ref()?, self.get_region_id())
    }

    /// The last index of raft logs that have been applied and persisted to the
    /// state machine.
    pub(crate) fn data_persisted_log_index(&self) -> Option<u64> {
        self.shard_meta
            .as_ref()
            .map(|meta| meta.data_persisted_log_index())
    }

    pub(crate) fn get_preprocessed_region(&self) -> &metapb::Region {
        self.preprocessed_region
            .as_ref()
            .unwrap_or_else(|| self.region())
    }

    pub(crate) fn region_match_preprocessed(&self) -> bool {
        self.preprocessed_region
            .as_ref()
            .map(|p| p.get_region_epoch() == self.region.get_region_epoch())
            .unwrap_or(true)
    }

    pub(crate) fn get_encryption_state(&self) -> EncryptionState {
        let Some(meta) = self.shard_meta.as_ref() else {
            return EncryptionState::Disabled;
        };
        encryption_state_from_shard_properties(
            &meta.get_properties_pb(),
            self.engines.kv.get_encryption_key_manager(),
            &self.engines.kv.get_master_key(),
            Some(meta.range.keyspace_id),
        )
    }

    /// Clean async fetch result for a given low index
    pub fn clean_async_fetch_res(&mut self, low: u64) {
        if self.async_fetch_results.borrow_mut().remove(&low).is_some() {
            // Track fetch unused metric when cleaning up async fetch results
            self.async_fetch_stats.fetch_unused.update(|m| m + 1);
        }
    }

    /// Update async fetch result for a given low index
    pub fn update_async_fetch_res(&mut self, low: u64, res: Option<Box<RaftlogFetchResult>>) {
        // Avoid borrow conflict by checking and updating in one borrow
        let should_update = {
            let fetch_results = self.async_fetch_results.borrow();
            matches!(
                fetch_results.get(&low),
                Some(RaftlogFetchState::Fetching(_))
            )
        };

        if should_update {
            let mut fetch_results = self.async_fetch_results.borrow_mut();
            if let Some(res) = res {
                // Track duration if this was a fetching task
                if let Some(RaftlogFetchState::Fetching(start_time)) = fetch_results.get(&low) {
                    let duration = start_time.elapsed().as_secs_f64();
                    crate::store::metrics::RAFT_ENTRY_FETCHES_TASK_DURATION_HISTOGRAM
                        .observe(duration);
                }
                fetch_results.insert(low, RaftlogFetchState::Fetched(res));
            } else {
                fetch_results.remove(&low);
            }
        }
    }
}

fn init_raft_state(
    raft_engine: &rfengine::RfEngine,
    peer_id: u64,
    region: &metapb::Region,
) -> Result<RaftState> {
    let mut rs = RaftState::default();
    if region.peers.is_empty() {
        return Ok(rs);
    }
    let rs_key = raft_state_key(region.get_region_epoch().get_version());
    let rs_val = raft_engine.get_state(peer_id, rs_key.chunk());
    if let Some(val) = rs_val {
        rs.unmarshal(&val);
    } else {
        // newly split region must have initialized raft state in preprocess.
        debug_assert!(false);
    }
    Ok(rs)
}

fn init_apply_state(kv_engine: &kvengine::Engine, region: &metapb::Region) -> RaftApplyState {
    if region.get_peers().is_empty() {
        return RaftApplyState::new(0, 0);
    }
    if let Some(shard) = kv_engine.get_shard(region.get_id()) {
        let mut term_bin = shard.get_property(TERM_KEY).unwrap();
        let applied_index = shard.get_write_sequence();
        return RaftApplyState::new(applied_index, term_bin.get_u64_le());
    }
    RaftApplyState::new(RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM)
}

fn init_truncated_state(
    raft_engine: &rfengine::RfEngine,
    peer_id: u64,
    region: &metapb::Region,
) -> RaftTruncatedState {
    match load_raft_truncated_state(raft_engine, peer_id) {
        Some(ts) if ts.truncated_index != rfengine::TRUNCATE_ALL_INDEX => ts,
        _ => {
            let mut ts = RaftTruncatedState::default();
            if !region.get_peers().is_empty() {
                ts.truncated_index = RAFT_INIT_LOG_INDEX;
                ts.truncated_index_term = RAFT_INIT_LOG_TERM;
            }
            ts
        }
    }
}

fn init_last_term(
    engines: &Engines,
    peer_id: u64,
    region: &metapb::Region,
    raft_state: RaftState,
) -> Result<u64> {
    let last_index = raft_state.last_index;
    if last_index == 0 {
        return Ok(0);
    } else if last_index == RAFT_INIT_LOG_INDEX {
        return Ok(RAFT_INIT_LOG_TERM);
    } else {
        assert!(last_index > RAFT_INIT_LOG_INDEX)
    }
    let term = engines.raft.get_term(peer_id, last_index);
    if let Some(term) = term {
        return Ok(term);
    }
    if let Some(shard) = engines.kv.get_shard(region.get_id()) {
        let term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        return Ok(term);
    }
    Err(box_err!(
        "region {} at index {} doesn't exists, may lost data",
        region.get_id(),
        last_index
    ))
}

// When we bootstrap the region we must call this to initialize region local
// state first.
pub fn write_initial_raft_state(
    raft_wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    region_id: u64,
    region_version: u64,
    keyspace_id: u32,
) {
    let raft_state = RaftState {
        last_index: RAFT_INIT_LOG_INDEX,
        vote: 0,
        term: RAFT_INIT_LOG_TERM,
        commit: RAFT_INIT_LOG_INDEX,
        last_preprocessed_index: RAFT_INIT_LOG_INDEX,
    };
    raft_wb.set_state(
        peer_id,
        region_id,
        keyspace_id,
        &raft_state_key(region_version),
        &raft_state.marshal(),
    );
}

pub fn write_peer_state(
    raft_wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    region: &metapb::Region,
    peer_state: PeerState,
    merge_state: Option<MergeState>,
) {
    let store_id = region
        .get_peers()
        .iter()
        .find(|p| p.id == peer_id)
        .map(|p| p.store_id)
        .unwrap_or(0);
    let tag = PeerTag::new(store_id, RegionIdVer::from_region(region));
    info!("{} write peer state", tag);
    let mut region_state = RegionLocalState::default();
    region_state.set_state(peer_state);
    region_state.set_region(region.clone());
    if let Some(merge_state) = merge_state {
        region_state.set_merge_state(merge_state);
    }
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
    let state_bin = region_state.write_to_bytes().unwrap();
    let epoch = region.get_region_epoch();
    let key = region_state_key(epoch.get_version());
    raft_wb.set_state(peer_id, region.get_id(), keyspace_id, &key, &state_bin);
}

// write_engine_meta write the latest meta to rfengine. The
// `KV_ENGINE_META_DIFF_KEY` will be cleared.
pub fn write_engine_meta(raft_wb: &mut rfengine::WriteBatch, peer_id: u64, meta: &ShardMeta) {
    info!("{} write_engine_meta, sequence: {}", meta.tag(), meta.seq);
    write_engine_meta_bytes(
        raft_wb,
        peer_id,
        meta.id,
        meta.range.keyspace_id,
        &meta.marshal(),
    );
}

#[inline]
pub fn write_engine_meta_bytes(
    raft_wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    region_id: u64,
    keyspace_id: u32,
    meta: &[u8],
) {
    raft_wb.set_state(peer_id, region_id, keyspace_id, KV_ENGINE_META_KEY, meta);
    raft_wb.set_state(
        peer_id,
        region_id,
        keyspace_id,
        KV_ENGINE_META_DIFF_KEY,
        &[],
    );
    raft_wb.set_state(
        peer_id,
        region_id,
        keyspace_id,
        KV_ENGINE_META_SNAP_DIFF_KEY,
        &[],
    );
}

const ENGINE_META_DIFF_FORMAT_VERSION: u32 = 1;

pub fn write_engine_meta_diff(
    raft: &rfengine::RfEngine,
    raft_wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    shard_meta: &ShardMeta,
    cs: Option<&kvenginepb::ChangeSet>,
    rewrite_percent: usize,
) {
    let shard_id = shard_meta.id;
    let shard_ver = shard_meta.ver;
    let store_id = raft.get_engine_id();
    let snap_diff_cs = shard_meta.new_snapshot_diff_pb();
    info!(
        "{}:{}:{} write_engine_meta_diff, sequence: {}",
        store_id, shard_id, shard_ver, shard_meta.seq
    );
    raft_wb.set_state(
        peer_id,
        shard_id,
        shard_meta.range.keyspace_id,
        KV_ENGINE_META_SNAP_DIFF_KEY,
        &snap_diff_cs.write_to_bytes().unwrap(),
    );
    let Some(cs) = cs else {
        return;
    };

    let diffs = get_states_from_wb_or_engine(raft, raft_wb, peer_id, KV_ENGINE_META_DIFF_KEY);
    let snap_diff =
        get_states_from_wb_or_engine(raft, raft_wb, peer_id, KV_ENGINE_META_SNAP_DIFF_KEY);
    let persisted_diffs = decode_persisted_engine_meta_diffs(diffs.as_deref());
    let has_legacy_diffs =
        persisted_diffs.format_version == 0 && !persisted_diffs.change_sets.is_empty();
    let last_seq = persisted_diffs
        .change_sets
        .last()
        .map_or(0, kvenginepb::ChangeSet::get_sequence);
    let snap_diff = decode_snapshot_diff(snap_diff.as_deref(), last_seq);

    let mut merged_diffs = persisted_diffs.clone();
    if let Some(snap_diff) = &snap_diff {
        merged_diffs.change_sets.push(snap_diff.clone());
    }
    merged_diffs.change_sets.push(cs.clone());
    merged_diffs.format_version = ENGINE_META_DIFF_FORMAT_VERSION;

    let shard_meta_bin = get_states_from_wb_or_engine(raft, raft_wb, peer_id, KV_ENGINE_META_KEY)
        .unwrap_or_else(|| panic!("{} shard meta not exists", shard_meta.tag()));
    let shard_meta_size = shard_meta_bin.len();
    let need_rewrite = has_legacy_diffs
        || merged_diffs.compute_size() as usize > shard_meta_size * rewrite_percent / 100;
    if need_rewrite {
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set.merge_from_bytes(&shard_meta_bin).unwrap();
        let mut rebuilt = ShardMeta::new(store_id, &change_set);
        replay_engine_meta_diffs(&mut rebuilt, &persisted_diffs, snap_diff.as_ref());
        rebuilt.apply_change_set(cs);
        write_engine_meta(raft_wb, peer_id, &rebuilt);
    } else if !cs.has_snapshot_diff() && !cs.has_update_schema_meta() {
        raft_wb.set_state(
            peer_id,
            shard_id,
            shard_meta.range.keyspace_id,
            KV_ENGINE_META_DIFF_KEY,
            &merged_diffs.write_to_bytes().unwrap(),
        );
    }
}

fn get_states_from_wb_or_engine(
    raft: &rfengine::RfEngine,
    raft_wb: &rfengine::WriteBatch,
    peer_id: u64,
    key: &[u8],
) -> Option<Bytes> {
    match raft_wb.get_state(peer_id, key) {
        Some([]) => None,
        Some(value) => Some(Bytes::copy_from_slice(value)),
        None => raft.get_state(peer_id, key),
    }
}

fn decode_persisted_engine_meta_diffs(diffs: Option<&[u8]>) -> kvenginepb::ChangeSets {
    let mut persisted_diffs = kvenginepb::ChangeSets::default();
    if let Some(diffs) = diffs.filter(|bytes| !bytes.is_empty()) {
        persisted_diffs.merge_from_bytes(diffs).unwrap();
    }
    persisted_diffs
}

fn decode_snapshot_diff(snap_diff: Option<&[u8]>, last_seq: u64) -> Option<kvenginepb::ChangeSet> {
    let snap_diff = snap_diff.filter(|bytes| !bytes.is_empty())?;
    let mut cs = kvenginepb::ChangeSet::default();
    cs.merge_from_bytes(snap_diff).unwrap();
    (cs.get_sequence() >= last_seq).then_some(cs)
}

fn replay_engine_meta_diffs(
    shard_meta: &mut ShardMeta,
    diffs: &kvenginepb::ChangeSets,
    snap_diff: Option<&kvenginepb::ChangeSet>,
) -> bool {
    let legacy = diffs.format_version == 0;
    for cs in &diffs.change_sets {
        if legacy {
            shard_meta.apply_legacy_change_set(cs);
        } else {
            shard_meta.apply_change_set(cs);
        }
    }
    if let Some(snap_diff) = snap_diff {
        shard_meta.apply_change_set(snap_diff);
    }
    !diffs.change_sets.is_empty() || snap_diff.is_some()
}

pub(crate) fn write_raft_state(
    raft_wb: &mut rfengine::WriteBatch,
    peer_id: u64,
    meta: &ShardMeta,
    raft_state: &RaftState,
) {
    // The meta's version is the latest region version, use it to persist raft
    // state.
    let key = raft_state_key(meta.ver);
    raft_wb.set_state(
        peer_id,
        meta.id,
        meta.range.keyspace_id,
        &key,
        &raft_state.marshal(),
    );
}

/// Loads shard metadata and its diffs from the same applied batch view.
pub fn load_engine_meta(
    raft: &rfengine::RfEngine,
    store_id: u64,
    peer_id: u64,
) -> Option<ShardMeta> {
    let (mut base, mut diffs, mut snap_diff) = (None, None, None);
    raft.iterate_peer_states(peer_id, false, |key, value| {
        match key.as_ref() {
            KV_ENGINE_META_KEY => base = Some(value.clone()),
            KV_ENGINE_META_DIFF_KEY => diffs = Some(value.clone()),
            KV_ENGINE_META_SNAP_DIFF_KEY => snap_diff = Some(value.clone()),
            _ => {}
        }
        true
    });
    Some(decode_engine_meta(
        store_id,
        &base.filter(|value| !value.is_empty())?,
        diffs.as_deref(),
        snap_diff.as_deref(),
    ))
}

/// Decodes shard meta from a WAL write batch and applies persisted meta diffs.
pub fn load_engine_meta_from_wb(
    wb: &rfengine::WriteBatch,
    store_id: u64,
    peer_id: u64,
) -> Option<ShardMeta> {
    let base = wb.get_state(peer_id, KV_ENGINE_META_KEY)?;
    if base.is_empty() {
        return None;
    }
    Some(decode_engine_meta(
        store_id,
        base,
        wb.get_state(peer_id, KV_ENGINE_META_DIFF_KEY),
        wb.get_state(peer_id, KV_ENGINE_META_SNAP_DIFF_KEY),
    ))
}

/// Reconstructs shard metadata from its base and persisted diffs.
pub(crate) fn decode_engine_meta(
    store_id: u64,
    base: &[u8],
    diffs: Option<&[u8]>,
    snap_diff: Option<&[u8]>,
) -> ShardMeta {
    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.merge_from_bytes(base).unwrap();
    let mut shard_meta = ShardMeta::new(store_id, &change_set);
    let persisted_diffs = decode_persisted_engine_meta_diffs(diffs);
    let last_seq = persisted_diffs
        .change_sets
        .last()
        .map_or(0, kvenginepb::ChangeSet::get_sequence);
    let snap_diff = decode_snapshot_diff(snap_diff, last_seq);
    if replay_engine_meta_diffs(&mut shard_meta, &persisted_diffs, snap_diff.as_ref()) {
        shard_meta.rebuild_txn_file_locks_from_properties();
    }
    shard_meta
}

pub fn encode_snap_data(region: &metapb::Region, change_set: &kvenginepb::ChangeSet) -> Bytes {
    let size1 = region.compute_size() as usize;
    let size2 = change_set.compute_size() as usize;
    let mut buf = BytesMut::with_capacity(4 + size1 + 4 + size2);
    buf.put_u32_le(size1 as u32);
    buf.extend_from_slice(&region.write_to_bytes().unwrap());
    buf.put_u32_le(size2 as u32);
    buf.extend_from_slice(&change_set.write_to_bytes().unwrap());
    buf.freeze()
}

/// Decodes the Region identity without loading the snapshot's file metadata.
pub fn decode_snap_region(data: &[u8]) -> Result<metapb::Region> {
    let size = LittleEndian::read_u32(data) as usize;
    let mut region = metapb::Region::default();
    region.merge_from_bytes(&data[4..4 + size])?;
    Ok(region)
}

pub fn decode_snap_data(data: &[u8]) -> Result<(metapb::Region, kvenginepb::ChangeSet)> {
    let region = decode_snap_region(data)?;
    let mut offset = 4 + LittleEndian::read_u32(data) as usize;
    let size2 = LittleEndian::read_u32(&data[offset..]) as usize;
    offset += 4;
    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.merge_from_bytes(&data[offset..(offset + size2)])?;
    Ok((region, change_set))
}

pub fn load_last_peer_state(raft: &rfengine::RfEngine, peer_id: u64) -> Option<RegionLocalState> {
    raft.get_last_state_with_prefix(peer_id, REGION_META_KEY_PREFIX)
        .map(|v| {
            let mut state = RegionLocalState::default();
            state.merge_from_bytes(&v).unwrap();
            state
        })
}

pub fn load_apply_state(kv_engine: &kvengine::Engine, region_id: u64) -> RaftApplyState {
    if let Some(shard) = kv_engine.get_shard(region_id) {
        let mut term_bin = shard.get_property(TERM_KEY).unwrap();
        let applied_index = shard.get_write_sequence();
        return RaftApplyState::new(applied_index, term_bin.get_u64_le());
    }
    RaftApplyState::new(RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM)
}

pub fn load_raft_truncated_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Option<RaftTruncatedState> {
    raft.get_state(peer_id, RAFT_TRUNCATED_STATE_KEY).map(|v| {
        let mut state = RaftTruncatedState::default();
        state.unmarshal(&v);
        state
    })
}

pub fn load_raft_engine_meta(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Option<kvenginepb::ChangeSet> {
    let shard_meta = load_engine_meta(raft, 0, peer_id)?;
    Some(shard_meta.to_change_set())
}

pub fn load_peer_raft_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    region_version: u64,
) -> Option<RaftState> {
    let raft_state_key = rfengine::raft_state_key(region_version);
    let raft_state_val = raft.get_state(peer_id, &raft_state_key)?;
    let mut raft_state = RaftState::default();
    raft_state.unmarshal(raft_state_val.as_ref());
    Some(raft_state)
}

pub fn load_last_raft_state(raft: &rfengine::RfEngine, peer_id: u64) -> Option<RaftState> {
    raft.get_last_state_with_prefix(peer_id, &[RAFT_STATE_KEY_BYTE])
        .map(|v| {
            let mut raft_state = RaftState::default();
            raft_state.unmarshal(&v);
            raft_state
        })
}

pub fn load_last_raft_state_from_wb(wb: &rfengine::WriteBatch, peer_id: u64) -> Option<RaftState> {
    let bin = wb.get_latest_state(peer_id, &[RAFT_STATE_KEY_BYTE])?;
    if bin.is_empty() {
        return None;
    }
    let mut raft_state = RaftState::default();
    raft_state.unmarshal(bin);
    Some(raft_state)
}

pub fn collect_prefix_regions(
    raft: &rfengine::RfEngine,
    prefix: &[u8],
) -> Option<Vec<(u64, u64, u64, u32)>> {
    let region_peers = raft.get_region_peer_map();
    let mut prefix_peers = vec![];
    for (region_id, peer_id) in region_peers {
        if region_id == 0 {
            continue;
        }
        let engine_meta = match load_raft_engine_meta(raft, peer_id) {
            Some(cs) => cs,
            None => continue,
        };
        let snap = engine_meta.get_snapshot();
        let start = snap.get_outer_start();
        let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(start).unwrap_or_default();
        if start.starts_with(prefix) {
            prefix_peers.push((peer_id, region_id, engine_meta.shard_ver, keyspace_id));
        }
    }
    Some(prefix_peers)
}

pub fn load_region_state(
    rf: &rfengine::RfEngine,
    peer_id: u64,
    ver: u64,
) -> Option<RegionLocalState> {
    let region_state_key = region_state_key(ver);
    let region_state_val = rf.get_state(peer_id, region_state_key.chunk())?;
    let mut region_local_state = RegionLocalState::new();
    region_local_state
        .merge_from_bytes(&region_state_val)
        .unwrap();
    Some(region_local_state)
}

fn validate_states(
    peer_id: u64,
    region: &metapb::Region,
    raft_state: &RaftState,
    apply_state: &RaftApplyState,
) -> Result<()> {
    let commit_index = raft_state.get_commit();
    let applied_index = apply_state.get_applied_index();
    if applied_index > commit_index {
        info!("applied index is larger than recorded commit index";
            "region_id" => region.get_id(),
            "peer_id" => peer_id,
            "apply" => applied_index,
            "commit" => commit_index);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;
    use tikv_util::worker::LazyWorker;

    use super::*;

    fn new_uninitialized_storage_with_split_meta() -> (PeerStorage, ShardMeta, TempDir) {
        let (engines, tmp_dir) = crate::store::tests::new_test_engines();
        let parent = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let meta = ShardMeta::new_split(
            2,
            parent.ver + 1,
            &[],
            &[],
            &kvenginepb::Properties::default(),
            Box::new(parent),
        );
        let mut region = metapb::Region::default();
        region.set_id(meta.id);
        let read_worker = LazyWorker::new("test-parent-meta-read");
        let storage = PeerStorage::new(engines, region, 20, 1, read_worker.scheduler()).unwrap();
        assert!(!storage.is_initialized());
        (storage, meta, tmp_dir)
    }

    #[test]
    fn test_uninitialized_peer_uses_pending_parent_before_engine_parent() {
        let (storage, mut meta, _tmp_dir) = new_uninitialized_storage_with_split_meta();
        let mut persisted = rfengine::WriteBatch::new();
        write_engine_meta(&mut persisted, storage.peer_id, &meta);
        storage.engines.raft.write(persisted).unwrap();
        assert_eq!(
            storage.recovery_parent_id(&rfengine::WriteBatch::new()),
            Some(1)
        );

        // A later split transition in the current batch supersedes the engine's
        // older dependency even though the peer is still uninitialized.
        meta.parent.as_mut().unwrap().id = 3;
        let mut pending = rfengine::WriteBatch::new();
        write_engine_meta(&mut pending, storage.peer_id, &meta);
        assert_eq!(storage.recovery_parent_id(&pending), Some(3));
        assert!(!storage.is_initialized());
    }

    #[test]
    fn test_pending_meta_tombstone_does_not_restore_engine_parent() {
        let (storage, meta, _tmp_dir) = new_uninitialized_storage_with_split_meta();
        let mut persisted = rfengine::WriteBatch::new();
        write_engine_meta(&mut persisted, storage.peer_id, &meta);
        storage.engines.raft.write(persisted).unwrap();

        // The pending tombstone is an explicit removal, not missing metadata
        // that should fall back to the old parent stored in rfengine.
        let mut pending = rfengine::WriteBatch::new();
        pending.set_state(
            storage.peer_id,
            meta.id,
            meta.range.keyspace_id,
            KV_ENGINE_META_KEY,
            &[],
        );
        assert_eq!(storage.recovery_parent_id(&pending), None);
        assert_eq!(
            storage.recovery_parent_id(&rfengine::WriteBatch::new()),
            Some(1)
        );
    }

    #[test]
    fn test_initialized_peer_keeps_current_parent_over_pending_metadata() {
        let (mut storage, mut meta, _tmp_dir) = new_uninitialized_storage_with_split_meta();
        let mut pending = rfengine::WriteBatch::new();
        write_engine_meta(&mut pending, storage.peer_id, &meta);

        meta.parent.as_mut().unwrap().id = 3;
        storage.shard_meta = Some(meta);
        assert_eq!(storage.recovery_parent_id(&pending), Some(3));

        // An initialized replacement snapshot has no parent, regardless of
        // older metadata still visible in the write batch.
        storage.shard_meta.as_mut().unwrap().parent = None;
        assert_eq!(storage.recovery_parent_id(&pending), None);
    }

    fn encoded_table_row_key(table_id: i64, handle: i64) -> Vec<u8> {
        tidb_query_datatype::codec::table::encode_row_key(table_id, handle)
    }

    fn new_legacy_table_create(
        id: u64,
        table_id: i64,
        start_handle: i64,
        end_handle: i64,
    ) -> kvenginepb::TableCreate {
        let mut tbl = kvenginepb::TableCreate::default();
        tbl.set_id(id);
        tbl.set_cf(kvengine::WRITE_CF as i32);
        tbl.set_level(3);
        tbl.set_smallest(encoded_table_row_key(table_id, start_handle));
        tbl.set_biggest(encoded_table_row_key(table_id, end_handle));
        tbl
    }

    fn new_legacy_base_meta(store_id: u64, shard_id: u64, keyspace_id: u32) -> ShardMeta {
        let mut cs = kvenginepb::ChangeSet::default();
        cs.set_shard_id(shard_id);
        cs.set_shard_ver(1);
        cs.set_sequence(100);
        let snap = cs.mut_snapshot();
        let start = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        let mut end = start.clone();
        *end.last_mut().unwrap() += 1;
        snap.set_outer_start(start);
        snap.set_outer_end(end);
        snap.set_inner_key_off(api_version::api_v2::KEYSPACE_PREFIX_LEN as u32);
        snap.set_data_sequence(100);
        snap.set_columnar_table_ids(vec![31]);
        snap.set_columnar_l2_snap_version(10);
        let schema = snap.mut_schema_meta();
        schema.set_keyspace_id(keyspace_id);
        schema.set_file_id(700);
        schema.set_version(10);
        for i in 0..80u64 {
            snap.mut_table_creates().push(new_legacy_table_create(
                1000 + i,
                99,
                (i * 10 + 1) as i64,
                (i * 10 + 5) as i64,
            ));
        }
        ShardMeta::new(store_id, &cs)
    }

    fn encode_unmarked_diffs(diffs: &[kvenginepb::ChangeSet]) -> Vec<u8> {
        let mut change_sets = kvenginepb::ChangeSets::default();
        change_sets.set_change_sets(diffs.to_vec().into());
        // Pre-upgrade ChangeSets leave format_version unset (0).
        assert_eq!(change_sets.format_version, 0);
        change_sets.write_to_bytes().unwrap()
    }

    #[test]
    fn test_legacy_meta_diff_replay_matches_full_snapshot_and_upgrades() {
        use tikv_util::thread_group;

        use crate::store::{
            PreprocessContext, PreprocessRef, PreprocessResult, initial_region,
            tests::new_test_peer_env,
        };

        let store_id = 1;
        let peer_id = 10;
        let shard_id = 10;
        let keyspace_id = 42;

        let base = new_legacy_base_meta(store_id, shard_id, keyspace_id);
        let base_bytes = base.marshal();

        // Seq 101: pre-upgrade columnar build adds table 30 alongside 31.
        let mut cs_build = kvenginepb::ChangeSet::default();
        cs_build.set_shard_id(shard_id);
        cs_build.set_shard_ver(1);
        cs_build.set_sequence(101);
        {
            let comp = cs_build.mut_columnar_compaction();
            comp.set_target_level(2);
            comp.set_snap_version(20);
            comp.set_columnar_table_ids(vec![30]);
        }

        // Seq 102: pre-upgrade ingest adds WRITE_CF L3 SST 901 and L0 905 into table
        // 30.
        let mut cs_ingest_legacy = kvenginepb::ChangeSet::default();
        cs_ingest_legacy.set_shard_id(shard_id);
        cs_ingest_legacy.set_shard_ver(1);
        cs_ingest_legacy.set_sequence(102);
        {
            let ingest = cs_ingest_legacy.mut_ingest_files();
            ingest
                .mut_table_creates()
                .push(new_legacy_table_create(901, 30, 1, 10));
            let mut l0 = kvenginepb::L0Create::default();
            l0.set_id(905);
            l0.set_smallest(encoded_table_row_key(30, 11));
            l0.set_biggest(encoded_table_row_key(30, 20));
            ingest.mut_l0_creates().push(l0);
        }

        // Seq 103: pre-upgrade row major compaction replaces SST 901 with SST 902.
        let mut cs_major_legacy = kvenginepb::ChangeSet::default();
        cs_major_legacy.set_shard_id(shard_id);
        cs_major_legacy.set_shard_ver(1);
        cs_major_legacy.set_sequence(103);
        {
            let tc = cs_major_legacy.mut_major_compaction().mut_sstable_change();
            let mut del = kvenginepb::TableDelete::default();
            del.set_id(901);
            del.set_level(3);
            del.set_cf(kvengine::WRITE_CF as i32);
            tc.mut_table_deletes().push(del);
            tc.mut_table_creates()
                .push(new_legacy_table_create(902, 30, 1, 10));
        }

        // Seq 101 comparison: full legacy checkpoint vs unmarked base + diff.
        let mut expected_101 = base.clone();
        expected_101.apply_legacy_change_set(&cs_build);
        let full_101 = decode_engine_meta(store_id, &expected_101.marshal(), None, None);
        let diff_101 = decode_engine_meta(
            store_id,
            &base_bytes,
            Some(&encode_unmarked_diffs(&[cs_build.clone()])),
            None,
        );
        assert_eq!(full_101.columnar_table_ids, vec![30, 31]);
        assert_eq!(diff_101.columnar_table_ids, vec![30, 31]);
        assert_eq!(full_101.to_change_set().get_snapshot().columnar_revision, 0);
        assert_eq!(diff_101.to_change_set().get_snapshot().columnar_revision, 0);

        // Apply the same post-upgrade ingest and check one stamped L0 conversion on
        // both.
        let mut cs_post_ingest = kvenginepb::ChangeSet::default();
        cs_post_ingest.set_shard_id(shard_id);
        cs_post_ingest.set_shard_ver(1);
        cs_post_ingest.set_sequence(105);
        cs_post_ingest
            .mut_ingest_files()
            .mut_table_creates()
            .push(new_legacy_table_create(910, 30, 21, 30));
        let mut full_101_next = full_101.clone();
        let mut diff_101_next = diff_101.clone();
        full_101_next.apply_change_set(&cs_post_ingest);
        diff_101_next.apply_change_set(&cs_post_ingest);

        let mut stamped_l0 = kvenginepb::ColumnarCompaction::default();
        stamped_l0.set_target_level(0);
        stamped_l0.set_snap_version(30);
        stamped_l0.set_row_ssts(vec![910]);
        stamped_l0.set_input_columnar_revision(0);
        let input_schema = stamped_l0.mut_input_schema();
        input_schema.set_keyspace_id(keyspace_id);
        input_schema.set_file_id(700);
        input_schema.set_version(10);
        assert!(!full_101_next.is_duplicated_columnar_compaction(&stamped_l0));
        assert!(!diff_101_next.is_duplicated_columnar_compaction(&stamped_l0));

        // Seq 102 comparison: legacy ingest invalidates table 30 without queuing
        // pending inputs.
        let mut expected_102 = expected_101.clone();
        expected_102.apply_legacy_change_set(&cs_ingest_legacy);
        let full_102 = decode_engine_meta(store_id, &expected_102.marshal(), None, None);
        let diff_102 = decode_engine_meta(
            store_id,
            &base_bytes,
            Some(&encode_unmarked_diffs(&[
                cs_build.clone(),
                cs_ingest_legacy.clone(),
            ])),
            None,
        );
        for meta in [&full_102, &diff_102] {
            assert_eq!(meta.columnar_table_ids, vec![31]);
            assert!(meta.unconverted_ingest_files.is_empty());
            assert!(meta.unconverted_l0s.is_empty());
            kvengine::validate_pending_ingests(meta.to_change_set().get_snapshot()).unwrap();
        }

        // Seq 103 comparison: replacing 901 with 902 in unmarked diffs leaves no
        // dangling SST.
        let mut expected_103 = expected_102.clone();
        expected_103.apply_legacy_change_set(&cs_major_legacy);
        let full_103 = decode_engine_meta(store_id, &expected_103.marshal(), None, None);
        let legacy_diffs_103 = encode_unmarked_diffs(&[
            cs_build.clone(),
            cs_ingest_legacy.clone(),
            cs_major_legacy.clone(),
        ]);
        let diff_103 = decode_engine_meta(store_id, &base_bytes, Some(&legacy_diffs_103), None);

        // Catch up from index 100 via Raft and reload the resulting metadata.
        let previous = thread_group::current_properties();
        thread_group::set_properties(Some(Default::default()));
        tikv_util::defer!(thread_group::set_properties(previous));
        let region = initial_region(store_id, shard_id, peer_id);
        let (mut fsm, mut raft_ctx, _dir) = new_test_peer_env(&region, None);
        fsm.peer.mut_store().shard_meta = Some(base);
        let mut ctx = PreprocessContext::from_raft_context(&mut raft_ctx);
        let mut peer = PreprocessRef::from_peer(&mut fsm.peer);
        for mut cs in [cs_build, cs_ingest_legacy, cs_major_legacy] {
            let entry = Entry {
                index: cs.sequence,
                ..Default::default()
            };
            cs.clear_sequence();
            let result = peer.preprocess_change_set(&mut ctx, &entry, cs, false);
            assert!(matches!(result, PreprocessResult::Ok), "{:?}", result);
        }
        let replayed = load_engine_meta_from_wb(&ctx.writes, store_id, peer_id).unwrap();
        for meta in [&full_103, &diff_103, &replayed] {
            assert_eq!(meta.columnar_table_ids, vec![31]);
            assert!(meta.unconverted_ingest_files.is_empty());
            assert!(meta.unconverted_l0s.is_empty());
            let cs = meta.to_change_set();
            let snap = cs.get_snapshot();
            assert_eq!(snap.columnar_revision, 0);
            assert!(!snap.get_table_creates().iter().any(|t| t.id == 901));
            assert!(snap.get_table_creates().iter().any(|t| t.id == 902));
            kvengine::validate_pending_ingests(snap).unwrap();
        }

        // Legacy DestroyRange and ClearColumnar in unmarked diffs also keep
        // columnar_revision = 0.
        let mut cs_clear_legacy = kvenginepb::ChangeSet::default();
        cs_clear_legacy.set_shard_id(shard_id);
        cs_clear_legacy.set_shard_ver(1);
        cs_clear_legacy.set_sequence(108);
        cs_clear_legacy
            .mut_clear_columnar_with_restore_version()
            .set_restore_version(2);
        let diff_clear = decode_engine_meta(
            store_id,
            &base_bytes,
            Some(&encode_unmarked_diffs(&[cs_clear_legacy])),
            None,
        );
        assert!(diff_clear.columnar_table_ids.is_empty());
        assert_eq!(
            diff_clear.to_change_set().get_snapshot().columnar_revision,
            0
        );

        // Cross the upgrade boundary in a real RfEngine: first new edit forces a
        // checkpoint, subsequent edits persist under format_version = 1 and
        // survive restarts & rewrites.
        let (engines, _tmp_dir) = crate::store::tests::new_test_engines();
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(
            peer_id,
            shard_id,
            keyspace_id,
            KV_ENGINE_META_KEY,
            &base_bytes,
        );
        wb.set_state(
            peer_id,
            shard_id,
            keyspace_id,
            KV_ENGINE_META_DIFF_KEY,
            &legacy_diffs_103,
        );
        engines.raft.write(wb).unwrap();

        let mut loaded = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
        assert_eq!(loaded.columnar_table_ids, vec![31]);
        assert!(loaded.unconverted_ingest_files.is_empty());
        assert_eq!(loaded.to_change_set().get_snapshot().columnar_revision, 0);

        // First post-upgrade ingest for table 31 must rewrite legacy diffs even with
        // high threshold.
        let mut cs_new_1 = kvenginepb::ChangeSet::default();
        cs_new_1.set_shard_id(shard_id);
        cs_new_1.set_shard_ver(1);
        cs_new_1.set_sequence(104);
        cs_new_1
            .mut_ingest_files()
            .mut_table_creates()
            .push(new_legacy_table_create(903, 31, 1, 10));
        loaded.apply_change_set(&cs_new_1);
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta_diff(
            &engines.raft,
            &mut wb,
            peer_id,
            &loaded,
            Some(&cs_new_1),
            100,
        );
        assert_eq!(
            wb.get_state(peer_id, KV_ENGINE_META_DIFF_KEY),
            Some(&[][..])
        );
        engines.raft.write(wb).unwrap();

        let mut reloaded = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
        assert_eq!(reloaded.unconverted_ingest_files, vec![903]);
        assert_eq!(reloaded.columnar_table_ids, vec![31]);
        kvengine::validate_pending_ingests(reloaded.to_change_set().get_snapshot()).unwrap();

        // Second post-upgrade ingest stays in KV_ENGINE_META_DIFF_KEY stamped with
        // format_version = 1.
        let mut cs_new_2 = kvenginepb::ChangeSet::default();
        cs_new_2.set_shard_id(shard_id);
        cs_new_2.set_shard_ver(1);
        cs_new_2.set_sequence(105);
        cs_new_2
            .mut_ingest_files()
            .mut_table_creates()
            .push(new_legacy_table_create(904, 31, 11, 20));
        reloaded.apply_change_set(&cs_new_2);
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta_diff(
            &engines.raft,
            &mut wb,
            peer_id,
            &reloaded,
            Some(&cs_new_2),
            100,
        );
        let raw_diffs = wb.get_state(peer_id, KV_ENGINE_META_DIFF_KEY).unwrap();
        let mut persisted = kvenginepb::ChangeSets::default();
        persisted.merge_from_bytes(raw_diffs).unwrap();
        assert_eq!(persisted.format_version, ENGINE_META_DIFF_FORMAT_VERSION);
        engines.raft.write(wb).unwrap();

        let mut reloaded_2 = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
        assert_eq!(reloaded_2.unconverted_ingest_files, vec![903, 904]);
        kvengine::validate_pending_ingests(reloaded_2.to_change_set().get_snapshot()).unwrap();

        // Post-upgrade columnar conversion in format v1 diff advances columnar_revision
        // and survives rewrite.
        let mut cs_conv = kvenginepb::ChangeSet::default();
        cs_conv.set_shard_id(shard_id);
        cs_conv.set_shard_ver(1);
        cs_conv.set_sequence(106);
        {
            let comp = cs_conv.mut_columnar_compaction();
            comp.set_target_level(0);
            comp.set_snap_version(30);
            comp.set_row_ssts(vec![903]);
            comp.set_input_columnar_revision(0);
            let input_schema = comp.mut_input_schema();
            input_schema.set_keyspace_id(keyspace_id);
            input_schema.set_file_id(700);
            input_schema.set_version(10);
        }
        assert!(!reloaded_2.is_duplicated_columnar_compaction(cs_conv.get_columnar_compaction()));
        reloaded_2.apply_change_set(&cs_conv);
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta_diff(
            &engines.raft,
            &mut wb,
            peer_id,
            &reloaded_2,
            Some(&cs_conv),
            100,
        );
        engines.raft.write(wb).unwrap();

        let mut reloaded_3 = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
        assert_eq!(reloaded_3.unconverted_ingest_files, vec![904]);
        assert_eq!(
            reloaded_3.to_change_set().get_snapshot().columnar_revision,
            106
        );
        assert!(reloaded_3.is_duplicated_columnar_compaction(cs_conv.get_columnar_compaction()));

        // Threshold rewrite after upgrade preserves format v1 columnar_revision and
        // pending queue.
        let mut cs_new_3 = kvenginepb::ChangeSet::default();
        cs_new_3.set_shard_id(shard_id);
        cs_new_3.set_shard_ver(1);
        cs_new_3.set_sequence(107);
        cs_new_3
            .mut_ingest_files()
            .mut_table_creates()
            .push(new_legacy_table_create(906, 31, 21, 30));
        reloaded_3.apply_change_set(&cs_new_3);
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta_diff(
            &engines.raft,
            &mut wb,
            peer_id,
            &reloaded_3,
            Some(&cs_new_3),
            1,
        );
        engines.raft.write(wb).unwrap();

        let reloaded_4 = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
        assert_eq!(reloaded_4.unconverted_ingest_files, vec![904, 906]);
        assert_eq!(
            reloaded_4.to_change_set().get_snapshot().columnar_revision,
            106
        );
        kvengine::validate_pending_ingests(reloaded_4.to_change_set().get_snapshot()).unwrap();
    }
}
