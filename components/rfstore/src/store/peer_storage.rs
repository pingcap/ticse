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
    RAFT_STATE_KEY_BYTE, RAFT_TRUNCATED_STATE_KEY, REGION_META_KEY_PREFIX, WITNESS_APPLY_STATE_KEY,
    raft_state_key, region_state_key,
};
use tikv_util::{box_err, debug, info, warn, worker::Scheduler};
use uuid::Uuid;

use crate::{
    errors::*,
    store::{
        Engines, PeerTag, RaftApplyState, RaftContext, RaftState, RaftTruncatedState, RegionIdVer,
        SLOW_LOG_DURATION, TERM_KEY, metrics::WITNESS_SNAPSHOT_COUNTER_VEC, worker::ReadTask,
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

const LOG_ONLY_SNAPSHOT_TRAILER: &[u8] = b"CSE_LOG_ONLY_SNAPSHOT_V1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SnapshotMode {
    Full,
    LogOnly,
}

pub(crate) struct RestoredSnapshot {
    pub(crate) change_set: kvenginepb::ChangeSet,
    pub(crate) ready_number: u64,
    pub(crate) mode: SnapshotMode,
}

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
    pub generation: Uuid,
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
            .field("generation", &self.generation)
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
    pub(crate) fetch_generation: Uuid,
    witness_budget_index: Option<u64>,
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
    // A witness may preprocess metadata ahead of IO. Do not publish a recovery
    // snapshot until the Ready carrying its latest metadata has persisted.
    pending_metadata_ready: u64,
    /// Boxed because it's set only while a snapshot is being applied. Inline,
    /// it would push every `PeerFsm` into a larger allocation size class.
    pub(crate) restored_snapshot: Option<Box<RestoredSnapshot>>,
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
                        generation: self.fetch_generation,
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
        if self.engines.kv.get_dfs().immutable_gc_enabled() && self.pending_metadata_ready != 0 {
            self.snapshot_not_ready_peers.borrow_mut().insert(to);
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        let local_is_witness = self
            .region()
            .get_peers()
            .iter()
            .find(|peer| peer.get_id() == self.peer_id)
            .is_some_and(|peer| peer.get_is_witness());
        let target = self
            .region()
            .get_peers()
            .iter()
            .find(|peer| peer.get_id() == to);
        let target_is_witness = target.is_some_and(|peer| peer.get_is_witness());
        // A recovering witness can restore a full voter from shared DFS files.
        // Data learners (including TiFlash) must wait for a full leader; they
        // must never receive a LogOnly snapshot. Unknown targets are rejected.
        if local_is_witness
            && (self.pending_metadata_ready != 0
                || target.is_none_or(|peer| {
                    !peer.get_is_witness() && peer.get_role() != metapb::PeerRole::Voter
                }))
        {
            debug!(
                "witness snapshot is not ready for target";
                "region" => self.tag(),
                "to" => to,
                "pending_metadata_ready" => self.pending_metadata_ready,
            );
            self.snapshot_not_ready_peers.borrow_mut().insert(to);
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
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
        // Metadata must describe a baseline at or above the retained prefix.
        // Otherwise installing it would leave a gap before the log suffix.
        if snap_index < self.truncated_index() {
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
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
        if self.engines.kv.get_dfs().immutable_gc_enabled() {
            let mut planned_root = rfengine::WriteBatch::new();
            let planned = super::witness_drain::DrainOwnerRecord::durable_snapshot_owner(
                &self.engines.raft,
                self.get_region_id(),
            )
            .and_then(|owner| {
                if owner.is_some()
                    && target.is_none_or(|peer| {
                        peer.get_is_witness() || peer.get_role() != metapb::PeerRole::Voter
                    })
                {
                    return Ok(super::file_refs::RecoverySnapshotPlan::Blocked);
                }
                super::file_refs::plan_recovery_snapshot_pin(
                    &self.engines.raft,
                    &mut planned_root,
                    self.get_region_id(),
                    to,
                    snap_index,
                    &change_set,
                    owner,
                )
            });
            if matches!(
                planned,
                Ok(super::file_refs::RecoverySnapshotPlan::Blocked) | Err(_)
            ) {
                warn!(
                    "recovery snapshot root is not admissible";
                    "region" => self.tag(),
                    "to" => to,
                    "plan" => ?planned,
                );
                self.snapshot_not_ready_peers.borrow_mut().insert(to);
                return Err(raft::Error::Store(
                    StorageError::SnapshotTemporarilyUnavailable,
                ));
            }
        }
        // The outgoing message path pins immutable DFS roots in the same
        // Ready batch and delays MsgSnapshot until that batch is durable.
        // Writing here would bypass an active Store owner and could send a
        // snapshot whose reference root was not covered by its finite ticket.
        let snap_data = if target_is_witness {
            WITNESS_SNAPSHOT_COUNTER_VEC.generate.inc();
            encode_log_only_snap_data(self.region(), &change_set)
        } else {
            encode_snap_data(self.region(), &change_set)
        };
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
        is_witness: bool,
        read_scheduler: Scheduler<ReadTask>,
    ) -> Result<PeerStorage> {
        super::file_refs::ensure_immutable_gc_mode(&engines.raft, engines.kv.get_dfs().as_ref())?;
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
        let raft_state = init_raft_state(&engines.raft, peer_id, &region)?;
        let apply_state = init_apply_state(&engines, &region, peer_id, is_witness, &raft_state)?;
        if is_witness {
            validate_witness_replay_interval(&engines.raft, peer_id, &raft_state, &apply_state)?;
        }
        let truncated_state = init_truncated_state(&engines.raft, peer_id, &region);
        let mut shard_meta: Option<ShardMeta> = None;
        if apply_state.applied_index > 0 {
            let mut meta = load_engine_meta(&engines.raft, store_id, peer_id).unwrap();
            if let Some(parent) = &meta.parent {
                engines.raft.add_dependent(parent.id, meta.id);
            }
            if !is_witness {
                meta.recover_txn_file_locks_from_kv(&engines.kv);
                meta.fix_table_meta_offset(&engines.kv);
            }
            super::file_refs::protect_restarted_peer(&engines, peer_id, &meta)?;
            shard_meta = Some(meta);
        }
        let last_term = init_last_term(&engines, peer_id, &region, raft_state)?;
        validate_states(peer_id, &region, &raft_state, &apply_state)?;
        let witness_budget_index = match engines
            .raft
            .get_state(peer_id, super::witness_log_budget::REQUIRED_KEY)
        {
            Some(value) if value.len() == 8 && LittleEndian::read_u64(&value) > 0 => {
                Some(LittleEndian::read_u64(&value))
            }
            Some(_) => return Err(box_err!("invalid witness budget adoption marker")),
            None => None,
        };
        Ok(PeerStorage {
            engines,
            peer_id,
            fetch_generation: Uuid::new_v4(),
            witness_budget_index,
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
            pending_metadata_ready: 0,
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

    /// Returns the recoverable prefix for LogOnly GC. The control cursor is
    /// not a data boundary: only a persisted, initial-flushed ShardMeta can
    /// prove that shared DFS files replace the removed data log entries.
    pub(crate) fn witness_gc_limit(&self) -> Option<u64> {
        self.recovery_checkpoint_index()
            .map(|index| index.min(self.applied_index()))
    }

    /// Pressure accounts only for logs which still exist. A split child's
    /// initialized truncation is not a newly recoverable data checkpoint.
    pub(crate) fn witness_pressure_progress(
        &self,
    ) -> super::witness_pressure::WitnessPressureProgress {
        super::witness_pressure::WitnessPressureProgress {
            data_persisted_index: self.data_persisted_log_index().unwrap_or_default(),
            control_applied_index: self.applied_index(),
            truncated_index: self.truncated_index(),
        }
    }

    /// Shared-DFS baseline whose metadata has crossed the ordinary Ready
    /// durability barrier. Callers must also cap it by their independent Raft
    /// commit/persisted and ordered apply cursors before sending a snapshot.
    pub(crate) fn recovery_checkpoint_index(&self) -> Option<u64> {
        if self.pending_metadata_ready != 0
            || self.is_applying_snapshot()
            || !self.region_match_preprocessed()
        {
            return None;
        }
        let meta = self.shard_meta.as_ref()?;
        if !meta.initial_flushed() {
            return None;
        }
        Some(meta.data_sequence)
    }

    /// Durable metadata for recovery-only owner retirement or handoff. Unlike
    /// a snapshot/GC checkpoint, this retains the entire parent lineage and
    /// every log; an initial flush is deliberately not required. Metadata
    /// still must cross the same Ready barrier before ownership can move.
    pub(crate) fn recovery_metadata_index(&self) -> Option<u64> {
        if self.pending_metadata_ready != 0
            || self.is_applying_snapshot()
            || !self.region_match_preprocessed()
        {
            return None;
        }
        self.data_persisted_log_index()
    }

    /// Build the checkpointed LogOnly truncation without advancing the live
    /// cursor. An owner must fund this exact batch before committing the plan.
    pub(crate) fn plan_witness_raft_log_gc(
        &self,
        wb: &mut rfengine::WriteBatch,
        requested: u64,
    ) -> Option<RaftTruncatedState> {
        let limit = self.witness_gc_limit()?;
        let index = requested.min(limit);
        if index <= self.truncated_index() {
            return None;
        }
        let term = raft::Storage::term(self, index).unwrap();
        let truncated_state = RaftTruncatedState {
            truncated_index: index,
            truncated_index_term: term,
        };
        // Metadata, Region state and control cursor must survive or disappear
        // with the truncation record on restart.
        write_engine_meta(wb, self.peer_id, self.shard_meta.as_ref().unwrap());
        write_peer_state(wb, self.peer_id, &self.region, PeerState::Normal, None);
        self.write_witness_apply_state(wb);
        wb.truncate_raft_log(self.peer_id, self.get_region_id(), self.keyspace_id, index);
        wb.set_state(
            self.peer_id,
            self.get_region_id(),
            self.keyspace_id,
            RAFT_TRUNCATED_STATE_KEY,
            &truncated_state.marshal(),
        );
        Some(truncated_state)
    }

    /// Advance the live LogOnly GC cursor after its prospective batch is
    /// funded. The caller publishes that batch as one ordered IO task.
    pub(crate) fn commit_witness_raft_log_gc(&mut self, truncated_state: RaftTruncatedState) {
        assert!(truncated_state.truncated_index > self.truncated_index());
        self.truncated_state = truncated_state;
        info!(
            "{} truncate witness raft logs to {}, term {}, data boundary {}, control {}",
            self.tag(),
            truncated_state.truncated_index,
            truncated_state.truncated_index_term,
            self.snapshot_index(),
            self.applied_index()
        );
    }

    /// Persists the control cursor and its metadata in the same batch as the
    /// truncation record. rfengine replays this batch atomically on restart.
    pub(crate) fn truncate_witness_raft_log(
        &mut self,
        wb: &mut rfengine::WriteBatch,
        requested: u64,
    ) {
        if let Some(plan) = self.plan_witness_raft_log_gc(wb, requested) {
            self.commit_witness_raft_log_gc(plan);
        }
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
        // A previous preprocessing pass in this batch may have introduced a
        // version key that is not visible in rfengine yet. Clear that pending
        // image too, otherwise installing a snapshot can resurrect stale meta.
        let mut pending_keys = Vec::new();
        rwb.iterate_peer_states_bytes(peer_id, |key, _| pending_keys.push(key.clone()));
        for key in pending_keys {
            rwb.set_state(peer_id, region_id, self.keyspace_id, &key, &[]);
        }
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
        if self
            .region()
            .get_peers()
            .iter()
            .any(|peer| peer.get_id() == self.peer_id && peer.get_is_witness())
        {
            self.pending_metadata_ready = ready.number();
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
            self.append(ready.take_entries(), &mut ctx.raft_wb);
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

    /// Makes metadata eligible for snapshot generation only after its IO batch
    /// completes. An older callback must not release a newer metadata batch.
    pub(crate) fn on_persist_ready(&mut self, ready_number: u64) {
        if ready_number >= self.pending_metadata_ready {
            self.pending_metadata_ready = 0;
        }
    }

    pub fn write_raft_state(&mut self, ctx: &mut RaftContext) {
        debug!("{} write raft state {:?}", self.tag(), self.raft_state);
        write_raft_state(
            &mut ctx.raft_wb,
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
        let (region, change_set, encoded_mode) = decode_snap_data_with_mode(snap.get_data())?;
        if region.get_id() != self.get_region_id() {
            return Err(box_err!(
                "mismatch region id {} != {}",
                region.get_id(),
                self.get_region_id()
            ));
        }
        let target = region
            .get_peers()
            .iter()
            .find(|peer| peer.get_id() == self.peer_id && peer.get_store_id() == self.store_id)
            .ok_or_else(|| {
                crate::Error::Other(box_err!(
                    "snapshot does not contain local peer {}",
                    self.peer_id
                ))
            })?;
        ctx.cfg.store_capability.check_peer(target)?;
        let local_is_witness = target.get_is_witness();
        if encoded_mode == SnapshotMode::LogOnly && !local_is_witness {
            return Err(box_err!(
                "full peer {} can not restore a LogOnly snapshot",
                self.tag()
            ));
        }
        // A new witness may receive a legacy full snapshot from an older
        // sender during a rolling upgrade. Its local capability is the source
        // of truth: restore only the metadata and control cursor.
        let restore_mode = if local_is_witness {
            SnapshotMode::LogOnly
        } else {
            SnapshotMode::Full
        };
        self.fetch_generation = Uuid::new_v4();
        self.async_fetch_results.borrow_mut().clear();
        // If the region is created by raft message, parent_id is always None, but it's
        // possible a split request is applied lately and added it to the
        // dependent, so we avoid adding dependent when splitting regions by
        // checking peer existence to handle such a case.
        if let Some(parent_id) = self.parent_id() {
            // Keep the parent pinned until the replacement checkpoint and its
            // DFS references are durable, just like an initial-flush ChangeSet.
            ctx.remove_dependents
                .push((parent_id, self.get_region_id()));
        }
        if self.is_initialized() {
            // we can only delete the old data when the peer is initialized.
            self.clear_meta(&mut ctx.raft_wb, false);
        }
        write_peer_state(
            &mut ctx.raft_wb,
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
        ctx.dfs_file_adoptions.push(change_set.clone());
        let shard_meta = ShardMeta::new(self.store_id, &change_set);
        write_engine_meta(&mut ctx.raft_wb, self.peer_id, &shard_meta);
        self.truncate_raft_log(&mut ctx.raft_wb, last_index, last_term);
        self.shard_meta = Some(shard_meta);
        self.region = region;
        self.snap_state = SnapState::Applying;
        if restore_mode == SnapshotMode::LogOnly {
            WITNESS_SNAPSHOT_COUNTER_VEC.restore.inc();
            self.write_witness_apply_state(&mut ctx.raft_wb);
        }
        self.restored_snapshot = Some(Box::new(RestoredSnapshot {
            change_set,
            ready_number: ready.number(),
            mode: restore_mode,
        }));
        Ok(())
    }

    pub(crate) fn write_witness_apply_state(&self, wb: &mut rfengine::WriteBatch) {
        self.write_witness_apply_state_for(wb, &self.apply_state);
    }

    /// Encode a prospective control cursor before publishing it in memory.
    /// Owner-backed state-only writes must be funded from this exact image.
    pub(crate) fn write_witness_apply_state_for(
        &self,
        wb: &mut rfengine::WriteBatch,
        apply_state: &RaftApplyState,
    ) {
        let keyspace_id = self
            .shard_meta
            .as_ref()
            .map(|meta| meta.range.keyspace_id)
            .unwrap_or(self.keyspace_id);
        wb.set_state(
            self.peer_id,
            self.get_region_id(),
            keyspace_id,
            WITNESS_APPLY_STATE_KEY,
            &apply_state.marshal(),
        );
    }

    /// Earliest unapplied entry requiring the witness log budget marker.
    pub fn witness_budget_index(&self) -> Option<u64> {
        self.witness_budget_index
    }

    pub(crate) fn witness_budget_required(&self) -> bool {
        self.witness_budget_index.is_some()
    }

    pub(crate) fn note_witness_budget(&mut self, index: u64) {
        if index > self.apply_state.applied_index {
            self.witness_budget_index = Some(
                self.witness_budget_index
                    .map_or(index, |old| old.min(index)),
            );
        }
    }

    pub(crate) fn maybe_clear_witness_budget(&mut self, wb: &mut rfengine::WriteBatch) {
        if self
            .witness_budget_index
            .is_some_and(|index| self.applied_index() >= index)
            && !self
                .region()
                .get_peers()
                .iter()
                .any(|peer| peer.get_is_witness())
            && !self
                .get_preprocessed_region()
                .get_peers()
                .iter()
                .any(|peer| peer.get_is_witness())
        {
            self.witness_budget_index = None;
            wb.set_state(
                self.peer_id,
                self.get_region_id(),
                self.keyspace_id,
                super::witness_log_budget::REQUIRED_KEY,
                &[],
            );
        }
    }

    fn append(&mut self, entries: Vec<eraftpb::Entry>, raft_wb: &mut rfengine::WriteBatch) {
        if entries.is_empty() {
            return;
        }
        for e in &entries {
            if super::witness_log_budget::entry_adds_witness(e) {
                self.note_witness_budget(e.index);
            }
            raft_wb.append_raft_log(self.peer_id, self.get_region_id(), self.keyspace_id, e);
        }
        if let Some(index) = self.witness_budget_index {
            raft_wb.set_state(
                self.peer_id,
                self.get_region_id(),
                self.keyspace_id,
                super::witness_log_budget::REQUIRED_KEY,
                &index.to_le_bytes(),
            );
        }
        let last_entry = entries.last().unwrap();
        self.raft_state.last_index = last_entry.get_index();
        self.last_term = last_entry.get_term();
    }

    pub(crate) fn parent_id(&self) -> Option<u64> {
        self.shard_meta
            .as_ref()
            .and_then(|m| m.parent.as_ref())
            .map(|p| p.id)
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
        // W persists opaque encryption properties for Full recovery, but never
        // opens the data files. Rebuilding it must not resolve keys either.
        if self.region.get_peers().iter().any(|peer| {
            peer.get_id() == self.peer_id
                && peer.get_store_id() == self.store_id
                && peer.get_is_witness()
        }) {
            return EncryptionState::Disabled;
        }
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

fn init_apply_state(
    engines: &Engines,
    region: &metapb::Region,
    peer_id: u64,
    is_witness: bool,
    raft_state: &RaftState,
) -> Result<RaftApplyState> {
    if region.get_peers().is_empty() {
        return Ok(RaftApplyState::new(0, 0));
    }
    if is_witness {
        match load_witness_apply_state(&engines.raft, peer_id)? {
            Some(state) => return Ok(state),
            // A witness that already committed entries must never fall back to
            // the KV shard or the bootstrap index: either would silently replay
            // from the wrong control boundary after logs may be compacted.
            None if raft_state.commit > RAFT_INIT_LOG_INDEX
                || raft_state.last_index > RAFT_INIT_LOG_INDEX =>
            {
                return Err(box_err!(
                    "witness peer {} at commit {} has no dedicated control cursor",
                    peer_id,
                    raft_state.commit
                ));
            }
            None => {}
        }
    }
    if let Some(shard) = engines.kv.get_shard(region.get_id()) {
        let mut term_bin = shard.get_property(TERM_KEY).unwrap();
        let applied_index = shard.get_write_sequence();
        return Ok(RaftApplyState::new(applied_index, term_bin.get_u64_le()));
    }
    Ok(RaftApplyState::new(RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM))
}

/// Upper bound on how many committed entries a restart scans for gaps.
///
/// The scan catches a missing replay prefix before any state machine work. A
/// backlog above the bound is not silently accepted: it is reported, and the
/// regular replay still fails closed on the missing entry.
const MAX_STARTUP_REPLAY_SCAN: u64 = 8192;

/// Requires every committed entry above the durable control cursor to still be
/// present in the raft log.
fn validate_witness_replay_interval(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    raft_state: &RaftState,
    apply_state: &RaftApplyState,
) -> Result<()> {
    let first = apply_state.applied_index + 1;
    let last = raft_state.commit;
    if first > last {
        return Ok(());
    }
    let count = last - first + 1;
    if count > MAX_STARTUP_REPLAY_SCAN {
        warn!(
            "witness replay backlog exceeds the startup scan bound";
            "peer_id" => peer_id,
            "first" => first,
            "last" => last,
            "bound" => MAX_STARTUP_REPLAY_SCAN,
        );
        return Ok(());
    }
    for index in first..=last {
        if raft.get_raft_entry(peer_id, index).is_none() {
            return Err(box_err!(
                "witness peer {} is missing committed entry {} above control cursor {}",
                peer_id,
                index,
                apply_state.applied_index
            ));
        }
    }
    Ok(())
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
    // GC can remove the entire retained suffix. W has no kvengine Shard to
    // recover the last term from; the atomic truncation record owns it.
    if let Some(state) = load_raft_truncated_state(&engines.raft, peer_id) {
        if state.get_index() == last_index {
            return Ok(state.get_term());
        }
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
    if region.get_peers().iter().any(|peer| peer.get_is_witness()) {
        // Protect the whole Region, including Full peers, before publishing
        // membership or snapshot metadata. This survives removal and restart.
        raft_wb.set_state(0, 0, 0, rfengine::WITNESS_DFS_GC_FENCE_KEY, &[1]);
    }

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

    let mut merged_diffs = get_engine_meta_diffs(raft, Some(raft_wb), peer_id);
    merged_diffs.change_sets.push(cs.clone());
    let shard_meta_bin =
        get_states_from_wb_or_engine(raft, Some(raft_wb), peer_id, KV_ENGINE_META_KEY)
            .unwrap_or_else(|| panic!("{} shard meta not exists", shard_meta.tag()));
    let shard_meta_size = shard_meta_bin.len();
    let need_rewrite =
        merged_diffs.compute_size() as usize > shard_meta_size * rewrite_percent / 100;
    if need_rewrite {
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set.merge_from_bytes(&shard_meta_bin).unwrap();
        let mut shard_meta = ShardMeta::new(store_id, &change_set);
        for cs in merged_diffs.change_sets.iter() {
            shard_meta.apply_change_set(cs);
        }
        write_engine_meta(raft_wb, peer_id, &shard_meta);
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
    raft_wb: Option<&rfengine::WriteBatch>,
    peer_id: u64,
    key: &[u8],
) -> Option<Bytes> {
    if let Some(raft_wb) = raft_wb {
        match raft_wb.get_state(peer_id, key) {
            Some(v) if !v.is_empty() => Some(Bytes::copy_from_slice(v)),
            Some([]) => None,
            None => raft.get_state(peer_id, key),
            _ => unreachable!(),
        }
    } else {
        match raft.get_state(peer_id, key) {
            Some(v) if !v.is_empty() => Some(v),
            Some(v) if v.is_empty() => None,
            _ => None,
        }
    }
}

fn get_engine_meta_diffs(
    raft: &rfengine::RfEngine,
    raft_wb: Option<&rfengine::WriteBatch>,
    peer_id: u64,
) -> kvenginepb::ChangeSets {
    let mut last_seq = 0;

    let mut merged_diffs = if let Some(diffs) =
        get_states_from_wb_or_engine(raft, raft_wb, peer_id, KV_ENGINE_META_DIFF_KEY)
    {
        let mut change_sets = kvenginepb::ChangeSets::default();
        change_sets.merge_from_bytes(&diffs).unwrap();
        if !change_sets.change_sets.is_empty() {
            last_seq = change_sets.change_sets.last().unwrap().get_sequence();
        }
        change_sets
    } else {
        kvenginepb::ChangeSets::default()
    };

    if let Some(snap_diff) =
        get_states_from_wb_or_engine(raft, raft_wb, peer_id, KV_ENGINE_META_SNAP_DIFF_KEY)
    {
        let mut cs = kvenginepb::ChangeSet::default();
        cs.merge_from_bytes(&snap_diff).unwrap();
        if cs.get_sequence() >= last_seq {
            merged_diffs.change_sets.push(cs);
        }
    }

    merged_diffs
}

fn get_engine_meta_diffs_from_wb(
    wb: &rfengine::WriteBatch,
    peer_id: u64,
) -> kvenginepb::ChangeSets {
    let mut last_seq = 0;

    let mut merged_diffs = if let Some(diffs) = wb.get_state(peer_id, KV_ENGINE_META_DIFF_KEY) {
        if diffs.is_empty() {
            kvenginepb::ChangeSets::default()
        } else {
            let mut change_sets = kvenginepb::ChangeSets::default();
            change_sets.merge_from_bytes(diffs).unwrap();
            if !change_sets.change_sets.is_empty() {
                last_seq = change_sets.change_sets.last().unwrap().get_sequence();
            }
            change_sets
        }
    } else {
        kvenginepb::ChangeSets::default()
    };

    if let Some(snap_diff) = wb.get_state(peer_id, KV_ENGINE_META_SNAP_DIFF_KEY) {
        if !snap_diff.is_empty() {
            let mut cs = kvenginepb::ChangeSet::default();
            cs.merge_from_bytes(snap_diff).unwrap();
            if cs.get_sequence() >= last_seq {
                merged_diffs.change_sets.push(cs);
            }
        }
    }

    merged_diffs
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

// load_engine_meta will get the meta and merge meta diffs.
pub fn load_engine_meta(
    raft: &rfengine::RfEngine,
    store_id: u64,
    peer_id: u64,
) -> Option<ShardMeta> {
    let shard_meta_bin = raft.get_state(peer_id, KV_ENGINE_META_KEY)?;
    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.merge_from_bytes(&shard_meta_bin).unwrap();
    let mut shard_meta = ShardMeta::new(store_id, &change_set);
    let meta_diffs = get_engine_meta_diffs(raft, None, peer_id);
    if !meta_diffs.change_sets.is_empty() {
        for cs in meta_diffs.change_sets.iter() {
            shard_meta.apply_change_set(cs);
        }
        shard_meta.rebuild_txn_file_locks_from_properties();
    }
    Some(shard_meta)
}

/// Decodes shard meta from a WAL write batch and applies persisted meta diffs.
pub fn load_engine_meta_from_wb(
    wb: &rfengine::WriteBatch,
    store_id: u64,
    peer_id: u64,
) -> Option<ShardMeta> {
    let shard_meta_bin = wb.get_state(peer_id, KV_ENGINE_META_KEY)?;
    if shard_meta_bin.is_empty() {
        return None;
    }

    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.merge_from_bytes(shard_meta_bin).unwrap();
    let mut shard_meta = ShardMeta::new(store_id, &change_set);
    let meta_diffs = get_engine_meta_diffs_from_wb(wb, peer_id);
    if !meta_diffs.change_sets.is_empty() {
        for cs in meta_diffs.change_sets.iter() {
            shard_meta.apply_change_set(cs);
        }
        shard_meta.rebuild_txn_file_locks_from_properties();
    }
    Some(shard_meta)
}

pub fn encode_snap_data(region: &metapb::Region, change_set: &kvenginepb::ChangeSet) -> Bytes {
    encode_snap_data_with_mode(region, change_set, SnapshotMode::Full)
}

pub(crate) fn encode_log_only_snap_data(
    region: &metapb::Region,
    change_set: &kvenginepb::ChangeSet,
) -> Bytes {
    encode_snap_data_with_mode(region, change_set, SnapshotMode::LogOnly)
}

fn encode_snap_data_with_mode(
    region: &metapb::Region,
    change_set: &kvenginepb::ChangeSet,
    mode: SnapshotMode,
) -> Bytes {
    let size1 = region.compute_size() as usize;
    let size2 = change_set.compute_size() as usize;
    let trailer_size = if mode == SnapshotMode::LogOnly {
        LOG_ONLY_SNAPSHOT_TRAILER.len()
    } else {
        0
    };
    let mut buf = BytesMut::with_capacity(4 + size1 + 4 + size2 + trailer_size);
    buf.put_u32_le(size1 as u32);
    buf.extend_from_slice(&region.write_to_bytes().unwrap());
    buf.put_u32_le(size2 as u32);
    buf.extend_from_slice(&change_set.write_to_bytes().unwrap());
    if mode == SnapshotMode::LogOnly {
        buf.extend_from_slice(LOG_ONLY_SNAPSHOT_TRAILER);
    }
    buf.freeze()
}

pub fn decode_snap_data(data: &[u8]) -> Result<(metapb::Region, kvenginepb::ChangeSet)> {
    let (region, change_set, _) = decode_snap_data_with_mode(data)?;
    Ok((region, change_set))
}

fn decode_snap_data_with_mode(
    data: &[u8],
) -> Result<(metapb::Region, kvenginepb::ChangeSet, SnapshotMode)> {
    if data.len() < 8 {
        return Err(box_err!("invalid snapshot data: {} bytes", data.len()));
    }
    let mut offset = 0;
    let size1 = LittleEndian::read_u32(&data[offset..]) as usize;
    offset += 4;
    let Some(region_end) = offset.checked_add(size1).filter(|end| *end <= data.len()) else {
        return Err(box_err!("invalid snapshot region size {}", size1));
    };
    let mut region = metapb::Region::default();
    region.merge_from_bytes(&data[offset..region_end])?;
    offset = region_end;
    if data.len().saturating_sub(offset) < 4 {
        return Err(box_err!("snapshot data misses change-set size"));
    }
    let size2 = LittleEndian::read_u32(&data[offset..]) as usize;
    offset += 4;
    let Some(change_set_end) = offset.checked_add(size2).filter(|end| *end <= data.len()) else {
        return Err(box_err!("invalid snapshot change-set size {}", size2));
    };
    let mut change_set = kvenginepb::ChangeSet::default();
    change_set.merge_from_bytes(&data[offset..change_set_end])?;
    let trailer = &data[change_set_end..];
    let mode = if trailer.is_empty() {
        SnapshotMode::Full
    } else if trailer == LOG_ONLY_SNAPSHOT_TRAILER {
        SnapshotMode::LogOnly
    } else {
        return Err(box_err!("invalid snapshot trailer"));
    };
    Ok((region, change_set, mode))
}

/// Loads a witness peer's durable control apply cursor from rfengine.
///
/// A malformed cursor is reported as an error so startup does not silently
/// replay from the initial index after raft logs may already have been
/// compacted.
pub fn load_witness_apply_state(
    raft: &rfengine::RfEngine,
    peer_id: u64,
) -> Result<Option<RaftApplyState>> {
    let Some(data) = raft.get_state(peer_id, WITNESS_APPLY_STATE_KEY) else {
        return Ok(None);
    };
    if data.len() != 16 {
        return Err(box_err!(
            "invalid witness apply state length {} for peer {}",
            data.len(),
            peer_id
        ));
    }
    let mut state = RaftApplyState::default();
    state.unmarshal(&data);
    Ok(Some(state))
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
    use super::*;

    #[test]
    fn test_split_child_pressure_boundary_does_not_authorize_log_gc() {
        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let (engines, directory) = crate::store::tests::new_test_engines();
        let region = crate::store::initial_region(1, 1, 1);
        let mut fsm = crate::store::tests::new_test_peer_fsm(engines.clone(), &region).unwrap();
        let storage = fsm.peer.mut_store();
        let mut parent = storage.shard_meta.as_ref().unwrap().clone();
        parent.id = 10;
        let meta = storage.shard_meta.as_mut().unwrap();
        meta.parent = Some(Box::new(parent));
        meta.data_sequence = 0;
        let progress = storage.witness_pressure_progress();
        assert_eq!(progress.data_persisted_index, 0);
        assert_eq!(progress.retention_boundary(), storage.truncated_index());
        assert!(progress.retention_boundary() > 0);
        assert_eq!(storage.recovery_checkpoint_index(), None);
        assert_eq!(storage.witness_gc_limit(), None);
        let mut batch = rfengine::WriteBatch::new();
        assert!(
            storage
                .plan_witness_raft_log_gc(&mut batch, u64::MAX)
                .is_none()
        );
        assert!(batch.is_empty());
        assert_eq!(storage.parent_id(), Some(10));
        tikv_util::thread_group::mark_shutdown();
        drop(fsm);
        drop(engines);
        drop(directory);
    }

    #[test]
    fn test_recovery_metadata_preserves_parent_without_becoming_a_gc_checkpoint() {
        tikv_util::thread_group::set_properties(Some(
            tikv_util::thread_group::GroupProperties::default(),
        ));
        let (engines, directory) = crate::store::tests::new_test_engines();
        let region = crate::store::initial_region(1, 1, 1);
        let mut fsm = crate::store::tests::new_test_peer_fsm(engines.clone(), &region).unwrap();
        let storage = fsm.peer.mut_store();
        let index = storage.recovery_checkpoint_index().unwrap();
        let mut parent = storage.shard_meta.as_ref().unwrap().clone();
        parent.id = 10;
        storage.shard_meta.as_mut().unwrap().parent = Some(Box::new(parent));
        assert_eq!(storage.recovery_metadata_index(), Some(index));
        assert_eq!(storage.recovery_checkpoint_index(), None);
        assert_eq!(storage.witness_gc_limit(), None);

        // Even metadata-preserving retirement cannot use a pending Ready or
        // a topology image that has not reached the installed peer epoch.
        storage.pending_metadata_ready = 1;
        assert_eq!(storage.recovery_metadata_index(), None);
        storage.pending_metadata_ready = 0;
        let mut newer_region = region;
        newer_region.mut_region_epoch().set_version(2);
        storage.preprocessed_region = Some(newer_region);
        assert_eq!(storage.recovery_metadata_index(), None);
        storage.preprocessed_region = None;
        assert_eq!(storage.recovery_metadata_index(), Some(index));
        assert_eq!(
            storage
                .shard_meta
                .as_ref()
                .unwrap()
                .parent
                .as_ref()
                .unwrap()
                .id,
            10
        );
        tikv_util::thread_group::mark_shutdown();
        drop(fsm);
        drop(engines);
        drop(directory);
    }

    #[test]
    fn test_witness_recovers_last_term_when_gc_removes_entire_suffix() {
        let (engines, _dir) = crate::store::tests::new_test_engines();
        let mut wb = rfengine::WriteBatch::new();
        let truncated = RaftTruncatedState {
            truncated_index: 10,
            truncated_index_term: 7,
        };
        wb.truncate_raft_log(1, 1, 0, 10);
        wb.set_state(1, 1, 0, RAFT_TRUNCATED_STATE_KEY, &truncated.marshal());
        engines.raft.write(wb).unwrap();
        let region = crate::store::initial_region(1, 1, 1);
        let state = RaftState {
            last_index: 10,
            ..Default::default()
        };
        assert_eq!(init_last_term(&engines, 1, &region, state).unwrap(), 7);
    }

    #[test]
    fn test_snapshot_mode_round_trip_and_validation() {
        let mut region = metapb::Region::default();
        region.set_id(11);
        let mut change_set = kvenginepb::ChangeSet::default();
        change_set.set_shard_id(11);

        let full = encode_snap_data(&region, &change_set);
        let (decoded_region, decoded_change_set, mode) = decode_snap_data_with_mode(&full).unwrap();
        assert_eq!(decoded_region.get_id(), 11);
        assert_eq!(decoded_change_set.get_shard_id(), 11);
        assert_eq!(mode, SnapshotMode::Full);

        let log_only = encode_log_only_snap_data(&region, &change_set);
        let (_, _, mode) = decode_snap_data_with_mode(&log_only).unwrap();
        assert_eq!(mode, SnapshotMode::LogOnly);

        let mut invalid = full.to_vec();
        invalid.extend_from_slice(b"unknown snapshot mode");
        decode_snap_data_with_mode(&invalid).unwrap_err();
        decode_snap_data_with_mode(&[0; 7]).unwrap_err();
    }
}
