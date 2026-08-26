// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    collections::HashMap,
    iter::FromIterator,
    sync::{Arc, Mutex},
};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use cloud_encryption::{EncryptionKey, EncryptionKeyError, EncryptionState, ToEncryptionState};
use collections::HashSet;
use kvengine::{
    Engine, FilePrepareType, PrepareOpts, Shard, ShardMeta, collect_snap_lock_txn_file_refs,
    table::{
        SnapVersion,
        tiny_meta::{MetaPackReader, MetaPackScheduler},
    },
};
use kvenginepb::ChangeSet;
use kvproto::{
    metapb,
    raft_cmdpb::{CustomRequest, RaftCmdRequest},
    raft_serverpb::{self, PeerState, RegionLocalState},
};
use protobuf::Message;
use raft_proto::eraftpb;
use raftstore::store::metrics::BLACKLIST_REGION_GAUGE;
use rfengine::{
    RAFT_TRUNCATED_STATE_KEY, TRUNCATE_ALL_INDEX, WriteBatch, load_store_ident, raft_state_key,
    region_state_key,
};
use slog_global::info;
use tikv_util::{debug, time::Instant, warn};
use trace_event::types::TraceContext;

use crate::store::{
    Applier, ApplyContext, ApplyLogError, CustomRaftLog, PeerTag, RaftApplyState, RaftState,
    RaftTruncatedState, RegionIdVer, TERM_KEY, is_change_set_affect_mem_table,
    is_property_change_set, load_raft_engine_meta, load_raft_truncated_state, load_region_state,
    metrics::{
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT, NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES,
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS,
    },
    rlog, write_engine_meta, write_peer_state,
};

#[derive(Clone)]
pub struct RecoverHandler {
    rf_engine: rfengine::RfEngine,
    store_id: u64,
    region_peer_map: Arc<HashMap<u64, u64>>,
    black_list: Option<BlackList>,
    contained_region_ids: Option<HashSet<u64>>,
    files_in_blacklist: Vec<u64>,
    merged_engine: bool,
    logical_replay_only: bool,
    replayed_change_sets: Arc<Mutex<Vec<ChangeSet>>>,

    meta_pack_scheduler: Option<MetaPackScheduler>,
    meta_pack_reader: Option<MetaPackReader>,
}

pub const BLACK_LIST_FILE: &str = "black_list_file";
const RECOVERY_ENTRY_BATCH_BYTES: usize = 8 * 1024 * 1024;

struct CommittedLogReplayStats {
    start: Instant,
    entry_count: usize,
    raft_bytes: usize,
}

impl CommittedLogReplayStats {
    fn new() -> Self {
        Self {
            start: Instant::now_coarse(),
            entry_count: 0,
            raft_bytes: 0,
        }
    }

    fn record_entries(&mut self, entries: &[eraftpb::Entry]) {
        self.entry_count += entries.len();
        self.raft_bytes += entries
            .iter()
            .map(|entry| entry.compute_size() as usize)
            .sum::<usize>();
    }

    fn observe(self, kv_bytes: u64, kv_count: u64) {
        NATIVE_BR_COMMITTED_LOG_REGION_REPLAY_DURATION_SECONDS
            .observe(self.start.saturating_elapsed_secs());
        NATIVE_BR_COMMITTED_LOG_REGION_ENTRY_COUNT.observe(self.entry_count as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_KV_BYTES.observe(kv_bytes as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_KV_COUNT.observe(kv_count as f64);
        NATIVE_BR_COMMITTED_LOG_REGION_RAFT_BYTES.observe(self.raft_bytes as f64);
    }
}

#[derive(Clone)]
pub struct BlackList {
    keyspace_ids: HashSet<u32>,
    table_ids: HashSet<(u32, i64)>,
    region_ids: HashSet<u64>,
}

impl BlackList {
    pub fn new(
        mut keyspace_ids: Vec<u32>,
        mut table_ids: Vec<(u32, i64)>,
        mut region_ids: Vec<u64>,
    ) -> Self {
        BLACKLIST_REGION_GAUGE.add(region_ids.len() as i64);
        Self {
            keyspace_ids: HashSet::from_iter(keyspace_ids.drain(..)),
            table_ids: HashSet::from_iter(table_ids.drain(..)),
            region_ids: HashSet::from_iter(region_ids.drain(..)),
        }
    }

    pub(crate) fn check_blocked(&mut self, region_id: u64, start: &[u8]) -> bool {
        if let Some(keyspace_id) = ApiV2::get_u32_keyspace_id_by_key(start) {
            if self.keyspace_ids.contains(&keyspace_id) {
                BLACKLIST_REGION_GAUGE.inc();
                self.region_ids.insert(region_id);
            }
        }
        if let Some((keyspace_id, table_id)) = ApiV2::get_keyspace_table_id(start) {
            if self.is_table_blocked(keyspace_id, table_id) {
                BLACKLIST_REGION_GAUGE.inc();
                self.region_ids.insert(region_id);
            }
        }
        self.region_ids.contains(&region_id)
    }

    pub(crate) fn is_region_blocked(&self, region_id: u64) -> bool {
        self.region_ids.contains(&region_id)
    }

    pub(crate) fn is_keyspace_blocked(&self, keyspace_id: u32) -> bool {
        self.keyspace_ids.contains(&keyspace_id)
    }

    pub(crate) fn is_table_blocked(&self, keyspace_id: u32, table_id: i64) -> bool {
        self.table_ids.contains(&(keyspace_id, table_id))
    }

    pub fn add_regions(&mut self, region_ids: Vec<u64>) {
        BLACKLIST_REGION_GAUGE.add(region_ids.len() as i64);
        self.region_ids.extend(region_ids);
    }

    pub fn add_tables(&mut self, table_ids: Vec<(u32, i64)>) {
        self.table_ids.extend(table_ids);
    }

    pub fn add_keyspaces(&mut self, keyspace_ids: Vec<u32>) {
        self.keyspace_ids.extend(keyspace_ids);
    }
}

fn defer_encryption_recover(
    tag: impl std::fmt::Display,
    index: u64,
    _err: EncryptionKeyError,
) -> kvengine::Result<()> {
    warn!(
        "[CMEK] {} defer startup recover at encrypted raft cmd {}; live apply will retry until key resolution succeeds",
        tag,
        index;
    );
    Ok(())
}

fn should_replay_logical_change_set(cs: &ChangeSet) -> kvengine::Result<bool> {
    if is_property_change_set(cs) || cs.has_ingest_files() {
        return Ok(true);
    }
    // A baseline is published only after initial flush and already contains its
    // physical layout. The corresponding Raft record can still sort after the
    // baseline's data sequence, so treat it like other physical-only changes.
    if cs.has_snapshot()
        || cs.has_split()
        || cs.get_shard_delete()
        || cs.has_parent()
        || cs.has_restore_shard()
    {
        return Err(kvengine::Error::ErrOpen(format!(
            "committed-log replay contains a topology change set: {:?}",
            cs
        )));
    }
    Ok(false)
}

impl RecoverHandler {
    pub fn new(rf_engine: rfengine::RfEngine) -> Self {
        let store_id = match load_store_ident(&rf_engine) {
            Some(ident) => ident.store_id,
            None => 0,
        };
        let region_peer_map = Arc::new(rf_engine.get_region_peer_map());
        Self {
            rf_engine,
            store_id,
            region_peer_map,
            black_list: None,
            contained_region_ids: None,
            files_in_blacklist: vec![],
            merged_engine: false,
            logical_replay_only: false,
            replayed_change_sets: Default::default(),
            meta_pack_scheduler: None,
            meta_pack_reader: None,
        }
    }

    pub fn set_contained_region_ids(&mut self, mut region_ids: Vec<u64>) {
        self.contained_region_ids = Some(HashSet::from_iter(region_ids.drain(..)))
    }

    pub fn set_merged_engine(&mut self, merged_engine: bool) {
        self.merged_engine = merged_engine;
    }

    /// Replays only user-data operations, transaction file references, and
    /// external-file ingests.
    ///
    /// This mode is used by committed-log restore. It deliberately ignores
    /// Raft admin commands and physical kvengine organization changes because
    /// the restored engine regenerates those structures when it flushes.
    pub fn set_logical_replay_only(&mut self, logical_replay_only: bool) {
        self.logical_replay_only = logical_replay_only;
    }

    /// Takes engine metadata change sets applied by logical committed-log
    /// replay.
    ///
    /// The committed-log restore caller owns a separate snapshot metadata view
    /// and must merge these changes before generating restore snapshots.
    pub fn take_replayed_change_sets(&self) -> Vec<ChangeSet> {
        std::mem::take(&mut *self.replayed_change_sets.lock().unwrap())
    }

    pub fn set_meta_pack(
        &mut self,
        scheduler: Option<MetaPackScheduler>,
        reader: Option<MetaPackReader>,
    ) {
        self.meta_pack_scheduler = scheduler;
        self.meta_pack_reader = reader;
    }

    pub fn set_black_list(&mut self, black_list: BlackList) {
        self.black_list = Some(black_list)
    }

    pub fn take_black_list(&mut self) -> Option<BlackList> {
        self.black_list.take()
    }

    fn load_region_meta(&self, shard_id: u64, shard_ver: u64) -> (metapb::Region, u64) {
        let peer_id = self.get_peer_id(shard_id);
        let tag = PeerTag::new(self.store_id, RegionIdVer::new(shard_id, shard_ver));

        let mut region_state = self
            .rf_engine
            .load_region_state(peer_id, shard_ver)
            .unwrap_or_else(|| {
                panic!(
                    "{} failed to get region state, state key {:?}, state keys {:?}",
                    tag,
                    region_state_key(shard_ver),
                    self.get_state_keys(peer_id)
                );
            });
        let region = region_state.take_region();

        let raft_state_key = raft_state_key(shard_ver);
        let raft_state_val = self
            .rf_engine
            .get_state(peer_id, &raft_state_key)
            .unwrap_or_else(|| {
                panic!(
                    "{} failed to get raft state, state keys {:?}",
                    tag,
                    self.get_state_keys(peer_id)
                );
            });
        let mut raft_state = RaftState::default();
        raft_state.unmarshal(raft_state_val.as_ref());
        (region, raft_state.last_preprocessed_index)
    }

    fn get_state_keys(&self, peer_id: u64) -> Vec<Bytes> {
        let mut state_keys = vec![];
        self.rf_engine.iterate_peer_states(peer_id, false, |k, _| {
            state_keys.push(k.clone());
            true
        });
        state_keys
    }

    fn execute_admin_request(
        applier: &mut Applier,
        ctx: &mut ApplyContext,
        req: RaftCmdRequest,
    ) -> kvengine::Result<()> {
        let admin_req = req.get_admin_request();
        if admin_req.has_change_peer() {
            applier
                .exec_change_peer(ctx, admin_req)
                .map_err(|x| kvengine::Error::ErrOpen(format!("{}", x)))?;
        }
        Ok(())
    }

    fn get_peer_id(&self, shard_id: u64) -> u64 {
        if self.merged_engine {
            shard_id
        } else {
            *self.region_peer_map.get(&shard_id).unwrap()
        }
    }

    pub fn recover_with_apply_ctx(
        &self,
        ctx: &mut ApplyContext,
        shard: &Arc<Shard>,
        meta: &ShardMeta,
        is_parent: bool,
    ) -> kvengine::Result<()> {
        let mut replay_stats = self.logical_replay_only.then(CommittedLogReplayStats::new);
        let tag = shard.tag();
        let applied_index = shard.get_write_sequence();
        let applied_index_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let apply_state = RaftApplyState::new(applied_index, applied_index_term);
        let (region_meta, preprocessed_index) = self.load_region_meta(shard.id, shard.ver);
        let low_idx = applied_index + 1;
        let high_idx = preprocessed_index + 1;
        info!("{} recover: [{}, {})", tag, low_idx, high_idx,);
        if low_idx >= high_idx {
            if let Some(stats) = replay_stats {
                stats.observe(0, 0);
            }
            return Ok(());
        }
        let peer_id = self.get_peer_id(shard.id);
        let snap = match shard.try_new_snap_access() {
            Ok(snap) => snap,
            Err(err @ kvengine::Error::EncryptionKeyUnavailable(_)) => {
                if self.logical_replay_only {
                    return Err(err);
                }
                warn!(
                    "[CMEK] {} defer startup recover before building snapshot at raft index {}; live apply will retry until key resolution succeeds",
                    tag,
                    low_idx;
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let mut applier = Applier::new_for_recover(self.store_id, region_meta, snap, apply_state);
        let mut next_idx = low_idx;
        let mut entries = Vec::new();
        let mut final_term = applied_index_term;
        while next_idx < high_idx {
            entries.clear();
            self.rf_engine
                .fetch_raft_entries_to(
                    peer_id,
                    next_idx,
                    high_idx,
                    Some(RECOVERY_ENTRY_BATCH_BYTES),
                    &mut entries,
                    None,
                )
                .map_err(|err| {
                    let stats = self.rf_engine.get_peer_stats(peer_id);
                    let truncated_state = load_raft_truncated_state(&self.rf_engine, peer_id);
                    kvengine::Error::ErrOpen(format!(
                        "{} entries unavailable err: {:?}, stats {:?}, truncated_state: {:?}, low: {}, high {}",
                        tag, err, stats, truncated_state, next_idx, high_idx
                    ))
                })?;
            if entries.is_empty()
                || entries[0].index != next_idx
                || entries
                    .windows(2)
                    .any(|entries| entries[1].index != entries[0].index + 1)
            {
                return Err(kvengine::Error::ErrOpen(format!(
                    "{} recovered Raft entries are not continuous at {}",
                    tag, next_idx
                )));
            }
            if let Some(stats) = replay_stats.as_mut() {
                stats.record_entries(&entries);
            }

            for e in &entries {
                ctx.exec_log_index = e.get_index();
                ctx.exec_log_term = e.get_term();
                final_term = ctx.exec_log_term;
                applier.apply_state.applied_index = ctx.exec_log_index;
                applier.apply_state.applied_index_term = ctx.exec_log_term;
                if e.data.is_empty() || e.entry_type != eraftpb::EntryType::EntryNormal {
                    continue;
                }
                let req = match applier.parse_cmd(e) {
                    Ok(req) => req,
                    Err(err) if self.logical_replay_only => {
                        return Err(kvengine::Error::EncryptionKeyUnavailable(err.to_string()));
                    }
                    Err(err) => {
                        return defer_encryption_recover(tag, ctx.exec_log_index, err);
                    }
                };
                if req.get_header().get_region_epoch().version != shard.ver {
                    continue;
                }
                if req.has_admin_request() {
                    if self.logical_replay_only {
                        continue;
                    }
                    let admin = req.get_admin_request();
                    let is_split_or_prepare_merge = admin.has_splits() || admin.has_prepare_merge();
                    if is_split_or_prepare_merge && shard.has_txn_file_locks() {
                        info!("{} recover: split/prepare_merge is ignored due to txn file locks", tag; "log_index" => ctx.exec_log_index);
                    } else if is_split_or_prepare_merge || admin.has_commit_merge() {
                        ctx.engine.switch_mem_table(
                            shard,
                            SnapVersion::new(meta.base_version, ctx.exec_log_index),
                            true,
                            ctx.exec_log_index,
                        );
                        return Ok(());
                    } else {
                        Self::execute_admin_request(&mut applier, ctx, req)?;
                    }
                } else if let Some(custom) = rlog::get_custom_log(&req) {
                    if self.logical_replay_only {
                        match custom.get_type() {
                            rlog::CustomRaftLogType::EngineMeta => {
                                if !should_replay_logical_change_set(
                                    &custom.get_change_set().unwrap(),
                                )? {
                                    continue;
                                }
                            }
                            rlog::CustomRaftLogType::SwitchMemTable
                            | rlog::CustomRaftLogType::TriggerTrimOverBound => continue,
                            _ => {}
                        }
                    }
                    let encryption_state = applier.current_encryption_state();
                    if custom.is_txn_file_ref() {
                        prepare_txn_file_ref(
                            &ctx.engine,
                            &custom.get_txn_file_ref().unwrap(),
                            encryption_state.clone(),
                        )?;
                    }
                    let cs = if custom.get_type() == rlog::CustomRaftLogType::EngineMeta
                        && !is_parent
                    {
                        let change_set = custom.get_change_set().unwrap();
                        let encryption_key = if is_property_change_set(&change_set) {
                            None
                        } else {
                            match encryption_state.resolve_ready_key() {
                                Ok(key) => key,
                                Err(err) if self.logical_replay_only => {
                                    return Err(kvengine::Error::EncryptionKeyUnavailable(
                                        err.to_string(),
                                    ));
                                }
                                Err(err) => {
                                    warn!(
                                        "[CMEK] {} defer startup recover at engine meta log {}; error {}",
                                        tag, ctx.exec_log_index, err,
                                    );
                                    return Ok(());
                                }
                            }
                        };
                        Some(recover_change_set(
                            ctx,
                            e,
                            meta,
                            encryption_key.as_ref(),
                            &custom,
                            self.meta_pack_reader.as_ref(),
                        )?)
                    } else {
                        None
                    };
                    let replayed_change_set = cs.clone();
                    if cs.as_ref().is_none_or(is_change_set_affect_mem_table) {
                        match applier.exec_custom_log_may_pause(
                            ctx,
                            TraceContext::default(),
                            &custom,
                            cs,
                        ) {
                            Ok(_) => {}
                            Err(ApplyLogError::EncryptionPause(pause))
                                if self.logical_replay_only =>
                            {
                                return Err(kvengine::Error::EncryptionKeyUnavailable(format!(
                                    "{:?}",
                                    pause
                                )));
                            }
                            Err(ApplyLogError::EncryptionPause(_)) => {
                                warn!(
                                    "[CMEK] {} defer startup recover at custom raft log {}; live apply will retry until key resolution succeeds",
                                    tag, ctx.exec_log_index,
                                );
                                return Ok(());
                            }
                            Err(ApplyLogError::Error(err)) if self.logical_replay_only => {
                                return Err(kvengine::Error::ErrOpen(err.to_string()));
                            }
                            Err(ApplyLogError::Error(err)) => {
                                warn!("{} failed to execute custom log {:?}", tag, err);
                            }
                        }
                    }
                    if self.logical_replay_only {
                        if let Some(mut cs) = replayed_change_set {
                            cs.set_sequence(ctx.exec_log_index);
                            self.replayed_change_sets.lock().unwrap().push(cs);
                        }
                    }
                }
            }
            next_idx = entries.last().unwrap().index + 1;
        }

        let final_index = high_idx - 1;
        if next_idx != high_idx {
            return Err(kvengine::Error::ErrOpen(format!(
                "{} recovery stopped at {}, expected {}",
                tag, next_idx, high_idx
            )));
        }
        let mut wb = ctx.get_engine_wb(shard.id);
        wb.set_sequence(final_index);
        wb.set_property(TERM_KEY, &final_term.to_le_bytes());
        ctx.engine.write_checked(&mut wb, &[])?;
        drop(wb);
        shard.update_write_sequence_on_recover(final_index);
        if let Some(stats) = replay_stats {
            stats.observe(applier.metrics.written_bytes, applier.metrics.written_keys);
        }
        Ok(())
    }
}

impl kvengine::RecoverHandler for RecoverHandler {
    fn recover(
        &self,
        engine: &Engine,
        shard: &Arc<Shard>,
        meta: &ShardMeta,
        is_parent: bool,
    ) -> kvengine::Result<()> {
        let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
        self.recover_with_apply_ctx(&mut ctx, shard, meta, is_parent)
    }

    fn meta_pack_scheduler(&self) -> Option<&MetaPackScheduler> {
        self.meta_pack_scheduler.as_ref()
    }

    fn meta_pack_reader(&self) -> Option<&MetaPackReader> {
        self.meta_pack_reader.as_ref()
    }
}

/// Writes one self-contained baseline and its final replay boundary into a
/// synthetic rfengine used by committed-log restore.
pub fn write_synthetic_recovery_peer(
    wb: &mut WriteBatch,
    peer_id: u64,
    region: &metapb::Region,
    meta: &ShardMeta,
    final_index: u64,
    final_term: u64,
) {
    assert_eq!(region.id, meta.id);
    assert_eq!(region.get_region_epoch().version, meta.ver);
    assert!(final_index >= meta.data_sequence);

    write_peer_state(wb, peer_id, region, PeerState::Normal, None);
    write_engine_meta(wb, peer_id, meta);

    let raft_state = RaftState {
        term: final_term,
        vote: peer_id,
        commit: final_index,
        last_index: final_index,
        last_preprocessed_index: final_index,
    };
    let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(region.get_start_key()).unwrap_or_default();
    wb.set_state(
        peer_id,
        region.id,
        keyspace_id,
        &raft_state_key(meta.ver),
        &raft_state.marshal(),
    );

    let truncated_state = RaftTruncatedState {
        truncated_index: meta.data_sequence,
        truncated_index_term: meta
            .get_property(TERM_KEY)
            .expect("baseline is missing raft term")
            .get_u64_le(),
    };
    wb.set_state(
        peer_id,
        region.id,
        keyspace_id,
        RAFT_TRUNCATED_STATE_KEY,
        &truncated_state.marshal(),
    );
    wb.truncate_raft_log(peer_id, region.id, keyspace_id, meta.data_sequence);
}

fn prepare_txn_file_ref(
    kv: &Engine,
    txn_file_ref: &kvenginepb::TxnFileRef,
    encryption_state: EncryptionState,
) -> kvengine::Result<()> {
    let manager = kv.get_txn_chunk_manager();
    manager.prepare_txn_chunks(txn_file_ref.chunk_ids.clone(), encryption_state)
}

fn recover_change_set(
    ctx: &mut ApplyContext,
    e: &eraftpb::Entry,
    meta: &ShardMeta,
    encryption_key: Option<&EncryptionKey>,
    custom: &CustomRaftLog<'_>,
    meta_pack_reader: Option<&MetaPackReader>,
) -> kvengine::Result<ChangeSet> {
    let mut cs = custom.get_change_set().unwrap();
    // Change sets that only set property are applied synchronously by
    // exec_custom_log, other change sets are applied asynchronously.
    if !is_property_change_set(&cs) {
        cs.sequence = e.get_index();
        if meta.ver == cs.get_shard_ver() && !meta.is_duplicated_change_set(&mut cs) {
            // We don't have a background region worker now, should do it
            // synchronously.
            let cs1 = ctx.engine.prepare_change_set(
                std::mem::take(&mut cs),
                PrepareOpts {
                    prepare_type: FilePrepareType::from_shard_meta(meta),
                    encryption_state: encryption_key.to_encryption_state(),
                    meta_pack_reader,
                    ..Default::default()
                },
            )?;
            ctx.engine.apply_change_set(&cs1)?;
            cs = cs1.into_inner();
        }
    }
    Ok(cs)
}

struct PeerToDestroy {
    region_local_state: RegionLocalState,
    region_id: u64,
    peer_id: u64,
    shard_ver: u64,
    parent_id: Option<u64>,
}

impl kvengine::MetaIterator for RecoverHandler {
    fn iterate<F>(&mut self, mut f: F) -> kvengine::Result<()>
    where
        F: FnMut(ChangeSet),
    {
        let store_id = self.engine_id();
        let mut wb = WriteBatch::new();
        let region_to_peers = self.rf_engine.get_region_peer_map();

        let mut peers_to_destroy = vec![];
        let mut region_ids_to_destroy = HashSet::default();
        let mut destroy_peer = |region_local_state, region_id, peer_id, shard_ver, parent_id| {
            peers_to_destroy.push(PeerToDestroy {
                region_local_state,
                region_id,
                peer_id,
                shard_ver,
                parent_id,
            });
            region_ids_to_destroy.insert(region_id);
        };

        for (region_id, peer_id) in region_to_peers {
            tikv_util::set_current_region(region_id);
            if let Some(cs) = load_raft_engine_meta(&self.rf_engine, peer_id) {
                assert_eq!(region_id, cs.shard_id);
                let tag = PeerTag::new(store_id, RegionIdVer::new(region_id, cs.shard_ver));
                let region_local_state = load_region_state(&self.rf_engine, peer_id, cs.shard_ver)
                    .unwrap_or_else(|| {
                        panic!(
                            "{} recover: failed to get region state, state key {:?}",
                            tag,
                            region_state_key(cs.shard_ver)
                        );
                    });

                let parent_id = cs.has_parent().then(|| {
                    let parent = cs.get_parent();
                    self.rf_engine.add_dependent(parent.shard_id, region_id);
                    parent.shard_id
                });

                if region_local_state.get_state() == PeerState::Tombstone {
                    info!(
                        "{} recover: cleanup tombstone peer, region {:?}",
                        tag,
                        region_local_state.get_region()
                    );
                    destroy_peer(
                        region_local_state,
                        region_id,
                        peer_id,
                        cs.shard_ver,
                        parent_id,
                    );
                    continue;
                }

                // Check if the store exists in the region peers. The peer may be already
                // removed in region local state, but not destroyed yet. It's safe to destroy
                // it.
                if !region_local_state
                    .get_region()
                    .get_peers()
                    .iter()
                    .any(|p| p.get_store_id() == store_id)
                {
                    warn!(
                        "{} recover: store {} not found in region peers {:?}, set it to tombstone",
                        tag,
                        store_id,
                        region_local_state.get_region()
                    );
                    destroy_peer(
                        region_local_state,
                        region_id,
                        peer_id,
                        cs.shard_ver,
                        parent_id,
                    );
                    continue;
                }
                if let Some(contained_region_ids) = self.contained_region_ids.as_mut() {
                    if !contained_region_ids.contains(&region_id) {
                        warn!("{} recover: region removed by pd", tag);
                        destroy_peer(
                            region_local_state,
                            region_id,
                            peer_id,
                            cs.shard_ver,
                            parent_id,
                        );
                        continue;
                    }
                }
                if let Some(black_list) = self.black_list.as_mut() {
                    let snap = cs.get_snapshot();
                    if black_list.check_blocked(cs.shard_id, snap.get_outer_start()) {
                        warn!("region {} blocked by black list", cs.shard_id);
                        // Collect all file ids for blacklisted region.
                        snap.get_l0_creates().iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        snap.get_table_creates().iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        snap.get_blob_creates().iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        // Columnar files
                        snap.get_columnar_creates().iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        // Schema meta file
                        if snap.get_schema_meta().get_file_id() > 0 {
                            self.files_in_blacklist
                                .push(snap.get_schema_meta().get_file_id());
                        }
                        // Vector index files
                        snap.get_vector_indexes().iter().for_each(|vec_idx| {
                            for file in vec_idx.get_files() {
                                self.files_in_blacklist.push(file.get_id());
                            }
                        });
                        // FTS files
                        snap.fts_l0_files.iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        snap.fts_l1_files.iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        snap.fts_l2_files.iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        // Txn files
                        collect_snap_lock_txn_file_refs(snap)
                            .into_iter()
                            .flat_map(|r| r.chunk_ids)
                            .for_each(|chunk_id| {
                                self.files_in_blacklist.push(chunk_id);
                            });
                        continue;
                    }
                }
                f(cs);
            }
        }

        for mut peer in peers_to_destroy {
            let mut has_dependent = false;
            self.rf_engine
                .with_dependents(peer.region_id, |dependents| {
                    has_dependent = dependents
                        .iter()
                        .any(|dependent_id| !region_ids_to_destroy.contains(dependent_id));
                });
            if has_dependent {
                continue;
            }
            let keyspace_id = ApiV2::get_u32_keyspace_id_by_key(
                peer.region_local_state.get_region().get_start_key(),
            )
            .unwrap_or_default();
            self.rf_engine
                .iterate_peer_states(peer.peer_id, false, |k, _| {
                    wb.set_state(peer.peer_id, peer.region_id, keyspace_id, k, &[]);
                    true
                });
            peer.region_local_state.state = raft_serverpb::PeerState::Tombstone;
            let region_state_val = peer.region_local_state.write_to_bytes().unwrap();
            let region_state_key = region_state_key(peer.shard_ver);
            wb.set_state(
                peer.peer_id,
                peer.region_id,
                keyspace_id,
                &region_state_key,
                &region_state_val,
            );
            wb.truncate_raft_log(
                peer.peer_id,
                peer.region_id,
                keyspace_id,
                TRUNCATE_ALL_INDEX,
            );
            if let Some(&parent_id) = peer.parent_id.as_ref() {
                self.rf_engine.remove_dependent(parent_id, peer.region_id);
            }
            info!(
                "{}:{}:{} destroy stale/removed peer",
                store_id, peer.region_id, peer.shard_ver;
                "peer_id" => peer.peer_id,
                "parent_id" => peer.parent_id,
            );
        }

        if !wb.is_empty() {
            self.rf_engine.write(wb).unwrap();
        }
        Ok(())
    }

    fn take_files_in_blacklist(&mut self) -> Vec<u64> {
        std::mem::take(&mut self.files_in_blacklist)
    }

    fn engine_id(&self) -> u64 {
        self.store_id
    }
}

pub fn apply_custom_log_in_recover(
    engine: &Engine,
    store_id: u64,
    shard: &Shard,
    region_meta: metapb::Region,
    custom_req: CustomRequest,
) -> crate::errors::Result<()> {
    let custom = CustomRaftLog::new_from_data(custom_req.get_data());
    let applied_index = shard.get_write_sequence();
    let mut ctx = ApplyContext::new(engine.clone(), None, None, None);
    let applied_index_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
    let apply_state = RaftApplyState::new(applied_index, applied_index_term);

    let snap = shard.try_new_snap_access()?;
    let mut applier = Applier::new_for_recover(store_id, region_meta, snap, apply_state);
    ctx.exec_log_index = applied_index + 1;
    ctx.exec_log_term = applied_index_term;
    debug!("{} apply_custom_log_in_recover", shard.tag(); "log_index" => ctx.exec_log_index);
    let _ = applier.exec_custom_log(&mut ctx, TraceContext::default(), &custom, None)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_logical_replay_classifies_engine_meta_changes() {
        let mut property = ChangeSet::new();
        property.set_property_key("property".to_owned());
        assert!(should_replay_logical_change_set(&property).unwrap());

        let mut initial_flush = ChangeSet::new();
        initial_flush.mut_initial_flush();
        assert!(!should_replay_logical_change_set(&initial_flush).unwrap());

        let mut snapshot = ChangeSet::new();
        snapshot.mut_snapshot();
        should_replay_logical_change_set(&snapshot).unwrap_err();
    }
}
