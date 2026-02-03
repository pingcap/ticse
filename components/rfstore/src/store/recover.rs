// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, iter::FromIterator, sync::Arc, time::Duration};

use api_version::ApiV2;
use bytes::Buf;
use cloud_encryption::EncryptionKey;
use collections::HashSet;
use kvengine::{collect_snap_lock_txn_file_refs, Engine, Shard, ShardMeta};
use kvenginepb::ChangeSet;
use kvproto::{
    metapb,
    raft_cmdpb::{CustomRequest, RaftCmdRequest},
    raft_serverpb::{self, RegionLocalState},
};
use protobuf::Message;
use raft_proto::eraftpb;
use raftstore::store::metrics::BLACKLIST_REGION_GAUGE;
use rfengine::{
    load_store_ident, raft_state_key, region_state_key, WriteBatch, KV_ENGINE_META_KEY,
    TRUNCATE_ALL_INDEX,
};
use slog_global::info;
use tikv_util::{debug, time::Instant, warn};
use trace_event::types::TraceContext;

use crate::store::{
    is_change_set_affect_mem_table, is_property_change_set, load_raft_truncated_state,
    load_region_state, rlog, Applier, ApplyContext, CustomRaftLog, PeerTag, RaftApplyState,
    RaftState, RegionIdVer, TERM_KEY,
};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct ReplayStats {
    entries: u64,
    bytes: u64,
    fetch_duration: Duration,
    apply_duration: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayOutcome {
    Completed,
    EarlyExit { at: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ApplyOutcome {
    Continue,
    EarlyExit { at: u64 },
}

fn replay_in_chunks<Fetch, Apply, Progress>(
    low_idx: u64,
    high_idx: u64,
    max_fetch_size: usize,
    mut fetch: Fetch,
    mut apply: Apply,
    mut on_progress: Progress,
) -> kvengine::Result<(ReplayOutcome, ReplayStats)>
where
    Fetch: FnMut(
        u64,   // low
        u64,   // high
        usize, // max_size
        &mut Vec<eraftpb::Entry>,
    ) -> kvengine::Result<()>,
    Apply: FnMut(&[eraftpb::Entry]) -> kvengine::Result<ApplyOutcome>,
    Progress: FnMut(u64 /* next_idx */, u64 /* target_idx */, ReplayStats),
{
    if high_idx <= low_idx {
        return Ok((ReplayOutcome::Completed, ReplayStats::default()));
    }

    let mut stats = ReplayStats::default();
    let mut entries = Vec::new();
    let mut next_idx = low_idx;

    while next_idx < high_idx {
        entries.clear();

        let fetch_timer = Instant::now_coarse();
        fetch(next_idx, high_idx, max_fetch_size, &mut entries)?;
        stats.fetch_duration += fetch_timer.saturating_elapsed();

        if entries.is_empty() {
            return Err(kvengine::Error::ErrOpen(format!(
                "empty entries fetched, low: {}, high {}",
                next_idx, high_idx
            )));
        }

        let chunk_last_idx = entries.last().unwrap().get_index();
        let chunk_bytes: u64 = entries.iter().map(|e| e.data.len() as u64).sum();
        stats.entries += entries.len() as u64;
        stats.bytes += chunk_bytes;

        let apply_timer = Instant::now_coarse();
        let outcome = apply(&entries)?;
        stats.apply_duration += apply_timer.saturating_elapsed();

        next_idx = chunk_last_idx + 1;
        on_progress(next_idx, high_idx - 1, stats);

        match outcome {
            ApplyOutcome::Continue => {}
            ApplyOutcome::EarlyExit { at } => return Ok((ReplayOutcome::EarlyExit { at }, stats)),
        }
    }

    Ok((ReplayOutcome::Completed, stats))
}

#[derive(Clone)]
pub struct RecoverHandler {
    rf_engine: rfengine::RfEngine,
    store_id: u64,
    region_peer_map: Arc<HashMap<u64, u64>>,
    black_list: Option<BlackList>,
    contained_region_ids: Option<HashSet<u64>>,
    files_in_blacklist: Vec<u64>,
    merged_engine: bool,
    max_fetch_size: usize,
    recover_skip_replay_threshold: Option<u64>,
}

pub const BLACK_LIST_FILE: &str = "black_list_file";

#[derive(Clone)]
pub struct BlackList {
    keyspace_ids: HashSet<u32>,
    region_ids: HashSet<u64>,
}

impl BlackList {
    pub fn new(mut keyspace_ids: Vec<u32>, mut region_ids: Vec<u64>) -> Self {
        BLACKLIST_REGION_GAUGE.add(region_ids.len() as i64);
        Self {
            keyspace_ids: HashSet::from_iter(keyspace_ids.drain(..)),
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
        self.region_ids.contains(&region_id)
    }

    pub(crate) fn is_region_blocked(&self, region_id: u64) -> bool {
        self.region_ids.contains(&region_id)
    }

    pub(crate) fn is_keyspace_blocked(&self, keyspace_id: u32) -> bool {
        self.keyspace_ids.contains(&keyspace_id)
    }

    pub fn add_regions(&mut self, region_ids: Vec<u64>) {
        BLACKLIST_REGION_GAUGE.add(region_ids.len() as i64);
        self.region_ids.extend(region_ids);
    }
}

impl RecoverHandler {
    pub fn new(
        rf_engine: rfengine::RfEngine,
        max_fetch_size: usize,
        recover_skip_replay_threshold: Option<u64>,
    ) -> Self {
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
            max_fetch_size,
            recover_skip_replay_threshold,
        }
    }

    pub fn set_contained_region_ids(&mut self, mut region_ids: Vec<u64>) {
        self.contained_region_ids = Some(HashSet::from_iter(region_ids.drain(..)))
    }

    pub fn set_merged_engine(&mut self, merged_engine: bool) {
        self.merged_engine = merged_engine;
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

    fn get_state_keys(&self, peer_id: u64) -> Vec<Vec<u8>> {
        let mut state_keys = vec![];
        self.rf_engine.iterate_peer_states(peer_id, false, |k, _| {
            state_keys.push(k.to_vec());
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
    ) -> kvengine::Result<()> {
        let tag = shard.tag();
        let applied_index = shard.get_write_sequence();
        let applied_index_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let apply_state = RaftApplyState::new(applied_index, applied_index_term);
        let (region_meta, preprocessed_index) = self.load_region_meta(shard.id, shard.ver);
        let low_idx = applied_index + 1;
        let high_idx = preprocessed_index + 1;

        let max_fetch_size = if self.max_fetch_size > 0 {
            self.max_fetch_size
        } else {
            32 * 1024 * 1024 // 32MB is a reasonable default max fetch size
        };

        let gap = preprocessed_index.saturating_sub(applied_index);
        if let Some(threshold) = self.recover_skip_replay_threshold
            && gap > threshold
        {
            warn!(
                "{} skip kvengine recovery replay due to large gap",
                tag;
                "applied" => applied_index,
                "preprocessed" => preprocessed_index,
                "gap" => gap,
                "threshold" => threshold,
            );
            return Ok(());
        }

        info!(
            "{} recover from applied {} to index {}",
            tag, applied_index, preprocessed_index;
            "total" => gap,
            "fetch_max_size" => max_fetch_size,
        );

        if high_idx <= low_idx {
            return Ok(());
        }

        let recover_timer = Instant::now_coarse();
        let mut last_progress_log = Instant::now_coarse();
        let peer_id = self.get_peer_id(shard.id);

        let snap = shard.new_snap_access();
        let encryption_key = snap.get_encryption_key();
        let mut applier = Applier::new_for_recover(self.store_id, region_meta, snap, apply_state);

        let (outcome, stats) = replay_in_chunks(
            low_idx,
            high_idx,
            max_fetch_size,
            |low, high, max_size, buf| {
                self.rf_engine
                    .fetch_raft_entries_to(peer_id, low, high, Some(max_size), buf, None)
                    .map(|_| ())
                    .map_err(|e| {
                        let stats = self.rf_engine.get_peer_stats(peer_id);
                        let truncated_state = load_raft_truncated_state(&self.rf_engine, peer_id);
                        let err_msg = format!(
                            "{} entries unavailable err: {:?}, stats {:?}, truncated_state: {:?}, low: {}, high {}",
                            tag,
                            e,
                            stats,
                            truncated_state,
                            low,
                            high
                        );
                        kvengine::Error::ErrOpen(err_msg)
                    })
            },
            |entries| {
                for e in entries {
                    if e.data.is_empty() || e.entry_type != eraftpb::EntryType::EntryNormal {
                        continue;
                    }
                    ctx.exec_log_index = e.get_index();
                    ctx.exec_log_term = e.get_term();
                    let req = applier.parse_cmd(e);
                    if req.get_header().get_region_epoch().version != shard.ver {
                        continue;
                    }
                    if req.has_admin_request() {
                        let admin = req.get_admin_request();
                        let is_split_or_prepare_merge =
                            admin.has_splits() || admin.has_prepare_merge();
                        if is_split_or_prepare_merge && shard.has_txn_file_locks() {
                            info!(
                                "{} recover: split/prepare_merge is ignored due to txn file locks",
                                tag;
                                "log_index" => ctx.exec_log_index,
                            );
                        } else if is_split_or_prepare_merge || admin.has_commit_merge() {
                            // We are recovering an parent shard, we need to switch the mem-table
                            // for children to copy.
                            ctx.engine.switch_mem_table(
                                shard,
                                meta.base_version + ctx.exec_log_index,
                                true,
                                ctx.exec_log_index,
                            );
                            return Ok(ApplyOutcome::EarlyExit {
                                at: ctx.exec_log_index,
                            });
                        } else {
                            Self::execute_admin_request(&mut applier, ctx, req)?;
                        }
                    } else if let Some(custom) = rlog::get_custom_log(&req) {
                        if rlog::is_txn_file_ref(custom.data) {
                            let txn_file_ref = custom.get_txn_file_ref().unwrap();
                            prepare_txn_file_ref(
                                &ctx.engine,
                                &txn_file_ref,
                                encryption_key.clone(),
                            )?;
                        }
                        let cs = if rlog::is_engine_meta_log(custom.data) {
                            Some(recover_change_set(
                                ctx,
                                e,
                                meta,
                                encryption_key.as_ref(),
                                &custom,
                            )?)
                        } else {
                            None
                        };
                        if cs.as_ref().map_or(true, is_change_set_affect_mem_table) {
                            if let Err(err) =
                                applier.exec_custom_log(ctx, TraceContext::default(), &custom, cs)
                            {
                                // Only duplicated pre-split may fail, we can ignore this error.
                                warn!("{} failed to execute custom log {:?}", tag, err);
                            }
                        }
                    }
                    applier.apply_state.applied_index = ctx.exec_log_index;
                    applier.apply_state.applied_index_term = ctx.exec_log_term;
                }
                Ok(ApplyOutcome::Continue)
            },
            |next_idx, _target, stats| {
                if last_progress_log.saturating_elapsed() >= Duration::from_secs(5) {
                    last_progress_log = Instant::now_coarse();
                    info!(
                        "{} recover progress",
                        tag;
                        "applied" => next_idx.saturating_sub(1),
                        "target" => preprocessed_index,
                        "entries" => stats.entries,
                        "bytes" => stats.bytes,
                        "fetch" => ?stats.fetch_duration,
                        "apply" => ?stats.apply_duration,
                        "total_time" => ?recover_timer.saturating_elapsed(),
                    );
                }
            },
        )?;

        match outcome {
            ReplayOutcome::Completed => {
                info!(
                    "{} recover replay finished",
                    tag;
                    "range" => format!("[{},{}]", low_idx, preprocessed_index),
                    "entries" => stats.entries,
                    "bytes" => stats.bytes,
                    "fetch" => ?stats.fetch_duration,
                    "apply" => ?stats.apply_duration,
                    "total_time" => ?recover_timer.saturating_elapsed(),
                );
            }
            ReplayOutcome::EarlyExit { at } => {
                info!(
                    "{} recover replay finished",
                    tag;
                    "range" => format!("[{},{}]", low_idx, preprocessed_index),
                    "entries" => stats.entries,
                    "bytes" => stats.bytes,
                    "fetch" => ?stats.fetch_duration,
                    "apply" => ?stats.apply_duration,
                    "total_time" => ?recover_timer.saturating_elapsed(),
                    "early_exit" => true,
                    "at" => at,
                );
            }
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
    ) -> kvengine::Result<()> {
        let mut ctx = ApplyContext::new(engine.clone(), None, None);
        self.recover_with_apply_ctx(&mut ctx, shard, meta)
    }
}

fn prepare_txn_file_ref(
    kv: &Engine,
    txn_file_ref: &kvenginepb::TxnFileRef,
    encryption_key: Option<EncryptionKey>,
) -> kvengine::Result<()> {
    let manager = kv.get_txn_chunk_manager();
    manager.prepare_txn_chunks(txn_file_ref.chunk_ids.clone(), encryption_key)
}

fn recover_change_set(
    ctx: &mut ApplyContext,
    e: &eraftpb::Entry,
    meta: &ShardMeta,
    encryption_key: Option<&EncryptionKey>,
    custom: &CustomRaftLog<'_>,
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
                false,
                meta.use_ia(),
                None,
                None,
                encryption_key.cloned(),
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

        let mut dropped_regions = Vec::new();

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
            if let Some(val) = self.rf_engine.get_state(peer_id, KV_ENGINE_META_KEY) {
                let mut cs = kvenginepb::ChangeSet::new();
                if let Err(e) = cs.merge_from_bytes(&val) {
                    return Err(kvengine::Error::ErrOpen(e.to_string()));
                }
                assert_eq!(region_id, cs.shard_id);

                if let Some(threshold) = self.recover_skip_replay_threshold {
                    let raft_state_key = raft_state_key(cs.shard_ver);
                    let raft_state_val = self.rf_engine.get_state(peer_id, raft_state_key.chunk());
                    if let Some(raft_state_val) = raft_state_val {
                        let mut raft_state = RaftState::default();
                        raft_state.unmarshal(raft_state_val.as_ref());
                        let preprocessed_index = raft_state.last_preprocessed_index;
                        if let Some(snap) = kvenginepb::get_any_snap_from_changeset(&cs) {
                            let persisted = snap.data_sequence;
                            let gap = preprocessed_index.saturating_sub(persisted);
                            if gap > threshold {
                                let region_local_state = load_region_state(
                                    &self.rf_engine,
                                    peer_id,
                                    cs.shard_ver,
                                )
                                .unwrap_or_else(|| {
                                    panic!(
                                        "{}:{}:{} failed to get region state, state key {:?}",
                                        store_id,
                                        region_id,
                                        cs.shard_ver,
                                        region_state_key(cs.shard_ver),
                                    );
                                });
                                warn!(
                                    "region {} dropped on huge kvengine recovery gap",
                                    region_id;
                                    "peer_id" => peer_id,
                                    "persisted" => persisted,
                                    "preprocessed" => preprocessed_index,
                                    "gap" => gap,
                                    "threshold" => threshold,
                                );
                                crate::store::metrics::STORE_RECOVER_DROPPED_PEERS_TOTAL
                                    .with_label_values(&["huge_gap"])
                                    .inc();
                                dropped_regions.push(region_id);
                                let parent_id = cs.has_parent().then(|| cs.get_parent().shard_id);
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
                    }
                }

                let region_local_state = load_region_state(&self.rf_engine, peer_id, cs.shard_ver)
                    .unwrap_or_else(|| {
                        panic!(
                            "{}:{}:{} failed to get region state, state key {:?}",
                            store_id,
                            region_id,
                            cs.shard_ver,
                            region_state_key(cs.shard_ver),
                        );
                    });

                let parent_id = cs.has_parent().then(|| {
                    let parent = cs.get_parent();
                    self.rf_engine.add_dependent(parent.shard_id, region_id);
                    parent.shard_id
                });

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
                        "store {} not found in region peers {:?}, set it to tombstone",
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
                        warn!("region {} removed by pd", region_id);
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
                        snap.get_columnar_creates().iter().for_each(|f| {
                            self.files_in_blacklist.push(f.get_id());
                        });
                        if snap.get_schema_meta().get_file_id() > 0 {
                            self.files_in_blacklist
                                .push(snap.get_schema_meta().get_file_id());
                        }
                        snap.get_vector_indexes().iter().for_each(|vec_idx| {
                            for file in vec_idx.get_files() {
                                self.files_in_blacklist.push(file.get_id());
                            }
                        });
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

            self.rf_engine
                .iterate_peer_states(peer.peer_id, false, |k, _| {
                    wb.set_state(peer.peer_id, peer.region_id, k, &[]);
                    true
                });
            peer.region_local_state.state = raft_serverpb::PeerState::Tombstone;
            let region_state_val = peer.region_local_state.write_to_bytes().unwrap();
            let region_state_key = region_state_key(peer.shard_ver);
            wb.set_state(
                peer.peer_id,
                peer.region_id,
                &region_state_key,
                &region_state_val,
            );
            wb.truncate_raft_log(peer.peer_id, peer.region_id, TRUNCATE_ALL_INDEX);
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

        if !dropped_regions.is_empty() {
            // Avoid producing an extremely large log line when many regions are dropped.
            const MAX_LOGGED: usize = 128;
            let mut logged = dropped_regions.clone();
            let truncated = logged.len() > MAX_LOGGED;
            if truncated {
                logged.truncate(MAX_LOGGED);
            }
            warn!(
                "store {} dropped peers on huge recovery gap",
                store_id;
                "count" => dropped_regions.len(),
                "regions" => ?logged,
                "truncated" => truncated,
            );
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
    let mut ctx = ApplyContext::new(engine.clone(), None, None);
    let applied_index_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
    let apply_state = RaftApplyState::new(applied_index, applied_index_term);

    let snap = shard.new_snap_access();
    let mut applier = Applier::new_for_recover(store_id, region_meta, snap, apply_state);
    ctx.exec_log_index = applied_index + 1;
    ctx.exec_log_term = applied_index_term;
    debug!("{} apply_custom_log_in_recover", shard.tag(); "log_index" => ctx.exec_log_index);
    let _ = applier.exec_custom_log(&mut ctx, TraceContext::default(), &custom, None)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use kvengine::MetaIterator;
    use kvproto::{
        metapb,
        raft_serverpb::{PeerState, RegionLocalState, StoreIdent},
    };
    use protobuf::Message;
    use rfengine::RfEngineConfig;
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn test_replay_in_chunks_splits_large_range() {
        let low_idx = 1;
        let high_idx = 101;
        let bytes_per_entry = 1024;
        let max_fetch_size = 4 * 1024;
        let expected_fetches = 25;

        let mut fetch_calls = 0;
        let mut progress_calls = 0;
        let mut expected_next = low_idx;

        let (outcome, stats) = replay_in_chunks(
            low_idx,
            high_idx,
            max_fetch_size,
            |low, high, max_size, buf| {
                fetch_calls += 1;
                assert!(high > low);
                let max_entries = (max_size / bytes_per_entry).max(1) as u64;
                let remaining = high - low;
                let n = remaining.min(max_entries);

                for i in 0..n {
                    let mut e = eraftpb::Entry::default();
                    e.index = low + i;
                    e.term = 1;
                    e.entry_type = eraftpb::EntryType::EntryNormal;
                    e.data = vec![0; bytes_per_entry].into();
                    buf.push(e);
                }
                Ok(())
            },
            |entries| {
                assert!(!entries.is_empty());
                assert_eq!(entries.first().unwrap().get_index(), expected_next);
                expected_next = entries.last().unwrap().get_index() + 1;
                Ok(ApplyOutcome::Continue)
            },
            |_next_idx, _target_idx, _stats| {
                progress_calls += 1;
            },
        )
        .unwrap();

        assert_eq!(outcome, ReplayOutcome::Completed);
        assert_eq!(fetch_calls, expected_fetches);
        assert_eq!(progress_calls, expected_fetches);
        assert_eq!(expected_next, high_idx);
        assert_eq!(stats.entries, (high_idx - low_idx) as u64);
        assert_eq!(
            stats.bytes,
            (high_idx - low_idx) as u64 * bytes_per_entry as u64
        );
    }

    #[test]
    fn test_meta_iter_drop_peer_on_huge_gap() {
        let tmp_dir = TempDir::new().unwrap();
        let data_dir = tmp_dir.path();

        let mut rfengine_cfg = RfEngineConfig::default();
        rfengine_cfg.wal_sync_dir = format!("{}/wal", data_dir.display());
        rfengine_cfg.wal_secondary_dir = format!("{}/wal2", data_dir.display());

        let rf_engine = rfengine::RfEngine::open(
            data_dir.join("rfengine").as_path(),
            &rfengine_cfg,
            Some(data_dir),
            None,
        )
        .unwrap();

        // Ensure RecoverHandler uses store_id=1 so it won't destroy the peer
        // for "store not found in region peers".
        let mut ident = StoreIdent::default();
        ident.set_store_id(1);
        rfengine::save_store_ident(&rf_engine, &ident);

        let region_id = 1;
        let peer_id = 1;
        let shard_ver = 1;

        // Prepare persisted kvengine metadata (data_sequence is the persisted index).
        let mut cs = kvengine::meta::new_change_set(region_id, shard_ver);
        let snap = cs.mut_snapshot();
        snap.set_outer_end(kvengine::meta::GLOBAL_SHARD_END_KEY.to_vec());
        snap.set_data_sequence(10);

        // Prepare region local state.
        let mut region = metapb::Region::default();
        region.set_id(region_id);
        region.mut_region_epoch().set_version(shard_ver);
        let mut peer = metapb::Peer::default();
        peer.set_id(peer_id);
        peer.set_store_id(1);
        region.mut_peers().push(peer);
        let mut region_local_state = RegionLocalState::default();
        region_local_state.set_region(region);
        region_local_state.set_state(PeerState::Normal);

        // Prepare raft state with a very large preprocessed index.
        let mut raft_state = crate::store::RaftState::default();
        raft_state.set_last_preprocessed_index(1_000_000);

        let cs_bytes = cs.write_to_bytes().unwrap();
        let region_state_key = rfengine::region_state_key(shard_ver);
        let raft_state_key = rfengine::raft_state_key(shard_ver);
        let region_state_bytes = region_local_state.write_to_bytes().unwrap();
        let raft_state_bytes = raft_state.marshal();

        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(peer_id, region_id, rfengine::KV_ENGINE_META_KEY, &cs_bytes);
        wb.set_state(
            peer_id,
            region_id,
            region_state_key.chunk(),
            &region_state_bytes,
        );
        wb.set_state(
            peer_id,
            region_id,
            raft_state_key.chunk(),
            raft_state_bytes.chunk(),
        );
        rf_engine.write(wb).unwrap();

        let mut recoverer = RecoverHandler::new(rf_engine.clone(), 32 * 1024 * 1024, Some(100));

        let mut yielded = Vec::new();
        recoverer.iterate(|cs| yielded.push(cs)).unwrap();

        // Dropped peers should not be yielded to kvengine meta iterator.
        assert!(yielded.is_empty());

        // Peer should be tombstoned and kvengine meta cleared.
        let state = rf_engine.load_region_state(peer_id, shard_ver).unwrap();
        assert_eq!(state.get_state(), PeerState::Tombstone);
        assert!(
            rf_engine
                .get_state(peer_id, rfengine::KV_ENGINE_META_KEY)
                .is_none()
        );
    }

    #[test]
    fn test_recover_skip_replay_on_huge_gap() {
        let tmp_dir = TempDir::new().unwrap();
        let data_dir = tmp_dir.path();

        let mut rfengine_cfg = RfEngineConfig::default();
        rfengine_cfg.wal_sync_dir = format!("{}/wal", data_dir.display());
        rfengine_cfg.wal_secondary_dir = format!("{}/wal2", data_dir.display());

        let rf_engine = rfengine::RfEngine::open(
            data_dir.join("rfengine").as_path(),
            &rfengine_cfg,
            Some(data_dir),
            None,
        )
        .unwrap();

        let mut ident = StoreIdent::default();
        ident.set_store_id(1);
        rfengine::save_store_ident(&rf_engine, &ident);

        let region_id = 1;
        let peer_id = 1;
        let shard_ver = 1;

        // Region local state with this store as a member.
        let mut region = metapb::Region::default();
        region.set_id(region_id);
        region.mut_region_epoch().set_version(shard_ver);
        let mut peer = metapb::Peer::default();
        peer.set_id(peer_id);
        peer.set_store_id(1);
        region.mut_peers().push(peer);
        let mut region_local_state = RegionLocalState::default();
        region_local_state.set_region(region);
        region_local_state.set_state(PeerState::Normal);

        // Raft state indicates a very large preprocessed index.
        let mut raft_state = crate::store::RaftState::default();
        raft_state.set_last_preprocessed_index(1_000_000);
        let region_state_key = rfengine::region_state_key(shard_ver);
        let raft_state_key = rfengine::raft_state_key(shard_ver);

        let region_state_bytes = region_local_state.write_to_bytes().unwrap();
        let raft_state_bytes = raft_state.marshal();

        // Persist required rfengine states. Note we intentionally do NOT write
        // any raft log entries, so if recovery does not skip replay it will
        // fail when trying to fetch entries.
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(
            peer_id,
            region_id,
            region_state_key.chunk(),
            &region_state_bytes,
        );
        wb.set_state(
            peer_id,
            region_id,
            raft_state_key.chunk(),
            raft_state_bytes.chunk(),
        );
        rf_engine.write(wb).unwrap();

        let recoverer = RecoverHandler::new(rf_engine, 32 * 1024 * 1024, Some(100));

        // Create a minimal kvengine shard to pass applied state.
        let (test_engine, _applier_tx) = kvengine::test_engine::new_test_engine();
        let shard = test_engine.get_shard(region_id).unwrap();
        shard.set_property(crate::store::TERM_KEY, &1u64.to_le_bytes());

        let mut initial = kvengine::meta::new_change_set(region_id, shard_ver);
        let snap = initial.mut_snapshot();
        snap.set_outer_end(kvengine::meta::GLOBAL_SHARD_END_KEY.to_vec());
        snap.set_data_sequence(0);
        let meta = kvengine::meta::ShardMeta::new(test_engine.get_engine_id(), &initial);

        let mut ctx = ApplyContext::new(test_engine.clone(), None, None);
        recoverer
            .recover_with_apply_ctx(&mut ctx, &shard, &meta)
            .unwrap();
    }
}
