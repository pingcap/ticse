// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{collections::HashMap, iter::FromIterator, sync::Arc};

use api_version::ApiV2;
use bytes::{Buf, Bytes};
use cloud_encryption::{EncryptionKey, EncryptionKeyError, EncryptionState, ToEncryptionState};
use collections::HashSet;
use kvengine::{
    ColumnarRules, Engine, FilePrepareType, IoType, PrepareOpts, Shard, ShardMeta,
    collect_snap_lock_txn_file_refs,
    table::{
        BoundedDataSet, SnapVersion,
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
    TRUNCATE_ALL_INDEX, WriteBatch, load_store_ident, raft_state_key, region_state_key,
};
use slog_global::info;
use tikv_util::{debug, warn};
use trace_event::types::TraceContext;

use crate::store::{
    Applier, ApplyContext, ApplyLogError, CustomRaftLog, PeerTag, RaftApplyState, RaftState,
    RegionIdVer, TERM_KEY, is_change_set_affect_mem_table, is_property_change_set,
    load_raft_engine_meta, load_raft_truncated_state, load_region_state,
    recovery_dependency::{DependencyRelease, RecoveryDependency},
    rlog,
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

    meta_pack_scheduler: Option<MetaPackScheduler>,
    meta_pack_reader: Option<MetaPackReader>,
}

pub const BLACK_LIST_FILE: &str = "black_list_file";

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
        let tag = shard.tag();
        let applied_index = shard.get_write_sequence();
        let applied_index_term = shard.get_property(TERM_KEY).unwrap().get_u64_le();
        let apply_state = RaftApplyState::new(applied_index, applied_index_term);
        let (region_meta, preprocessed_index) = self.load_region_meta(shard.id, shard.ver);
        let low_idx = applied_index + 1;
        let high_idx = preprocessed_index + 1;
        info!("{} recover: [{}, {})", tag, low_idx, high_idx,);
        let mut entries = Vec::with_capacity((high_idx.saturating_sub(low_idx)) as usize);
        let peer_id = self.get_peer_id(shard.id);
        self.rf_engine
            .fetch_raft_entries_to(peer_id, low_idx, high_idx, None, &mut entries, None)
            .map_err(|e| {
                let stats = self.rf_engine.get_peer_stats(peer_id);
                let truncated_state = load_raft_truncated_state(&self.rf_engine, peer_id);
                let err_msg = format!(
                    "{} entries unavailable err: {:?}, stats {:?}, truncated_state: {:?}, low: {}, high {}",
                    tag,
                    e,
                    stats,
                    truncated_state,
                    low_idx,
                    high_idx
                );
                kvengine::Error::ErrOpen(err_msg)
            })?;
        if entries.is_empty() {
            return Ok(());
        }

        let snap = match shard.try_new_snap_access() {
            Ok(snap) => snap,
            Err(kvengine::Error::EncryptionKeyUnavailable(_)) => {
                warn!(
                    "[CMEK] {} defer startup recover before building snapshot at raft index {}; live apply will retry until key resolution succeeds",
                    tag,
                    low_idx;
                );
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let encryption_key = snap.get_encryption_key();
        let mut applier = Applier::new_for_recover(self.store_id, region_meta, snap, apply_state);

        for e in &entries {
            if e.data.is_empty() || e.entry_type != eraftpb::EntryType::EntryNormal {
                continue;
            }
            ctx.exec_log_index = e.get_index();
            ctx.exec_log_term = e.get_term();
            let req = match applier.parse_cmd(e) {
                Ok(req) => req,
                Err(err) => {
                    return defer_encryption_recover(tag, ctx.exec_log_index, err);
                }
            };
            if req.get_header().get_region_epoch().version != shard.ver {
                continue;
            }
            if req.has_admin_request() {
                let admin = req.get_admin_request();
                let is_split_or_prepare_merge = admin.has_splits() || admin.has_prepare_merge();
                if is_split_or_prepare_merge && shard.has_txn_file_locks() {
                    info!("{} recover: split/prepare_merge is ignored due to txn file locks", tag; "log_index" => ctx.exec_log_index);
                } else if is_parent
                    && ctx.exec_log_index == preprocessed_index
                    && (is_split_or_prepare_merge || admin.has_commit_merge())
                {
                    // Only a version change seals the parent's Raft state at this
                    // index. A rejected PrepareMerge can precede more writes and
                    // a split that prunes the parent's pending ingest files.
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
                if rlog::is_txn_file_ref(custom.data) {
                    let txn_file_ref = custom.get_txn_file_ref().unwrap();
                    let encryption_state = encryption_key.to_encryption_state();
                    prepare_txn_file_ref(&ctx.engine, &txn_file_ref, encryption_state)?;
                }
                let cs = if rlog::is_engine_meta_log(custom.data) && !is_parent {
                    // parent table may failed to apply change set, because write cf sst is mising.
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
                if cs.as_ref().is_none_or(is_change_set_affect_mem_table) {
                    match applier.exec_custom_log_may_pause(
                        ctx,
                        TraceContext::default(),
                        &custom,
                        cs,
                    ) {
                        Ok(_) => {}
                        Err(ApplyLogError::EncryptionPause(_)) => {
                            warn!(
                                "[CMEK] {} defer startup recover at custom raft log {}; live apply will retry until key resolution succeeds",
                                tag, ctx.exec_log_index,
                            );
                            return Ok(());
                        }
                        Err(ApplyLogError::Error(err)) => {
                            // Only duplicated pre-split may fail, we can ignore this error.
                            warn!("{} failed to execute custom log {:?}", tag, err);
                        }
                    }
                }
            }
            applier.apply_state.applied_index = ctx.exec_log_index;
            applier.apply_state.applied_index_term = ctx.exec_log_term;
        }
        if let Some(last_entry) = entries.last() {
            shard.update_write_sequence_on_recover(last_entry.index);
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

fn prepare_txn_file_ref(
    kv: &Engine,
    txn_file_ref: &kvenginepb::TxnFileRef,
    encryption_state: EncryptionState,
) -> kvengine::Result<()> {
    let manager = kv.get_txn_chunk_manager();
    manager.prepare_txn_chunks(
        txn_file_ref.chunk_ids.clone(),
        encryption_state,
        IoType::Other,
    )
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
        let columnar_rules = ColumnarRules::from_raft(&cs);
        if meta.ver == cs.get_shard_ver() && !meta.is_duplicated_change_set(&mut cs, columnar_rules)
        {
            // A rejected entry can be newer than the last persisted metadata
            // change. Repeat the peer's overlap checks after file-ID dedup.
            if cs.has_ingest_files() {
                let ingest = cs.get_ingest_files();
                if meta
                    .check_raft_ingest_overlap(ingest, columnar_rules)
                    .is_some()
                    || (kvengine::is_legacy_ingest(ingest).is_none()
                        && ingest
                            .get_table_creates()
                            .iter()
                            .any(|file| !meta.range.contains_bound(file.data_bound())))
                {
                    return Ok(cs);
                }
            } else if meta.check_overlap_for_compaction(&cs).is_some() {
                return Ok(cs);
            }
            // We don't have a background region worker now, should do it
            // synchronously.
            let cs1 = ctx.engine.prepare_change_set(
                std::mem::take(&mut cs),
                PrepareOpts {
                    columnar_rules,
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
    release: Option<DependencyRelease>,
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
        let mut destroy_peer = |region_local_state,
                                region_id,
                                peer_id,
                                shard_ver,
                                dependency: Option<RecoveryDependency>,
                                cause| {
            peers_to_destroy.push(PeerToDestroy {
                region_local_state,
                region_id,
                peer_id,
                shard_ver,
                release: dependency.map(|edge| DependencyRelease::new(edge, cause)),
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

                let dependency = RecoveryDependency::from_change_set(&cs);
                if let Some(edge) = dependency {
                    if self.rf_engine.add_dependent(edge.split_dependency()) {
                        edge.log(store_id, "recovered", "recovery_scan");
                    }
                }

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
                        dependency,
                        "recovery_tombstone",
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
                        dependency,
                        "recovery_removed_peer",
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
                            dependency,
                            "recovery_region_removed_by_pd",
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

        let mut persisted_releases = Vec::new();
        for mut peer in peers_to_destroy {
            let mut has_dependent = false;
            self.rf_engine
                .with_dependents(peer.region_id, |dependents| {
                    has_dependent = dependents
                        .keys()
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
            if let Some(release) = peer.release {
                let (_, removed) = self
                    .rf_engine
                    .release_dependent(release.edge.split_dependency());
                if removed {
                    persisted_releases.push(release);
                }
            }
            info!(
                "{}:{}:{} destroy stale/removed peer",
                store_id, peer.region_id, peer.shard_ver;
                "peer_id" => peer.peer_id,
                "parent_id" => peer.release.map(|release| release.edge.parent.id),
            );
        }

        if !wb.is_empty() {
            self.rf_engine.write(wb).unwrap();
            for release in persisted_releases {
                release
                    .edge
                    .log(store_id, "release_persisted", release.cause);
            }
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

#[test]
fn test_recover_skips_overlapping_compaction_and_other_rejected_edits() {
    use kvengine::{FileMeta, WRITE_CF, util::new_table_create_pb};

    let (engines, _dir) = crate::store::tests::new_test_engines();
    let mut ctx = ApplyContext::new(engines.kv.clone(), None, None, None);
    let mut meta = crate::store::load_engine_meta(&engines.raft, 1, 1).unwrap();
    let table = |id, lo, hi| new_table_create_pb(id, 3, WRITE_CF as i32, vec![lo], vec![hi], 0);
    meta.add_file(903, FileMeta::from_table(&table(903, 4, 5)));
    let mut entry = eraftpb::Entry::default();
    entry.set_index(meta.seq + 1);

    // Rejected outputs can already be gone. Replaying the same log again
    // must never try to prepare those files or advance the shard metadata.
    let mut check = |mut cs: kvenginepb::ChangeSet| {
        let mut builder = rlog::CustomBuilder::new();
        builder.set_proposed_change_set(&mut cs);
        let req = builder.build();
        let log = CustomRaftLog::new_from_data(req.get_data());
        let shard = engines.kv.get_shard(meta.id).unwrap();
        let seq = shard.get_meta_sequence();
        for _ in 0..2 {
            recover_change_set(&mut ctx, &entry, &meta, None, &log, None).unwrap();
            assert_eq!(shard.get_meta_sequence(), seq);
        }
    };
    let edit = || kvengine::new_change_set(meta.id, meta.ver);
    for major in [false, true] {
        let mut cs = edit();
        let creates = if major {
            cs.mut_major_compaction()
                .mut_sstable_change()
                .mut_table_creates()
        } else {
            cs.mut_compaction().level = 2;
            cs.mut_compaction().mut_table_creates()
        };
        creates.push(table(904, 1, 9));
        check(cs);
    }
    let mut ingest = edit();
    ingest
        .mut_ingest_files()
        .mut_table_creates()
        .push(table(904, 1, 9));
    check(ingest);
    let mut destroy = edit();
    let change = destroy.mut_destroy_range();
    change.mut_table_deletes().push(kvenginepb::TableDelete {
        id: 902,
        level: 3,
        ..Default::default()
    });
    change.mut_table_creates().push(table(904, 1, 2));
    check(destroy);
    for snap_version in [0, 10] {
        let mut cs = edit();
        let comp = cs.mut_columnar_compaction();
        comp.target_level = 2;
        comp.snap_version = snap_version;
        comp.mut_input_schema().set_file_id(700);
        check(cs);
    }
}
