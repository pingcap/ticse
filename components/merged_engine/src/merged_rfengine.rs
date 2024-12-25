// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use kvproto::{metapb, metapb::Peer};
use native_br::restore_keyspace::BackupCluster;
use protobuf::Message;
use rfengine::RfEngine;
use rfenginepb::ClusterBackupMeta;
use tikv::config::TikvConfig;

use crate::MergedEngineContext;

/// MergedRaftEngine collects the raft logs from all stores and merge them by
/// latest commit, then produce a single deduplicated rfengine.
pub struct MergedRfEngine {
    ctx: MergedEngineContext,
    origins: HashMap<u64, RfEngine>,
    region_commit_index: HashMap<u64, u64>,
    pub(crate) merged: RfEngine,
    current_backup_meta: ClusterBackupMeta,
}

impl MergedRfEngine {
    pub fn new(ctx: MergedEngineContext, backup_meta: ClusterBackupMeta) -> Self {
        let merged_dir = ctx.local_dir.join("merged");
        let merged_cfg = rfengine::RfEngineConfig::default();
        let merged = RfEngine::open(merged_dir.as_path(), &merged_cfg, None, None).unwrap();
        let mut region_commit_index = HashMap::new();
        let mut origins = HashMap::new();
        for store in backup_meta.get_stores() {
            let mut store_config = TikvConfig::default();
            let store_path = ctx.local_dir.join(store.store_id.to_string());
            store_config.storage.data_dir = store_path.to_str().unwrap().to_string();
            store_config.raft_store.raftdb_path =
                store_path.join("raft").to_str().unwrap().to_string();
            store_config.rfengine.lightweight_backup = false;
            let rfengine = BackupCluster::setup_raft_engine(
                format!("merged_{}", store.store_id).as_str(),
                store.store_id,
                &backup_meta,
                &store_config,
                ctx.pd.clone(),
                ctx.fs.clone(),
                ctx.config.timeout_fetch_wal.0,
                false,
                None,
            )
            .unwrap();
            let region_peers_map = rfengine.get_region_peer_map();
            let mut entry_buf = Vec::new();
            for (region_id, peer_id) in region_peers_map {
                if region_id == 0 {
                    continue;
                }
                let region_state =
                    rfstore::store::load_last_peer_state(&rfengine, peer_id).unwrap();
                let region_version = region_state.get_region().get_region_epoch().get_version();
                let raft_state =
                    rfstore::store::load_peer_raft_state(&rfengine, peer_id, region_version)
                        .unwrap();
                let commit = raft_state.get_commit();
                if region_commit_index.get(&region_id).cloned().unwrap_or(0) >= commit {
                    continue;
                }
                let mut batch = rfengine::WriteBatch::new();
                region_commit_index.insert(region_id, commit);
                // merge states
                rfengine.iterate_peer_states(peer_id, false, |k, v| {
                    if k.starts_with(rfengine::REGION_META_KEY_PREFIX) {
                        let mut origin_state = kvproto::raft_serverpb::RegionLocalState::new();
                        origin_state.merge_from_bytes(v).unwrap();
                        let merged_region_state =
                            merge_region_local_state(&region_state, ctx.config.merged_store_id);
                        let data = merged_region_state.write_to_bytes().unwrap();
                        batch.set_state(
                            region_id,
                            region_id,
                            &rfengine::region_state_key(region_version),
                            &data,
                        );
                    } else {
                        batch.set_state(region_id, region_id, k, v);
                    }
                });
                // merge raft logs
                let next_index = merged
                    .get_last_index(region_id)
                    .unwrap_or_else(|| rfengine.get_truncated_index(peer_id).unwrap())
                    + 1;
                rfengine
                    .fetch_raft_entries_to(peer_id, next_index, commit + 1, None, &mut entry_buf)
                    .unwrap();
                for entry in entry_buf.iter() {
                    batch.append_raft_log(region_id, region_id, entry);
                }
                merged.write(batch).unwrap();
            }
            origins.insert(store.store_id, rfengine);
        }
        Self {
            ctx,
            origins,
            merged,
            region_commit_index,
            current_backup_meta: backup_meta,
        }
    }
}

// merged region meta has a single peer with id same as region id.
fn merged_region_meta(origin_region: &metapb::Region, store_id: u64) -> metapb::Region {
    let mut merged_peer = Peer::new();
    merged_peer.set_id(origin_region.get_id());
    merged_peer.set_store_id(store_id);
    let mut merged_region = origin_region.clone();
    merged_region.set_peers(vec![merged_peer].into());
    merged_region
}

fn merge_region_local_state(
    origin: &kvproto::raft_serverpb::RegionLocalState,
    store_id: u64,
) -> kvproto::raft_serverpb::RegionLocalState {
    let mut merged = origin.clone();
    merged.set_region(merged_region_meta(origin.get_region(), store_id));
    if merged.has_merge_state() {
        let merge_state = merged.get_merge_state();
        if merge_state.has_target() {
            let new_target = merged_region_meta(merge_state.get_target(), store_id);
            merged.mut_merge_state().set_target(new_target);
        }
    }
    merged
}
