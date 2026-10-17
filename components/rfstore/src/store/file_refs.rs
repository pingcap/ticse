// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Reference inspection for peers without a kvengine Shard. This reuses the
//! persisted ShardMeta and retained log suffix, including uncommitted entries.
//! The inventory is not a lease: destructive DFS GC stays fenced until a
//! protocol coordinates new references, snapshot users and peer migration.

use std::collections::HashSet;

use kvengine::{ENCRYPTION_META_KEY, TXN_FILE_REF};
use kvenginepb::{ChangeSet, Properties, Snapshot};
use kvproto::raft_serverpb::{PeerState, RegionLocalState};
use protobuf::Message;
use rfengine::{RfEngine, WriteBatch};
use serde::{Deserialize, Serialize};
use tikv_util::box_err;

use crate::{
    Result,
    store::{load_engine_meta_from_wb, load_last_peer_state, rlog},
};

/// Wire format required by the DFS GC collector; older endpoints are unsafe
/// because they omit peers that have no user Shard.
pub const GC_FILE_REFERENCES_VERSION: u32 = 1;

/// Store identity and file references for diagnostics and DFS GC admission.
#[derive(Debug, Serialize, Deserialize)]
pub struct GcFileReferences {
    pub version: u32,
    pub cluster_id: u64,
    pub store_id: u64,
    pub gc_fenced: bool,
    pub files: Vec<(u64, Vec<u64>)>,
}

/// Whether this store has durably hosted a Region containing a LogOnly peer.
/// The fence deliberately outlives peer removal and in-flight recovery.
pub fn witness_dfs_gc_fenced(raft: &RfEngine) -> bool {
    if raft
        .get_state(0, rfengine::WITNESS_DFS_GC_FENCE_KEY)
        .is_some()
    {
        return true;
    }
    // Also recognize peers created by an earlier prototype without the sticky
    // marker, including tombstones that still retain metadata.
    let mut fenced = false;
    raft.iterate_all_states(true, |_, _, key, value| {
        if key.first() == Some(&rfengine::REGION_META_KEY_BYTE) && !value.is_empty() {
            let mut state = RegionLocalState::default();
            fenced |= state.merge_from_bytes(value).is_err()
                || state
                    .get_region()
                    .get_peers()
                    .iter()
                    .any(|p| p.get_is_witness());
        }
        !fenced
    });
    fenced
}

/// Collects W metadata (including parent chains) and external references from
/// all retained entries. Missing or concurrently truncated logs return an
/// error, never a partial inventory. New references can still appear after
/// collection, so this must not be used to lift the sticky GC fence.
pub fn collect_witness_file_references(
    raft: &RfEngine,
    store_id: u64,
) -> Result<Vec<(u64, Vec<u64>)>> {
    let mut result = Vec::new();
    for (region_id, peer_id) in raft.get_region_peer_map() {
        if region_id == 0 {
            continue;
        }
        let Some(local_state) = load_last_peer_state(raft, peer_id) else {
            return Err(box_err!("missing Region state for peer {}", peer_id));
        };
        if !local_state
            .get_region()
            .get_peers()
            .iter()
            .any(|peer| peer.get_id() == peer_id && peer.get_is_witness())
        {
            continue;
        }
        let states = raft.get_peer_all_states(peer_id, false);
        let mut wb = WriteBatch::new();
        for (key, value) in &states {
            wb.set_state_bytes(peer_id, region_id, 0, key.clone(), value.clone());
        }
        let Some(state) = wb.get_latest_peer_state(peer_id) else {
            return Err(box_err!("missing Region state for peer {}", peer_id));
        };
        if state.get_state() == PeerState::Tombstone
            || !state
                .get_region()
                .get_peers()
                .iter()
                .any(|p| p.get_id() == peer_id && p.get_is_witness())
        {
            continue;
        }
        let mut ids = HashSet::new();
        if let Some(meta) = load_engine_meta_from_wb(&wb, store_id, peer_id) {
            collect_change_set_files(&meta.to_change_set(), &mut ids)?;
        }
        let stats = raft.get_peer_stats(peer_id);
        let mut low = (stats.truncated_idx + 1).max(super::RAFT_INIT_LOG_INDEX + 1);
        while low <= stats.last_idx {
            let mut entries = Vec::new();
            raft.fetch_raft_entries_to(
                peer_id,
                low,
                stats.last_idx + 1,
                Some(1024 * 1024),
                &mut entries,
                None,
            )?;
            if entries.is_empty() {
                return Err(box_err!(
                    "missing retained logs for peer {} at {}",
                    peer_id,
                    low
                ));
            }
            for entry in &entries {
                if let Some(cmd) = super::get_preprocess_cmd(entry) {
                    if let Some(log) = rlog::get_custom_log(&cmd) {
                        if rlog::is_engine_meta_log(log.get_raw()) {
                            collect_change_set_files(&log.get_change_set()?, &mut ids)?;
                        } else if rlog::is_txn_file_ref(log.get_raw()) {
                            ids.extend(log.get_txn_file_ref()?.get_chunk_ids());
                        }
                    }
                }
            }
            low = entries.last().unwrap().index + 1;
        }
        // Detect metadata replacement/truncation during the two-part read.
        if states != raft.get_peer_all_states(peer_id, false) {
            return Err(box_err!(
                "peer {} changed during reference collection",
                peer_id
            ));
        }
        ids.remove(&0);
        let mut files: Vec<_> = ids.into_iter().collect();
        files.sort_unstable();
        result.push((region_id, files));
    }
    Ok(result)
}

/// Merges Full shard references and LogOnly references into a versioned,
/// identity-bound inventory. A fenced response is for inspection only.
pub fn collect_gc_file_references(
    kv: &kvengine::Engine,
    raft: &RfEngine,
) -> Result<GcFileReferences> {
    let ident = rfengine::load_store_ident(raft).ok_or_else(|| {
        crate::Error::Other(box_err!("missing StoreIdent for DFS reference collection"))
    })?;
    let mut files = Vec::new();
    for shard in kv.safe_collect_all_shards()?.into_values() {
        let mut ids = shard.get_all_files();
        ids.extend(shard.get_unapplied_pending_files());
        files.push((shard.id, ids));
    }
    files.extend(collect_witness_file_references(raft, ident.get_store_id())?);
    files.push((0, kv.get_files_in_blacklist().iter().copied().collect()));
    Ok(GcFileReferences {
        version: GC_FILE_REFERENCES_VERSION,
        cluster_id: ident.get_cluster_id(),
        store_id: ident.get_store_id(),
        gc_fenced: witness_dfs_gc_fenced(raft),
        files,
    })
}

fn collect_properties(props: &Properties, ids: &mut HashSet<u64>) -> Result<()> {
    if props.get_keys().len() != props.get_values().len() {
        return Err(box_err!("incomplete properties in DFS reference inventory"));
    }
    for (key, value) in props.get_keys().iter().zip(props.get_values()) {
        collect_property(key, value, ids)?;
    }
    Ok(())
}

fn collect_property(key: &str, value: &[u8], ids: &mut HashSet<u64>) -> Result<()> {
    if key == TXN_FILE_REF {
        let mut refs = kvenginepb::TxnFileRefs::default();
        refs.merge_from_bytes(value)?;
        for txn in refs.get_txn_file_refs() {
            ids.extend(txn.get_chunk_ids());
        }
    } else if key == ENCRYPTION_META_KEY {
        let mut meta = kvenginepb::EncryptionMeta::default();
        meta.merge_from_bytes(value)?;
        ids.insert(meta.get_current().get_file_id());
        ids.extend(meta.get_history().iter().map(|epoch| epoch.get_file_id()));
    }
    Ok(())
}

fn collect_snapshot_files(snap: &Snapshot, ids: &mut HashSet<u64>) -> Result<()> {
    ids.extend(snap.get_l0_creates().iter().map(|f| f.get_id()));
    ids.extend(snap.get_table_creates().iter().map(|f| f.get_id()));
    ids.extend(snap.get_blob_creates().iter().map(|f| f.get_id()));
    ids.extend(snap.get_columnar_creates().iter().map(|f| f.get_id()));
    ids.insert(snap.get_schema_meta().get_file_id());
    for index in snap.get_vector_indexes() {
        ids.extend(index.get_files().iter().map(|f| f.get_id()));
    }
    ids.extend(snap.get_fts_l0_files().iter().map(|f| f.get_id()));
    ids.extend(snap.get_fts_l1_files().iter().map(|f| f.get_id()));
    ids.extend(snap.get_fts_l2_files().iter().map(|f| f.get_id()));
    collect_properties(snap.get_properties(), ids)
}

fn collect_change_set_files(cs: &ChangeSet, ids: &mut HashSet<u64>) -> Result<()> {
    for snap in [
        cs.get_snapshot(),
        cs.get_snapshot_diff(),
        cs.get_initial_flush(),
        cs.get_restore_shard(),
    ] {
        collect_snapshot_files(snap, ids)?;
    }
    if cs.has_parent() {
        collect_change_set_files(cs.get_parent(), ids)?;
    }
    let flush = cs.get_flush();
    ids.insert(flush.get_l0_create().get_id());
    ids.extend(flush.get_l0_creates().iter().map(|f| f.get_id()));
    collect_properties(flush.get_properties(), ids)?;
    ids.extend(
        cs.get_compaction()
            .get_table_creates()
            .iter()
            .map(|f| f.get_id()),
    );
    ids.extend(
        cs.get_compaction()
            .get_blob_tables()
            .iter()
            .map(|f| f.get_id()),
    );
    let ingest = cs.get_ingest_files();
    ids.extend(ingest.get_l0_creates().iter().map(|f| f.get_id()));
    ids.extend(ingest.get_table_creates().iter().map(|f| f.get_id()));
    ids.extend(ingest.get_blob_creates().iter().map(|f| f.get_id()));
    collect_properties(ingest.get_properties(), ids)?;
    for change in [
        cs.get_destroy_range(),
        cs.get_truncate_ts(),
        cs.get_trim_over_bound(),
        cs.get_major_compaction().get_sstable_change(),
        cs.get_columnar_compaction().get_columnar_change(),
    ] {
        ids.extend(change.get_table_creates().iter().map(|f| f.get_id()));
        ids.extend(change.get_columnar_creates().iter().map(|f| f.get_id()));
    }
    ids.extend(
        cs.get_major_compaction()
            .get_new_blob_tables()
            .iter()
            .map(|f| f.get_id()),
    );
    ids.insert(cs.get_update_schema_meta().get_file_id());
    ids.extend(
        cs.get_update_vector_index()
            .get_added()
            .iter()
            .map(|f| f.get_id()),
    );
    let fts = cs.get_fts_update();
    ids.extend(fts.get_l0_add_files().iter().map(|f| f.get_id()));
    ids.extend(fts.get_l1_add_files().iter().map(|f| f.get_id()));
    ids.extend(fts.get_l2_add_files().iter().map(|f| f.get_id()));
    for props in cs.get_split().get_new_shards() {
        collect_properties(props, ids)?;
    }
    collect_property(cs.get_property_key(), cs.get_property_value(), ids)
}

#[cfg(test)]
mod tests {
    use kvproto::raft_cmdpb::RaftCmdRequest;
    use raft_proto::eraftpb::Entry;

    use super::*;
    use crate::store::{
        ProposalContext, initial_region, load_engine_meta, rlog::CustomBuilder,
        tests::new_test_engines, write_engine_meta, write_peer_state,
    };

    fn append_external_log(wb: &mut WriteBatch, index: u64, mut builder: CustomBuilder) {
        let mut cmd = RaftCmdRequest::default();
        cmd.set_custom_request(builder.build());
        wb.append_raft_log(
            1,
            1,
            0,
            &Entry {
                term: 6,
                index,
                context: ProposalContext::PRE_PROCESS.to_vec().into(),
                data: cmd.write_to_bytes().unwrap().into(),
                ..Default::default()
            },
        );
    }

    #[test]
    fn test_witness_references_include_metadata_parents_and_uncommitted_logs() {
        let (engines, _dir) = new_test_engines();
        let raft = &engines.raft;
        assert!(!witness_dfs_gc_fenced(raft));
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let mut wb = WriteBatch::new();
        write_peer_state(&mut wb, 1, &region, PeerState::Normal, None);
        let mut meta = load_engine_meta(raft, 1, 1).unwrap();
        let mut snap = meta.to_change_set();
        snap.mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 101,
                ..Default::default()
            });
        snap.mut_snapshot().mut_schema_meta().set_file_id(102);
        let mut parent = meta.to_change_set();
        parent
            .mut_snapshot()
            .mut_blob_creates()
            .push(kvenginepb::BlobCreate {
                id: 103,
                ..Default::default()
            });
        snap.set_parent(parent);
        meta = kvengine::ShardMeta::new(1, &snap);
        write_engine_meta(&mut wb, 1, &meta);

        let mut cs = ChangeSet::default();
        cs.mut_flush().mut_l0_create().set_id(201);
        cs.mut_ingest_files()
            .mut_blob_creates()
            .push(kvenginepb::BlobCreate {
                id: 202,
                ..Default::default()
            });
        cs.mut_update_vector_index()
            .mut_added()
            .push(kvenginepb::VectorIndexFile {
                id: 203,
                ..Default::default()
            });
        cs.mut_fts_update()
            .mut_l0_add_files()
            .push(kvenginepb::FtsPackedFileInfo {
                id: 204,
                ..Default::default()
            });
        cs.mut_fts_update()
            .mut_l2_add_files()
            .push(kvenginepb::FtsDedFileInfo {
                id: 205,
                ..Default::default()
            });
        cs.mut_columnar_compaction()
            .mut_columnar_change()
            .mut_columnar_creates()
            .push(kvenginepb::ColumnarCreate {
                id: 206,
                ..Default::default()
            });
        let mut encryption = kvenginepb::EncryptionMeta::default();
        encryption.mut_current().set_file_id(207);
        encryption.mut_history().push(kvenginepb::EncryptionEpoch {
            file_id: 208,
            ..Default::default()
        });
        cs.set_property_key(ENCRYPTION_META_KEY.to_owned());
        cs.set_property_value(encryption.write_to_bytes().unwrap());
        let mut builder = CustomBuilder::new();
        builder.set_change_set(&cs);
        append_external_log(&mut wb, 6, builder);
        let mut txn = kvenginepb::TxnFileRef::default();
        txn.set_chunk_ids(vec![301, 302]);
        let mut builder = CustomBuilder::new();
        builder.set_txn_file(&txn);
        append_external_log(&mut wb, 7, builder);
        raft.write(wb).unwrap();
        // Neither external log is committed or preprocessed into ShardMeta.
        let refs = collect_witness_file_references(raft, 1).unwrap();
        assert_eq!(
            refs,
            vec![(
                1,
                vec![
                    101, 102, 103, 201, 202, 203, 204, 205, 206, 207, 208, 301, 302
                ]
            )]
        );
        assert!(witness_dfs_gc_fenced(raft));

        // Conflicting uncommitted tails and peer removal cannot release the
        // store fence; old recovery/snapshot users may still need the files.
        let mut wb = WriteBatch::new();
        wb.append_raft_log(
            1,
            1,
            0,
            &Entry {
                term: 7,
                index: 6,
                ..Default::default()
            },
        );
        raft.write(wb).unwrap();
        let refs = collect_witness_file_references(raft, 1).unwrap();
        assert_eq!(refs, vec![(1, vec![101, 102, 103])]);
        let mut wb = WriteBatch::new();
        wb.truncate_raft_log(1, 1, 0, rfengine::TRUNCATE_ALL_INDEX);
        raft.write(wb).unwrap();
        assert!(collect_witness_file_references(raft, 1).unwrap().is_empty());
        assert!(witness_dfs_gc_fenced(raft));
    }

    #[test]
    fn test_witness_gc_fence_survives_concurrent_reference_replacement() {
        let (engines, _dir) = new_test_engines();
        let mut region = initial_region(1, 1, 1);
        region.mut_peers()[0].set_is_witness(true);
        let mut wb = WriteBatch::new();
        write_peer_state(&mut wb, 1, &region, PeerState::Normal, None);
        engines.raft.write(wb).unwrap();
        let raft = engines.raft.clone();
        let writer = std::thread::spawn(move || {
            for index in 6..106 {
                let mut wb = WriteBatch::new();
                let mut txn = kvenginepb::TxnFileRef::default();
                txn.set_chunk_ids(vec![index + 1000]);
                let mut builder = CustomBuilder::new();
                builder.set_txn_file(&txn);
                append_external_log(&mut wb, index, builder);
                raft.write(wb).unwrap();
            }
        });
        for _ in 0..100 {
            // A concurrent inventory is informational; a true fence always
            // forbids GC, including when collection races or returns an error.
            assert!(witness_dfs_gc_fenced(&engines.raft));
            let _ = collect_witness_file_references(&engines.raft, 1);
        }
        writer.join().unwrap();
        assert!(witness_dfs_gc_fenced(&engines.raft));
        let refs = collect_witness_file_references(&engines.raft, 1).unwrap();
        assert_eq!(refs[0].1, (1006..1106).collect::<Vec<_>>());
    }
}
