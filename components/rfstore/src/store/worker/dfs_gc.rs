// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::TryInto,
};

use kvengine::{ShardMeta, encryption_state_from_shard_properties, util::TxnFileRefPropertyHelper};
use protobuf::Message;
use tikv_util::box_err;

use super::raft_log_export::{entry_export_metadata, export_state_is_valid};
use crate::{
    Result,
    store::{
        PeerTag, RegionIdVer,
        peer_storage::{
            RAFT_LOG_EXPORT_STATE_KEY, decode_snap_data, load_engine_meta_from_wb,
            load_last_raft_state_from_wb,
        },
    },
};

/// Collects durable DFS roots for the existing Store file-list endpoint.
///
/// Current applied files and pending apply files protect the online engine.
/// Persisted metadata also covers prepare work that has not started. Active
/// committed-log baselines and their dependencies protect PITR. Committed
/// suffixes needed by either local recovery or export protect external files
/// while those consumers lag. Any incomplete scan fails the request; the caller
/// must not use partial roots for deletion.
pub fn collect_dfs_gc_file_ids(
    raft: &rfengine::RfEngine,
    kv: &kvengine::Engine,
) -> Result<Vec<(u64, Vec<u64>)>> {
    let mut roots = BTreeMap::<u64, BTreeSet<u64>>::new();
    let peers = raft.get_region_peer_map();
    for (&region_id, &peer_id) in &peers {
        if region_id == 0 {
            continue;
        }
        // Clone each peer's metadata under its existing read lock so baseline,
        // commit index, and metadata diffs describe one observed peer state.
        let mut wb = rfengine::WriteBatch::new();
        for (key, value) in raft.get_peer_all_states(peer_id, false) {
            wb.set_state(peer_id, region_id, 0, &key, &value);
        }
        let meta = load_engine_meta_from_wb(&wb, raft.get_engine_id(), peer_id).ok_or_else(
            || -> crate::Error { box_err!("missing DFS GC metadata for peer {}", peer_id) },
        )?;
        if meta.id != region_id {
            return Err(box_err!("mismatched DFS GC metadata for peer {}", peer_id));
        }
        let files = roots.entry(region_id).or_default();
        collect_meta_files(&meta, files)?;

        // Before a merged shard's initial flush, recovery still needs the
        // same-shard parent's persisted boundary.
        let mut recovery_index = meta.data_persisted_log_index();
        if let Some(data) = wb
            .get_state(peer_id, RAFT_LOG_EXPORT_STATE_KEY)
            .filter(|data| !data.is_empty())
        {
            let mut state = rfenginepb::RegionExportState::new();
            state.merge_from_bytes(data)?;
            if !export_state_is_valid(&state) {
                return Err(box_err!("invalid DFS GC export state for peer {}", peer_id));
            }
            files.extend(state.dependency_objects.iter().map(|file| file.file_id));
            if let Some(baseline) = state.baseline.as_ref() {
                let (region, change_set) = decode_gc_baseline(&baseline.snapshot_data)?;
                if !change_set.has_snapshot()
                    || change_set.shard_id != region_id
                    || region.id != region_id
                    || change_set.get_snapshot().data_sequence != baseline.index
                {
                    return Err(box_err!("invalid DFS GC baseline for peer {}", peer_id));
                }
                collect_meta_files(&ShardMeta::new(raft.get_engine_id(), &change_set), files)?;
                recovery_index = recovery_index.min(state.exported_index);
            }
        }

        let raft_state =
            load_last_raft_state_from_wb(&wb, peer_id).ok_or_else(|| -> crate::Error {
                box_err!("missing DFS GC Raft state for peer {}", peer_id)
            })?;
        let commit_index = raft_state.get_commit();
        if commit_index > recovery_index {
            let low = recovery_index + 1;
            let high = commit_index.checked_add(1).ok_or_else(|| -> crate::Error {
                box_err!("invalid DFS GC commit index for peer {}", peer_id)
            })?;
            let tag = PeerTag::new(raft.get_engine_id(), RegionIdVer::new(region_id, meta.ver));
            let mut encryption_state = encryption_state_from_shard_properties(
                &meta.get_properties_pb(),
                kv.get_encryption_key_manager(),
                &kv.get_master_key(),
                Some(meta.range.keyspace_id),
            );
            let mut decryption_buf = Vec::new();
            let mut expected_index = low;
            while expected_index < high {
                let mut entries = Vec::new();
                raft.fetch_raft_entries_to(
                    peer_id,
                    expected_index,
                    high,
                    Some(8 * 1024 * 1024),
                    &mut entries,
                    None,
                )?;
                if entries.is_empty() {
                    return Err(box_err!(
                        "incomplete DFS GC log suffix for peer {}",
                        peer_id
                    ));
                }
                for entry in entries {
                    if entry.index != expected_index || entry.index >= high {
                        return Err(box_err!(
                            "incomplete DFS GC log suffix for peer {}",
                            peer_id
                        ));
                    }
                    expected_index += 1;
                    let metadata = entry_export_metadata(
                        tag,
                        &entry,
                        &mut encryption_state,
                        &mut decryption_buf,
                    )?;
                    files.extend(metadata.dependencies.into_iter().map(|file| file.file_id));
                }
            }
        }
    }
    // Pending files must be read before applied files: apply installs the new
    // data before removing its pending record, so this order cannot miss that
    // handoff. The safe shard walk also retains split parents during collection.
    for (id, shard) in kv.safe_collect_all_shards()? {
        let files = roots.entry(id).or_default();
        files.extend(shard.get_unapplied_pending_files());
        files.extend(shard.get_all_files());
    }
    if peers != raft.get_region_peer_map() {
        return Err(box_err!("peer set changed while collecting DFS GC roots"));
    }
    roots
        .entry(0)
        .or_default()
        .extend(kv.get_files_in_blacklist().iter().copied());
    Ok(roots
        .into_iter()
        .map(|(id, files)| (id, files.into_iter().collect()))
        .collect())
}

fn collect_meta_files(meta: &ShardMeta, files: &mut BTreeSet<u64>) -> Result<()> {
    files.extend(meta.all_files().keys().copied());
    if meta.schema.is_valid() {
        files.insert(meta.schema.file_id());
    }
    let refs = TxnFileRefPropertyHelper::from_property(meta.get_property(kvengine::TXN_FILE_REF))?;
    files.extend(refs.get_all_chunk_ids());
    if let Some(parent) = &meta.parent {
        collect_meta_files(parent, files)?;
    }
    Ok(())
}

// decode_snap_data assumes an internally generated length-prefixed payload.
// Validate its framing here so corrupt export state fails this GC scan.
fn decode_gc_baseline(data: &[u8]) -> Result<(kvproto::metapb::Region, kvenginepb::ChangeSet)> {
    let size = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap()) as usize;
    if data.len() < 8 {
        return Err(box_err!("truncated DFS GC baseline"));
    }
    let region_len = size(&data[..4]);
    let meta_offset = 4usize
        .checked_add(region_len)
        .filter(|offset| *offset <= data.len() - 4)
        .ok_or_else(|| -> crate::Error { box_err!("truncated DFS GC baseline region") })?;
    let meta_len = size(&data[meta_offset..meta_offset + 4]);
    if meta_len != data.len() - meta_offset - 4 {
        return Err(box_err!("truncated DFS GC baseline metadata"));
    }
    decode_snap_data(data)
}

#[cfg(test)]
mod tests {
    use kvengine::{PendingFileType, dfs::FileType};
    use kvproto::raft_cmdpb::RaftCmdRequest;
    use raft_proto::eraftpb::Entry;

    use super::*;
    use crate::store::{
        CustomBuilder, Engines, ProposalContext, RAFT_INIT_LOG_INDEX,
        peer_storage::{
            encode_snap_data, load_engine_meta, load_last_peer_state, load_peer_raft_state,
            write_engine_meta,
        },
        tests::new_test_engines,
        worker::apply_export_state,
    };

    fn install_export(engines: &Engines) -> kvproto::metapb::Region {
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        let mut cs = load_engine_meta(&engines.raft, 1, 1)
            .unwrap()
            .to_change_set();
        let mut file = kvenginepb::L0Create::default();
        file.id = 41;
        cs.mut_snapshot().mut_l0_creates().push(file);
        let mut baseline = rfenginepb::RaftLogBaseline::default();
        baseline.index = RAFT_INIT_LOG_INDEX;
        baseline.snapshot_data = encode_snap_data(&region, &cs).to_vec();
        let mut state = rfenginepb::RegionExportState::default();
        state.exported_index = RAFT_INIT_LOG_INDEX;
        state.set_baseline(baseline);
        let mut dependency = rfenginepb::FileDependency::default();
        dependency.file_type = FileType::Blob as u32;
        dependency.file_id = 42;
        state.mut_dependency_objects().push(dependency);
        apply_export_state(&engines.raft, 1, &region, &state).unwrap();
        region
    }

    fn advance_commit(engines: &Engines, region: &kvproto::metapb::Region, append: bool) {
        let index = RAFT_INIT_LOG_INDEX + 1;
        let mut raft_state =
            load_peer_raft_state(&engines.raft, 1, region.get_region_epoch().version).unwrap();
        let mut hard_state = raft_state.get_hard_state();
        hard_state.set_commit(index);
        raft_state.set_hard_state(&hard_state);
        raft_state.set_last_index(index);
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(
            1,
            region.id,
            0,
            &rfengine::raft_state_key(region.get_region_epoch().version),
            &raft_state.marshal(),
        );
        if append {
            let mut cs = kvenginepb::ChangeSet::default();
            cs.shard_id = region.id;
            cs.shard_ver = region.get_region_epoch().version;
            let mut file = kvenginepb::L0Create::default();
            file.id = 43;
            cs.mut_ingest_files().mut_l0_creates().push(file);
            let mut builder = CustomBuilder::new();
            builder.set_change_set(&cs);
            let mut request = RaftCmdRequest::default();
            request.set_custom_request(builder.build());
            let mut entry = Entry::default();
            entry.index = index;
            entry.term = 1;
            entry.context = ProposalContext::PRE_PROCESS.to_vec().into();
            entry.data = request.write_to_bytes().unwrap().into();
            wb.append_raft_log(1, region.id, 0, &entry);
        }
        engines.raft.write(wb).unwrap();
    }

    #[test]
    fn test_collect_protects_export_and_unapplied_files() {
        let (engines, _dir) = new_test_engines();
        let region = install_export(&engines);
        advance_commit(&engines, &region, true);
        engines.kv.track_unapplied_pending_files_txn_file(
            region.id,
            RAFT_INIT_LOG_INDEX + 2,
            PendingFileType::TxnFile,
            vec![44],
        );
        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        let files = &roots.iter().find(|(id, _)| *id == region.id).unwrap().1;
        for file in [41, 42, 43, 44] {
            assert!(files.contains(&file), "missing protected file {}", file);
        }
    }

    #[test]
    fn test_collect_protects_recovery_tail_without_export_state() {
        let (engines, _dir) = new_test_engines();
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        advance_commit(&engines, &region, true);
        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        assert!(
            roots
                .iter()
                .find(|(id, _)| *id == region.id)
                .unwrap()
                .1
                .contains(&43)
        );
    }

    #[test]
    fn test_collect_preserves_parent_recovery_tail_before_initial_flush() {
        let (engines, _dir) = new_test_engines();
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        advance_commit(&engines, &region, true);

        // Prepare-merge advances the child metadata index without flushing
        // the preceding ingest. Recovery must still retain that ingest file.
        let merge_index = RAFT_INIT_LOG_INDEX + 2;
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        meta.prepare_merge(merge_index);
        assert_eq!(meta.data_sequence, merge_index);
        assert_eq!(meta.data_persisted_log_index(), RAFT_INIT_LOG_INDEX);
        let mut raft_state =
            load_peer_raft_state(&engines.raft, 1, region.get_region_epoch().version).unwrap();
        let mut hard_state = raft_state.get_hard_state();
        hard_state.set_commit(merge_index);
        raft_state.set_hard_state(&hard_state);
        raft_state.set_last_index(merge_index);
        let mut entry = Entry::default();
        entry.index = merge_index;
        entry.term = 1;
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 1, &meta);
        wb.set_state(
            1,
            region.id,
            0,
            &rfengine::raft_state_key(meta.ver),
            &raft_state.marshal(),
        );
        wb.append_raft_log(1, region.id, 0, &entry);
        engines.raft.write(wb).unwrap();

        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        assert!(
            roots
                .iter()
                .find(|(id, _)| *id == region.id)
                .unwrap()
                .1
                .contains(&43)
        );
    }

    #[test]
    fn test_collect_rejects_missing_committed_tail() {
        let (engines, _dir) = new_test_engines();
        let region = install_export(&engines);
        advance_commit(&engines, &region, false);
        collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap_err();
    }

    #[test]
    fn test_collect_rejects_corrupt_export_state() {
        let (engines, _dir) = new_test_engines();
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(1, 1, 0, RAFT_LOG_EXPORT_STATE_KEY, b"invalid export state");
        engines.raft.write(wb).unwrap();
        collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap_err();
        decode_gc_baseline(&[0xff; 8]).unwrap_err();
    }
}
