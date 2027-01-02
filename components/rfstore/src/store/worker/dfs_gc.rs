// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::TryFrom,
};

use kvengine::{ShardMeta, dfs::FileType, util::TxnFileRefPropertyHelper};
use kvproto::raft_cmdpb::RaftCmdRequest;
use protobuf::Message;
use raft_proto::eraftpb::EntryType;
use rfenginepb::{InitialSnapshot, InitialSnapshotRef, RaftLogBackupRegionState};
use serde::{Deserialize, Serialize};
use tikv_util::box_err;

use crate::{
    Result,
    store::{
        RaftState, RaftTruncatedState, needs_preprocess,
        peer_storage::{decode_snap_data, load_engine_meta_from_wb, load_last_raft_state_from_wb},
        rlog,
    },
};

/// Store roots for DFS GC. The worker resolves segment-backed snapshots once
/// across replicas, outside the Store scan's time budget.
#[derive(Debug, Serialize, Deserialize)]
pub struct DfsGcRoots {
    pub files: Vec<(u64, Vec<u64>)>,
    pub snapshots: Vec<DfsGcSnapshot>,
}

/// An initial snapshot in an immutable Raft-log segment metadata object.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct DfsGcSnapshot {
    pub region_id: u64,
    pub segment_meta_id: u64,
    pub ordinal: u64,
    pub index: u64,
}

impl DfsGcSnapshot {
    /// Captures the snapshot identity and its position for deferred resolution.
    fn new(region_id: u64, snapshot: &InitialSnapshotRef) -> Result<Self> {
        if region_id == 0
            || snapshot.index == 0
            || snapshot.segment_meta_id == 0
            || snapshot.get_unknown_fields().iter().next().is_some()
        {
            return Err(box_err!(
                "invalid DFS GC snapshot reference for region {}",
                region_id
            ));
        }
        Ok(Self {
            region_id,
            segment_meta_id: snapshot.segment_meta_id,
            ordinal: snapshot.ordinal,
            index: snapshot.index,
        })
    }
}

/// Collects row SSTs from a resolved initial snapshot. Validate
/// identity before trusting the layout, including the persisted parent chain.
pub fn dfs_gc_snapshot_sst_ids(region_id: u64, snapshot: &InitialSnapshot) -> Result<Vec<u64>> {
    let (region, cs) = decode_snap_data(snapshot.get_snapshot_data())?;
    if region_id == 0
        || region.id != region_id
        || cs.shard_id != region_id
        || region.get_region_epoch().version != cs.shard_ver
        || snapshot.index == 0
        || cs.get_snapshot().data_sequence != snapshot.index
        || snapshot.get_unknown_fields().iter().next().is_some()
    {
        return Err(box_err!(
            "mismatched DFS GC snapshot for region {}",
            region_id
        ));
    }
    dfs_gc_change_set_sst_ids(&cs)
}

/// A retained backup must provide a full layout. Unknown fields could carry
/// additional SST references that this GC version cannot recognize.
pub fn dfs_gc_change_set_sst_ids(change_set: &kvenginepb::ChangeSet) -> Result<Vec<u64>> {
    if !change_set.has_snapshot() {
        return Err(box_err!(
            "missing full DFS GC snapshot for shard {}",
            change_set.shard_id
        ));
    }
    let mut ids = Vec::new();
    for cs in std::iter::successors(Some(change_set), |cs| cs.parent.as_ref()) {
        let Some(snap) = kvenginepb::get_any_snap_from_changeset(cs) else {
            return Err(box_err!(
                "missing DFS GC snapshot for shard {}",
                cs.shard_id
            ));
        };
        if cs.get_unknown_fields().iter().next().is_some()
            || snap.get_unknown_fields().iter().next().is_some()
        {
            return Err(box_err!(
                "unsupported DFS GC snapshot fields for shard {}",
                cs.shard_id
            ));
        }
        ids.extend(snap.get_l0_creates().iter().map(|file| file.id));
        ids.extend(snap.get_table_creates().iter().map(|file| file.id));
    }
    if ids.contains(&0) {
        return Err(box_err!("zero SST file ID in DFS GC snapshot"));
    }
    Ok(ids)
}

/// Collects durable DFS roots for the existing Store file-list endpoint.
///
/// Current applied files and pending apply files protect the online engine.
/// Persisted metadata also covers prepare work that has not started. A peer
/// whose metadata cannot be read fails the request; the caller must not use
/// partial roots for deletion.
///
/// The scan is not atomic: a peer created while it runs may be missing from
/// this response. A peer destroyed before its metadata is read is skipped.
/// The caller tolerates both because a file reported by any later round
/// loses its unreferenced history.
///
/// Active exports retain their initial snapshots and incremental dependencies.
/// Recovery and export can each need files from the committed log suffix even
/// after compaction has removed those files from the current shard.
pub fn collect_dfs_gc_file_ids(
    raft: &rfengine::RfEngine,
    kv: &kvengine::Engine,
) -> Result<DfsGcRoots> {
    let mut snapshots = Vec::new();
    let mut roots = BTreeMap::<u64, BTreeSet<u64>>::new();
    let peers = raft.get_region_peer_map();
    for (&region_id, &peer_id) in &peers {
        if region_id == 0 {
            continue;
        }
        if let Some(mut files) = collect_peer_meta_files(raft, region_id, peer_id, &mut snapshots)?
        {
            roots.entry(region_id).or_default().append(&mut files);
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
    roots
        .entry(0)
        .or_default()
        .extend(kv.get_files_in_blacklist().iter().copied());
    Ok(DfsGcRoots {
        snapshots,
        files: roots
            .into_iter()
            .map(|(id, files)| (id, files.into_iter().collect()))
            .collect(),
    })
}

/// Returns the files in one peer's persisted metadata, or `None` when the peer
/// was destroyed after the caller listed it. Destroying a peer clears its
/// states, so only a peer that is still alive must have readable metadata.
fn collect_peer_meta_files(
    raft: &rfengine::RfEngine,
    region_id: u64,
    peer_id: u64,
    snapshots: &mut Vec<DfsGcSnapshot>,
) -> Result<Option<BTreeSet<u64>>> {
    let mut wb = rfengine::WriteBatch::new();
    for (key, value) in raft.get_peer_all_states(peer_id, false) {
        wb.set_state(peer_id, region_id, 0, &key, &value);
    }
    let Some(meta) = load_engine_meta_from_wb(&wb, raft.get_engine_id(), peer_id) else {
        if raft.get_region_peer_map().get(&region_id) != Some(&peer_id) {
            return Ok(None);
        }
        return Err(box_err!("missing DFS GC metadata for peer {}", peer_id));
    };
    if meta.id != region_id {
        return Err(box_err!("mismatched DFS GC metadata for peer {}", peer_id));
    }
    let mut files = BTreeSet::new();
    collect_meta_files(&meta, &mut files)?;

    // Use the same peer read view for the metadata, commit and truncation
    // boundaries. A concurrent log GC after this point fails the scan.
    let Some(state) = load_last_raft_state_from_wb(&wb, peer_id) else {
        return Err(box_err!("missing DFS GC Raft state for peer {}", peer_id));
    };
    // Before initial flush a same-Region parent may still need earlier logs.
    let mut after = meta.data_persisted_log_index();
    if let Some(export) = meta
        .raft_log_backup_region_state
        .as_deref()
        .filter(|export| export.epoch_version == meta.ver)
    {
        collect_dfs_gc_export_files(region_id, export, &mut files, snapshots)?;
        let mut truncated = RaftTruncatedState::default();
        if let Some(bytes) = wb.get_state(peer_id, rfengine::RAFT_TRUNCATED_STATE_KEY) {
            truncated.unmarshal(bytes);
        }
        // Log GC may have overtaken an inactive export. In that case the
        // exporter must start from a fresh snapshot, just like recovery.
        if export.replay_index() >= truncated.get_index() {
            after = after.min(export.replay_index());
        }
    }
    collect_tail_files(
        raft, peer_id, region_id, after, state, &mut files, snapshots,
    )?;
    Ok(Some(files))
}

/// Adds SSTs and deferred snapshot locations from one published Region.
/// Store scans and retained manifests must interpret dependencies identically.
pub fn collect_dfs_gc_export_files(
    region_id: u64,
    export: &RaftLogBackupRegionState,
    files: &mut BTreeSet<u64>,
    snapshots: &mut Vec<DfsGcSnapshot>,
) -> Result<()> {
    let snapshot = export.get_initial_snapshot();
    // A snapshot beyond the replay target covers the restore without a tail.
    if snapshot.index > export.exported_index || export.replay_index() > export.exported_index {
        return Err(box_err!("invalid DFS GC export for region {}", region_id));
    }
    // Newer writers include estimated_size (uint64 field 6). It carries no
    // references. Reject all other unknown fields and unexpected wire types.
    for (number, values) in export.get_unknown_fields() {
        if number != 6 || values.varint.len() != 1 || values.iter().count() != 1 {
            return Err(box_err!("unsupported DFS GC export field {}", number));
        }
    }
    snapshots.push(DfsGcSnapshot::new(region_id, snapshot)?);
    for dep in &export.dependency_objects {
        if dep.file_id == 0 || dep.get_unknown_fields().iter().next().is_some() {
            return Err(box_err!(
                "invalid DFS GC dependency for region {}",
                region_id
            ));
        }
        let Some(file_type) = u8::try_from(dep.file_type).ok().and_then(FileType::from_u8) else {
            return Err(box_err!(
                "unsupported DFS GC dependency type {}",
                dep.file_type
            ));
        };
        if file_type == FileType::Sst {
            files.insert(dep.file_id);
        }
    }
    Ok(())
}

fn collect_tail_files(
    raft: &rfengine::RfEngine,
    peer_id: u64,
    region_id: u64,
    after: u64,
    state: RaftState,
    files: &mut BTreeSet<u64>,
    snapshots: &mut Vec<DfsGcSnapshot>,
) -> Result<()> {
    let commit = state.get_commit();
    if after >= commit {
        return Ok(());
    }
    let Some(high) = commit.checked_add(1) else {
        return Err(box_err!("invalid DFS GC commit for peer {}", peer_id));
    };
    let mut next = after + 1;
    let mut entries = Vec::new();
    while next < high {
        raft.fetch_raft_entries_to(
            peer_id,
            next,
            high,
            Some(8 * 1024 * 1024),
            &mut entries,
            None,
        )?;
        if entries.is_empty() {
            return Err(box_err!(
                "missing DFS GC log at {} for peer {}",
                next,
                peer_id
            ));
        }
        for entry in entries.drain(..) {
            if entry.index != next || entry.index >= high {
                return Err(box_err!(
                    "incomplete DFS GC log at {} for peer {}",
                    next,
                    peer_id
                ));
            }
            next += 1;
            // Only plaintext preprocessing commands can introduce file
            // references. Do not decode ordinary encrypted writes.
            if entry.context.len() > 1 && entry.entry_type == EntryType::EntryNormal {
                return Err(box_err!("invalid DFS GC log context for peer {}", peer_id));
            }
            if entry.entry_type != EntryType::EntryNormal || !needs_preprocess(&entry) {
                continue;
            }
            let request: RaftCmdRequest = protobuf::parse_from_bytes(&entry.data)?;
            let Some(log) = rlog::get_custom_log(&request) else {
                continue;
            };
            files.extend(log.referenced_files()?.map(|(_, id)| id));
            // A committed publication can still be waiting to install its
            // snapshot and dependencies into persisted metadata.
            if entry.index > state.get_last_preprocessed_index()
                && rlog::is_raft_log_backup_region_state(log.get_raw())
            {
                let update = log.get_raft_log_backup_state_update()?;
                if !update.has_state() || update.get_unknown_fields().iter().next().is_some() {
                    return Err(box_err!("invalid DFS GC publication for peer {}", peer_id));
                }
                // A preceding split or restore can reset the revision. Protect
                // all pending publications until preprocessing resolves the CAS.
                collect_dfs_gc_export_files(region_id, update.get_state(), files, snapshots)?;
            }
        }
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use kvengine::{FileMeta, PendingFileType};

    use super::*;
    use crate::store::{
        RAFT_INIT_LOG_INDEX, RAFT_INIT_LOG_TERM,
        peer_storage::{
            encode_snap_data, load_engine_meta, load_last_peer_state, write_engine_meta,
            write_raft_state,
        },
        raft_log_backup::{exporting::new_initial_snapshot, testing::history::History},
        tests::new_test_engines,
    };

    #[test]
    fn test_collect_protects_persisted_meta_and_unapplied_files() {
        let (engines, _dir) = new_test_engines();
        // A file recorded only in persisted metadata is still a root.
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let mut file = kvenginepb::L0Create::default();
        file.id = 41;
        meta.add_file(41, FileMeta::from_l0_table(&file));
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 1, &meta);
        engines.raft.write(wb).unwrap();
        engines.kv.track_unapplied_pending_files_txn_file(
            1,
            RAFT_INIT_LOG_INDEX + 1,
            PendingFileType::TxnFile,
            vec![44],
        );

        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();

        let files = &roots.files.iter().find(|(id, _)| *id == 1).unwrap().1;
        for file in [41, 44] {
            assert!(files.contains(&file), "missing protected file {}", file);
        }
    }

    #[test]
    fn test_collect_retains_export_snapshot_parent_and_dependencies() {
        let (engines, _dir) = new_test_engines();
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let mut cs = meta.to_change_set();
        cs.mut_snapshot()
            .mut_l0_creates()
            .push(kvenginepb::L0Create {
                id: 51,
                ..Default::default()
            });
        cs.mut_parent()
            .mut_initial_flush()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 52,
                ..Default::default()
            });
        let mut export = RaftLogBackupRegionState {
            epoch_version: meta.ver,
            exported_index: meta.data_sequence,
            nop_after_index: meta.data_sequence,
            ..Default::default()
        };
        let snapshot = InitialSnapshot {
            index: meta.data_sequence,
            snapshot_data: encode_snap_data(&region, &cs),
            ..Default::default()
        };
        let reference = export.mut_initial_snapshot();
        reference.index = snapshot.index;
        reference.segment_meta_id = 17;
        export.dependency_objects.push(rfenginepb::FileDependency {
            file_id: 53,
            file_type: FileType::Sst as u32,
            ..Default::default()
        });
        export.dependency_objects.push(rfenginepb::FileDependency {
            file_id: 54,
            file_type: FileType::Blob as u32,
            ..Default::default()
        });
        meta.set_raft_log_backup_region_state(meta.seq, export);
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 1, &meta);
        engines.raft.write(wb).unwrap();

        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        let files = &roots.files.iter().find(|(id, _)| *id == 1).unwrap().1;
        assert_eq!(files, &[53]);
        // The Store returns the location. The worker resolves the snapshot
        // and extracts both the Region's layout and the initial-flush parent.
        assert_eq!(
            roots.snapshots,
            [DfsGcSnapshot {
                region_id: 1,
                segment_meta_id: 17,
                ordinal: 0,
                index: snapshot.index,
            }]
        );
        assert_eq!(dfs_gc_snapshot_sst_ids(1, &snapshot).unwrap(), [51, 52]);
    }

    #[test]
    fn test_collect_export_bounds_snapshot_and_replay_independently() {
        let mut export = RaftLogBackupRegionState {
            exported_index: 10,
            nop_after_index: 8,
            ..Default::default()
        };
        export.mut_initial_snapshot().index = 10;
        export.mut_initial_snapshot().segment_meta_id = 17;
        let mut snapshots = Vec::new();
        collect_dfs_gc_export_files(1, &export, &mut BTreeSet::new(), &mut snapshots).unwrap();
        assert_eq!(snapshots[0].index, 10);

        export.nop_after_index = 11;
        collect_dfs_gc_export_files(1, &export, &mut BTreeSet::new(), &mut snapshots).unwrap_err();
        export.nop_after_index = 8;
        export.mut_initial_snapshot().index = 11;
        collect_dfs_gc_export_files(1, &export, &mut BTreeSet::new(), &mut snapshots).unwrap_err();
    }

    #[test]
    fn test_collect_export_allows_only_estimated_size_as_an_extra_field() {
        let mut export = RaftLogBackupRegionState {
            exported_index: 10,
            nop_after_index: 9,
            ..Default::default()
        };
        export.mut_initial_snapshot().index = 5;
        export.mut_initial_snapshot().segment_meta_id = 17;
        let collect = |export: &RaftLogBackupRegionState| {
            collect_dfs_gc_export_files(1, export, &mut BTreeSet::new(), &mut Vec::new())
        };
        export.mut_unknown_fields().add_varint(6, 1234);
        collect(&export).unwrap();

        let mut unexpected = export.clone();
        unexpected.mut_unknown_fields().add_varint(7, 1);
        collect(&unexpected).unwrap_err();
        let mut duplicate = export.clone();
        duplicate.mut_unknown_fields().add_varint(6, 1234);
        collect(&duplicate).unwrap_err();
        export.mut_unknown_fields().add_fixed64(6, 1234);
        collect(&export).unwrap_err();
    }

    #[test]
    fn test_collect_scans_from_export_through_commit_then_handles_log_gc() {
        let (engines, _dir) = new_test_engines();
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let base = meta.data_sequence;
        let mut export = RaftLogBackupRegionState {
            epoch_version: meta.ver,
            exported_index: base,
            nop_after_index: base,
            ..Default::default()
        };
        let snapshot = export.mut_initial_snapshot();
        snapshot.index = base;
        snapshot.segment_meta_id = 17;
        snapshot.ordinal = 3;
        meta.set_raft_log_backup_region_state(base, export);

        // Export still needs the flush even after local recovery moved past it.
        let mut flush = kvengine::new_change_set(meta.id, meta.ver);
        flush.mut_flush().mut_l0_create().id = 61;
        let mut ingest = kvengine::new_change_set(meta.id, meta.ver);
        ingest
            .mut_ingest_files()
            .mut_table_creates()
            .push(kvenginepb::TableCreate {
                id: 62,
                ..Default::default()
            });
        let history = History::new(engines.kv.get_dfs(), &region, base + 1, RAFT_INIT_LOG_TERM)
            .change_set(&flush)
            .change_set(&ingest);
        flush.mut_flush().mut_l0_create().id = 63;
        let (_, entries) = history.change_set(&flush).into_entries();
        let mut wb = rfengine::WriteBatch::new();
        for entry in entries {
            wb.append_raft_log(1, 1, 0, &entry);
        }
        meta.data_sequence = base + 1;
        meta.seq = base + 1;
        write_engine_meta(&mut wb, 1, &meta);
        write_raft_state(
            &mut wb,
            1,
            &meta,
            &RaftState {
                commit: base + 2,
                last_index: base + 3,
                last_preprocessed_index: base + 1,
                ..Default::default()
            },
        );
        engines.raft.write(wb).unwrap();

        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        assert_eq!(
            roots.snapshots,
            [DfsGcSnapshot {
                region_id: 1,
                segment_meta_id: 17,
                ordinal: 3,
                index: base
            }]
        );
        let files = &roots.files.iter().find(|(id, _)| *id == 1).unwrap().1;
        assert_eq!(files, &[61, 62]);

        // Disabling exports lets Raft GC advance. A new initial snapshot
        // replaces the lost prefix, but the committed ingest remains live.
        let mut wb = rfengine::WriteBatch::new();
        let truncated = RaftTruncatedState {
            truncated_index: base + 1,
            truncated_index_term: RAFT_INIT_LOG_TERM,
        };
        wb.truncate_raft_log(1, 1, 0, base + 1);
        wb.set_state(
            1,
            1,
            0,
            rfengine::RAFT_TRUNCATED_STATE_KEY,
            &truncated.marshal(),
        );
        engines.raft.write(wb).unwrap();
        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        let files = &roots.files.iter().find(|(id, _)| *id == 1).unwrap().1;
        assert_eq!(files, &[62]);
    }

    #[test]
    fn test_collect_guards_only_pending_publications() {
        let (engines, _dir) = new_test_engines();
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let base = meta.data_sequence;
        // A later epoch can publish from revision zero even if this peer
        // has not yet preprocessed the revision reset.
        meta.raft_log_backup_revision = base;
        let mut update = rfenginepb::RaftLogBackupStateUpdate::default();
        let export = update.mut_state();
        export.epoch_version = meta.ver + 1;
        export.exported_index = base;
        export.nop_after_index = base;
        let snapshot = export.mut_initial_snapshot();
        snapshot.index = base;
        snapshot.segment_meta_id = 17;
        let reference = DfsGcSnapshot::new(1, snapshot).unwrap();

        let mut builder = rlog::CustomBuilder::new();
        builder.set_raft_log_backup_state_update(&update);
        let mut request = RaftCmdRequest::default();
        request.set_custom_request(builder.build());
        let entry = raft_proto::eraftpb::Entry {
            index: base + 1,
            term: RAFT_INIT_LOG_TERM,
            context: crate::store::ProposalContext::PRE_PROCESS.to_vec().into(),
            data: request.write_to_bytes().unwrap().into(),
            ..Default::default()
        };
        let mut state = RaftState {
            commit: entry.index,
            last_index: entry.index,
            last_preprocessed_index: base,
            ..Default::default()
        };
        let mut wb = rfengine::WriteBatch::new();
        wb.append_raft_log(1, 1, 0, &entry);
        write_engine_meta(&mut wb, 1, &meta);
        write_raft_state(&mut wb, 1, &meta, &state);
        engines.raft.write(wb).unwrap();
        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        assert_eq!(roots.snapshots, [reference]);

        // After preprocessing, the persisted metadata is authoritative even
        // if the publication was ignored and the command is still in the log.
        state.last_preprocessed_index = entry.index;
        let mut wb = rfengine::WriteBatch::new();
        write_raft_state(&mut wb, 1, &meta, &state);
        engines.raft.write(wb).unwrap();
        let roots = collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap();
        assert!(roots.snapshots.is_empty());
    }

    #[test]
    fn test_collect_rejects_missing_parent_recovery_tail_without_export() {
        let (engines, _dir) = new_test_engines();
        let mut meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let commit = meta.data_sequence + 2;
        meta.prepare_merge(commit);
        let mut wb = rfengine::WriteBatch::new();
        write_engine_meta(&mut wb, 1, &meta);
        write_raft_state(
            &mut wb,
            1,
            &meta,
            &RaftState {
                commit,
                last_index: commit,
                last_preprocessed_index: commit,
                ..Default::default()
            },
        );
        engines.raft.write(wb).unwrap();
        collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap_err();
    }

    #[test]
    fn test_gc_snapshot_rejects_mismatched_identity_and_truncated_frames() {
        let (engines, _dir) = new_test_engines();
        let region = load_last_peer_state(&engines.raft, 1)
            .unwrap()
            .take_region();
        let meta = load_engine_meta(&engines.raft, 1, 1).unwrap();
        let mut snapshot = new_initial_snapshot(&region, &meta);
        dfs_gc_snapshot_sst_ids(2, &snapshot).unwrap_err();
        snapshot.index += 1;
        dfs_gc_snapshot_sst_ids(1, &snapshot).unwrap_err();
        snapshot.index -= 1;
        let bytes = snapshot.take_snapshot_data();
        for len in 0..bytes.len() {
            snapshot.set_snapshot_data(bytes.slice(..len));
            dfs_gc_snapshot_sst_ids(1, &snapshot).unwrap_err();
        }
        let mut trailing = bytes.to_vec();
        trailing.push(0);
        snapshot.set_snapshot_data(trailing.into());
        dfs_gc_snapshot_sst_ids(1, &snapshot).unwrap_err();
    }

    #[test]
    fn test_collect_fails_on_peer_without_persisted_meta() {
        let (engines, _dir) = new_test_engines();
        let mut wb = rfengine::WriteBatch::new();
        wb.set_state(1, 1, 0, rfengine::KV_ENGINE_META_KEY, &[]);
        engines.raft.write(wb).unwrap();
        assert!(load_engine_meta(&engines.raft, 1, 1).is_none());

        collect_dfs_gc_file_ids(&engines.raft, &engines.kv).unwrap_err();
    }

    #[test]
    fn test_collect_skips_peer_destroyed_after_it_was_listed() {
        let (engines, _dir) = new_test_engines();
        assert!(
            collect_peer_meta_files(&engines.raft, 1, 1, &mut Vec::new())
                .unwrap()
                .is_some()
        );

        // Destroying a peer clears its states and truncates all of its logs.
        let mut wb = rfengine::WriteBatch::new();
        for (key, _) in engines.raft.get_peer_all_states(1, false) {
            wb.set_state(1, 1, 0, &key, &[]);
        }
        wb.truncate_raft_log(1, 1, 0, rfengine::TRUNCATE_ALL_INDEX);
        engines.raft.write(wb).unwrap();

        // The caller listed the peer before it was destroyed.
        assert!(
            collect_peer_meta_files(&engines.raft, 1, 1, &mut Vec::new())
                .unwrap()
                .is_none()
        );
    }
}
