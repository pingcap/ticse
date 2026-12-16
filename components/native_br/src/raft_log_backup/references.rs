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

use std::collections::{HashMap, HashSet};

use futures::{Stream, TryStreamExt};
use kvengine::dfs::FileType;
use rfenginepb::{InitialSnapshot, InitialSnapshotRef, RaftLogBackupMeta, RegionMeta};

use super::{SegmentMeta, archive_read_error, source::decode_initial_snapshot};
use crate::{
    common::collect_snapshot_file_refs,
    error::{RaftLogBackupError, Result},
};

/// Collects GC references for the retained manifests. The caller supplies
/// segment metadata in any order, covering at least the oldest selected
/// snapshot segment and every later publication. Without a published snapshot,
/// returns IncompleteBackup so the caller skips GC.
pub async fn collect_backup_references(
    backups: &[RaftLogBackupMeta],
    segments: impl Stream<Item = Result<SegmentMeta>>,
) -> Result<HashSet<(FileType, u64)>> {
    let mut references = HashSet::new();
    let mut pending = HashMap::<u64, Vec<&InitialSnapshotRef>>::new();
    for region in backups.iter().flat_map(|backup| &backup.regions) {
        collect_dependencies(region, &mut references)?;
        let snapshot = region.get_state().get_initial_snapshot();
        pending
            .entry(snapshot.segment_meta_id)
            .or_default()
            .push(snapshot);
    }

    let Some(&min_id) = pending.keys().min() else {
        // The first backup may have uploaded segments before publishing its
        // manifest. An empty reference set would make them eligible for GC.
        return Err(RaftLogBackupError::IncompleteBackup(
            "skipping GC until a raft-log backup snapshot is published".to_owned(),
        )
        .into());
    };
    futures::pin_mut!(segments);
    while let Some(segment) = segments.try_next().await? {
        let id = segment.segment_meta_id;
        if id < min_id {
            continue;
        }
        // Data IDs are allocated separately. Only the owning metadata's
        // ID determines whether the publication is retained.
        references.insert((FileType::RaftLogSegmentMeta, id));
        for file in &segment.metadata.segment_refs {
            references.insert((FileType::RaftLogSegment, file.segment_id));
        }
        for snapshot in pending.remove(&id).unwrap_or_default() {
            let resolved = segment.resolve_snapshot(snapshot).map_err(|source| {
                archive_read_error(format!("snapshot {id}:{}", snapshot.ordinal), source)
            })?;
            collect_snapshot_files(resolved, &mut references)?;
        }
    }
    if !pending.is_empty() {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "missing snapshot segments: {:?}",
            pending.keys()
        ))
        .into());
    }
    Ok(references)
}

fn collect_dependencies(
    region: &RegionMeta,
    references: &mut HashSet<(FileType, u64)>,
) -> Result<()> {
    // The index records the last use. Earlier entries may still require a
    // dependency whose last use falls beyond the replay target.
    for dependency in &region.get_state().dependency_objects {
        let file_type = u8::try_from(dependency.file_type)
            .ok()
            .and_then(FileType::from_u8)
            .ok_or_else(|| {
                RaftLogBackupError::InvalidArchive(format!(
                    "region {} dependency {} has unknown file type {}",
                    region.region_id, dependency.file_id, dependency.file_type,
                ))
            })?;
        references.insert((file_type, dependency.file_id));
    }
    Ok(())
}

/// GC must protect each snapshot layout in the parent chain, even when
/// different manifests refer to the same Region and Raft index.
fn collect_snapshot_files(
    snapshot: &InitialSnapshot,
    references: &mut HashSet<(FileType, u64)>,
) -> Result<()> {
    let (_, change_set) = decode_initial_snapshot(snapshot)?;
    for cs in std::iter::successors(Some(&change_set), |cs| cs.parent.as_ref()) {
        let Some(snap) = kvenginepb::get_any_snap_from_changeset(cs) else {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "missing snapshot for shard {}",
                cs.shard_id
            ))
            .into());
        };
        if !collect_snapshot_file_refs(snap, references) {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "invalid snapshot properties for shard {}",
                cs.shard_id
            ))
            .into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ops::RangeInclusive;

    use futures::{executor::block_on, stream};
    use kvengine::{
        FileMeta, ShardMeta, ShardRange,
        dfs::FileType::{
            Blob, Columnar, FtsDedicatedFile, FtsPackedFile, RaftLogSegment, RaftLogSegmentMeta,
            Schema, Sst, TxnChunk, VectorIndex,
        },
    };
    use kvenginepb::L0Create;
    use kvproto::metapb::Region;
    use protobuf::Message;
    use rfenginepb::{
        FileDependency, RaftLogSegmentBlockRef, RaftLogSegmentBlockRefEntryType as BlockEntryType,
        RaftLogSegmentRef, RegionMeta,
    };
    use rfstore::store::{
        peer_storage::encode_snap_data, raft_log_backup::exporting::new_initial_snapshot,
    };
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::in_order([0, 1, 2, 3])]
    #[case::out_of_order([2, 0, 3, 1])]
    fn test_gc_keeps_publications_from_oldest_snapshot(#[case] order: [usize; 4]) {
        // Even a newer data ID is collectible if only old metadata names it.
        let mut segments = [
            segment(1, &[(101, 1, 11..=20)]),
            segment(2, &[(102, 99, 1..=8)]),
            segment(3, &[]),
            segment(4, &[(104, 1, 31..=40)]),
        ];
        segments[1].metadata.initial_snapshots = vec![
            initial_snapshot(2, 2, 10, &[999]),
            initial_snapshot(1, 2, 10, &[900]),
        ]
        .into();
        segments[2]
            .metadata
            .initial_snapshots
            .push(initial_snapshot(1, 2, 10, &[901]));
        let mut earlier = backup(2, 1);
        for (kind, file_id, index) in [(Blob, 500, 15), (TxnChunk, 600, 20)] {
            earlier.regions[0]
                .mut_state()
                .dependency_objects
                .push(FileDependency {
                    file_type: kind as u32,
                    file_id,
                    index,
                    ..Default::default()
                });
        }
        let backups = [backup(3, 0), earlier];
        let metadata = stream::iter(order.map(|i| Ok(segments[i].clone())));
        let references = block_on(collect_backup_references(&backups, metadata)).unwrap();
        assert_eq!(
            references,
            HashSet::from([
                (Sst, 900),
                (Sst, 901),
                (Blob, 500),
                (TxnChunk, 600),
                (RaftLogSegmentMeta, 2),
                (RaftLogSegmentMeta, 3),
                (RaftLogSegmentMeta, 4),
                (RaftLogSegment, 102),
                (RaftLogSegment, 104),
            ])
        );
    }

    #[test]
    fn test_backup_references_include_snapshot_file_types_and_parents() {
        let mut initial = initial_snapshot(1, 2, 10, &[100]);
        let (region, mut change_set) = decode_initial_snapshot(&initial).unwrap();
        let snapshot = change_set.mut_snapshot();
        snapshot.blob_creates.push(kvenginepb::BlobCreate {
            id: 101,
            ..Default::default()
        });
        snapshot.columnar_creates.push(kvenginepb::ColumnarCreate {
            id: 102,
            ..Default::default()
        });
        snapshot.mut_schema_meta().file_id = 103;
        let mut vector_index = kvenginepb::VectorIndex::default();
        vector_index.files.push(kvenginepb::VectorIndexFile {
            id: 104,
            ..Default::default()
        });
        snapshot.vector_indexes.push(vector_index);
        snapshot.fts_l0_files.push(kvenginepb::FtsPackedFileInfo {
            id: 105,
            ..Default::default()
        });
        snapshot.fts_l1_files.push(kvenginepb::FtsPackedFileInfo {
            id: 106,
            ..Default::default()
        });
        snapshot.fts_l2_files.push(kvenginepb::FtsDedFileInfo {
            id: 107,
            ..Default::default()
        });
        // Transaction references name physical chunks separately from regular files.
        let mut txn_files = kvenginepb::TxnFileRefs::default();
        txn_files.txn_file_refs.push(kvenginepb::TxnFileRef {
            chunk_ids: vec![108, 109],
            ..Default::default()
        });
        let properties = snapshot.mut_properties();
        properties.keys.push(kvengine::TXN_FILE_REF.to_owned());
        properties.values.push(txn_files.write_to_bytes().unwrap());

        // Files in the previous epoch's parent snapshot remain required.
        let (_, parent) = decode_initial_snapshot(&initial_snapshot(1, 1, 5, &[110])).unwrap();
        change_set.set_parent(parent);
        initial.set_snapshot_data(encode_snap_data(&region, &change_set));
        let mut selected = segment(5, &[]);
        selected.metadata.initial_snapshots.push(initial);
        let references = block_on(collect_backup_references(
            &[backup(5, 0)],
            stream::iter([Ok(selected)]),
        ))
        .unwrap();

        assert_eq!(
            references,
            HashSet::from([
                (RaftLogSegmentMeta, 5),
                (Sst, 100),
                (Blob, 101),
                (Columnar, 102),
                (Schema, 103),
                (VectorIndex, 104),
                (FtsPackedFile, 105),
                (FtsPackedFile, 106),
                (FtsDedicatedFile, 107),
                (TxnChunk, 108),
                (TxnChunk, 109),
                (Sst, 110),
            ])
        );
    }

    /// Builds segment metadata from (file ID, Region ID, log interval) tuples.
    fn segment(id: u64, files: &[(u64, u64, RangeInclusive<u64>)]) -> SegmentMeta {
        let mut segment = rfenginepb::RaftLogSegmentMeta::default();
        segment.cluster_id = 7;
        for (file_id, region_id, range) in files {
            segment.segment_refs.push(RaftLogSegmentRef {
                segment_id: *file_id,
                block_refs: vec![RaftLogSegmentBlockRef {
                    region_id: *region_id,
                    entry_type: BlockEntryType::Preprocess,
                    first_index: *range.start(),
                    last_index: *range.end(),
                    ..Default::default()
                }]
                .into(),
                ..Default::default()
            });
        }
        SegmentMeta::decode(id, &SegmentMeta::encode(segment).unwrap()).unwrap()
    }

    fn backup(segment_meta_id: u64, ordinal: u64) -> RaftLogBackupMeta {
        let mut region = RegionMeta::default();
        region.region_id = 1;
        let state = region.mut_state();
        state.set_initial_snapshot(InitialSnapshotRef {
            index: 10,
            segment_meta_id,
            ordinal,
            ..Default::default()
        });
        state.exported_index = 20;
        state.nop_after_index = 20;
        let mut backup = RaftLogBackupMeta::default();
        backup.regions.push(region);
        backup
    }

    /// Encodes an SST snapshot with explicit Region, epoch and log identities.
    fn initial_snapshot(
        region_id: u64,
        epoch_version: u64,
        index: u64,
        sst_ids: &[u64],
    ) -> InitialSnapshot {
        let mut region = Region::default();
        region.id = region_id;
        region.mut_region_epoch().version = epoch_version;
        region.start_key = b"a".to_vec();
        region.end_key = b"z".to_vec();

        let mut shard_meta = ShardMeta::default();
        shard_meta.id = region_id;
        shard_meta.ver = epoch_version;
        shard_meta.range = ShardRange::new(b"a", b"z");
        shard_meta.data_sequence = index;
        for id in sst_ids {
            let mut l0 = L0Create::new();
            l0.id = *id;
            shard_meta.add_file(*id, FileMeta::from_l0_table(&l0));
        }

        new_initial_snapshot(&region, &shard_meta)
    }
}
