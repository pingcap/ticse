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
    collections::{BTreeMap, HashSet},
    num::NonZeroUsize,
};

use engine_traits::GetObjectOptions;
use futures::{Stream, StreamExt, TryStreamExt, future, stream};
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, Options},
};
use rfenginepb::{InitialSnapshot, RaftLogBackupMeta};
use rfstore::store::{peer_storage::decode_snap_data, raft_log_backup::format::SegmentMeta};

use super::{
    BACKUP_DIR, SHARD_META_ENGINE_ID, decode_error_source,
    manifest::decode_backup_meta,
    source::{BackupStorageExt, ReplayRanges, replay_interval},
};
use crate::error::{RaftLogBackupError, Result};

/// Storage inventory derived from raft-log backup manifests and export
/// segments.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct StorageStats {
    /// Number of immutable export segment objects currently present.
    pub generated_segment_meta_count: u64,
    /// Number of raft-log backup manifest objects currently present.
    pub backup_manifest_count: u64,
    /// Number of distinct initial_snapshots selected by all manifests.
    pub referenced_initial_snapshot_count: u64,
    /// Physical bytes of distinct SST objects selected initial_snapshots refer
    /// to.
    pub referenced_initial_snapshot_sst_bytes: u64,
    /// Number of distinct `(Region ID, epoch version)` pairs in all manifests.
    pub distinct_region_epoch_count: u64,
    /// Physical bytes of distinct export segment and segment-data objects
    /// retained by the manifests' per-Region replay envelopes.
    pub referenced_segment_bytes: u64,
}

#[derive(Eq, Hash, PartialEq)]
struct InitialSnapshotIdentity {
    region_id: u64,
    epoch_version: u64,
    index: u64,
}

/// Selected segment entries still needed to enumerate snapshot file references.
#[derive(Default)]
struct SnapshotReferences(BTreeMap<u64, Vec<InitialSnapshot>>);

impl SnapshotReferences {
    fn insert(&mut self, snapshot: &InitialSnapshot) -> Result<Option<ShardMeta>> {
        if snapshot.has_in_segment() {
            self.0
                .entry(snapshot.get_in_segment().segment_meta_id)
                .or_default()
                .push(snapshot.clone());
            return Ok(None);
        }
        decode_initial_snapshot(snapshot).map(Some)
    }

    fn resolve(&mut self, segment: &SegmentMeta) -> Result<Vec<ShardMeta>> {
        self.0
            .remove(&segment.segment_meta_id)
            .unwrap_or_default()
            .into_iter()
            .map(|snapshot| {
                let inline = segment.resolve_snapshot(&snapshot).map_err(|source| {
                    RaftLogBackupError::Decode {
                        context: format!(
                            "snapshot {}:{}",
                            segment.segment_meta_id,
                            snapshot.get_in_segment().index
                        ),
                        source,
                    }
                })?;
                decode_initial_snapshot(inline)
            })
            .collect()
    }

    fn finish(self) -> Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        Err(RaftLogBackupError::InvalidArchive(
            "selected initial snapshot segments are missing".to_owned(),
        )
        .into())
    }
}

/// Collects raft-log backup storage statistics with paginated listing and
/// bounded concurrent object reads.
pub async fn collect_storage_stats(
    dfs: &dyn Dfs,
    concurrency: NonZeroUsize,
) -> Result<StorageStats> {
    let manifest_prefix = format!("{BACKUP_DIR}/");
    let manifests = dfs
        .stream_objects(&manifest_prefix)
        .try_filter(|object| future::ready(object.key.ends_with(".meta")))
        .map_ok(|object| async move {
            let data = dfs
                .get_object(object.key.clone(), object.key, GetObjectOptions::default())
                .await?;
            decode_backup_meta(&data)
        })
        .try_buffer_unordered(concurrency.get());
    futures::pin_mut!(manifests);
    let mut stats = StorageStats::default();
    let mut region_epochs = HashSet::new();
    let mut initial_snapshots = HashSet::new();
    let mut sst_ids = HashSet::new();
    let mut intervals = Vec::new();
    let mut snapshots = SnapshotReferences::default();
    while let Some(backup) = manifests.try_next().await? {
        stats.backup_manifest_count += 1;
        for region in &backup.regions {
            region_epochs.insert((region.region_id, region.epoch_version));
            initial_snapshots.insert(InitialSnapshotIdentity {
                region_id: region.region_id,
                epoch_version: region.epoch_version,
                index: region.get_state().get_initial_snapshot().index,
            });
            if let Some(meta) = snapshots.insert(region.get_state().get_initial_snapshot())? {
                sst_ids.extend(
                    snapshot_files(&meta)
                        .filter_map(|(kind, id)| (kind == FileType::Sst).then_some(id)),
                );
            }
            intervals.extend(replay_interval(region));
        }
    }
    stats.distinct_region_epoch_count = region_epochs.len() as u64;
    stats.referenced_initial_snapshot_count = initial_snapshots.len() as u64;
    let ranges = ReplayRanges::new(intervals);
    let mut segment_ids = HashSet::new();
    if ranges.is_empty() {
        stats.generated_segment_meta_count = dfs
            .enumerate(FileType::RaftLogSegmentMeta, Default::default())
            .try_fold(0, |total, _| future::ok(total + 1))
            .await?;
        // Complete backups need only their explicitly selected snapshot segments.
        let ids = snapshots.0.keys().copied().collect::<Vec<_>>();
        for id in ids {
            let segment = SegmentMeta::read(dfs, id)
                .await
                .map_err(|source| super::archive_read_error(format!("segment {id}"), source))?;
            stats.referenced_segment_bytes = stats
                .referenced_segment_bytes
                .saturating_add(segment.size as u64);
            for meta in snapshots.resolve(&segment)? {
                sst_ids.extend(
                    snapshot_files(&meta)
                        .filter_map(|(kind, id)| (kind == FileType::Sst).then_some(id)),
                );
            }
        }
    } else {
        let segments = dfs.read_segment_metadata(concurrency);
        futures::pin_mut!(segments);
        while let Some(segment) = segments.try_next().await? {
            stats.generated_segment_meta_count += 1;
            let selected_snapshot = snapshots.0.contains_key(&segment.segment_meta_id);
            for meta in snapshots.resolve(&segment)? {
                sst_ids.extend(
                    snapshot_files(&meta)
                        .filter_map(|(kind, id)| (kind == FileType::Sst).then_some(id)),
                );
            }
            let mut files = ranges.files(&segment).peekable();
            if selected_snapshot || files.peek().is_some() {
                stats.referenced_segment_bytes = stats
                    .referenced_segment_bytes
                    .saturating_add(segment.size as u64);
                segment_ids.extend(files);
            }
        }
    }
    snapshots.finish()?;
    stats.referenced_initial_snapshot_sst_bytes = stream::iter(sst_ids)
        .map(|id| dfs.size(id, Options::default().with_type(FileType::Sst)))
        .buffer_unordered(concurrency.get())
        .try_fold(0_u64, |total, size| future::ok(total.saturating_add(size)))
        .await?;
    stats.referenced_segment_bytes = stream::iter(segment_ids)
        .map(|id| dfs.size(id, Options::default().with_type(FileType::RaftLogSegment)))
        .buffer_unordered(concurrency.get())
        .try_fold(stats.referenced_segment_bytes, |total, size| {
            future::ok(total.saturating_add(size))
        })
        .await?;
    Ok(stats)
}

/// Computes conservative object references for decoded backups and segment
/// metadata. Returns typed file IDs addressable with `Dfs::file_key`.
/// The top-level API owns cluster identity validation. The caller owns metadata
/// I/O and concurrency; `BackupStorageExt::read_segment_metadata` is the DFS
/// adapter. Empty backup sets and complete inline snapshots leave the segment
/// stream unpolled. Per-Region replay envelopes retain redundant exports
/// and gaps between requested intervals. Replay continuity and object existence
/// belong to restore.
pub async fn collect_backup_references(
    backups: &[RaftLogBackupMeta],
    segments: impl Stream<Item = Result<SegmentMeta>>,
) -> Result<HashSet<(FileType, u64)>> {
    let mut references = HashSet::new();
    let mut snapshots = SnapshotReferences::default();
    for backup in backups {
        for region in &backup.regions {
            let snapshot = region.get_state().get_initial_snapshot();
            if let Some(meta) = snapshots.insert(snapshot)? {
                references.extend(snapshot_files(&meta));
            } else {
                references.insert((
                    FileType::RaftLogSegmentMeta,
                    snapshot.get_in_segment().segment_meta_id,
                ));
            }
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
                // The index is the highest use, so earlier replay entries may
                // also need a dependency whose index exceeds the target.
                references.insert((file_type, dependency.file_id));
            }
        }
    }
    let ranges = ReplayRanges::new(
        backups
            .iter()
            .flat_map(|backup| backup.regions.iter().filter_map(replay_interval)),
    );
    if ranges.is_empty() && snapshots.0.is_empty() {
        return Ok(references);
    }
    futures::pin_mut!(segments);
    while let Some(segment) = segments.try_next().await? {
        for meta in snapshots.resolve(&segment)? {
            references.extend(snapshot_files(&meta));
        }
        let mut files = ranges.files(&segment).peekable();
        if files.peek().is_some() {
            references.insert((FileType::RaftLogSegmentMeta, segment.segment_meta_id));
            references.extend(files.map(|id| (FileType::RaftLogSegment, id)));
        }
        if ranges.is_empty() && snapshots.0.is_empty() {
            return Ok(references);
        }
    }
    snapshots.finish()?;
    Ok(references)
}

fn decode_initial_snapshot(snapshot: &InitialSnapshot) -> Result<ShardMeta> {
    if !snapshot.has_snapshot_data() {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "snapshot {} has no inline data",
            snapshot.index,
        ))
        .into());
    }
    let (_, change_set) = decode_snap_data(snapshot.get_snapshot_data()).map_err(|source| {
        RaftLogBackupError::Decode {
            context: format!("initial snapshot at index {}", snapshot.index),
            source: decode_error_source(source),
        }
    })?;
    Ok(ShardMeta::new(SHARD_META_ENGINE_ID, &change_set))
}

/// Enumerates each physical snapshot layout, including its parent chain.
/// Snapshot identity is insufficient to deduplicate physical file layouts.
fn snapshot_files(meta: &ShardMeta) -> impl Iterator<Item = (FileType, u64)> + '_ {
    std::iter::successors(Some(meta), |meta| meta.parent.as_deref()).flat_map(|meta| {
        meta.all_files()
            .iter()
            .map(|(&id, file)| (file.file_type, id))
            .chain(
                meta.all_txn_chunk_ids()
                    .into_iter()
                    .map(|id| (FileType::TxnChunk, id)),
            )
            .chain(
                meta.schema
                    .is_valid()
                    .then(|| (FileType::Schema, meta.schema.file_id())),
            )
            .chain(
                meta.fts_l0_files
                    .iter()
                    .chain(&meta.fts_l1_files)
                    .map(|file| (FileType::FtsPackedFile, file.id)),
            )
            .chain(
                meta.fts_l2_files
                    .iter()
                    .map(|file| (FileType::FtsDedicatedFile, file.id)),
            )
    })
}

#[cfg(test)]
pub(super) mod tests {
    use std::{
        ops::{Deref, DerefMut, RangeInclusive},
        path::PathBuf,
    };

    use futures::executor::block_on;
    use kvengine::{
        FileMeta, ShardMeta, ShardRange,
        dfs::{
            FileType,
            FileType::{
                Blob, Columnar, FtsDedicatedFile, FtsPackedFile, RaftLogSegment,
                RaftLogSegmentMeta, Schema, Sst, TxnChunk, VectorIndex,
            },
            new_dfs_from_config,
        },
    };
    use kvenginepb::L0Create;
    use kvproto::metapb::Region;
    use protobuf::Message;
    use rfenginepb::{
        InitialSnapshot, RaftLogBackupMeta, RaftLogSegmentBlockRef,
        RaftLogSegmentBlockRefEntryType as BlockEntryType, RaftLogSegmentRef, RegionMeta,
    };
    use rfstore::store::{
        peer_storage::encode_snap_data, raft_log_backup::exporting::new_initial_snapshot,
    };
    use rstest::rstest;
    use tempfile::TempDir;
    use test_cloud_server::oss::{ObjectStorageService, prepare_dfs};

    use super::*;
    use crate::raft_log_backup::testing::archive::Archive as Publications;

    #[rstest]
    #[case::in_order([0, 1, 2, 3])]
    #[case::out_of_order([2, 0, 3, 1])]
    fn test_backup_references_union_files_across_backups(#[case] order: [usize; 4]) {
        let mut archive = Archive::new();
        // Backups need 11..=20 and 31..=40; conservative GC also retains the gap.
        let segments = [
            segment(
                1,
                &[(101, 1, 5..=11), (102, 99, 11..=20), (103, 1, 21..=30)],
            ),
            segment(2, &[(101, 1, 20..=20), (104, 1, 40..=50)]),
            segment(3, &[(105, 1, 21..=30), (106, 2, 1..=8)]),
            segment(4, &[(107, 1, 31..=35)]),
        ];
        for index in order {
            archive.segment(segments[index].clone());
        }
        archive.backup([region_backup(1, 10, &[900])
            .replay_to(20)
            .dependencies(&[(Blob, 500, 15), (TxnChunk, 600, 20)])]);
        // Equal snapshot identities can refer to different physical files.
        archive.backup([region_backup(1, 10, &[901]).replay_to(20)]);
        archive.backup([
            region_backup(1, 30, &[900]).replay_to(40),
            region_backup(2, 8, &[902]),
        ]);

        assert_eq!(
            archive.references(),
            HashSet::from([
                (Sst, 900),
                (Sst, 901),
                (Sst, 902),
                (Blob, 500),
                (TxnChunk, 600),
                (RaftLogSegmentMeta, 1),
                (RaftLogSegmentMeta, 2),
                (RaftLogSegmentMeta, 3),
                (RaftLogSegmentMeta, 4),
                (RaftLogSegment, 101),
                (RaftLogSegment, 103),
                (RaftLogSegment, 104),
                (RaftLogSegment, 105),
                (RaftLogSegment, 107),
            ])
        );
    }

    #[rstest]
    #[case::first_snapshot(0, 901)]
    #[case::second_snapshot(1, 902)]
    fn test_snapshot_only_backup_selects_references_and_bytes_by_ordinal(
        #[case] ordinal: u64,
        #[case] sst_id: u64,
    ) {
        let mut archive = Archive::new();
        let mut snapshots = segment(77, &[]);
        snapshots.metadata.initial_snapshots = vec![
            initial_snapshot(1, 2, 10, &[901]),
            initial_snapshot(2, 2, 10, &[902]),
        ]
        .into();
        let bytes = archive.segment(snapshots);
        archive.segment(segment(88, &[]));
        archive.backup([region_backup(ordinal + 1, 10, &[sst_id]).in_segment(77, ordinal)]);
        archive.file(Sst, sst_id, &b"sst"[..]);

        assert_eq!(
            archive.references(),
            HashSet::from([(RaftLogSegmentMeta, 77), (Sst, sst_id)])
        );
        assert_eq!(
            archive.stats(1),
            StorageStats {
                generated_segment_meta_count: 2,
                backup_manifest_count: 1,
                distinct_region_epoch_count: 1,
                referenced_initial_snapshot_count: 1,
                referenced_initial_snapshot_sst_bytes: 3,
                referenced_segment_bytes: bytes,
            }
        );
        assert_eq!(archive.read_bytes(RaftLogSegmentMeta, 88), 0);
    }

    #[test]
    fn test_storage_stats_count_identities_and_deduplicate_physical_bytes() {
        let mut archive = Archive::new();
        // Two overlapping exports share one data file; the third is unused.
        let metadata_bytes = archive.segment(segment(1, &[(101, 1, 11..=20)]))
            + archive.segment(segment(2, &[(101, 1, 15..=25)]));
        archive.segment(segment(3, &[(102, 1, 21..=30)]));
        archive.file(RaftLogSegment, 101, &b"data"[..]);
        // One snapshot identity names different SSTs in the two manifests.
        for sst_id in [900, 901] {
            archive.backup([region_backup(1, 10, &[sst_id]).replay_to(20)]);
            archive.file(Sst, sst_id, &b"sst"[..]);
        }
        assert_eq!(
            archive.stats(2),
            StorageStats {
                generated_segment_meta_count: 3,
                backup_manifest_count: 2,
                distinct_region_epoch_count: 1,
                referenced_initial_snapshot_count: 1,
                referenced_initial_snapshot_sst_bytes: 6,
                referenced_segment_bytes: metadata_bytes + 4,
            }
        );
    }

    #[test]
    fn test_backup_references_include_snapshot_file_types_and_parents() {
        let mut region_meta: rfenginepb::RegionMeta = region_backup(1, 10, &[100]).into();
        let (region, mut change_set) = decode_snap_data(
            region_meta
                .get_state()
                .get_initial_snapshot()
                .get_snapshot_data(),
        )
        .unwrap();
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
        let (_, parent) =
            decode_snap_data(initial_snapshot(1, 1, 5, &[110]).get_snapshot_data()).unwrap();
        change_set.set_parent(parent);
        region_meta
            .mut_state()
            .mut_initial_snapshot()
            .set_snapshot_data(encode_snap_data(&region, &change_set));

        let backup = backup(vec![region_meta]);
        let references = block_on(collect_backup_references(&[backup], stream::empty())).unwrap();

        assert_eq!(
            references,
            HashSet::from([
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
    pub fn segment(id: u64, files: &[(u64, u64, RangeInclusive<u64>)]) -> SegmentMeta {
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

    /// Wraps Region exports in a manifest for the fixture cluster.
    pub fn backup(regions: impl IntoIterator<Item = impl Into<RegionMeta>>) -> RaftLogBackupMeta {
        RaftLogBackupMeta {
            cluster_id: 7,
            regions: regions.into_iter().map(Into::into).collect(),
            ..Default::default()
        }
    }

    /// Encodes an SST snapshot with explicit Region, epoch and log identities.
    pub fn initial_snapshot(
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

    /// The initial snapshot used by reference and discovery scenarios.
    pub fn region_backup(
        region_id: u64,
        index: u64,
        ssts: &[u64],
    ) -> crate::raft_log_backup::testing::metadata::RegionBackup {
        let region = Region {
            id: region_id,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            region_epoch: Some(kvproto::metapb::RegionEpoch {
                version: 2,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        crate::raft_log_backup::testing::metadata::RegionBackup::new(
            &region,
            initial_snapshot(region_id, 2, index, ssts),
        )
    }

    pub struct Archive {
        publications: Publications,
        pub object_root: PathBuf,
        oss: ObjectStorageService,
        _path: TempDir,
    }

    impl Archive {
        pub fn new() -> Self {
            let (path, oss, config) = prepare_dfs("raft-group-archive");
            let object_root = path.path().join("oss").join(&config.s3_bucket);
            Self {
                publications: Publications::new(new_dfs_from_config(config)),
                object_root,
                oss,
                _path: path,
            }
        }
        pub fn backup(&mut self, regions: impl IntoIterator<Item = impl Into<RegionMeta>>) {
            self.publications.backup(backup(regions));
        }
        pub fn read_bytes(&self, kind: FileType, id: u64) -> u64 {
            self.oss
                .read_bytes_stats_for_path(&self.dfs.file_key(id, kind)) as u64
        }
    }
    impl Deref for Archive {
        type Target = Publications;
        fn deref(&self) -> &Publications {
            &self.publications
        }
    }
    impl DerefMut for Archive {
        fn deref_mut(&mut self) -> &mut Publications {
            &mut self.publications
        }
    }
}
