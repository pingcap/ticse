// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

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
use rfenginepb::{InitialSnapshot, RaftEntrySegment, RaftGroupBackupMeta};
use rfstore::store::{
    peer_storage::decode_snap_data, raft_group_backup::format::snapshot_from_segment,
};

use super::{
    BACKUP_DIR, SHARD_META_ENGINE_ID, decode_error_source,
    manifest::decode_backup_meta,
    source::{BackupStorage, ReplayRanges, replay_interval},
};
use crate::error::{RaftGroupBackupError, Result};

/// Storage inventory derived from raft-group backup manifests and export
/// segments.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct StorageStats {
    /// Number of immutable export segment objects currently present.
    pub generated_segment_count: u64,
    /// Number of raft-group backup manifest objects currently present.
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
                .entry(snapshot.get_in_segment().id)
                .or_default()
                .push(snapshot.clone());
            return Ok(None);
        }
        decode_initial_snapshot(snapshot).map(Some)
    }

    fn resolve(&mut self, segment: &RaftEntrySegment) -> Result<Vec<ShardMeta>> {
        self.0
            .remove(&segment.segment_id)
            .unwrap_or_default()
            .into_iter()
            .map(|snapshot| {
                let inline = snapshot_from_segment(segment, &snapshot).map_err(|source| {
                    RaftGroupBackupError::Decode {
                        context: format!(
                            "snapshot {}:{}",
                            segment.segment_id,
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
        Err(RaftGroupBackupError::InvalidArchive(
            "selected initial snapshot segments are missing".to_owned(),
        )
        .into())
    }
}

/// Collects raft-group backup storage statistics with paginated listing and
/// bounded concurrent object reads.
pub async fn collect_storage_stats(
    dfs: &dyn Dfs,
    concurrency: NonZeroUsize,
) -> Result<StorageStats> {
    let storage = BackupStorage::new(dfs);
    let manifest_prefix = format!("{BACKUP_DIR}/");
    let manifests = storage
        .list_objects(&manifest_prefix)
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
    let mut data_file_ids = HashSet::new();
    if ranges.is_empty() {
        stats.generated_segment_count = dfs
            .enumerate(FileType::RaftLogSegment)
            .try_fold(0, |total, _| future::ok(total + 1))
            .await?;
        // Complete backups need only their explicitly selected snapshot segments.
        let ids = snapshots.0.keys().copied().collect::<Vec<_>>();
        for id in ids {
            let (segment, size) = rfstore::store::raft_group_backup::format::read_segment(dfs, id)
                .await
                .map_err(|source| super::archive_read_error(format!("segment {id}"), source))?;
            stats.referenced_segment_bytes =
                stats.referenced_segment_bytes.saturating_add(size as u64);
            for meta in snapshots.resolve(&segment)? {
                sst_ids.extend(
                    snapshot_files(&meta)
                        .filter_map(|(kind, id)| (kind == FileType::Sst).then_some(id)),
                );
            }
        }
    } else {
        let segments = storage.read_segment_metadata_with_size(concurrency);
        futures::pin_mut!(segments);
        while let Some((segment, size)) = segments.try_next().await? {
            stats.generated_segment_count += 1;
            let selected_snapshot = snapshots.0.contains_key(&segment.segment_id);
            for meta in snapshots.resolve(&segment)? {
                sst_ids.extend(
                    snapshot_files(&meta)
                        .filter_map(|(kind, id)| (kind == FileType::Sst).then_some(id)),
                );
            }
            let mut files = ranges.files(&segment).peekable();
            if selected_snapshot || files.peek().is_some() {
                stats.referenced_segment_bytes =
                    stats.referenced_segment_bytes.saturating_add(size);
                data_file_ids.extend(files);
            }
        }
    }
    snapshots.finish()?;
    stats.referenced_initial_snapshot_sst_bytes = stream::iter(sst_ids)
        .map(|id| dfs.size(id, Options::default().with_type(FileType::Sst)))
        .buffer_unordered(concurrency.get())
        .try_fold(0_u64, |total, size| future::ok(total.saturating_add(size)))
        .await?;
    stats.referenced_segment_bytes = stream::iter(data_file_ids)
        .map(|id| {
            dfs.size(
                id,
                Options::default().with_type(FileType::RaftLogSegmentData),
            )
        })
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
/// I/O and concurrency; `BackupStorage::read_segment_metadata` is the DFS
/// adapter. Empty backup sets and complete inline snapshots leave the segment
/// stream unpolled. Per-Region replay envelopes retain redundant exports and
/// gaps between requested intervals. Replay continuity and object existence
/// belong to restore.
pub async fn collect_backup_references(
    backups: &[RaftGroupBackupMeta],
    segments: impl Stream<Item = Result<RaftEntrySegment>>,
) -> Result<HashSet<(FileType, u64)>> {
    let mut references = HashSet::new();
    let mut snapshots = SnapshotReferences::default();
    for backup in backups {
        for region in &backup.regions {
            let snapshot = region.get_state().get_initial_snapshot();
            if let Some(meta) = snapshots.insert(snapshot)? {
                references.extend(snapshot_files(&meta));
            } else {
                references.insert((FileType::RaftLogSegment, snapshot.get_in_segment().id));
            }
            for dependency in &region.get_state().dependency_objects {
                let file_type = u8::try_from(dependency.file_type)
                    .ok()
                    .and_then(FileType::from_u8)
                    .ok_or_else(|| {
                        RaftGroupBackupError::InvalidArchive(format!(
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
            references.insert((FileType::RaftLogSegment, segment.segment_id));
            references.extend(files.map(|id| (FileType::RaftLogSegmentData, id)));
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
        return Err(RaftGroupBackupError::InvalidArchive(format!(
            "snapshot {} has no inline data",
            snapshot.index,
        ))
        .into());
    }
    let (_, change_set) = decode_snap_data(snapshot.get_snapshot_data()).map_err(|source| {
        RaftGroupBackupError::Decode {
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
mod tests {
    use std::cell::RefCell;

    use bytes::Bytes;
    use futures::{FutureExt, channel::oneshot, executor::block_on};
    use kvengine::{
        FileMeta, ShardRange,
        dfs::{
            FileType::{
                Blob, Columnar, FtsDedicatedFile, FtsPackedFile, RaftLogSegment,
                RaftLogSegmentData, Schema, Sst, TxnChunk, VectorIndex,
            },
            Options, new_dfs_from_config,
        },
    };
    use kvenginepb::L0Create;
    use kvproto::metapb::Region;
    use protobuf::Message;
    use rfenginepb::{FileDependency, RegionExport};
    use rfstore::store::peer_storage::encode_snap_data;
    use test_cloud_server::oss::prepare_dfs;

    use super::{
        super::source::test_util::{put_object, put_segment, segment},
        *,
    };

    fn export(region_id: u64, index: u64, target: u64, sst_ids: &[u64]) -> RegionExport {
        let mut export = RegionExport::new();
        export.region_id = region_id;
        export.epoch_version = 2;
        export.start_key = b"a".to_vec();
        export.end_key = b"z".to_vec();
        let state = export.mut_state();
        state.exported_index = target;
        state.set_initial_snapshot(initial_snapshot(region_id, 2, index, sst_ids));
        export
    }

    fn backup(regions: Vec<RegionExport>) -> RaftGroupBackupMeta {
        RaftGroupBackupMeta {
            cluster_id: 7,
            regions: regions.into(),
            ..Default::default()
        }
    }

    fn dependency(file_type: FileType, file_id: u64, index: u64) -> FileDependency {
        FileDependency {
            file_type: file_type as u32,
            file_id,
            index,
            ..Default::default()
        }
    }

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

        let mut initial_snapshot = InitialSnapshot::new();
        initial_snapshot.index = index;
        initial_snapshot
            .set_snapshot_data(encode_snap_data(&region, &shard_meta.to_change_set()).to_vec());
        initial_snapshot
    }

    #[test]
    fn test_backup_references_union_files_across_backups() {
        // Region 1 needs 11..=20 and 31..=40; the rare gap retains 21..=30 too.
        let segments = [
            segment(
                1,
                &[(101, 1, 5..=11), (102, 99, 11..=20), (103, 1, 21..=30)],
            ),
            segment(2, &[(101, 1, 20..=20), (104, 1, 40..=50)]),
            segment(3, &[(105, 1, 21..=30), (106, 2, 1..=8)]),
            segment(4, &[(107, 1, 31..=35)]),
        ];
        let mut first = export(1, 10, 20, &[900]);
        first.mut_state().dependency_objects =
            vec![dependency(Blob, 500, 15), dependency(TxnChunk, 600, 20)].into();
        let backups = [
            backup(vec![first]),
            // Equal snapshot identities can refer to different physical files.
            backup(vec![export(1, 10, 20, &[901])]),
            backup(vec![export(1, 30, 40, &[900]), export(2, 8, 8, &[902])]),
        ];
        let segments = stream::iter(segments.into_iter().map(Ok));

        let references = block_on(collect_backup_references(&backups, segments)).unwrap();

        assert_eq!(
            references,
            HashSet::from([
                (Sst, 900),
                (Sst, 901),
                (Sst, 902),
                (Blob, 500),
                (TxnChunk, 600),
                (RaftLogSegment, 1),
                (RaftLogSegment, 2),
                (RaftLogSegment, 3),
                (RaftLogSegment, 4),
                (RaftLogSegmentData, 101),
                (RaftLogSegmentData, 103),
                (RaftLogSegmentData, 104),
                (RaftLogSegmentData, 105),
                (RaftLogSegmentData, 107),
            ])
        );
    }

    #[test]
    fn test_backup_references_accept_concurrent_out_of_order_segments() {
        let (release, wait) = oneshot::channel();
        let completed = RefCell::new(Vec::new());
        let slow = async {
            wait.await.unwrap();
            Ok(segment(1, &[(101, 1, 11..=15)]))
        };
        let fast = async {
            release.send(()).unwrap();
            Ok(segment(2, &[(102, 1, 16..=20)]))
        };
        let segments = stream::iter([slow.boxed_local(), fast.boxed_local()])
            .buffer_unordered(2)
            .inspect_ok(|segment| completed.borrow_mut().push(segment.segment_id));
        let backups = [backup(vec![export(1, 10, 20, &[])])];

        let references = block_on(collect_backup_references(&backups, segments)).unwrap();

        assert_eq!(*completed.borrow(), vec![2, 1]);
        assert_eq!(
            references,
            HashSet::from([
                (RaftLogSegment, 1),
                (RaftLogSegment, 2),
                (RaftLogSegmentData, 101),
                (RaftLogSegmentData, 102),
            ])
        );
    }

    #[test]
    fn test_empty_and_complete_backups_leave_segment_stream_unpolled() {
        for (backups, expected) in [
            (vec![], HashSet::new()),
            (
                vec![backup(vec![export(1, u64::MAX, u64::MAX, &[900])])],
                HashSet::from([(Sst, 900)]),
            ),
        ] {
            let segments = stream::poll_fn(|_| panic!("segment stream must stay unpolled"));
            let references = block_on(collect_backup_references(&backups, segments)).unwrap();
            assert_eq!(references, expected);
        }
    }

    #[test]
    fn test_snapshot_only_references_select_entries_by_ordinal() {
        let mut selected = export(2, 10, 10, &[902]);
        let mut archived = segment(77, &[]);
        archived.initial_snapshots = vec![
            initial_snapshot(1, 2, 10, &[901]),
            selected.get_state().get_initial_snapshot().clone(),
        ]
        .into();
        selected
            .mut_state()
            .mut_initial_snapshot()
            .set_in_segment(rfenginepb::SegmentPosition {
                id: 77,
                index: 1,
                ..Default::default()
            });
        let backups = [backup(vec![selected])];
        let references = block_on(collect_backup_references(
            &backups,
            stream::iter([Ok(archived.clone())]),
        ))
        .unwrap();
        assert_eq!(
            references,
            HashSet::from([(RaftLogSegment, 77), (Sst, 902)])
        );
        block_on(collect_backup_references(&backups, stream::empty())).unwrap_err();
        archived.initial_snapshots.truncate(1);
        block_on(collect_backup_references(
            &backups,
            stream::iter([Ok(archived)]),
        ))
        .unwrap_err();
    }

    #[test]
    fn test_snapshot_only_storage_stats_include_selected_segment() {
        let (_path, _oss, config) = prepare_dfs("snapshot-segment-stats");
        let dfs = new_dfs_from_config(config);
        dfs.get_runtime().block_on(async {
            let dfs = dfs.as_ref();
            let mut selected = export(2, 10, 10, &[902]);
            let mut archived = segment(77, &[]);
            archived.initial_snapshots = vec![
                initial_snapshot(1, 2, 10, &[901]),
                selected.get_state().get_initial_snapshot().clone(),
            ]
            .into();
            let bytes = put_segment(dfs, archived).await;
            selected.mut_state().mut_initial_snapshot().set_in_segment(
                rfenginepb::SegmentPosition {
                    id: 77,
                    index: 1,
                    ..Default::default()
                },
            );
            let key = format!("{}/{BACKUP_DIR}/selected.meta", dfs.get_prefix());
            put_object(
                dfs,
                key,
                backup(vec![selected]).write_to_bytes().unwrap().into(),
            )
            .await;
            dfs.create(902, Bytes::from_static(b"sst"), Options::default())
                .await
                .unwrap();
            // An unselected segment contributes to inventory without requiring a metadata
            // read.
            dfs.create(
                88,
                Bytes::from_static(b"unselected"),
                Options::default().with_type(RaftLogSegment),
            )
            .await
            .unwrap();
            let stats = collect_storage_stats(dfs, NonZeroUsize::MIN).await.unwrap();
            assert_eq!(stats.generated_segment_count, 2);
            assert_eq!(stats.referenced_initial_snapshot_count, 1);
            assert_eq!(stats.referenced_initial_snapshot_sst_bytes, 3);
            assert_eq!(stats.referenced_segment_bytes, bytes);
        });
    }

    #[test]
    fn test_backup_references_reject_unknown_dependency_type() {
        let mut region = export(1, 10, 20, &[]);
        region.mut_state().dependency_objects.push(FileDependency {
            file_type: 256,
            file_id: 100,
            ..Default::default()
        });

        let error = block_on(collect_backup_references(
            &[backup(vec![region])],
            stream::empty(),
        ))
        .unwrap_err();

        assert!(error.to_string().contains("unknown file type 256"));
    }

    #[test]
    fn test_backup_references_propagate_stream_errors() {
        let backups = [backup(vec![export(1, 10, 20, &[])])];
        let failure = RaftGroupBackupError::InvalidArchive("metadata source failed".to_owned());
        let segments = stream::iter([Err(failure.into())]);

        let error = block_on(collect_backup_references(&backups, segments)).unwrap_err();

        assert!(error.to_string().contains("metadata source failed"));
    }

    #[test]
    fn test_storage_stats_count_identities_and_deduplicate_physical_bytes() {
        let (_path, _oss, config) = prepare_dfs("reference-storage-stats");
        let dfs = new_dfs_from_config(config);
        dfs.get_runtime().block_on(async {
            let dfs = dfs.as_ref();
            // Two overlapping exports share one data file; the third is unused.
            let metadata_bytes = put_segment(dfs, segment(1, &[(101, 1, 11..=20)])).await
                + put_segment(dfs, segment(2, &[(101, 1, 15..=25)])).await;
            put_segment(dfs, segment(3, &[(102, 1, 21..=30)])).await;
            dfs.create(
                101,
                Bytes::from_static(b"data"),
                Options::default().with_type(RaftLogSegmentData),
            )
            .await
            .unwrap();

            // One snapshot identity names different SSTs in the two manifests.
            for (id, sst_id) in [(1, 900), (2, 901)] {
                let meta = backup(vec![export(1, 10, 20, &[sst_id])]);
                let key = format!("{}/{BACKUP_DIR}/{id}.meta", dfs.get_prefix());
                put_object(dfs, key, meta.write_to_bytes().unwrap().into()).await;
                dfs.create(sst_id, Bytes::from_static(b"sst"), Options::default())
                    .await
                    .unwrap();
            }

            let stats = collect_storage_stats(dfs, NonZeroUsize::new(2).unwrap())
                .await
                .unwrap();

            assert_eq!(
                stats,
                StorageStats {
                    generated_segment_count: 3,
                    backup_manifest_count: 2,
                    distinct_region_epoch_count: 1,
                    referenced_initial_snapshot_count: 1,
                    referenced_initial_snapshot_sst_bytes: 6,
                    referenced_segment_bytes: metadata_bytes + 4,
                }
            );
        });
    }

    #[test]
    fn test_backup_references_include_snapshot_file_types_and_parents() {
        let mut export = export(1, 10, 10, &[100]);
        let (region, mut change_set) = decode_snap_data(
            export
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
        export
            .mut_state()
            .mut_initial_snapshot()
            .set_snapshot_data(encode_snap_data(&region, &change_set).to_vec());

        let backup = backup(vec![export]);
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

    #[test]
    fn test_stats_json_schema() {
        let stats = StorageStats {
            generated_segment_count: 1,
            backup_manifest_count: 2,
            referenced_initial_snapshot_count: 3,
            referenced_initial_snapshot_sst_bytes: 4,
            distinct_region_epoch_count: 5,
            referenced_segment_bytes: 6,
        };

        assert_eq!(
            serde_json::to_value(stats).unwrap(),
            serde_json::json!({
                "generated_segment_count": 1,
                "backup_manifest_count": 2,
                "referenced_initial_snapshot_count": 3,
                "referenced_initial_snapshot_sst_bytes": 4,
                "distinct_region_epoch_count": 5,
                "referenced_segment_bytes": 6,
            })
        );
    }
}
