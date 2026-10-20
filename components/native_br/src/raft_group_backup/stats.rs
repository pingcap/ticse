// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, HashSet},
    num::NonZeroUsize,
};

use engine_traits::GetObjectOptions;
use futures::{StreamExt, stream};
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, Options},
};
use rfstore::store::{
    peer_storage::decode_snap_data,
    raft_group_backup::format::{RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment},
};

use super::{
    COMMITTED_LOG_BACKUP_DIR, COMMITTED_LOG_SHARD_META_ENGINE_ID, decode_error_source,
    manifest::decode_committed_log_backup_meta, segment_id_from_object_key,
};
use crate::error::{RaftGroupBackupError, Result};

const LIST_PAGE_SIZE: u32 = 1_000;

/// Storage inventory derived from committed-log manifests and export segments.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct StorageStats {
    /// Number of immutable export segment objects currently present.
    pub generated_segment_count: u64,
    /// Number of committed-log backup manifest objects currently present.
    pub committed_log_backup_manifest_count: u64,
    /// Number of distinct initial_snapshots selected by all manifests.
    pub referenced_initial_snapshot_count: u64,
    /// Physical bytes of distinct SST objects selected initial_snapshots refer
    /// to.
    pub referenced_initial_snapshot_sst_bytes: u64,
    /// Number of distinct `(Region ID, epoch version)` pairs in all manifests.
    pub distinct_region_epoch_count: u64,
    /// Physical bytes of distinct export segment and segment-data objects
    /// referenced by manifests.
    pub referenced_segment_bytes: u64,
}

#[derive(Eq, Hash, PartialEq)]
struct InitialSnapshotIdentity {
    region_id: u64,
    epoch_version: u64,
    index: u64,
}

#[derive(Default)]
struct ManifestInventory {
    manifest_count: u64,
    region_epochs: HashSet<(u64, u64)>,
    initial_snapshots: HashSet<InitialSnapshotIdentity>,
    sst_ids: HashSet<u64>,
    replay_ranges: BTreeMap<u64, Vec<(u64, u64)>>,
}

impl ManifestInventory {
    fn add_manifest(&mut self, meta: &rfenginepb::RaftGroupBackupMeta) -> Result<()> {
        self.manifest_count += 1;
        for region in &meta.regions {
            self.region_epochs
                .insert((region.region_id, region.epoch_version));
            let state = region.get_state();
            let initial_snapshot = state.get_initial_snapshot();
            let identity = InitialSnapshotIdentity {
                region_id: region.region_id,
                epoch_version: region.epoch_version,
                index: initial_snapshot.index,
            };
            if self.initial_snapshots.insert(identity) {
                let (_, change_set) =
                    decode_snap_data(&initial_snapshot.snapshot_data).map_err(|source| {
                        RaftGroupBackupError::Decode {
                            context: format!("initial_snapshot for region {}", region.region_id),
                            source: decode_error_source(source),
                        }
                    })?;
                let shard_meta = ShardMeta::new(COMMITTED_LOG_SHARD_META_ENGINE_ID, &change_set);
                self.sst_ids.extend(
                    shard_meta
                        .all_files()
                        .iter()
                        .filter_map(|(id, file)| file.is_sst_file().then_some(*id)),
                );
            }
            if initial_snapshot.index < state.exported_index {
                self.replay_ranges
                    .entry(region.region_id)
                    .or_default()
                    .push((initial_snapshot.index + 1, state.exported_index));
            }
        }
        Ok(())
    }
}

fn merge_replay_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    ranges.sort_unstable();
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
    for (start, end) in ranges {
        if let Some((_, merged_end)) = merged.last_mut() {
            if start <= merged_end.saturating_add(1) {
                *merged_end = (*merged_end).max(end);
                continue;
            }
        }
        merged.push((start, end));
    }
    merged
}

/// Collects committed-log storage statistics with paginated listing and
/// bounded concurrent object reads.
pub async fn collect_committed_log_storage_stats(
    dfs: &dyn Dfs,
    concurrency: NonZeroUsize,
) -> Result<StorageStats> {
    let concurrency = concurrency.get();
    let manifest_prefix = format!("{COMMITTED_LOG_BACKUP_DIR}/");
    let mut inventory = ManifestInventory::default();
    let mut start_after = String::new();

    loop {
        let (objects, _, next_start_after) = dfs
            .list(&start_after, Some(&manifest_prefix), Some(LIST_PAGE_SIZE))
            .await?;
        let mut reads = stream::iter(
            objects
                .into_iter()
                .filter(|object| object.key.ends_with(".meta")),
        )
        .map(|object| async move {
            let data = dfs
                .get_object(object.key.clone(), object.key, GetObjectOptions::default())
                .await?;
            decode_committed_log_backup_meta(&data)
        })
        .buffer_unordered(concurrency);
        while let Some(meta) = reads.next().await {
            inventory.add_manifest(&meta?)?;
        }

        let Some(next_start_after) = next_start_after else {
            break;
        };
        start_after = next_start_after;
    }

    let ManifestInventory {
        manifest_count,
        region_epochs,
        initial_snapshots,
        sst_ids,
        replay_ranges,
    } = inventory;
    let replay_ranges = replay_ranges
        .into_iter()
        .map(|(region, ranges)| (region, merge_replay_ranges(ranges)))
        .collect::<BTreeMap<_, _>>();
    let mut referenced_data_file_ids = HashSet::new();
    let mut stats = StorageStats {
        committed_log_backup_manifest_count: manifest_count,
        distinct_region_epoch_count: region_epochs.len() as u64,
        ..Default::default()
    };
    let segment_suffix = format!(".{}", FileType::RaftLogSegment.suffix());

    start_after.clear();
    loop {
        let (objects, _, next_start_after) = dfs
            .list(
                &start_after,
                Some(RAFT_ENTRY_SEGMENT_OBJECT_PREFIX),
                Some(LIST_PAGE_SIZE),
            )
            .await?;
        let objects = objects
            .into_iter()
            .filter(|object| object.key.ends_with(&segment_suffix))
            .collect::<Vec<_>>();
        stats.generated_segment_count += objects.len() as u64;
        let mut reads = stream::iter(objects)
            .map(|object| {
                let replay_ranges = &replay_ranges;
                async move {
                    let segment_id = segment_id_from_object_key(&object.key)?;
                    let data = dfs
                        .get_object(object.key.clone(), object.key, GetObjectOptions::default())
                        .await?;
                    let segment =
                        decode_segment(&data).map_err(|source| RaftGroupBackupError::Decode {
                            context: format!("segment {segment_id}"),
                            source: decode_error_source(source),
                        })?;
                    let referenced = segment
                        .segment_data
                        .iter()
                        .flat_map(|data| data.data_files.iter())
                        .filter(|file| {
                            file.region_blocks.iter().any(|block| {
                                replay_ranges.get(&block.region_id).is_some_and(|ranges| {
                                    ranges.iter().any(|&(start, end)| {
                                        block.first_index <= end && start <= block.last_index
                                    })
                                })
                            })
                        })
                        .map(|file| file.id)
                        .collect::<Vec<_>>();
                    Ok::<_, crate::error::Error>((object.size, referenced))
                }
            })
            .buffer_unordered(concurrency);
        while let Some(result) = reads.next().await {
            let (size, files) = result?;
            if !files.is_empty() {
                stats.referenced_segment_bytes =
                    stats.referenced_segment_bytes.saturating_add(size);
                referenced_data_file_ids.extend(files);
            }
        }

        let Some(next_start_after) = next_start_after else {
            break;
        };
        start_after = next_start_after;
    }

    stats.referenced_initial_snapshot_count = initial_snapshots.len() as u64;
    let mut size_reads = stream::iter(sst_ids)
        .map(|file_id| async move {
            dfs.size(file_id, Options::default().with_type(FileType::Sst))
                .await
        })
        .buffer_unordered(concurrency);
    while let Some(size) = size_reads.next().await {
        stats.referenced_initial_snapshot_sst_bytes = stats
            .referenced_initial_snapshot_sst_bytes
            .saturating_add(size?);
    }
    let mut size_reads = stream::iter(referenced_data_file_ids)
        .map(|file_id| async move {
            let key = dfs.file_key(file_id, FileType::RaftLogSegmentData);
            dfs.object_size(key.clone(), key).await
        })
        .buffer_unordered(concurrency);
    while let Some(size) = size_reads.next().await {
        stats.referenced_segment_bytes = stats.referenced_segment_bytes.saturating_add(size?);
    }
    Ok(stats)
}

#[cfg(test)]
mod tests {
    use kvengine::{FileMeta, ShardRange};
    use kvenginepb::L0Create;
    use kvproto::metapb::Region;
    use rfenginepb::{InitialSnapshot, RegionExport, RegionExportState};
    use rfstore::store::peer_storage::encode_snap_data;

    use super::*;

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
        initial_snapshot.snapshot_data =
            encode_snap_data(&region, &shard_meta.to_change_set()).to_vec();
        initial_snapshot
    }

    #[test]
    fn test_merge_replay_ranges() {
        assert_eq!(
            merge_replay_ranges(vec![(20, 30), (10, 15), (14, 22), (40, 40)]),
            vec![(10, 30), (40, 40)]
        );
    }

    #[test]
    fn test_manifest_inventory_deduplicates_region_epochs_and_initial_snapshots() {
        let export = |epoch_version, index, target, sst_ids: &[u64]| {
            let mut state = RegionExportState::new();
            state.exported_index = target;
            state.set_initial_snapshot(initial_snapshot(1, epoch_version, index, sst_ids));

            let mut export = RegionExport::new();
            export.region_id = 1;
            export.epoch_version = epoch_version;
            export.start_key = b"a".to_vec();
            export.end_key = b"z".to_vec();
            export.set_state(state);
            export
        };
        let first = export(2, 10, 20, &[100, 101]);
        let second_epoch = export(3, 30, 40, &[101, 102]);

        let mut meta = rfenginepb::RaftGroupBackupMeta::new();
        meta.regions.push(first.clone());
        meta.regions.push(first);
        meta.regions.push(second_epoch);

        let mut inventory = ManifestInventory::default();
        inventory.add_manifest(&meta).unwrap();

        assert_eq!(inventory.manifest_count, 1);
        assert_eq!(inventory.region_epochs.len(), 2);
        assert_eq!(inventory.initial_snapshots.len(), 2);
        assert_eq!(inventory.sst_ids, HashSet::from([100, 101, 102]));
        assert_eq!(
            merge_replay_ranges(inventory.replay_ranges.remove(&1).unwrap()),
            vec![(11, 20), (31, 40)]
        );
    }

    #[test]
    fn test_stats_json_schema() {
        let stats = StorageStats {
            generated_segment_count: 1,
            committed_log_backup_manifest_count: 2,
            referenced_initial_snapshot_count: 3,
            referenced_initial_snapshot_sst_bytes: 4,
            distinct_region_epoch_count: 5,
            referenced_segment_bytes: 6,
        };

        assert_eq!(
            serde_json::to_value(stats).unwrap(),
            serde_json::json!({
                "generated_segment_count": 1,
                "committed_log_backup_manifest_count": 2,
                "referenced_initial_snapshot_count": 3,
                "referenced_initial_snapshot_sst_bytes": 4,
                "distinct_region_epoch_count": 5,
                "referenced_segment_bytes": 6,
            })
        );
    }
}
