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
use rfenginepb::{RaftEntrySegment, RegionExportState};
use rfstore::store::{
    peer_storage::decode_snap_data,
    worker::raft_log_export::{RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment},
};

use super::{
    COMMITTED_LOG_BACKUP_DIR, COMMITTED_LOG_RESTORE_STORE_ID, committed_log_error,
    decode_committed_log_backup_meta, segment_id_from_object_key, select_baseline,
};
use crate::error::Result;

const LIST_PAGE_SIZE: u32 = 1_000;

/// Storage inventory derived from committed-log manifests and export segments.
#[derive(Debug, Default, Eq, PartialEq, Serialize)]
pub struct CommittedLogStorageStats {
    /// Number of immutable export segment objects currently present.
    pub generated_segment_count: u64,
    /// Number of committed-log backup manifest objects currently present.
    pub committed_log_backup_manifest_count: u64,
    /// Number of distinct baselines selected by all manifests.
    pub referenced_baseline_count: u64,
    /// Physical bytes of distinct SST objects selected baselines refer to.
    pub referenced_baseline_sst_bytes: u64,
    /// Number of distinct `(Region ID, epoch version)` pairs in all manifests.
    pub distinct_region_epoch_count: u64,
    /// Physical bytes of distinct export segment and segment-data objects
    /// referenced by manifests.
    pub referenced_segment_bytes: u64,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct BaselineSelector {
    region_id: u64,
    epoch_version: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    exported_index: u64,
}

impl From<&RegionExportState> for BaselineSelector {
    fn from(state: &RegionExportState) -> Self {
        Self {
            region_id: state.region_id,
            epoch_version: state.epoch_version,
            start_key: state.start_key.clone(),
            end_key: state.end_key.clone(),
            exported_index: state.exported_index,
        }
    }
}

#[derive(Eq, Hash, PartialEq)]
struct BaselineIdentity {
    segment_id: u64,
    region_id: u64,
    epoch_version: u64,
    index: u64,
}

#[derive(Default)]
struct ManifestInventory {
    manifest_count: u64,
    region_epochs: HashSet<(u64, u64)>,
    baseline_selectors: BTreeMap<u64, HashSet<BaselineSelector>>,
    segment_ranges: Vec<(u64, u64)>,
}

impl ManifestInventory {
    fn add_manifest(&mut self, meta: &rfenginepb::CommittedLogBackupMeta) {
        self.manifest_count += 1;
        for region in &meta.regions {
            self.region_epochs
                .insert((region.region_id, region.epoch_version));
            self.baseline_selectors
                .entry(region.base_segment_id)
                .or_default()
                .insert(region.into());
            self.segment_ranges
                .push((region.base_segment_id, region.end_segment_id));
        }
    }
}

#[derive(Default)]
struct BaseSegmentSummary {
    baselines: HashSet<BaselineIdentity>,
    sst_ids: HashSet<u64>,
}

fn merge_segment_ranges(mut ranges: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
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

fn summarize_base_segment(
    segment_id: u64,
    segment: &RaftEntrySegment,
    selectors: HashSet<BaselineSelector>,
) -> Result<BaseSegmentSummary> {
    if segment.segment_id != segment_id {
        return Err(committed_log_error(format!(
            "segment object {segment_id} contains segment {}",
            segment.segment_id
        )));
    }

    let mut summary = BaseSegmentSummary::default();
    for selector in selectors {
        let baseline = select_baseline(
            &segment.baselines,
            selector.region_id,
            selector.epoch_version,
            &selector.start_key,
            &selector.end_key,
            selector.exported_index,
        )
        .ok_or_else(|| {
            committed_log_error(format!(
                "segment {segment_id} has no eligible baseline for region {}",
                selector.region_id
            ))
        })?;
        let identity = BaselineIdentity {
            segment_id,
            region_id: baseline.region_id,
            epoch_version: baseline.epoch_version,
            index: baseline.index,
        };
        if !summary.baselines.insert(identity) {
            continue;
        }

        let (_, change_set) = decode_snap_data(&baseline.snapshot_data)
            .map_err(|err| committed_log_error(format!("invalid baseline snapshot: {err}")))?;
        if !change_set.has_snapshot() {
            return Err(committed_log_error(format!(
                "region {} baseline has no snapshot change set",
                baseline.region_id
            )));
        }
        let shard_meta = ShardMeta::new(COMMITTED_LOG_RESTORE_STORE_ID, &change_set);
        summary.sst_ids.extend(
            shard_meta
                .all_files()
                .iter()
                .filter_map(|(id, file)| file.is_sst_file().then_some(*id)),
        );
    }
    Ok(summary)
}

/// Collects committed-log storage statistics with paginated listing and
/// bounded concurrent object reads.
pub async fn collect_committed_log_storage_stats(
    dfs: &dyn Dfs,
    concurrency: NonZeroUsize,
) -> Result<CommittedLogStorageStats> {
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
            inventory.add_manifest(&meta?);
        }

        let Some(next_start_after) = next_start_after else {
            break;
        };
        start_after = next_start_after;
    }

    let ManifestInventory {
        manifest_count,
        region_epochs,
        mut baseline_selectors,
        segment_ranges,
    } = inventory;
    let segment_ranges = merge_segment_ranges(segment_ranges);
    let mut range_index = 0;
    let mut baseline_ids = HashSet::new();
    let mut sst_ids = HashSet::new();
    let mut referenced_data_file_ids = HashSet::new();
    let mut stats = CommittedLogStorageStats {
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
        let mut segment_reads = Vec::new();
        for object in objects {
            if !object.key.ends_with(&segment_suffix) {
                continue;
            }
            let segment_id = segment_id_from_object_key(&object.key)?;
            stats.generated_segment_count += 1;
            while segment_ranges
                .get(range_index)
                .is_some_and(|(_, end)| *end < segment_id)
            {
                range_index += 1;
            }
            let referenced = segment_ranges
                .get(range_index)
                .is_some_and(|(start, end)| *start <= segment_id && segment_id <= *end);
            if referenced {
                stats.referenced_segment_bytes =
                    stats.referenced_segment_bytes.saturating_add(object.size);
            }
            let selectors = baseline_selectors.remove(&segment_id);
            if referenced || selectors.is_some() {
                segment_reads.push((segment_id, object.key, selectors, referenced));
            }
        }

        let mut reads = stream::iter(segment_reads)
            .map(|(segment_id, key, selectors, referenced)| async move {
                let data = dfs
                    .get_object(key.clone(), key, GetObjectOptions::default())
                    .await?;
                let segment = decode_segment(&data).map_err(|err| {
                    committed_log_error(format!("invalid segment {segment_id}: {err}"))
                })?;
                if segment.segment_id != segment_id {
                    return Err(committed_log_error(format!(
                        "segment object {segment_id} contains segment {}",
                        segment.segment_id
                    )));
                }
                let summary = selectors
                    .map(|selectors| summarize_base_segment(segment_id, &segment, selectors))
                    .transpose()?;
                let data_file_ids = if referenced {
                    segment
                        .segment_data
                        .iter()
                        .flat_map(|data| data.data_files.iter().map(|file| file.id))
                        .collect()
                } else {
                    Vec::new()
                };
                Ok::<_, crate::error::Error>((summary, data_file_ids))
            })
            .buffer_unordered(concurrency);
        while let Some(result) = reads.next().await {
            let (summary, data_file_ids) = result?;
            if let Some(summary) = summary {
                baseline_ids.extend(summary.baselines);
                sst_ids.extend(summary.sst_ids);
            }
            referenced_data_file_ids.extend(data_file_ids);
        }

        let Some(next_start_after) = next_start_after else {
            break;
        };
        start_after = next_start_after;
    }

    if let Some(segment_id) = baseline_selectors.keys().next() {
        return Err(committed_log_error(format!(
            "missing baseline segment {segment_id}"
        )));
    }

    stats.referenced_baseline_count = baseline_ids.len() as u64;
    let mut size_reads = stream::iter(sst_ids)
        .map(|file_id| async move {
            dfs.size(file_id, Options::default().with_type(FileType::Sst))
                .await
        })
        .buffer_unordered(concurrency);
    while let Some(size) = size_reads.next().await {
        stats.referenced_baseline_sst_bytes =
            stats.referenced_baseline_sst_bytes.saturating_add(size?);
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
    use rfenginepb::RaftLogBaseline;
    use rfstore::store::peer_storage::encode_snap_data;

    use super::*;

    fn baseline(
        region_id: u64,
        epoch_version: u64,
        index: u64,
        sst_ids: &[u64],
    ) -> RaftLogBaseline {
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

        let mut baseline = RaftLogBaseline::new();
        baseline.region_id = region_id;
        baseline.epoch_version = epoch_version;
        baseline.start_key = region.start_key.clone();
        baseline.end_key = region.end_key.clone();
        baseline.index = index;
        baseline.snapshot_data = encode_snap_data(&region, &shard_meta.to_change_set()).to_vec();
        baseline
    }

    fn selector(region_id: u64, epoch_version: u64, exported_index: u64) -> BaselineSelector {
        BaselineSelector {
            region_id,
            epoch_version,
            start_key: b"a".to_vec(),
            end_key: b"z".to_vec(),
            exported_index,
        }
    }

    #[test]
    fn test_merge_segment_ranges() {
        assert_eq!(
            merge_segment_ranges(vec![(20, 30), (10, 15), (14, 22), (40, 40)]),
            vec![(10, 30), (40, 40)]
        );
    }

    #[test]
    fn test_summarize_distinct_selected_baselines_and_ssts() {
        let mut segment = RaftEntrySegment::new();
        segment.segment_id = 10;
        segment.baselines.push(baseline(1, 2, 5, &[100, 101]));
        segment.baselines.push(baseline(1, 2, 7, &[101, 102]));

        let selectors = [selector(1, 2, 6), selector(1, 2, 8), selector(1, 2, 9)]
            .into_iter()
            .collect();
        let summary = summarize_base_segment(10, &segment, selectors).unwrap();

        assert_eq!(summary.baselines.len(), 2);
        assert_eq!(summary.sst_ids, HashSet::from([100, 101, 102]));
    }

    #[test]
    fn test_manifest_inventory_deduplicates_region_epochs_and_selectors() {
        let mut first = RegionExportState::new();
        first.region_id = 1;
        first.epoch_version = 2;
        first.base_segment_id = 10;
        first.end_segment_id = 20;
        first.exported_index = 5;

        let mut second_epoch = first.clone();
        second_epoch.epoch_version = 3;
        second_epoch.base_segment_id = 30;
        second_epoch.end_segment_id = 40;

        let mut meta = rfenginepb::CommittedLogBackupMeta::new();
        meta.regions.push(first.clone());
        meta.regions.push(first);
        meta.regions.push(second_epoch);

        let mut inventory = ManifestInventory::default();
        inventory.add_manifest(&meta);

        assert_eq!(inventory.manifest_count, 1);
        assert_eq!(inventory.region_epochs.len(), 2);
        assert_eq!(inventory.baseline_selectors[&10].len(), 1);
        assert_eq!(
            merge_segment_ranges(inventory.segment_ranges),
            vec![(10, 20), (30, 40)]
        );
    }

    #[test]
    fn test_stats_json_schema() {
        let stats = CommittedLogStorageStats {
            generated_segment_count: 1,
            committed_log_backup_manifest_count: 2,
            referenced_baseline_count: 3,
            referenced_baseline_sst_bytes: 4,
            distinct_region_epoch_count: 5,
            referenced_segment_bytes: 6,
        };

        assert_eq!(
            serde_json::to_value(stats).unwrap(),
            serde_json::json!({
                "generated_segment_count": 1,
                "committed_log_backup_manifest_count": 2,
                "referenced_baseline_count": 3,
                "referenced_baseline_sst_bytes": 4,
                "distinct_region_epoch_count": 5,
                "referenced_segment_bytes": 6,
            })
        );
    }
}
