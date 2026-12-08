// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeMap, ops::RangeInclusive};

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, EnumerateOptions, FileType, Options};
use raft::eraftpb::Entry;
use rfenginepb::{
    RaftLogSegmentBlockRef, RaftLogSegmentBlockRefEntryType as BlockEntryType, RegionMeta,
};
use rfstore::store::{
    needs_preprocess,
    raft_log_backup::format::{self, SegmentMeta},
};
use tikv_util::warn;

use crate::error::{RaftLogBackupError, Result};

struct RegionReplayRange {
    indexes: RangeInclusive<u64>,
    first_meta_id: u64,
}

/// One inclusive replay range per Region. Gaps between backup ranges are
/// extremely rare; any exports in those gaps are retained.
#[derive(Default)]
pub(super) struct ReplayRanges(BTreeMap<u64, RegionReplayRange>);

impl ReplayRanges {
    pub fn add_region(&mut self, region: &RegionMeta) -> Result<()> {
        let end = replay_target(region)?;
        let snapshot = region.get_state().get_initial_snapshot();
        if snapshot.index < end {
            let start = snapshot.index + 1;
            // An inline snapshot has the protobuf default segment ID of zero.
            let first_meta_id = snapshot.get_in_segment().segment_meta_id;
            self.0
                .entry(region.region_id)
                .and_modify(|range| {
                    range.indexes =
                        (*range.indexes.start()).min(start)..=(*range.indexes.end()).max(end);
                    range.first_meta_id = range.first_meta_id.min(first_meta_id);
                })
                .or_insert(RegionReplayRange {
                    indexes: start..=end,
                    first_meta_id,
                });
        }
        Ok(())
    }
}

impl RegionReplayRange {
    fn overlap(&self, block: &RaftLogSegmentBlockRef) -> Option<RangeInclusive<u64>> {
        let start = (*self.indexes.start()).max(block.first_index);
        let end = (*self.indexes.end()).min(block.last_index);
        (start <= end).then_some(start..=end)
    }
}

/// Checks the archive boundary before selecting files or starting Region
/// replay.
pub(super) fn replay_target(region: &RegionMeta) -> Result<u64> {
    let state = region.get_state();
    debug_assert!(state.exported_index >= state.get_initial_snapshot().index);
    let target = state.replay_index();
    if target > state.exported_index {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "Region {} has replay target {target} past exported index {}",
            region.region_id, state.exported_index
        ))
        .into());
    }
    Ok(target)
}

/// One Region's resolved snapshot and the block descriptors for both passes.
pub(crate) struct ArchiveRegion {
    pub(super) meta: RegionMeta,
    pub(super) preprocess: Vec<BlockRead>,
    pub(super) ordinary: Vec<BlockRead>,
}

/// Reads each selected metadata object once, resolving snapshot references and
/// grouping its block descriptors by Region. Log payloads remain on DFS.
pub(super) async fn discover_regions(
    dfs: &dyn Dfs,
    region_metas: impl IntoIterator<Item = RegionMeta>,
    concurrency: usize,
) -> Result<Vec<ArchiveRegion>> {
    let mut region_logs = ReplayRanges::default();
    let mut regions = BTreeMap::new();
    for meta in region_metas {
        region_logs.add_region(&meta)?;
        let id = meta.region_id;
        if regions
            .insert(
                id,
                ArchiveRegion {
                    meta,
                    preprocess: Vec::new(),
                    ordinary: Vec::new(),
                },
            )
            .is_some()
        {
            return Err(
                RaftLogBackupError::InvalidArchive(format!("duplicate Region {id}")).into(),
            );
        }
    }
    let mut snapshots = BTreeMap::<u64, Vec<u64>>::new();
    for (&id, region) in &regions {
        let snapshot = region.meta.get_state().get_initial_snapshot();
        if snapshot.has_in_segment() {
            snapshots
                .entry(snapshot.get_in_segment().segment_meta_id)
                .or_default()
                .push(id);
        }
    }
    let first = region_logs
        .0
        .iter()
        .min_by_key(|(_, range)| range.first_meta_id);
    let segment_meta_ids: Vec<u64> = if let Some((&region_id, range)) = first {
        let first_meta_id = range.first_meta_id;
        let min_id = if first_meta_id == 0 {
            warn!("scanning all raft-log segment metadata: snapshot provides no positive segment lower bound";
                    "region_id" => region_id, "replay_range" => ?range.indexes);
            None
        } else {
            Some(first_meta_id)
        };
        // Earlier snapshot-only Regions need just their explicitly named metadata.
        stream::iter(snapshots.range(..first_meta_id).map(|(&id, _)| Ok(id)))
            .chain(dfs.enumerate(FileType::RaftLogSegmentMeta, EnumerateOptions { min_id }))
            .try_collect()
            .await?
    } else {
        snapshots.keys().copied().collect()
    };
    let segments = stream::iter(segment_meta_ids)
        .map(|id| async move {
            SegmentMeta::read(dfs, id)
                .await
                .map_err(|source| super::archive_read_error(format!("segment {id}"), source))
        })
        .buffered(concurrency.max(1));
    futures::pin_mut!(segments);
    while let Some(segment) = segments.try_next().await? {
        if let Some(ids) = snapshots.remove(&segment.segment_meta_id) {
            for id in ids {
                let state = regions.get_mut(&id).unwrap().meta.mut_state();
                let snapshot = segment
                    .resolve_snapshot(state.get_initial_snapshot())
                    .map_err(|source| {
                        super::archive_read_error("initial snapshot".to_owned(), source)
                    })?
                    .clone();
                state.set_initial_snapshot(snapshot);
            }
        }
        for file in segment.metadata.segment_refs.into_vec() {
            for block in file.block_refs.into_vec() {
                let Some(range) = region_logs.0.get(&block.region_id) else {
                    continue;
                };
                if segment.segment_meta_id < range.first_meta_id {
                    continue;
                }
                let Some(log_range) = range.overlap(&block) else {
                    continue;
                };
                let region = regions.get_mut(&block.region_id).unwrap();
                let selected = match block.entry_type {
                    BlockEntryType::Preprocess => &mut region.preprocess,
                    BlockEntryType::Ordinary => &mut region.ordinary,
                    BlockEntryType::Invalid => {
                        return Err(RaftLogBackupError::InvalidArchive(
                            "invalid block entry type".into(),
                        )
                        .into());
                    }
                };
                selected.push(BlockRead {
                    segment_id: file.segment_id,
                    compression_type: file.compression_type,
                    block,
                    log_range,
                });
            }
        }
    }
    if !snapshots.is_empty() {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "missing snapshot segments: {:?}",
            snapshots.keys()
        ))
        .into());
    }
    Ok(regions.into_values().collect())
}

/// One selected compressed block and its range request.
#[derive(Clone)]
pub(super) struct BlockRead {
    pub(super) segment_id: u64,
    compression_type: u32,
    block: RaftLogSegmentBlockRef,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    pub(super) log_range: RangeInclusive<u64>,
}

impl BlockRead {
    pub(super) fn has_payload(&self) -> bool {
        self.block.compressed_length != 0
            && self.block.last_payload_index >= *self.log_range.start()
            && self.block.first_payload_index <= *self.log_range.end()
    }

    fn end_offset(&self) -> Result<u64> {
        // Corrupt archive offsets can overflow the end of the requested block.
        let start = self.block.compressed_offset;
        start
            .checked_add(self.block.compressed_length)
            .ok_or_else(|| {
                RaftLogBackupError::InvalidArchive(format!(
                    "data file {} block range overflows: offset {start}, length {}",
                    self.segment_id, self.block.compressed_length,
                ))
            })
            .map_err(Into::into)
    }

    /// Reads, verifies and decodes the selected part of a tail block.
    pub(super) async fn read_entries(&self, dfs: &dyn Dfs) -> Result<Vec<Entry>> {
        if !self.has_payload() {
            return Ok(Vec::new());
        }
        let data = dfs
            .read_file(
                self.segment_id,
                Options::default()
                    .with_type(FileType::RaftLogSegment)
                    .with_start_off(self.block.compressed_offset)
                    .with_end_off(self.end_offset()?),
            )
            .await?;
        self.decode(&data)
    }

    fn decode(&self, data: &[u8]) -> Result<Vec<Entry>> {
        let mut entries =
            format::decode_region_block(data, self.compression_type, self.block.checksum).map_err(
                |source| RaftLogBackupError::Decode {
                    context: format!(
                        "segment data file {}, region {}",
                        self.segment_id, self.block.region_id
                    ),
                    source,
                },
            )?;
        // A corrupt block must not bypass preprocessing or introduce out-of-range
        // entries.
        let preprocess = self.block.entry_type == BlockEntryType::Preprocess;
        if entries.iter().any(|entry| {
            entry.index < self.block.first_index
                || entry.index > self.block.last_index
                || needs_preprocess(entry) != preprocess
        }) || entries
            .windows(2)
            .any(|pair| pair[0].index >= pair[1].index)
        {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "invalid block in file {}, region {}",
                self.segment_id, self.block.region_id,
            ))
            .into());
        }
        entries.retain(|entry| self.log_range.contains(&entry.index));
        Ok(entries)
    }
}

/// A first-pass block sharing the compressed buffer of its segment.
pub(super) struct CompressedBlock {
    pub(super) read: BlockRead,
    bytes: Bytes,
}

impl CompressedBlock {
    pub(super) fn region_id(&self) -> u64 {
        self.read.block.region_id
    }

    pub(super) fn into_entries(self) -> Result<Vec<Entry>> {
        self.read.decode(&self.bytes)
    }
}

/// Reads the preprocess prefix through the last selected payload in one
/// request. The writer places every preprocess block before the ordinary
/// blocks.
pub(super) async fn read_preprocess_batch(
    dfs: &dyn Dfs,
    segment_id: u64,
    blocks: Vec<BlockRead>,
) -> Result<Vec<CompressedBlock>> {
    let mut end = 0;
    for block in &blocks {
        end = end.max(block.end_offset()?);
    }
    let prefix = dfs
        .read_file(
            segment_id,
            Options::default()
                .with_type(FileType::RaftLogSegment)
                .with_end_off(end),
        )
        .await?;
    // A short range response cannot contain all the selected block slices.
    if prefix.len() as u64 != end {
        return Err(RaftLogBackupError::InvalidArchive(format!(
            "segment {segment_id} preprocess prefix: expected {end} bytes, got {}",
            prefix.len()
        ))
        .into());
    }
    Ok(blocks
        .into_iter()
        .map(|read| {
            let start = read.block.compressed_offset as usize;
            let bytes = prefix.slice(start..start + read.block.compressed_length as usize);
            CompressedBlock { read, bytes }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use kvengine::dfs::FileType::{RaftLogSegment, RaftLogSegmentMeta};
    use rstest::rstest;

    use super::*;
    use crate::raft_log_backup::stats::tests::{
        Archive, backup, initial_snapshot, region_backup, segment,
    };

    #[rstest]
    #[case::snapshot_first(1)]
    #[case::earlier_snapshot_only_region(3)]
    fn test_discovery_reads_metadata_once_across_snapshot_and_log_loading(
        #[case] snapshot_segment: u64,
    ) {
        let mut archive = Archive::new();
        let snapshots = [
            initial_snapshot(22, 2, 5, &[]),
            initial_snapshot(11, 2, 5, &[]),
        ];
        let mut sizes = Vec::new();
        for id in 1..=snapshot_segment + 3 {
            let mut writer = format::SegmentWriter::new(rfengine::CompressionType::Lz4Compression);
            writer
                .append(
                    11,
                    vec![Entry {
                        index: 6 + id.saturating_sub(snapshot_segment),
                        ..Default::default()
                    }],
                )
                .unwrap();
            let (bytes, mut file) = writer.finish(0);
            file.segment_id = 100 + id;
            archive.file(RaftLogSegment, file.segment_id, bytes);
            let mut metadata = segment(id, &[]);
            metadata.metadata.segment_refs.push(file);
            if id == 1 {
                metadata
                    .metadata
                    .initial_snapshots
                    .push(snapshots[0].clone());
            }
            if id == snapshot_segment {
                metadata
                    .metadata
                    .initial_snapshots
                    .push(snapshots[1].clone());
            }
            sizes.push(archive.segment(metadata));
        }
        let mut meta = backup([
            region_backup(11, 5, &[])
                .replay_to(8)
                .in_segment(snapshot_segment, u64::from(snapshot_segment == 1)),
            region_backup(22, 5, &[]).in_segment(1, 0),
        ]);
        // A later archive can include this backup's no-op suffix. This replay
        // ends before the suffix and does not read the later segment data.
        let state = meta.regions[0].mut_state();
        state.nop_after_index = 8;
        state.exported_index = 9;
        archive.dfs.get_runtime().block_on(async {
            let regions = discover_regions(archive.dfs.as_ref(), meta.take_regions().into_vec(), 1)
                .await
                .unwrap();
            for (region, snapshot) in regions.iter().zip(snapshots.iter().rev()) {
                assert_eq!(region.meta.get_state().get_initial_snapshot(), snapshot);
            }
            // Discovery resolves the snapshots without reading any log payload.
            for id in 1..=snapshot_segment + 3 {
                assert_eq!(archive.read_bytes(RaftLogSegment, 100 + id), 0);
            }
            let mut entries = Vec::new();
            for region in regions {
                for block in region.ordinary {
                    entries.extend(block.read_entries(archive.dfs.as_ref()).await.unwrap());
                }
            }
            assert_eq!(
                entries.iter().map(|entry| entry.index).collect::<Vec<_>>(),
                vec![6, 7, 8]
            );
        });
        for (id, size) in (1..).zip(sizes) {
            let expected = if id == 1 || id >= snapshot_segment {
                size
            } else {
                0
            };
            assert_eq!(archive.read_bytes(RaftLogSegmentMeta, id), expected);
        }
        assert_eq!(
            archive.read_bytes(RaftLogSegment, 100 + snapshot_segment + 3),
            0
        );
    }

    #[test]
    fn test_complete_archived_snapshot_reads_only_its_selected_segment() {
        let mut archive = Archive::new();
        let snapshot = initial_snapshot(11, 2, 5, &[]);
        let mut metadata = segment(1, &[]);
        metadata.metadata.initial_snapshots.push(snapshot.clone());
        let size = archive.segment(metadata);
        archive.segment(segment(2, &[]));
        let mut meta = backup([region_backup(11, 5, &[]).in_segment(1, 0)]);
        let regions = archive
            .dfs
            .get_runtime()
            .block_on(discover_regions(
                archive.dfs.as_ref(),
                meta.take_regions().into_vec(),
                2,
            ))
            .unwrap();
        assert!(regions[0].ordinary.is_empty() && regions[0].preprocess.is_empty());
        assert_eq!(
            regions[0].meta.get_state().get_initial_snapshot(),
            &snapshot
        );
        assert_eq!(archive.read_bytes(RaftLogSegmentMeta, 1), size);
        assert_eq!(archive.read_bytes(RaftLogSegmentMeta, 2), 0);
    }

    #[test]
    fn test_segment_listing_merges_partitions_across_pages() {
        let archive = Archive::new();
        let dfs = &archive.dfs;

        // Fill one partition past a page, with interleaved IDs in other
        // partitions. Most partitions stay empty.
        let key = dfs.file_key(0, RaftLogSegmentMeta);
        let partition_prefix = key.rsplit_once('/').unwrap().0;
        let mut expected = vec![u64::MAX];
        let mut in_partition = 0;
        for id in 0.. {
            let key = dfs.file_key(id, RaftLogSegmentMeta);
            let belongs = key.starts_with(partition_prefix);
            if belongs || id < 16 {
                expected.push(id);
            }
            in_partition += u32::from(belongs);
            if in_partition >= 1_001 {
                break;
            }
        }
        for id in &expected {
            let path = archive
                .object_root
                .join(dfs.file_key(*id, RaftLogSegmentMeta));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, []).unwrap();
        }
        expected.sort_unstable();

        dfs.get_runtime().block_on(async {
            let actual: Vec<_> = dfs
                .enumerate(RaftLogSegmentMeta, Default::default())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(actual, expected);
            let first = expected.len() / 2;
            let suffix: Vec<_> = dfs
                .enumerate(
                    RaftLogSegmentMeta,
                    EnumerateOptions {
                        min_id: Some(expected[first]),
                    },
                )
                .try_collect()
                .await
                .unwrap();
            assert_eq!(suffix, expected[first..]);
        });
    }
}
