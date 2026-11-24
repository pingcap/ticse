// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeMap, ops::RangeInclusive, sync::Arc};

use bytes::Bytes;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, EnumerateOptions, FileType, Options};
use raft::eraftpb::Entry;
use rfenginepb::{
    RaftLogBackupMeta, RaftLogSegmentBlockRef, RaftLogSegmentBlockRefEntryType as BlockEntryType,
    RegionMeta,
};
use rfstore::store::{
    needs_preprocess,
    raft_log_backup::format::{self, SegmentMeta},
};
use tikv_util::warn;

use crate::error::{Error, RaftLogBackupError, Result};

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

/// Discovers snapshot metadata and selected block descriptors. Region actors
/// own block ordering, downloads and replay.
pub struct SegmentDownloader {
    dfs: Arc<dyn Dfs>,
    region_logs: ReplayRanges,
}

impl SegmentDownloader {
    /// Captures each Region's remaining inclusive Raft index range without I/O.
    /// Complete snapshots require no log discovery.
    pub fn new(dfs: Arc<dyn Dfs>, meta: &RaftLogBackupMeta) -> Result<Self> {
        let mut region_logs = ReplayRanges::default();
        for region in &meta.regions {
            region_logs.add_region(region)?;
        }
        Ok(Self { dfs, region_logs })
    }

    /// Materializes snapshot references while selecting replay blocks from the
    /// same metadata stream. Only block descriptors are retained before all
    /// snapshots are ready. The returned stream continues discovery and yields
    /// block descriptors for Region actors after snapshot loading.
    /// Complete snapshots read only their referenced segments, without listing.
    pub async fn discover<'a>(
        &'a self,
        region_metas: &mut [RegionMeta],
        metadata_concurrency: usize,
    ) -> Result<impl Stream<Item = Result<BlockRead>> + Send + 'a + use<'a>> {
        let mut snapshots = BTreeMap::<u64, Vec<usize>>::new();
        for (index, region_meta) in region_metas.iter().enumerate() {
            let snapshot = region_meta.get_state().get_initial_snapshot();
            if snapshot.has_in_segment() {
                snapshots
                    .entry(snapshot.get_in_segment().segment_meta_id)
                    .or_default()
                    .push(index);
            }
        }
        let first = self
            .region_logs
            .0
            .iter()
            .min_by_key(|(_, range)| range.first_meta_id);
        let segment_meta_ids = if let Some((&region_id, range)) = first {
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
                .chain(
                    self.dfs
                        .enumerate(FileType::RaftLogSegmentMeta, EnumerateOptions { min_id }),
                )
                .try_collect()
                .await?
        } else {
            snapshots.keys().copied().collect()
        };
        let mut segments =
            Box::pin(self.read_segment_metas(segment_meta_ids, metadata_concurrency));
        let mut selected = Vec::new();
        while !snapshots.is_empty() {
            let segment = segments.try_next().await?.ok_or_else(|| {
                RaftLogBackupError::InvalidArchive(format!(
                    "missing snapshot segments: {:?}",
                    snapshots.keys().collect::<Vec<_>>()
                ))
            })?;
            if let Some(indexes) = snapshots.remove(&segment.segment_meta_id) {
                for index in indexes {
                    let snapshot = segment
                        .resolve_snapshot(region_metas[index].get_state().get_initial_snapshot())
                        .map_err(|source| {
                            super::archive_read_error("initial snapshot".to_owned(), source)
                        })?
                        .clone();
                    region_metas[index]
                        .mut_state()
                        .set_initial_snapshot(snapshot);
                }
            }
            selected.extend(self.select_blocks(segment));
        }
        Ok(self.blocks(selected, segments))
    }

    fn read_segment_metas(
        &self,
        segment_meta_ids: Vec<u64>,
        metadata_concurrency: usize,
    ) -> impl Stream<Item = Result<SegmentMeta>> + Send + '_ {
        stream::iter(segment_meta_ids)
            .map(|segment_meta_id| self.read_segment_meta(segment_meta_id))
            .buffered(metadata_concurrency.max(1))
    }

    fn blocks<'a>(
        &'a self,
        selected: Vec<BlockRead>,
        segments: impl Stream<Item = Result<SegmentMeta>> + Send + 'a,
    ) -> impl Stream<Item = Result<BlockRead>> + Send + 'a {
        let remaining = segments
            .map(move |segment| {
                let blocks = self.select_blocks(segment?);
                Ok::<_, Error>(stream::iter(blocks.into_iter().map(Ok::<_, Error>)))
            })
            .try_flatten();
        stream::iter(selected.into_iter().map(Ok)).chain(remaining)
    }

    /// Reads metadata without selecting Regions or starting data-file
    /// downloads.
    async fn read_segment_meta(&self, segment_meta_id: u64) -> Result<SegmentMeta> {
        let segment = SegmentMeta::read(self.dfs.as_ref(), segment_meta_id)
            .await
            .map_err(|source| {
                super::archive_read_error(format!("segment {segment_meta_id}"), source)
            })?;
        Ok(segment)
    }

    /// Selects only compressed blocks overlapping a Region's replay interval.
    fn select_blocks(&self, segment: SegmentMeta) -> Vec<BlockRead> {
        let mut selected = Vec::new();
        for file in segment.metadata.segment_refs.into_vec() {
            for mut block in file.block_refs.into_vec() {
                let Some(range) = self.region_logs.0.get(&block.region_id) else {
                    continue;
                };
                if segment.segment_meta_id < range.first_meta_id {
                    continue;
                }
                let Some(log_range) = range.overlap(&block) else {
                    continue;
                };
                if block.last_payload_index < *log_range.start()
                    || block.first_payload_index > *log_range.end()
                {
                    block.compressed_length = 0;
                }
                selected.push(BlockRead {
                    segment_id: file.segment_id,
                    compression_type: file.compression_type,
                    block,
                    log_range,
                });
            }
        }
        selected
    }
}

/// One selected compressed block and its range request.
pub struct BlockRead {
    segment_id: u64,
    compression_type: u32,
    pub(super) block: RaftLogSegmentBlockRef,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    pub(super) log_range: RangeInclusive<u64>,
}

impl BlockRead {
    /// Reads one compressed block. Region actors own download admission and
    /// decode its bytes on replay workers.
    pub async fn download(&self, dfs: &dyn Dfs) -> Result<Bytes> {
        let start = self.block.compressed_offset;
        // Corrupt archive offsets can overflow the end of the requested block.
        let end = start
            .checked_add(self.block.compressed_length)
            .ok_or_else(|| {
                RaftLogBackupError::InvalidArchive(format!(
                    "data file {} block range overflows: offset {start}, length {}",
                    self.segment_id, self.block.compressed_length,
                ))
            })?;
        let data = if start == end {
            Bytes::new()
        } else {
            dfs.read_file(
                self.segment_id,
                Options::default()
                    .with_type(FileType::RaftLogSegment)
                    .with_start_off(start)
                    .with_end_off(end),
            )
            .await?
        };
        Ok(data)
    }

    /// Verifies the compressed block checksum and materializes entries on the
    /// replay worker.
    pub(super) fn decode(&self, data: &[u8]) -> Result<Vec<Entry>> {
        if self.block.compressed_length == 0 {
            return Ok(Vec::new());
        }
        let entries = format::decode_region_block(data, self.compression_type, self.block.checksum)
            .map_err(|source| RaftLogBackupError::Decode {
                context: format!(
                    "segment data file {}, region {}",
                    self.segment_id, self.block.region_id
                ),
                source,
            })?;
        // Corrupt sparse blocks must not introduce out-of-range entries or
        // bypass metadata preprocessing through the ordinary class.
        if self.block.entry_type == BlockEntryType::Ordinary
            && (entries.iter().any(|entry| {
                entry.index < self.block.first_index
                    || entry.index > self.block.last_index
                    || needs_preprocess(entry)
            }) || entries
                .windows(2)
                .any(|pair| pair[0].index >= pair[1].index))
        {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "invalid ordinary block in file {}, region {}",
                self.segment_id, self.block.region_id,
            ))
            .into());
        }
        Ok(entries)
    }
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
        let downloader = SegmentDownloader::new(archive.dfs.clone(), &meta).unwrap();
        archive.dfs.get_runtime().block_on(async {
            let blocks = downloader.discover(meta.mut_regions(), 1).await.unwrap();
            for (region_meta, snapshot) in meta.regions.iter().zip(snapshots.iter().rev()) {
                assert_eq!(region_meta.get_state().get_initial_snapshot(), snapshot);
            }
            // Snapshot discovery selects descriptors without reading the log data.
            for id in 1..=snapshot_segment + 3 {
                assert_eq!(archive.read_bytes(RaftLogSegment, 100 + id), 0);
                if id > snapshot_segment {
                    assert_eq!(archive.read_bytes(RaftLogSegmentMeta, id), 0);
                }
            }
            futures::pin_mut!(blocks);
            let mut entries = Vec::new();
            while let Some(block) = blocks.try_next().await.unwrap() {
                assert_eq!(archive.read_bytes(RaftLogSegment, block.segment_id), 0);
                let data = block.download(archive.dfs.as_ref()).await.unwrap();
                entries.extend(block.decode(&data).unwrap());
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
        let downloader = SegmentDownloader::new(archive.dfs.clone(), &meta).unwrap();
        archive.dfs.get_runtime().block_on(async {
            let blocks = downloader.discover(meta.mut_regions(), 2).await.unwrap();
            futures::pin_mut!(blocks);
            assert!(blocks.try_next().await.unwrap().is_none());
        });
        assert_eq!(
            meta.regions[0].get_state().get_initial_snapshot(),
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
