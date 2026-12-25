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

use std::{cmp::Reverse, collections::HashSet, ops::RangeInclusive};

use bytes::Bytes;
use itertools::Itertools;
use kvengine::{
    ShardMeta,
    dfs::{Dfs, FileType, Options},
};
use kvproto::metapb;
use raft::eraftpb::Entry;
use rfenginepb::{
    InitialSnapshot, RaftLogSegmentBlockRef, RaftLogSegmentBlockRefEntryType as BlockEntryType,
    RegionMeta,
};
use rfstore::store::{needs_preprocess, peer_storage::decode_snap_data, raft_log_backup::format};

use super::decode_error_source;
use crate::error::{RaftLogBackupError, Result};

/// Replay inputs for one Region, excluding the export's dependency list.
pub(super) struct RegionSource {
    pub(super) region_id: u64,
    pub(super) target: u64,
    pub(super) logs: ContinuousLogBlocks,
    epoch_version: u64,
    start_key: Bytes,
    end_key: Bytes,
    snapshot: InitialSnapshot,
}

impl RegionSource {
    pub(super) fn new(mut meta: RegionMeta, logs: ContinuousLogBlocks) -> Self {
        let mut state = meta.take_state();
        Self {
            region_id: meta.region_id,
            target: state.replay_index(),
            logs,
            epoch_version: meta.epoch_version,
            start_key: meta.start_key,
            end_key: meta.end_key,
            snapshot: state.take_initial_snapshot(),
        }
    }

    pub(super) fn snapshot_index(&self) -> u64 {
        self.snapshot.index
    }

    /// Decode only when the Region is admitted to replay. Building all shard
    /// layouts during manifest resolution would retain them across downloads.
    pub(super) fn extract_snapshot(&self, store_id: u64) -> Result<(metapb::Region, ShardMeta)> {
        let (region, change_set) =
            decode_snap_data(self.snapshot.get_snapshot_data()).map_err(|source| {
                RaftLogBackupError::Decode {
                    context: format!("initial_snapshot for region {}", self.region_id),
                    source: decode_error_source(source),
                }
            })?;
        if self.region_id != region.id
            || self.epoch_version != region.get_region_epoch().version
            || self.start_key != region.get_start_key()
            || self.end_key != region.get_end_key()
        {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "region {} has mismatched backup metadata",
                self.region_id
            ))
            .into());
        }
        let mut meta = ShardMeta::new(store_id, &change_set);
        if meta.data_sequence != self.snapshot.index {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "region {} snapshot index {} differs from data sequence {}",
                self.region_id, self.snapshot.index, meta.data_sequence,
            ))
            .into());
        }
        // Initial snapshots are self-contained. Their source lineage is only needed
        // to reconstruct unflushed children and is outside this restore's input.
        meta.parent = None;
        Ok((region, meta))
    }
}

/// A continuous Raft index range certified by every requested block type
/// for one Region. Empty payloads still certify their descriptor's range.
#[derive(Default)]
pub(super) struct ContinuousLogBlocks {
    block_refs: Vec<BlockRef>,
}

impl ContinuousLogBlocks {
    /// Every group must certify the same interval, even if its block
    /// boundaries differ from those of the other groups.
    pub(super) fn of(
        block_refs: impl IntoIterator<Item = BlockRef>,
        required: HashSet<BlockEntryType>,
    ) -> Result<Self> {
        let mut groups = block_refs
            .into_iter()
            .into_group_map_by(|block_ref| block_ref.descriptor.entry_type);
        let mut result = Self::default();
        for kind in required {
            let group = groups.remove(&kind).unwrap_or_default();
            let selected = Self::verified(group, kind)?;
            if let Some(expected) = result.range() {
                let actual = selected.range().unwrap();
                if actual != expected {
                    return Err(RaftLogBackupError::IncompleteBackup(format!(
                        "Region {} has {kind:?} coverage {actual:?}, expected {expected:?}",
                        selected.block_refs[0].descriptor.region_id
                    ))
                    .into());
                }
            }
            result.block_refs.extend(selected.block_refs);
        }
        Ok(result)
    }

    /// Keeps whole blocks that extend coverage and rejects gaps.
    fn verified(mut group: Vec<BlockRef>, kind: BlockEntryType) -> Result<Self> {
        group.sort_unstable_by_key(|block_ref| {
            (
                *block_ref.log_range.start(),
                Reverse(*block_ref.log_range.end()),
            )
        });
        let mut selected = Vec::with_capacity(group.len());
        let mut block_refs = group.into_iter();
        let first = block_refs.next().ok_or_else(|| {
            RaftLogBackupError::IncompleteBackup(format!("missing {kind:?} blocks"))
        })?;
        let mut covered = *first.log_range.end();
        selected.push(first);
        for block_ref in block_refs {
            let end = *block_ref.log_range.end();
            if end <= covered {
                continue;
            }
            if *block_ref.log_range.start() > covered + 1 {
                return Err(RaftLogBackupError::IncompleteBackup(format!(
                    "Region {} has a gap in {kind:?} coverage after {covered}, next block starts at {}",
                    block_ref.descriptor.region_id, block_ref.log_range.start()
                ))
                .into());
            }
            covered = end;
            selected.push(block_ref);
        }
        Ok(Self {
            block_refs: selected,
        })
    }

    fn range(&self) -> Option<RangeInclusive<u64>> {
        Some(*self.block_refs.first()?.log_range.start()..=*self.block_refs.last()?.log_range.end())
    }

    /// Checks both inclusive bounds of the requested replay interval.
    pub(super) fn ensure_contains(&self, start: u64, end: u64) -> Result<()> {
        let range = self.range().ok_or_else(|| {
            RaftLogBackupError::IncompleteBackup(format!("missing blocks for {start}..={end}"))
        })?;
        if !range.contains(&start) || !range.contains(&end) {
            return Err(RaftLogBackupError::IncompleteBackup(format!(
                "Region {} covers {range:?}, expected {start}..={end}",
                self.block_refs[0].descriptor.region_id
            ))
            .into());
        }
        Ok(())
    }

    /// Yields whole blocks of the requested types that overlap [start, end].
    pub(super) fn blocks(
        &self,
        start: u64,
        end: u64,
        kinds: HashSet<BlockEntryType>,
    ) -> impl Iterator<Item = BlockRef> + '_ {
        self.block_refs
            .iter()
            .filter(move |block_ref| {
                kinds.contains(&block_ref.descriptor.entry_type) && block_ref.overlaps(start, end)
            })
            .cloned()
    }
}

/// A reference to a compressed block and the Raft indexes selected for replay.
#[derive(Clone)]
pub(super) struct BlockRef {
    pub(super) segment_id: u64,
    compression_type: u32,
    descriptor: RaftLogSegmentBlockRef,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    pub(super) log_range: RangeInclusive<u64>,
}

impl BlockRef {
    pub(super) fn new(
        segment_id: u64,
        compression_type: u32,
        descriptor: RaftLogSegmentBlockRef,
        log_range: RangeInclusive<u64>,
    ) -> Result<Self> {
        if descriptor.entry_type == BlockEntryType::Invalid {
            return Err(
                RaftLogBackupError::InvalidArchive("invalid block entry type".into()).into(),
            );
        }
        Ok(Self {
            segment_id,
            compression_type,
            descriptor,
            log_range,
        })
    }

    fn overlaps(&self, start: u64, end: u64) -> bool {
        start.max(*self.log_range.start()) <= end.min(*self.log_range.end())
    }

    pub(super) fn has_payload(&self, range: &RangeInclusive<u64>) -> bool {
        self.descriptor.compressed_length != 0
            && self.descriptor.last_payload_index >= *range.start()
            && self.descriptor.first_payload_index <= *range.end()
    }

    fn end_offset(&self) -> Result<u64> {
        // Corrupt archive offsets can overflow the end of the requested block.
        let start = self.descriptor.compressed_offset;
        start
            .checked_add(self.descriptor.compressed_length)
            .ok_or_else(|| {
                RaftLogBackupError::InvalidArchive(format!(
                    "data file {} block range overflows: offset {start}, length {}",
                    self.segment_id, self.descriptor.compressed_length,
                ))
            })
            .map_err(Into::into)
    }

    /// Reads, verifies and decodes the selected part of a tail block.
    pub(super) async fn read_entries(
        &self,
        dfs: &dyn Dfs,
        range: &RangeInclusive<u64>,
    ) -> Result<Vec<Entry>> {
        if !self.has_payload(range) {
            return Ok(Vec::new());
        }
        let data = dfs
            .read_file(
                self.segment_id,
                Options::default()
                    .with_type(FileType::RaftLogSegment)
                    .with_start_off(self.descriptor.compressed_offset)
                    .with_end_off(self.end_offset()?),
            )
            .await?;
        self.decode(&data, range)
    }

    fn decode(&self, data: &[u8], range: &RangeInclusive<u64>) -> Result<Vec<Entry>> {
        let mut entries =
            format::decode_region_block(data, self.compression_type, self.descriptor.checksum)
                .map_err(|source| RaftLogBackupError::Decode {
                    context: format!(
                        "segment data file {}, region {}",
                        self.segment_id, self.descriptor.region_id
                    ),
                    source,
                })?;
        // A corrupt block must not bypass preprocessing or introduce out-of-range
        // entries.
        let preprocess = self.descriptor.entry_type == BlockEntryType::Preprocess;
        if entries.iter().any(|entry| {
            entry.index < self.descriptor.first_index
                || entry.index > self.descriptor.last_index
                || needs_preprocess(entry) != preprocess
        }) || entries
            .windows(2)
            .any(|pair| pair[0].index >= pair[1].index)
        {
            return Err(RaftLogBackupError::InvalidArchive(format!(
                "invalid block in file {}, region {}",
                self.segment_id, self.descriptor.region_id,
            ))
            .into());
        }
        entries.retain(|entry| range.contains(&entry.index));
        Ok(entries)
    }
}

/// A first-pass block sharing the compressed buffer of its segment.
pub(super) struct CompressedBlock {
    pub(super) block_ref: BlockRef,
    bytes: Bytes,
}

impl CompressedBlock {
    pub(super) fn region_id(&self) -> u64 {
        self.block_ref.descriptor.region_id
    }

    pub(super) fn into_entries(self) -> Result<Vec<Entry>> {
        self.block_ref
            .decode(&self.bytes, &self.block_ref.log_range)
    }
}

/// Reads the preprocess prefix through the last selected payload in one
/// request. The writer places every preprocess block before the ordinary
/// blocks.
pub(super) async fn read_preprocess_batch(
    dfs: &dyn Dfs,
    segment_id: u64,
    block_refs: Vec<BlockRef>,
) -> Result<Vec<CompressedBlock>> {
    let mut end = 0;
    for block_ref in &block_refs {
        end = end.max(block_ref.end_offset()?);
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
    Ok(block_refs
        .into_iter()
        .map(|block_ref| {
            let start = block_ref.descriptor.compressed_offset as usize;
            let bytes =
                prefix.slice(start..start + block_ref.descriptor.compressed_length as usize);
            CompressedBlock { block_ref, bytes }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use kvengine::dfs::{
        EnumerateOptions,
        FileType::{RaftLogSegment, RaftLogSegmentMeta},
    };
    use rstest::rstest;

    use super::*;
    use crate::raft_log_backup::{
        ResolvedBackupMeta,
        stats::tests::{Archive, backup, initial_snapshot, region_backup, segment},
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
            let resolved = ResolvedBackupMeta::resolve(archive.dfs.as_ref(), meta, 2)
                .await
                .unwrap();
            assert_eq!(resolved.sources[0].snapshot, snapshots[1]);
            assert_eq!(resolved.sources[1].snapshot, snapshots[0]);
            // Discovery resolves the snapshots without reading any log payload.
            for id in 1..=snapshot_segment + 3 {
                assert_eq!(archive.read_bytes(RaftLogSegment, 100 + id), 0);
            }
            let mut entries = Vec::new();
            for region in resolved.sources {
                for block_ref in region.logs.blocks(6, 8, [BlockEntryType::Ordinary].into()) {
                    entries.extend(
                        block_ref
                            .read_entries(archive.dfs.as_ref(), &block_ref.log_range)
                            .await
                            .unwrap(),
                    );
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
    fn test_historical_restore_skips_corrupt_metadata_at_upper_bound() {
        let mut archive = Archive::new();
        archive.publish_region_logs(
            10,
            11,
            0,
            1,
            vec![Entry {
                index: 6,
                ..Default::default()
            }],
        );
        let mut meta = backup([region_backup(1, 5, &[]).replay_to(6)]);
        meta.segment_meta_id_upper_bound = 12;
        archive.file(RaftLogSegmentMeta, 12, Bytes::from_static(b"corrupt"));

        archive
            .dfs
            .get_runtime()
            .block_on(ResolvedBackupMeta::resolve(archive.dfs.as_ref(), meta, 2))
            .unwrap();
        assert_eq!(archive.read_bytes(RaftLogSegmentMeta, 12), 0);
    }

    #[test]
    fn test_complete_archived_snapshot_reads_only_its_selected_segment() {
        let mut archive = Archive::new();
        let snapshot = initial_snapshot(11, 2, 5, &[]);
        let mut metadata = segment(1, &[]);
        metadata.metadata.initial_snapshots.push(snapshot.clone());
        let size = archive.segment(metadata);
        archive.segment(segment(2, &[]));
        let meta = backup([region_backup(11, 5, &[]).in_segment(1, 0)]);
        let resolved = archive
            .dfs
            .get_runtime()
            .block_on(ResolvedBackupMeta::resolve(archive.dfs.as_ref(), meta, 1))
            .unwrap();
        assert!(resolved.sources[0].logs.range().is_none());
        assert_eq!(resolved.sources[0].snapshot, snapshot);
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
