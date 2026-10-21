// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::BTreeMap, future::Future, num::NonZeroUsize, ops::RangeInclusive, sync::Arc,
};

use bytes::Bytes;
use engine_traits::ListObjectContent;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, FileType, Options};
use raft::eraftpb::Entry;
use rfenginepb::{
    RaftEntrySegment, RaftEntrySegmentRegionBlock, RaftGroupBackupMeta, RegionExport,
};
use rfstore::store::raft_group_backup::format::{self, RAFT_ENTRY_SEGMENT_OBJECT_PREFIX};
use tikv_util::stream::try_merge_sorted;

use super::{segment_id_from_object_key, segment_trace::SegmentObjectTrace};
use crate::{
    error::{Error, RaftGroupBackupError, Result},
    restore_keyspace::ReportRestoreStepTrait,
};

const LIST_PAGE_SIZE: u32 = 1_000;

/// One inclusive replay range per Region. Gaps between backup ranges are
/// extremely rare; any exports in those gaps are retained.
pub(super) struct ReplayRanges(BTreeMap<u64, RangeInclusive<u64>>);

impl ReplayRanges {
    pub fn new(intervals: impl IntoIterator<Item = (u64, RangeInclusive<u64>)>) -> Self {
        let mut regions = BTreeMap::<u64, RangeInclusive<u64>>::new();
        for (region_id, interval) in intervals {
            regions
                .entry(region_id)
                .and_modify(|range| {
                    *range = (*range.start()).min(*interval.start())
                        ..=(*range.end()).max(*interval.end());
                })
                .or_insert(interval);
        }
        Self(regions)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Selects data files with any overlapping block, independently of export
    /// order and duplicate coverage.
    pub fn files<'a>(&'a self, segment: &'a RaftEntrySegment) -> impl Iterator<Item = u64> + 'a {
        segment
            .segment_data
            .iter()
            .flat_map(|data| data.data_files.iter())
            .filter(|file| {
                file.region_blocks
                    .iter()
                    .any(|block| self.overlap(block).is_some())
            })
            .map(|file| file.id)
    }

    fn overlap(&self, block: &RaftEntrySegmentRegionBlock) -> Option<RangeInclusive<u64>> {
        let range = self.0.get(&block.region_id)?;
        let start = (*range.start()).max(block.first_index);
        let end = (*range.end()).min(block.last_index);
        (start <= end).then_some(start..=end)
    }
}

pub(super) fn replay_interval(region: &RegionExport) -> Option<(u64, RangeInclusive<u64>)> {
    let state = region.get_state();
    let index = state.get_initial_snapshot().index;
    (index < state.exported_index).then(|| (region.region_id, index + 1..=state.exported_index))
}

/// Archive listing and segment metadata reads through one DFS backend.
pub struct BackupStorage<'a> {
    dfs: &'a dyn Dfs,
}

impl<'a> BackupStorage<'a> {
    /// Borrows the DFS backend used by this archive.
    pub fn new(dfs: &'a dyn Dfs) -> Self {
        Self { dfs }
    }

    /// Streams decoded segment metadata with at most `concurrency` concurrent
    /// DFS reads.
    /// Panics if `concurrency` cannot be converted to a nonzero `usize`.
    pub fn read_segment_metadata<C>(
        &self,
        concurrency: C,
    ) -> impl Stream<Item = Result<RaftEntrySegment>> + Send + '_
    where
        C: TryInto<NonZeroUsize>,
        C::Error: std::fmt::Debug,
    {
        let concurrency = concurrency
            .try_into()
            .expect("metadata concurrency must be a nonzero usize");
        self.read_segment_metadata_with_size(concurrency)
            .map_ok(|(segment, _)| segment)
    }

    pub(super) fn read_segment_metadata_with_size(
        &self,
        concurrency: NonZeroUsize,
    ) -> impl Stream<Item = Result<(RaftEntrySegment, u64)>> + Send + '_ {
        self.list_segment_objects()
            .map_ok(move |object| async move {
                let segment_id = segment_id_from_object_key(&object.key)?;
                let size = object.size;
                let data = self
                    .dfs
                    .read_file(
                        segment_id,
                        Options::default().with_type(FileType::RaftLogSegment),
                    )
                    .await?;
                let segment = format::decode_segment(&data).map_err(|source| {
                    RaftGroupBackupError::Decode {
                        context: format!("segment {segment_id}"),
                        source,
                    }
                })?;
                Ok((segment, size))
            })
            .try_buffer_unordered(concurrency.get())
    }

    /// Streams objects from all hash partitions in ascending segment ID order.
    pub(super) fn list_segment_objects(
        &self,
    ) -> impl Stream<Item = Result<ListObjectContent>> + Send + '_ {
        let suffix = format!(".{}", FileType::RaftLogSegment.suffix());
        let partitions = (u8::MIN..=u8::MAX).map(move |partition| {
            let prefix = format!("{RAFT_ENTRY_SEGMENT_OBJECT_PREFIX}{partition:02x}/");
            let suffix = suffix.clone();
            self.list_objects(prefix)
                .try_filter(move |object| futures::future::ready(object.key.ends_with(&suffix)))
                .and_then(|object| {
                    futures::future::ready(
                        segment_id_from_object_key(&object.key).map(|id| (id, object)),
                    )
                })
        });
        try_merge_sorted(partitions, |(id, _)| *id).map_ok(|(_, object)| object)
    }

    pub(super) fn list_objects<'s>(
        &'s self,
        prefix: impl Into<String>,
    ) -> impl Stream<Item = Result<ListObjectContent>> + Send + 's {
        stream::try_unfold(
            (Some(String::new()), prefix.into()),
            move |(cursor, prefix)| async move {
                let Some(cursor) = cursor else {
                    return Ok::<_, Error>(None);
                };
                let (objects, _, next) = self
                    .dfs
                    .list(&cursor, Some(&prefix), Some(LIST_PAGE_SIZE))
                    .await?;
                Ok(Some((
                    stream::iter(objects.into_iter().map(Ok::<_, Error>)),
                    (next, prefix),
                )))
            },
        )
        .try_flatten()
    }
}

/// Segment source and Region selection shared by listing and file downloads.
/// The caller owns download futures and controls admission to replay.
pub struct SegmentDownloader {
    dfs: Arc<dyn Dfs>,
    cluster_id: u64,
    region_logs: ReplayRanges,
    reporter: Arc<dyn ReportRestoreStepTrait>,
}

/// Deferred Region inputs from one downloaded file. Retaining the batch keeps
/// its source traces alive until every input has finished applying.
pub struct ReplayBatch {
    inputs: Vec<ReplayInput>,
    _trace: SegmentObjectTrace,
    _segment_trace: Arc<SegmentObjectTrace>,
}

impl ReplayBatch {
    /// Groups downloaded inputs with their file and segment lifetimes.
    pub(super) fn new(
        inputs: Vec<ReplayInput>,
        trace: SegmentObjectTrace,
        segment_trace: Arc<SegmentObjectTrace>,
    ) -> Self {
        Self {
            inputs,
            _trace: trace,
            _segment_trace: segment_trace,
        }
    }

    /// Identifies inputs before submission, without decoding their entries.
    pub(super) fn regions(&self) -> impl Iterator<Item = u64> + '_ {
        self.inputs.iter().map(|input| input.region_id)
    }

    /// Transfers inputs to Region queues while keeping their source lifetimes
    /// in this batch. The returned iterator owns its inputs and borrows no
    /// state.
    pub(super) fn take_inputs(
        &mut self,
    ) -> impl ExactSizeIterator<Item = (u64, ReplayInput)> + use<> {
        std::mem::take(&mut self.inputs)
            .into_iter()
            .map(|input| (input.region_id, input))
    }
}

/// Deferred entries for one Region; archive representation stays in the source.
pub(super) struct ReplayInput {
    pub data: Bytes,
    pub region_id: u64,
    pub file_id: u64,
    pub compression_type: u32,
}

impl ReplayInput {
    /// Materializes Raft entries on the replay worker.
    pub(super) fn decode(self) -> Result<Vec<Entry>> {
        format::decode_region_block(&self.data, self.compression_type).map_err(|source| {
            RaftGroupBackupError::Decode {
                context: format!(
                    "segment data file {}, region {}",
                    self.file_id, self.region_id
                ),
                source,
            }
            .into()
        })
    }
}

impl SegmentDownloader {
    /// Captures each Region's remaining inclusive Raft index range without I/O.
    /// Complete snapshots require no archive reads.
    pub fn new(
        dfs: Arc<dyn Dfs>,
        meta: &RaftGroupBackupMeta,
        reporter: Arc<dyn ReportRestoreStepTrait>,
    ) -> Self {
        Self {
            dfs,
            cluster_id: meta.cluster_id,
            region_logs: ReplayRanges::new(meta.regions.iter().filter_map(replay_interval)),
            reporter,
        }
    }

    /// Lists all segment IDs. Region selection uses their Raft index
    /// ranges, independently of publication order. Complete snapshots skip
    /// listing.
    pub async fn list_segments(&self) -> Result<Vec<u64>> {
        if self.region_logs.0.is_empty() {
            return Ok(Vec::new());
        }
        let storage = BackupStorage::new(self.dfs.as_ref());
        storage
            .list_segment_objects()
            .and_then(|object| futures::future::ready(segment_id_from_object_key(&object.key)))
            .try_collect()
            .await
    }

    /// Selects blocks by Raft index and yields lazy range-download futures.
    /// The caller controls data download admission.
    pub fn read_blocks<'a>(
        &'a self,
        segment_ids: Vec<u64>,
        metadata_concurrency: usize,
    ) -> impl Stream<Item = Result<impl Future<Output = Result<ReplayBatch>> + Send + 'a>> + Send + 'a
    {
        self.reporter
            .start_replay_segments(segment_ids.len() as u64);
        let segments = stream::iter(segment_ids)
            .map(|segment_id| self.read_segment(segment_id))
            .buffered(metadata_concurrency.max(1));
        let files = segments
            .map(move |segment| {
                let files = self.select_blocks(segment?);
                Ok::<_, Error>(stream::iter(files.into_iter().map(Ok::<_, Error>)))
            })
            .try_flatten();
        // Very rarely, missed export-state gossip across leader changes leaves
        // peers with different initial snapshots. A backup using snapshot 100
        // can encounter 121..130 before 101..140 in segment order. Defer only
        // blocks beyond such a hole instead of collecting and sorting metadata.
        let orders = self
            .region_logs
            .0
            .iter()
            .map(|(&id, range)| (id, RegionReadOrder::new(range.start() - 1)))
            .collect();
        order_blocks(files, orders).map_ok(move |file| self.read_block(file))
    }

    /// Reads metadata without selecting Regions or starting data-file
    /// downloads.
    async fn read_segment(&self, segment_id: u64) -> Result<DownloadedSegment> {
        let trace = Arc::new(SegmentObjectTrace::segment(
            self.cluster_id,
            segment_id,
            self.reporter.clone(),
        ));
        let data = self
            .dfs
            .read_file(
                segment_id,
                Options::default().with_type(FileType::RaftLogSegment),
            )
            .await?;
        trace.download_finished(data.len());
        let segment =
            format::decode_segment(&data).map_err(|source| RaftGroupBackupError::Decode {
                context: format!("segment {segment_id}"),
                source,
            })?;
        Ok(DownloadedSegment {
            metadata: segment,
            trace,
        })
    }

    /// Selects only compressed blocks overlapping a Region's replay interval.
    fn select_blocks(&self, segment: DownloadedSegment) -> Vec<BlockRead> {
        let DownloadedSegment { metadata, trace } = segment;
        let mut selected = Vec::new();
        for file in metadata
            .segment_data
            .into_vec()
            .into_iter()
            .flat_map(|data| data.data_files.into_vec())
        {
            for block in file.region_blocks.into_vec() {
                let Some(log_range) = self.region_logs.overlap(&block) else {
                    continue;
                };
                selected.push(BlockRead {
                    file_id: file.id,
                    compression_type: file.compression_type,
                    block,
                    log_range,
                    trace: trace.clone(),
                });
            }
        }
        selected
    }

    async fn read_block(&self, read: BlockRead) -> Result<ReplayBatch> {
        let start = read.block.compressed_offset;
        let end = start
            .checked_add(read.block.compressed_length)
            .ok_or_else(|| {
                RaftGroupBackupError::InvalidArchive(format!(
                    "data file {} block range overflows: offset {start}, length {}",
                    read.file_id, read.block.compressed_length,
                ))
            })?;
        let trace = SegmentObjectTrace::data_file(&read.trace, read.file_id, &read.block);
        let data = self
            .dfs
            .read_file(
                read.file_id,
                Options::default()
                    .with_type(FileType::RaftLogSegmentData)
                    .with_start_off(start)
                    .with_end_off(end),
            )
            .await?;
        trace.download_finished(data.len());
        let input = ReplayInput {
            data,
            region_id: read.block.region_id,
            file_id: read.file_id,
            compression_type: read.compression_type,
        };
        Ok(ReplayBatch::new(vec![input], trace, read.trace))
    }
}

/// Validated segment metadata and its download trace.
struct DownloadedSegment {
    metadata: RaftEntrySegment,
    trace: Arc<SegmentObjectTrace>,
}

/// One selected compressed block and its range request.
struct BlockRead {
    file_id: u64,
    compression_type: u32,
    block: RaftEntrySegmentRegionBlock,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    log_range: RangeInclusive<u64>,
    trace: Arc<SegmentObjectTrace>,
}

/// Tracks contiguous ranges admitted to download for one Region. Only metadata
/// beyond a missing prefix is retained; replay still validates the entries.
struct RegionReadOrder {
    covered_index: u64,
    // No pending range contains another, so both starts and ends increase.
    pending: BTreeMap<u64, BlockRead>,
}

impl RegionReadOrder {
    fn new(covered_index: u64) -> Self {
        Self {
            covered_index,
            pending: BTreeMap::new(),
        }
    }

    /// Admits a contiguous block, skips covered input, or defers a gap.
    fn admit(&mut self, read: BlockRead) -> Option<BlockRead> {
        if *read.log_range.end() <= self.covered_index {
            return None;
        }
        if *read.log_range.start() > self.covered_index + 1 {
            self.defer(read);
            return None;
        }
        self.advance(*read.log_range.end());
        Some(read)
    }

    /// Keeps only ranges that extend the pending coverage.
    fn defer(&mut self, read: BlockRead) {
        let start = *read.log_range.start();
        let end = *read.log_range.end();
        if self
            .pending
            .range(..=start)
            .next_back()
            .is_some_and(|(_, previous)| *previous.log_range.end() >= end)
        {
            return;
        }
        while let Some((&covered_start, previous)) = self.pending.range(start..).next() {
            if *previous.log_range.end() > end {
                break;
            }
            self.pending.remove(&covered_start);
        }
        self.pending.insert(start, read);
    }

    /// Chooses the furthest-reaching range whose missing prefix is covered.
    fn next_pending(&mut self) -> Option<BlockRead> {
        let next_index = self.covered_index.checked_add(1)?;
        let (&start, _) = self.pending.range(..=next_index).next_back()?;
        let read = self.pending.remove(&start).unwrap();
        self.advance(*read.log_range.end());
        Some(read)
    }

    /// Extends the contiguous prefix and releases covered waiting ranges.
    fn advance(&mut self, index: u64) {
        self.covered_index = index;
        while let Some(entry) = self.pending.first_entry() {
            if *entry.get().log_range.end() > index {
                return;
            }
            entry.remove();
        }
    }

    /// At metadata EOF, deferred input proves that a prefix is still missing.
    /// The full restore adapter separately checks for a missing final tail.
    fn check_pending(&self, region_id: u64) -> Result<()> {
        let Some((&first_index, _)) = self.pending.first_key_value() else {
            return Ok(());
        };
        Err(RaftGroupBackupError::IncompleteBackup(format!(
            "Region {region_id} has an index hole: expected {}, next block starts at {first_index}",
            self.covered_index + 1,
        ))
        .into())
    }
}

/// Streams independent Regions without making a gap in one stall the others.
fn order_blocks<'a>(
    files: impl Stream<Item = Result<BlockRead>> + Send + 'a,
    mut regions: BTreeMap<u64, RegionReadOrder>,
) -> impl Stream<Item = Result<BlockRead>> + Send + 'a {
    async_stream::try_stream! {
        futures::pin_mut!(files);
        while let Some(file) = files.try_next().await? {
            let order = regions.get_mut(&file.block.region_id).unwrap();
            if let Some(file) = order.admit(file) {
                yield file;
            }
            while let Some(file) = order.next_pending() {
                yield file;
            }
        }
        for (region_id, order) in regions {
            order.check_pending(region_id)?;
        }
    }
}

#[cfg(test)]
pub(super) mod test_util {
    use std::ops::RangeInclusive;

    use bytes::Bytes;
    use kvengine::dfs::{Dfs, FileType, Options};
    use rfenginepb::{
        RaftEntrySegment, RaftEntrySegmentData, RaftEntrySegmentDataFile,
        RaftEntrySegmentRegionBlock,
    };
    use rfstore::store::raft_group_backup::format;

    pub fn segment(id: u64, files: &[(u64, u64, RangeInclusive<u64>)]) -> RaftEntrySegment {
        let mut segment = RaftEntrySegment::default();
        segment.segment_id = id;
        segment.cluster_id = 7;
        let mut data = RaftEntrySegmentData::default();
        for (file_id, region_id, range) in files {
            data.data_files.push(RaftEntrySegmentDataFile {
                id: *file_id,
                region_blocks: vec![RaftEntrySegmentRegionBlock {
                    region_id: *region_id,
                    first_index: *range.start(),
                    last_index: *range.end(),
                    ..Default::default()
                }]
                .into(),
                ..Default::default()
            });
        }
        segment.segment_data.push(data);
        segment
    }

    pub async fn put_object(dfs: &dyn Dfs, key: String, data: Bytes) -> u64 {
        let size = data.len() as u64;
        dfs.put_object(key.clone(), data, key).await.unwrap();
        size
    }

    pub async fn put_segment(dfs: &dyn Dfs, metadata: RaftEntrySegment) -> u64 {
        let id = metadata.segment_id;
        let data = format::encode_segment(metadata).unwrap();
        let size = data.len() as u64;
        dfs.create(
            id,
            data,
            Options::default().with_type(FileType::RaftLogSegment),
        )
        .await
        .unwrap();
        size
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use bytes::Bytes;
    use kvengine::dfs::{FileType::RaftLogSegment, new_dfs_from_config};
    use test_cloud_server::oss::prepare_dfs;

    use super::{
        test_util::{put_object, put_segment, segment},
        *,
    };

    #[test]
    fn test_metadata_source_reads_each_segment_once_and_skips_other_objects() {
        let (_path, oss, config) = prepare_dfs("reference-metadata");
        let dfs = new_dfs_from_config(config);
        dfs.get_runtime().block_on(async {
            let dfs = dfs.as_ref();
            let metadata_bytes = put_segment(dfs, segment(1, &[(101, 1, 11..=15)])).await
                + put_segment(dfs, segment(2, &[(102, 1, 16..=20)])).await;
            let key = format!("{}/raft_log/segments/00/ignored.other", dfs.get_prefix());
            put_object(dfs, key, Bytes::from_static(b"ignored")).await;

            let storage = BackupStorage::new(dfs);
            let segment_ids = storage
                .read_segment_metadata(2)
                .map_ok(|metadata| metadata.segment_id)
                .try_collect::<HashSet<_>>()
                .await
                .unwrap();

            assert_eq!(segment_ids, HashSet::from([1, 2]));
            assert_eq!(
                oss.read_bytes_stats_for_path("/raft_log/segments/") as u64,
                metadata_bytes
            );
            assert_eq!(oss.read_bytes_stats_for_path("/raft_log/segment_data/"), 0);
        });
    }

    #[test]
    fn test_segment_listing_merges_partitions_across_pages() {
        let (path, _oss, config) = prepare_dfs("partitioned-segments");
        let object_root = path.path().join("oss").join(&config.s3_bucket);
        let dfs = new_dfs_from_config(config);

        // Fill one partition past a page, with interleaved IDs in other
        // partitions. Most partitions stay empty.
        let key = dfs.file_key(0, RaftLogSegment);
        let partition_prefix = key.rsplit_once('/').unwrap().0;
        let mut expected = vec![u64::MAX];
        let mut in_partition = 0;
        for id in 0.. {
            let key = dfs.file_key(id, RaftLogSegment);
            let belongs = key.starts_with(partition_prefix);
            if belongs || id < 16 {
                expected.push(id);
            }
            in_partition += u32::from(belongs);
            if in_partition > LIST_PAGE_SIZE {
                break;
            }
        }
        for id in &expected {
            let path = object_root.join(dfs.file_key(*id, RaftLogSegment));
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, []).unwrap();
        }
        expected.sort_unstable();

        dfs.get_runtime().block_on(async {
            let storage = BackupStorage::new(dfs.as_ref());
            let actual: Vec<_> = storage
                .list_segment_objects()
                .map_ok(|object| segment_id_from_object_key(&object.key).unwrap())
                .try_collect()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        });
    }

    #[test]
    fn test_metadata_source_propagates_corruption() {
        let (_path, _oss, config) = prepare_dfs("invalid-reference-metadata");
        let dfs = new_dfs_from_config(config);
        dfs.get_runtime().block_on(async {
            let dfs = dfs.as_ref();
            let storage = BackupStorage::new(dfs);
            dfs.create(
                1,
                Bytes::from_static(b"corrupt metadata"),
                Options::default().with_type(RaftLogSegment),
            )
            .await
            .unwrap();

            let error = storage
                .read_segment_metadata(NonZeroUsize::MIN)
                .try_collect::<Vec<_>>()
                .await
                .unwrap_err();

            assert!(error.to_string().contains("segment 1"), "{error}");
        });
    }
}
