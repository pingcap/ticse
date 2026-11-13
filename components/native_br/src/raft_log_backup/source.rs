// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeMap, num::NonZeroUsize, ops::RangeInclusive, sync::Arc};

use bytes::Bytes;
use engine_traits::ListObjectContent;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, FileType, Options};
use raft::eraftpb::Entry;
use rfenginepb::{RaftLogBackupMeta, RaftLogSegmentBlockRef, RegionMeta};
use rfstore::store::{
    needs_preprocess,
    raft_log_backup::format::{self, SegmentMeta},
};

use super::segment_trace::SegmentObjectTrace;
use crate::{
    error::{Error, RaftLogBackupError, Result},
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

    /// Selects data files with any overlapping block, independently of
    /// export order and duplicate coverage.
    pub fn files<'a>(&'a self, segment: &'a SegmentMeta) -> impl Iterator<Item = u64> + 'a {
        segment
            .metadata
            .segment_refs
            .iter()
            .filter(|file| {
                file.block_refs
                    .iter()
                    .any(|block| self.overlap(block).is_some())
            })
            .map(|file| file.segment_id)
    }

    fn overlap(&self, block: &RaftLogSegmentBlockRef) -> Option<RangeInclusive<u64>> {
        let range = self.0.get(&block.region_id)?;
        let start = (*range.start()).max(block.first_index);
        let end = (*range.end()).min(block.last_index);
        (start <= end).then_some(start..=end)
    }
}

pub(super) fn replay_interval(region: &RegionMeta) -> Option<(u64, RangeInclusive<u64>)> {
    let state = region.get_state();
    let index = state.get_initial_snapshot().index;
    (index < state.exported_index).then(|| (region.region_id, index + 1..=state.exported_index))
}

/// Archive listing and segment metadata reads extending a DFS backend.
pub trait BackupStorageExt: Dfs {
    /// Streams decoded segment metadata with at most `concurrency` concurrent
    /// DFS reads.
    /// Panics if `concurrency` cannot be converted to a nonzero `usize`.
    fn read_segment_metadata<C>(
        &self,
        concurrency: C,
    ) -> impl Stream<Item = Result<SegmentMeta>> + Send + '_
    where
        C: TryInto<NonZeroUsize>,
        C::Error: std::fmt::Debug;

    /// Streams objects under `prefix` using paginated DFS listing.
    fn stream_objects<'s>(
        &'s self,
        prefix: impl Into<String>,
    ) -> impl Stream<Item = Result<ListObjectContent>> + Send + 's;
}

impl<T: Dfs + ?Sized> BackupStorageExt for T {
    fn read_segment_metadata<C>(
        &self,
        concurrency: C,
    ) -> impl Stream<Item = Result<SegmentMeta>> + Send + '_
    where
        C: TryInto<NonZeroUsize>,
        C::Error: std::fmt::Debug,
    {
        let concurrency = concurrency
            .try_into()
            .expect("metadata concurrency must be a nonzero usize");
        self.enumerate(FileType::RaftLogSegmentMeta)
            .err_into::<Error>()
            .map_ok(move |segment_meta_id| async move {
                SegmentMeta::read(self, segment_meta_id)
                    .await
                    .map_err(|source| {
                        super::archive_read_error(format!("segment {segment_meta_id}"), source)
                    })
            })
            .try_buffer_unordered(concurrency.get())
    }

    fn stream_objects<'s>(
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

/// Segment metadata source and Region selection shared by listing and file
/// downloads. The caller owns download futures and controls admission to
/// replay.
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
        self.inputs.iter().map(|input| input.block.region_id)
    }

    /// Transfers inputs to Region queues while keeping their source lifetimes
    /// in this batch. The returned iterator owns its inputs and borrows no
    /// state.
    pub(super) fn take_inputs(
        &mut self,
    ) -> impl ExactSizeIterator<Item = (u64, ReplayInput)> + use<> {
        std::mem::take(&mut self.inputs)
            .into_iter()
            .map(|input| (input.block.region_id, input))
    }
}

/// Deferred entries for one Region; archive representation stays in the source.
pub(super) struct ReplayInput {
    pub data: Bytes,
    pub segment_id: u64,
    pub compression_type: u32,
    pub block: RaftLogSegmentBlockRef,
}

impl ReplayInput {
    /// Materializes Raft entries on the replay worker.
    pub(super) fn decode(self) -> Result<Vec<Entry>> {
        if self.block.compressed_length == 0 {
            return Ok(Vec::new());
        }
        let entries =
            format::decode_region_block(&self.data, self.compression_type).map_err(|source| {
                RaftLogBackupError::Decode {
                    context: format!(
                        "segment data file {}, region {}",
                        self.segment_id, self.block.region_id
                    ),
                    source,
                }
            })?;
        // Corrupt sparse blocks must not introduce out-of-range entries or
        // bypass metadata preprocessing through the ordinary class.
        if self.block.entry_type == format::ENTRY_TYPE_ORDINARY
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

impl SegmentDownloader {
    /// Captures each Region's remaining inclusive Raft index range without I/O.
    /// Complete snapshots require no log discovery.
    pub fn new(
        dfs: Arc<dyn Dfs>,
        meta: &RaftLogBackupMeta,
        reporter: Arc<dyn ReportRestoreStepTrait>,
    ) -> Self {
        Self {
            dfs,
            cluster_id: meta.cluster_id,
            region_logs: ReplayRanges::new(meta.regions.iter().filter_map(replay_interval)),
            reporter,
        }
    }

    /// Materializes snapshot references while selecting replay blocks from the
    /// same metadata stream. Only block descriptors are retained before all
    /// snapshots are ready. The returned stream continues discovery and yields
    /// ordered block descriptors for download admission after snapshot loading.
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
        let segment_meta_ids = if self.region_logs.is_empty() {
            snapshots.keys().copied().collect()
        } else {
            self.dfs
                .enumerate(FileType::RaftLogSegmentMeta)
                .err_into::<Error>()
                .try_collect()
                .await?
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
            if let Some(indexes) = snapshots.remove(&segment.metadata.segment_meta_id) {
                for index in indexes {
                    let snapshot = segment
                        .metadata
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
        Ok(self.ordered_blocks(selected, segments))
    }

    fn read_segment_metas(
        &self,
        segment_meta_ids: Vec<u64>,
        metadata_concurrency: usize,
    ) -> impl Stream<Item = Result<DownloadedSegmentMeta>> + Send + '_ {
        self.reporter
            .start_replay_segment_metas(segment_meta_ids.len() as u64);
        stream::iter(segment_meta_ids)
            .map(|segment_meta_id| self.read_segment_meta(segment_meta_id))
            .buffered(metadata_concurrency.max(1))
    }

    fn ordered_blocks<'a>(
        &'a self,
        selected: Vec<BlockRead>,
        segments: impl Stream<Item = Result<DownloadedSegmentMeta>> + Send + 'a,
    ) -> impl Stream<Item = Result<BlockRead>> + Send + 'a {
        let remaining = segments
            .map(move |segment| {
                let blocks = self.select_blocks(segment?);
                Ok::<_, Error>(stream::iter(blocks.into_iter().map(Ok::<_, Error>)))
            })
            .try_flatten();
        let blocks = stream::iter(selected.into_iter().map(Ok)).chain(remaining);
        // In-flight publications across leader changes can use different
        // initial snapshots. A backup using snapshot 100
        // can encounter 121..130 before 101..140 in segment order. Defer only
        // blocks beyond such a hole instead of collecting and sorting metadata.
        let orders = self
            .region_logs
            .0
            .iter()
            .map(|(&id, range)| (id, RegionReadOrder::new(range.start() - 1)))
            .collect();
        order_blocks(blocks, orders, true)
    }

    /// Reads metadata without selecting Regions or starting data-file
    /// downloads.
    async fn read_segment_meta(&self, segment_meta_id: u64) -> Result<DownloadedSegmentMeta> {
        let trace = Arc::new(SegmentObjectTrace::segment_meta(
            self.cluster_id,
            segment_meta_id,
            self.reporter.clone(),
        ));
        let segment = SegmentMeta::read(self.dfs.as_ref(), segment_meta_id)
            .await
            .map_err(|source| {
                super::archive_read_error(format!("segment {segment_meta_id}"), source)
            })?;
        trace.download_finished(segment.size);
        Ok(DownloadedSegmentMeta {
            metadata: segment,
            trace,
        })
    }

    /// Selects only compressed blocks overlapping a Region's replay interval.
    fn select_blocks(&self, segment: DownloadedSegmentMeta) -> Vec<BlockRead> {
        let DownloadedSegmentMeta { metadata, trace } = segment;
        let mut selected = Vec::new();
        for file in metadata.metadata.segment_refs.into_vec() {
            for mut block in file.block_refs.into_vec() {
                let Some(log_range) = self.region_logs.overlap(&block) else {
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
                    trace: trace.clone(),
                });
            }
        }
        selected
    }
}

/// Validated segment metadata and its download trace.
struct DownloadedSegmentMeta {
    metadata: SegmentMeta,
    trace: Arc<SegmentObjectTrace>,
}

/// One selected compressed block and its range request. Retaining the
/// descriptor keeps its segment trace alive until download admission.
pub struct BlockRead {
    segment_id: u64,
    compression_type: u32,
    block: RaftLogSegmentBlockRef,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    log_range: RangeInclusive<u64>,
    trace: Arc<SegmentObjectTrace>,
}

impl BlockRead {
    pub(super) fn entry_type(&self) -> u32 {
        self.block.entry_type
    }

    /// Downloads this block's compressed bytes from its archive's DFS for
    /// worker-side decoding. The caller controls download polling and replay
    /// admission.
    pub async fn download(self, dfs: &dyn Dfs) -> Result<ReplayBatch> {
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
        let trace = SegmentObjectTrace::segment_block(&self.trace, self.segment_id, &self.block);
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
        trace.download_finished(data.len());
        let input = ReplayInput {
            data,
            segment_id: self.segment_id,
            compression_type: self.compression_type,
            block: self.block,
        };
        Ok(ReplayBatch::new(vec![input], trace, self.trace))
    }
}

/// Selects the uncovered ordinary tail with the same overlap and duplicate
/// rules as preprocessing. Payloads covered by the persisted index need no
/// read.
pub(super) fn order_tail_blocks(
    mut blocks: Vec<BlockRead>,
    indexes: Vec<(u64, u64)>,
) -> impl Stream<Item = Result<BlockRead>> + Send {
    let orders: BTreeMap<_, _> = indexes
        .into_iter()
        .map(|(id, index)| (id, RegionReadOrder::new(index)))
        .collect();
    for read in &mut blocks {
        if read.block.last_payload_index <= orders[&read.block.region_id].covered_index {
            read.block.compressed_length = 0;
        }
    }
    order_blocks(stream::iter(blocks.into_iter().map(Ok)), orders, false)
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
        Err(RaftLogBackupError::IncompleteBackup(format!(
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
    preprocessing: bool,
) -> impl Stream<Item = Result<BlockRead>> + Send + 'a {
    async_stream::try_stream! {
        futures::pin_mut!(files);
        while let Some(file) = files.try_next().await? {
            if !matches!(file.block.entry_type, format::ENTRY_TYPE_PREPROCESS | format::ENTRY_TYPE_ORDINARY) {
                Err(RaftLogBackupError::InvalidArchive(format!(
                    "unknown block entry type {}", file.block.entry_type,
                )))?;
            }
            // Ordinary blocks are selected after preprocessing determines each
            // Region's tail; only the preprocessing directory certifies coverage.
            if preprocessing && file.block.entry_type == format::ENTRY_TYPE_ORDINARY {
                yield file;
                continue;
            }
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
mod tests {
    use kvengine::dfs::FileType::{RaftLogSegment, RaftLogSegmentMeta};
    use rstest::rstest;

    use super::*;
    use crate::raft_log_backup::{
        stats::tests::{Archive, backup, initial_snapshot, region_backup, segment},
        testing::{NoopReporter, metadata::RegionBackup},
    };

    #[rstest]
    #[case::unspecified(0)]
    #[case::unknown(3)]
    fn test_discovery_rejects_invalid_block_class(#[case] entry_type: u32) {
        let mut archive = Archive::new();
        let mut metadata = segment(1, &[(42, 11, 6..=6)]);
        metadata.metadata.segment_refs[0].block_refs[0].entry_type = entry_type;
        archive.segment(metadata);
        let mut meta = backup([region_backup(11, 5, &[]).replay_to(6)]);
        let downloader = SegmentDownloader::new(archive.dfs.clone(), &meta, Arc::new(NoopReporter));
        archive.dfs.get_runtime().block_on(async {
            let blocks = downloader.discover(meta.mut_regions(), 1).await.unwrap();
            let error = blocks
                .try_collect::<Vec<_>>()
                .await
                .err()
                .expect("invalid block class must fail");
            assert!(error.to_string().contains("unknown block entry type"));
        });
    }

    #[test]
    fn test_tail_skips_payload_covered_by_flush_in_same_publication() {
        let mut archive = Archive::new();
        let mut writer = format::SegmentWriter::new(rfengine::CompressionType::Lz4Compression);
        let entries = (6..=8)
            .map(|index| {
                let mut entry = Entry {
                    index,
                    term: 1,
                    ..Default::default()
                };
                if index == 8 {
                    entry.context = rfstore::store::peer::ProposalContext::PRE_PROCESS
                        .to_vec()
                        .into();
                }
                entry
            })
            .collect();
        writer.append(11, entries).unwrap();
        let (_, mut file) = writer.finish(0);
        file.segment_id = 42;
        let mut metadata = segment(1, &[]);
        metadata.metadata.segment_refs.push(file);
        archive.segment(metadata);
        let mut meta = backup([region_backup(11, 5, &[]).replay_to(8)]);
        let downloader = SegmentDownloader::new(archive.dfs.clone(), &meta, Arc::new(NoopReporter));
        archive.dfs.get_runtime().block_on(async {
            let blocks: Vec<_> = downloader
                .discover(meta.mut_regions(), 1)
                .await
                .unwrap()
                .try_filter(|read| {
                    futures::future::ready(read.entry_type() == format::ENTRY_TYPE_ORDINARY)
                })
                .try_collect()
                .await
                .unwrap();
            assert_eq!(blocks.len(), 1);
            let tail = order_tail_blocks(blocks, vec![(11, 7)]);
            futures::pin_mut!(tail);
            let read = tail.try_next().await.unwrap().unwrap();
            // The data object is absent: index 8 still establishes coverage
            // without downloading the already-flushed ordinary indexes 6..7.
            let mut batch = read.download(archive.dfs.as_ref()).await.unwrap();
            let (_, input) = batch.take_inputs().next().unwrap();
            assert!(input.decode().unwrap().is_empty());
            assert!(tail.try_next().await.unwrap().is_none());
        });
    }

    #[rstest]
    #[case::snapshot_first(1)]
    #[case::snapshot_middle(2)]
    #[case::snapshot_last(3)]
    fn test_discovery_reads_metadata_once_across_snapshot_and_log_loading(
        #[case] snapshot_segment: u64,
    ) {
        let mut archive = Archive::new();
        let snapshots = [
            initial_snapshot(22, 2, 5, &[]),
            initial_snapshot(11, 2, 5, &[]),
        ];
        let mut sizes = Vec::new();
        for id in 1..=3 {
            let mut writer = format::SegmentWriter::new(rfengine::CompressionType::Lz4Compression);
            writer
                .append(
                    11,
                    vec![Entry {
                        index: 5 + id,
                        ..Default::default()
                    }],
                )
                .unwrap();
            let (bytes, mut file) = writer.finish(0);
            file.segment_id = 100 + id;
            archive.file(RaftLogSegment, file.segment_id, bytes);
            let mut metadata = segment(id, &[]);
            metadata.metadata.segment_refs.push(file);
            if id == snapshot_segment {
                metadata.metadata.initial_snapshots = snapshots.to_vec().into();
            }
            sizes.push(archive.segment(metadata));
        }
        let mut meta = backup([
            region_backup(11, 5, &[])
                .replay_to(8)
                .in_segment(snapshot_segment, 1),
            region_backup(22, 5, &[]).in_segment(snapshot_segment, 0),
        ]);
        let downloader = SegmentDownloader::new(archive.dfs.clone(), &meta, Arc::new(NoopReporter));
        archive.dfs.get_runtime().block_on(async {
            let blocks = downloader.discover(meta.mut_regions(), 1).await.unwrap();
            for (region_meta, snapshot) in meta.regions.iter().zip(snapshots.iter().rev()) {
                assert_eq!(region_meta.get_state().get_initial_snapshot(), snapshot);
            }
            // Snapshot discovery selects descriptors without reading the log data.
            for id in 1..=3 {
                assert_eq!(archive.read_bytes(RaftLogSegment, 100 + id), 0);
                if id > snapshot_segment {
                    assert_eq!(archive.read_bytes(RaftLogSegmentMeta, id), 0);
                }
            }
            futures::pin_mut!(blocks);
            let mut entries = Vec::new();
            while let Some(block) = blocks.try_next().await.unwrap() {
                assert_eq!(archive.read_bytes(RaftLogSegment, block.segment_id), 0);
                let mut batch = block.download(archive.dfs.as_ref()).await.unwrap();
                for (_, input) in batch.take_inputs() {
                    entries.extend(input.decode().unwrap());
                }
            }
            assert_eq!(
                entries.iter().map(|entry| entry.index).collect::<Vec<_>>(),
                vec![6, 7, 8]
            );
        });
        for (id, size) in (1..=3).zip(sizes) {
            assert_eq!(archive.read_bytes(RaftLogSegmentMeta, id), size);
        }
    }

    #[rstest]
    #[case::inline(region_backup(11, 5, &[]), 0)]
    #[case::archived(region_backup(11, 5, &[]).in_segment(1, 0), 1)]
    fn test_complete_snapshot_reads_only_its_selected_segment(
        #[case] region: RegionBackup,
        #[case] reads: u64,
    ) {
        let mut archive = Archive::new();
        let snapshot = initial_snapshot(11, 2, 5, &[]);
        let mut metadata = segment(1, &[]);
        metadata.metadata.initial_snapshots.push(snapshot.clone());
        let size = archive.segment(metadata);
        archive.segment(segment(2, &[]));
        let mut meta = backup([region]);
        let downloader = SegmentDownloader::new(archive.dfs.clone(), &meta, Arc::new(NoopReporter));
        archive.dfs.get_runtime().block_on(async {
            let blocks = downloader.discover(meta.mut_regions(), 2).await.unwrap();
            futures::pin_mut!(blocks);
            assert!(blocks.try_next().await.unwrap().is_none());
        });
        assert_eq!(
            meta.regions[0].get_state().get_initial_snapshot(),
            &snapshot
        );
        assert_eq!(archive.read_bytes(RaftLogSegmentMeta, 1), reads * size);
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
                .enumerate(RaftLogSegmentMeta)
                .try_collect()
                .await
                .unwrap();
            assert_eq!(actual, expected);
        });
    }
}
