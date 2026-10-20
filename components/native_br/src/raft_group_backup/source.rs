// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    ops::{Range, RangeInclusive},
    sync::Arc,
};

use bytes::Bytes;
use engine_traits::GetObjectOptions;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, FileType};
use raft::eraftpb::Entry;
use rfenginepb::{
    RaftEntrySegment, RaftEntrySegmentDataFile, RaftEntrySegmentRegionBlock, RaftGroupBackupMeta,
};
use rfstore::store::raft_group_backup::format::{
    RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, RaftEntrySegmentBlock, decode_segment,
    segment_data_file_blocks,
};

use super::{decode_error_source, segment_id_from_object_key, segment_trace::SegmentObjectTrace};
use crate::{
    error::{Error, RaftGroupBackupError, Result},
    metrics::NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES,
    restore_keyspace::ReportRestoreStepTrait,
};

/// Segment source and Region selection shared by listing and file downloads.
/// The caller owns download futures and controls admission to replay.
pub struct SegmentDownloader {
    dfs: Arc<dyn Dfs>,
    cluster_id: u64,
    region_logs: BTreeMap<u64, RangeInclusive<u64>>,
    reporter: Arc<dyn ReportRestoreStepTrait>,
}

/// Deferred Region inputs from one downloaded file. Retaining the batch keeps
/// its source traces alive until every input has finished applying.
pub struct ReplayBatch {
    blocks: Vec<RaftEntrySegmentBlock>,
    _trace: SegmentObjectTrace,
    _segment_trace: Arc<SegmentObjectTrace>,
}

impl ReplayBatch {
    /// Groups downloaded inputs with their file and segment lifetimes.
    pub(super) fn new(
        blocks: Vec<RaftEntrySegmentBlock>,
        trace: SegmentObjectTrace,
        segment_trace: Arc<SegmentObjectTrace>,
    ) -> Self {
        Self {
            blocks,
            _trace: trace,
            _segment_trace: segment_trace,
        }
    }

    /// Identifies inputs before submission, without decoding their entries.
    pub(super) fn regions(&self) -> impl Iterator<Item = u64> + '_ {
        self.blocks.iter().map(|block| block.region_id)
    }

    /// Transfers inputs to Region queues while keeping their source lifetimes
    /// in this batch. The returned iterator owns its inputs and borrows no
    /// state.
    pub(super) fn take_inputs(
        &mut self,
    ) -> impl ExactSizeIterator<Item = (u64, ReplayInput)> + use<> {
        std::mem::take(&mut self.blocks)
            .into_iter()
            .map(|block| (block.region_id, ReplayInput(block)))
    }
}

/// Deferred entries for one Region; archive representation stays in the source.
pub(super) struct ReplayInput(RaftEntrySegmentBlock);

impl ReplayInput {
    /// Materializes Raft entries on the replay worker.
    pub(super) fn decode(self) -> Result<Vec<Entry>> {
        let region_id = self.0.region_id;
        self.0.decode().map_err(|source| {
            RaftGroupBackupError::Decode {
                context: format!("segment data for region {region_id}"),
                source: decode_error_source(source),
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
        let region_logs = meta
            .regions
            .iter()
            .filter_map(|region| {
                let state = region.get_state();
                let index = state.get_initial_snapshot().index;
                (index < state.exported_index)
                    .then(|| (region.region_id, index + 1..=state.exported_index))
            })
            .collect();
        Self {
            dfs,
            cluster_id: meta.cluster_id,
            region_logs,
            reporter,
        }
    }

    /// Lists all segment metadata keys. Region selection uses their Raft index
    /// ranges, independently of publication order. Complete snapshots skip
    /// listing.
    pub async fn list_segments(&self) -> Result<Vec<(u64, String)>> {
        if self.region_logs.is_empty() {
            return Ok(Vec::new());
        }
        let mut start_after = String::new();
        let mut selected = Vec::new();
        loop {
            let (objects, _, next) = self
                .dfs
                .list(&start_after, Some(RAFT_ENTRY_SEGMENT_OBJECT_PREFIX), None)
                .await?;
            for object in objects {
                selected.push((segment_id_from_object_key(&object.key)?, object.key));
            }
            let Some(next) = next else {
                return Ok(selected);
            };
            start_after = next;
        }
    }

    /// Selects blocks by Raft index and yields lazy range-download futures.
    /// The caller controls data download admission.
    pub fn read_files<'a>(
        &'a self,
        objects: Vec<(u64, String)>,
        metadata_concurrency: usize,
    ) -> impl Stream<Item = Result<impl Future<Output = Result<ReplayBatch>> + Send + 'a>> + Send + 'a
    {
        self.reporter.start_replay_segments(objects.len() as u64);
        let segments = stream::iter(objects)
            .map(|object| self.read_segment(object))
            .buffered(metadata_concurrency.max(1));
        let files = segments
            .map(move |segment| {
                let files = self.select_files(segment?)?;
                Ok::<_, Error>(stream::iter(files.into_iter().map(Ok::<_, Error>)))
            })
            .try_flatten();
        // Very rarely, missed export-state gossip across leader changes leaves
        // peers with different initial snapshots. A backup using snapshot 100
        // can encounter 121..130 before 101..140 in segment order. Defer only
        // blocks beyond such a hole instead of collecting and sorting metadata.
        let orders = self
            .region_logs
            .iter()
            .map(|(&id, range)| (id, RegionReadOrder::new(range.start() - 1)))
            .collect();
        order_files(files, orders).map_ok(move |file| async move {
            Ok(split_data_file(
                self.read_data_file(file).await?,
                self.cluster_id,
            ))
        })
    }

    /// Reads metadata without selecting Regions or starting data-file
    /// downloads.
    async fn read_segment(&self, (segment_id, key): (u64, String)) -> Result<DownloadedSegment> {
        let trace = Arc::new(SegmentObjectTrace::segment(
            self.cluster_id,
            segment_id,
            &key,
            self.reporter.clone(),
        ));
        let data = self.read_object(key, GetObjectOptions::default()).await?;
        trace.download_finished(data.len());
        let segment = decode_segment(&data).map_err(|source| RaftGroupBackupError::Decode {
            context: format!("segment {segment_id}"),
            source: decode_error_source(source),
        })?;
        if segment.cluster_id != self.cluster_id {
            return Err(RaftGroupBackupError::InvalidArchive(format!(
                "segment {segment_id} belongs to cluster {}, expected {}",
                segment.cluster_id, self.cluster_id,
            ))
            .into());
        }
        Ok(DownloadedSegment {
            metadata: segment,
            trace,
        })
    }

    /// Selects only compressed blocks overlapping a Region's replay interval.
    fn select_files(&self, segment: DownloadedSegment) -> Result<Vec<FileRead>> {
        let DownloadedSegment { metadata, trace } = segment;
        let mut selected = Vec::new();
        for file in metadata
            .segment_data
            .into_vec()
            .into_iter()
            .flat_map(|data| data.data_files.into_vec())
        {
            for block in file.region_blocks.into_vec() {
                let Some(target) = self.region_logs.get(&block.region_id) else {
                    continue;
                };
                if block.first_index > *target.end() || block.last_index < *target.start() {
                    continue;
                }
                let log_range =
                    block.first_index.max(*target.start())..=block.last_index.min(*target.end());
                let start = block.compressed_offset;
                let end = start.checked_add(block.compressed_length).ok_or_else(|| {
                    RaftGroupBackupError::InvalidArchive(format!(
                        "data file {} block range overflows: offset {start}, length {}",
                        file.id, block.compressed_length,
                    ))
                })?;
                let mut selected_file = RaftEntrySegmentDataFile::new();
                selected_file.id = file.id;
                selected_file.compression_type = file.compression_type;
                selected_file.region_blocks.push(block);
                selected.push(FileRead {
                    file: selected_file,
                    range: start..end,
                    log_range,
                    trace: trace.clone(),
                });
            }
        }
        Ok(selected)
    }

    async fn read_data_file(&self, read: FileRead) -> Result<DownloadedFile> {
        let key = self
            .dfs
            .file_key(read.file.id, FileType::RaftLogSegmentData);
        let trace = SegmentObjectTrace::data_file(&read.trace, &read.file, &key);
        let data = self
            .read_object(
                key,
                GetObjectOptions {
                    start_off: Some(read.range.start),
                    end_off: Some(read.range.end),
                },
            )
            .await?;
        let expected_length = read.range.end - read.range.start;
        if data.len() as u64 != expected_length {
            return Err(RaftGroupBackupError::InvalidArchive(format!(
                "segment data file {} range length mismatch: expected {expected_length}, got {}",
                read.file.id,
                data.len(),
            ))
            .into());
        }
        trace.download_finished(data.len());
        Ok(DownloadedFile { read, data, trace })
    }

    async fn read_object(&self, key: String, opts: GetObjectOptions) -> Result<Bytes> {
        let data = self.dfs.get_object(key.clone(), key, opts).await?;
        NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
        Ok(data)
    }
}

/// Validated segment metadata and its download trace.
struct DownloadedSegment {
    metadata: RaftEntrySegment,
    trace: Arc<SegmentObjectTrace>,
}

/// One selected compressed block and its range request.
struct FileRead {
    file: RaftEntrySegmentDataFile,
    range: Range<u64>,
    /// Selected Raft indexes; the compressed block can extend beyond them.
    log_range: RangeInclusive<u64>,
    trace: Arc<SegmentObjectTrace>,
}

impl FileRead {
    fn block(&self) -> &RaftEntrySegmentRegionBlock {
        &self.file.region_blocks[0]
    }
}

/// Tracks contiguous ranges admitted to download for one Region. Only metadata
/// beyond a missing prefix is retained; replay still validates the entries.
struct RegionReadOrder {
    covered_index: u64,
    // No pending range contains another, so both starts and ends increase.
    pending: BTreeMap<u64, FileRead>,
}

impl RegionReadOrder {
    fn new(covered_index: u64) -> Self {
        Self {
            covered_index,
            pending: BTreeMap::new(),
        }
    }

    /// Admits a contiguous block, skips covered input, or defers a gap.
    fn admit(&mut self, read: FileRead) -> Option<FileRead> {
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
    fn defer(&mut self, read: FileRead) {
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
    fn next_pending(&mut self) -> Option<FileRead> {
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
fn order_files<'a>(
    files: impl Stream<Item = Result<FileRead>> + Send + 'a,
    mut regions: BTreeMap<u64, RegionReadOrder>,
) -> impl Stream<Item = Result<FileRead>> + Send + 'a {
    async_stream::try_stream! {
        futures::pin_mut!(files);
        while let Some(file) = files.try_next().await? {
            let order = regions.get_mut(&file.block().region_id).unwrap();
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

/// Compressed bytes retain their selection until decoding on the consumer.
struct DownloadedFile {
    read: FileRead,
    data: Bytes,
    trace: SegmentObjectTrace,
}

fn split_data_file(download: DownloadedFile, cluster_id: u64) -> ReplayBatch {
    let FileRead {
        file,
        range,
        trace: segment_trace,
        ..
    } = download.read;
    let region_ids = file
        .region_blocks
        .iter()
        .map(|block| block.region_id)
        .collect::<BTreeSet<_>>();
    let blocks = segment_data_file_blocks(download.data, &file, range.start, &region_ids, cluster_id)
            // Selection retains exactly one block, checks its offset addition,
            // and verifies that the download has exactly that block's length.
            .expect("selected block must fit its validated range download");
    ReplayBatch::new(blocks, download.trace, segment_trace)
}
