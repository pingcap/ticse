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
use rfenginepb::{CommittedLogBackupMeta, RaftEntrySegment, RaftEntrySegmentDataFile};
use rfstore::store::raft_group_backup::format::{
    RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, RaftEntrySegmentBlock, decode_segment,
    segment_data_file_blocks, segment_data_file_range,
};

use super::{committed_log_error, segment_id_from_object_key, segment_trace::SegmentObjectTrace};
use crate::{
    error::{Error, Result},
    metrics::NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES,
    restore_keyspace::ReportRestoreStepTrait,
};

/// Segment source and Region selection shared by listing and file downloads.
/// The caller owns download futures and controls admission to replay.
pub struct SegmentDownloader {
    dfs: Arc<dyn Dfs>,
    cluster_id: u64,
    region_segments: BTreeMap<u64, RangeInclusive<u64>>,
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
    pub(super) fn decode(self) -> kvengine::Result<Vec<Entry>> {
        self.0
            .decode()
            .map_err(|err| kvengine::Error::ErrOpen(err.to_string()))
    }
}

impl SegmentDownloader {
    /// Validates and captures the manifest's remaining Region segment ranges
    /// without I/O. Complete snapshots require no segment range.
    pub fn new(
        dfs: Arc<dyn Dfs>,
        meta: &CommittedLogBackupMeta,
        reporter: Arc<dyn ReportRestoreStepTrait>,
    ) -> Result<Self> {
        let mut region_segments = BTreeMap::new();
        for region in &meta.regions {
            let state = region.get_state();
            if state.get_initial_snapshot().index >= state.exported_index {
                continue;
            }
            if state.end_segment_id < state.base_segment_id {
                return Err(committed_log_error(format!(
                    "region {} has no segment for indexes {} through {}",
                    region.region_id,
                    state.get_initial_snapshot().index + 1,
                    state.exported_index,
                )));
            }
            region_segments.insert(
                region.region_id,
                state.base_segment_id..=state.end_segment_id,
            );
        }
        Ok(Self {
            dfs,
            cluster_id: meta.cluster_id,
            region_segments,
            reporter,
        })
    }

    /// Lists selected segment metadata keys in archive order without reading
    /// their contents. Complete initial snapshots require no listing.
    pub async fn list_segments(&self) -> Result<Vec<(u64, String)>> {
        let Some(minimum) = self
            .region_segments
            .values()
            .map(|range| *range.start())
            .min()
        else {
            return Ok(Vec::new());
        };
        let maximum = self
            .region_segments
            .values()
            .map(|range| *range.end())
            .max()
            .unwrap();
        let mut start_after = format!("{:016x}.{}", minimum - 1, FileType::RaftLogSegment.suffix());
        let mut selected = Vec::new();
        loop {
            let (mut objects, _, next) = self
                .dfs
                .list(&start_after, Some(RAFT_ENTRY_SEGMENT_OBJECT_PREFIX), None)
                .await
                .map_err(|err| committed_log_error(format!("failed to list segments: {err}")))?;
            objects.sort_by(|left, right| left.key.cmp(&right.key));
            for object in objects {
                let id = segment_id_from_object_key(&object.key)?;
                if id < minimum {
                    continue;
                }
                if id > maximum {
                    return Ok(selected);
                }
                selected.push((id, object.key));
                if id == maximum {
                    return Ok(selected);
                }
            }
            let Some(next) = next else {
                return Ok(selected);
            };
            start_after = next;
        }
    }

    /// Selects files in archive order and yields lazy range-download futures.
    /// Only metadata reads are prefetched here; the caller decides when to poll
    /// each data-file future. Region workers decode the compressed blocks.
    pub fn read_files<'a>(
        &'a self,
        objects: Vec<(u64, String)>,
        metadata_concurrency: usize,
    ) -> impl Stream<Item = Result<impl Future<Output = Result<ReplayBatch>> + Send + 'a>> + Send + 'a
    {
        self.reporter.start_replay_segments(objects.len() as u64);
        let segments = stream::iter(objects)
            .map(move |object| self.read_segment(object))
            .buffered(metadata_concurrency.max(1));
        let files = segments
            .map(move |segment| {
                let files = self.select_files(segment?)?;
                Ok::<_, Error>(stream::iter(files.map(Ok::<_, Error>)))
            })
            .try_flatten();
        files.map_ok(move |file| async move {
            split_data_file(self.read_data_file(file).await?, self.cluster_id)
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
        let segment = decode_segment(&data)
            .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
        if segment.cluster_id != self.cluster_id {
            return Err(committed_log_error(format!(
                "segment {segment_id} belongs to cluster {}, expected {}",
                segment.cluster_id, self.cluster_id
            )));
        }
        Ok(DownloadedSegment {
            id: segment_id,
            metadata: segment,
            trace,
        })
    }

    /// Selects byte ranges using metadata alone, before any data-file I/O.
    fn select_files(
        &self,
        segment: DownloadedSegment,
    ) -> Result<impl Iterator<Item = FileRead> + use<>> {
        let DownloadedSegment {
            id: segment_id,
            metadata,
            trace,
        } = segment;
        let region_ids = Arc::new(
            self.region_segments
                .iter()
                .filter_map(|(&id, segments)| segments.contains(&segment_id).then_some(id))
                .collect::<BTreeSet<_>>(),
        );
        let mut selected = Vec::new();
        for file in metadata
            .segment_data
            .into_iter()
            .flat_map(|data| data.data_files.into_vec())
        {
            let Some(range) =
                segment_data_file_range(&file, region_ids.as_ref()).map_err(|err| {
                    committed_log_error(format!(
                        "invalid segment data file {} index: {err}",
                        file.id
                    ))
                })?
            else {
                continue;
            };
            selected.push((file, range));
        }
        Ok(selected.into_iter().map(move |(file, range)| FileRead {
            file,
            range,
            region_ids: region_ids.clone(),
            trace: trace.clone(),
        }))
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
            return Err(committed_log_error(format!(
                "segment data file {} range length mismatch: expected {}, got {}",
                read.file.id,
                expected_length,
                data.len()
            )));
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
    id: u64,
    metadata: RaftEntrySegment,
    trace: Arc<SegmentObjectTrace>,
}

/// One range request and the exact Regions to decode from its envelope.
struct FileRead {
    file: RaftEntrySegmentDataFile,
    range: Range<u64>,
    region_ids: Arc<BTreeSet<u64>>,
    trace: Arc<SegmentObjectTrace>,
}

/// Compressed bytes retain their selection until decoding on the consumer.
struct DownloadedFile {
    read: FileRead,
    data: Bytes,
    trace: SegmentObjectTrace,
}

fn split_data_file(download: DownloadedFile, cluster_id: u64) -> Result<ReplayBatch> {
    let FileRead {
        file,
        range,
        region_ids,
        trace: segment_trace,
    } = download.read;
    let blocks = segment_data_file_blocks(
        download.data,
        &file,
        range.start,
        region_ids.as_ref(),
        cluster_id,
    )
    .map_err(|err| committed_log_error(format!("invalid segment data file {}: {err}", file.id)))?;
    Ok(ReplayBatch::new(blocks, download.trace, segment_trace))
}
