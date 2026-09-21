// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    ops::{Range, RangeInclusive},
    sync::Arc,
};

use api_version::ApiV2;
use bytes::Bytes;
use engine_traits::GetObjectOptions;
use futures::{Stream, StreamExt, TryStreamExt, stream};
use kvengine::dfs::{Dfs, FileType};
use rfenginepb::{CommittedLogBackupMeta, RaftEntrySegment, RaftEntrySegmentDataFile};
use rfstore::store::worker::raft_log_export::{
    RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment, segment_data_file_blocks,
    segment_data_file_range,
};

use super::{
    committed_log_error, segment_id_from_object_key,
    segment_trace::{ReplayBatch, SegmentObjectTrace},
};
use crate::{
    error::{Error, Result},
    metrics::NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES,
    restore_keyspace::ReportRestoreStepTrait,
};

/// Selects data files in archive order and yields lazy download futures.
/// Dispatch admits these futures into its shared download/apply window.
/// Capacity bounds metadata downloads; Region tasks decode their own blocks.
/// Segment traces advance the reporter's progress when their last reference
/// is released.
pub(super) fn read_files(
    dfs: Arc<dyn Dfs>,
    meta: CommittedLogBackupMeta,
    objects: Vec<(u64, String)>,
    capacity: usize,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> impl Stream<Item = Result<impl Future<Output = Result<ReplayBatch>> + Send + 'static>>
+ Send
+ 'static {
    reporter.start_replay_segments(objects.len() as u64);
    let capacity = capacity.max(1);
    let cluster_id = meta.cluster_id;
    let keyspace_id =
        ApiV2::get_u32_keyspace_id_by_key(&meta.regions[0].start_key).unwrap_or_default();
    let region_segments = meta
        .regions
        .iter()
        .filter_map(|region| {
            let state = region.get_state();
            if state.get_baseline().index == state.exported_index {
                return None;
            }
            Some((
                region.region_id,
                state.base_segment_id..=state.end_segment_id,
            ))
        })
        .collect();
    let metadata_dfs = dfs.clone();
    let segments = stream::iter(objects)
        .map(move |object| {
            read_segment(
                metadata_dfs.clone(),
                object,
                cluster_id,
                keyspace_id,
                reporter.clone(),
            )
        })
        .buffered(capacity);
    let files = segments
        .map(move |segment| {
            let files = select_files(segment?, keyspace_id, &region_segments)?;
            Ok::<_, Error>(stream::iter(files.map(Ok::<_, Error>)))
        })
        .try_flatten();
    files.map_ok(move |file| {
        let dfs = dfs.clone();
        async move { split_data_file(read_data_file(dfs, file).await?, cluster_id) }
    })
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

/// Lists segment metadata objects selected by the manifest without reading
/// their contents or probing their data files.
pub(super) async fn list_segments(
    dfs: &dyn Dfs,
    meta: &CommittedLogBackupMeta,
) -> Result<Vec<(u64, String)>> {
    let minimum = meta
        .regions
        .iter()
        .map(|region| region.get_state().base_segment_id)
        .filter(|id| *id != 0)
        .min()
        .unwrap_or_default();
    if minimum == 0 {
        return Ok(Vec::new());
    }
    let maximum = meta
        .regions
        .iter()
        .map(|region| region.get_state().end_segment_id)
        .max()
        .unwrap();
    list_segment_objects(dfs, minimum, maximum).await
}

/// Reads metadata without selecting Regions or starting data-file downloads.
async fn read_segment(
    dfs: Arc<dyn Dfs>,
    (segment_id, key): (u64, String),
    cluster_id: u64,
    keyspace_id: u32,
    reporter: Arc<dyn ReportRestoreStepTrait>,
) -> Result<DownloadedSegment> {
    let trace = Arc::new(SegmentObjectTrace::segment(
        cluster_id,
        keyspace_id,
        segment_id,
        &key,
        reporter,
    ));
    let data = read_object(dfs.as_ref(), key, GetObjectOptions::default()).await?;
    trace.download_finished(data.len());
    let segment = decode_segment(&data)
        .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
    if segment.cluster_id != cluster_id {
        return Err(committed_log_error(format!(
            "segment {segment_id} belongs to cluster {}, expected {cluster_id}",
            segment.cluster_id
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
    segment: DownloadedSegment,
    keyspace_id: u32,
    region_segments: &BTreeMap<u64, RangeInclusive<u64>>,
) -> Result<impl Iterator<Item = FileRead>> {
    let DownloadedSegment {
        id: segment_id,
        metadata,
        trace,
    } = segment;
    let region_ids = Arc::new(
        region_segments
            .iter()
            .filter_map(|(&id, segments)| segments.contains(&segment_id).then_some(id))
            .collect::<BTreeSet<_>>(),
    );
    let mut selected = Vec::new();
    for file in metadata
        .segment_data
        .into_iter()
        .filter(|data| data.keyspace_id == keyspace_id)
        .flat_map(|data| data.data_files.into_vec())
    {
        let Some(range) = segment_data_file_range(&file, region_ids.as_ref()).map_err(|err| {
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

async fn read_data_file(dfs: Arc<dyn Dfs>, read: FileRead) -> Result<DownloadedFile> {
    let key = dfs.file_key(read.file.id, FileType::RaftLogSegmentData);
    let trace = SegmentObjectTrace::data_file(&read.trace, &read.file, &key);
    let data = read_object(
        dfs.as_ref(),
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
    Ok(ReplayBatch {
        blocks,
        trace: download.trace,
        segment_trace,
    })
}

async fn list_segment_objects(
    dfs: &dyn Dfs,
    minimum: u64,
    maximum: u64,
) -> Result<Vec<(u64, String)>> {
    let mut start_after = format!("{:016x}.{}", minimum - 1, FileType::RaftLogSegment.suffix());
    let mut selected = Vec::new();
    loop {
        let (mut objects, _, next) = dfs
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

async fn read_object(dfs: &dyn Dfs, key: String, opts: GetObjectOptions) -> Result<Bytes> {
    let data = dfs.get_object(key.clone(), key, opts).await?;
    NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
    Ok(data)
}
