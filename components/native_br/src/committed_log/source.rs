// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::BTreeSet, ops::Range, sync::Arc};

use api_version::ApiV2;
use bytes::Bytes;
use engine_traits::GetObjectOptions;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt, channel::mpsc, stream};
use kvengine::dfs::{Dfs, FileType};
use rfenginepb::{CommittedLogBackupMeta, RaftEntrySegmentDataFile};
use rfstore::store::worker::raft_log_export::{
    RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment, decode_segment_data_file,
    segment_data_file_range,
};

use super::{
    committed_log_error, segment_id_from_object_key,
    segment_trace::{ReplayBatch, ReplayInput, SegmentIdentity, SegmentObjectTrace},
};
use crate::{
    error::{Error, Result},
    metrics::NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES,
};

/// Reads validated entry batches in archive order from the manifest's segment
/// range. Construction does no I/O; polling decodes on the caller while
/// bounded prefetch downloads compressed files on the current Tokio runtime.
pub(super) fn read_entries(
    dfs: Arc<dyn Dfs>,
    meta: CommittedLogBackupMeta,
    objects: Vec<(u64, String)>,
    capacity: usize,
) -> impl Stream<Item = Result<ReplayInput>> + Send + 'static {
    let cluster_id = meta.cluster_id;
    let keyspace_id =
        ApiV2::get_u32_keyspace_id_by_key(&meta.regions[0].start_key).unwrap_or_default();
    let region_ids = Arc::new(
        meta.regions
            .iter()
            .map(|region| region.region_id)
            .collect::<BTreeSet<_>>(),
    );
    let download_region_ids = region_ids.clone();
    segment_downloads(
        dfs,
        objects,
        cluster_id,
        keyspace_id,
        download_region_ids,
        capacity,
    )
    .map(move |download| {
        let download = match download? {
            DownloadedSegment::SegmentStart(trace) => {
                return Ok(ReplayInput::SegmentStart(trace));
            }
            DownloadedSegment::SegmentEnd => return Ok(ReplayInput::SegmentEnd),
            DownloadedSegment::DataFile(download) => download,
        };
        let segment = decode_segment_data_file(
            &download.data,
            &download.file,
            download.range_start,
            region_ids.as_ref(),
        )
        .map_err(|err| {
            committed_log_error(format!(
                "invalid segment data file {}: {err}",
                download.file.id
            ))
        })?;
        if segment.cluster_id != cluster_id {
            return Err(committed_log_error(format!(
                "invalid segment data file {} contents",
                download.file.id
            )));
        }
        Ok(ReplayInput::Entries(ReplayBatch {
            entries: segment.entries.into_vec(),
            trace: download.trace,
        }))
    })
}

/// A compressed data file paired with its archive metadata.
struct DownloadedSegmentData {
    file: RaftEntrySegmentDataFile,
    data: Bytes,
    range_start: u64,
    trace: SegmentObjectTrace,
}

// Segment boundaries transfer ownership before any of their data-file batches.
enum SegmentDownload {
    SegmentStart(SegmentObjectTrace),
    DataFile {
        file: RaftEntrySegmentDataFile,
        segment: SegmentIdentity,
        range: Range<u64>,
    },
    SegmentEnd,
}

enum DownloadedSegment {
    SegmentStart(SegmentObjectTrace),
    DataFile(DownloadedSegmentData),
    SegmentEnd,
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

/// Downloads ahead independently of decoding/replay, retaining archive order.
/// The queue holds at most `capacity` files, with at most another `capacity`
/// data downloads in flight or waiting to enter it. Payloads stay compressed.
/// Dropping the stream cancels the producer and its in-flight download futures.
fn segment_downloads(
    dfs: Arc<dyn Dfs>,
    objects: Vec<(u64, String)>,
    cluster_id: u64,
    keyspace_id: u32,
    region_ids: Arc<BTreeSet<u64>>,
    capacity: usize,
) -> impl Stream<Item = Result<DownloadedSegment>> + Send + 'static {
    let capacity = capacity.max(1);
    let metadata_dfs = dfs.clone();
    let files = stream::iter(objects.into_iter().map(Ok::<_, Error>))
        .map_ok(move |(segment_id, key)| {
            let dfs = metadata_dfs.clone();
            let region_ids = region_ids.clone();
            async move {
                let trace = SegmentObjectTrace::segment(cluster_id, keyspace_id, segment_id, &key);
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
                let identity = trace.segment;
                let mut downloads = vec![SegmentDownload::SegmentStart(trace)];
                for data in segment
                    .segment_data
                    .into_iter()
                    .filter(|data| data.keyspace_id == keyspace_id)
                {
                    for file in data.data_files.into_vec() {
                        let Some(range) = segment_data_file_range(&file, region_ids.as_ref())
                            .map_err(|err| {
                                committed_log_error(format!(
                                    "invalid segment data file {} index: {err}",
                                    file.id
                                ))
                            })?
                        else {
                            continue;
                        };
                        downloads.push(SegmentDownload::DataFile {
                            file,
                            segment: identity,
                            range,
                        });
                    }
                }
                downloads.push(SegmentDownload::SegmentEnd);
                Ok(stream::iter(downloads.into_iter().map(Ok::<_, Error>)))
            }
        })
        .try_buffered(capacity)
        .try_flatten();
    let downloads = files
        .map_ok(move |download| {
            let dfs = dfs.clone();
            async move {
                let (file, segment, range) = match download {
                    SegmentDownload::SegmentStart(trace) => {
                        return Ok(DownloadedSegment::SegmentStart(trace));
                    }
                    SegmentDownload::SegmentEnd => return Ok(DownloadedSegment::SegmentEnd),
                    SegmentDownload::DataFile {
                        file,
                        segment,
                        range,
                    } => (file, segment, range),
                };
                let key = dfs.file_key(file.id, FileType::RaftLogSegmentData);
                let trace = SegmentObjectTrace::data_file(segment, &file, &key);
                let data = read_object(
                    dfs.as_ref(),
                    key,
                    GetObjectOptions {
                        start_off: Some(range.start),
                        end_off: Some(range.end),
                    },
                )
                .await?;
                let expected_length = range.end - range.start;
                if data.len() as u64 != expected_length {
                    return Err(committed_log_error(format!(
                        "segment data file {} range length mismatch: expected {}, got {}",
                        file.id,
                        expected_length,
                        data.len()
                    )));
                }
                trace.download_finished(data.len());
                Ok(DownloadedSegment::DataFile(DownloadedSegmentData {
                    file,
                    data,
                    range_start: range.start,
                    trace,
                }))
            }
        })
        .try_buffered(capacity);
    prefetch(downloads, capacity)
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

/// Lazily starts a driver that fills a bounded completed-item buffer.
fn prefetch<T: Send + 'static>(
    downloads: impl Stream<Item = T> + Send + 'static,
    capacity: usize,
) -> impl Stream<Item = T> + Send + 'static {
    stream::once(async move {
        // futures::mpsc reserves one extra slot per sender; this driver has one.
        let (sender, ready) = mpsc::channel(capacity.max(1) - 1);
        // RemoteHandle cancels the driver on drop and propagates its panic on await.
        let (driver, completed) = downloads.map(Ok).forward(sender).remote_handle();
        tokio::spawn(driver);
        stream::unfold((ready, completed), |(mut ready, completed)| async move {
            let Some(file) = ready.next().await else {
                let _ = completed.await;
                return None;
            };
            Some((file, (ready, completed)))
        })
    })
    .flatten()
}

async fn read_object(dfs: &dyn Dfs, key: String, opts: GetObjectOptions) -> Result<Bytes> {
    let data = dfs.get_object(key.clone(), key, opts).await?;
    NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
    Ok(data)
}
