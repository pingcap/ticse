// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use api_version::ApiV2;
use bytes::Bytes;
use engine_traits::GetObjectOptions;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt, channel::mpsc, stream};
use kvengine::dfs::{Dfs, FileType};
use rfenginepb::{CommittedLogBackupMeta, RaftEntryRecord, RaftEntrySegmentDataFile};
use rfstore::store::worker::raft_log_export::{
    RAFT_ENTRY_SEGMENT_OBJECT_PREFIX, decode_segment, decode_segment_data_file,
};

use super::{committed_log_error, segment_id_from_object_key};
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
    capacity: usize,
) -> impl Stream<Item = Result<Vec<RaftEntryRecord>>> + Send + 'static {
    stream::once(async move {
        let cluster_id = meta.cluster_id;
        prefetch_segments(dfs, &meta, capacity).map(move |download| {
            let download = download?;
            let segment = decode_segment_data_file(&download.data, download.file.compression_type)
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
            Ok(segment.entries.into_vec())
        })
    })
    .flatten()
}

/// A compressed data file paired with its archive metadata.
struct DownloadedSegmentData {
    file: RaftEntrySegmentDataFile,
    data: Bytes,
}

/// Downloads ahead independently of decoding/replay, retaining archive order.
/// The queue holds at most `capacity` files, with at most another `capacity`
/// data downloads in flight or waiting to enter it. Payloads stay compressed.
/// Dropping the stream cancels the producer and its in-flight download futures.
fn prefetch_segments(
    dfs: Arc<dyn Dfs>,
    meta: &CommittedLogBackupMeta,
    capacity: usize,
) -> impl Stream<Item = Result<DownloadedSegmentData>> + Send + 'static {
    let capacity = capacity.max(1);
    let cluster_id = meta.cluster_id;
    let keyspace_id =
        ApiV2::get_u32_keyspace_id_by_key(&meta.regions[0].start_key).unwrap_or_default();
    let minimum = meta
        .regions
        .iter()
        .map(|region| region.get_state().base_segment_id)
        .filter(|id| *id != 0)
        .min()
        .unwrap_or_default();
    let maximum = meta
        .regions
        .iter()
        .map(|region| region.get_state().end_segment_id)
        .max()
        .unwrap();
    let mut start_after = format!("{:016x}.{}", minimum - 1, FileType::RaftLogSegment.suffix());
    let listing_dfs = dfs.clone();
    let objects = async_stream::try_stream! {
        loop {
            let (mut objects, _, next) = listing_dfs
                .list(&start_after, Some(RAFT_ENTRY_SEGMENT_OBJECT_PREFIX), None)
                .await
                .map_err(|err| {
                    committed_log_error(format!("failed to list segments: {err}"))
                })?;
            objects.sort_by(|left, right| left.key.cmp(&right.key));
            for object in objects {
                let id = segment_id_from_object_key(&object.key)?;
                if id < minimum {
                    continue;
                }
                if id > maximum {
                    return;
                }
                yield (id, object.key);
                if id == maximum {
                    return;
                }
            }
            let Some(next) = next else {
                return;
            };
            start_after = next;
        }
    };

    let metadata_dfs = dfs.clone();
    let files = objects
        .map_ok(move |(segment_id, key)| {
            let dfs = metadata_dfs.clone();
            async move {
                let data = read_object(dfs.as_ref(), key).await?;
                let segment = decode_segment(&data)
                    .map_err(|err| committed_log_error(format!("invalid segment: {err}")))?;
                if segment.cluster_id != cluster_id {
                    return Err(committed_log_error(format!(
                        "segment {segment_id} belongs to cluster {}, expected {cluster_id}",
                        segment.cluster_id
                    )));
                }
                let files = segment
                    .segment_data
                    .into_iter()
                    .filter(move |data| data.keyspace_id == keyspace_id)
                    .flat_map(|data| data.data_files.into_iter())
                    .map(Ok::<_, Error>);
                Ok(stream::iter(files))
            }
        })
        .try_buffered(capacity)
        .try_flatten();
    let downloads = files
        .map_ok(move |file| {
            let dfs = dfs.clone();
            async move {
                let key = dfs.file_key(file.id, FileType::RaftLogSegmentData);
                let data = read_object(dfs.as_ref(), key).await?;
                Ok(DownloadedSegmentData { file, data })
            }
        })
        .try_buffered(capacity);
    prefetch(downloads, capacity)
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

async fn read_object(dfs: &dyn Dfs, key: String) -> Result<Bytes> {
    let data = dfs
        .get_object(key.clone(), key, GetObjectOptions::default())
        .await?;
    NATIVE_BR_COMMITTED_LOG_SEGMENT_PHYSICAL_BYTES.observe(data.len() as f64);
    Ok(data)
}
