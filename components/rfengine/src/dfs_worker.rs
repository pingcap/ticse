// Copyright 2023 PingCAP, Inc.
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

use std::{
    collections::{HashSet, VecDeque},
    convert::TryInto,
    fmt::Debug,
    fs,
    io::{Read, Seek, SeekFrom},
    mem,
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use chrono::{DateTime, Utc};
use engine_traits::{GetObjectOptions, ListObjectContent};
use fail::fail_point;
use kvengine::dfs::{Dfs, MultiPartUploader};
use protobuf::Message;
use rfenginepb::StoreBackupMeta;
use slog_global::*;
use tikv_util::{
    config::ReadableDuration,
    errors::{Context as _, IoError},
    mpsc::{Receiver, Sender},
};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::{
    Error, MAX_EPOCH_BACKWARD, MAX_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE, NotifyOnDrop, Result,
    SnapshotObject, WalChunkMeta,
    bg_service_worker::CompactTask,
    compress_lz4, decompress_lz4, decompress_lz4_to_buffer,
    engine::get_delayed_to_epoch_id,
    find_latest_snapshot, get_integral_wal_chunks, get_lz4_decompressed_size,
    last_wal_chunk_file_key,
    manifest::Manifest,
    metrics::{self, RFENGINE_DFS_WORKER_HEALTHY_GAUGE},
    snapshot_store_meta_key, wal_chunk_file_key, wal_chunk_file_prefix, wal_file_name,
    writer::EPOCH_SNAPSHOT_LEN,
};

pub(crate) const DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE: usize =
    MAX_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE as usize;

/// DFS request statistics meter.
/// Used to observe the uploaded bytes and request count.
#[derive(Default)]
pub struct DfsMeter {
    uploaded_bytes: AtomicU64,
    request_count: AtomicU64,
}

/// DFS request statistics measure.
/// Captured from `DfsMeter`.
/// Used to acknowledge the uploaded bytes and request count.
pub struct DfsMeasure {
    from: Arc<DfsMeter>,
    pub uploaded_bytes: u64,
    pub request_count: u64,
}

impl Drop for DfsMeasure {
    fn drop(&mut self) {
        if !self.acknowledged() {
            warn!("recollecting a dfs measure failed to upload.";
                "uploaded_bytes" => self.uploaded_bytes,
                "request_count" => self.request_count,
            );
            self.from.recollect(self);
        }
    }
}

impl DfsMeasure {
    /// Acknowledge the measure, preventing it from being recollected.
    pub fn acknowledge(mut self) {
        use crate::metrics::*;

        RFENGINE_DFS_UPLOAD_BYTES_ACKED.inc_by(self.uploaded_bytes);
        RFENGINE_DFS_REQUESTS_ACKED.inc_by(self.request_count);
        self.uploaded_bytes = 0;
        self.request_count = 0;
    }

    fn acknowledged(&self) -> bool {
        self.uploaded_bytes == 0 && self.request_count == 0
    }
}

impl DfsMeter {
    /// Observe a DFS request with uploaded bytes.
    pub fn observe_request(&self, uploaded_bytes: u64) {
        use crate::metrics::*;

        RFENGINE_DFS_UPLOAD_BYTES.inc_by(uploaded_bytes);
        RFENGINE_DFS_REQUESTS.inc();
        self.uploaded_bytes
            .fetch_add(uploaded_bytes, Ordering::SeqCst);
        self.request_count.fetch_add(1, Ordering::SeqCst);
    }

    /// Capture the current uploaded bytes and request count.
    ///
    /// You should acknowledge the measure after uploading it to PD
    /// successfully.
    #[must_use = "If not acknowledged this measure will be recollected to the meter."]
    pub fn measure(self: &Arc<Self>) -> DfsMeasure {
        DfsMeasure {
            from: Arc::clone(self),
            uploaded_bytes: self.uploaded_bytes.swap(0, Ordering::SeqCst),
            request_count: self.request_count.swap(0, Ordering::SeqCst),
        }
    }

    fn recollect(&self, acknowledged: &DfsMeasure) {
        self.uploaded_bytes
            .fetch_add(acknowledged.uploaded_bytes, Ordering::SeqCst);
        self.request_count
            .fetch_add(acknowledged.request_count, Ordering::SeqCst);
    }
}

pub(crate) fn should_use_snapshot_rlog_multipart_upload(
    object_size: usize,
    threshold: usize,
) -> bool {
    threshold > 0 && object_size >= threshold
}

pub(crate) enum PreparedSnapshotRlogObject {
    Inline { key: String, data: Bytes },
    Multipart(MultiPartUploader),
}

impl PreparedSnapshotRlogObject {
    pub(crate) fn key(&self) -> &str {
        match self {
            PreparedSnapshotRlogObject::Inline { key, .. } => key,
            PreparedSnapshotRlogObject::Multipart(upload) => upload.key(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            PreparedSnapshotRlogObject::Inline { data, .. } => data.len(),
            PreparedSnapshotRlogObject::Multipart(upload) => upload.len(),
        }
    }

    pub(crate) fn is_multipart(&self) -> bool {
        matches!(self, PreparedSnapshotRlogObject::Multipart(_))
    }

    #[cfg(test)]
    pub(crate) fn as_inline_bytes(&self) -> Option<&Bytes> {
        match self {
            PreparedSnapshotRlogObject::Inline { data, .. } => Some(data),
            PreparedSnapshotRlogObject::Multipart(_) => None,
        }
    }

    fn persist_to_dfs(self, dfs: Arc<dyn Dfs>) -> Result<()> {
        match self {
            PreparedSnapshotRlogObject::Inline { key, data } => {
                metrics::RFENGINE_DFS_RUNNING_UPLOADS.inc();
                let res = dfs.put_objects(vec![(key, data)]).map_err(Error::Dfs);
                metrics::RFENGINE_DFS_RUNNING_UPLOADS.dec();
                res
            }
            // Multipart parts were uploaded by the compact worker. The DFS
            // worker only completes the prepared multipart upload here.
            PreparedSnapshotRlogObject::Multipart(upload) => upload.complete().map_err(Error::Dfs),
        }
    }
}

#[derive(Debug)]
pub(crate) struct LightweightBackupConfig {
    pub(crate) dir: PathBuf,
    pub(crate) wal_chunk_target_file_size: usize,
    pub(crate) snapshot_rlog_multipart_upload_threshold: usize,
    pub(crate) snapshot_rlog_multipart_upload_part_size: usize,
    pub(crate) snapshot_rlog_multipart_upload_concurrency: usize,
    pub(crate) snapshot_rlog_max_object_size: usize,
    pub(crate) compression_type: CompressionType,
    // for upgrade compatibility, set rlog_compression_type to false first
    // so we need another compress configuration.
    pub(crate) rlog_compression_type: CompressionType,

    pub(crate) memory_limit: usize,

    pub(crate) flush_chunk_interval: Option<ReadableDuration>,
    pub(crate) snapshot_refresh_interval: Option<ReadableDuration>,
}

impl LightweightBackupConfig {
    pub(crate) fn new(
        dir: PathBuf,
        wal_chunk_target_file_size: usize,
        snapshot_rlog_multipart_upload_threshold: usize,
        snapshot_rlog_multipart_upload_part_size: usize,
        snapshot_rlog_multipart_upload_concurrency: usize,
        snapshot_rlog_max_object_size: usize,
        compression_type: CompressionType,
        rlog_compression_type: CompressionType,
        memory_limit: usize,
        flush_chunk_interval: Option<ReadableDuration>,
        snapshot_refresh_interval: Option<ReadableDuration>,
    ) -> Self {
        Self {
            dir,
            wal_chunk_target_file_size,
            snapshot_rlog_multipart_upload_threshold,
            snapshot_rlog_multipart_upload_part_size,
            snapshot_rlog_multipart_upload_concurrency,
            snapshot_rlog_max_object_size,
            compression_type,
            rlog_compression_type,
            memory_limit,
            flush_chunk_interval,
            snapshot_refresh_interval,
        }
    }
}

struct BackgroundWal {
    chunk: WalChunkMeta,
    join_handle: JoinHandle<Result<()>>,
}

struct BackgroundSnapshot {
    delayed_to_epoch_id: u32,
    join_handle: JoinHandle<Result<()>>,
}

pub(crate) type SnapshotRequestToken = Uuid;

enum SnapshotState {
    Idle,
    Preparing(SnapshotRequestToken),
    WaitingWal(PreparedSnapshot),
    Persisting(BackgroundSnapshot),
}

impl SnapshotState {
    fn get_delayed_to_epoch(&self) -> Option<u32> {
        match self {
            SnapshotState::WaitingWal(prepared) => Some(prepared.get_delayed_to_epoch()),
            _ => None,
        }
    }

    fn take_prepared_snapshot(&mut self) -> PreparedSnapshot {
        match mem::replace(self, SnapshotState::Idle) {
            SnapshotState::WaitingWal(prepared) => prepared,
            _ => unreachable!(),
        }
    }

    fn is_persisting_finished(&self) -> Option<bool> {
        match self {
            SnapshotState::Persisting(background_snapshot) => {
                Some(background_snapshot.join_handle.is_finished())
            }
            _ => None,
        }
    }

    fn try_take_background_snapshot(&mut self) -> Option<BackgroundSnapshot> {
        if !matches!(self, SnapshotState::Persisting(_)) {
            return None;
        }
        match mem::replace(self, SnapshotState::Idle) {
            SnapshotState::Persisting(background_snapshot) => Some(background_snapshot),
            _ => unreachable!(),
        }
    }
}

#[cfg(feature = "failpoints")]
static DFS_WORKER_FAILPOINT_TARGET_STORE_ID: AtomicU64 = AtomicU64::new(0);

// To ensure that no more than one store becomes unhealthy in tests.
// Currently we can only tolerate one unhealthy store.
#[cfg(feature = "failpoints")]
pub fn set_dfs_worker_failpoint_target_store_id(store_id: u64) {
    DFS_WORKER_FAILPOINT_TARGET_STORE_ID.store(store_id, Ordering::Release);
}

#[cfg(feature = "failpoints")]
fn failpoint_target_matches_store(store_id: u64) -> bool {
    let target = DFS_WORKER_FAILPOINT_TARGET_STORE_ID.load(Ordering::Acquire);
    target == 0 || target == store_id
}

#[cfg(not(feature = "failpoints"))]
#[allow(dead_code)]
#[inline]
fn failpoint_target_matches_store(_: u64) -> bool {
    false
}

pub(crate) struct ObjectStorageWorker {
    config: LightweightBackupConfig,
    engine_id: Arc<AtomicU64>,
    task_rx: Receiver<ObjectStorageTask>,
    compact_worker_tx: Sender<CompactTask>,
    service_worker_epoch: Arc<AtomicU32>,
    buf: Vec<u8>,
    async_wal_file: Option<fs::File>,
    epoch_id: u32,
    epoch_rotate_len: usize,
    start_off: u64, // The start offset of the current chunk.
    sync_off: u64,  // The offset of the syncing of current wal.
    dfs: Arc<dyn Dfs>,
    healthy: Healthy,
    memory_limiter: MemoryLimiter,
    background_uploads: VecDeque<BackgroundWal>,
    upload_results: VecDeque<(WalChunkMeta, bool)>,
    snapshot_state: SnapshotState,
    persisted_snap_delayed_to_epoch: u32,
    last_chunk_upload_time: Instant,

    // When dfs worker failed to persist chunk, the healthy would be set to false and it will
    // not be recovered until next success snapshot, so we skip the epoch before the next
    // snapshot.
    skip_sync_before_epoch: u32,
    statistic: Arc<DfsMeter>,
    enabled: bool,
}

impl ObjectStorageWorker {
    fn reset(&mut self, epoch_id: u32) {
        self.epoch_id = epoch_id;
        self.buf.clear();
        self.async_wal_file = None;
        self.start_off = 0;
        self.sync_off = 0;
    }

    pub(crate) fn new(
        config: LightweightBackupConfig,
        dfs: Arc<dyn Dfs>,
        initially_enabled: bool,
        epoch_id: u32,
        epoch_rotate_len: usize,
        engine_id: Arc<AtomicU64>,
        dfs_worker_healthy: Healthy,
        task_rx: Receiver<ObjectStorageTask>,
        compact_worker_tx: Sender<CompactTask>,
        service_worker_epoch: Arc<AtomicU32>,
        statistic: Arc<DfsMeter>,
    ) -> Self {
        info!("dfs worker config: {:?}", config);
        let wal_chunk_target_file_size = config.wal_chunk_target_file_size;
        let memory_limiter = MemoryLimiter::new(config.memory_limit);
        Self {
            config,
            epoch_id,
            engine_id,
            task_rx,
            compact_worker_tx,
            service_worker_epoch,
            buf: Vec::with_capacity(wal_chunk_target_file_size),
            async_wal_file: None,
            epoch_rotate_len,
            start_off: 0,
            sync_off: 0,
            dfs,
            healthy: dfs_worker_healthy,
            memory_limiter,
            background_uploads: Default::default(),
            upload_results: Default::default(),
            snapshot_state: SnapshotState::Idle,
            persisted_snap_delayed_to_epoch: 0,
            skip_sync_before_epoch: 0,
            statistic,
            last_chunk_upload_time: Instant::now(),
            enabled: initially_enabled,
        }
    }

    // `init` will rebuild the last wal chunk persistence states. If no wal chunk
    // found in the epoch range from `epoch_id - 3` to `epoch_id`, trigger an
    // instant rfengine snapshot.
    pub(crate) fn init(&mut self) -> Result<()> {
        // Wait for node bootstrapped.
        info!("dfs worker wait for store bootstrapped.");
        let store_id = self.wait_for_bootstrapped();
        debug_assert!(store_id > 0);
        info!("{}: dfs worker start init.", store_id);
        let latest_snapshot = self.init_snapshot()?;
        if self.is_snap_lag_too_much() {
            return Err(Error::Dfs("snapshot lag too much".to_string()));
        }
        // WAL chunks after the snapshot manifest epoch are still needed to
        // restore from this snapshot. Start from there so stale delayed chunks
        // are refreshed before S3 lifecycle can reclaim them.
        let mut check_epoch = self.snapshot_wal_check_start_epoch(latest_snapshot.as_ref())?;
        let store_id = self.get_engine_id();
        loop {
            // Do not inspect the open epoch. During process startup the async
            // WAL may still be catching up from the sync WAL, so its current
            // offset is not yet authoritative. Runtime enable follows the same
            // path and lets the ordinary Sync resend the open epoch from offset
            // zero. Overlapping chunks are supported, and the extra upload is
            // acceptable because on-demand backups are infrequent.
            if check_epoch >= self.epoch_id {
                self.refresh_snapshot_if_needed(latest_snapshot.as_ref())?;
                return Ok(());
            }
            let scan_prefix = wal_chunk_file_prefix(store_id, check_epoch);
            info!(
                "{}: rebuild last wal chunk list chunks with prefix {}",
                store_id, scan_prefix
            );

            // Chunks in an epoch should be listed in one iterate.
            let (chunks, has_more) = self.dfs.list_objects("", Some(&scan_prefix), None)?;
            debug_assert_eq!(has_more, None);
            let chunk_metas: Vec<WalChunkMeta> = chunks
                .iter()
                .filter_map(|x| {
                    x.key
                        .clone()
                        .try_into()
                        .map_err(|e| warn!("skip invalid WAL chunk: {:?}", e))
                        .ok()
                })
                .collect();
            let (integral_chunks, _last_end_off, has_last) =
                get_integral_wal_chunks(&chunk_metas, check_epoch);
            if has_last {
                self.refresh_wal_chunks_if_needed(&integral_chunks, &chunks)?;
            }
            for chunk in integral_chunks {
                self.upload_results.push_back((chunk, true));
            }
            if has_last {
                check_epoch += 1;
                continue;
            }
            // Now the wal chunk of the current epoch is incomplete.
            if check_epoch < self.near_overwritten_epoch() {
                return Err(Error::Dfs("chunk lag too much".to_string()));
            }
            // By reset the epoch to an earlier one, we may rewrite the already uploaded
            // WAL epoch files, but as we handle the overlap in get_integral_wal_chunks,
            // it is ok.
            self.reset(check_epoch);
            self.refresh_snapshot_if_needed(latest_snapshot.as_ref())?;
            return Ok(());
        }
    }

    fn need_snapshot_after_init(&self) -> bool {
        self.persisted_snap_delayed_to_epoch + EPOCH_SNAPSHOT_LEN <= self.epoch_id
    }

    fn init_snapshot(&mut self) -> Result<Option<SnapshotObject>> {
        let prefix = self.dfs.get_prefix();
        let store_id = self.get_engine_id();
        match find_latest_snapshot(self.dfs.clone(), &prefix, store_id, self.epoch_id) {
            Ok(snapshot) => {
                if let Some(snapshot) = &snapshot {
                    self.persisted_snap_delayed_to_epoch = snapshot.snap_delayed_to_epoch;
                }
                Ok(snapshot)
            }
            Err(err) => {
                error!("{}: failed to find snapshot key: {}", store_id, err);
                Err(err)
            }
        }
    }

    fn refresh_snapshot_if_needed(&self, snapshot: Option<&SnapshotObject>) -> Result<()> {
        if self.config.snapshot_refresh_interval.is_none() {
            return Ok(());
        }
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        let meta_key =
            snapshot_store_meta_key(self.get_engine_id(), snapshot.snap_delayed_to_epoch);
        // Meta is uploaded before rlog and can be older when rlog upload is
        // slow, so evaluate each object's last_modified independently.
        let meta_last_modified = self.object_last_modified(&meta_key)?;
        if self.object_exceeds_refresh_interval(&meta_last_modified) {
            // Meta is tiny; pass size 0 for the backend check.
            self.refresh_object(&meta_key, 0)?;
        }
        if self.object_exceeds_refresh_interval(&snapshot.last_modified) {
            self.refresh_object(&snapshot.key, snapshot.size)?;
        }
        Ok(())
    }

    /// Returns object `last_modified` for `relative_key`, or errors if missing.
    fn object_last_modified(&self, relative_key: &str) -> Result<String> {
        self.dfs
            .get_runtime()
            .block_on(self.dfs.head_object(relative_key))
            .map(|head| head.last_modified)
            .map_err(|err| {
                Error::Dfs(format!(
                    "failed to head object {} for refresh freshness: {:?}",
                    relative_key, err
                ))
            })
    }

    fn snapshot_wal_check_start_epoch(&self, snapshot: Option<&SnapshotObject>) -> Result<u32> {
        let Some(snapshot) = snapshot else {
            return Ok(1);
        };
        let delayed_to_epoch = snapshot.snap_delayed_to_epoch;
        let meta_key = snapshot_store_meta_key(self.get_engine_id(), delayed_to_epoch);
        let meta_data = self.get_object(&meta_key)?;
        let mut store_meta = StoreBackupMeta::default();
        store_meta
            .merge_from_bytes(meta_data.chunk())
            .map_err(|err| {
                Error::Dfs(format!(
                    "failed to decode snapshot meta {}: {:?}",
                    meta_key, err
                ))
            })?;
        let manifest = store_meta.get_manifest();
        let manifest_epoch = manifest.get_epoch_id();
        let manifest_delayed_to_epoch = get_delayed_to_epoch_id(manifest);
        if manifest_delayed_to_epoch != delayed_to_epoch {
            return Err(Error::Dfs(format!(
                "snapshot meta {} delayed epoch mismatch, key delayed {}, manifest delayed {}",
                meta_key, delayed_to_epoch, manifest_delayed_to_epoch
            )));
        }
        Ok(manifest_epoch.saturating_add(1))
    }

    fn refresh_wal_chunks_if_needed(
        &self,
        integral_chunks: &[WalChunkMeta],
        listed_objects: &[ListObjectContent],
    ) -> Result<()> {
        if self.config.snapshot_refresh_interval.is_none() {
            return Ok(());
        }
        let integral_keys = integral_chunks
            .iter()
            .map(|chunk| chunk.key.as_str())
            .collect::<HashSet<_>>();
        let dfs_prefix = self.dfs.get_prefix();
        for object in listed_objects {
            if integral_keys.contains(object.key.as_str())
                && self.object_exceeds_refresh_interval(&object.last_modified)
            {
                // List returns keys with the DFS prefix; DFS refresh takes a
                // relative key and prepends the prefix itself.
                let relative_key = object
                    .key
                    .strip_prefix(&format!("{dfs_prefix}/"))
                    .unwrap_or(&object.key);
                self.refresh_object(relative_key, object.size)?;
            }
        }
        Ok(())
    }

    fn get_object(&self, key: &str) -> Result<Bytes> {
        let object_key = format!("{}/{}", self.dfs.get_prefix(), key);
        self.dfs
            .get_runtime()
            .block_on(self.dfs.get_object(
                object_key.clone(),
                key.to_owned(),
                GetObjectOptions::default(),
            ))
            .map_err(|err| Error::Dfs(format!("failed to get object {}: {:?}", object_key, err)))
    }

    fn object_exceeds_refresh_interval(&self, last_modified: &str) -> bool {
        let Some(refresh_interval) = self.config.snapshot_refresh_interval else {
            return false;
        };
        let last_modified = match DateTime::parse_from_rfc3339(last_modified) {
            Ok(last_modified) => last_modified.with_timezone(&Utc),
            Err(err) => {
                warn!(
                    "{}: failed to parse object last_modified, refresh conservatively",
                    self.get_engine_id();
                    "last_modified" => last_modified,
                    "err" => ?err,
                );
                return true;
            }
        };
        let now = Utc::now();
        let Ok(age) = now.signed_duration_since(last_modified).to_std() else {
            warn!(
                "{}: object last_modified is later than local time, skip refresh",
                self.get_engine_id();
                "last_modified" => last_modified.to_rfc3339(),
                "now" => now.to_rfc3339(),
            );
            return false;
        };
        age > refresh_interval.0
    }

    fn refresh_object(&self, key: &str, size: u64) -> Result<()> {
        info!("{}: refresh object last_modified", self.get_engine_id(); "key" => key, "size" => size);
        self.dfs
            .get_runtime()
            .block_on(self.dfs.refresh_object_timestamp(key, size))
            .map_err(|err| Error::Dfs(format!("failed to refresh object {}: {:?}", key, err)))
    }

    fn wait_for_bootstrapped(&self) -> u64 {
        let mut engine_id = self.get_engine_id();
        while engine_id == 0 {
            std::thread::sleep(std::time::Duration::from_millis(100));
            engine_id = self.get_engine_id();
        }
        engine_id
    }

    pub(crate) fn run(&mut self) {
        if self.enabled {
            self.start(self.service_worker_epoch.load(Ordering::SeqCst));
        } else {
            self.healthy.set_unhealthy();
        }
        loop {
            let recv_res = self.task_rx.recv_timeout(Duration::from_millis(100));
            if self.enabled {
                self.try_wait_uploads();
                self.try_wait_snap_and_recover_healthy();
            }
            let task = match recv_res {
                Ok(task) => task,
                Err(err) => {
                    if err.is_timeout() {
                        continue;
                    }
                    info!("ObjectStorageWorker recv error {:?}", err);
                    return;
                }
            };
            if let ObjectStorageTask::Close = task {
                info!("ObjectStorageWorker close");
                return;
            }
            match task {
                ObjectStorageTask::SetEnabled {
                    transition,
                    callback,
                } => {
                    self.handle_set_enabled(transition, callback);
                }
                ObjectStorageTask::Sync { epoch_id, file_off } => {
                    if !self.enabled {
                        continue;
                    }
                    // TODO: A runtime-enable catch-up can outlive local WAL retention,
                    // leaving the worker exited and unhealthy until process restart.
                    // Automatic recovery is intentionally deferred.
                    if let Err(err) = self.handle_sync(epoch_id, file_off) {
                        error!("dfs worker handle_sync failed, exit"; "err" => ?err);
                        self.set_unhealthy(epoch_id);
                        return;
                    }
                }
                ObjectStorageTask::Rotate {
                    epoch_id,
                    file_off,
                    require_snapshot,
                } => {
                    if !self.enabled {
                        continue;
                    }
                    if self.need_sync_on_rotate(epoch_id, file_off) {
                        info!("{} dfs worker need sync before rotate", self.get_engine_id();
                            "current_epoch" => self.epoch_id, "current_sync_off" => self.sync_off,
                            "epoch_id" => epoch_id, "file_off" => file_off,
                        );
                        if let Err(err) = self.handle_sync(epoch_id, file_off) {
                            error!("dfs worker handle_sync failed, exit"; "err" => ?err);
                            self.set_unhealthy(epoch_id);
                            // Always update epoch_id on rotate, so it cannot
                            // fall behind indefinitely after a failed sync.
                            self.reset(epoch_id + 1);
                            return;
                        }
                    }
                    self.handle_rotate(epoch_id, require_snapshot);
                }
                ObjectStorageTask::Flush(notify) => {
                    if self.enabled {
                        // Flush is ordered after every Sync already forwarded
                        // by the service worker.
                        if !self.buf.is_empty() {
                            self.next_chunk(false);
                        }
                        self.wait_uploads();
                        self.wait_snap_and_recover_healthy();
                    }
                    drop(notify);
                }
                ObjectStorageTask::Snapshot {
                    request_token,
                    result,
                } => {
                    if !self.enabled {
                        continue;
                    }
                    self.handle_snapshot_completion(request_token, result);
                }
                ObjectStorageTask::Close => unreachable!(),
            }
        }
    }

    fn handle_snapshot_completion(
        &mut self,
        request_token: SnapshotRequestToken,
        result: Result<PreparedSnapshot>,
    ) {
        let is_current_request = matches!(
            &self.snapshot_state,
            SnapshotState::Preparing(expected_token) if *expected_token == request_token
        );
        if !is_current_request {
            info!("ignore stale snapshot completion";
                "request_token" => ?request_token,
            );
            return;
        }
        match result {
            Ok(prepared_snap) => self.handle_snapshot(prepared_snap),
            Err(err) => {
                error!("dfs worker prepare snapshot failed, set unhealthy"; "err" => ?err);
                self.set_unhealthy(self.epoch_id);
                self.snapshot_state = SnapshotState::Idle;
            }
        }
    }

    fn handle_set_enabled(
        &mut self,
        transition: ObjectStorageTransition,
        callback: tokio::sync::oneshot::Sender<Result<()>>,
    ) {
        match transition {
            ObjectStorageTransition::Enable { epoch_id } => {
                if self.enabled {
                    let _ = callback.send(Ok(()));
                    return;
                }
                self.enabled = true;
                // Enabling only changes ownership. Let the caller poll health
                // while this worker runs its ordinary initialization below.
                let _ = callback.send(Ok(()));
                self.start(epoch_id);
            }
            ObjectStorageTransition::Disable => {
                if !self.enabled {
                    let _ = callback.send(Ok(()));
                    return;
                }
                self.enabled = false;
                self.stop();
                let _ = callback.send(Ok(()));
            }
        }
    }

    /// Starts one worker generation from the epoch selected by its caller.
    fn start(&mut self, epoch_id: u32) {
        // The normal lifecycle starts only after construction or `stop`, so this state
        // is already clean. Reset it defensively to keep each enable generation
        // independent: stale upload results or snapshot state must not affect
        // initialization or recover the newly enabled worker to healthy.
        self.reset_lifecycle_state();
        self.reset(epoch_id);

        match self.init() {
            Ok(()) => {
                if self.need_snapshot_after_init() {
                    self.request_snapshot();
                }
                info!("dfs worker init ok, set healthy");
                self.healthy.set_healthy();
            }
            Err(err) => {
                error!("dfs worker init failed, keep unhealthy"; "err" => ?err);
                // calling set_unhealthy to update metrics to trigger alarm.
                self.healthy.set_unhealthy();
                // trigger snapshot to recover the healthy.
                self.request_snapshot();
            }
        }
    }

    fn request_snapshot(&mut self) {
        let request_token = SnapshotRequestToken::new_v4();
        if self
            .compact_worker_tx
            .send(CompactTask::PrepareSnapshot(request_token))
            .is_err()
        {
            warn!("snapshot request canceled";
                "engine_id" => self.get_engine_id(),
                "request_token" => ?request_token,
            );
            return;
        }
        self.snapshot_state = SnapshotState::Preparing(request_token);
    }

    fn stop(&mut self) {
        self.reset_lifecycle_state();
        // To clean up buffered wals.
        self.reset(self.epoch_id);
    }

    fn reset_lifecycle_state(&mut self) {
        self.healthy.set_unhealthy();
        self.background_uploads.clear();
        self.upload_results.clear();
        self.snapshot_state = SnapshotState::Idle;
        self.persisted_snap_delayed_to_epoch = 0;
        self.skip_sync_before_epoch = 0;
    }

    fn try_wait_uploads(&mut self) {
        while let Some(upload) = self.background_uploads.pop_front() {
            if !upload.join_handle.is_finished() {
                self.background_uploads.push_front(upload);
                return;
            }
            self.wait_upload(upload);
        }
    }

    fn wait_upload(&mut self, upload: BackgroundWal) {
        let join_res = self.dfs.get_runtime().block_on(upload.join_handle);
        match join_res {
            Ok(Ok(())) => {
                self.upload_results.push_back((upload.chunk, true));
                if let Some(delayed_to_epoch) = self.snapshot_state.get_delayed_to_epoch() {
                    // Try to wake waiting prepared snapshot.
                    let uploading_wal_epoch = self.uploading_wal_epoch().unwrap_or(u32::MAX);
                    if delayed_to_epoch < uploading_wal_epoch {
                        let prepared = self.snapshot_state.take_prepared_snapshot();
                        self.persist_snapshot(prepared);
                    }
                }
            }
            res => {
                error!(
                    "{} dfs worker put WAL chunk {:?} failed, error {:?}",
                    self.get_engine_id(),
                    upload.chunk,
                    res,
                );
                self.set_unhealthy(upload.chunk.epoch);
                self.upload_results.push_back((upload.chunk, false));
                if let Some(delayed_to_epoch) = self.snapshot_state.get_delayed_to_epoch() {
                    error!(
                        "{}: discard waiting snapshot delayed to wal {}",
                        self.get_engine_id(),
                        delayed_to_epoch,
                    );
                    self.snapshot_state = SnapshotState::Idle;
                }
            }
        }
    }

    fn uploading_wal_epoch(&self) -> Option<u32> {
        self.background_uploads.front().map(|w| w.chunk.epoch)
    }

    fn set_unhealthy(&mut self, failed_epoch: u32) {
        let next_snap_epoch = Manifest::next_snapshot_epoch(failed_epoch);
        if self.skip_sync_before_epoch < next_snap_epoch + 1 {
            self.skip_sync_before_epoch = next_snap_epoch + 1;
        }
        self.healthy.set_unhealthy();
        fail_point!(
            "dfs_worker_set_unhealthy",
            failpoint_target_matches_store(self.get_engine_id()),
            |_| {}
        );
    }

    fn try_wait_snap_and_recover_healthy(&mut self) {
        if self.snapshot_state.is_persisting_finished() != Some(true) {
            return;
        }
        self.wait_snap_and_recover_healthy();
    }

    fn wait_snap_and_recover_healthy(&mut self) {
        let Some(snap) = self.snapshot_state.try_take_background_snapshot() else {
            return;
        };
        let join_res = self.dfs.get_runtime().block_on(snap.join_handle);
        match join_res {
            Ok(Ok(())) => {
                info!(
                    "{} dfs worker joined snapshot recovery",
                    self.get_engine_id()
                );
                self.persisted_snap_delayed_to_epoch = snap.delayed_to_epoch_id;
                if !self.healthy.is_healthy() {
                    for (chunk, success) in self.upload_results.iter() {
                        if !success {
                            warn!(
                                "{} dfs worker unable to recover healthy by snapshot {} as chunk {:?} failed",
                                self.get_engine_id(),
                                snap.delayed_to_epoch_id,
                                chunk,
                            );
                            return;
                        }
                    }
                    info!(
                        "{} dfs worker recovered healthy by snapshot {}",
                        self.get_engine_id(),
                        snap.delayed_to_epoch_id
                    );
                    self.healthy.set_healthy();
                    fail_point!(
                        "dfs_worker_recover_healthy",
                        failpoint_target_matches_store(self.get_engine_id()),
                        |_| {}
                    );
                }
            }
            res => {
                error!(
                    "dfs worker put snapshot {} failed, error {:?}",
                    snap.delayed_to_epoch_id, res
                );
                if self.is_snap_lag_too_much() {
                    self.set_unhealthy(snap.delayed_to_epoch_id);
                }
            }
        }
    }

    // Write wal chunk from `start_off` to end of current epoch in a single write.
    fn rebuild_wal_chunk(&mut self) -> Result<()> {
        let store_id = self.get_engine_id();
        let mut fd = fs::File::open(wal_file_name(
            self.config.dir.as_path(),
            self.epoch_id,
            self.epoch_rotate_len,
        ))?;
        if self.start_off > 0 {
            fd.seek(SeekFrom::Start(self.start_off))?;
        }
        let sync_len = fd
            .read_to_end(&mut self.buf)
            .ctx("rebuild_wal_chunk_read_wal")?;
        self.check_overwritten_epoch("rebuild_wal_chunk")?;

        self.sync_off = self.start_off + sync_len as u64;
        info!("{}: rebuild_wal_chunk", store_id; "epoch" => self.epoch_id,
            "start_off" => self.start_off, "sync_off" => self.sync_off);
        let file_key =
            last_wal_chunk_file_key(store_id, self.epoch_id, self.start_off, self.sync_off);
        let chunk = self.take_chunk_data()?;
        let wal_chunk = self.new_wal_chunk(true);
        let fs = self.dfs.clone();
        let mut mem_limiter = self.memory_limiter.clone();
        let stat = Arc::clone(&self.statistic);
        let handle = self.dfs.get_runtime().spawn_blocking(move || {
            let length = chunk.len();
            let _acquired = mem_limiter.acquire(length)?;
            metrics::RFENGINE_DFS_RUNNING_UPLOADS.inc();
            let res = fs
                .put_objects(vec![(file_key, Bytes::from(chunk))])
                .map_err(|err| Error::Dfs(err));
            stat.observe_request(length as u64);
            metrics::RFENGINE_DFS_RUNNING_UPLOADS.dec();
            res
        });
        let bg_upload = BackgroundWal {
            chunk: wal_chunk,
            join_handle: handle,
        };
        self.background_uploads.push_back(bg_upload);
        Ok(())
    }

    fn need_sync_on_rotate(&self, epoch_id: u32, file_off: u64) -> bool {
        if self.skip_sync(epoch_id) {
            return false;
        }
        self.epoch_id < epoch_id || (self.epoch_id == epoch_id && self.sync_off < file_off)
    }

    fn skip_sync(&self, epoch_id: u32) -> bool {
        if epoch_id < self.skip_sync_before_epoch {
            debug_assert!(
                !self.healthy.is_healthy(),
                "{} skip sync epoch {}, skip_sync_before {}",
                self.get_engine_id(),
                epoch_id,
                self.skip_sync_before_epoch,
            );
            return true;
        }
        false
    }

    fn handle_sync(&mut self, epoch_id: u32, file_off: u64) -> Result<()> {
        if self.skip_sync(epoch_id) {
            return Ok(());
        }
        let store_id = self.get_engine_id();

        if (epoch_id, file_off) < (self.epoch_id, self.sync_off) {
            // Happens when in-place restore TiKV store.
            // It's not safe to overwrite the existed remote WAL chunks. Return error and
            // set unhealthy, then wait for next snapshot to become healthy.
            error!("{}: handle_sync for early data", store_id;
                "epoch_id" => epoch_id, "file_off" => file_off,
                "self.epoch_id" => self.epoch_id, "start_off" => self.start_off, "sync_off" => self.sync_off,
            );
            debug_assert!(false);
            return Err(Error::Other("handle_sync for early data".to_string()));
        }

        if epoch_id != self.epoch_id {
            // If epoch is overwritten, the WAL chunks in DFS must be incomplete.
            // Return error to make unhealthy.
            self.check_overwritten_epoch("handle_sync")?;

            // Need to rebuild all previous epoch.
            for rebuild_epoch in self.epoch_id..epoch_id {
                self.rebuild_wal_chunk()?;
                self.reset(rebuild_epoch + 1);
            }
        }
        assert_eq!(epoch_id, self.epoch_id);
        assert!(file_off >= self.sync_off);
        if file_off == self.sync_off {
            // Runtime enable always sends the latest async position. It can
            // already equal the remote tail reconstructed by init.
            return Ok(());
        }

        let sync_len = file_off - self.sync_off;

        if self.should_chunk(sync_len as usize) {
            if let Some(async_wal_file) = &self.async_wal_file {
                // sync data before write to S3, to avoid S3 file ahead of async local file
                // after restart.
                async_wal_file.sync_data()?;
            }
            info!(
                "{}: handle_sync put wal epoch {} start_off {} sync_off {}",
                store_id, epoch_id, self.start_off, self.sync_off
            );
            self.next_chunk(false);
        }

        // Sync WAL of `epoch_id` from `self.sync_off` to file_off
        let async_wal_file = match self.async_wal_file {
            Some(ref mut fd) => fd,
            None => {
                let filename =
                    wal_file_name(self.config.dir.as_path(), epoch_id, self.epoch_rotate_len);
                let fd = fs::File::open(filename)?;
                self.async_wal_file = Some(fd);
                self.async_wal_file.as_mut().unwrap()
            }
        };

        let buf_start = self.buf.len();
        let buf_end = buf_start + sync_len as usize;
        debug!(
            "{}: handle_sync epoch {} from {} to {} buf_start {} buf_end {}",
            store_id, epoch_id, self.sync_off, file_off, buf_start, buf_end
        );
        self.buf.resize(buf_end, 0);
        async_wal_file
            .read_exact_at(&mut self.buf[buf_start..buf_end], self.sync_off)
            .ctx("handle_sync_read_async_wal")?;
        self.check_overwritten_epoch("handle_sync")?;

        // Update the sync offset.
        self.sync_off = file_off;
        Ok(())
    }

    // The epoch <= `overwritten_epoch` is overwritten and should not read.
    #[inline]
    fn overwritten_epoch(&self) -> u32 {
        self.service_worker_epoch
            .load(Ordering::SeqCst)
            .saturating_sub(self.epoch_rotate_len as u32)
    }

    // `service_worker_epoch - 3` (`self.epoch_rotate_len - 1` == 3) is the cut-off
    // value and would be overwritten soon.
    // So `service_worker_epoch - 2` is used.
    #[inline]
    fn near_overwritten_epoch(&self) -> u32 {
        self.service_worker_epoch
            .load(Ordering::SeqCst)
            .saturating_sub(self.epoch_rotate_len as u32 - 2)
    }

    fn check_overwritten_epoch(&self, ctx: &str) -> Result<()> {
        let overwritten_epoch = self.overwritten_epoch();
        if self.epoch_id <= overwritten_epoch {
            error!("{}: {}: epoch is overwritten", self.get_engine_id(), ctx;
                    "dfs_worker.epoch" => self.epoch_id, "overwritten_epoch" => overwritten_epoch);
            Err(Error::Other(format!("{ctx}: epoch is overwritten")))
        } else {
            Ok(())
        }
    }

    fn handle_rotate(&mut self, epoch_id: u32, require_snapshot: bool) {
        debug!("{}: handle_rotate epoch {}", self.get_engine_id(), epoch_id);
        if self.skip_sync_before_epoch <= epoch_id {
            // Call next_chunk even self.buf is empty. This can cover the case the last
            // chunk flushed during stop with no `.last` suffix.
            self.next_chunk(true);
        }
        self.reset(epoch_id + 1);
        if require_snapshot {
            self.request_snapshot();
            return;
        }
        if epoch_id.is_multiple_of(EPOCH_SNAPSHOT_LEN) {
            if !matches!(self.snapshot_state, SnapshotState::Idle) {
                warn!(
                    "{}: snapshot state is not idle, skip snap epoch {}",
                    self.get_engine_id(),
                    epoch_id
                );
                return;
            }
            self.request_snapshot();
        }
    }

    fn is_snap_lag_too_much(&self) -> bool {
        self.persisted_snap_delayed_to_epoch + MAX_EPOCH_BACKWARD <= self.epoch_id
    }

    fn handle_snapshot(&mut self, prepared_snap: PreparedSnapshot) {
        let uploading_wal_epoch = self.uploading_wal_epoch().unwrap_or(u32::MAX);
        if prepared_snap.get_delayed_to_epoch() >= uploading_wal_epoch {
            // wait for the delayed wal epoches to finish upload to eliminate the
            // possibility that the delayed wal may fail.
            self.snapshot_state = SnapshotState::WaitingWal(prepared_snap);
            return;
        }
        self.persist_snapshot(prepared_snap);
    }

    fn persist_snapshot(&mut self, prepared_snap: PreparedSnapshot) {
        let engine_id = self.get_engine_id();
        let delayed_to_epoch_id = prepared_snap.get_delayed_to_epoch();
        let store_meta = prepared_snap.store_meta;
        let prepared_rlog_obj = prepared_snap.rlog_obj;
        let epoch_id = store_meta.epoch;
        self.upload_results.retain(|(wal, _)| wal.epoch > epoch_id);
        // Make sure all the delayed wal chunks has been successfully written to
        // Dfs So we can be sure the snapshot is valid.
        let all_delayed_epoch_persisted = self
            .upload_results
            .iter()
            .all(|(wal, ok)| *ok || wal.epoch > delayed_to_epoch_id);
        if !all_delayed_epoch_persisted {
            debug_assert!(!self.healthy.is_healthy());
            error!(
                "{}: skip persist snapshot as delayed wal failed to upload",
                engine_id
            );
            self.snapshot_state = SnapshotState::Idle;
            return;
        }

        // `rlog_obj` should be written to DFS at the end, as we scan for latest
        // snapshot by the rlog object.
        // See https://github.com/tidbcloud/cloud-storage-engine/issues/1840.
        let dfs = self.dfs.clone();
        let stat = Arc::clone(&self.statistic);
        let join_handle: JoinHandle<Result<()>> =
            self.dfs.get_runtime().spawn_blocking(move || {
                // Also need snapshot backup_meta. Use delayed_to_epoch_id.
                let meta_key = snapshot_store_meta_key(engine_id, delayed_to_epoch_id);
                let meta_data = Bytes::from(store_meta.write_to_bytes().unwrap());
                let meta_len = meta_data.len();
                metrics::RFENGINE_DFS_RUNNING_UPLOADS.inc();
                let meta_upload_res = dfs
                    .put_objects(vec![(meta_key.clone(), meta_data)])
                    .map_err(Error::Dfs);
                metrics::RFENGINE_DFS_RUNNING_UPLOADS.dec();
                if let Err(err) = meta_upload_res {
                    error!("{} put snapshot object failed", engine_id;
                        "key" => meta_key,
                        "err" => ?err,
                        "epoch" => epoch_id,
                    );
                    return Err(err);
                }
                stat.observe_request(meta_len as u64);

                let rlog_key = prepared_rlog_obj.key().to_owned();
                let rlog_len = prepared_rlog_obj.len();
                let rlog_upload_res = prepared_rlog_obj.persist_to_dfs(Arc::clone(&dfs));
                if let Err(err) = rlog_upload_res {
                    error!("{} put snapshot object failed", engine_id;
                        "key" => rlog_key,
                        "err" => ?err,
                        "epoch" => epoch_id,
                    );
                    return Err(err);
                }
                stat.observe_request(rlog_len as u64);
                Ok(())
            });
        self.snapshot_state = SnapshotState::Persisting(BackgroundSnapshot {
            delayed_to_epoch_id,
            join_handle,
        });
    }

    pub(crate) fn should_chunk(&mut self, to_read: usize) -> bool {
        if !self.buf.is_empty()
            && self.buf.len() + ChunkHeader::len() + to_read
                > self.config.wal_chunk_target_file_size
        {
            return true;
        }
        if let Some(max_dur) = self.config.flush_chunk_interval {
            if !self.buf.is_empty() && self.last_chunk_upload_time.elapsed() > max_dur.0 {
                return true;
            }
        }
        false
    }

    #[cfg(test)]
    pub(crate) fn set_buf(&mut self, buf: Vec<u8>) {
        self.buf = buf;
        self.sync_off = self.start_off + self.buf.len() as u64;
    }

    pub(crate) fn take_chunk_data(&mut self) -> Result<Vec<u8>> {
        debug_assert_eq!(self.buf.len() as u64, self.sync_off - self.start_off);

        let chunk_header = ChunkHeader::new(self.compression_type());
        let buf_len = self.buf.len();
        let mut chunk = Vec::with_capacity(ChunkHeader::len() + buf_len);
        chunk_header.encode_to(&mut chunk);
        // Get slice of the buffer but keep the memory.
        let res = if self.need_compression() {
            compress_lz4(&self.buf, &mut chunk).map(|_| chunk).map_err(|err| {
                error!("{} take chunk data: compress_lz4 failed", self.get_engine_id(); "err" => ?err);
                Error::Io(IoError::new(err, "compress_chunk".to_string()))
            })
        } else {
            chunk.extend_from_slice(&self.buf);
            Ok(chunk)
        };

        // Always clear the buf. Otherwise, when error occurs, chunks of different epoch
        // will be combined.
        self.buf.clear();
        self.start_off = self.sync_off;
        res
    }

    /// Wait all background uploads to finish.
    fn wait_uploads(&mut self) {
        std::mem::take(&mut self.background_uploads)
            .into_iter()
            .for_each(|upload| self.wait_upload(upload));
    }

    fn new_wal_chunk(&self, rotate: bool) -> WalChunkMeta {
        let store_id = self.get_engine_id();
        let key = if rotate {
            last_wal_chunk_file_key(store_id, self.epoch_id, self.start_off, self.sync_off)
        } else {
            wal_chunk_file_key(store_id, self.epoch_id, self.start_off, self.sync_off)
        };
        WalChunkMeta {
            key,
            epoch: self.epoch_id,
            start_off: self.start_off,
            end_off: self.sync_off,
            last: rotate,
        }
    }

    fn next_chunk(&mut self, rotate: bool) {
        self.last_chunk_upload_time = Instant::now();
        let store_id = self.get_engine_id();
        let wal_chunk = self.new_wal_chunk(rotate);
        let file_key = wal_chunk.key.clone();
        let buf_len = self.buf.len();
        let chunk_res = self.take_chunk_data();
        // chunk_res return only compress_lz4 error which is very unlikely.
        // So we keep the the error handling logic in one place for simplicity.
        let fs = self.dfs.clone();
        let mut mem_limiter = self.memory_limiter.clone();
        let stat = Arc::clone(&self.statistic);
        let handle = {
            self.dfs.get_runtime().spawn_blocking(move || {
                let chunk = chunk_res?;
                let length = chunk.len();
                info!(
                    "{}: put wal chunk {} len {} compress len {}",
                    store_id,
                    file_key,
                    ChunkHeader::len() + buf_len,
                    length
                );
                let _acquired = mem_limiter.acquire(length)?;
                fail_point!(
                    "dfs_worker_put_wal_chunk_error",
                    failpoint_target_matches_store(store_id),
                    |_| Err(Error::Dfs("dfs_worker_put_wal_chunk_error".to_string()))
                );
                metrics::RFENGINE_DFS_RUNNING_UPLOADS.inc();
                let res = fs
                    .put_objects(vec![(file_key, Bytes::from(chunk))])
                    .map_err(|err| Error::Dfs(err));
                stat.observe_request(length as u64);
                metrics::RFENGINE_DFS_RUNNING_UPLOADS.dec();
                res
            })
        };
        let bg_upload = BackgroundWal {
            chunk: wal_chunk,
            join_handle: handle,
        };
        self.background_uploads.push_back(bg_upload);
    }

    fn need_compression(&self) -> bool {
        self.config.compression_type != CompressionType::NoCompression
    }

    fn compression_type(&self) -> CompressionType {
        self.config.compression_type
    }

    fn get_engine_id(&self) -> u64 {
        self.engine_id.load(Ordering::Acquire)
    }
}

// More data will be appended to epoch_wal after call this, so return BytesMut.
pub fn assemble_wal_chunks(chunks: Vec<Bytes>) -> Result<BytesMut> {
    let mut epoch_wal = BytesMut::new();
    for chunk in chunks.into_iter() {
        epoch_wal.put(decompress_wal_chunk(&chunk)?);
    }
    Ok(epoch_wal)
}

pub fn decompress_wal_chunk(chunk: &Bytes) -> Result<Bytes> {
    // Read chunk header.
    let header = ChunkHeader::decode(chunk.slice(0..ChunkHeader::len()).chunk())?;
    let decompressed_data = match header.compression_type {
        CompressionType::Lz4Compression => {
            Bytes::from(decompress_lz4(chunk.slice(ChunkHeader::len()..).chunk())?)
        }
        CompressionType::NoCompression => chunk.slice(ChunkHeader::len()..),
    };
    Ok(decompressed_data)
}

pub fn convert_to_decompressed_wal_chunk(chunk: Bytes) -> Result<Bytes> {
    let header = ChunkHeader::decode(chunk.slice(0..ChunkHeader::len()).chunk())?;
    match header.compression_type {
        CompressionType::Lz4Compression => {
            let src = chunk.slice(ChunkHeader::len()..);

            let decompressed_size = get_lz4_decompressed_size(&src).ctx("get_decompressed_size")?;
            let cap = ChunkHeader::len() + decompressed_size;
            let mut buffer = Vec::with_capacity(cap);

            let chunk_header = ChunkHeader::new(CompressionType::NoCompression);
            chunk_header.encode_to(&mut buffer);
            buffer.resize(cap, 0);
            let size = decompress_lz4_to_buffer(&src, &mut buffer[ChunkHeader::len()..])
                .ctx("decompress_to_buffer")?;
            debug_assert_eq!(size, decompressed_size);

            Ok(Bytes::from(buffer))
        }
        CompressionType::NoCompression => Ok(chunk),
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(u32)]
pub enum CompressionType {
    NoCompression,
    Lz4Compression,
    // Add more compression types here.
}

impl CompressionType {
    pub fn from(v: u32) -> CompressionType {
        match v {
            0 => CompressionType::NoCompression,
            1 => CompressionType::Lz4Compression,
            _ => panic!("unknown compression type"),
        }
    }

    pub fn to(&self) -> u32 {
        match self {
            CompressionType::NoCompression => 0,
            CompressionType::Lz4Compression => 1,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(u32)]
enum ChunkVersion {
    V1 = 1,
}

impl From<u32> for ChunkVersion {
    fn from(v: u32) -> ChunkVersion {
        match v {
            1 => ChunkVersion::V1,
            _ => panic!("unknown chunk version"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct ChunkHeader {
    version: ChunkVersion,
    pub compression_type: CompressionType,
}

impl ChunkHeader {
    pub fn new(compression_type: CompressionType) -> Self {
        Self {
            version: ChunkVersion::V1,
            compression_type,
        }
    }

    pub const fn len() -> usize {
        8
    }

    pub fn encode_to(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.version as u32);
        buf.put_u32_le(self.compression_type as u32);
    }

    pub fn decode(mut buf: &[u8]) -> Result<Self> {
        if buf.len() < Self::len() {
            return Err(Error::Corruption {
                msg: format!("chunk header mismatch: len {}", buf.len()),
                epoch_id: 0,
                offset: 0,
                data: buf.to_vec(),
            });
        }

        let version = ChunkVersion::from(buf.get_u32_le());
        if version != ChunkVersion::V1 {
            return Err(Error::Corruption {
                msg: format!("chunk version mismatch: version {:?}", version),
                epoch_id: 0,
                offset: 0,
                data: buf.to_vec(),
            });
        }
        let compression_type = CompressionType::from(buf.get_u32_le());
        Ok(Self {
            version,
            compression_type,
        })
    }
}

#[derive(Debug)]
pub(crate) enum ObjectStorageTask {
    // Transition the worker enabled state; the callback is invoked once the
    // transition completes.
    SetEnabled {
        transition: ObjectStorageTransition,
        callback: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Sync {
        epoch_id: u32,
        file_off: u64,
    }, // Sync the `epoch_id` wal file to `file_off`.
    Rotate {
        epoch_id: u32,
        file_off: u64,
        require_snapshot: bool,
    }, // Rotate to next epoch.
    Snapshot {
        request_token: SnapshotRequestToken,
        result: Result<PreparedSnapshot>,
    },
    Flush(NotifyOnDrop), // Trigger flush the last chunk, mainly for test.
    Close,
}

/// Runtime DFS worker ownership transition.
#[derive(Debug)]
pub(crate) enum ObjectStorageTransition {
    Enable { epoch_id: u32 },
    Disable,
}

pub(crate) struct PreparedSnapshot {
    pub(crate) store_meta: StoreBackupMeta,
    pub(crate) rlog_obj: PreparedSnapshotRlogObject,
}

impl PreparedSnapshot {
    fn get_delayed_to_epoch(&self) -> u32 {
        get_delayed_to_epoch_id(self.store_meta.get_manifest())
    }
}

impl Debug for PreparedSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PreparedSnapshot epoch {}", self.store_meta.epoch)
    }
}

/// Healthy is read by ServiceWorker on handle backup request.
/// On start up the default healthy is false until the DfsWorker init.
/// When dfs worker failed to persist the WAL chunk or snapshot, it is set to
/// unhealthy. It will be recovered to healthy after persisted a snapshot.
#[derive(Clone)]
pub(crate) struct Healthy(Arc<AtomicBool>);

impl Default for Healthy {
    fn default() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }
}

impl Healthy {
    pub(crate) fn set_healthy(&self) {
        RFENGINE_DFS_WORKER_HEALTHY_GAUGE.set(1);
        self.0.store(true, Ordering::Release);
    }

    pub(crate) fn set_unhealthy(&self) {
        RFENGINE_DFS_WORKER_HEALTHY_GAUGE.set(0);
        self.0.store(false, Ordering::Release);
        warn!("dfs worker unhealthy");
        #[cfg(feature = "testexport")]
        {
            crate::metrics::RFENGINE_DFS_WORKER_BECOME_UNHEALTHY_COUNTER.inc();
        }
    }

    pub(crate) fn is_healthy(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[derive(Clone)]
struct MemoryLimiter {
    available: Arc<AtomicI64>, // Use i64 to avoid overflow.
}

impl MemoryLimiter {
    fn new(cap: usize) -> Self {
        Self {
            available: Arc::new(AtomicI64::new(cap as i64)),
        }
    }

    // Mutable ref to ensure that it's used in single threading-context. As the
    // get-and-set is not atomic.
    fn acquire(&mut self, request: usize) -> Result<MemoryLimiterGuard> {
        let available = self.available.load(Ordering::Acquire);
        if available >= request as i64 {
            self.available.fetch_sub(request as i64, Ordering::AcqRel);
            Ok(MemoryLimiterGuard {
                limiter: self.clone(),
                request,
            })
        } else {
            Err(Error::MemoryLimitExceed { request, available })
        }
    }

    fn release(&self, request: usize) {
        self.available.fetch_add(request as i64, Ordering::AcqRel);
    }
}

struct MemoryLimiterGuard {
    limiter: MemoryLimiter,
    request: usize,
}

impl Drop for MemoryLimiterGuard {
    fn drop(&mut self) {
        self.limiter.release(self.request);
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Mutex, mpsc as std_mpsc},
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use engine_traits::ListObjectContent;
    use kvengine::dfs::{
        DFSConfig, MultipartUploadPart, Options, S3_REFRESH_OBJECT_SIZE_LIMIT, new_dfs_from_config,
    };
    use rand::prelude::*;

    use super::*;
    use crate::MAX_SNAPSHOT_RLOG_OBJECT_SIZE;

    const TEST_DFS_PREFIX: &str = "default";

    fn test_full_object_key(key: &str) -> String {
        format!("{TEST_DFS_PREFIX}/{key}")
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum UploadCall {
        Put {
            key: String,
            len: usize,
        },
        Begin {
            key: String,
        },
        Part {
            key: String,
            part_number: u64,
            len: usize,
        },
        Complete {
            key: String,
            parts: Vec<MultipartUploadPart>,
        },
        Refresh {
            key: String,
        },
    }

    struct SnapshotUploadTestDfs {
        runtime: tokio::runtime::Runtime,
        calls: Mutex<Vec<UploadCall>>,
        objects: Mutex<Vec<ListObjectContent>>,
        object_data: Mutex<HashMap<String, Bytes>>,
    }

    impl SnapshotUploadTestDfs {
        fn new() -> Self {
            Self {
                runtime: tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap(),
                calls: Mutex::new(vec![]),
                objects: Mutex::new(vec![]),
                object_data: Mutex::new(HashMap::new()),
            }
        }

        fn calls(&self) -> Vec<UploadCall> {
            self.calls.lock().unwrap().clone()
        }

        fn set_objects(&self, objects: Vec<ListObjectContent>) {
            *self.objects.lock().unwrap() = objects;
        }

        fn set_object_data(&self, key: String, data: Bytes) {
            self.object_data.lock().unwrap().insert(key, data);
        }

        fn record(&self, call: UploadCall) {
            self.calls.lock().unwrap().push(call);
        }
    }

    #[async_trait]
    impl Dfs for SnapshotUploadTestDfs {
        async fn exists(&self, _file_id: u64, _opts: Options) -> kvengine::dfs::Result<bool> {
            Err(kvengine::dfs::Error::Other(
                "exists is unsupported in SnapshotUploadTestDfs".to_string(),
            ))
        }

        async fn size(&self, _file_id: u64, _opts: Options) -> kvengine::dfs::Result<u64> {
            Err(kvengine::dfs::Error::Other(
                "size is unsupported in SnapshotUploadTestDfs".to_string(),
            ))
        }

        async fn read_file(&self, _file_id: u64, _opts: Options) -> kvengine::dfs::Result<Bytes> {
            Err(kvengine::dfs::Error::Other(
                "read_file is unsupported in SnapshotUploadTestDfs".to_string(),
            ))
        }

        async fn create(
            &self,
            _file_id: u64,
            _data: Bytes,
            _opts: Options,
        ) -> kvengine::dfs::Result<()> {
            Err(kvengine::dfs::Error::Other(
                "create is unsupported in SnapshotUploadTestDfs".to_string(),
            ))
        }

        async fn remove(&self, _file_id: u64, _file_len: Option<u64>, _opts: Options) {}

        async fn permanently_remove(
            &self,
            _file_id: u64,
            _opts: Options,
        ) -> kvengine::dfs::Result<()> {
            Err(kvengine::dfs::Error::Other(
                "permanently_remove is unsupported in SnapshotUploadTestDfs".to_string(),
            ))
        }

        fn get_runtime(&self) -> &tokio::runtime::Runtime {
            &self.runtime
        }

        fn get_prefix(&self) -> String {
            TEST_DFS_PREFIX.to_string()
        }

        fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
            for (key, data) in objects {
                self.record(UploadCall::Put {
                    key,
                    len: data.len(),
                });
            }
            Ok(())
        }

        fn list_objects(
            &self,
            start_after: &str,
            prefix: Option<&str>,
            max_keys: Option<u32>,
        ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
            // Match real S3: StartAfter is `{prefix}{start_after}` and exclusive.
            // Callers pass relative prefixes; returned keys include the DFS prefix.
            let list_prefix = prefix.unwrap_or("");
            let exclusive_after = format!("{list_prefix}{start_after}");
            let mut objects = self
                .objects
                .lock()
                .unwrap()
                .iter()
                .filter(|object| object.key.as_str() > exclusive_after.as_str())
                .filter(|object| prefix.is_none_or(|prefix| object.key.starts_with(prefix)))
                .cloned()
                .map(|mut object| {
                    object.key = test_full_object_key(&object.key);
                    object
                })
                .collect::<Vec<_>>();
            objects.sort_by(|left, right| left.key.cmp(&right.key));
            if let Some(max_keys) = max_keys {
                objects.truncate(max_keys as usize);
            }
            Ok((objects, None))
        }

        async fn head_object(&self, key: &str) -> kvengine::dfs::Result<kvengine::dfs::HeadObject> {
            self.objects
                .lock()
                .unwrap()
                .iter()
                .find(|object| object.key == key)
                .map(|object| kvengine::dfs::HeadObject {
                    last_modified: object.last_modified.clone(),
                    size: object.size,
                })
                .ok_or_else(|| kvengine::dfs::Error::NoSuchKey(key.to_string()))
        }

        async fn refresh_object_timestamp(
            &self,
            key: &str,
            size: u64,
        ) -> kvengine::dfs::Result<()> {
            kvengine::dfs::check_refresh_object_size(key, size, S3_REFRESH_OBJECT_SIZE_LIMIT)?;
            self.record(UploadCall::Refresh {
                key: key.to_string(),
            });
            Ok(())
        }

        async fn get_object(
            &self,
            key: String,
            _file_name: String,
            _opts: GetObjectOptions,
        ) -> kvengine::dfs::Result<Bytes> {
            let relative_key = key
                .strip_prefix(&format!("{TEST_DFS_PREFIX}/"))
                .unwrap_or(&key);
            self.object_data
                .lock()
                .unwrap()
                .get(relative_key)
                .cloned()
                .ok_or_else(|| kvengine::dfs::Error::Other(format!("object {key} not found")))
        }

        async fn begin_upload(&self, key: &str) -> std::result::Result<String, String> {
            self.record(UploadCall::Begin {
                key: key.to_owned(),
            });
            Ok("upload-id".to_string())
        }

        async fn upload_part(
            &self,
            key: &str,
            _upload_id: &str,
            part_number: u64,
            data: Bytes,
        ) -> std::result::Result<MultipartUploadPart, String> {
            self.record(UploadCall::Part {
                key: key.to_owned(),
                part_number,
                len: data.len(),
            });
            Ok(MultipartUploadPart {
                part_number,
                e_tag: format!("etag-{}", part_number),
                checksum_crc32: None,
            })
        }

        async fn complete_multipart_upload(
            &self,
            key: &str,
            _upload_id: &str,
            parts: Vec<MultipartUploadPart>,
        ) -> std::result::Result<(), String> {
            self.record(UploadCall::Complete {
                key: key.to_owned(),
                parts,
            });
            Ok(())
        }

        async fn abort_multipart_upload(
            &self,
            _key: &str,
            _upload_id: &str,
        ) -> std::result::Result<(), String> {
            Ok(())
        }
    }

    fn new_snapshot_lifecycle_test_worker() -> (
        ObjectStorageWorker,
        tikv_util::mpsc::Receiver<CompactTask>,
        Arc<SnapshotUploadTestDfs>,
    ) {
        let (_, task_rx) = tikv_util::mpsc::unbounded();
        let (compact_tx, compact_rx) = tikv_util::mpsc::unbounded();
        let dfs = Arc::new(SnapshotUploadTestDfs::new());
        let worker = ObjectStorageWorker::new(
            LightweightBackupConfig::new(
                std::env::temp_dir(),
                1024 * 1024,
                0,
                DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE,
                1,
                MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize,
                CompressionType::Lz4Compression,
                CompressionType::Lz4Compression,
                1 << 20,
                None,
                None,
            ),
            dfs.clone(),
            true,
            EPOCH_SNAPSHOT_LEN,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            task_rx,
            compact_tx,
            Arc::new(AtomicU32::new(EPOCH_SNAPSHOT_LEN)),
            Arc::new(DfsMeter::default()),
        );
        (worker, compact_rx, dfs)
    }

    fn new_test_prepared_snapshot() -> PreparedSnapshot {
        let mut manifest = rfenginepb::ChangeSet::default();
        manifest.set_epoch_id(1);
        let mut store_meta = StoreBackupMeta::default();
        store_meta.set_store_id(1);
        store_meta.set_epoch(1);
        store_meta.set_manifest(manifest);
        PreparedSnapshot {
            store_meta,
            rlog_obj: PreparedSnapshotRlogObject::Inline {
                key: "snapshot-rlog".to_string(),
                data: Bytes::from_static(b"rlog"),
            },
        }
    }

    fn take_snapshot_request(
        compact_rx: &tikv_util::mpsc::Receiver<CompactTask>,
    ) -> SnapshotRequestToken {
        match compact_rx.recv().unwrap() {
            CompactTask::PrepareSnapshot(request_token) => request_token,
            _ => panic!("expected snapshot request"),
        }
    }

    #[test]
    fn test_init_refreshes_stale_snapshot_meta_and_integral_wal_chunks() {
        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.snapshot_refresh_interval = Some(ReadableDuration::secs(24 * 60 * 60));
        let snapshot_manifest_epoch = EPOCH_SNAPSHOT_LEN - 3;
        let snapshot_delayed_to_epoch = EPOCH_SNAPSHOT_LEN - 1;
        let current_epoch = EPOCH_SNAPSHOT_LEN + 2;
        worker.epoch_id = current_epoch;
        worker
            .service_worker_epoch
            .store(current_epoch, Ordering::SeqCst);
        let wal_keys = (snapshot_manifest_epoch + 1..current_epoch)
            .map(|epoch| crate::last_wal_chunk_file_key(1, epoch, 0, u64::from(epoch)))
            .collect::<Vec<_>>();
        let mut manifest = rfenginepb::ChangeSet::default();
        manifest.set_epoch_id(snapshot_manifest_epoch);
        manifest.set_delayed_epoches(snapshot_delayed_to_epoch - snapshot_manifest_epoch);
        let mut store_meta = StoreBackupMeta::default();
        store_meta.set_store_id(1);
        store_meta.set_epoch(snapshot_manifest_epoch);
        store_meta.set_manifest(manifest);
        dfs.set_object_data(
            crate::snapshot_store_meta_key(1, snapshot_delayed_to_epoch),
            Bytes::from(store_meta.write_to_bytes().unwrap()),
        );
        let old_last_modified = (chrono::Utc::now() - chrono::Duration::hours(25)).to_rfc3339();
        let ignored_overlap_wal = crate::wal_chunk_file_key(1, snapshot_manifest_epoch + 1, 0, 1);
        let mut objects = vec![
            ListObjectContent {
                key: crate::snapshot_store_meta_key(1, snapshot_delayed_to_epoch),
                last_modified: old_last_modified.clone(),
                ..Default::default()
            },
            ListObjectContent {
                key: crate::snapshot_rlog_key(1, snapshot_delayed_to_epoch),
                last_modified: old_last_modified.clone(),
                ..Default::default()
            },
            ListObjectContent {
                key: ignored_overlap_wal,
                last_modified: old_last_modified.clone(),
                ..Default::default()
            },
        ];
        objects.extend(wal_keys.iter().map(|key| ListObjectContent {
            key: key.clone(),
            last_modified: old_last_modified.clone(),
            ..Default::default()
        }));
        dfs.set_objects(objects);

        worker.start(current_epoch);

        assert!(compact_rx.try_recv().is_err());
        assert_eq!(
            worker.persisted_snap_delayed_to_epoch,
            snapshot_delayed_to_epoch
        );
        assert!(worker.healthy.is_healthy());
        let mut expected_calls = wal_keys
            .into_iter()
            .map(|wal| UploadCall::Refresh { key: wal })
            .collect::<Vec<_>>();
        expected_calls.extend([
            UploadCall::Refresh {
                key: crate::snapshot_store_meta_key(1, snapshot_delayed_to_epoch),
            },
            UploadCall::Refresh {
                key: crate::snapshot_rlog_key(1, snapshot_delayed_to_epoch),
            },
        ]);
        assert_eq!(dfs.calls(), expected_calls);
    }

    #[test]
    fn test_init_requests_snapshot_when_stale_snapshot_rlog_is_too_large_to_refresh() {
        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.snapshot_refresh_interval = Some(ReadableDuration::secs(24 * 60 * 60));
        let snapshot_epoch = EPOCH_SNAPSHOT_LEN - 1;
        let current_epoch = snapshot_epoch + 1;
        worker.epoch_id = current_epoch;
        worker
            .service_worker_epoch
            .store(current_epoch, Ordering::SeqCst);
        let mut manifest = rfenginepb::ChangeSet::default();
        manifest.set_epoch_id(snapshot_epoch);
        let mut store_meta = StoreBackupMeta::default();
        store_meta.set_store_id(1);
        store_meta.set_epoch(snapshot_epoch);
        store_meta.set_manifest(manifest);
        dfs.set_object_data(
            crate::snapshot_store_meta_key(1, snapshot_epoch),
            Bytes::from(store_meta.write_to_bytes().unwrap()),
        );
        let old_last_modified = (chrono::Utc::now() - chrono::Duration::hours(25)).to_rfc3339();
        let fresh_last_modified = chrono::Utc::now().to_rfc3339();
        dfs.set_objects(vec![
            ListObjectContent {
                key: crate::snapshot_store_meta_key(1, snapshot_epoch),
                last_modified: fresh_last_modified,
                ..Default::default()
            },
            ListObjectContent {
                key: crate::snapshot_rlog_key(1, snapshot_epoch),
                last_modified: old_last_modified,
                size: S3_REFRESH_OBJECT_SIZE_LIMIT + 1,
                ..Default::default()
            },
        ]);

        worker.start(current_epoch);

        take_snapshot_request(&compact_rx);
        assert!(!worker.healthy.is_healthy());
        assert_eq!(worker.persisted_snap_delayed_to_epoch, snapshot_epoch);
        // Fresh meta is skipped; oversized rlog fails size check before copy.
        assert!(dfs.calls().is_empty());
    }

    #[test]
    fn test_init_refreshes_stale_snapshot_meta_when_rlog_is_fresh() {
        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.snapshot_refresh_interval = Some(ReadableDuration::secs(24 * 60 * 60));
        let snapshot_epoch = EPOCH_SNAPSHOT_LEN - 1;
        let current_epoch = snapshot_epoch + 1;
        worker.epoch_id = current_epoch;
        worker
            .service_worker_epoch
            .store(current_epoch, Ordering::SeqCst);
        let mut manifest = rfenginepb::ChangeSet::default();
        manifest.set_epoch_id(snapshot_epoch);
        let mut store_meta = StoreBackupMeta::default();
        store_meta.set_store_id(1);
        store_meta.set_epoch(snapshot_epoch);
        store_meta.set_manifest(manifest);
        dfs.set_object_data(
            crate::snapshot_store_meta_key(1, snapshot_epoch),
            Bytes::from(store_meta.write_to_bytes().unwrap()),
        );
        let old_last_modified = (chrono::Utc::now() - chrono::Duration::hours(25)).to_rfc3339();
        let fresh_last_modified = chrono::Utc::now().to_rfc3339();
        dfs.set_objects(vec![
            ListObjectContent {
                key: crate::snapshot_store_meta_key(1, snapshot_epoch),
                last_modified: old_last_modified,
                ..Default::default()
            },
            ListObjectContent {
                key: crate::snapshot_rlog_key(1, snapshot_epoch),
                last_modified: fresh_last_modified,
                ..Default::default()
            },
        ]);

        worker.start(current_epoch);

        assert!(compact_rx.try_recv().is_err());
        assert!(worker.healthy.is_healthy());
        assert_eq!(worker.persisted_snap_delayed_to_epoch, snapshot_epoch);
        assert_eq!(
            dfs.calls(),
            vec![UploadCall::Refresh {
                key: crate::snapshot_store_meta_key(1, snapshot_epoch),
            }]
        );
    }

    fn pause_background_completion(
        dfs: &SnapshotUploadTestDfs,
    ) -> (
        tokio::sync::oneshot::Sender<Result<()>>,
        JoinHandle<Result<()>>,
        std_mpsc::Receiver<()>,
    ) {
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (started_tx, started_rx) = std_mpsc::channel();
        let (completed_tx, completed_rx) = std_mpsc::channel();
        let join_handle = dfs.get_runtime().spawn(async move {
            started_tx.send(()).unwrap();
            let result = release_rx.await.unwrap();
            completed_tx.send(()).unwrap();
            result
        });
        dfs.get_runtime().block_on(async {
            tokio::task::yield_now().await;
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        (release_tx, join_handle, completed_rx)
    }

    #[derive(Clone, Copy, Debug)]
    enum PausedSnapshotStage {
        Preparing,
        WaitingWal,
        Persisting,
    }

    #[test]
    fn test_stale_snapshot_completions_do_not_change_reenabled_worker() {
        for paused_stage in [
            PausedSnapshotStage::Preparing,
            PausedSnapshotStage::WaitingWal,
            PausedSnapshotStage::Persisting,
        ] {
            for completion_succeeds in [true, false] {
                let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();

                worker.request_snapshot();
                let stale_request_token = take_snapshot_request(&compact_rx);
                let paused_background = match paused_stage {
                    PausedSnapshotStage::Preparing => None,
                    PausedSnapshotStage::WaitingWal => {
                        let (release, join_handle, completed) =
                            pause_background_completion(dfs.as_ref());
                        worker.background_uploads.push_back(BackgroundWal {
                            chunk: WalChunkMeta {
                                key: "stale-wal".to_string(),
                                epoch: 1,
                                start_off: 0,
                                end_off: 1,
                                last: true,
                            },
                            join_handle,
                        });
                        worker.handle_snapshot(new_test_prepared_snapshot());
                        assert!(matches!(
                            &worker.snapshot_state,
                            SnapshotState::WaitingWal(_)
                        ));
                        Some((release, completed))
                    }
                    PausedSnapshotStage::Persisting => {
                        let (release, join_handle, completed) =
                            pause_background_completion(dfs.as_ref());
                        worker.snapshot_state = SnapshotState::Persisting(BackgroundSnapshot {
                            delayed_to_epoch_id: 1,
                            join_handle,
                        });
                        Some((release, completed))
                    }
                };

                let (disable_callback, _disable_result) = tokio::sync::oneshot::channel();
                worker.handle_set_enabled(ObjectStorageTransition::Disable, disable_callback);
                let (enable_callback, _enable_result) = tokio::sync::oneshot::channel();
                worker.handle_set_enabled(
                    ObjectStorageTransition::Enable {
                        epoch_id: EPOCH_SNAPSHOT_LEN,
                    },
                    enable_callback,
                );
                let current_request_token = take_snapshot_request(&compact_rx);
                assert!(matches!(
                    &worker.snapshot_state,
                    SnapshotState::Preparing(request_token)
                        if *request_token == current_request_token
                ));
                assert!(!worker.healthy.is_healthy());

                if let Some((release, completed)) = paused_background {
                    let result = if completion_succeeds {
                        Ok(())
                    } else {
                        Err(Error::Dfs("stale snapshot completion".to_string()))
                    };
                    release.send(result).unwrap();
                    dfs.get_runtime().block_on(async {
                        tokio::task::yield_now().await;
                    });
                    completed.recv_timeout(Duration::from_secs(1)).unwrap();
                    worker.try_wait_uploads();
                    worker.try_wait_snap_and_recover_healthy();
                } else {
                    let result = if completion_succeeds {
                        Ok(new_test_prepared_snapshot())
                    } else {
                        Err(Error::Dfs("stale snapshot completion".to_string()))
                    };
                    worker.handle_snapshot_completion(stale_request_token, result);
                }

                assert!(
                    matches!(
                        &worker.snapshot_state,
                        SnapshotState::Preparing(request_token)
                            if *request_token == current_request_token
                    ),
                    "stage {:?}, completion_succeeds {}",
                    paused_stage,
                    completion_succeeds,
                );
                assert!(
                    !worker.healthy.is_healthy(),
                    "stage {:?}, completion_succeeds {}",
                    paused_stage,
                    completion_succeeds,
                );
                assert_eq!(worker.skip_sync_before_epoch, 0);
                assert_eq!(worker.persisted_snap_delayed_to_epoch, 0);
                assert!(worker.background_uploads.is_empty());
                assert!(worker.upload_results.is_empty());
                assert!(dfs.calls().is_empty());
            }
        }
    }

    #[test]
    fn test_runtime_enable_uses_captured_writer_epoch_after_init_failure() {
        // Given a disabled worker whose captured WAL position trails shared progress.
        let tmp_dir = tempfile::tempdir().unwrap();
        let wal_data = vec![7; 1024];
        fs::write(wal_file_name(tmp_dir.path(), 75, 4), &wal_data).unwrap();
        let (_, task_rx) = tikv_util::mpsc::unbounded();
        let (compact_tx, _compact_rx) = tikv_util::mpsc::unbounded();
        let mut worker = ObjectStorageWorker::new(
            LightweightBackupConfig::new(
                tmp_dir.path().to_path_buf(),
                1024 * 1024,
                0,
                DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE,
                1,
                MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize,
                CompressionType::Lz4Compression,
                CompressionType::Lz4Compression,
                1 << 20,
                None,
                None,
            ),
            Arc::new(SnapshotUploadTestDfs::new()),
            false,
            75,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            task_rx,
            compact_tx,
            Arc::new(AtomicU32::new(76)),
            Arc::new(DfsMeter::default()),
        );

        // When runtime enable initializes and fails because remote chunks lag.
        let (callback, _result) = tokio::sync::oneshot::channel();
        worker.handle_set_enabled(ObjectStorageTransition::Enable { epoch_id: 75 }, callback);

        // Then catch-up retains and reads from the captured epoch-75 position.
        assert!(!worker.healthy.is_healthy());
        assert_eq!(worker.epoch_id, 75);
        worker.handle_sync(75, 1024).unwrap();
        assert_eq!(worker.sync_off, 1024);
        assert_eq!(worker.buf, wal_data);
    }

    #[test]
    fn test_prepared_snapshot_rlog_object_uploads_inline_with_put() {
        let dfs = Arc::new(SnapshotUploadTestDfs::new());

        let dfs_for_upload: Arc<dyn Dfs> = dfs.clone();
        PreparedSnapshotRlogObject::Inline {
            key: "rlog".to_string(),
            data: Bytes::from_static(b"1234"),
        }
        .persist_to_dfs(dfs_for_upload)
        .unwrap();

        assert_eq!(
            dfs.calls(),
            vec![UploadCall::Put {
                key: "rlog".to_string(),
                len: 4
            }]
        );
    }

    #[test]
    fn test_prepared_snapshot_rlog_object_completes_multipart() {
        let dfs = Arc::new(SnapshotUploadTestDfs::new());

        let dfs_for_upload: Arc<dyn Dfs> = dfs.clone();
        let mut uploader =
            MultiPartUploader::new(dfs_for_upload, "rlog".to_string(), 2, 1).unwrap();
        uploader.upload_part(b"1234").unwrap();
        let dfs_for_upload: Arc<dyn Dfs> = dfs.clone();
        PreparedSnapshotRlogObject::Multipart(uploader.finish().unwrap())
            .persist_to_dfs(dfs_for_upload)
            .unwrap();

        assert_eq!(
            dfs.calls(),
            vec![
                UploadCall::Begin {
                    key: "rlog".to_string()
                },
                UploadCall::Part {
                    key: "rlog".to_string(),
                    part_number: 1,
                    len: 2,
                },
                UploadCall::Part {
                    key: "rlog".to_string(),
                    part_number: 2,
                    len: 2,
                },
                UploadCall::Complete {
                    key: "rlog".to_string(),
                    parts: vec![
                        MultipartUploadPart {
                            part_number: 1,
                            e_tag: "etag-1".to_string(),
                            checksum_crc32: None,
                        },
                        MultipartUploadPart {
                            part_number: 2,
                            e_tag: "etag-2".to_string(),
                            checksum_crc32: None,
                        },
                    ],
                },
            ]
        );
    }

    #[test]
    fn test_chunk_header() {
        let header = ChunkHeader::new(CompressionType::Lz4Compression);
        let mut buf = Vec::with_capacity(ChunkHeader::len());
        header.encode_to(&mut buf);
        let header2 = ChunkHeader::decode(&buf).unwrap();
        assert_eq!(header, header2);
    }

    #[test]
    fn test_chunk() {
        let mut data = vec![0u8; 1024];
        thread_rng().fill_bytes(data.as_mut_slice());

        let chunk_compressed = make_wal_chunk(&data, CompressionType::Lz4Compression);
        assert_eq!(&decompress_wal_chunk(&chunk_compressed).unwrap(), &data);

        let chunk_no_compress = make_wal_chunk(&data, CompressionType::NoCompression);
        assert_eq!(&decompress_wal_chunk(&chunk_no_compress).unwrap(), &data);

        let chunk_no_compress1 = convert_to_decompressed_wal_chunk(chunk_compressed).unwrap();
        assert_eq!(chunk_no_compress1, chunk_no_compress);
        assert_eq!(decompress_wal_chunk(&chunk_no_compress1).unwrap(), data);
    }

    #[test]
    fn test_wal_chunk_integrity() {
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        let dfs = new_dfs_from_config(DFSConfig::default());
        let service_worker_epoch = Arc::new(AtomicU32::new(0));
        let mut worker = ObjectStorageWorker::new(
            LightweightBackupConfig::new(
                std::env::temp_dir(),
                1024 * 1024,
                0,
                DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE,
                1,
                MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize,
                CompressionType::Lz4Compression,
                CompressionType::Lz4Compression,
                1 << 20,
                None,
                None,
            ),
            dfs,
            true,
            1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            service_worker_epoch,
            Arc::new(DfsMeter::default()),
        );

        let mut origin_data = vec![];
        let mut chunks_data = vec![];

        for _ in 0..10 {
            let buf = generate_random_bytes(1024 * 128);
            // Save buf to data first.
            origin_data.extend_from_slice(&buf);
            worker.set_buf(buf);
            let chunk = worker.take_chunk_data().unwrap();
            // Save chunk data to chunks_data.
            chunks_data.push(Bytes::from(chunk));
        }
        // Append empty chunk to chunks_data should not affect the result.
        worker.set_buf(vec![]);
        let chunk = worker.take_chunk_data().unwrap();
        chunks_data.push(Bytes::from(chunk));

        // Assemble chunk data and verify with origin data.
        let assembled_data = assemble_wal_chunks(chunks_data).unwrap();
        let assembled_data = assembled_data.to_vec();
        assert_eq!(origin_data, assembled_data);
    }

    #[test]
    fn test_overwritten_epoch() {
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        let dfs = new_dfs_from_config(DFSConfig::default());
        let service_worker_epoch = Arc::new(AtomicU32::new(0));
        let worker = ObjectStorageWorker::new(
            LightweightBackupConfig::new(
                std::env::temp_dir(),
                1024 * 1024,
                0,
                DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE,
                1,
                MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize,
                CompressionType::Lz4Compression,
                CompressionType::Lz4Compression,
                1 << 20,
                None,
                None,
            ),
            dfs,
            true,
            1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            service_worker_epoch.clone(),
            Arc::new(DfsMeter::default()),
        );

        let cases = vec![
            (1, 0, 0),
            (2, 0, 0),
            (3, 0, 1),
            (4, 0, 2),
            (5, 1, 3),
            (6, 2, 4),
            (7, 3, 5),
            (u32::MAX, 0xffff_fffb, 0xffff_fffd),
        ];

        for (service_epoch_id, overwritten_epoch, near_overwritten_epoch) in cases {
            service_worker_epoch.store(service_epoch_id, Ordering::SeqCst);
            assert_eq!(worker.overwritten_epoch(), overwritten_epoch);
            assert_eq!(worker.near_overwritten_epoch(), near_overwritten_epoch);
        }
    }

    fn generate_random_bytes(size: usize) -> Vec<u8> {
        let mut rng = rand::thread_rng();
        let mut random_bytes = Vec::with_capacity(size);

        for _ in 0..size {
            random_bytes.push(rng.gen::<u8>());
        }

        random_bytes
    }

    use rstest::rstest;

    #[rstest]
    #[case::no_interval(
        None,
        100,
        100,
        1024 * 1024,
        Some(100),
        false,
        "Should not chunk without flush_chunk_interval set"
    )]
    #[case::with_interval_before_elapsed(
        Some(Duration::from_millis(50)),
        100,
        100,
        1024 * 1024,
        None,
        false,
        "Should not chunk immediately after buffer set"
    )]
    #[case::with_interval_after_elapsed(
        Some(Duration::from_millis(50)),
        100,
        100,
        1024 * 1024,
        Some(60),
        true,
        "Should chunk after flush_chunk_interval elapsed"
    )]
    fn test_flush_chunk_interval(
        #[case] flush_interval: Option<Duration>,
        #[case] buffer_size: usize,
        #[case] to_read: usize,
        #[case] target_file_size: usize,
        #[case] sleep_ms: Option<u64>,
        #[case] expected_should_chunk: bool,
        #[case] assertion_msg: &str,
    ) {
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        let dfs = new_dfs_from_config(DFSConfig::default());
        let service_worker_epoch = Arc::new(AtomicU32::new(0));

        let mut worker = ObjectStorageWorker::new(
            LightweightBackupConfig::new(
                std::env::temp_dir(),
                target_file_size,
                0,
                DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE,
                1,
                MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize,
                CompressionType::Lz4Compression,
                CompressionType::Lz4Compression,
                1 << 20,
                flush_interval.map(ReadableDuration),
                None,
            ),
            dfs,
            true,
            1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            service_worker_epoch,
            Arc::new(DfsMeter::default()),
        );

        // Set buffer
        worker.set_buf(vec![0u8; buffer_size]);

        // Sleep if specified
        if let Some(ms) = sleep_ms {
            std::thread::sleep(Duration::from_millis(ms));
        }

        // Assert the result
        assert_eq!(
            worker.should_chunk(to_read),
            expected_should_chunk,
            "{}",
            assertion_msg
        );
    }

    fn make_wal_chunk(buf: &[u8], compression_type: CompressionType) -> Bytes {
        let chunk_header = ChunkHeader::new(compression_type);
        let buf_len = buf.len();
        let mut chunk = Vec::with_capacity(ChunkHeader::len() + buf_len);
        chunk_header.encode_to(&mut chunk);
        if compression_type == CompressionType::Lz4Compression {
            compress_lz4(buf, &mut chunk).unwrap();
        } else {
            chunk.extend_from_slice(buf);
        };
        chunk.into()
    }

    #[test]
    fn test_meter_basic() {
        // Test basic observe and measure functionality
        let meter = Arc::new(DfsMeter::default());

        // Initially should be empty
        let measure = meter.measure();
        assert_eq!(measure.uploaded_bytes, 0);
        assert_eq!(measure.request_count, 0);
        measure.acknowledge();

        // Observe some requests
        meter.observe_request(100);
        meter.observe_request(200);
        meter.observe_request(300);

        // Measure should capture and reset
        let measure = meter.measure();
        assert_eq!(measure.uploaded_bytes, 600);
        assert_eq!(measure.request_count, 3);

        // After measure, meter should be reset
        let measure2 = meter.measure();
        assert_eq!(measure2.uploaded_bytes, 0);
        assert_eq!(measure2.request_count, 0);
        measure2.acknowledge();

        // Test RAII: measure without acknowledge should recollect
        meter.observe_request(1000);
        let measure3 = meter.measure();
        assert_eq!(measure3.uploaded_bytes, 1000);
        assert_eq!(measure3.request_count, 1);
        // Drop measure3 without acknowledging - it should recollect
        drop(measure3);

        // The data should be back in the meter
        let measure4 = meter.measure();
        assert_eq!(measure4.uploaded_bytes, 1000);
        assert_eq!(measure4.request_count, 1);
        measure4.acknowledge();

        // Test that acknowledged measure won't recollect
        meter.observe_request(500);
        let measure5 = meter.measure();
        assert_eq!(measure5.uploaded_bytes, 500);
        assert_eq!(measure5.request_count, 1);
        measure5.acknowledge(); // This should clear the measure
        // Now meter should be empty
        let measure6 = meter.measure();
        assert_eq!(measure6.uploaded_bytes, 0);
        assert_eq!(measure6.request_count, 0);
        measure6.acknowledge();

        // Finally acknowledge the first measure (delayed acknowledge scenario)
        measure.acknowledge();

        // Test edge case: zero bytes
        meter.observe_request(0);
        let measure7 = meter.measure();
        assert_eq!(measure7.uploaded_bytes, 0);
        assert_eq!(measure7.request_count, 1);
        measure7.acknowledge();

        // Test large values
        meter.observe_request(u64::MAX / 2);
        meter.observe_request(u64::MAX / 2);
        let measure8 = meter.measure();
        assert_eq!(measure8.uploaded_bytes, u64::MAX - 1);
        assert_eq!(measure8.request_count, 2);
        measure8.acknowledge();
    }

    #[test]
    fn test_meter_concurrent_randomized() {
        use std::{sync::Barrier, thread, time::Duration};

        const NUM_OBSERVER_THREADS: usize = 8;
        const NUM_MEASURER_THREADS: usize = 4;
        const OPERATIONS_PER_THREAD: usize = 1000;

        let meter = Arc::new(DfsMeter::default());
        let barrier = Arc::new(Barrier::new(NUM_OBSERVER_THREADS + NUM_MEASURER_THREADS));

        // Track total bytes and requests for validation
        let total_bytes_sent = Arc::new(AtomicU64::new(0));
        let total_requests_sent = Arc::new(AtomicU64::new(0));
        let total_bytes_acked = Arc::new(AtomicU64::new(0));
        let total_requests_acked = Arc::new(AtomicU64::new(0));

        let mut handles = vec![]; // Spawn observer threads that continuously call observe_request
        for _thread_id in 0..NUM_OBSERVER_THREADS {
            let meter = Arc::clone(&meter);
            let barrier = Arc::clone(&barrier);
            let total_bytes = Arc::clone(&total_bytes_sent);
            let total_requests = Arc::clone(&total_requests_sent);

            let handle = thread::spawn(move || {
                let mut rng = rand::thread_rng();
                barrier.wait(); // Synchronize start for maximum concurrency

                for _ in 0..OPERATIONS_PER_THREAD {
                    // Random bytes between 1 and 10000
                    let bytes = rng.gen_range(1..10000);
                    meter.observe_request(bytes);
                    total_bytes.fetch_add(bytes, Ordering::SeqCst);
                    total_requests.fetch_add(1, Ordering::SeqCst);

                    // Random tiny sleep to simulate real-world timing
                    if rng.gen_bool(0.1) {
                        thread::sleep(Duration::from_micros(rng.gen_range(1..10)));
                    }
                }
            });
            handles.push(handle);
        }

        // Spawn measurer threads that continuously measure and randomly acknowledge
        for _ in 0..NUM_MEASURER_THREADS {
            let meter = Arc::clone(&meter);
            let barrier = Arc::clone(&barrier);
            let total_bytes_acked = Arc::clone(&total_bytes_acked);
            let total_requests_acked = Arc::clone(&total_requests_acked);

            let handle = thread::spawn(move || {
                let mut rng = rand::thread_rng();
                barrier.wait(); // Synchronize start for maximum concurrency

                let mut deferred_measures = vec![];
                for _ in 0..OPERATIONS_PER_THREAD {
                    let measure = meter.measure();

                    // Randomly decide: acknowledge immediately, defer, or drop (simulate failure)
                    let choice = rng.gen_range(0..100);
                    if choice < 60 {
                        // 60% chance: acknowledge immediately (success case)
                        total_bytes_acked.fetch_add(measure.uploaded_bytes, Ordering::SeqCst);
                        total_requests_acked.fetch_add(measure.request_count, Ordering::SeqCst);
                        measure.acknowledge();
                    } else if choice < 85 {
                        // 25% chance: defer acknowledgment (will ack later)
                        deferred_measures.push(measure);
                    } else {
                        // 15% chance: drop without acknowledging (simulate upload failure)
                        // This will trigger recollect via Drop
                        drop(measure); // Explicitly drop to trigger recollect
                    }

                    // Randomly acknowledge some deferred measures
                    if rng.gen_bool(0.4) && !deferred_measures.is_empty() {
                        let idx = rng.gen_range(0..deferred_measures.len());
                        let measure = deferred_measures.swap_remove(idx);
                        total_bytes_acked.fetch_add(measure.uploaded_bytes, Ordering::SeqCst);
                        total_requests_acked.fetch_add(measure.request_count, Ordering::SeqCst);
                        measure.acknowledge();
                    }

                    // Randomly drop some deferred measures (simulate batch failure)
                    if rng.gen_bool(0.1) && !deferred_measures.is_empty() {
                        let idx = rng.gen_range(0..deferred_measures.len());
                        let measure = deferred_measures.swap_remove(idx);
                        drop(measure); // Trigger recollect
                    }

                    // Small random delay
                    if rng.gen_bool(0.1) {
                        thread::sleep(Duration::from_micros(rng.gen_range(1..10)));
                    }
                }

                // At the end, acknowledge all remaining deferred measures
                for measure in deferred_measures {
                    total_bytes_acked.fetch_add(measure.uploaded_bytes, Ordering::SeqCst);
                    total_requests_acked.fetch_add(measure.request_count, Ordering::SeqCst);
                    measure.acknowledge();
                }
            });
            handles.push(handle);
        }

        // Wait for all threads to complete
        for handle in handles {
            handle.join().unwrap();
        }

        // Important: After recollection, the data goes back to the meter
        // We need to measure one more time to capture recollected data
        let final_measure = meter.measure();
        total_bytes_acked.fetch_add(final_measure.uploaded_bytes, Ordering::SeqCst);
        total_requests_acked.fetch_add(final_measure.request_count, Ordering::SeqCst);
        final_measure.acknowledge();

        // Validate: all observed data should be acknowledged (including recollected)
        let sent_bytes = total_bytes_sent.load(Ordering::SeqCst);
        let sent_requests = total_requests_sent.load(Ordering::SeqCst);
        let acked_bytes = total_bytes_acked.load(Ordering::SeqCst);
        let acked_requests = total_requests_acked.load(Ordering::SeqCst);

        assert_eq!(
            sent_bytes, acked_bytes,
            "Bytes mismatch: sent {} but acknowledged {}",
            sent_bytes, acked_bytes
        );
        assert_eq!(
            sent_requests, acked_requests,
            "Requests mismatch: sent {} but acknowledged {}",
            sent_requests, acked_requests
        );

        // Verify meter is empty after everything
        let final_check = meter.measure();
        assert_eq!(final_check.uploaded_bytes, 0);
        assert_eq!(final_check.request_count, 0);
        final_check.acknowledge();

        println!(
            "Concurrent test passed: {} bytes in {} requests",
            sent_bytes, sent_requests
        );
    }
}
