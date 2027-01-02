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
    collections::{BTreeMap, HashSet, VecDeque},
    convert::{TryFrom, TryInto},
    fmt::Debug,
    fs, mem,
    ops::Bound::{Excluded, Included, Unbounded},
    os::unix::fs::FileExt,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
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
use tokio::{sync::Semaphore, task::JoinHandle};
use uuid::Uuid;

use crate::{
    Error, MAX_EPOCH_BACKWARD, MAX_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE, NotifyOnDrop, Result,
    WalChunkMeta,
    bg_service_worker::CompactTask,
    compress_lz4, decompress_lz4, decompress_lz4_to_buffer,
    engine::get_delayed_to_epoch_id,
    find_latest_snapshot, get_integral_wal_chunks, get_lz4_decompressed_size,
    last_wal_chunk_file_key,
    manifest::Manifest,
    metrics::{self, RFENGINE_DFS_WORKER_HEALTHY_GAUGE},
    snapshot_store_meta_key, wal_chunk_file_key, wal_chunk_file_prefix, wal_file_name,
    writer::{EPOCH_SNAPSHOT_LEN, check_wal_header},
};

const WAL_CHUNK_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const SNAPSHOT_RETRY_INTERVAL: Duration = Duration::from_secs(60);
pub(crate) const WAL_CHUNK_MEMORY_OVERHEAD: usize = 128;
pub(crate) const WAL_CHUNK_MEMORY_FACTOR: usize = 4;
pub(crate) const MAX_CONCURRENT_WAL_REBUILDS: usize = 2;

fn wal_chunk_memory_reservation(chunk_size: usize) -> Result<usize> {
    // Estimate raw data, encoded capacity, and transient LZ4 reallocation.
    chunk_size
        .checked_mul(WAL_CHUNK_MEMORY_FACTOR)
        .and_then(|size| size.checked_add(WAL_CHUNK_MEMORY_OVERHEAD))
        .ok_or_else(|| Error::Other("WAL chunk memory reservation overflow".to_owned()))
}

fn check_wal_epoch_not_overwritten(
    epoch_id: u32,
    service_worker_epoch: &AtomicU32,
    epoch_rotate_len: usize,
    ctx: &str,
) -> Result<()> {
    let overwritten_epoch = service_worker_epoch
        .load(Ordering::SeqCst)
        .saturating_sub(epoch_rotate_len as u32);
    if epoch_id <= overwritten_epoch {
        Err(Error::Other(format!("{ctx}: epoch is overwritten")))
    } else {
        Ok(())
    }
}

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
        }
    }
}

struct BackgroundWal {
    chunk: WalChunkMeta,
    join_handle: JoinHandle<Result<()>>,
}

/// An epoch with upload records. Successful chunk metadata is discarded; an
/// empty failure list still records the epoch for init-time WAL recovery.
#[derive(Default)]
struct EpochUploadResult {
    failed_chunks: Vec<WalChunkMeta>,
}

struct BackgroundSnapshot {
    manifest_epoch_id: u32,
    delayed_to_epoch_id: u32,
    join_handle: JoinHandle<Result<()>>,
}

pub(crate) type SnapshotRequestToken = Uuid;

enum SnapshotState {
    Idle,
    RetryAfter(Instant),
    Preparing(SnapshotRequestToken),
    WaitingWal(PreparedSnapshot),
    Persisting(BackgroundSnapshot),
}

impl SnapshotState {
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
    compacted_epoch: Arc<AtomicU32>,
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
    rebuild_slots: Arc<Semaphore>,
    background_uploads: VecDeque<BackgroundWal>,
    retry_upload: Option<BackgroundWal>,
    upload_results: BTreeMap<u32, EpochUploadResult>,
    init_failed: bool,
    snapshot_preparation_failed: bool,
    last_chunk_retry_time: Instant,
    snapshot_state: SnapshotState,
    persisted_snap_delayed_to_epoch: u32,
    last_chunk_upload_time: Instant,

    // Epoch boundary through which WAL syncing is skipped after set_unhealthy.
    // Chunk upload failures do not advance it; they are retried instead.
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
        compacted_epoch: Arc<AtomicU32>,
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
            compacted_epoch,
            service_worker_epoch,
            buf: Vec::with_capacity(wal_chunk_target_file_size),
            async_wal_file: None,
            epoch_rotate_len,
            start_off: 0,
            sync_off: 0,
            dfs,
            healthy: dfs_worker_healthy,
            memory_limiter,
            rebuild_slots: Arc::new(Semaphore::new(MAX_CONCURRENT_WAL_REBUILDS)),
            background_uploads: Default::default(),
            retry_upload: None,
            upload_results: Default::default(),
            init_failed: false,
            snapshot_preparation_failed: false,
            last_chunk_retry_time: Instant::now(),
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
        self.init_snapshot();
        if self.is_snap_lag_too_much() {
            return Err(Error::Dfs("snapshot lag too much".to_string()));
        }
        // We start to check WAL integrity from the persisted_snap_delayed_to_epoch + 1,
        // so if there is chunk missing and we not able to rebuild, the init
        // failed and the healthy would be remain false.
        let mut check_epoch = self.persisted_snap_delayed_to_epoch + 1;
        let store_id = self.get_engine_id();
        loop {
            // Do not inspect the open epoch. During process startup the async
            // WAL may still be catching up from the sync WAL, so its current
            // offset is not yet authoritative. Runtime enable follows the same
            // path and lets the ordinary Sync resend the open epoch from offset
            // zero. Overlapping chunks are supported, and the extra upload is
            // acceptable because on-demand backups are infrequent.
            if check_epoch >= self.epoch_id {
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
                .into_iter()
                .filter_map(|x| {
                    x.key
                        .try_into()
                        .map_err(|e| warn!("skip invalid WAL chunk: {:?}", e))
                        .ok()
                })
                .collect();
            let (_, _, has_last) = get_integral_wal_chunks(&chunk_metas, check_epoch);
            if has_last {
                self.upload_results.entry(check_epoch).or_default();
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
            return Ok(());
        }
    }

    fn need_snapshot_after_init(&self) -> bool {
        self.persisted_snap_delayed_to_epoch + EPOCH_SNAPSHOT_LEN <= self.epoch_id
    }

    fn init_snapshot(&mut self) {
        let prefix = self.dfs.get_prefix();
        let store_id = self.get_engine_id();
        match find_latest_snapshot(self.dfs.clone(), &prefix, store_id, self.epoch_id) {
            Ok(snapshot) => {
                if let Some(snapshot) = &snapshot {
                    self.persisted_snap_delayed_to_epoch = snapshot.snap_delayed_to_epoch;
                }
            }
            Err(err) => {
                error!("{}: failed to find snapshot key: {}", store_id, err);
            }
        }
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
                self.try_retry_snapshot();
                self.try_wait_retry();
                self.try_retry_failed_chunk();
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
            Ok(prepared_snap) => {
                if prepared_snap.store_meta.epoch < self.skip_sync_before_epoch.saturating_sub(1) {
                    self.retry_snapshot_after_interval();
                    return;
                }
                if self.init_failed {
                    if let Err(err) = self.rebuild_closed_wal_for_snapshot(&prepared_snap) {
                        error!("dfs worker rebuild WAL for snapshot failed"; "err" => ?err);
                        self.retry_snapshot_after_interval();
                        return;
                    }
                }
                self.handle_snapshot(prepared_snap);
            }
            Err(err) => {
                error!("dfs worker prepare snapshot failed, set unhealthy"; "err" => ?err);
                self.snapshot_preparation_failed = true;
                self.healthy.set_unhealthy();
                self.retry_snapshot_after_interval();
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
                self.init_failed = true;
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

    fn try_retry_snapshot(&mut self) {
        let SnapshotState::RetryAfter(retry_at) = &self.snapshot_state else {
            return;
        };
        if Instant::now() < *retry_at
            || self.compacted_epoch.load(Ordering::SeqCst)
                < self.skip_sync_before_epoch.saturating_sub(1)
        {
            return;
        }
        // Keep the retry scheduled if the compact worker cannot accept the request.
        self.retry_snapshot_after_interval();
        self.request_snapshot();
    }

    fn retry_snapshot_after_interval(&mut self) {
        self.snapshot_state = SnapshotState::RetryAfter(Instant::now() + SNAPSHOT_RETRY_INTERVAL);
    }

    fn stop(&mut self) {
        self.reset_lifecycle_state();
        // To clean up buffered wals.
        self.reset(self.epoch_id);
    }

    fn reset_lifecycle_state(&mut self) {
        self.healthy.set_unhealthy();
        self.background_uploads.clear();
        self.retry_upload = None;
        self.upload_results.clear();
        self.init_failed = false;
        self.snapshot_preparation_failed = false;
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
                self.upload_results.entry(upload.chunk.epoch).or_default();
                self.try_persist_waiting_snapshot();
            }
            res => {
                error!(
                    "{} dfs worker put WAL chunk {:?} failed, error {:?}",
                    self.get_engine_id(),
                    upload.chunk,
                    res,
                );
                self.healthy.set_unhealthy();
                self.record_failed_chunk(upload.chunk);
                self.try_persist_waiting_snapshot();
                fail_point!(
                    "dfs_worker_set_unhealthy",
                    failpoint_target_matches_store(self.get_engine_id()),
                    |_| {}
                );
            }
        }
    }

    fn record_failed_chunk(&mut self, chunk: WalChunkMeta) {
        let failed_chunks = &mut self
            .upload_results
            .entry(chunk.epoch)
            .or_default()
            .failed_chunks;
        if !failed_chunks.iter().any(|failed| failed.key == chunk.key) {
            failed_chunks.push(chunk);
        }
    }

    // The manifest covers its own epoch; delayed WAL must be uploaded through
    // delayed_to_epoch, inclusive.
    fn has_failed_chunks_between(&self, manifest_epoch: u32, delayed_to_epoch: u32) -> bool {
        self.upload_results
            .range((Excluded(manifest_epoch), Included(delayed_to_epoch)))
            .any(|(_, result)| !result.failed_chunks.is_empty())
    }

    fn try_wait_retry(&mut self) {
        if self
            .retry_upload
            .as_ref()
            .is_some_and(|retry| retry.join_handle.is_finished())
        {
            self.finish_retry();
        }
    }

    fn finish_retry(&mut self) {
        let BackgroundWal { chunk, join_handle } = self.retry_upload.take().unwrap();
        let result = self.dfs.get_runtime().block_on(join_handle);
        match result {
            Ok(Ok(())) => {
                let Some(result) = self.upload_results.get_mut(&chunk.epoch) else {
                    // A completed snapshot may already have removed this chunk.
                    return;
                };
                result
                    .failed_chunks
                    .retain(|failed| failed.key != chunk.key);
                self.try_persist_waiting_snapshot();
                if !self.init_failed
                    && !self.snapshot_preparation_failed
                    && self.skip_sync_before_epoch == 0
                    && !self.is_snap_lag_too_much()
                    && self
                        .upload_results
                        .values()
                        .all(|result| result.failed_chunks.is_empty())
                {
                    self.healthy.set_healthy();
                }
            }
            err => warn!(
                "{} retry WAL chunk {} failed: {:?}",
                self.get_engine_id(),
                chunk.key,
                err
            ),
        }
    }

    fn try_retry_failed_chunk(&mut self) {
        if self.retry_upload.is_some()
            || self.last_chunk_retry_time.elapsed() < WAL_CHUNK_RETRY_INTERVAL
        {
            return;
        }
        self.last_chunk_retry_time = Instant::now();
        // The local WAL may already be overwritten. Keep the failed result for
        // a later snapshot, but do not request one just because a chunk failed.
        let overwritten_epoch = self.overwritten_epoch();
        let snapshot_manifest_epoch = match &self.snapshot_state {
            SnapshotState::WaitingWal(snapshot) => Some(snapshot.store_meta.epoch),
            SnapshotState::Persisting(snapshot) => Some(snapshot.manifest_epoch_id),
            _ => None,
        };
        let retry_after_epoch = overwritten_epoch.max(snapshot_manifest_epoch.unwrap_or(0));
        let Some(chunk) = self
            .upload_results
            .range((Excluded(retry_after_epoch), Unbounded))
            .find_map(|(_, result)| result.failed_chunks.first())
            .cloned()
        else {
            return;
        };
        self.spawn_retry_chunk(chunk);
    }

    fn spawn_retry_chunk(&mut self, chunk: WalChunkMeta) {
        let dir = self.config.dir.clone();
        let epoch_rotate_len = self.epoch_rotate_len;
        let service_worker_epoch = Arc::clone(&self.service_worker_epoch);
        let compression_type = self.compression_type();
        let store_id = self.get_engine_id();
        let read_chunk = chunk.clone();
        let memory_limiter = self.memory_limiter.clone();
        let upload = self.spawn_wal_upload(chunk, false, move || {
            let guard = memory_limiter
                .acquire(wal_chunk_memory_reservation(read_chunk.size() as usize)?)?;
            let file = fs::File::open(wal_file_name(&dir, read_chunk.epoch, epoch_rotate_len))?;
            let mut data = vec![0; read_chunk.size() as usize];
            file.read_exact_at(&mut data, read_chunk.start_off)?;
            check_wal_epoch_not_overwritten(
                read_chunk.epoch,
                &service_worker_epoch,
                epoch_rotate_len,
                "retry_chunk",
            )?;
            let chunk = Self::encode_chunk_data_with_type(&data, compression_type, store_id)?;
            Ok((chunk, guard))
        });
        self.retry_upload = Some(upload);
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
        let manifest_epoch_id = snap.manifest_epoch_id;
        let join_res = self.dfs.get_runtime().block_on(snap.join_handle);
        match join_res {
            Ok(Ok(())) => {
                info!(
                    "{} dfs worker joined snapshot recovery",
                    self.get_engine_id()
                );
                self.persisted_snap_delayed_to_epoch = snap.delayed_to_epoch_id;
                self.init_failed = false;
                self.snapshot_preparation_failed = false;
                if manifest_epoch_id >= self.skip_sync_before_epoch.saturating_sub(1) {
                    self.skip_sync_before_epoch = 0;
                }
                self.upload_results
                    .retain(|epoch, _| *epoch > manifest_epoch_id);
                if !self.healthy.is_healthy() {
                    if let Some(chunk) = self
                        .upload_results
                        .values()
                        .find_map(|result| result.failed_chunks.first())
                    {
                        warn!(
                            "{} dfs worker unable to recover healthy by snapshot {} as chunk {:?} failed",
                            self.get_engine_id(),
                            snap.delayed_to_epoch_id,
                            chunk,
                        );
                        return;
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
                self.retry_snapshot_after_interval();
            }
        }
    }

    // Rebuild the remaining WAL from disk without buffering an entire epoch.
    fn rebuild_wal_chunk(&mut self) -> Result<()> {
        let path = wal_file_name(
            self.config.dir.as_path(),
            self.epoch_id,
            self.epoch_rotate_len,
        );
        let end_off = fs::metadata(path)?.len();
        if end_off < self.start_off {
            return Err(Error::Other(
                "rebuild_wal_chunk: WAL was truncated".to_string(),
            ));
        }
        info!("{}: rebuild_wal_chunk", self.get_engine_id();
            "epoch" => self.epoch_id, "start_off" => self.start_off, "sync_off" => end_off);
        let max_chunk_len = self.rebuild_chunk_len()?;
        self.enqueue_rebuild_chunks(self.epoch_id, self.start_off, end_off, max_chunk_len);
        Ok(())
    }

    // The prepared manifest covers earlier epochs. Rebuild missing closed WALs
    // after it; the open epoch is caught up by the ordinary Sync path.
    fn rebuild_closed_wal_for_snapshot(&mut self, snapshot: &PreparedSnapshot) -> Result<()> {
        let first_epoch = snapshot.store_meta.epoch.saturating_add(1);
        let pending_epochs: HashSet<u32> = self
            .background_uploads
            .iter()
            .map(|upload| upload.chunk.epoch)
            .collect();
        let missing_epochs: Vec<_> = (first_epoch..self.epoch_id)
            .filter(|epoch| {
                !self.upload_results.contains_key(epoch) && !pending_epochs.contains(epoch)
            })
            .collect();
        if missing_epochs
            .first()
            .is_some_and(|epoch| *epoch <= self.overwritten_epoch())
        {
            return Err(Error::Other(format!(
                "rebuild_closed_wal_for_snapshot: epoch {} is overwritten",
                missing_epochs[0]
            )));
        }
        if missing_epochs.is_empty() {
            return Ok(());
        }
        let max_chunk_len = self.rebuild_chunk_len()?;

        let mut rebuilds = Vec::new();
        for epoch in missing_epochs {
            check_wal_header(self.config.dir.as_path(), epoch, self.epoch_rotate_len)?;
            let path = wal_file_name(self.config.dir.as_path(), epoch, self.epoch_rotate_len);
            let end_off = fs::metadata(&path)?.len();
            rebuilds.push((epoch, end_off));
        }

        let mut existing_uploads = std::mem::take(&mut self.background_uploads);
        for (epoch, end_off) in rebuilds {
            while existing_uploads
                .front()
                .is_some_and(|upload| upload.chunk.epoch < epoch)
            {
                self.background_uploads
                    .push_back(existing_uploads.pop_front().unwrap());
            }
            self.enqueue_rebuild_chunks(epoch, 0, end_off, max_chunk_len);
        }
        self.background_uploads.append(&mut existing_uploads);
        Ok(())
    }

    fn rebuild_chunk_len(&self) -> Result<u64> {
        if self.config.wal_chunk_target_file_size == 0 {
            return Err(Error::Other("WAL chunk target size is zero".to_string()));
        }
        Ok(self.config.wal_chunk_target_file_size as u64)
    }

    fn enqueue_rebuild_chunks(
        &mut self,
        epoch: u32,
        start_off: u64,
        end_off: u64,
        max_chunk_len: u64,
    ) {
        let dir = self.config.dir.clone();
        let epoch_rotate_len = self.epoch_rotate_len;
        let service_worker_epoch = Arc::clone(&self.service_worker_epoch);
        let compression_type = self.compression_type();
        let store_id = self.get_engine_id();
        let mut start = start_off;
        loop {
            let end = start.saturating_add(max_chunk_len).min(end_off);
            let last = end == end_off;
            let key = if last {
                last_wal_chunk_file_key(store_id, epoch, start, end)
            } else {
                wal_chunk_file_key(store_id, epoch, start, end)
            };
            let chunk = WalChunkMeta {
                key,
                epoch,
                start_off: start,
                end_off: end,
                last,
            };
            let dir = dir.clone();
            let service_worker_epoch = Arc::clone(&service_worker_epoch);
            let memory_limiter = self.memory_limiter.clone();
            let upload = self.spawn_wal_upload(chunk, true, move || {
                let guard = memory_limiter
                    .acquire_wait(wal_chunk_memory_reservation((end - start) as usize)?)?;
                let file = fs::File::open(wal_file_name(&dir, epoch, epoch_rotate_len))?;
                let mut data = vec![0; (end - start) as usize];
                file.read_exact_at(&mut data, start)?;
                check_wal_epoch_not_overwritten(
                    epoch,
                    &service_worker_epoch,
                    epoch_rotate_len,
                    "rebuild_wal_chunk",
                )?;
                let chunk = Self::encode_chunk_data_with_type(&data, compression_type, store_id)?;
                Ok((chunk, guard))
            });
            self.background_uploads.push_back(upload);
            if last {
                break;
            }
            start = end;
        }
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

        if self.async_wal_file.is_none() {
            let filename =
                wal_file_name(self.config.dir.as_path(), epoch_id, self.epoch_rotate_len);
            self.async_wal_file = Some(fs::File::open(filename)?);
        }
        let chunk_limit = self.config.wal_chunk_target_file_size;
        if chunk_limit == 0 {
            return Err(Error::Other("WAL chunk target size is zero".to_owned()));
        }
        // Sync can span a whole WAL during runtime enable. Split even a single
        // large batch so the target size also bounds buffered chunk data.
        while self.sync_off < file_off {
            if self.buf.len() == chunk_limit {
                self.async_wal_file.as_ref().unwrap().sync_data()?;
                self.next_chunk(false);
            }
            let read_len =
                (file_off - self.sync_off).min((chunk_limit - self.buf.len()) as u64) as usize;
            let buf_start = self.buf.len();
            self.buf.resize(buf_start + read_len, 0);
            self.async_wal_file
                .as_ref()
                .unwrap()
                .read_exact_at(&mut self.buf[buf_start..], self.sync_off)
                .ctx("handle_sync_read_async_wal")?;
            self.check_overwritten_epoch("handle_sync")?;
            self.sync_off += read_len as u64;
        }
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
            let replace_waiting = match &self.snapshot_state {
                SnapshotState::WaitingWal(prepared) => {
                    let manifest_epoch = prepared.store_meta.epoch;
                    let delayed_to_epoch = prepared.get_delayed_to_epoch();
                    manifest_epoch < self.skip_sync_before_epoch.saturating_sub(1)
                        || self.has_failed_chunks_between(manifest_epoch, delayed_to_epoch)
                }
                _ => false,
            };
            if !matches!(
                self.snapshot_state,
                SnapshotState::Idle | SnapshotState::RetryAfter(_)
            ) && !replace_waiting
            {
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
        self.snapshot_state = SnapshotState::WaitingWal(prepared_snap);
        self.try_persist_waiting_snapshot();
    }

    fn try_persist_waiting_snapshot(&mut self) {
        let SnapshotState::WaitingWal(prepared) = &self.snapshot_state else {
            return;
        };
        let manifest_epoch = prepared.store_meta.epoch;
        let delayed_to_epoch = prepared.get_delayed_to_epoch();
        if delayed_to_epoch >= self.epoch_id
            || manifest_epoch < self.skip_sync_before_epoch.saturating_sub(1)
            || self
                .uploading_wal_epoch()
                .is_some_and(|epoch| epoch <= delayed_to_epoch)
            || self.has_failed_chunks_between(manifest_epoch, delayed_to_epoch)
        {
            return;
        }
        let prepared = self.snapshot_state.take_prepared_snapshot();
        self.persist_snapshot(prepared);
    }

    fn persist_snapshot(&mut self, prepared_snap: PreparedSnapshot) {
        let engine_id = self.get_engine_id();
        let delayed_to_epoch_id = prepared_snap.get_delayed_to_epoch();
        let store_meta = prepared_snap.store_meta;
        let prepared_rlog_obj = prepared_snap.rlog_obj;
        let epoch_id = store_meta.epoch;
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
            manifest_epoch_id: epoch_id,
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
        let res = self.encode_chunk_data(&self.buf);

        // Always clear the buf. Otherwise, when error occurs, chunks of different epoch
        // will be combined.
        self.buf.clear();
        self.start_off = self.sync_off;
        res
    }

    fn encode_chunk_data(&self, data: &[u8]) -> Result<Vec<u8>> {
        Self::encode_chunk_data_with_type(data, self.compression_type(), self.get_engine_id())
    }

    fn encode_chunk_data_with_type(
        data: &[u8],
        compression_type: CompressionType,
        store_id: u64,
    ) -> Result<Vec<u8>> {
        let mut chunk = Vec::with_capacity(ChunkHeader::len() + data.len());
        ChunkHeader::new(compression_type).encode_to(&mut chunk);
        if compression_type != CompressionType::NoCompression {
            compress_lz4(data, &mut chunk).map_err(|err| {
                error!("{} compress WAL chunk failed", store_id; "err" => ?err);
                Error::Io(IoError::new(err, "compress_chunk".to_string()))
            })?;
        } else {
            chunk.extend_from_slice(data);
        }
        Ok(chunk)
    }

    /// Wait all background uploads to finish.
    fn wait_uploads(&mut self) {
        while let Some(upload) = self.background_uploads.pop_front() {
            self.wait_upload(upload);
        }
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
        let wal_chunk = self.new_wal_chunk(rotate);
        let chunk_size = self.buf.len();
        let chunk_res = self.take_chunk_data();
        let memory_limiter = self.memory_limiter.clone();
        let upload = self.spawn_wal_upload(wal_chunk, false, move || {
            let chunk = chunk_res?;
            let guard = memory_limiter.acquire(wal_chunk_memory_reservation(chunk_size)?)?;
            Ok((chunk, guard))
        });
        self.background_uploads.push_back(upload);
    }

    // The builder returns a guard that remains held through the PUT. Builders
    // that read WAL in the background reserve before allocating their buffers.
    fn spawn_wal_upload(
        &mut self,
        wal_chunk: WalChunkMeta,
        limit_rebuild_concurrency: bool,
        chunk_data: impl FnOnce() -> Result<(Vec<u8>, MemoryLimiterGuard)> + Send + 'static,
    ) -> BackgroundWal {
        let store_id = self.get_engine_id();
        let file_key = wal_chunk.key.clone();
        let chunk_size = wal_chunk.size() as usize;
        let uncompressed_len = ChunkHeader::len() + chunk_size;
        let fs = self.dfs.clone();
        let stat = Arc::clone(&self.statistic);
        let upload = move || {
            let (chunk, _acquired) = chunk_data()?;
            let length = chunk.len();
            info!(
                "{}: put WAL chunk {} len {} compress len {}",
                store_id, file_key, uncompressed_len, length
            );
            fail_point!(
                "dfs_worker_put_wal_chunk_error",
                failpoint_target_matches_store(store_id),
                |_| Err(Error::Dfs("dfs_worker_put_wal_chunk_error".to_string()))
            );
            metrics::RFENGINE_DFS_RUNNING_UPLOADS.inc();
            let res = fs
                .put_objects(vec![(file_key, Bytes::from(chunk))])
                .map_err(Error::Dfs);
            stat.observe_request(length as u64);
            metrics::RFENGINE_DFS_RUNNING_UPLOADS.dec();
            res
        };
        let handle = if limit_rebuild_concurrency {
            let rebuild_slots = Arc::clone(&self.rebuild_slots);
            self.dfs.get_runtime().spawn(async move {
                let _slot = rebuild_slots.acquire_owned().await.unwrap();
                tokio::task::spawn_blocking(upload).await.unwrap()
            })
        } else {
            self.dfs.get_runtime().spawn_blocking(upload)
        };
        BackgroundWal {
            chunk: wal_chunk,
            join_handle: handle,
        }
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

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[repr(u32)]
pub enum CompressionType {
    #[serde(rename = "none")]
    NoCompression,
    #[serde(rename = "lz4")]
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
/// WAL chunk and snapshot failures make the worker unhealthy. A successful
/// chunk retry or a snapshot covering the missing WAL can restore health.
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
    cap: usize,
    wait: Arc<(Mutex<()>, Condvar)>,
}

impl MemoryLimiter {
    fn new(cap: usize) -> Self {
        Self {
            available: Arc::new(AtomicI64::new(cap as i64)),
            cap,
            wait: Arc::new((Mutex::new(()), Condvar::new())),
        }
    }

    fn acquire(&self, request: usize) -> Result<MemoryLimiterGuard> {
        let Ok(request_bytes) = i64::try_from(request) else {
            return Err(Error::MemoryLimitExceed {
                request,
                available: self.available.load(Ordering::Acquire),
            });
        };
        let mut available = self.available.load(Ordering::Acquire);
        loop {
            if available < request_bytes {
                return Err(Error::MemoryLimitExceed { request, available });
            }
            match self.available.compare_exchange_weak(
                available,
                available - request_bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Ok(MemoryLimiterGuard {
                        limiter: self.clone(),
                        request,
                    });
                }
                Err(actual) => available = actual,
            }
        }
    }

    fn acquire_wait(&self, request: usize) -> Result<MemoryLimiterGuard> {
        if request > self.cap {
            return self.acquire(request);
        }
        loop {
            if let Ok(guard) = self.acquire(request) {
                return Ok(guard);
            }
            let (lock, condvar) = &*self.wait;
            let mut waiting = lock.lock().unwrap();
            while self.available.load(Ordering::Acquire) < request as i64 {
                waiting = condvar.wait(waiting).unwrap();
            }
        }
    }

    fn release(&self, request: usize) {
        let _waiting = self.wait.0.lock().unwrap();
        self.available.fetch_add(request as i64, Ordering::AcqRel);
        self.wait.1.notify_all();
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
        sync::{Barrier, Mutex, atomic::AtomicUsize, mpsc as std_mpsc},
        time::Duration,
    };

    use async_trait::async_trait;
    use bytes::Bytes;
    use engine_traits::ListObjectContent;
    use kvengine::dfs::{DFSConfig, MultipartUploadPart, Options, new_dfs_from_config};
    use rand::prelude::*;

    use super::*;
    use crate::MAX_SNAPSHOT_RLOG_OBJECT_SIZE;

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
    }

    struct SnapshotUploadTestDfs {
        runtime: tokio::runtime::Runtime,
        calls: Mutex<Vec<UploadCall>>,
        wal_chunks: Mutex<Vec<(String, Bytes)>>,
        listed_objects: Mutex<Vec<ListObjectContent>>,
        fail_wal_puts: AtomicUsize,
    }

    impl SnapshotUploadTestDfs {
        fn new() -> Self {
            Self {
                runtime: tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap(),
                calls: Mutex::new(vec![]),
                wal_chunks: Mutex::new(vec![]),
                listed_objects: Mutex::new(vec![]),
                fail_wal_puts: AtomicUsize::new(0),
            }
        }

        fn calls(&self) -> Vec<UploadCall> {
            self.calls.lock().unwrap().clone()
        }

        fn wal_chunks(&self) -> Vec<(String, Bytes)> {
            self.wal_chunks.lock().unwrap().clone()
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
            String::new()
        }

        fn put_objects(&self, objects: Vec<(String, Bytes)>) -> std::result::Result<(), String> {
            for (key, data) in objects {
                let is_wal = key.contains("/wal_chunks/");
                if is_wal {
                    self.wal_chunks
                        .lock()
                        .unwrap()
                        .push((key.clone(), data.clone()));
                }
                self.record(UploadCall::Put {
                    key,
                    len: data.len(),
                });
                if is_wal
                    && self
                        .fail_wal_puts
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
                            (count > 0).then(|| count - 1)
                        })
                        .is_ok()
                {
                    return Err("WAL upload failed".to_string());
                }
            }
            Ok(())
        }

        fn list_objects(
            &self,
            _start_after: &str,
            prefix: Option<&str>,
            _max_keys: Option<u32>,
        ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
            let objects = self
                .listed_objects
                .lock()
                .unwrap()
                .iter()
                .filter(|object| prefix.is_none_or(|prefix| object.key.starts_with(prefix)))
                .cloned()
                .collect();
            Ok((objects, None))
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

    #[derive(Clone, Copy, Debug)]
    enum PausedSnapshotStage {
        Preparing,
        WaitingWal,
        Persisting,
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
                9 << 20,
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
            Arc::new(AtomicU32::new(0)),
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
                key: "stale-snapshot".to_string(),
                data: Bytes::from_static(b"stale"),
            },
        }
    }

    #[test]
    fn test_sync_splits_large_wal_into_bounded_chunks() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.config.wal_chunk_target_file_size = 4096;
        worker.config.compression_type = CompressionType::NoCompression;
        let data = generate_random_bytes(3 * 4096 + 19);
        fs::write(wal_file_name(tmp_dir.path(), worker.epoch_id, 4), &data).unwrap();

        // Catch up from an empty buffer, as runtime enable does with a large WAL.
        worker
            .handle_sync(worker.epoch_id, data.len() as u64)
            .unwrap();
        assert_eq!(worker.buf, data[3 * 4096..]);
        worker.next_chunk(true);
        let chunks: Vec<_> = worker
            .background_uploads
            .iter()
            .map(|upload| upload.chunk.clone())
            .collect();
        let (integral, end, last) = get_integral_wal_chunks(&chunks, worker.epoch_id);
        assert_eq!(integral, chunks);
        assert_eq!(end, data.len() as u64);
        assert!(last);
        assert_eq!(chunks.len(), 4);
        assert!(chunks.iter().all(|chunk| chunk.size() <= 4096));
        worker.wait_uploads();
        assert!(
            worker.upload_results[&worker.epoch_id]
                .failed_chunks
                .is_empty()
        );
        assert_eq!(dfs.calls().len(), 4);
        let uploaded = dfs.wal_chunks();
        let uploaded_chunks = chunks
            .iter()
            .map(|chunk| {
                let (_, bytes) = uploaded.iter().find(|(key, _)| *key == chunk.key).unwrap();
                bytes.clone()
            })
            .collect();
        assert_eq!(&assemble_wal_chunks(uploaded_chunks).unwrap()[..], data);
    }

    #[test]
    fn test_retry_reserves_memory_before_reading_wal() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.memory_limiter = MemoryLimiter::new(4096);
        let chunk = WalChunkMeta {
            key: wal_chunk_file_key(1, worker.epoch_id, 0, 4096),
            epoch: worker.epoch_id,
            start_off: 0,
            end_off: 4096,
            last: false,
        };
        // No WAL exists: touching the file before reserving would return I/O error.
        worker.spawn_retry_chunk(chunk);
        let retry = worker.retry_upload.take().unwrap();
        let result = dfs.get_runtime().block_on(retry.join_handle).unwrap();
        assert!(matches!(result, Err(Error::MemoryLimitExceed { .. })));
        assert!(dfs.calls().is_empty());
    }

    #[test]
    fn test_buffered_chunk_consumes_interval_when_reservation_fails() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.memory_limiter = MemoryLimiter::new(4096);
        worker.set_buf(vec![0; 4096]);
        worker.next_chunk(false);
        assert!(worker.buf.is_empty());
        assert_eq!(worker.start_off, 4096);
        worker.wait_uploads();
        let failed = &worker.upload_results[&worker.epoch_id].failed_chunks;
        assert_eq!(failed.len(), 1);
        assert_eq!((failed[0].start_off, failed[0].end_off), (0, 4096));
        assert!(dfs.calls().is_empty());
    }

    #[test]
    fn test_memory_limiter_does_not_overcommit_concurrent_acquires() {
        let limiter = MemoryLimiter::new(1);
        let barrier = Arc::new(Barrier::new(8));
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let limiter = limiter.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let guard = limiter.acquire(1);
                    barrier.wait();
                    guard.is_ok()
                })
            })
            .collect();
        assert_eq!(
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .filter(|success| *success)
                .count(),
            1
        );
    }

    #[test]
    fn test_rebuild_wal_chunks_respect_memory_limit() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.target_file_size = tikv_util::config::ReadableSize::kb(16);
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &config,
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(6, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.config.wal_chunk_target_file_size = 4096;
        worker.config.memory_limit = 20 * 1024;
        worker.memory_limiter = MemoryLimiter::new(worker.config.memory_limit);
        let max_chunk_len = worker.rebuild_chunk_len().unwrap();
        worker.enqueue_rebuild_chunks(6, 0, 16 * 1024, max_chunk_len);

        assert_eq!(worker.background_uploads.len(), 4);
        for (index, upload) in worker.background_uploads.iter().enumerate() {
            assert_eq!(upload.chunk.start_off, index as u64 * 4096);
            assert_eq!(upload.chunk.end_off, (index as u64 + 1) * 4096);
            assert_eq!(upload.chunk.last, index == 3);
        }
        worker.wait_uploads();
        assert!(
            worker
                .upload_results
                .values()
                .all(|result| result.failed_chunks.is_empty())
        );
        assert_eq!(dfs.calls().len(), 4);
    }

    #[test]
    fn test_background_wal_reads_reject_overwritten_epoch() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(6, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.service_worker_epoch.store(10, Ordering::SeqCst);
        worker.enqueue_rebuild_chunks(6, 0, 4096, 4096);
        worker.wait_uploads();

        assert!(!worker.upload_results[&6].failed_chunks.is_empty());
        assert!(dfs.calls().is_empty());

        let chunk = worker.upload_results[&6].failed_chunks[0].clone();
        worker.spawn_retry_chunk(chunk);
        worker.finish_retry();

        assert!(!worker.upload_results[&6].failed_chunks.is_empty());
        assert!(dfs.calls().is_empty());
    }

    fn take_snapshot_request(
        compact_rx: &tikv_util::mpsc::Receiver<CompactTask>,
    ) -> SnapshotRequestToken {
        match compact_rx.recv().unwrap() {
            CompactTask::PrepareSnapshot(request_token) => request_token,
            _ => panic!("expected snapshot request"),
        }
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

    #[test]
    fn test_failed_chunk_retries_without_new_writes() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(EPOCH_SNAPSHOT_LEN, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        let chunk = WalChunkMeta {
            key: wal_chunk_file_key(1, EPOCH_SNAPSHOT_LEN, 0, 4096),
            epoch: EPOCH_SNAPSHOT_LEN,
            start_off: 0,
            end_off: 4096,
            last: false,
        };
        // Initialization may have recorded this epoch before catch-up uploads it again.
        worker.upload_results.entry(chunk.epoch).or_default();
        worker.healthy.set_healthy();
        let join_handle = dfs
            .get_runtime()
            .spawn(async { Err(Error::Dfs("upload failed".to_string())) });
        worker.wait_upload(BackgroundWal {
            chunk: chunk.clone(),
            join_handle,
        });
        assert!(!worker.healthy.is_healthy());
        assert_eq!(worker.skip_sync_before_epoch, 0);
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();

        assert!(worker.retry_upload.is_some());
        assert!(!worker.healthy.is_healthy());
        assert_eq!(worker.upload_results.len(), 1);
        assert_eq!(worker.upload_results[&chunk.epoch].failed_chunks.len(), 1);
        worker.finish_retry();

        assert!(worker.healthy.is_healthy());
        assert!(
            worker
                .upload_results
                .values()
                .all(|result| result.failed_chunks.is_empty())
        );
        assert!(dfs.calls().iter().any(|call| matches!(
            call,
            UploadCall::Put { key, .. } if key == &chunk.key
        )));
    }

    #[test]
    fn test_upload_results_deduplicate_failures_and_keep_epoch_after_retry() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        let chunk = WalChunkMeta {
            key: wal_chunk_file_key(1, 6, 0, 4096),
            epoch: 6,
            start_off: 0,
            end_off: 4096,
            last: false,
        };
        worker.wait_upload(BackgroundWal {
            chunk: chunk.clone(),
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        assert!(worker.upload_results[&6].failed_chunks.is_empty());

        // Identical offsets with a different last suffix are distinct objects.
        let last_chunk = WalChunkMeta {
            key: last_wal_chunk_file_key(1, 6, 0, 4096),
            last: true,
            ..chunk.clone()
        };
        for failed in [chunk.clone(), chunk.clone(), last_chunk.clone()] {
            worker.wait_upload(BackgroundWal {
                chunk: failed,
                join_handle: dfs
                    .get_runtime()
                    .spawn(async { Err(Error::Dfs("upload failed".to_string())) }),
            });
        }
        assert_eq!(worker.upload_results.len(), 1);
        assert_eq!(worker.upload_results[&6].failed_chunks.len(), 2);

        worker.retry_upload = Some(BackgroundWal {
            chunk,
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        worker.finish_retry();
        assert_eq!(
            worker.upload_results[&6].failed_chunks,
            vec![last_chunk.clone()]
        );
        assert!(!worker.healthy.is_healthy());

        worker.retry_upload = Some(BackgroundWal {
            chunk: last_chunk,
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        worker.finish_retry();
        assert!(worker.upload_results[&6].failed_chunks.is_empty());
        assert!(worker.healthy.is_healthy());
    }

    #[test]
    fn test_retry_selects_earliest_epoch_after_overwritten_and_snapshot_bounds() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let (mut worker, ..) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.service_worker_epoch.store(8, Ordering::SeqCst);
        for epoch in [8, 5, 6, 4] {
            worker.record_failed_chunk(WalChunkMeta {
                key: wal_chunk_file_key(1, epoch, 0, 4096),
                epoch,
                start_off: 0,
                end_off: 4096,
                last: false,
            });
        }
        worker.upload_results.entry(7).or_default();
        assert!(worker.has_failed_chunks_between(5, 6));
        assert!(!worker.has_failed_chunks_between(6, 6));
        assert!(!worker.has_failed_chunks_between(6, 7));
        assert!(worker.has_failed_chunks_between(6, 8));

        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(5);
        worker.snapshot_state = SnapshotState::WaitingWal(snapshot);
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 6);
        worker.finish_retry();
    }

    #[test]
    fn test_retry_after_memory_is_released() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(EPOCH_SNAPSHOT_LEN, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.memory_limiter = MemoryLimiter::new(20 * 1024);
        let reservation = worker.memory_limiter.acquire(20 * 1024).unwrap();
        worker.record_failed_chunk(WalChunkMeta {
            key: wal_chunk_file_key(1, EPOCH_SNAPSHOT_LEN, 0, 4096),
            epoch: EPOCH_SNAPSHOT_LEN,
            start_off: 0,
            end_off: 4096,
            last: false,
        });
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();
        assert!(worker.retry_upload.is_some());
        worker.finish_retry();
        assert!(
            !worker.upload_results[&EPOCH_SNAPSHOT_LEN]
                .failed_chunks
                .is_empty()
        );
        assert!(dfs.calls().is_empty());

        drop(reservation);
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert!(worker.retry_upload.is_some());
        worker.finish_retry();
        assert!(
            worker.upload_results[&EPOCH_SNAPSHOT_LEN]
                .failed_chunks
                .is_empty()
        );
        assert_eq!(dfs.calls().len(), 1);
    }

    #[test]
    fn test_snapshot_keeps_covered_retry_until_it_finishes() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(8, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.epoch_id = 9;
        worker.service_worker_epoch.store(9, Ordering::SeqCst);
        for epoch in [7, 8] {
            worker.record_failed_chunk(WalChunkMeta {
                key: wal_chunk_file_key(1, epoch, 0, 4096),
                epoch,
                start_off: 0,
                end_off: 4096,
                last: false,
            });
        }
        let (started_tx, started_rx) = std_mpsc::channel();
        let (release_tx, release_rx) = std_mpsc::channel();
        worker.retry_upload = Some(BackgroundWal {
            chunk: worker.upload_results[&7].failed_chunks[0].clone(),
            join_handle: dfs.get_runtime().spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            }),
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(7);
        snapshot.store_meta.mut_manifest().set_epoch_id(7);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);
        worker.handle_snapshot(snapshot);
        assert!(worker.retry_upload.is_some());
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 7);
        release_tx.send(()).unwrap();
        worker.finish_retry();
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 8);
        worker.finish_retry();
        worker.wait_snap_and_recover_healthy();

        assert_eq!(worker.upload_results.len(), 1);
        assert!(worker.upload_results.contains_key(&8));
        assert!(worker.upload_results[&8].failed_chunks.is_empty());
        assert!(!dfs.calls().iter().any(|call| matches!(
            call,
            UploadCall::Put { key, .. } if key == &wal_chunk_file_key(1, 7, 0, 4096)
        )));
    }

    #[test]
    fn test_persisted_snapshot_waits_for_old_retry_before_new_retry() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(8, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.epoch_id = 9;
        worker.service_worker_epoch.store(9, Ordering::SeqCst);
        let covered = WalChunkMeta {
            key: wal_chunk_file_key(1, 7, 0, 4096),
            epoch: 7,
            start_off: 0,
            end_off: 4096,
            last: false,
        };
        worker.record_failed_chunk(covered.clone());
        let (started_tx, started_rx) = std_mpsc::channel();
        let (release_tx, release_rx) = std_mpsc::channel();
        worker.retry_upload = Some(BackgroundWal {
            chunk: covered,
            join_handle: dfs.get_runtime().spawn_blocking(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            }),
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(7);
        snapshot.store_meta.mut_manifest().set_epoch_id(7);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(0);
        worker.handle_snapshot(snapshot);
        worker.wait_snap_and_recover_healthy();
        assert!(worker.upload_results.is_empty());
        assert!(worker.retry_upload.is_some());

        worker.record_failed_chunk(WalChunkMeta {
            key: wal_chunk_file_key(1, 8, 0, 4096),
            epoch: 8,
            start_off: 0,
            end_off: 4096,
            last: false,
        });
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 7);

        release_tx.send(()).unwrap();
        worker.finish_retry();
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 8);
        worker.finish_retry();
        assert!(worker.upload_results[&8].failed_chunks.is_empty());
    }

    #[test]
    fn test_covered_retry_keeps_memory_until_it_finishes() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(8, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.memory_limiter = MemoryLimiter::new(20 * 1024);
        worker.epoch_id = 9;
        worker.service_worker_epoch.store(9, Ordering::SeqCst);
        for epoch in [7, 8] {
            worker.record_failed_chunk(WalChunkMeta {
                key: wal_chunk_file_key(1, epoch, 0, 4096),
                epoch,
                start_off: 0,
                end_off: 4096,
                last: false,
            });
        }
        let limiter = worker.memory_limiter.clone();
        let (started_tx, started_rx) = std_mpsc::channel();
        let (release_tx, release_rx) = std_mpsc::channel();
        worker.retry_upload = Some(BackgroundWal {
            chunk: worker.upload_results[&7].failed_chunks[0].clone(),
            join_handle: dfs.get_runtime().spawn_blocking(move || {
                let _reserved = limiter.acquire(20 * 1024)?;
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            }),
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(7);
        snapshot.store_meta.mut_manifest().set_epoch_id(7);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);
        worker.handle_snapshot(snapshot);
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();
        assert!(worker.retry_upload.is_some());
        assert!(dfs.calls().is_empty());

        release_tx.send(()).unwrap();
        worker.finish_retry();
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 8);
        worker.finish_retry();
        worker.wait_snap_and_recover_healthy();
        assert!(worker.healthy.is_healthy());
    }

    #[test]
    fn test_covered_chunk_retries_after_snapshot_failure() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(7, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.epoch_id = 8;
        worker.service_worker_epoch.store(8, Ordering::SeqCst);
        worker.record_failed_chunk(WalChunkMeta {
            key: wal_chunk_file_key(1, 7, 0, 4096),
            epoch: 7,
            start_off: 0,
            end_off: 4096,
            last: false,
        });
        worker.snapshot_state = SnapshotState::Persisting(BackgroundSnapshot {
            manifest_epoch_id: 7,
            delayed_to_epoch_id: 7,
            join_handle: dfs
                .get_runtime()
                .spawn(async { Err(Error::Dfs("snapshot failed".to_string())) }),
        });
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();
        assert!(worker.retry_upload.is_none());
        worker.wait_snap_and_recover_healthy();
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        assert_eq!(worker.retry_upload.as_ref().unwrap().chunk.epoch, 7);
        worker.finish_retry();
        assert!(worker.upload_results[&7].failed_chunks.is_empty());
    }

    #[test]
    fn test_covered_retry_result_survives_snapshot_failure() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        let chunk = WalChunkMeta {
            key: wal_chunk_file_key(1, 7, 0, 4096),
            epoch: 7,
            start_off: 0,
            end_off: 4096,
            last: false,
        };
        worker.record_failed_chunk(chunk.clone());
        worker.retry_upload = Some(BackgroundWal {
            chunk,
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        worker.snapshot_state = SnapshotState::Persisting(BackgroundSnapshot {
            manifest_epoch_id: 7,
            delayed_to_epoch_id: 7,
            join_handle: dfs
                .get_runtime()
                .spawn(async { Err(Error::Dfs("snapshot failed".to_string())) }),
        });

        worker.wait_snap_and_recover_healthy();
        worker.finish_retry();

        assert!(worker.retry_upload.is_none());
        assert!(worker.upload_results[&7].failed_chunks.is_empty());
    }

    #[test]
    fn test_snapshot_covers_only_chunks_in_manifest() {
        let (mut worker, ..) = new_snapshot_lifecycle_test_worker();
        worker.healthy.set_unhealthy();
        worker.record_failed_chunk(WalChunkMeta {
            key: "covered".to_string(),
            epoch: 1,
            start_off: 0,
            end_off: 1,
            last: false,
        });
        worker.record_failed_chunk(WalChunkMeta {
            key: "uncovered".to_string(),
            epoch: 2,
            start_off: 0,
            end_off: 1,
            last: false,
        });

        worker.handle_snapshot(new_test_prepared_snapshot());
        worker.wait_snap_and_recover_healthy();

        assert!(!worker.healthy.is_healthy());
        assert_eq!(worker.upload_results.len(), 1);
        assert_eq!(worker.upload_results[&2].failed_chunks[0].key, "uncovered");
        assert!(!worker.upload_results[&2].failed_chunks.is_empty());
    }

    #[test]
    fn test_snapshot_proceeds_when_covered_chunk_upload_fails() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.healthy.set_healthy();
        worker.background_uploads.push_back(BackgroundWal {
            chunk: WalChunkMeta {
                key: "covered".to_string(),
                epoch: 1,
                start_off: 0,
                end_off: 1,
                last: false,
            },
            join_handle: dfs
                .get_runtime()
                .spawn(async { Err(Error::Dfs("upload failed".to_string())) }),
        });
        worker.handle_snapshot(new_test_prepared_snapshot());
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));

        let upload = worker.background_uploads.pop_front().unwrap();
        worker.wait_upload(upload);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::Persisting(_)
        ));
        worker.wait_snap_and_recover_healthy();

        assert!(worker.healthy.is_healthy());
        assert!(worker.upload_results.is_empty());
    }

    #[test]
    fn test_snapshot_waits_for_failed_chunk_after_manifest_epoch() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.healthy.set_unhealthy();
        worker.record_failed_chunk(WalChunkMeta {
            key: "delayed".to_string(),
            epoch: 1,
            start_off: 0,
            end_off: 1,
            last: false,
        });
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(0);
        snapshot.store_meta.mut_manifest().set_epoch_id(0);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);

        worker.handle_snapshot(snapshot);

        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));
        assert_eq!(worker.upload_results.len(), 1);
        assert!(dfs.calls().is_empty());
    }

    #[test]
    fn test_init_failure_rebuilds_closed_wal_after_snapshot_manifest() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.target_file_size = tikv_util::config::ReadableSize::kb(16);
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &config,
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        for epoch in [6, 7] {
            wal_writer.open_file(epoch, 0).unwrap();
        }

        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.init_failed = true;
        worker.upload_results.entry(7).or_default();
        worker.background_uploads.push_back(BackgroundWal {
            chunk: WalChunkMeta {
                key: last_wal_chunk_file_key(1, 4, 0, 4096),
                epoch: 4,
                start_off: 0,
                end_off: 4096,
                last: true,
            },
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        worker.background_uploads.push_back(BackgroundWal {
            chunk: WalChunkMeta {
                key: last_wal_chunk_file_key(1, 7, 0, 4096),
                epoch: 7,
                start_off: 0,
                end_off: 4096,
                last: true,
            },
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        dfs.fail_wal_puts.store(1, Ordering::SeqCst);
        worker.request_snapshot();
        let token = take_snapshot_request(&compact_rx);
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(5);
        snapshot.store_meta.mut_manifest().set_epoch_id(5);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(2);

        worker.handle_snapshot_completion(token, Ok(snapshot));

        assert_eq!(worker.background_uploads.len(), 3);
        assert_eq!(worker.background_uploads[0].chunk.epoch, 4);
        assert_eq!(worker.background_uploads[1].chunk.epoch, 6);
        assert_eq!(worker.background_uploads[2].chunk.epoch, 7);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));
        while let Some(upload) = worker.background_uploads.pop_front() {
            worker.wait_upload(upload);
        }
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));
        assert!(!worker.healthy.is_healthy());
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;
        worker.try_retry_failed_chunk();
        worker.finish_retry();
        worker.wait_snap_and_recover_healthy();

        assert!(worker.healthy.is_healthy());
        assert!(!worker.init_failed);
        assert!(dfs.calls().iter().any(|call| matches!(
            call,
            UploadCall::Put { key, .. } if key == &last_wal_chunk_file_key(1, 6, 0, 16 * 1024)
        )));
        assert!(!dfs.calls().iter().any(|call| matches!(
            call,
            UploadCall::Put { key, .. } if key == &last_wal_chunk_file_key(1, 7, 0, 16 * 1024)
        )));
    }

    #[test]
    fn test_init_does_not_record_incomplete_epoch_as_uploaded() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.epoch_id = 3;
        worker.service_worker_epoch.store(6, Ordering::SeqCst);
        *dfs.listed_objects.lock().unwrap() = vec![
            ListObjectContent {
                key: last_wal_chunk_file_key(1, 1, 0, 4096),
                ..Default::default()
            },
            ListObjectContent {
                key: wal_chunk_file_key(1, 2, 0, 4096),
                ..Default::default()
            },
        ];

        assert!(worker.init().is_err());
        assert_eq!(worker.upload_results.len(), 1);
        assert!(worker.upload_results.contains_key(&1));

        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(1);
        assert!(worker.rebuild_closed_wal_for_snapshot(&snapshot).is_err());
    }

    #[test]
    fn test_snapshot_rebuild_rejects_overwritten_wal_epoch() {
        let (mut worker, ..) = new_snapshot_lifecycle_test_worker();
        worker.service_worker_epoch.store(10, Ordering::SeqCst);
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(5);

        assert!(worker.rebuild_closed_wal_for_snapshot(&snapshot).is_err());
        assert!(worker.background_uploads.is_empty());
    }

    #[test]
    fn test_snapshot_rebuild_fills_gap_after_recorded_epoch() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.target_file_size = tikv_util::config::ReadableSize::kb(16);
        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &config,
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(7, 0).unwrap();

        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.upload_results.entry(6).or_default();
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(5);

        worker.rebuild_closed_wal_for_snapshot(&snapshot).unwrap();

        assert_eq!(worker.background_uploads.len(), 1);
        assert_eq!(worker.background_uploads[0].chunk.epoch, 7);
        while let Some(upload) = worker.background_uploads.pop_front() {
            worker.wait_upload(upload);
        }
        assert!(dfs.calls().iter().any(|call| matches!(
            call,
            UploadCall::Put { key, .. } if key == &last_wal_chunk_file_key(1, 7, 0, 16 * 1024)
        )));
    }

    #[test]
    fn test_failed_chunk_waits_for_a_later_covering_snapshot() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let (mut worker, compact_rx, _) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.epoch_id = 9;
        worker.healthy.set_unhealthy();
        worker.record_failed_chunk(WalChunkMeta {
            key: last_wal_chunk_file_key(1, 7, 0, 4096),
            epoch: 7,
            start_off: 0,
            end_off: 4096,
            last: true,
        });
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();
        worker.finish_retry();
        worker.try_retry_snapshot();
        assert!(matches!(worker.snapshot_state, SnapshotState::Idle));
        assert!(!worker.healthy.is_healthy());
        assert!(compact_rx.try_recv().is_err());

        worker.request_snapshot();
        let token = take_snapshot_request(&compact_rx);
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(7);
        snapshot.store_meta.mut_manifest().set_epoch_id(7);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);
        worker.handle_snapshot_completion(token, Ok(snapshot));
        worker.wait_snap_and_recover_healthy();

        assert!(worker.healthy.is_healthy());
        assert!(worker.upload_results.is_empty());
    }

    #[test]
    fn test_overwritten_chunk_waits_for_a_later_snapshot() {
        let (mut worker, compact_rx, _) = new_snapshot_lifecycle_test_worker();
        worker.record_failed_chunk(WalChunkMeta {
            key: last_wal_chunk_file_key(1, 5, 0, 4096),
            epoch: 5,
            start_off: 0,
            end_off: 4096,
            last: true,
        });
        worker.service_worker_epoch.store(9, Ordering::SeqCst);
        worker.last_chunk_retry_time = Instant::now() - WAL_CHUNK_RETRY_INTERVAL;

        worker.try_retry_failed_chunk();
        worker.try_retry_snapshot();

        assert!(worker.retry_upload.is_none());
        assert!(matches!(worker.snapshot_state, SnapshotState::Idle));
        assert!(compact_rx.try_recv().is_err());
    }

    #[test]
    fn test_failed_snapshot_wal_rebuild_retries_without_rotation() {
        use crate::{
            config::Config,
            writer::{WalWriter, WriterType},
        };

        let tmp_dir = tempfile::tempdir().unwrap();
        let (mut worker, compact_rx, _) = new_snapshot_lifecycle_test_worker();
        worker.config.dir = tmp_dir.path().to_path_buf();
        worker.init_failed = true;
        worker.healthy.set_unhealthy();
        worker.epoch_id = 7;
        worker.service_worker_epoch.store(7, Ordering::SeqCst);
        worker.request_snapshot();
        let token = take_snapshot_request(&compact_rx);
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(5);
        snapshot.store_meta.mut_manifest().set_epoch_id(5);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);

        worker.handle_snapshot_completion(token, Ok(snapshot));
        worker.try_retry_snapshot();

        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::RetryAfter(_)
        ));
        assert!(!worker.healthy.is_healthy());
        assert!(compact_rx.try_recv().is_err());

        let mut wal_writer = WalWriter::new(
            tmp_dir.path(),
            &Config::default(),
            Arc::new(AtomicU32::new(0)),
            WriterType::Async,
        );
        wal_writer.open_file(6, 0).unwrap();
        if let SnapshotState::RetryAfter(retry_at) = &mut worker.snapshot_state {
            *retry_at = Instant::now();
        }
        worker.try_retry_snapshot();
        let retry_token = take_snapshot_request(&compact_rx);
        assert_ne!(retry_token, token);
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(5);
        snapshot.store_meta.mut_manifest().set_epoch_id(5);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);
        worker.handle_snapshot_completion(retry_token, Ok(snapshot));
        worker.wait_uploads();
        worker.wait_snap_and_recover_healthy();

        assert!(worker.healthy.is_healthy());
    }

    #[test]
    fn test_failed_snapshot_preparation_retries_without_rotation() {
        let (mut worker, compact_rx, _) = new_snapshot_lifecycle_test_worker();
        worker.init_failed = true;
        worker.request_snapshot();
        let token = take_snapshot_request(&compact_rx);

        worker.handle_snapshot_completion(token, Err(Error::Dfs("temporary".to_string())));

        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::RetryAfter(_)
        ));
        assert_eq!(worker.skip_sync_before_epoch, 0);
        assert!(!worker.healthy.is_healthy());
        if let SnapshotState::RetryAfter(retry_at) = &mut worker.snapshot_state {
            *retry_at = Instant::now();
        }
        worker.try_retry_snapshot();
        let retry_token = take_snapshot_request(&compact_rx);
        assert_ne!(retry_token, token);
    }

    #[test]
    fn test_failed_snapshot_upload_retries_without_rotation() {
        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.init_failed = true;
        worker.snapshot_state = SnapshotState::Persisting(BackgroundSnapshot {
            manifest_epoch_id: 1,
            delayed_to_epoch_id: 1,
            join_handle: dfs
                .get_runtime()
                .spawn(async { Err(Error::Dfs("temporary".to_string())) }),
        });

        worker.wait_snap_and_recover_healthy();

        assert!(worker.init_failed);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::RetryAfter(_)
        ));
        worker.try_retry_snapshot();
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::RetryAfter(_)
        ));
        if let SnapshotState::RetryAfter(retry_at) = &mut worker.snapshot_state {
            *retry_at = Instant::now();
        }
        worker.try_retry_snapshot();
        let _ = take_snapshot_request(&compact_rx);
    }

    #[test]
    fn test_snapshot_boundary_replaces_waiting_retry() {
        let (mut worker, compact_rx, _) = new_snapshot_lifecycle_test_worker();
        worker.snapshot_state = SnapshotState::RetryAfter(Instant::now() + SNAPSHOT_RETRY_INTERVAL);
        worker.skip_sync_before_epoch = EPOCH_SNAPSHOT_LEN + 1;

        worker.handle_rotate(EPOCH_SNAPSHOT_LEN, false);

        let token = take_snapshot_request(&compact_rx);
        assert!(matches!(worker.snapshot_state, SnapshotState::Preparing(t) if t == token));
    }

    #[test]
    fn test_snapshot_boundary_replaces_snapshot_blocked_by_failed_chunk() {
        let (mut worker, compact_rx, _) = new_snapshot_lifecycle_test_worker();
        worker.record_failed_chunk(WalChunkMeta {
            key: "failed".to_string(),
            epoch: 2,
            start_off: 0,
            end_off: 1,
            last: false,
        });
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(1);
        snapshot.store_meta.mut_manifest().set_epoch_id(1);
        snapshot.store_meta.mut_manifest().set_delayed_epoches(1);
        worker.handle_snapshot(snapshot);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));

        worker.handle_rotate(EPOCH_SNAPSHOT_LEN, false);

        let token = take_snapshot_request(&compact_rx);
        assert!(matches!(worker.snapshot_state, SnapshotState::Preparing(t) if t == token));
    }

    #[test]
    fn test_snapshot_retry_waits_for_manifest_to_cover_skipped_wal() {
        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.epoch_id = 74;
        worker.persisted_snap_delayed_to_epoch = 9;
        worker.snapshot_state = SnapshotState::Persisting(BackgroundSnapshot {
            manifest_epoch_id: 73,
            delayed_to_epoch_id: 73,
            join_handle: dfs
                .get_runtime()
                .spawn(async { Err(Error::Dfs("temporary".to_string())) }),
        });
        worker.wait_snap_and_recover_healthy();
        assert_eq!(worker.skip_sync_before_epoch, 81);
        assert!(!worker.healthy.is_healthy());

        if let SnapshotState::RetryAfter(retry_at) = &mut worker.snapshot_state {
            *retry_at = Instant::now();
        }
        worker.compacted_epoch.store(73, Ordering::SeqCst);
        worker.try_retry_snapshot();
        assert!(compact_rx.try_recv().is_err());

        worker.epoch_id = 82;
        worker.compacted_epoch.store(80, Ordering::SeqCst);
        worker.try_retry_snapshot();
        let token = take_snapshot_request(&compact_rx);
        let mut stale_snapshot = new_test_prepared_snapshot();
        stale_snapshot.store_meta.set_epoch(73);
        worker.handle_snapshot_completion(token, Ok(stale_snapshot));
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::RetryAfter(_)
        ));
        assert!(!worker.healthy.is_healthy());

        if let SnapshotState::RetryAfter(retry_at) = &mut worker.snapshot_state {
            *retry_at = Instant::now();
        }
        worker.try_retry_snapshot();
        let token = take_snapshot_request(&compact_rx);
        let mut covering_snapshot = new_test_prepared_snapshot();
        covering_snapshot.store_meta.set_epoch(80);
        covering_snapshot.store_meta.mut_manifest().set_epoch_id(80);
        worker.handle_snapshot_completion(token, Ok(covering_snapshot));
        worker.wait_snap_and_recover_healthy();

        assert!(worker.healthy.is_healthy());
    }

    #[test]
    fn test_chunk_retry_restores_health_after_snapshot_covers_skipped_wal() {
        let (mut worker, _, dfs) = new_snapshot_lifecycle_test_worker();
        worker.epoch_id = 82;
        worker.set_unhealthy(73);
        assert_eq!(worker.skip_sync_before_epoch, 81);

        // Persist a snapshot covering all skipped WAL before another upload fails.
        let mut snapshot = new_test_prepared_snapshot();
        snapshot.store_meta.set_epoch(80);
        snapshot.store_meta.mut_manifest().set_epoch_id(80);
        worker.handle_snapshot(snapshot);
        worker.wait_snap_and_recover_healthy();
        assert_eq!(worker.skip_sync_before_epoch, 0);
        assert!(worker.healthy.is_healthy());

        let chunk = WalChunkMeta {
            key: wal_chunk_file_key(1, 82, 0, 4096),
            epoch: 82,
            start_off: 0,
            end_off: 4096,
            last: false,
        };
        worker.wait_upload(BackgroundWal {
            chunk: chunk.clone(),
            join_handle: dfs
                .get_runtime()
                .spawn(async { Err(Error::Dfs("temporary upload failure".to_string())) }),
        });
        assert!(!worker.healthy.is_healthy());

        // A successful chunk retry must recover health without another snapshot.
        worker.retry_upload = Some(BackgroundWal {
            chunk,
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });
        worker.finish_retry();
        assert!(worker.upload_results[&82].failed_chunks.is_empty());
        assert!(worker.healthy.is_healthy());
    }

    #[test]
    fn test_chunk_retry_does_not_hide_failed_snapshot_preparation() {
        let (mut worker, compact_rx, dfs) = new_snapshot_lifecycle_test_worker();
        worker.request_snapshot();
        let token = take_snapshot_request(&compact_rx);
        worker.handle_snapshot_completion(token, Err(Error::Dfs("temporary".to_string())));
        let chunk = WalChunkMeta {
            key: "retried".to_string(),
            epoch: worker.epoch_id - 1,
            start_off: 0,
            end_off: 1,
            last: false,
        };
        worker.record_failed_chunk(chunk.clone());
        worker.retry_upload = Some(BackgroundWal {
            chunk,
            join_handle: dfs.get_runtime().spawn(async { Ok(()) }),
        });

        worker.finish_retry();

        assert!(
            worker.upload_results[&(worker.epoch_id - 1)]
                .failed_chunks
                .is_empty()
        );
        assert!(!worker.healthy.is_healthy());
        assert!(worker.snapshot_preparation_failed);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::RetryAfter(_)
        ));

        worker.request_snapshot();
        let token = take_snapshot_request(&compact_rx);
        worker.handle_snapshot_completion(token, Ok(new_test_prepared_snapshot()));
        worker.wait_snap_and_recover_healthy();

        assert!(!worker.snapshot_preparation_failed);
        assert!(worker.healthy.is_healthy());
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

                // Pause A at the selected snapshot stage.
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
                            manifest_epoch_id: 1,
                            delayed_to_epoch_id: 1,
                            join_handle,
                        });
                        Some((release, completed))
                    }
                };

                // Finish disabling A, then start B with a new snapshot request.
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

                // Complete A after B has started.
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
            ),
            Arc::new(SnapshotUploadTestDfs::new()),
            false,
            75,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            task_rx,
            compact_tx,
            Arc::new(AtomicU32::new(0)),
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
            ),
            dfs,
            true,
            1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            Arc::new(AtomicU32::new(0)),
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
            ),
            dfs,
            true,
            1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            Arc::new(AtomicU32::new(0)),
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
            ),
            dfs,
            true,
            1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            Arc::new(AtomicU32::new(0)),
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
