// Copyright 2023 PingCAP, Inc.

use std::{
    collections::VecDeque,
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
    parse_delayed_to_epoch_from_snapshot_key, snapshot_store_meta_key, wal_chunk_file_key,
    wal_chunk_file_prefix, wal_file_name,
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

    pub(crate) rlog_cache_capacity: usize,
    pub(crate) rlog_cache_size_threshold: usize,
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
        rlog_cache_capacity: usize,
        rlog_cache_size_threshold: usize,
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
            rlog_cache_capacity,
            rlog_cache_size_threshold,
            memory_limit,
            flush_chunk_interval,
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

struct PendingWalDurability {
    epoch_id: u32,
    file_off: u64,
    callback: DfsResultCallback,
}

#[derive(Default)]
struct RecoveryAnchor {
    // A snapshot delayed to epoch N, together with its required WAL, restores
    // the logical position at the beginning of epoch N + 1.
    last_fully_covered_epoch: Option<u32>,
}

impl RecoveryAnchor {
    fn establish(&mut self, last_fully_covered_epoch: u32) {
        self.last_fully_covered_epoch = Some(
            self.last_fully_covered_epoch
                .map_or(last_fully_covered_epoch, |epoch| {
                    epoch.min(last_fully_covered_epoch)
                }),
        );
    }

    fn invalidate(&mut self) {
        self.last_fully_covered_epoch = None;
    }
}

enum WalDurability {
    Durable,
    Pending,
    Rejected(Error),
}

enum SnapshotState {
    Idle,
    Preparing,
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
    // Changed only by Enable and Disable. Pending durability requests can run
    // the worker without changing this configured state.
    configured: bool,
    // The earliest known fully covered epoch. Its snapshot and continuous
    // remote WAL chain reconstruct the beginning of the following epoch.
    // Reset when the worker stops or the chain is broken.
    recovery_anchor: RecoveryAnchor,
    pending_wal_durability: Vec<PendingWalDurability>,
    exited_normally: bool,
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
        initially_configured: bool,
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
            configured: initially_configured,
            recovery_anchor: RecoveryAnchor::default(),
            pending_wal_durability: Vec::new(),
            exited_normally: false,
        }
    }

    // `init` will rebuild the last wal chunk persistence states. If no wal chunk
    // found in the epoch range from `epoch_id - 3` to `epoch_id`, trigger an
    // instant rfengine snapshot.
    pub(crate) fn init(&mut self, recover_current_epoch: bool) -> Result<()> {
        // Wait for node bootstrapped.
        info!("dfs worker wait for store bootstrapped.");
        let store_id = self.wait_for_bootstrapped();
        debug_assert!(store_id > 0);
        info!("{}: dfs worker start init.", store_id);
        let Some(snapshot_delayed_to_epoch) = self.init_snapshot() else {
            return Err(Error::Dfs(
                "no snapshot available to establish a recovery anchor".to_string(),
            ));
        };
        if self.is_snap_lag_too_much() {
            return Err(Error::Dfs("snapshot lag too much".to_string()));
        }
        // We start to check WAL integrity from the persisted_snap_delayed_to_epoch + 1,
        // so if there is chunk missing and we not able to rebuild, the init
        // failed and the healthy would be remain false.
        let mut check_epoch = self.persisted_snap_delayed_to_epoch + 1;
        let store_id = self.get_engine_id();
        loop {
            if check_epoch > self.epoch_id {
                break;
            }
            if check_epoch == self.epoch_id && !recover_current_epoch {
                // During regular startup, async WAL may lag behind sync WAL and is
                // caught up by writes queued before the DFS worker starts. Do not let
                // remote progress move ahead of those recovery writes. An on-demand
                // start runs after the service worker has processed them, so it can
                // safely recover the open epoch.
                break;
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
            let (integral_chunks, last_end_off, has_last) =
                get_integral_wal_chunks(&chunk_metas, check_epoch);
            for chunk in integral_chunks {
                self.upload_results.push_back((chunk, true));
            }
            if has_last {
                check_epoch += 1;
                continue;
            }
            if check_epoch == self.epoch_id {
                // It is the latest epoch, it is expected that has_last is false.
                self.start_off = last_end_off;
                self.sync_off = last_end_off;
                break;
            }
            // Now the wal chunk of the current epoch is incomplete.
            if check_epoch < self.near_overwritten_epoch() {
                return Err(Error::Dfs("chunk lag too much".to_string()));
            }
            // By reset the epoch to an earlier one, we may rewrite the already uploaded
            // WAL epoch files, but as we handle the overlap in get_integral_wal_chunks,
            // it is ok.
            self.reset(check_epoch);
            break;
        }
        self.recovery_anchor.establish(snapshot_delayed_to_epoch);
        Ok(())
    }

    fn need_snapshot_after_init(&self) -> bool {
        self.persisted_snap_delayed_to_epoch + EPOCH_SNAPSHOT_LEN <= self.epoch_id
    }

    fn init_snapshot(&mut self) -> Option<u32> {
        let prefix = self.dfs.get_prefix();
        let store_id = self.get_engine_id();
        match find_latest_snapshot(self.dfs.clone(), &prefix, store_id, self.epoch_id) {
            Ok(snap_key) => {
                let snap_delayed_to_epoch =
                    parse_delayed_to_epoch_from_snapshot_key(snap_key.as_deref());
                if let Some(snap_delayed_to_epoch) = snap_delayed_to_epoch {
                    self.persisted_snap_delayed_to_epoch = snap_delayed_to_epoch;
                }
                snap_delayed_to_epoch
            }
            Err(err) => {
                error!("{}: failed to find snapshot key: {}", store_id, err);
                None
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
        if self.configured {
            self.start(self.epoch_id, false);
        } else {
            self.healthy.set_unhealthy();
        }
        loop {
            let recv_res = self.task_rx.recv_timeout(Duration::from_millis(100));
            if self.should_run() {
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
                self.fail_pending_wal_durability_on_close();
                self.exited_normally = true;
                return;
            }
            match task {
                ObjectStorageTask::Enable { epoch_id, callback } => {
                    self.set_configured(epoch_id);
                    let _ = callback.send(Ok(()));
                }
                ObjectStorageTask::Disable { callback } => {
                    self.clear_configured();
                    let _ = callback.send(Ok(()));
                }
                ObjectStorageTask::Sync { epoch_id, file_off } => {
                    if !self.should_run() {
                        continue;
                    }
                    if let Err(err) = self.handle_sync(epoch_id, file_off) {
                        error!("dfs worker handle_sync failed, set unhealthy"; "err" => ?err);
                        self.set_unhealthy(epoch_id);
                    }
                }
                ObjectStorageTask::Rotate { epoch_id, file_off } => {
                    if !self.should_run() {
                        continue;
                    }
                    if self.need_sync_on_rotate(epoch_id, file_off) {
                        info!("{} dfs worker need sync before rotate", self.get_engine_id();
                            "current_epoch" => self.epoch_id, "current_sync_off" => self.sync_off,
                            "epoch_id" => epoch_id, "file_off" => file_off,
                        );
                        if let Err(err) = self.handle_sync(epoch_id, file_off) {
                            error!("dfs worker handle_sync failed, set unhealthy"; "err" => ?err);
                            self.set_unhealthy(epoch_id);
                            // always update epoch_id on rotate, so the epoch_id never fall
                            // behind and we never rebuild_wal after first sync.
                            self.reset(epoch_id + 1);
                            return;
                        }
                    }
                    self.handle_rotate(epoch_id);
                }
                ObjectStorageTask::Flush(notify) => {
                    // Send flush task before close in normal case. If close without flush, we can
                    // construct the case for wal chunk recovery in random test.
                    self.flush();
                    drop(notify);
                }
                ObjectStorageTask::EnsureWalDurable {
                    epoch_id,
                    file_off,
                    callback,
                } => {
                    fail_point!(
                        "rfengine::dfs_worker_exit_before_ensure_wal_durable",
                        |_| ()
                    );
                    self.handle_ensure_wal_durable(epoch_id, file_off, callback);
                }
                ObjectStorageTask::Snapshot(res) => match res {
                    Ok(prepared_snap) => {
                        if !self.should_run() {
                            continue;
                        }
                        self.handle_snapshot(prepared_snap);
                    }
                    Err(err) => {
                        if !self.should_run() {
                            continue;
                        }
                        error!("dfs worker prepare snapshot failed, set unhealthy"; "err" => ?err);
                        self.set_unhealthy(self.epoch_id);
                        self.snapshot_state = SnapshotState::Idle;
                        self.fail_pending_wal_durability(format!(
                            "failed to prepare recovery snapshot: {err}"
                        ));
                    }
                },
                ObjectStorageTask::Close => unreachable!(),
            }
        }
    }

    fn should_run(&self) -> bool {
        self.configured || !self.pending_wal_durability.is_empty()
    }

    fn set_configured(&mut self, epoch_id: u32) {
        if self.configured {
            return;
        }
        let was_running = self.should_run();
        self.configured = true;
        if !was_running {
            self.start(epoch_id, false);
        } else if self.need_snapshot_after_init() {
            self.request_snapshot();
        }
    }

    fn clear_configured(&mut self) {
        if !self.configured {
            return;
        }
        let was_running = self.should_run();
        self.configured = false;
        if was_running && !self.should_run() {
            self.stop();
        }
    }

    fn start(&mut self, epoch_id: u32, recover_current_epoch: bool) {
        debug_assert!(self.should_run());
        self.recovery_anchor = RecoveryAnchor::default();
        self.healthy.set_unhealthy();
        self.reset(epoch_id);
        self.background_uploads.clear();
        self.upload_results.clear();
        self.snapshot_state = SnapshotState::Idle;
        self.persisted_snap_delayed_to_epoch = 0;
        self.skip_sync_before_epoch = 0;
        let init_res = self.init(recover_current_epoch);
        match &init_res {
            Ok(()) => {
                if self.configured && self.need_snapshot_after_init() {
                    self.request_snapshot();
                }
                info!("dfs worker init ok, set healthy");
                self.healthy.set_healthy();
            }
            Err(err) => {
                error!("dfs worker init failed, keep unhealthy"; "err" => ?err);
                self.healthy.set_unhealthy();
                if !self.request_snapshot() {
                    self.fail_pending_wal_durability(format!(
                        "failed to request a recovery snapshot after DFS initialization failed: \
                         {err}"
                    ));
                }
            }
        }
    }

    fn stop(&mut self) {
        debug_assert!(!self.should_run());
        self.flush_wal();
        self.recovery_anchor = RecoveryAnchor::default();
        self.healthy.set_unhealthy();
        self.buf.clear();
        self.async_wal_file = None;
        // Runtime disable is not an upload barrier. Immediate re-enable may overlap
        // with old uploads, causing redundant I/O and conservative health/retry state.
        // Restore correctness is unaffected; runtime toggles are rare, so this is
        // accepted instead of waiting for object storage.
        self.background_uploads.clear();
        self.upload_results.clear();
        self.snapshot_state = SnapshotState::Idle;
        self.persisted_snap_delayed_to_epoch = 0;
        self.skip_sync_before_epoch = 0;
        self.start_off = 0;
        self.sync_off = 0;
    }

    fn flush(&mut self) -> bool {
        if !self.should_run() {
            return false;
        }
        self.flush_wal();
        self.wait_snap_and_recover_healthy();
        self.healthy.is_healthy()
    }

    fn flush_wal(&mut self) {
        if !self.buf.is_empty() {
            self.next_chunk(false);
        }
        self.wait_uploads();
    }

    fn handle_ensure_wal_durable(
        &mut self,
        epoch_id: u32,
        file_off: u64,
        callback: DfsResultCallback,
    ) {
        let was_running = self.should_run();
        match self.try_make_wal_durable(epoch_id, file_off) {
            WalDurability::Durable => {
                callback(Ok(()));
                return;
            }
            WalDurability::Pending => {}
            WalDurability::Rejected(err) => {
                callback(Err(err));
                return;
            }
        }

        self.pending_wal_durability.push(PendingWalDurability {
            epoch_id,
            file_off,
            callback,
        });
        if !was_running {
            self.start(epoch_id, true);
            if self.healthy.is_healthy() {
                match self.try_make_wal_durable(epoch_id, file_off) {
                    WalDurability::Durable => self.retry_pending_wal_durability(),
                    WalDurability::Pending => {
                        if !self.request_snapshot() {
                            self.fail_pending_wal_durability(
                                "compact worker is closed while requesting a recovery snapshot",
                            );
                        }
                    }
                    WalDurability::Rejected(err) => {
                        self.fail_pending_wal_durability(err.to_string())
                    }
                }
            }
            return;
        }

        if !self.request_snapshot() {
            self.fail_pending_wal_durability(
                "compact worker is closed while requesting a recovery snapshot",
            );
        }
    }

    fn try_make_wal_durable(&mut self, epoch_id: u32, file_off: u64) -> WalDurability {
        if !self.should_run() {
            return WalDurability::Pending;
        }
        match self.check_wal_durability(epoch_id, file_off) {
            WalDurability::Pending => {}
            durability => return durability,
        }

        if (epoch_id, file_off) > (self.epoch_id, self.sync_off) {
            if let Err(err) = self.handle_sync(epoch_id, file_off) {
                error!("dfs worker failed to sync required WAL, set unhealthy";
                    "err" => ?err,
                    "required_epoch" => epoch_id,
                    "required_offset" => file_off,
                );
                let current_epoch = self.epoch_id;
                self.reset(current_epoch);
                self.set_unhealthy(epoch_id);
                return WalDurability::Pending;
            }
        }
        self.flush_wal();
        self.check_wal_durability(epoch_id, file_off)
    }

    fn check_wal_durability(&self, epoch_id: u32, file_off: u64) -> WalDurability {
        let Some(last_fully_covered_epoch) = self.recovery_anchor.last_fully_covered_epoch else {
            return WalDurability::Pending;
        };
        if epoch_id <= last_fully_covered_epoch {
            error!(
                "{}: reject WAL durability request not after the recovery anchor",
                self.get_engine_id();
                "required_epoch" => epoch_id,
                "recovery_anchor_last_fully_covered_epoch" => last_fully_covered_epoch,
            );
            return WalDurability::Rejected(Error::Dfs(format!(
                "required WAL epoch {epoch_id} does not follow the recovery anchor's last fully \
                 covered epoch {last_fully_covered_epoch}"
            )));
        }
        if !self.healthy.is_healthy() || !self.buf.is_empty() || !self.background_uploads.is_empty()
        {
            return WalDurability::Pending;
        }
        if (epoch_id, file_off) <= (self.epoch_id, self.start_off) {
            WalDurability::Durable
        } else {
            WalDurability::Pending
        }
    }

    fn request_snapshot(&mut self) -> bool {
        if !matches!(self.snapshot_state, SnapshotState::Idle) {
            return true;
        }
        if self
            .compact_worker_tx
            .send(CompactTask::PrepareSnapshot)
            .is_err()
        {
            error!(
                "{}: compact worker is closed while requesting snapshot",
                self.get_engine_id()
            );
            return false;
        }
        self.snapshot_state = SnapshotState::Preparing;
        true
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
                        self.handle_snapshot(prepared);
                    }
                }
            }
            res => {
                let failure_reason =
                    format!("failed to upload WAL chunk {:?}: {res:?}", upload.chunk);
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
                    self.fail_pending_wal_durability(failure_reason);
                }
            }
        }
    }

    fn uploading_wal_epoch(&self) -> Option<u32> {
        self.background_uploads.front().map(|w| w.chunk.epoch)
    }

    fn set_unhealthy(&mut self, failed_epoch: u32) {
        self.recovery_anchor.invalidate();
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
                self.persisted_snap_delayed_to_epoch = self
                    .persisted_snap_delayed_to_epoch
                    .max(snap.delayed_to_epoch_id);
                if !self.healthy.is_healthy() {
                    for (chunk, success) in self.upload_results.iter() {
                        if !success {
                            warn!(
                                "{} dfs worker unable to recover healthy by snapshot {} as chunk {:?} failed",
                                self.get_engine_id(),
                                snap.delayed_to_epoch_id,
                                chunk,
                            );
                            self.fail_pending_wal_durability(format!(
                                "WAL chunk {chunk:?} failed before snapshot {} became durable",
                                snap.delayed_to_epoch_id
                            ));
                            return;
                        }
                    }
                    self.recovery_anchor.establish(snap.delayed_to_epoch_id);
                    info!(
                        "{} dfs worker recovered healthy by snapshot {}",
                        self.get_engine_id(),
                        snap.delayed_to_epoch_id
                    );
                    self.set_healthy();
                    fail_point!(
                        "dfs_worker_recover_healthy",
                        failpoint_target_matches_store(self.get_engine_id()),
                        |_| {}
                    );
                } else {
                    self.recovery_anchor.establish(snap.delayed_to_epoch_id);
                    self.retry_pending_wal_durability();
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
                self.fail_pending_wal_durability(format!(
                    "failed to upload snapshot {}: {res:?}",
                    snap.delayed_to_epoch_id
                ));
            }
        }
    }

    fn set_healthy(&mut self) {
        self.healthy.set_healthy();
        self.retry_pending_wal_durability();
    }

    fn retry_pending_wal_durability(&mut self) {
        if self.pending_wal_durability.is_empty() {
            return;
        }
        let boundaries = self
            .pending_wal_durability
            .iter()
            .map(|pending| (pending.epoch_id, pending.file_off))
            .collect::<Vec<_>>();
        let results = boundaries
            .into_iter()
            .map(
                |(epoch_id, file_off)| match self.try_make_wal_durable(epoch_id, file_off) {
                    WalDurability::Durable => Ok(()),
                    WalDurability::Pending => Err(Error::Dfs(format!(
                        "required WAL boundary ({epoch_id}, {file_off}) is not durable"
                    ))),
                    WalDurability::Rejected(err) => Err(err),
                },
            )
            .collect();
        self.finish_pending_wal_durability(results);
    }

    fn fail_pending_wal_durability(&mut self, reason: impl Into<String>) {
        if self.pending_wal_durability.is_empty() {
            return;
        }
        let reason = reason.into();
        let results = (0..self.pending_wal_durability.len())
            .map(|_| Err(Error::Dfs(reason.clone())))
            .collect();
        self.finish_pending_wal_durability(results);
    }

    fn finish_pending_wal_durability(&mut self, results: Vec<Result<()>>) {
        for (pending, result) in std::mem::take(&mut self.pending_wal_durability)
            .into_iter()
            .zip(results)
        {
            (pending.callback)(result);
        }
        if !self.should_run() {
            self.stop();
        }
    }

    fn fail_pending_wal_durability_on_close(&mut self) {
        for pending in std::mem::take(&mut self.pending_wal_durability) {
            (pending.callback)(Err(Error::Dfs(
                "DFS worker closed before the required WAL boundary became durable".to_string(),
            )));
        }
    }

    // Upload the remaining data of a closed WAL epoch as its last chunk without
    // changing the live WAL cursor.
    fn rebuild_wal_chunk(&mut self, epoch_id: u32, start_off: u64) -> Result<()> {
        let store_id = self.get_engine_id();
        let mut fd = fs::File::open(wal_file_name(
            self.config.dir.as_path(),
            epoch_id,
            self.epoch_rotate_len,
        ))?;
        if start_off > 0 {
            fd.seek(SeekFrom::Start(start_off))?;
        }
        // Known issue: WAL files are preallocated to `target_file_size`, so
        // `read_to_end` reads and compresses the whole slot before the upload
        // memory limiter is acquired. Rebuilding several delayed epochs can
        // retain multiple large buffers until DFS uploads drain, causing a high
        // memory peak. A logical-EOF-aware, chunked rebuild is deferred because
        // production keeps WAL target sizes bounded and DFS normally drains
        // these uploads quickly.
        let mut wal_data = Vec::new();
        let sync_len = fd
            .read_to_end(&mut wal_data)
            .ctx("rebuild_wal_chunk_read_wal")?;
        self.check_overwritten_epoch_id(epoch_id, "rebuild_wal_chunk")?;

        let end_off = start_off + sync_len as u64;
        info!("{}: rebuild_wal_chunk", store_id; "epoch" => epoch_id,
            "start_off" => start_off, "end_off" => end_off);
        let file_key = last_wal_chunk_file_key(store_id, epoch_id, start_off, end_off);
        let wal_chunk = WalChunkMeta {
            key: file_key.clone(),
            epoch: epoch_id,
            start_off,
            end_off,
            last: true,
        };
        let chunk = self.encode_chunk_data(&wal_data)?;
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
        let insert_at = self
            .background_uploads
            .iter()
            .position(|upload| upload.chunk.epoch > epoch_id)
            .unwrap_or(self.background_uploads.len());
        self.background_uploads.insert(insert_at, bg_upload);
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
                self.rebuild_wal_chunk(rebuild_epoch, self.start_off)?;
                self.reset(rebuild_epoch + 1);
            }
        }
        assert_eq!(epoch_id, self.epoch_id);
        assert!(file_off >= self.sync_off);
        if file_off == self.sync_off {
            // Should not happen, but not a fatal error. Allow for safety.
            warn!("{}: handle_sync: no new data", store_id;
                "epoch_id" => epoch_id, "file_off" => file_off,
                "self.epoch_id" => self.epoch_id, "start_off" => self.start_off, "sync_off" => self.sync_off,
            );
            debug_assert!(false);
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
        self.check_overwritten_epoch_id(self.epoch_id, ctx)
    }

    fn check_overwritten_epoch_id(&self, epoch_id: u32, ctx: &str) -> Result<()> {
        let overwritten_epoch = self.overwritten_epoch();
        if epoch_id <= overwritten_epoch {
            error!("{}: {}: epoch is overwritten", self.get_engine_id(), ctx;
                    "wal.epoch" => epoch_id, "overwritten_epoch" => overwritten_epoch);
            Err(Error::Other(format!("{ctx}: epoch is overwritten")))
        } else {
            Ok(())
        }
    }

    fn handle_rotate(&mut self, epoch_id: u32) {
        debug!("{}: handle_rotate epoch {}", self.get_engine_id(), epoch_id);
        if self.skip_sync_before_epoch <= epoch_id {
            // Call next_chunk even self.buf is empty. This can cover the case the last
            // chunk flushed during stop with no `.last` suffix.
            self.next_chunk(true);
        }
        self.reset(epoch_id + 1);
        if self.configured && epoch_id.is_multiple_of(EPOCH_SNAPSHOT_LEN) {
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

    fn has_complete_uploaded_wal_epoch(&self, epoch_id: u32) -> bool {
        let mut chunks = Vec::new();
        for (chunk, success) in &self.upload_results {
            if chunk.epoch != epoch_id {
                continue;
            }
            if !success {
                return false;
            }
            chunks.push(chunk.clone());
        }
        chunks.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        get_integral_wal_chunks(&chunks, epoch_id).2
    }

    fn rebuild_missing_snapshot_wal(&mut self, prepared_snap: &PreparedSnapshot) -> Result<bool> {
        // This repair is needed for runtime enable: the DFS worker may start
        // after the delayed WAL epochs of its first snapshot have already
        // closed, so it never uploaded them. Before runtime enable, lightweight
        // backup ran continuously and uploaded every closed epoch, so existing
        // snapshot data does not need this repair.
        let snapshot_epoch = prepared_snap.store_meta.epoch;
        let delayed_to_epoch = prepared_snap.get_delayed_to_epoch();
        if snapshot_epoch >= delayed_to_epoch {
            return Ok(false);
        }

        let current_epoch = self.service_worker_epoch.load(Ordering::SeqCst);
        if delayed_to_epoch >= current_epoch {
            return Err(Error::Dfs(format!(
                "snapshot delayed-to epoch {delayed_to_epoch} is not before current WAL epoch \
                 {current_epoch}"
            )));
        }

        let missing_epochs = (snapshot_epoch + 1..=delayed_to_epoch)
            .filter(|epoch| !self.has_complete_uploaded_wal_epoch(*epoch))
            .collect::<Vec<_>>();
        if missing_epochs.is_empty() {
            return Ok(false);
        }

        for epoch_id in missing_epochs {
            // A full replacement chunk supersedes partial or failed attempts for
            // this closed epoch.
            self.upload_results.retain(|(wal, _)| wal.epoch != epoch_id);
            self.rebuild_wal_chunk(epoch_id, 0)?;
        }
        Ok(true)
    }

    fn handle_snapshot(&mut self, prepared_snap: PreparedSnapshot) {
        let uploading_wal_epoch = self.uploading_wal_epoch().unwrap_or(u32::MAX);
        if prepared_snap.get_delayed_to_epoch() >= uploading_wal_epoch {
            // wait for the delayed wal epoches to finish upload to eliminate the
            // possibility that the delayed wal may fail.
            self.snapshot_state = SnapshotState::WaitingWal(prepared_snap);
            return;
        }
        match self.rebuild_missing_snapshot_wal(&prepared_snap) {
            Ok(true) => {
                self.snapshot_state = SnapshotState::WaitingWal(prepared_snap);
                return;
            }
            Ok(false) => {}
            Err(err) => {
                error!(
                    "{}: failed to rebuild WAL required by prepared snapshot",
                    self.get_engine_id();
                    "err" => ?err,
                );
                self.snapshot_state = SnapshotState::Idle;
                self.fail_pending_wal_durability(format!(
                    "failed to rebuild WAL required by recovery snapshot: {err}"
                ));
                return;
            }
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
        let incomplete_wal_epoch = if epoch_id < delayed_to_epoch_id {
            (epoch_id + 1..=delayed_to_epoch_id)
                .find(|epoch| !self.has_complete_uploaded_wal_epoch(*epoch))
        } else {
            None
        };
        if let Some(incomplete_wal_epoch) = incomplete_wal_epoch {
            error!(
                "{}: skip persist snapshot as delayed WAL coverage is incomplete",
                engine_id;
                "snapshot_epoch" => epoch_id,
                "delayed_to_epoch" => delayed_to_epoch_id,
                "incomplete_wal_epoch" => incomplete_wal_epoch,
            );
            self.snapshot_state = SnapshotState::Idle;
            self.fail_pending_wal_durability(format!(
                "WAL epoch {incomplete_wal_epoch} required by snapshot \
                 {delayed_to_epoch_id} is not completely uploaded"
            ));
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

    fn encode_chunk_data(&self, data: &[u8]) -> Result<Vec<u8>> {
        let chunk_header = ChunkHeader::new(self.compression_type());
        let buf_len = data.len();
        let mut chunk = Vec::with_capacity(ChunkHeader::len() + buf_len);
        chunk_header.encode_to(&mut chunk);
        if self.need_compression() {
            compress_lz4(data, &mut chunk)
                .map(|_| chunk)
                .map_err(|err| {
                    error!("{} encode chunk data: compress_lz4 failed", self.get_engine_id(); "err" => ?err);
                    Error::Io(IoError::new(err, "compress_chunk".to_string()))
                })
        } else {
            chunk.extend_from_slice(data);
            Ok(chunk)
        }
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

impl Drop for ObjectStorageWorker {
    fn drop(&mut self) {
        if !self.exited_normally && self.healthy.is_healthy() {
            self.healthy.set_unhealthy();
        }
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

pub(crate) type DfsResultCallback = Box<dyn FnOnce(Result<()>) + Send>;

pub(crate) enum ObjectStorageTask {
    Enable {
        epoch_id: u32,
        callback: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Disable {
        callback: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Sync {
        epoch_id: u32,
        file_off: u64,
    }, // Sync the `epoch_id` wal file to `file_off`.
    Rotate {
        epoch_id: u32,
        file_off: u64,
    }, // Rotate to next epoch.
    Snapshot(Result<PreparedSnapshot>),
    Flush(NotifyOnDrop), // Trigger flush the last chunk, mainly for test.
    // Make the given WAL boundary restorable from object storage before
    // invoking the callback.
    EnsureWalDurable {
        epoch_id: u32,
        file_off: u64,
        callback: DfsResultCallback,
    },
    Close,
}

impl Debug for ObjectStorageTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ObjectStorageTask::Enable { .. } => f.write_str("ObjectStorageTask::Enable"),
            ObjectStorageTask::Disable { .. } => f.write_str("ObjectStorageTask::Disable"),
            ObjectStorageTask::Sync { epoch_id, file_off } => f
                .debug_struct("ObjectStorageTask::Sync")
                .field("epoch_id", epoch_id)
                .field("file_off", file_off)
                .finish(),
            ObjectStorageTask::Rotate { epoch_id, file_off } => f
                .debug_struct("ObjectStorageTask::Rotate")
                .field("epoch_id", epoch_id)
                .field("file_off", file_off)
                .finish(),
            ObjectStorageTask::Snapshot(_) => f.write_str("ObjectStorageTask::Snapshot"),
            ObjectStorageTask::Flush(_) => f.write_str("ObjectStorageTask::Flush"),
            ObjectStorageTask::EnsureWalDurable {
                epoch_id, file_off, ..
            } => f
                .debug_struct("ObjectStorageTask::EnsureWalDurable")
                .field("epoch_id", epoch_id)
                .field("file_off", file_off)
                .finish(),
            ObjectStorageTask::Close => f.write_str("ObjectStorageTask::Close"),
        }
    }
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
    use std::{path::Path, sync::Mutex};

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
        listed_objects: Mutex<Vec<ListObjectContent>>,
        listed_wal_objects: Mutex<Vec<ListObjectContent>>,
    }

    impl SnapshotUploadTestDfs {
        fn new() -> Self {
            Self {
                runtime: tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap(),
                calls: Mutex::new(vec![]),
                listed_objects: Mutex::new(vec![]),
                listed_wal_objects: Mutex::new(vec![]),
            }
        }

        fn set_listed_keys(&self, keys: impl IntoIterator<Item = String>) {
            *self.listed_objects.lock().unwrap() = keys
                .into_iter()
                .map(|key| ListObjectContent {
                    key,
                    ..Default::default()
                })
                .collect();
        }

        fn set_listed_wal_keys(&self, keys: impl IntoIterator<Item = String>) {
            *self.listed_wal_objects.lock().unwrap() = keys
                .into_iter()
                .map(|key| ListObjectContent {
                    key,
                    ..Default::default()
                })
                .collect();
        }

        fn calls(&self) -> Vec<UploadCall> {
            self.calls.lock().unwrap().clone()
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
                self.record(UploadCall::Put {
                    key,
                    len: data.len(),
                });
            }
            Ok(())
        }

        fn list_objects(
            &self,
            _start_after: &str,
            prefix: Option<&str>,
            _max_keys: Option<u32>,
        ) -> std::result::Result<(Vec<ListObjectContent>, Option<String>), String> {
            let objects = if prefix.is_some_and(|prefix| prefix.contains("/wal_chunks/")) {
                self.listed_wal_objects.lock().unwrap().clone()
            } else {
                self.listed_objects.lock().unwrap().clone()
            };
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
                1024 * 1024,
                4096,
                1 << 20,
                None,
            ),
            dfs,
            false,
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
                1024 * 1024,
                4096,
                1 << 20,
                None,
            ),
            dfs,
            false,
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

    #[test]
    fn test_wal_durability_follows_recovery_anchor() {
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        let dfs = new_dfs_from_config(DFSConfig::default());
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
                1024 * 1024,
                4096,
                1 << 20,
                None,
            ),
            dfs,
            true,
            105,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            Arc::new(AtomicU32::new(105)),
            Arc::new(DfsMeter::default()),
        );
        worker.persisted_snap_delayed_to_epoch = 105;
        worker.healthy.set_healthy();
        assert!(matches!(
            worker.check_wal_durability(105, u64::MAX),
            WalDurability::Pending
        ));

        worker.recovery_anchor.establish(100);
        worker.recovery_anchor.establish(105);
        assert!(matches!(
            worker.check_wal_durability(105, u64::MAX),
            WalDurability::Pending
        ));

        for (epoch_id, expected_error) in [
            (
                99,
                Some("does not follow the recovery anchor's last fully covered epoch 100"),
            ),
            (
                100,
                Some("does not follow the recovery anchor's last fully covered epoch 100"),
            ),
            (101, None),
        ] {
            let (result_tx, result_rx) = std::sync::mpsc::channel();
            worker.handle_ensure_wal_durable(
                epoch_id,
                u64::MAX,
                Box::new(move |result| result_tx.send(result).unwrap()),
            );
            let result = result_rx.recv().unwrap();
            match expected_error {
                Some(expected_error) => assert!(
                    result.unwrap_err().to_string().contains(expected_error),
                    "epoch {}",
                    epoch_id
                ),
                None => result.unwrap(),
            }
        }
        assert!(worker.pending_wal_durability.is_empty());
        assert!(matches!(worker.snapshot_state, SnapshotState::Idle));

        worker.set_unhealthy(105);
        assert!(worker.recovery_anchor.last_fully_covered_epoch.is_none());
        assert!(matches!(
            worker.check_wal_durability(105, u64::MAX),
            WalDurability::Pending
        ));
        worker.exited_normally = true;
    }

    #[test]
    fn test_init_requires_recovery_anchor() {
        let snapshot_delayed_to_epoch = 100;
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        let dfs = Arc::new(SnapshotUploadTestDfs::new());
        let service_epoch = Arc::new(AtomicU32::new(snapshot_delayed_to_epoch + 1));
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
                1024 * 1024,
                4096,
                1 << 20,
                None,
            ),
            dfs.clone(),
            true,
            snapshot_delayed_to_epoch + 1,
            4,
            Arc::new(AtomicU64::new(1)),
            Healthy::default(),
            rx,
            tx,
            service_epoch.clone(),
            Arc::new(DfsMeter::default()),
        );

        assert!(worker.init(false).is_err());
        assert!(worker.recovery_anchor.last_fully_covered_epoch.is_none());

        dfs.set_listed_keys([format!(
            "/{}",
            crate::snapshot_rlog_key(1, snapshot_delayed_to_epoch)
        )]);
        worker.init(false).unwrap();
        assert_eq!(
            worker.recovery_anchor.last_fully_covered_epoch,
            Some(snapshot_delayed_to_epoch)
        );

        worker.recovery_anchor.invalidate();
        worker.epoch_id = snapshot_delayed_to_epoch + 2;
        service_epoch.store(snapshot_delayed_to_epoch + 6, Ordering::SeqCst);
        assert!(worker.init(false).is_err());
        assert!(worker.recovery_anchor.last_fully_covered_epoch.is_none());
        worker.exited_normally = true;
    }

    #[test]
    fn test_init_recovers_current_epoch_only_for_on_demand_start() {
        let store_id = 1;
        let snapshot_epoch = 100;
        let current_epoch = snapshot_epoch + 1;
        let uploaded_offset = 4096;
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        let dfs = Arc::new(SnapshotUploadTestDfs::new());
        dfs.set_listed_keys([format!(
            "/{}",
            crate::snapshot_rlog_key(store_id, snapshot_epoch)
        )]);
        dfs.set_listed_wal_keys([wal_chunk_file_key(
            store_id,
            current_epoch,
            0,
            uploaded_offset,
        )]);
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
                1024 * 1024,
                4096,
                1 << 20,
                None,
            ),
            dfs,
            false,
            current_epoch,
            4,
            Arc::new(AtomicU64::new(store_id)),
            Healthy::default(),
            rx,
            tx,
            Arc::new(AtomicU32::new(current_epoch)),
            Arc::new(DfsMeter::default()),
        );

        worker.init(false).unwrap();
        assert_eq!((worker.start_off, worker.sync_off), (0, 0));
        assert!(worker.upload_results.is_empty());

        worker.init(true).unwrap();
        assert_eq!(
            (worker.start_off, worker.sync_off),
            (uploaded_offset, uploaded_offset)
        );
        assert_eq!(worker.upload_results.len(), 1);
        worker.exited_normally = true;
    }

    fn new_snapshot_state_test_worker(
        dir: &Path,
        dfs: Arc<SnapshotUploadTestDfs>,
        store_id: u64,
        epoch_id: u32,
    ) -> ObjectStorageWorker {
        let (_, rx) = tikv_util::mpsc::unbounded();
        let (tx, _) = tikv_util::mpsc::unbounded();
        ObjectStorageWorker::new(
            LightweightBackupConfig::new(
                dir.to_path_buf(),
                1024 * 1024,
                0,
                DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE,
                1,
                MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize,
                CompressionType::Lz4Compression,
                CompressionType::Lz4Compression,
                1024 * 1024,
                4096,
                1 << 20,
                None,
            ),
            dfs,
            true,
            epoch_id,
            4,
            Arc::new(AtomicU64::new(store_id)),
            Healthy::default(),
            rx,
            tx,
            Arc::new(AtomicU32::new(epoch_id)),
            Arc::new(DfsMeter::default()),
        )
    }

    fn new_prepared_snapshot(
        store_id: u64,
        manifest_epoch: u32,
        delayed_epochs: u32,
    ) -> PreparedSnapshot {
        let mut manifest = rfenginepb::ChangeSet::default();
        manifest.set_epoch_id(manifest_epoch);
        manifest.set_delayed_epoches(delayed_epochs);
        let mut store_meta = StoreBackupMeta::default();
        store_meta.set_store_id(store_id);
        store_meta.set_epoch(manifest_epoch);
        store_meta.set_manifest(manifest);
        PreparedSnapshot {
            store_meta,
            rlog_obj: PreparedSnapshotRlogObject::Inline {
                key: crate::snapshot_rlog_key(store_id, manifest_epoch + delayed_epochs),
                data: Bytes::from_static(b"snapshot"),
            },
        }
    }

    #[test]
    fn test_snapshot_is_not_published_without_delayed_wal_coverage() {
        const STORE_ID: u64 = 1;
        const MANIFEST_EPOCH: u32 = 97;
        const DELAYED_EPOCHS: u32 = 2;
        const BACKUP_EPOCH: u32 = 100;

        let dir = tempfile::tempdir().unwrap();
        let dfs = Arc::new(SnapshotUploadTestDfs::new());
        let mut worker =
            new_snapshot_state_test_worker(dir.path(), dfs.clone(), STORE_ID, BACKUP_EPOCH);
        let snapshot_rlog_key = crate::snapshot_rlog_key(STORE_ID, MANIFEST_EPOCH + DELAYED_EPOCHS);

        // WAL epochs 98 and 99 have no upload records, so the prepared
        // snapshot must not become remotely discoverable.
        worker.handle_snapshot(new_prepared_snapshot(
            STORE_ID,
            MANIFEST_EPOCH,
            DELAYED_EPOCHS,
        ));
        worker.wait_snap_and_recover_healthy();

        let upload_calls = dfs.calls();
        let recovery_anchor = worker.recovery_anchor.last_fully_covered_epoch;
        worker.exited_normally = true;
        assert!(
            !upload_calls.iter().any(|call| matches!(
                call,
                UploadCall::Put { key, .. } if key == &snapshot_rlog_key
            )),
            "snapshot rlog was published without delayed WAL coverage: {:?}",
            upload_calls
        );
        assert!(
            recovery_anchor.is_none(),
            "snapshot without delayed WAL coverage established recovery anchor {:?}",
            recovery_anchor
        );
    }

    #[test]
    fn test_snapshot_rebuilds_missing_delayed_wal_without_mutating_live_cursor() {
        const STORE_ID: u64 = 1;
        const MANIFEST_EPOCH: u32 = 97;
        const DELAYED_EPOCHS: u32 = 2;
        const CURRENT_EPOCH: u32 = 100;
        const EPOCH_ROTATE_LEN: usize = 4;

        let dir = tempfile::tempdir().unwrap();
        let wal_data = [
            (MANIFEST_EPOCH + 1, b"wal epoch 98".as_slice()),
            (MANIFEST_EPOCH + 2, b"longer wal epoch 99".as_slice()),
        ];
        for (epoch_id, data) in wal_data {
            fs::write(wal_file_name(dir.path(), epoch_id, EPOCH_ROTATE_LEN), data).unwrap();
        }
        fs::write(
            wal_file_name(dir.path(), CURRENT_EPOCH, EPOCH_ROTATE_LEN),
            b"current WAL",
        )
        .unwrap();

        let dfs = Arc::new(SnapshotUploadTestDfs::new());
        let mut worker =
            new_snapshot_state_test_worker(dir.path(), dfs.clone(), STORE_ID, CURRENT_EPOCH);
        // A later live upload may already be queued when the prepared snapshot
        // arrives. Snapshot WAL reconstruction must be processed before it.
        worker.rebuild_wal_chunk(CURRENT_EPOCH, 0).unwrap();
        worker.start_off = 11;
        worker.sync_off = 15;
        worker.buf = b"live".to_vec();
        let live_wal_state = (
            worker.epoch_id,
            worker.start_off,
            worker.sync_off,
            worker.buf.clone(),
        );
        assert!(worker.async_wal_file.is_none());
        assert!(worker.pending_wal_durability.is_empty());

        worker.handle_snapshot(new_prepared_snapshot(
            STORE_ID,
            MANIFEST_EPOCH,
            DELAYED_EPOCHS,
        ));

        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));
        assert_eq!(
            worker
                .background_uploads
                .iter()
                .map(|upload| upload.chunk.epoch)
                .collect::<Vec<_>>(),
            vec![MANIFEST_EPOCH + 1, MANIFEST_EPOCH + 2, CURRENT_EPOCH]
        );
        assert!(
            !dfs.calls().iter().any(
                |call| matches!(call, UploadCall::Put { key, .. } if key.contains("/snapshots/"))
            ),
            "snapshot was published before its delayed WAL uploads completed"
        );
        assert_eq!(
            (
                worker.epoch_id,
                worker.start_off,
                worker.sync_off,
                worker.buf.clone(),
            ),
            live_wal_state
        );

        let upload = worker.background_uploads.pop_front().unwrap();
        assert_eq!(upload.chunk.epoch, MANIFEST_EPOCH + 1);
        worker.wait_upload(upload);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::WaitingWal(_)
        ));
        assert!(
            !dfs.calls().iter().any(
                |call| matches!(call, UploadCall::Put { key, .. } if key.contains("/snapshots/"))
            ),
            "snapshot was published before all delayed WAL uploads completed"
        );

        let upload = worker.background_uploads.pop_front().unwrap();
        assert_eq!(upload.chunk.epoch, MANIFEST_EPOCH + 2);
        worker.wait_upload(upload);
        assert!(matches!(
            worker.snapshot_state,
            SnapshotState::Persisting(_)
        ));
        assert_eq!(
            worker.background_uploads.front().unwrap().chunk.epoch,
            CURRENT_EPOCH
        );
        worker.wait_snap_and_recover_healthy();

        let calls = dfs.calls();
        let first_snapshot_put = calls
            .iter()
            .position(
                |call| matches!(call, UploadCall::Put { key, .. } if key.contains("/snapshots/")),
            )
            .unwrap();

        for (epoch_id, data) in wal_data {
            let expected_key = last_wal_chunk_file_key(STORE_ID, epoch_id, 0, data.len() as u64);
            let (chunk, success) = worker
                .upload_results
                .iter()
                .find(|(chunk, _)| chunk.epoch == epoch_id)
                .unwrap();
            assert!(*success);
            assert_eq!(chunk.start_off, 0);
            assert_eq!(chunk.end_off, data.len() as u64);
            assert!(chunk.last);
            assert_eq!(chunk.key, expected_key);
            let wal_put = calls
                .iter()
                .position(|call| matches!(call, UploadCall::Put { key, .. } if key == &chunk.key))
                .unwrap();
            assert!(
                wal_put < first_snapshot_put,
                "snapshot upload preceded required WAL {}: {:?}",
                chunk.key,
                calls
            );
        }

        assert_eq!(
            worker.recovery_anchor.last_fully_covered_epoch,
            Some(MANIFEST_EPOCH + DELAYED_EPOCHS)
        );
        assert_eq!(
            (
                worker.epoch_id,
                worker.start_off,
                worker.sync_off,
                worker.buf.clone(),
            ),
            live_wal_state
        );
        assert!(worker.async_wal_file.is_none());
        assert!(worker.pending_wal_durability.is_empty());
        worker.wait_uploads();
        worker.exited_normally = true;
    }

    #[test]
    fn test_snapshot_is_published_with_complete_delayed_wal_coverage() {
        const STORE_ID: u64 = 1;
        const MANIFEST_EPOCH: u32 = 97;
        const DELAYED_EPOCHS: u32 = 2;
        const BACKUP_EPOCH: u32 = 100;

        let dir = tempfile::tempdir().unwrap();
        let dfs = Arc::new(SnapshotUploadTestDfs::new());
        let mut worker =
            new_snapshot_state_test_worker(dir.path(), dfs.clone(), STORE_ID, BACKUP_EPOCH);
        let delayed_to_epoch = MANIFEST_EPOCH + DELAYED_EPOCHS;
        for epoch_id in MANIFEST_EPOCH + 1..=delayed_to_epoch {
            let chunk = last_wal_chunk_file_key(STORE_ID, epoch_id, 0, 4096)
                .try_into()
                .unwrap();
            worker.upload_results.push_back((chunk, true));
        }

        worker.handle_snapshot(new_prepared_snapshot(
            STORE_ID,
            MANIFEST_EPOCH,
            DELAYED_EPOCHS,
        ));
        worker.wait_snap_and_recover_healthy();

        let snapshot_rlog_key = crate::snapshot_rlog_key(STORE_ID, delayed_to_epoch);
        let upload_calls = dfs.calls();
        let recovery_anchor = worker.recovery_anchor.last_fully_covered_epoch;
        worker.exited_normally = true;
        assert!(
            upload_calls.iter().any(|call| matches!(
                call,
                UploadCall::Put { key, .. } if key == &snapshot_rlog_key
            )),
            "snapshot rlog was not published with complete delayed WAL coverage: {:?}",
            upload_calls
        );
        assert_eq!(recovery_anchor, Some(delayed_to_epoch));
    }

    fn generate_random_bytes(size: usize) -> Vec<u8> {
        let mut rng = rand::thread_rng();
        let mut random_bytes = Vec::with_capacity(size);

        for _ in 0..size {
            random_bytes.push(rng.gen::<u8>());
        }

        random_bytes
    }

    use std::time::Duration;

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
                1024 * 1024,
                4096,
                1 << 20,
                flush_interval.map(ReadableDuration),
            ),
            dfs,
            false,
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
