// Copyright 2024 PingCAP, Inc.

use std::{
    collections::{HashMap, VecDeque},
    fmt, fs,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
    },
    thread::JoinHandle,
};

use arc_swap::ArcSwap;
use bytes::Bytes;
use file_system::IoRateLimiter;
use kvengine::dfs::Dfs;
use rfenginepb::StoreBackupMeta;
use slog_global::{error, info};
use tikv_util::{
    DFS_WORKER_THREAD_NAME,
    mpsc::{Receiver, SendError, Sender},
    sys::thread::StdThreadBuildWrapper,
    time::Instant,
    warn,
};

use crate::{
    BackupTask, CompressionType, DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE, DfsMeter, Error,
    MAX_SNAPSHOT_RLOG_OBJECT_SIZE, NotifyOnDrop, Result, RfEngineConfig, RlogCache,
    bg_service_worker::{CompactTask, CompactWorker, WorkerHandle, backup_callback, wal_file_name},
    dfs_worker::{
        DfsResultCallback, Healthy, LightweightBackupConfig, ObjectStorageTask, ObjectStorageWorker,
    },
    log_batch::RaftLogBlock,
    manifest::{Manifest, PeerFile},
    write_batch::PeerBatch,
    writer::WalWriter,
};

pub(crate) struct ObjectStorageWorkerHandle {
    task_sender: Sender<ObjectStorageTask>,
    handle: JoinHandle<()>,
}

impl ObjectStorageWorkerHandle {
    fn send(
        &self,
        task: ObjectStorageTask,
    ) -> std::result::Result<(), SendError<ObjectStorageTask>> {
        self.task_sender.send(task)
    }

    fn try_send(&self, task: ObjectStorageTask) {
        if let Err(SendError(t)) = self.task_sender.send(task) {
            warn!("send task failed"; "task" => ?t);
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy)]
#[serde(rename_all = "kebab-case")] // Be uniform with status server interfaces.
pub struct WalProgress {
    pub epoch: u32,
    pub offset: u64,
}

/// Runtime state of the DFS worker.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct DfsWorkerStatus {
    /// Whether lightweight backup is enabled by runtime or static
    /// configuration.
    pub enabled: bool,
    /// Whether the worker is actively serving configured or on-demand work.
    pub running: bool,
    /// Whether the worker currently has a continuous remote recovery chain.
    pub healthy: bool,
}

pub(crate) enum ServiceTask {
    Dump {
        epoch_id: u32,
        start_off: u64,
        end_off: u64,
        callback: Box<dyn FnOnce(Result<(Bytes, bool)>) + Send>,
    },
    GetProgress {
        callback: Box<dyn FnOnce(Result<WalProgress>) + Send>,
    },
    GetDfsWorkerStatus {
        callback: tokio::sync::oneshot::Sender<Result<DfsWorkerStatus>>,
    },
    Rotate {
        epoch_id: u32,
        // Whether to cache new WriteBatch in memory for compaction.
        cache_wb_for_compact: bool,
        // Whether forcing compact worker to take and upload snapshot.
        require_snapshot: bool,
    },
    Write {
        wb: Arc<Vec<PeerBatch>>,
    },
    Backup(BackupTask),
    SlowBackupDurable {
        session_id: u64,
        result: Result<()>,
    },
    Truncates(Vec<Vec<RaftLogBlock>>),
    Upload(NotifyOnDrop),
    SetLightweightBackup {
        enabled: bool,
        callback: tokio::sync::oneshot::Sender<Result<()>>,
    },
    Close {
        force: bool,
    },
}

impl fmt::Debug for ServiceTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServiceTask::Dump { .. } => write!(f, "ServiceTask::Dump"),
            ServiceTask::GetProgress { .. } => write!(f, "ServiceTask::GetProgress"),
            ServiceTask::GetDfsWorkerStatus { .. } => {
                write!(f, "ServiceTask::GetDfsWorkerStatus")
            }
            ServiceTask::Rotate { .. } => write!(f, "ServiceTask::Rotate"),
            ServiceTask::Write { .. } => write!(f, "ServiceTask::Write"),
            ServiceTask::Backup(_) => write!(f, "ServiceTask::Backup"),
            ServiceTask::SlowBackupDurable { session_id, .. } => f
                .debug_struct("ServiceTask::SlowBackupDurable")
                .field("session_id", session_id)
                .finish(),
            ServiceTask::Truncates(_) => write!(f, "ServiceTask::Truncates"),
            ServiceTask::Upload(_) => write!(f, "ServiceTask::Upload"),
            ServiceTask::SetLightweightBackup { enabled, .. } => {
                write!(f, "ServiceTask::SetLightweightBackup({enabled})")
            }
            ServiceTask::Close { force } => write!(f, "ServiceTask::Close({})", force),
        }
    }
}

const ASYNC_WRITER_SYNC_SIZE: u64 = 256 * 1024;

struct SlowBackupSession {
    id: u64,
    requests: Vec<BackupTask>,
    required: WalProgress,
}

// A DFS worker may exit while owning the callback. Report that drop as a
// failed durability result, and disarm the notification on normal completion.
struct SlowBackupDurabilityNotifier {
    task_sender: Option<Sender<ServiceTask>>,
    session_id: u64,
}

impl SlowBackupDurabilityNotifier {
    fn new(task_sender: Sender<ServiceTask>, session_id: u64) -> Self {
        Self {
            task_sender: Some(task_sender),
            session_id,
        }
    }

    // Prefer `notify`, which consumes the notifier. This helper only exists
    // because `Drop::drop` can access the notifier through `&mut self`.
    fn send(&mut self, result: Result<()>) {
        let Some(task_sender) = self.task_sender.take() else {
            return;
        };
        let task = ServiceTask::SlowBackupDurable {
            session_id: self.session_id,
            result,
        };
        if let Err(SendError(task)) = task_sender.send(task) {
            warn!("send slow backup result failed"; "task" => ?task);
        }
    }

    fn notify(mut self, result: Result<()>) {
        self.send(result);
    }
}

impl Drop for SlowBackupDurabilityNotifier {
    fn drop(&mut self) {
        self.send(Err(Error::Dfs(
            "DFS worker dropped the durability callback before completion".to_string(),
        )));
    }
}

/// Service worker maintains the async WAL files, provide read service for HTTP
/// API, compaction and backup tasks.
pub(crate) struct ServiceWorker {
    engine_id: Arc<AtomicU64>,
    epoch_id: Arc<AtomicU32>,
    async_wal_writer: Option<WalWriter>,
    bytes_since_last_sync: u64,
    task_sender: Sender<ServiceTask>,
    rx: Receiver<ServiceTask>,
    compact_worker_handle: WorkerHandle,
    dfs_worker_handle: Option<ObjectStorageWorkerHandle>,
    dfs_worker_healthy: Healthy,
    lightweight: Arc<AtomicBool>,
    pending_slow_backups: Vec<BackupTask>,
    active_slow_backup: Option<SlowBackupSession>,
    next_slow_backup_session_id: u64,
    // DFS upload statistics collected by the DFS worker.
    statistics: Arc<DfsMeter>,
}

impl ServiceWorker {
    pub(crate) fn new(
        dir: PathBuf,
        cfg: &RfEngineConfig,
        async_wal_writer: Option<WalWriter>,
        task_sender: Sender<ServiceTask>,
        rx: Receiver<ServiceTask>,
        manifest: Manifest,
        compacted_epoch: Arc<AtomicU32>,
        lightweight_backup: Option<(LightweightBackupConfig, Arc<dyn Dfs>, bool)>,
        lightweight: Arc<AtomicBool>,
        healthy: Healthy,
        compact_rate_limiter: Option<Arc<IoRateLimiter>>,
        #[cfg(any(test, feature = "testexport"))] compact_force_stop: Arc<AtomicBool>,
        peer_rlog_files: Arc<ArcSwap<HashMap<u64, VecDeque<PeerFile>>>>,
    ) -> Self {
        // Create a statistic object for the DFS worker.
        let statistic = Arc::new(DfsMeter::default());
        let engine_id = manifest.engine_id.clone();
        let epoch_id = manifest.epoch_id + 1;
        let (compact_worker_tx, compact_rx) = tikv_util::mpsc::unbounded();
        let (dfs_worker_tx, dfs_worker_rx) = tikv_util::mpsc::unbounded();
        let rlog_cache = Arc::new(RwLock::from(
            lightweight_backup
                .as_ref()
                .filter(|(config, ..)| config.rlog_cache_size_threshold > 0)
                .map(|(config, ..)| {
                    RlogCache::new_with_configured(
                        config.rlog_cache_capacity,
                        config.rlog_cache_size_threshold,
                        lightweight.clone(),
                    )
                })
                .unwrap_or_else(RlogCache::none),
        ));
        let rlog_compression_type = lightweight_backup
            .as_ref()
            .map(|(config, ..)| config.rlog_compression_type)
            .unwrap_or(CompressionType::NoCompression);
        let snapshot_rlog_multipart_upload_threshold = lightweight_backup
            .as_ref()
            .map(|(config, ..)| config.snapshot_rlog_multipart_upload_threshold)
            .unwrap_or_default();
        let snapshot_rlog_multipart_upload_part_size = lightweight_backup
            .as_ref()
            .map(|(config, ..)| config.snapshot_rlog_multipart_upload_part_size)
            .unwrap_or(DEFAULT_SNAPSHOT_RLOG_MULTIPART_UPLOAD_PART_SIZE);
        let snapshot_rlog_multipart_upload_concurrency = lightweight_backup
            .as_ref()
            .map(|(config, ..)| config.snapshot_rlog_multipart_upload_concurrency)
            .unwrap_or(1);
        let snapshot_rlog_max_object_size = lightweight_backup
            .as_ref()
            .map(|(config, ..)| config.snapshot_rlog_max_object_size)
            .unwrap_or(MAX_SNAPSHOT_RLOG_OBJECT_SIZE as usize);
        let snapshot_rlog_multipart_dfs = lightweight_backup
            .as_ref()
            .map(|(_, dfs, _)| Arc::clone(dfs));
        let mut compact_worker = CompactWorker::new(
            dir.clone(),
            cfg,
            compact_rx,
            dfs_worker_tx.clone(),
            manifest,
            compacted_epoch.clone(),
            Arc::clone(&rlog_cache),
            rlog_compression_type,
            snapshot_rlog_multipart_upload_threshold,
            snapshot_rlog_multipart_upload_part_size,
            snapshot_rlog_multipart_upload_concurrency,
            snapshot_rlog_max_object_size,
            snapshot_rlog_multipart_dfs,
            compact_rate_limiter,
            #[cfg(any(test, feature = "testexport"))]
            compact_force_stop,
            peer_rlog_files,
        );
        let handle = std::thread::Builder::new()
            .name("compact-wal-worker".to_string())
            .spawn_wrapper(move || compact_worker.run())
            .unwrap();
        let compact_worker_handle = WorkerHandle {
            task_sender: compact_worker_tx.clone(),
            handle: Some(handle),
        };
        let epoch_rotate_len = cfg.epoch_rotate_len;

        let service_worker_epoch = Arc::new(AtomicU32::new(epoch_id));
        let mut current_lightweight_enabled = false;
        let dfs_worker_handle = if let Some((cfg, s3fs, enabled)) = lightweight_backup {
            current_lightweight_enabled = enabled && async_wal_writer.is_some();
            let mut dfs_worker = ObjectStorageWorker::new(
                cfg,
                s3fs,
                current_lightweight_enabled,
                epoch_id,
                epoch_rotate_len,
                engine_id.clone(),
                healthy.clone(),
                dfs_worker_rx,
                compact_worker_tx,
                service_worker_epoch.clone(),
                statistic.clone(),
            );
            let handle = std::thread::Builder::new()
                .name(DFS_WORKER_THREAD_NAME.to_string())
                .spawn_wrapper(move || dfs_worker.run())
                .unwrap();
            Some(ObjectStorageWorkerHandle {
                task_sender: dfs_worker_tx,
                handle,
            })
        } else {
            None
        };
        lightweight.store(current_lightweight_enabled, Ordering::SeqCst);
        ServiceWorker {
            engine_id,
            epoch_id: service_worker_epoch,
            async_wal_writer,
            bytes_since_last_sync: 0,
            task_sender,
            dfs_worker_handle,
            rx,
            compact_worker_handle,
            dfs_worker_healthy: healthy,
            lightweight,
            pending_slow_backups: Vec::new(),
            active_slow_backup: None,
            next_slow_backup_session_id: 1,
            statistics: statistic,
        }
    }

    pub(crate) fn dfs_statistic(&self) -> Option<Arc<DfsMeter>> {
        if self.dfs_worker_handle.is_some() {
            Some(self.statistics.clone())
        } else {
            None
        }
    }

    pub(crate) fn run(&mut self) {
        loop {
            let Ok(task) = self.rx.recv() else {
                break;
            };
            match task {
                ServiceTask::Write { wb } => {
                    self.handle_write(wb);
                }
                ServiceTask::Dump {
                    epoch_id,
                    start_off,
                    end_off,
                    callback,
                } => {
                    self.handle_dump(epoch_id, start_off, end_off, callback);
                }
                ServiceTask::GetProgress { callback } => {
                    self.handle_get_progress(callback);
                }
                ServiceTask::GetDfsWorkerStatus { callback } => {
                    let _ = callback.send(Ok(self.dfs_worker_status()));
                }
                ServiceTask::Backup(task) => {
                    self.handle_backup(task);
                }
                ServiceTask::SlowBackupDurable { session_id, result } => {
                    self.handle_slow_backup_durable(session_id, result);
                }
                ServiceTask::Rotate {
                    epoch_id,
                    cache_wb_for_compact,
                    require_snapshot,
                } => {
                    self.handle_rotate(epoch_id, cache_wb_for_compact, require_snapshot);
                }
                ServiceTask::Truncates(truncates) => drop(truncates),
                ServiceTask::Upload(sender) => {
                    self.handle_flush(sender);
                }
                ServiceTask::SetLightweightBackup { enabled, callback } => {
                    self.handle_set_lightweight_backup(enabled, callback);
                }
                ServiceTask::Close { force } => {
                    self.fail_slow_backups("service worker is closed");
                    self.handle_close(force);
                    break;
                }
            }
        }
        self.fail_slow_backups("service worker is closed");
    }

    fn is_lightweight_enabled(&self) -> bool {
        self.lightweight.load(Ordering::SeqCst)
    }

    fn is_dfs_worker_running(&self) -> bool {
        self.is_lightweight_enabled() || self.active_slow_backup.is_some()
    }

    fn dfs_worker_status(&self) -> DfsWorkerStatus {
        let running = self.is_dfs_worker_running()
            && self
                .dfs_worker_handle
                .as_ref()
                .is_some_and(|handle| !handle.handle.is_finished());
        DfsWorkerStatus {
            enabled: self.is_lightweight_enabled(),
            running,
            healthy: self.dfs_worker_healthy.is_healthy(),
        }
    }

    fn get_engine_id(&self) -> u64 {
        self.engine_id.load(Ordering::SeqCst)
    }

    fn handle_write(&mut self, wb: Arc<Vec<PeerBatch>>) {
        if let Some(wal_writer) = &mut self.async_wal_writer {
            let old_file_off = wal_writer.file_off;
            let (epoch_id, file_off, rotated) = wal_writer.write_batch(&wb, false).unwrap();
            if rotated {
                // When rotated, the old file is already synced.
                self.bytes_since_last_sync = 0;
            } else {
                self.bytes_since_last_sync += file_off - old_file_off;
            }
            if self.bytes_since_last_sync > ASYNC_WRITER_SYNC_SIZE {
                wal_writer.file().sync_data().unwrap();
                self.bytes_since_last_sync = 0;
            }
            if self.is_dfs_worker_running() {
                // Send write task to object storage worker.
                let task = crate::dfs_worker::ObjectStorageTask::Sync { epoch_id, file_off };
                self.dfs_worker_handle.as_ref().unwrap().try_send(task);
            }
        }

        let _ = self
            .compact_worker_handle
            .task_sender
            .send(CompactTask::Write { wb });
    }

    /// `partial_content`:
    /// - When `end_off == 0`, `partial_content` is true means that there is
    ///   more epoches.
    /// - When `end_off > 0`, `partial_content` is true means that the epoch (of
    ///   `epoch_id`) has more content after `end_off`.
    fn handle_dump(
        &mut self,
        epoch_id: u32,
        start_off: u64,
        end_off: u64,
        callback: Box<dyn FnOnce(Result<(Bytes, bool /* partial_content */)>) + Send>,
    ) {
        let res = if let Some(writer) = self.async_wal_writer.as_ref() {
            let mut partial_content = false;
            let store_id = self.get_engine_id();
            // Check the WAL chunk meta is valid.
            if epoch_id > writer.epoch_id || (end_off > 0 && start_off >= end_off) {
                let msg = format!(
                    "{}: invalid dump wal chunk epoch {} start_off {} end_off {:?} writer epoch {}, file_off {}",
                    store_id, epoch_id, start_off, end_off, writer.epoch_id, writer.file_off
                );
                error!("{}", msg);
                callback(Err(Error::Other(msg)));
                return;
            } else if epoch_id + writer.epoch_rotate_len as u32 - 1 < writer.epoch_id {
                // The epoch_id is too old and has been overwritten.
                info!(
                    "{}: handle dump: epoch is overwritten: epoch {} writer epoch {}",
                    store_id, epoch_id, writer.epoch_id
                );
                callback(Err(Error::WalEpochOverwritten { epoch_id }));
                return;
            }
            // Dump the WAL chunk from offset start_off to end_off.
            #[allow(clippy::collapsible_else_if)]
            let effective_end_off = if end_off == 0 {
                if writer.epoch_id == epoch_id {
                    writer.file_off
                } else {
                    partial_content = true;
                    let wal_file_name =
                        wal_file_name(&writer.dir, epoch_id, writer.epoch_rotate_len);
                    let file_meta = fs::metadata(wal_file_name).unwrap();
                    file_meta.len()
                }
            } else {
                if writer.epoch_id == epoch_id {
                    debug_assert!(end_off <= writer.file_off);
                    partial_content = true;
                    end_off.min(writer.file_off)
                } else {
                    let wal_file_name =
                        wal_file_name(&writer.dir, epoch_id, writer.epoch_rotate_len);
                    let file_len = fs::metadata(wal_file_name).unwrap().len();
                    debug_assert!(end_off <= file_len);
                    partial_content = end_off < file_len;
                    end_off.min(file_len)
                }
            };
            info!(
                "{}: dump latest wal epoch {} start_off {} end_off {} effective_end_off {} writer epoch {}",
                store_id, epoch_id, start_off, end_off, effective_end_off, writer.epoch_id,
            );
            match dump_wal_chunk(
                &writer.dir,
                epoch_id,
                writer.epoch_rotate_len,
                start_off,
                effective_end_off,
            ) {
                Ok(chunk) => Ok((chunk, partial_content)),
                Err(err) => {
                    let msg = format!(
                        "{}: dump wal chunk epoch {} start_off {} end_off {} failed {:?}",
                        self.get_engine_id(),
                        epoch_id,
                        start_off,
                        effective_end_off,
                        err
                    );
                    error!("{}", msg);
                    Err(Error::Other(msg))
                }
            }
        } else {
            Err(Error::AsyncWriterDisabled)
        };
        callback(res);
    }

    fn handle_get_progress(&mut self, callback: Box<dyn FnOnce(Result<WalProgress>) + Send>) {
        let res = if let Some(writer) = &self.async_wal_writer {
            let progress = WalProgress {
                epoch: writer.epoch_id,
                offset: writer.file_off,
            };
            Ok(progress)
        } else {
            Err(Error::AsyncWriterDisabled)
        };
        callback(res);
    }

    fn handle_flush(&mut self, sender: NotifyOnDrop) {
        if self.is_dfs_worker_running() {
            // Send flush task to object storage worker.
            self.dfs_worker_handle
                .as_ref()
                .unwrap()
                .try_send(ObjectStorageTask::Flush(sender));
        }
    }

    fn handle_rotate(&mut self, epoch_id: u32, cache_wb_for_compact: bool, require_snapshot: bool) {
        let prev_epoch_id = self.epoch_id.swap(epoch_id + 1, Ordering::SeqCst);
        assert_eq!(prev_epoch_id, epoch_id); // panic on unexpected to avoid data corruption.
        if let Some(writer) = self.async_wal_writer.as_mut() {
            assert!(
                writer.epoch_id >= epoch_id,
                "invalid rotate epoch {}, async writer epoch {}",
                epoch_id,
                writer.epoch_id,
            );
            if writer.epoch_id == epoch_id {
                let file_off = writer.file_off;
                writer.rotate().unwrap();
                if self.is_dfs_worker_running() {
                    // Send rotate task to object storage worker.
                    self.dfs_worker_handle
                        .as_ref()
                        .unwrap()
                        .try_send(ObjectStorageTask::Rotate { epoch_id, file_off });
                }
            }
        }
        let temporarily_running = self
            .active_slow_backup
            .as_ref()
            .is_some_and(|_| !self.is_lightweight_enabled());
        self.compact_worker_handle.try_send(CompactTask::Rotate {
            epoch_id,
            cache_wb_for_compact,
            require_snapshot: require_snapshot && !temporarily_running,
        });
    }

    fn handle_close(&mut self, force: bool) {
        // Close and join object storage thread.
        if let Some(dfs_worker_handle) = self.dfs_worker_handle.take() {
            // If force close, we skip flushing wal chunk and close task thread.
            if !force {
                let (tx, _) = tokio::sync::oneshot::channel();
                dfs_worker_handle.try_send(ObjectStorageTask::Flush(tx));
            }
            dfs_worker_handle.try_send(ObjectStorageTask::Close);
            dfs_worker_handle.handle.join().unwrap();
        }
        self.compact_worker_handle.try_send(CompactTask::Close);
        let join_handle = self.compact_worker_handle.handle.take().unwrap();
        join_handle.join().unwrap();
    }

    fn handle_set_lightweight_backup(
        &mut self,
        enabled: bool,
        callback: tokio::sync::oneshot::Sender<Result<()>>,
    ) {
        if self.is_lightweight_enabled() == enabled {
            let _ = callback.send(Ok(()));
            return;
        }

        let Some(dfs_worker_handle) = self.dfs_worker_handle.as_ref() else {
            let _ = callback.send(Err(Error::Backup("dfs worker is not set".to_string())));
            return;
        };

        if enabled {
            let Some(async_writer) = self.async_wal_writer.as_ref() else {
                let _ = callback.send(Err(Error::Backup(
                    "async wal writer is not set".to_string(),
                )));
                return;
            };
            let task = ObjectStorageTask::Enable {
                epoch_id: async_writer.epoch_id,
                callback,
            };
            self.lightweight.store(true, Ordering::SeqCst);
            if let Err(SendError(ObjectStorageTask::Enable { callback, .. })) =
                dfs_worker_handle.send(task)
            {
                self.lightweight.store(false, Ordering::SeqCst);
                let _ = callback.send(Err(Error::Backup("dfs worker is closed".to_string())));
            }
        } else {
            let task = ObjectStorageTask::Disable { callback };
            self.lightweight.store(false, Ordering::SeqCst);
            if let Err(SendError(ObjectStorageTask::Disable { callback })) =
                dfs_worker_handle.send(task)
            {
                self.lightweight.store(true, Ordering::SeqCst);
                let _ = callback.send(Err(Error::Backup("dfs worker is closed".to_string())));
                return;
            }
            self.compact_worker_handle
                .try_send(CompactTask::ClearRlogCache);
        }
    }

    fn slow_backup_dfs_callback(&self, session_id: u64) -> DfsResultCallback {
        let notifier = SlowBackupDurabilityNotifier::new(self.task_sender.clone(), session_id);
        Box::new(move |durable| notifier.notify(durable))
    }

    fn start_slow_backup_barrier(&mut self, session_id: u64, required: WalProgress) -> Result<()> {
        let callback = self.slow_backup_dfs_callback(session_id);
        let Some(dfs_worker_handle) = self.dfs_worker_handle.as_ref() else {
            return Err(Error::Backup("dfs worker is not set".to_string()));
        };

        if dfs_worker_handle
            .send(ObjectStorageTask::EnsureWalDurable {
                epoch_id: required.epoch,
                file_off: required.offset,
                callback,
            })
            .is_err()
        {
            return Err(Error::Backup("dfs worker is closed".to_string()));
        }
        Ok(())
    }

    fn handle_backup(&mut self, mut task: BackupTask) {
        if task.config.accept_slowness {
            self.handle_slow_backup(task);
            return;
        }
        if let Some(async_writer) = self.async_wal_writer.as_ref() {
            task.file_off = async_writer.file_off;
        }
        if task.config.lightweight && self.is_lightweight_enabled() {
            self.lightweight_backup(task);
        } else {
            let message = if task.config.lightweight {
                "lightweight backup not enabled; set accept_slowness to true to allow slow backup"
            } else {
                "backup not enabled"
            };
            (task.callback)(Err(Error::Backup(message.into())));
        }
    }

    fn handle_slow_backup(&mut self, task: BackupTask) {
        if !task.config.lightweight {
            return backup_callback(
                task,
                Err(Error::Backup(
                    "slow backup only supports lightweight backup".to_string(),
                )),
                "light_fail",
                Instant::now(),
            );
        }
        self.pending_slow_backups.push(task);
        self.start_slow_backup_session();
    }

    fn start_slow_backup_session(&mut self) {
        if self.pending_slow_backups.is_empty() || self.active_slow_backup.is_some() {
            return;
        }
        let Some(async_writer) = self.async_wal_writer.as_ref() else {
            self.complete_pending_slow_backups_with_error(Error::Backup(
                "async wal writer is not set".to_string(),
            ));
            return;
        };
        let required = WalProgress {
            epoch: async_writer.epoch_id,
            offset: async_writer.file_off,
        };
        let session_id = self.next_slow_backup_session_id;
        self.next_slow_backup_session_id = self
            .next_slow_backup_session_id
            .checked_add(1)
            .expect("slow backup session ID overflow");
        self.active_slow_backup = Some(SlowBackupSession {
            id: session_id,
            requests: std::mem::take(&mut self.pending_slow_backups),
            required,
        });
        if let Err(err) = self.start_slow_backup_barrier(session_id, required) {
            self.fail_active_slow_backup(err);
        }
    }

    fn handle_slow_backup_durable(&mut self, session_id: u64, result: Result<()>) {
        // A callback dropped after a synchronous send failure can arrive after
        // its session was failed and a later session was started.
        if self
            .active_slow_backup
            .as_ref()
            .is_none_or(|session| session.id != session_id)
        {
            return;
        }
        let Some(session) = self.active_slow_backup.take() else {
            return;
        };
        let required = session.required;
        let failure_reason = result.err().map(|err| err.to_string());
        let completions = session
            .requests
            .into_iter()
            .map(|mut task| {
                task.file_off = required.offset;
                let result = match failure_reason.as_ref() {
                    None => Ok(self.lightweight_backup_meta(required)),
                    Some(reason) => Err(Error::Backup(format!(
                        "DFS worker failed to persist the required WAL boundary: {reason}"
                    ))),
                };
                (task, result)
            })
            .collect();
        self.complete_slow_backups(completions);
        self.start_slow_backup_session();
    }

    fn complete_pending_slow_backups_with_error(&mut self, err: Error) {
        let message = err.to_string();
        let completions = std::mem::take(&mut self.pending_slow_backups)
            .into_iter()
            .map(|task| (task, Err(Error::Backup(message.clone()))))
            .collect();
        self.complete_slow_backups(completions);
    }

    fn fail_active_slow_backup(&mut self, err: Error) {
        let Some(session) = self.active_slow_backup.take() else {
            return;
        };
        let message = err.to_string();
        self.complete_slow_backups(
            session
                .requests
                .into_iter()
                .map(|task| (task, Err(Error::Backup(message.clone()))))
                .collect(),
        );
    }

    fn complete_slow_backups(&self, completions: Vec<(BackupTask, Result<StoreBackupMeta>)>) {
        for (task, result) in completions {
            let label = if result.is_ok() {
                "light_success"
            } else {
                "light_fail"
            };
            backup_callback(task, result, label, Instant::now());
        }
    }

    fn fail_slow_backups(&mut self, message: &str) {
        self.complete_pending_slow_backups_with_error(Error::Backup(message.to_string()));
        if let Some(active) = self.active_slow_backup.take() {
            self.complete_slow_backups(
                active
                    .requests
                    .into_iter()
                    .map(|task| (task, Err(Error::Backup(message.to_string()))))
                    .collect(),
            );
        }
    }

    fn lightweight_backup(&mut self, task: BackupTask) {
        let result = self.lightweight_backup_result(&task);
        let label = if result.is_ok() {
            "light_success"
        } else {
            "light_fail"
        };
        backup_callback(task, result, label, Instant::now());
    }

    fn lightweight_backup_result(&self, task: &BackupTask) -> Result<StoreBackupMeta> {
        let Some(async_writer) = self.async_wal_writer.as_ref() else {
            return Err(Error::Backup("async wal writer is not set".to_string()));
        };
        if !self.dfs_worker_healthy.is_healthy() {
            return Err(Error::DfsWorkerUnhealthy {
                store_id: self.get_engine_id(),
                epoch_id: async_writer.epoch_id,
            });
        }

        Ok(self.lightweight_backup_meta(WalProgress {
            epoch: async_writer.epoch_id,
            offset: task.file_off,
        }))
    }

    fn lightweight_backup_meta(&self, required: WalProgress) -> StoreBackupMeta {
        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(self.engine_id.load(Ordering::SeqCst));
        backup_meta.set_epoch(required.epoch);
        backup_meta.set_offset(required.offset);
        backup_meta
    }
}

fn dump_wal_chunk(
    dir: &Path,
    epoch_id: u32,
    epoch_rotate_len: usize,
    start_off: u64,
    end_off: u64,
) -> crate::Result<Bytes> {
    // `epoch_id` already checked in the caller.
    let mut file = fs::File::open(wal_file_name(dir, epoch_id, epoch_rotate_len))?;
    let file_len = file.metadata()?.len();
    if end_off > file_len {
        return Err(Error::Eof);
    }

    // `start_off` < `end_off` already checked in the caller.
    file.seek(SeekFrom::Start(start_off))?;
    let dump_len = (end_off - start_off) as usize;
    let mut buf = vec![0; dump_len];
    file.read_exact(&mut buf)?;
    Ok(Bytes::from(buf))
}
