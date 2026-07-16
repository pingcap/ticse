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
    time::Duration,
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
    dfs_worker::{Healthy, LightweightBackupConfig, ObjectStorageTask, ObjectStorageWorker},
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
    Truncates(Vec<Vec<RaftLogBlock>>),
    Upload(NotifyOnDrop),
    Close {
        force: bool,
    },
}

impl fmt::Debug for ServiceTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ServiceTask::Dump { .. } => write!(f, "ServiceTask::Dump"),
            ServiceTask::GetProgress { .. } => write!(f, "ServiceTask::GetProgress"),
            ServiceTask::Rotate { .. } => write!(f, "ServiceTask::Rotate"),
            ServiceTask::Write { .. } => write!(f, "ServiceTask::Write"),
            ServiceTask::Backup(_) => write!(f, "ServiceTask::Backup"),
            ServiceTask::Truncates(_) => write!(f, "ServiceTask::Truncates"),
            ServiceTask::Upload(_) => write!(f, "ServiceTask::Upload"),
            ServiceTask::Close { force } => write!(f, "ServiceTask::Close({})", force),
        }
    }
}

const ASYNC_WRITER_SYNC_SIZE: u64 = 256 * 1024;

struct FinishingSlowBackups {
    flush_done: tokio::sync::oneshot::Receiver<bool>,
    completions: Vec<(BackupTask, Result<StoreBackupMeta>)>,
}

/// Service worker maintains the async WAL files, provide read service for HTTP
/// API, compaction and backup tasks.
pub(crate) struct ServiceWorker {
    engine_id: Arc<AtomicU64>,
    epoch_id: Arc<AtomicU32>,
    async_wal_writer: Option<WalWriter>,
    bytes_since_last_sync: u64,
    rx: Receiver<ServiceTask>,
    compact_worker_handle: WorkerHandle,
    dfs_worker_handle: Option<ObjectStorageWorkerHandle>,
    dfs_worker_healthy: Healthy,
    lightweight: Arc<AtomicBool>,
    pending_slow_backups: Vec<BackupTask>,
    slow_backup_restore_disabled: Option<bool>,
    finishing_slow_backups: Option<FinishingSlowBackups>,
    // DFS upload statistics collected by the DFS worker.
    statistics: Arc<DfsMeter>,
}

impl ServiceWorker {
    pub(crate) fn new(
        dir: PathBuf,
        cfg: &RfEngineConfig,
        async_wal_writer: Option<WalWriter>,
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
                .map(|(config, ..)| {
                    RlogCache::new_with_runtime_enabled(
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
            dfs_worker_handle,
            rx,
            compact_worker_handle,
            dfs_worker_healthy: healthy,
            lightweight,
            pending_slow_backups: Vec::new(),
            slow_backup_restore_disabled: None,
            finishing_slow_backups: None,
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
            let task = match self.rx.recv_timeout(Duration::from_millis(100)) {
                Ok(task) => task,
                Err(err) if err.is_timeout() => {
                    self.try_finish_slow_backups();
                    continue;
                }
                Err(_) => break,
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
                ServiceTask::Backup(task) => {
                    self.handle_backup(task);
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
                ServiceTask::Close { force } => {
                    self.fail_slow_backups("service worker is closed");
                    self.handle_close(force);
                    break;
                }
            }
            self.try_finish_slow_backups();
        }
        self.fail_slow_backups("service worker is closed");
    }

    fn is_lightweight_enabled(&self) -> bool {
        self.lightweight.load(Ordering::SeqCst)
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
            if self.is_lightweight_enabled() {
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
        if self.is_lightweight_enabled() {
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
                if self.is_lightweight_enabled() {
                    // Send rotate task to object storage worker.
                    self.dfs_worker_handle
                        .as_ref()
                        .unwrap()
                        .try_send(ObjectStorageTask::Rotate { epoch_id, file_off });
                }
            }
        }
        self.compact_worker_handle.try_send(CompactTask::Rotate {
            epoch_id,
            cache_wb_for_compact,
            require_snapshot,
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

    fn set_lightweight_backup_enabled(
        &mut self,
        enabled: bool,
    ) -> Result<Option<tokio::sync::oneshot::Receiver<bool>>> {
        if self.lightweight.load(Ordering::SeqCst) == enabled {
            return Ok(None);
        }
        if enabled {
            let Some(async_writer) = self.async_wal_writer.as_ref() else {
                return Err(Error::Backup("async wal writer is not set".to_string()));
            };
            let Some(dfs_worker_handle) = self.dfs_worker_handle.as_ref() else {
                return Err(Error::Backup("dfs worker is not set".to_string()));
            };
            self.dfs_worker_healthy.set_unhealthy();
            self.lightweight.store(true, Ordering::SeqCst);
            if let Err(SendError(ObjectStorageTask::Enable { .. })) =
                dfs_worker_handle.send(ObjectStorageTask::Enable {
                    epoch_id: async_writer.epoch_id,
                })
            {
                self.lightweight.store(false, Ordering::SeqCst);
                self.dfs_worker_healthy.set_unhealthy();
                return Err(Error::Backup("dfs worker is closed".to_string()));
            }
            Ok(None)
        } else {
            self.lightweight.store(false, Ordering::SeqCst);
            self.compact_worker_handle
                .try_send(CompactTask::ClearRlogCache);
            let Some(dfs_worker_handle) = self.dfs_worker_handle.as_ref() else {
                self.dfs_worker_healthy.set_unhealthy();
                return Err(Error::Backup("dfs worker is not set".to_string()));
            };
            let (disable_done, receiver) = tokio::sync::oneshot::channel();
            if let Err(SendError(ObjectStorageTask::Disable { callback })) =
                dfs_worker_handle.send(ObjectStorageTask::Disable {
                    callback: disable_done,
                })
            {
                drop(callback);
                self.dfs_worker_healthy.set_unhealthy();
                return Err(Error::Backup("dfs worker is closed".to_string()));
            }
            Ok(Some(receiver))
        }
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
        if self.pending_slow_backups.is_empty()
            || self.slow_backup_restore_disabled.is_some()
            || self.finishing_slow_backups.is_some()
        {
            return;
        }
        let restore_disabled = !self.is_lightweight_enabled();
        self.slow_backup_restore_disabled = Some(restore_disabled);
        if restore_disabled {
            if let Err(err) = self.set_lightweight_backup_enabled(true) {
                self.complete_pending_slow_backups_with_error(err);
                self.slow_backup_restore_disabled = None;
            }
        }
    }

    fn try_finish_slow_backups(&mut self) {
        if let Some(finishing) = self.finishing_slow_backups.as_mut() {
            match finishing.flush_done.try_recv() {
                Ok(healthy) => {
                    let mut finishing = self.finishing_slow_backups.take().unwrap();
                    if !healthy {
                        Self::fail_slow_backup_completions(
                            &mut finishing.completions,
                            "DFS worker became unhealthy while flushing slow backup",
                        );
                    }
                    self.complete_slow_backups(finishing.completions);
                    self.slow_backup_restore_disabled = None;
                    self.start_slow_backup_session();
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                    let mut finishing = self.finishing_slow_backups.take().unwrap();
                    Self::fail_slow_backup_completions(
                        &mut finishing.completions,
                        "DFS worker closed while flushing slow backup",
                    );
                    self.complete_slow_backups(finishing.completions);
                    self.slow_backup_restore_disabled = None;
                    self.start_slow_backup_session();
                }
                Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
            }
            return;
        }
        self.start_slow_backup_session();
        if self.pending_slow_backups.is_empty() || !self.dfs_worker_healthy.is_healthy() {
            return;
        }

        let file_off = self
            .async_wal_writer
            .as_ref()
            .map(|writer| writer.file_off)
            .unwrap_or_default();
        let completions = std::mem::take(&mut self.pending_slow_backups)
            .into_iter()
            .map(|mut task| {
                task.file_off = file_off;
                let result = self.lightweight_backup_result(&task);
                (task, result)
            })
            .collect();
        if self.slow_backup_restore_disabled == Some(true) {
            match self.set_lightweight_backup_enabled(false) {
                Ok(Some(disable_done)) => {
                    self.finishing_slow_backups = Some(FinishingSlowBackups {
                        flush_done: disable_done,
                        completions,
                    });
                }
                Ok(None) => {
                    self.complete_slow_backups(completions);
                    self.slow_backup_restore_disabled = None;
                }
                Err(err) => {
                    self.complete_slow_backups(
                        completions
                            .into_iter()
                            .map(|(task, _)| {
                                (
                                    task,
                                    Err(Error::Backup(format!(
                                        "failed to restore lightweight backup state: {err}"
                                    ))),
                                )
                            })
                            .collect(),
                    );
                    self.slow_backup_restore_disabled = None;
                }
            }
        } else {
            let Some(dfs_worker_handle) = self.dfs_worker_handle.as_ref() else {
                self.complete_slow_backups(
                    completions
                        .into_iter()
                        .map(|(task, _)| {
                            (
                                task,
                                Err(Error::Backup("dfs worker is not set".to_string())),
                            )
                        })
                        .collect(),
                );
                self.slow_backup_restore_disabled = None;
                return;
            };
            let (flush_done, receiver) = tokio::sync::oneshot::channel();
            if let Err(SendError(ObjectStorageTask::FlushSlowBackup { callback })) =
                dfs_worker_handle.send(ObjectStorageTask::FlushSlowBackup {
                    callback: flush_done,
                })
            {
                drop(callback);
                self.complete_slow_backups(
                    completions
                        .into_iter()
                        .map(|(task, _)| {
                            (task, Err(Error::Backup("dfs worker is closed".to_string())))
                        })
                        .collect(),
                );
                self.slow_backup_restore_disabled = None;
                return;
            }
            self.finishing_slow_backups = Some(FinishingSlowBackups {
                flush_done: receiver,
                completions,
            });
        }
    }

    fn fail_slow_backup_completions(
        completions: &mut [(BackupTask, Result<StoreBackupMeta>)],
        message: &str,
    ) {
        for (_, result) in completions {
            *result = Err(Error::Backup(message.to_string()));
        }
    }

    fn complete_pending_slow_backups_with_error(&mut self, err: Error) {
        let message = err.to_string();
        let completions = std::mem::take(&mut self.pending_slow_backups)
            .into_iter()
            .map(|task| (task, Err(Error::Backup(message.clone()))))
            .collect();
        self.complete_slow_backups(completions);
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
        if let Some(finishing) = self.finishing_slow_backups.take() {
            self.complete_slow_backups(
                finishing
                    .completions
                    .into_iter()
                    .map(|(task, _)| (task, Err(Error::Backup(message.to_string()))))
                    .collect(),
            );
        }
        self.slow_backup_restore_disabled = None;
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

        let mut backup_meta = StoreBackupMeta::default();
        backup_meta.set_store_id(self.engine_id.load(Ordering::SeqCst));
        backup_meta.set_epoch(async_writer.epoch_id);
        backup_meta.set_offset(task.file_off);
        Ok(backup_meta)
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
