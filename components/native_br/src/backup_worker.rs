// Copyright 2023 PingCAP, Inc.

use std::{
    cmp, fmt,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures::executor::block_on;
use pd_client::PdClient;
use rfenginepb::ClusterBackupMeta;
use tikv_util::{
    config::ReadableDuration,
    error,
    future::paired_future_callback,
    info,
    mpsc::paired_callback,
    retry::sleep_async,
    time::Instant,
    warn,
    worker::{LazyWorker, Runnable, RunnableWithTimer, Scheduler},
};

use crate::{
    backup,
    backup::{
        BackupConfig, BackupType, IncrementalBackupFile, Result, SharedResult,
        update_service_safe_point,
    },
    error::{Error, SharedError},
    metrics::{NATIVE_BR_BACKUP_BATCH_SIZE, NATIVE_BR_BACKUP_ERROR, NATIVE_BR_BACKUP_SUCCESS},
    pd_meta::{PdMetaProvider, PdMetaWatchCache},
    raft_group_backup::{self, RaftGroupBackupClient, RaftGroupBackupClientConfig},
};

pub const DEFAULT_TIMEOUT_INSTANT_BACKUP: ReadableDuration = ReadableDuration::secs(60);
const MIN_BACKUP_INTERVAL: Duration = Duration::from_millis(1050);
const MIN_BATCH_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct InstantBackupResult {
    pub backup_file: IncrementalBackupFile,
    pub backup_ts: u64,
}

#[derive(Clone)]
enum BackupOutput {
    Normal(Arc<InstantBackupResult>),
    RaftGroup(Arc<String>),
}

impl BackupOutput {
    fn into_normal(self) -> Arc<InstantBackupResult> {
        match self {
            Self::Normal(result) => result,
            Self::RaftGroup(_) => unreachable!("raft-group backup result for normal backup"),
        }
    }

    fn into_raft_group(self) -> Arc<String> {
        match self {
            Self::RaftGroup(result) => result,
            Self::Normal(_) => unreachable!("normal result for raft-group backup"),
        }
    }
}

type BackupCallback = Box<dyn FnOnce(SharedResult<BackupOutput>) + Send>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum InstantBackupType {
    Normal,
    RaftGroup {
        keyspace_id: u32,
        force_generate_initial_snapshot: bool,
    },
}

/// Configures the backup requests generated automatically by a
/// [`BackupWorker`]. A zero interval disables periodic backup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeriodicBackup {
    /// Periodically creates a lightweight cluster backup.
    Lightweight { interval: Duration },
    /// Periodically creates a raft-group backup for one keyspace.
    RaftGroup {
        keyspace_id: u32,
        interval: Duration,
        /// Refresh snapshots from durable metadata when creating each backup.
        force_generate_initial_snapshot: bool,
    },
}

impl PeriodicBackup {
    fn interval(self) -> Duration {
        match self {
            Self::Lightweight { interval } | Self::RaftGroup { interval, .. } => interval,
        }
    }

    fn backup_type(self) -> InstantBackupType {
        match self {
            Self::Lightweight { .. } => InstantBackupType::Normal,
            Self::RaftGroup {
                keyspace_id,
                force_generate_initial_snapshot,
                ..
            } => InstantBackupType::RaftGroup {
                keyspace_id,
                force_generate_initial_snapshot,
            },
        }
    }
}

enum BackupTask {
    InstantBackup {
        backup_type: InstantBackupType,
        cb: BackupCallback,
    },
    Stop {
        cb: Box<dyn FnOnce(()) + Send>,
    },
}

impl fmt::Display for BackupTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackupTask::InstantBackup { backup_type, .. } => {
                write!(f, "instant {backup_type:?} backup")
            }
            BackupTask::Stop { .. } => write!(f, "stop"),
        }
    }
}

pub struct BackupWorker {
    worker: LazyWorker<BackupTask>,
    handle: BackupWorkerHandle,
}

impl BackupWorker {
    pub fn new(
        config: BackupConfig,
        pd_client: Arc<dyn PdClient>,
        periodic_backup_interval: Duration,
        batch_interval: Duration,
    ) -> Self {
        Self::new_with_periodic_backup(
            config,
            pd_client,
            PeriodicBackup::Lightweight {
                interval: periodic_backup_interval,
            },
            batch_interval,
        )
    }

    /// Creates a worker with the selected type of periodic backup.
    pub fn new_with_periodic_backup(
        config: BackupConfig,
        pd_client: Arc<dyn PdClient>,
        periodic_backup: PeriodicBackup,
        mut batch_interval: Duration,
    ) -> Self {
        let periodic_backup_interval = periodic_backup.interval();
        if batch_interval < MIN_BATCH_INTERVAL {
            warn!(
                "batch interval too small ({:?}), adjust to {:?}",
                batch_interval, MIN_BATCH_INTERVAL
            );
            batch_interval = MIN_BATCH_INTERVAL;
        } else if !periodic_backup_interval.is_zero() && batch_interval > periodic_backup_interval {
            warn!(
                "batch interval too large ({:?}), adjust to {:?}",
                batch_interval, periodic_backup_interval
            );
            batch_interval = periodic_backup_interval;
        }

        let mut worker = LazyWorker::new("backup-worker");
        let scheduler = worker.scheduler();
        let runner = BackupRunner::new(config, pd_client, periodic_backup, batch_interval);
        runner.init();
        let ok = worker.start_with_timer(runner);
        assert!(ok);
        Self {
            worker,
            handle: BackupWorkerHandle { scheduler },
        }
    }

    pub fn stop(&mut self) {
        self.cancel_pending_requests();
        self.worker.stop();
    }

    pub async fn instant_backup(&self) -> Result<Arc<InstantBackupResult>> {
        self.handle.instant_backup().await
    }

    /// Creates one self-contained raft-group backup for `keyspace_id` and
    /// returns its manifest name. The force option refreshes snapshots from
    /// durable metadata without forcing a data flush.
    pub async fn instant_raft_group_backup(
        &self,
        keyspace_id: u32,
        force_generate_initial_snapshot: bool,
    ) -> Result<Arc<String>> {
        self.handle
            .instant_raft_group_backup(keyspace_id, force_generate_initial_snapshot)
            .await
    }

    fn is_err_retryable(e: &Error) -> bool {
        match e {
            Error::Stopped | Error::RangeRequestFailed(_) => false,
            Error::SharedError(e) => Self::is_err_retryable(e.0.as_ref()),
            _ => true,
        }
    }

    pub async fn instant_backup_with_retry(
        &self,
        timeout: Duration,
    ) -> Result<Arc<InstantBackupResult>> {
        self.backup_with_retry(InstantBackupType::Normal, timeout)
            .await
            .map(BackupOutput::into_normal)
    }

    async fn backup_with_retry(
        &self,
        backup_type: InstantBackupType,
        timeout: Duration,
    ) -> Result<BackupOutput> {
        let mut last_err = None;
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < timeout {
            match self.handle.request_backup(backup_type).await {
                Ok(res) => return Ok(res),
                Err(e) => {
                    if Self::is_err_retryable(&e) {
                        last_err = Some(e);
                        sleep_async(Duration::from_millis(500)).await;
                    } else {
                        return Err(e);
                    }
                }
            }
        }
        Err(last_err.unwrap())
    }

    fn cancel_pending_requests(&self) {
        let (cb, rx) = paired_callback();
        self.handle
            .scheduler
            .schedule(BackupTask::Stop { cb })
            .unwrap();
        let _ = rx.recv();
    }

    /// Returns a cloneable request handle without transferring worker
    /// ownership.
    pub fn handle(&self) -> BackupWorkerHandle {
        self.handle.clone()
    }
}

/// Submits backups to a shared worker, preserving its batching and timestamp
/// ordering. Requests fail with `Stopped` after the owner stops the worker.
#[derive(Clone)]
pub struct BackupWorkerHandle {
    scheduler: Scheduler<BackupTask>,
}

impl BackupWorkerHandle {
    /// Creates a lightweight cluster backup.
    pub async fn instant_backup(&self) -> Result<Arc<InstantBackupResult>> {
        self.request_backup(InstantBackupType::Normal)
            .await
            .map(BackupOutput::into_normal)
    }

    /// Creates a self-contained Raft-group backup for one keyspace.
    /// The force option refreshes snapshots from durable metadata without
    /// forcing a data flush.
    pub async fn instant_raft_group_backup(
        &self,
        keyspace_id: u32,
        force_generate_initial_snapshot: bool,
    ) -> Result<Arc<String>> {
        self.request_backup(InstantBackupType::RaftGroup {
            keyspace_id,
            force_generate_initial_snapshot,
        })
        .await
        .map(BackupOutput::into_raft_group)
    }

    async fn request_backup(&self, backup_type: InstantBackupType) -> Result<BackupOutput> {
        let (cb, fut) = paired_future_callback();
        self.scheduler
            .schedule(BackupTask::InstantBackup { backup_type, cb })
            .map_err(|_| Error::Stopped)?;
        fut.await.map_err(|_| Error::Stopped)?.map_err(Into::into)
    }
}

struct BackupRunner {
    config: BackupConfig,
    pd_client: Arc<dyn PdClient>,
    periodic_backup: PeriodicBackup,
    batch_interval: Duration,

    last_backup_time: Instant, // The `backup_time` of last batch.
    last_backup_ts: u64,       // The `backup_ts` of last successful lightweight backup.
    last_raft_group_backup_ts: u64,
    last_backup_meta: Option<ClusterBackupMeta>,
    pd_meta_provider: Option<Arc<dyn PdMetaProvider>>,

    pending_reqs: Vec<BackupRequest>,
    pending_batches: Vec<BackupBatch>,

    stop: bool,
}

impl BackupRunner {
    fn new(
        config: BackupConfig,
        pd_client: Arc<dyn PdClient>,
        periodic_backup: PeriodicBackup,
        batch_interval: Duration,
    ) -> Self {
        let pd_meta_provider = if config.backup_pd_meta_watch_cache_enabled {
            match PdMetaWatchCache::start(config.clone(), pd_client.clone()) {
                Ok(provider) => {
                    info!("backup worker: PD meta watch cache enabled");
                    Some(provider as Arc<dyn PdMetaProvider>)
                }
                Err(err) => {
                    warn!("backup worker: failed to enable PD meta watch cache"; "err" => ?err);
                    None
                }
            }
        } else {
            None
        };

        Self {
            config,
            pd_client,
            periodic_backup,
            batch_interval,
            last_backup_time: Instant::now() - MIN_BACKUP_INTERVAL,
            last_backup_ts: 0,
            last_raft_group_backup_ts: 0,
            last_backup_meta: None,
            pd_meta_provider,
            pending_reqs: vec![],
            pending_batches: vec![],
            stop: false,
        }
    }

    fn init(&self) {
        if matches!(
            self.periodic_backup,
            PeriodicBackup::Lightweight { interval } if !interval.is_zero()
        ) {
            match Self::init_service_safe_point(self.pd_client.as_ref()) {
                Ok(safe_point) => {
                    info!("backup worker: init service safe point: {}", safe_point);
                }
                Err(e) => {
                    warn!("backup worker: init service safe point failed"; "err" => ?e);
                }
            }
        }
    }

    fn init_service_safe_point(pd_client: &dyn PdClient) -> Result<u64> {
        let mut safe_point = block_on(pd_client.get_gc_safe_point())?;
        loop {
            match update_service_safe_point(pd_client, safe_point) {
                Ok(()) => {
                    info!("backup service safe point pinned"; "safepoint" => safe_point);
                    return Ok(safe_point);
                }
                Err(Error::PdError(pd_client::Error::UnsafeServiceGcSafePoint {
                    requested,
                    current_minimal,
                })) => {
                    debug_assert_eq!(requested, safe_point.into());
                    safe_point = current_minimal.into_inner();
                    info!("backup service safe point advanced before it was pinned";
                        "current" => safe_point);
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn handle_instant_backup(&mut self, backup_type: InstantBackupType, cb: BackupCallback) {
        self.pending_reqs.push(BackupRequest::new(backup_type, cb));
    }

    fn handle_stop(&mut self) {
        let err = SharedError::from(Error::Stopped);
        for req in self.pending_reqs.drain(..) {
            req.fail(err.clone());
        }
        for req in self.pending_batches.drain(..).flat_map(|x| x.reqs) {
            req.fail(err.clone());
        }
    }

    fn handle_pending_backups(&mut self) {
        self.gather_batch();
        if let Some(batch) = self.extract_batch() {
            self.do_backup(batch);
        }
    }

    fn gather_batch(&mut self) {
        if self.pending_reqs.is_empty() {
            return;
        }
        let backup_type = self.pending_reqs[0].backup_type;
        let reqs = self
            .pending_reqs
            .extract_if(.., |request| request.backup_type == backup_type)
            .collect::<Vec<_>>();

        let backup_ts = match self.prepare_backup() {
            Ok(backup_ts) => backup_ts,
            Err(err) => {
                error!("backup worker: prepare backup failed"; "err" => ?err);
                NATIVE_BR_BACKUP_ERROR.inc();
                let err = SharedError::from(err);
                for req in reqs {
                    req.fail(err.clone());
                }
                return;
            }
        };

        let batch = BackupBatch {
            reqs,
            backup_type,
            backup_ts,
            backup_time: Instant::now_coarse(),
        };
        self.last_backup_time = batch.backup_time;
        self.pending_batches.push(batch);
    }

    fn extract_batch(&mut self) -> Option<BackupBatch> {
        if self.pending_batches.is_empty() {
            return None;
        }

        let now = Instant::now_coarse();
        let backup_type = self
            .pending_batches
            .iter()
            .find(|batch| batch.backup_time + self.config.backup_delay.0 <= now)?
            .backup_type;
        let mut batches = self
            .pending_batches
            .extract_if(.., |batch| {
                batch.backup_type == backup_type
                    && batch.backup_time + self.config.backup_delay.0 <= now
            })
            .collect::<Vec<_>>();
        let mut last_batch = batches.pop()?;
        // Merge batch.
        for batch in batches {
            // Get maximum for safe.
            last_batch.backup_ts = cmp::max(batch.backup_ts, last_batch.backup_ts);
            last_batch.reqs.extend(batch.reqs);
        }
        Some(last_batch)
    }

    fn prepare_backup(&self) -> Result<u64 /* backup_ts */> {
        backup::get_backup_ts(self.pd_client.as_ref())
    }

    fn do_backup(&mut self, batch: BackupBatch) {
        let backup_ts = batch.backup_ts;
        let last_backup_ts = match batch.backup_type {
            InstantBackupType::Normal => self.last_backup_ts,
            InstantBackupType::RaftGroup { .. } => self.last_raft_group_backup_ts,
        };
        if last_backup_ts > 0
            && IncrementalBackupFile::from_backup_ts(last_backup_ts).name()
                == IncrementalBackupFile::from_backup_ts(backup_ts).name()
        {
            warn!("backup worker: backup_ts conflict, retry";
                "backup_ts" => backup_ts,
                "last_backup_ts" => last_backup_ts,
                "backup_type" => ?batch.backup_type);
            self.pending_reqs.extend(batch.reqs);
            return;
        }

        info!("backup worker: start backup"; "backup_ts" => backup_ts);
        let res = match batch.backup_type {
            InstantBackupType::Normal => backup::backup_cluster_with_ts_and_pd_meta_provider(
                self.config.clone(),
                BackupType::Lightweight,
                "".to_string(),
                self.pd_client.as_ref(),
                backup_ts,
                self.last_backup_meta.clone(),
                self.pd_meta_provider.as_deref(),
            )
            .map(|(path, meta)| CompletedBackup::Normal { path, meta }),
            InstantBackupType::RaftGroup {
                keyspace_id,
                force_generate_initial_snapshot,
            } => self
                .backup_raft_group(keyspace_id, backup_ts, force_generate_initial_snapshot)
                .map(|path| CompletedBackup::RaftGroup { path, keyspace_id }),
        };
        self.handle_backup_result(backup_ts, res, batch);
    }

    fn backup_raft_group(
        &self,
        keyspace_id: u32,
        backup_ts: u64,
        force_generate_initial_snapshot: bool,
    ) -> Result<String> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name("raft-group-backup")
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let client = RaftGroupBackupClient::new(
            self.pd_client.clone(),
            RaftGroupBackupClientConfig {
                timeout: self.config.timeout.0,
                ..Default::default()
            },
        )?;
        let dfs = kvengine::dfs::new_dfs_from_config(self.config.dfs.clone());
        runtime.block_on(client.backup(
            dfs.as_ref(),
            keyspace_id,
            backup_ts,
            force_generate_initial_snapshot,
        ))
    }

    fn handle_backup_result(
        &mut self,
        backup_ts: u64,
        res: Result<CompletedBackup>,
        batch: BackupBatch,
    ) {
        let batch_size = batch.reqs.len();
        match res {
            Ok(completed) => {
                let output = match completed {
                    CompletedBackup::Normal { path, meta } => {
                        info!("backup succeeded"; "path" => ?path, "meta" => %meta);
                        if self.periodic_lightweight_backup_enabled() {
                            self.last_backup_meta = Some(meta);
                            self.try_update_service_safe_point(backup_ts);
                        }
                        self.last_backup_ts = backup_ts;
                        BackupOutput::Normal(Arc::new(InstantBackupResult {
                            backup_file: IncrementalBackupFile::from_backup_ts(backup_ts),
                            backup_ts,
                        }))
                    }
                    CompletedBackup::RaftGroup { path, keyspace_id } => {
                        info!("raft-group backup succeeded"; "path" => ?path);
                        self.last_raft_group_backup_ts = backup_ts;
                        BackupOutput::RaftGroup(Arc::new(raft_group_backup::backup_name(
                            backup_ts,
                            keyspace_id,
                        )))
                    }
                };
                for req in batch.reqs {
                    req.complete(output.clone());
                }
                NATIVE_BR_BACKUP_SUCCESS.inc();
                NATIVE_BR_BACKUP_BATCH_SIZE.observe(batch_size as f64);
            }
            Err(err) => {
                NATIVE_BR_BACKUP_ERROR.inc();
                error!("backup worker: backup failed";
                    "backup_ts" => backup_ts,
                    "backup_type" => ?batch.backup_type,
                    "err" => ?err);
                let err = SharedError::from(err);
                for req in batch.reqs {
                    req.fail(err.clone());
                }
            }
        }
    }

    fn try_update_service_safe_point(&mut self, backup_ts: u64) {
        if let Err(err) = update_service_safe_point(self.pd_client.as_ref(), backup_ts) {
            error!("backup worker: update safepoint failed"; "err" => ?err);
            NATIVE_BR_BACKUP_ERROR.inc();
        }
    }

    fn periodic_backup_enabled(&self) -> bool {
        !self.periodic_backup.interval().is_zero()
    }

    fn periodic_lightweight_backup_enabled(&self) -> bool {
        matches!(
            self.periodic_backup,
            PeriodicBackup::Lightweight { interval } if !interval.is_zero()
        )
    }
}

impl Runnable for BackupRunner {
    type Task = BackupTask;

    fn run(&mut self, task: BackupTask) {
        match task {
            BackupTask::InstantBackup { backup_type, cb } => {
                if self.stop {
                    cb(Err(Error::Stopped.into()));
                    return;
                }
                self.handle_instant_backup(backup_type, cb);
            }
            BackupTask::Stop { cb } => {
                self.stop = true;
                self.handle_stop();
                cb(());
            }
        }
    }
}

impl RunnableWithTimer for BackupRunner {
    fn on_timeout(&mut self) {
        if self.stop {
            return;
        }

        if self.last_backup_time.saturating_elapsed() < MIN_BACKUP_INTERVAL {
            // The backup is named according to the seconds of TSO physical time.
            // So skip this round to avoid the name conflict.
            return;
        }

        if self.periodic_backup_enabled()
            && self.last_backup_time.saturating_elapsed() >= self.periodic_backup.interval()
        {
            self.pending_reqs.push(BackupRequest::new_periodic_backup(
                self.periodic_backup.backup_type(),
            ));
        }

        self.handle_pending_backups();
    }

    fn get_interval(&self) -> Duration {
        let mut interval = self.batch_interval.as_secs();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        interval -= now.as_secs() % interval;
        Duration::from_secs(interval)
    }
}

struct BackupRequest {
    backup_type: InstantBackupType,
    cb: Option<BackupCallback>,
}

impl BackupRequest {
    fn new(backup_type: InstantBackupType, cb: BackupCallback) -> Self {
        Self {
            backup_type,
            cb: Some(cb),
        }
    }

    fn new_periodic_backup(backup_type: InstantBackupType) -> Self {
        Self {
            backup_type,
            cb: None,
        }
    }

    fn fail(mut self, err: SharedError) {
        if let Some(cb) = self.cb.take() {
            cb(Err(err));
        }
    }

    fn complete(mut self, output: BackupOutput) {
        if let Some(cb) = self.cb.take() {
            cb(Ok(output));
        }
    }
}

impl Drop for BackupRequest {
    fn drop(&mut self) {
        // For safety
        if let Some(cb) = self.cb.take() {
            debug_assert!(false, "backup request dropped without callback");
            cb(Err(Error::Dropped.into()));
        }
    }
}

struct BackupBatch {
    reqs: Vec<BackupRequest>,
    backup_type: InstantBackupType,
    backup_ts: u64,
    backup_time: Instant,
}

enum CompletedBackup {
    Normal {
        path: String,
        meta: ClusterBackupMeta,
    },
    RaftGroup {
        path: String,
        keyspace_id: u32,
    },
}

#[cfg(test)]
mod tests {
    use test_pd_client::TestPdClient;

    use super::*;

    #[test]
    fn test_init_service_safe_point() {
        test_util::init_log_for_test();

        let pd_client = TestPdClient::new(1, false);
        pd_client.set_bootstrap(true);
        pd_client.set_gc_safe_point(1000).unwrap();

        assert_eq!(
            BackupRunner::init_service_safe_point(&pd_client).unwrap(),
            1000
        );

        update_service_safe_point(&pd_client, 2000).unwrap();
        // Will try to init with 1000.
        assert_eq!(
            BackupRunner::init_service_safe_point(&pd_client).unwrap(),
            2000
        );
    }
}
