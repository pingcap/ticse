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
    cmp, fmt, mem,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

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
};

pub const DEFAULT_TIMEOUT_INSTANT_BACKUP: ReadableDuration = ReadableDuration::secs(60);
const MIN_BACKUP_INTERVAL: Duration = Duration::from_millis(1050);
const MIN_BATCH_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub struct InstantBackupResult {
    pub backup_file: IncrementalBackupFile,
    pub backup_ts: u64,
}

type InstantBackupCallback = Box<dyn FnOnce(SharedResult<Arc<InstantBackupResult>>) + Send>;

enum BackupTask {
    InstantBackup { cb: InstantBackupCallback },
    Stop { cb: Box<dyn FnOnce(()) + Send> },
}

impl fmt::Display for BackupTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackupTask::InstantBackup { .. } => write!(f, "instant backup"),
            BackupTask::Stop { .. } => write!(f, "stop"),
        }
    }
}

pub struct BackupWorker {
    worker: LazyWorker<BackupTask>,
    scheduler: Scheduler<BackupTask>,
}

impl BackupWorker {
    pub fn new(
        config: BackupConfig,
        pd_client: Arc<dyn PdClient>,
        periodic_backup_interval: Duration,
        mut batch_interval: Duration,
    ) -> Self {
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
        let mut runner =
            BackupRunner::new(config, pd_client, periodic_backup_interval, batch_interval);
        runner.init();
        let ok = worker.start_with_timer(runner);
        assert!(ok);
        Self { worker, scheduler }
    }

    pub fn stop(&mut self) {
        self.cancel_pending_requests();
        self.worker.stop();
    }

    pub async fn instant_backup(&self) -> Result<Arc<InstantBackupResult>> {
        let (cb, fut) = paired_future_callback();
        self.scheduler
            .schedule(BackupTask::InstantBackup { cb })
            .unwrap();
        fut.await.unwrap().map_err(|e| {
            warn!("instant backup failed"; "error" => ?e);
            e.into()
        })
    }

    fn is_err_retryable(e: &Error) -> bool {
        match e {
            Error::Stopped => false,
            Error::SharedError(e) => Self::is_err_retryable(e.0.as_ref()),
            _ => true,
        }
    }

    pub async fn instant_backup_with_retry(
        &self,
        timeout: Duration,
    ) -> Result<Arc<InstantBackupResult>> {
        let mut last_err = None;
        let start_time = Instant::now_coarse();
        while start_time.saturating_elapsed() < timeout {
            match self.instant_backup().await {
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
        self.scheduler.schedule(BackupTask::Stop { cb }).unwrap();
        let _ = rx.recv();
    }
}

#[cfg(feature = "testexport")]
#[derive(Clone)]
pub struct BackupWorkerHandle {
    scheduler: Scheduler<BackupTask>,
}

#[cfg(feature = "testexport")]
impl BackupWorkerHandle {
    pub async fn instant_backup(&self) -> Result<Arc<InstantBackupResult>> {
        let (cb, fut) = paired_future_callback();
        self.scheduler
            .schedule(BackupTask::InstantBackup { cb })
            .map_err(|_| Error::Stopped)?;
        fut.await.unwrap().map_err(Into::into)
    }
}

#[cfg(feature = "testexport")]
impl BackupWorker {
    pub fn handle(&self) -> BackupWorkerHandle {
        BackupWorkerHandle {
            scheduler: self.scheduler.clone(),
        }
    }
}

struct BackupRunner {
    config: BackupConfig,
    pd_client: Arc<dyn PdClient>,
    periodic_backup_interval: Duration,
    batch_interval: Duration,

    last_backup_time: Instant, // The `backup_time` of last batch.
    last_backup_ts: u64,       // The `backup_ts` of last successful backup.
    min_protected_ts: Option<u64>,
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
        periodic_backup_interval: Duration,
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
            periodic_backup_interval,
            batch_interval,
            last_backup_time: Instant::now() - MIN_BACKUP_INTERVAL,
            last_backup_ts: 0,
            min_protected_ts: None,
            last_backup_meta: None,
            pd_meta_provider,
            pending_reqs: vec![],
            pending_batches: vec![],
            stop: false,
        }
    }

    fn init(&mut self) {
        if self.periodic_backup_enabled() {
            match backup::init_service_safe_point(self.pd_client.as_ref()) {
                Ok(safe_point) => {
                    self.min_protected_ts = Some(safe_point);
                    info!("backup worker: init service safe point: {}", safe_point);
                }
                Err(e) => {
                    warn!("backup worker: init service safe point failed"; "err" => ?e);
                }
            }
        }
    }

    fn handle_instant_backup(&mut self, cb: InstantBackupCallback) {
        self.pending_reqs.push(BackupRequest::new(cb));
    }

    fn handle_stop(&mut self) {
        let err = SharedError::from(Error::Stopped);
        for req in self.pending_reqs.drain(..) {
            req.cb(Err(err.clone()));
        }
        for req in self.pending_batches.drain(..).flat_map(|x| x.reqs) {
            req.cb(Err(err.clone()));
        }
    }

    fn handle_pending_backups(&mut self) {
        self.gather_batch();
        if let Some(batch) = self.extract_batch() {
            self.do_lightweight_backup(batch);
        }
    }

    fn gather_batch(&mut self) {
        if self.pending_reqs.is_empty() {
            return;
        }
        let reqs = mem::take(&mut self.pending_reqs);

        let backup_ts = match self.prepare_backup() {
            Ok(backup_ts) => backup_ts,
            Err(err) => {
                error!("backup worker: prepare backup failed"; "err" => ?err);
                NATIVE_BR_BACKUP_ERROR.inc();
                let err = SharedError::from(err);
                for req in reqs {
                    req.cb(Err(err.clone()));
                }
                return;
            }
        };
        if let Some(min_ts) = self.min_protected_ts {
            if backup_ts < min_ts {
                info!(
                    "backup worker: backup_ts is behind pinned global gc barrier, deferring batch";
                    "backup_ts" => backup_ts,
                    "barrier_ts" => min_ts,
                );
                self.defer_reqs_for_barrier(reqs, backup_ts, min_ts);
                return;
            }
        }

        let batch = BackupBatch {
            reqs,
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
        let mut batches = self
            .pending_batches
            .extract_if(.., |x| x.backup_time + self.config.backup_delay.0 <= now)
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

    fn defer_reqs_for_barrier(&mut self, reqs: Vec<BackupRequest>, backup_ts: u64, min_ts: u64) {
        let err = SharedError::from(Error::BackupError(format!(
            "backup_ts {} is behind pinned global gc barrier {}",
            backup_ts, min_ts
        )));
        let mut has_periodic = self.pending_reqs.iter().any(|req| req.cb.is_none());
        for req in reqs {
            if req.cb.is_some() {
                req.cb(Err(err.clone()));
            } else if !has_periodic {
                self.pending_reqs.push(req);
                has_periodic = true;
            }
        }
    }

    fn do_lightweight_backup(&mut self, batch: BackupBatch) {
        let backup_ts = batch.backup_ts;
        if let Some(min_ts) = self.min_protected_ts {
            if backup_ts < min_ts {
                info!(
                    "backup worker: queued batch backup_ts is behind pinned global gc barrier, deferring batch";
                    "backup_ts" => backup_ts,
                    "barrier_ts" => min_ts,
                );
                self.defer_reqs_for_barrier(batch.reqs, backup_ts, min_ts);
                return;
            }
        }
        if self.last_backup_ts > 0
            && IncrementalBackupFile::from_backup_ts(self.last_backup_ts).name()
                == IncrementalBackupFile::from_backup_ts(backup_ts).name()
        {
            warn!("backup worker: backup_ts conflict, retry";
                "backup_ts" => backup_ts, "last_backup_ts" => self.last_backup_ts);
            self.pending_reqs.extend(batch.reqs);
            return;
        }

        info!("backup worker: start backup"; "backup_ts" => backup_ts);
        let res = backup::backup_cluster_with_ts_and_pd_meta_provider(
            self.config.clone(),
            BackupType::Lightweight,
            "".to_string(),
            self.pd_client.as_ref(),
            backup_ts,
            self.last_backup_meta.clone(),
            self.pd_meta_provider.as_deref(),
        );
        self.handle_backup_result(backup_ts, res, batch);
    }

    fn handle_backup_result(
        &mut self,
        backup_ts: u64,
        res: Result<(String, ClusterBackupMeta)>,
        batch: BackupBatch,
    ) {
        match res {
            Ok((backup_path, backup_meta)) => {
                info!("backup succeeded"; "path" => ?backup_path, "meta" => %backup_meta);
                self.last_backup_ts = backup_ts;
                if self.periodic_backup_enabled() {
                    self.last_backup_meta = Some(backup_meta);
                    self.try_update_service_safe_point(backup_ts);
                }

                NATIVE_BR_BACKUP_SUCCESS.inc();
                NATIVE_BR_BACKUP_BATCH_SIZE.observe(batch.reqs.len() as f64);
                let backup_file = IncrementalBackupFile::try_from_full_path(&backup_path).unwrap();

                let backup_result = Arc::new(InstantBackupResult {
                    backup_file,
                    backup_ts,
                });
                for req in batch.reqs {
                    req.cb(Ok(backup_result.clone()));
                }
            }
            Err(err) => {
                NATIVE_BR_BACKUP_ERROR.inc();
                let err = SharedError::from(err);
                for req in batch.reqs {
                    req.cb(Err(err.clone()));
                }
            }
        }
    }

    fn try_update_service_safe_point(&mut self, backup_ts: u64) {
        let pd_client = self.pd_client.as_ref();
        match update_service_safe_point(pd_client, backup_ts) {
            Ok(()) => {
                self.min_protected_ts = None;
            }
            Err(Error::PdError(pd_client::Error::UnsafeGlobalGcBarrier { requested, message })) => {
                error!("backup worker: backup_ts is behind global gc barrier floor, re-pinning";
                    "backup_ts" => backup_ts, "requested" => %requested, "msg" => %message);
                NATIVE_BR_BACKUP_ERROR.inc();
                match backup::init_service_safe_point(pd_client) {
                    Ok(new_ts) => {
                        self.min_protected_ts = Some(new_ts);
                    }
                    Err(err) => {
                        error!("backup worker: failed to re-pin global gc barrier"; "err" => ?err);
                    }
                }
            }
            Err(err) => {
                error!("backup worker: update safepoint failed"; "err" => ?err);
                NATIVE_BR_BACKUP_ERROR.inc();
            }
        }
    }

    fn periodic_backup_enabled(&self) -> bool {
        !self.periodic_backup_interval.is_zero()
    }
}

impl Runnable for BackupRunner {
    type Task = BackupTask;

    fn run(&mut self, task: BackupTask) {
        match task {
            BackupTask::InstantBackup { cb } => {
                if self.stop {
                    cb(Err(Error::Stopped.into()));
                    return;
                }
                self.handle_instant_backup(cb);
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
            && self.last_backup_time.saturating_elapsed() >= self.periodic_backup_interval
            && !self.pending_reqs.iter().any(|req| req.cb.is_none())
        {
            self.pending_reqs.push(BackupRequest::new_periodic_backup());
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
    cb: Option<InstantBackupCallback>,
}

impl BackupRequest {
    fn new(cb: InstantBackupCallback) -> Self {
        Self { cb: Some(cb) }
    }

    fn new_periodic_backup() -> Self {
        Self { cb: None }
    }

    fn cb(mut self, res: SharedResult<Arc<InstantBackupResult>>) {
        if let Some(cb) = self.cb.take() {
            cb(res);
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
    backup_ts: u64,
    backup_time: Instant,
}

#[cfg(test)]
mod tests {
    use test_pd_client::TestPdClient;
    use txn_types::TimeStamp;

    use super::*;

    #[test]
    fn test_periodic_backup_repins_barrier_after_unsafe_update() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_tso_window_floor(Some(ts(2)));
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        let initial_barrier = pd.global_gc_barrier("native_br").unwrap();
        assert_eq!(initial_barrier.0, ts(2));
        assert_eq!(runner.min_protected_ts, Some(ts(2)));

        pd.advance_global_gc_barrier_clock(Duration::from_secs(1));
        pd.set_tso_window_floor(Some(ts(6)));
        let errors = NATIVE_BR_BACKUP_ERROR.get();
        runner.try_update_service_safe_point(ts(1));
        let renewed = pd.global_gc_barrier("native_br").unwrap();
        assert_eq!(renewed.0, ts(2));
        assert!(renewed.1.unwrap() >= initial_barrier.1.unwrap() + Duration::from_secs(1));
        assert_eq!(runner.min_protected_ts, Some(ts(2)));
        assert!(NATIVE_BR_BACKUP_ERROR.get() > errors);

        runner.try_update_service_safe_point(ts(3));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(3));
        assert_eq!(runner.min_protected_ts, None);

        pd.advance_global_gc_barrier_clock(Duration::from_secs(12 * 60 * 60 + 1));
        let errors = NATIVE_BR_BACKUP_ERROR.get();
        runner.try_update_service_safe_point(ts(5));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(6));
        assert_eq!(runner.min_protected_ts, Some(ts(6)));
        assert!(NATIVE_BR_BACKUP_ERROR.get() > errors);

        runner.try_update_service_safe_point(ts(7));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(7));
        assert_eq!(runner.min_protected_ts, None);
    }

    #[test]
    fn test_periodic_backup_defers_batch_until_backup_ts_reaches_pinned_barrier() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_tso_window_floor(Some(ts(5)));
        pd.set_group_tso(0, ts(2));
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        assert_eq!(runner.min_protected_ts, Some(ts(5)));

        // Repeated ticks while backup_ts < B keep a single deferred periodic request
        // without creating a batch.
        runner.on_timeout();
        runner.on_timeout();
        assert_eq!(runner.pending_reqs.len(), 1);
        assert!(runner.pending_batches.is_empty());

        // Once backup_ts catches up to B, gather_batch creates a batch immediately.
        pd.set_group_tso(0, ts(5));
        runner.gather_batch();
        assert!(runner.pending_reqs.is_empty());
        assert_eq!(runner.pending_batches.len(), 1);
        assert_eq!(runner.pending_batches[0].backup_ts, ts(5));

        runner.try_update_service_safe_point(ts(5));
        assert_eq!(runner.min_protected_ts, None);
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(5));
    }

    #[test]
    fn test_delayed_batch_behind_repinned_barrier_is_requeued_before_capture() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_tso_window_floor(Some(ts(2)));
        pd.set_group_tso(0, ts(2));
        let config = BackupConfig {
            backup_delay: ReadableDuration::secs(5),
            ..Default::default()
        };
        let mut runner = BackupRunner::new(
            config,
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        assert_eq!(runner.min_protected_ts, Some(ts(2)));

        // Gather a delayed batch at ts(2) containing both periodic and instant
        // requests.
        let (cb, rx) = paired_callback();
        runner
            .pending_reqs
            .push(BackupRequest::new_periodic_backup());
        runner.handle_instant_backup(cb);
        runner.gather_batch();
        assert_eq!(runner.pending_batches.len(), 1);
        let queued = runner.pending_batches.pop().unwrap();
        assert_eq!(queued.backup_ts, ts(2));

        // Simulate an older batch encountering an expired barrier and re-pinning at
        // ts(5).
        pd.advance_global_gc_barrier_clock(Duration::from_secs(12 * 60 * 60 + 1));
        pd.set_tso_window_floor(Some(ts(5)));
        runner.try_update_service_safe_point(ts(1));
        assert_eq!(runner.min_protected_ts, Some(ts(5)));

        // Dispatching the stale delayed batch must not run store capture; it fails the
        // instant callback with a retriable error and requeues one periodic request.
        runner.do_lightweight_backup(queued);
        assert_eq!(runner.last_backup_ts, 0);
        let err = rx.recv().unwrap().unwrap_err();
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(
            err.to_string().contains("behind pinned global gc barrier"),
            "unexpected error: {}",
            err
        );
        assert_eq!(runner.pending_reqs.len(), 1);
        assert!(runner.pending_reqs[0].cb.is_none());

        // Once backup_ts catches up to ts(5), gather_batch creates a fresh protected
        // batch.
        pd.set_group_tso(0, ts(5));
        runner.gather_batch();
        assert!(runner.pending_reqs.is_empty());
        assert_eq!(runner.pending_batches.len(), 1);
        assert_eq!(runner.pending_batches[0].backup_ts, ts(5));
    }

    #[test]
    fn test_instant_backup_respects_timeout_while_barrier_is_ahead() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_tso_window_floor(Some(ts(5)));
        pd.set_group_tso(0, ts(2));

        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        let (cb, rx) = paired_callback();
        runner
            .pending_reqs
            .push(BackupRequest::new_periodic_backup());
        runner.handle_instant_backup(cb);
        runner.gather_batch();
        let err = rx.recv().unwrap().unwrap_err();
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert_eq!(runner.pending_reqs.len(), 1);
        assert!(runner.pending_reqs[0].cb.is_none());

        // Verify instant_backup_with_retry observes the timeout rather than blocking
        // indefinitely while backup_ts remains behind the pinned barrier.
        let mut worker = BackupWorker::new(
            BackupConfig::default(),
            pd,
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let start = Instant::now();
        let res = rt.block_on(worker.instant_backup_with_retry(Duration::from_millis(1200)));
        let elapsed = start.saturating_elapsed();
        worker.stop();
        let err = res.unwrap_err();
        assert!(BackupWorker::is_err_retryable(&err));
        assert!(
            err.to_string().contains("behind pinned global gc barrier"),
            "unexpected error: {}",
            err
        );
        assert!(
            elapsed < Duration::from_secs(4),
            "instant_backup_with_retry exceeded bounded timeout: {:?}",
            elapsed
        );
    }

    #[test]
    fn test_instant_backup_without_periodic_backup_leaves_shared_barrier_alone() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let first_ts = TimeStamp::compose(1_000, 0).into_inner();
        pd.set_tso_window_floor(Some(first_ts));
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::ZERO,
            Duration::from_secs(1),
        );
        runner.init();
        assert!(pd.global_gc_barrier("native_br").is_none());

        let backup_ts = TimeStamp::compose(2_000, 0).into_inner();
        let path = backup::backup_file_full_path("test".to_owned(), String::new(), Some(backup_ts));
        let batch = BackupBatch {
            reqs: vec![],
            backup_ts,
            backup_time: Instant::now(),
        };
        runner.handle_backup_result(backup_ts, Ok((path, ClusterBackupMeta::default())), batch);
        assert_eq!(runner.last_backup_ts, backup_ts);
        assert!(pd.global_gc_barrier("native_br").is_none());
        assert!(
            pd.get_gc_service_safe_points()
                .iter()
                .all(|point| point.service != "native_br")
        );
    }
}
