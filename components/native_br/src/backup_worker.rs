// Copyright 2023 PingCAP, Inc.

use std::{
    cmp,
    collections::{HashSet, VecDeque},
    fmt, mem,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use pd_client::PdClient;
use rfenginepb::ClusterBackupMeta;
use tikv_util::{
    config::ReadableDuration,
    error,
    future::{paired_future_callback, poll_future_notify},
    info,
    mpsc::paired_callback,
    retry::sleep_async,
    sys::thread::StdThreadBuildWrapper,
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
    pub safe_ts: u64,
}

type InstantBackupCallback = Box<dyn FnOnce(SharedResult<Arc<InstantBackupResult>>) + Send>;
type SlowBackupCallback = Box<dyn FnOnce(Result<String>) + Send>;

enum BackupTask {
    InstantBackup {
        cb: InstantBackupCallback,
    },
    SlowBackup {
        config: BackupConfig,
        cb: SlowBackupCallback,
    },
    RetrySlowBackup,
    SlowBackupFinished {
        request: SlowBackupRequest,
        backup_ts: u64,
        backup_name: String,
        result: Result<String>,
    },
    Stop {
        cb: Box<dyn FnOnce(()) + Send>,
    },
}

impl fmt::Display for BackupTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BackupTask::InstantBackup { .. } => write!(f, "instant backup"),
            BackupTask::SlowBackup { .. } => write!(f, "slow backup"),
            BackupTask::RetrySlowBackup => write!(f, "retry slow backup"),
            BackupTask::SlowBackupFinished { .. } => write!(f, "slow backup finished"),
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
        let runner = BackupRunner::new(
            config,
            pd_client,
            periodic_backup_interval,
            batch_interval,
            scheduler.clone(),
        );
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

    /// Runs a slow backup outside the backup runner after reserving its
    /// second-based file name on the runner's serialized queue.
    pub async fn slow_backup(&self, config: BackupConfig) -> Result<String> {
        let (cb, fut) = paired_future_callback();
        self.scheduler
            .schedule(BackupTask::SlowBackup { config, cb })
            .map_err(|_| Error::Stopped)?;
        fut.await.map_err(|_| Error::Dropped)?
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
    scheduler: Scheduler<BackupTask>,

    last_backup_time: Instant, // The `backup_time` of last batch.
    last_backup_ts: u64,       // The `backup_ts` of last successful backup.
    last_allocated_backup_name: Option<String>,
    reserved_backup_names: HashSet<String>,
    last_backup_meta: Option<ClusterBackupMeta>,
    pd_meta_provider: Option<Arc<dyn PdMetaProvider>>,

    pending_reqs: Vec<BackupRequest>,
    pending_batches: Vec<BackupBatch>,
    pending_slow_reqs: VecDeque<SlowBackupRequest>,
    gc_barrier: BackupGcBarrier,

    stop: bool,
}

impl BackupRunner {
    fn new(
        config: BackupConfig,
        pd_client: Arc<dyn PdClient>,
        periodic_backup_interval: Duration,
        batch_interval: Duration,
        scheduler: Scheduler<BackupTask>,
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
            scheduler,
            last_backup_time: Instant::now() - MIN_BACKUP_INTERVAL,
            last_backup_ts: 0,
            last_allocated_backup_name: None,
            reserved_backup_names: HashSet::new(),
            last_backup_meta: None,
            pd_meta_provider,
            pending_reqs: vec![],
            pending_batches: vec![],
            pending_slow_reqs: VecDeque::new(),
            gc_barrier: BackupGcBarrier::default(),
            stop: false,
        }
    }

    fn init(&self) {
        if self.periodic_backup_enabled() {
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
        backup::pin_service_safe_point(pd_client)
    }

    fn handle_instant_backup(&mut self, cb: InstantBackupCallback) {
        self.pending_reqs.push(BackupRequest::new(cb));
    }

    fn handle_stop(&mut self) {
        let err = SharedError::from(Error::Stopped);
        for req in self.pending_reqs.drain(..) {
            req.cb(Err(err.clone()));
        }
        for batch in mem::take(&mut self.pending_batches) {
            self.release_backup_name(&batch.backup_name);
            for req in batch.reqs {
                req.cb(Err(err.clone()));
            }
        }
        for request in mem::take(&mut self.pending_slow_reqs) {
            self.finish_slow_backup_request(request, None, Err(Error::Stopped));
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
        let Some(backup_name) = self.try_reserve_backup_name(backup_ts) else {
            warn!("backup worker: backup_ts conflict, retry"; "backup_ts" => backup_ts);
            self.pending_reqs.extend(reqs);
            return;
        };

        let batch = BackupBatch {
            reqs,
            backup_ts,
            backup_name,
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
        for mut batch in batches {
            if batch.backup_ts > last_batch.backup_ts {
                self.release_backup_name(&last_batch.backup_name);
                batch.reqs.extend(last_batch.reqs);
                last_batch = batch;
            } else {
                self.release_backup_name(&batch.backup_name);
                last_batch.reqs.extend(batch.reqs);
            }
        }
        Some(last_batch)
    }

    fn prepare_backup(&self) -> Result<u64 /* backup_ts */> {
        backup::get_backup_ts(self.pd_client.as_ref())
    }

    fn try_reserve_backup_name(&mut self, backup_ts: u64) -> Option<String> {
        let backup_name = IncrementalBackupFile::from_backup_ts(backup_ts)
            .name()
            .to_owned();
        if self.last_allocated_backup_name.as_deref() == Some(&backup_name)
            || !self.reserved_backup_names.insert(backup_name.clone())
        {
            return None;
        }
        self.last_allocated_backup_name = Some(backup_name.clone());
        Some(backup_name)
    }

    fn release_backup_name(&mut self, backup_name: &str) {
        let removed = self.reserved_backup_names.remove(backup_name);
        debug_assert!(removed, "unreserved backup name {backup_name}");
    }

    fn do_lightweight_backup(&mut self, batch: BackupBatch) {
        let backup_ts = batch.backup_ts;
        info!("backup worker: start backup";
            "backup_ts" => backup_ts, "backup_name" => &batch.backup_name);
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
        self.release_backup_name(&batch.backup_name);
        match res {
            Ok((backup_path, backup_meta)) => {
                info!("backup succeeded"; "path" => ?backup_path, "meta" => %backup_meta);
                self.last_backup_ts = cmp::max(self.last_backup_ts, backup_ts);
                let safe_ts = backup_meta.safe_ts;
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
                    safe_ts,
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

    fn handle_slow_backup(&mut self, mut request: SlowBackupRequest) {
        if let Err(err) = self.register_slow_backup_gc_blocker(&mut request) {
            request.finish(Err(err));
            return;
        }

        let backup_ts = match self.prepare_backup() {
            Ok(backup_ts) => backup_ts,
            Err(err) => {
                self.finish_slow_backup_request(request, None, Err(err));
                return;
            }
        };
        let Some(backup_name) = self.try_reserve_backup_name(backup_ts) else {
            info!("backup worker: slow backup name is already allocated, retry later";
                "backup_ts" => backup_ts);
            self.pending_slow_reqs.push_back(request);
            self.schedule_slow_backup_retry();
            return;
        };

        self.last_backup_time = Instant::now_coarse();
        self.spawn_slow_backup(request, backup_ts, backup_name);
    }

    fn schedule_slow_backup_retry(&self) {
        let scheduler = self.scheduler.clone();
        poll_future_notify(async move {
            sleep_async(MIN_BACKUP_INTERVAL).await;
            let _ = scheduler.schedule_force(BackupTask::RetrySlowBackup);
        });
    }

    fn spawn_slow_backup(
        &mut self,
        request: SlowBackupRequest,
        backup_ts: u64,
        backup_name: String,
    ) {
        let config = request.config.clone();
        let request_slot = Arc::new(Mutex::new(Some(request)));
        let thread_request_slot = request_slot.clone();
        let pd_client = self.pd_client.clone();
        let scheduler = self.scheduler.clone();
        let completion_backup_name = backup_name.clone();

        let spawn_result = thread::Builder::new()
            .name("slow-backup".to_owned())
            .spawn_wrapper(move || {
                let request = thread_request_slot.lock().unwrap().take().unwrap();
                let completion = SlowBackupCompletion::new(
                    scheduler,
                    request,
                    backup_ts,
                    completion_backup_name,
                );
                let result = backup::slow_backup_cluster_with_ts(
                    config,
                    String::new(),
                    pd_client.as_ref(),
                    backup_ts,
                    None,
                )
                .map(|(backup_path, _)| backup_path);
                completion.finish(result);
            });

        if let Err(err) = spawn_result {
            self.release_backup_name(&backup_name);
            let request = request_slot.lock().unwrap().take().unwrap();
            self.finish_slow_backup_request(
                request,
                None,
                Err(Error::BackupError(format!(
                    "failed to start slow backup thread: {err:?}"
                ))),
            );
        }
    }

    fn handle_slow_backup_finished(
        &mut self,
        request: SlowBackupRequest,
        backup_ts: u64,
        backup_name: String,
        result: Result<String>,
    ) {
        self.release_backup_name(&backup_name);
        let completed_backup_ts = result.as_ref().ok().map(|_| backup_ts);
        match &result {
            Ok(backup_path) => {
                self.last_backup_ts = cmp::max(self.last_backup_ts, backup_ts);
                NATIVE_BR_BACKUP_SUCCESS.inc();
                info!("backup worker: slow backup succeeded";
                    "backup_ts" => backup_ts,
                    "backup_name" => backup_name,
                    "path" => backup_path);
            }
            Err(err) => {
                NATIVE_BR_BACKUP_ERROR.inc();
                error!("backup worker: slow backup failed";
                    "backup_ts" => backup_ts,
                    "backup_name" => backup_name,
                    "err" => ?err);
            }
        }
        self.finish_slow_backup_request(request, completed_backup_ts, result);
    }

    fn register_slow_backup_gc_blocker(&mut self, request: &mut SlowBackupRequest) -> Result<()> {
        if request.blocks_gc_barrier {
            return Ok(());
        }
        backup::pin_service_safe_point(self.pd_client.as_ref())?;
        self.gc_barrier.add_slow_backup();
        request.blocks_gc_barrier = true;
        Ok(())
    }

    fn try_update_service_safe_point(&mut self, backup_ts: u64) {
        let Some(safe_point) = self.gc_barrier.request_update(backup_ts) else {
            info!("backup worker: defer gc barrier update for slow backup";
                "safe_point" => backup_ts,
                "slow_backup_blockers" => self.gc_barrier.slow_backup_blockers);
            return;
        };
        self.update_service_safe_point_now(safe_point);
    }

    fn finish_slow_backup_request(
        &mut self,
        mut request: SlowBackupRequest,
        completed_backup_ts: Option<u64>,
        result: Result<String>,
    ) {
        if request.blocks_gc_barrier {
            request.blocks_gc_barrier = false;
            if let Some(safe_point) = self.gc_barrier.finish_slow_backup(completed_backup_ts) {
                self.update_service_safe_point_now(safe_point);
            }
        }
        request.finish(result);
    }

    fn update_service_safe_point_now(&mut self, safe_point: u64) {
        if let Err(err) = update_service_safe_point(self.pd_client.as_ref(), safe_point) {
            error!("backup worker: update safepoint failed"; "err" => ?err);
            NATIVE_BR_BACKUP_ERROR.inc();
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
            BackupTask::SlowBackup { config, cb } => {
                let request = SlowBackupRequest::new(config, cb);
                if self.stop {
                    request.finish(Err(Error::Stopped));
                    return;
                }
                self.handle_slow_backup(request);
            }
            BackupTask::RetrySlowBackup => {
                let Some(request) = self.pending_slow_reqs.pop_front() else {
                    return;
                };
                if self.stop {
                    self.finish_slow_backup_request(request, None, Err(Error::Stopped));
                    return;
                }
                self.handle_slow_backup(request);
            }
            BackupTask::SlowBackupFinished {
                request,
                backup_ts,
                backup_name,
                result,
            } => {
                self.handle_slow_backup_finished(request, backup_ts, backup_name, result);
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
    backup_name: String,
    backup_time: Instant,
}

/// Returns a started slow backup to a live `BackupRunner`, including unwind
/// paths, so its file reservation and shared GC blocker are released.
struct SlowBackupCompletion {
    scheduler: Scheduler<BackupTask>,
    request: Option<SlowBackupRequest>,
    backup_ts: u64,
    backup_name: String,
    result: Option<Result<String>>,
}

impl SlowBackupCompletion {
    fn new(
        scheduler: Scheduler<BackupTask>,
        request: SlowBackupRequest,
        backup_ts: u64,
        backup_name: String,
    ) -> Self {
        Self {
            scheduler,
            request: Some(request),
            backup_ts,
            backup_name,
            result: None,
        }
    }

    fn finish(mut self, result: Result<String>) {
        self.result = Some(result);
    }
}

impl Drop for SlowBackupCompletion {
    fn drop(&mut self) {
        let Some(request) = self.request.take() else {
            return;
        };
        let task = BackupTask::SlowBackupFinished {
            request,
            backup_ts: self.backup_ts,
            backup_name: mem::take(&mut self.backup_name),
            result: self.result.take().unwrap_or(Err(Error::Dropped)),
        };
        if let Err(err) = self.scheduler.schedule_force(task) {
            let BackupTask::SlowBackupFinished {
                request, result, ..
            } = err.into_inner()
            else {
                unreachable!();
            };
            request.finish(result);
        }
    }
}

/// Coordinates this `BackupRunner`'s updates to the shared `native_br` GC
/// barrier.
///
/// Slow backups allocate their timestamps after registering a blocker. While
/// any blocker exists, successful backup timestamps are accumulated without
/// advancing the barrier. The final blocker releases the maximum accumulated
/// timestamp.
///
/// The deployment routes every cluster backup request to one designated cloud
/// worker and its single `BackupRunner`; other cloud-worker instances do not
/// accept backup requests for that cluster. This type intentionally relies on
/// that single-owner invariant and does not coordinate across processes. It
/// must be redesigned before routing backup requests to multiple workers.
#[derive(Default)]
struct BackupGcBarrier {
    slow_backup_blockers: usize,
    deferred_safe_point: Option<u64>,
}

impl BackupGcBarrier {
    fn add_slow_backup(&mut self) {
        self.slow_backup_blockers = self
            .slow_backup_blockers
            .checked_add(1)
            .expect("slow backup GC blocker count overflow");
    }

    fn request_update(&mut self, safe_point: u64) -> Option<u64> {
        if self.slow_backup_blockers == 0 {
            return Some(safe_point);
        }
        self.defer_update(safe_point);
        None
    }

    fn finish_slow_backup(&mut self, completed_backup_ts: Option<u64>) -> Option<u64> {
        if let Some(backup_ts) = completed_backup_ts {
            self.defer_update(backup_ts);
        }
        self.slow_backup_blockers = self
            .slow_backup_blockers
            .checked_sub(1)
            .expect("finishing slow backup without a GC blocker");
        if self.slow_backup_blockers == 0 {
            // Known issue: if the slow backup failed and periodic backup is
            // disabled, there may be no deferred safe point to publish, so the
            // pinned service safe point remains until its TTL expires. This
            // intentionally leaves time to retry the same snapshot. Periodic
            // backup is expected to be enabled in normal deployments.
            self.deferred_safe_point.take()
        } else {
            None
        }
    }

    fn defer_update(&mut self, safe_point: u64) {
        self.deferred_safe_point = Some(
            self.deferred_safe_point
                .map_or(safe_point, |current| cmp::max(current, safe_point)),
        );
    }
}

struct SlowBackupRequest {
    config: BackupConfig,
    blocks_gc_barrier: bool,
    cb: Option<SlowBackupCallback>,
}

impl SlowBackupRequest {
    fn new(config: BackupConfig, cb: SlowBackupCallback) -> Self {
        Self {
            config,
            blocks_gc_barrier: false,
            cb: Some(cb),
        }
    }

    fn finish(mut self, result: Result<String>) {
        if self.blocks_gc_barrier {
            warn!("slow backup completed after losing its BackupRunner GC barrier state");
        }
        if let Some(cb) = self.cb.take() {
            cb(result);
        }
    }
}

impl Drop for SlowBackupRequest {
    fn drop(&mut self) {
        if let Some(cb) = self.cb.take() {
            error!("backup worker: slow backup request dropped without callback");
            cb(Err(Error::Dropped));
        }
    }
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

    #[test]
    fn test_slow_backups_defer_shared_gc_barrier_update() {
        test_util::init_log_for_test();

        let pd_client = Arc::new(TestPdClient::new(1, false));
        pd_client.set_bootstrap(true);
        pd_client.set_gc_safe_point(1000).unwrap();
        let worker = LazyWorker::<BackupTask>::new("test-backup-gc-barrier");
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd_client.clone(),
            Duration::ZERO,
            MIN_BATCH_INTERVAL,
            worker.scheduler(),
        );

        let mut new_blocked_request = || {
            let mut request = SlowBackupRequest::new(BackupConfig::default(), Box::new(|_| {}));
            runner
                .register_slow_backup_gc_blocker(&mut request)
                .unwrap();
            request
        };
        let first = new_blocked_request();
        let second = new_blocked_request();
        runner.try_update_service_safe_point(3000);

        let native_br_safe_point = || {
            pd_client
                .get_gc_service_safe_points()
                .into_iter()
                .find(|safe_point| safe_point.service == "native_br")
                .unwrap()
                .safe_point
        };
        assert_eq!(native_br_safe_point(), 1000);

        runner.finish_slow_backup_request(first, Some(2000), Ok("first".to_owned()));
        assert_eq!(native_br_safe_point(), 1000);

        runner.finish_slow_backup_request(second, Some(2500), Ok("second".to_owned()));
        assert_eq!(native_br_safe_point(), 3000);
    }
}
