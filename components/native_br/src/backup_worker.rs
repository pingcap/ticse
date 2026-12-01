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

use futures::{
    future::{Either, select},
    pin_mut,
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
        BackupConfig, BackupType, IncrementalBackupFile, Result, SharedResult, update_gc_barrier,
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
        loop {
            let remaining = timeout.saturating_sub(start_time.saturating_elapsed());
            if remaining.is_zero() {
                break;
            }

            let wait = sleep_async(remaining);
            let attempt = self.instant_backup();
            pin_mut!(wait, attempt);
            let Either::Right((res, _)) = select(wait, attempt).await else {
                break;
            };
            match res {
                Ok(res) => return Ok(res),
                Err(e) if Self::is_err_retryable(&e) => last_err = Some(e),
                Err(e) => return Err(e),
            }

            let remaining = timeout.saturating_sub(start_time.saturating_elapsed());
            if remaining.is_zero() {
                break;
            }
            sleep_async(Duration::from_millis(500).min(remaining)).await;
        }
        Err(last_err.unwrap_or_else(|| Error::BackupError("instant backup timed out".to_owned())))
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

enum SafePointUpdateOutcome {
    Updated,
    ToleratedUncertain,
    RejectedUnsafe(Error),
    FailedUncertain(Error),
}

struct BackupRunner {
    config: BackupConfig,
    pd_client: Arc<dyn PdClient>,
    periodic_backup_interval: Duration,
    batch_interval: Duration,

    last_backup_time: Instant, // The `backup_time` of last batch.
    last_backup_ts: u64,       // The `backup_ts` of last successful backup.
    pinned_barrier_ts: Option<u64>,
    // Earliest PITR timestamp still protected across pins and explicit advances.
    chain_safe_ts_floor: Option<u64>,
    // Start of the last acknowledged RPC, a conservative bound for the TTL.
    barrier_renewed_at: Option<Instant>,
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
            pinned_barrier_ts: None,
            chain_safe_ts_floor: None,
            barrier_renewed_at: None,
            last_backup_meta: None,
            pd_meta_provider,
            pending_reqs: vec![],
            pending_batches: vec![],
            stop: false,
        }
    }

    fn init(&mut self) {
        if self.periodic_backup_enabled() {
            let started_at = Instant::now_coarse();
            match backup::init_gc_barrier(self.pd_client.as_ref()) {
                Ok(safe_point) => {
                    self.pinned_barrier_ts = Some(safe_point);
                    self.record_barrier_pin(safe_point, started_at);
                    info!("backup worker: init service safe point: {}", safe_point);
                }
                Err(e) => {
                    self.barrier_renewed_at = None;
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
        if let Err(err) = self.pin_barrier_if_needed() {
            self.fail_reqs_for_barrier(reqs, err);
            return;
        }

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
        if let Some(min_ts) = self.pinned_barrier_ts {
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
        let err = Error::BackupError(format!(
            "backup_ts {backup_ts} is behind pinned global gc barrier {min_ts}"
        ));
        self.fail_reqs_for_barrier(reqs, err);
    }

    fn fail_reqs_for_barrier(&mut self, reqs: Vec<BackupRequest>, err: Error) {
        let err = SharedError::from(err);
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
        // A queued batch may outlive the barrier that protected its timestamp.
        if let Err(err) = self.pin_barrier_if_needed() {
            self.fail_reqs_for_barrier(batch.reqs, err);
            return;
        }
        let backup_ts = batch.backup_ts;
        if let Some(min_ts) = self.pinned_barrier_ts {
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
        let res = backup::backup_cluster_with_ts_and_floor(
            self.config.clone(),
            BackupType::Lightweight,
            "".to_string(),
            self.pd_client.as_ref(),
            backup_ts,
            self.last_backup_meta.clone(),
            self.pd_meta_provider.as_deref(),
            self.chain_safe_ts_floor,
            self.barrier_renewed_at
                .map(|at| at + backup::BACKUP_GC_BARRIER_TTL),
        );
        if let Some(backup_path) = self.handle_backup_result(backup_ts, res, batch) {
            backup::remove_unprotected_backup_meta(self.config.dfs.clone(), backup_path);
        }
    }

    fn handle_backup_result(
        &mut self,
        backup_ts: u64,
        res: Result<(String, ClusterBackupMeta)>,
        batch: BackupBatch,
    ) -> Option<String> {
        match res {
            Ok((backup_path, backup_meta)) => {
                let periodic_backup_enabled = self.periodic_backup_enabled();
                if periodic_backup_enabled {
                    match self.try_update_gc_barrier(backup_ts) {
                        SafePointUpdateOutcome::Updated
                        | SafePointUpdateOutcome::ToleratedUncertain => {}
                        SafePointUpdateOutcome::RejectedUnsafe(err) => {
                            self.fail_reqs_for_barrier(batch.reqs, err);
                            return Some(backup_path);
                        }
                        SafePointUpdateOutcome::FailedUncertain(err) => {
                            // PD may already depend on the durable metadata.
                            self.fail_reqs_for_barrier(batch.reqs, err);
                            return None;
                        }
                    }
                }
                info!("backup succeeded"; "path" => ?backup_path, "meta" => %backup_meta);
                if periodic_backup_enabled {
                    self.last_backup_meta = Some(backup_meta);
                }
                self.last_backup_ts = backup_ts;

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
                // An expired lease triggers a fresh pin before the next batch.
                NATIVE_BR_BACKUP_ERROR.inc();
                let err = SharedError::from(err);
                for req in batch.reqs {
                    req.cb(Err(err.clone()));
                }
            }
        }
        None
    }

    fn try_update_gc_barrier(&mut self, backup_ts: u64) -> SafePointUpdateOutcome {
        let pd_client = self.pd_client.as_ref();
        let started_at = Instant::now_coarse();
        match update_gc_barrier(pd_client, backup_ts) {
            Ok(()) => {
                self.pinned_barrier_ts = None;
                self.barrier_renewed_at = Some(started_at);
                self.raise_chain_safe_ts_floor(backup_ts);
                SafePointUpdateOutcome::Updated
            }
            Err(err) if backup::is_unsafe_backup_ts(&err) => {
                error!("backup worker: backup_ts is behind global gc barrier floor, re-pinning";
                    "backup_ts" => backup_ts, "err" => %err);
                NATIVE_BR_BACKUP_ERROR.inc();
                let repin_started_at = Instant::now_coarse();
                match backup::init_gc_barrier(pd_client) {
                    Ok(new_ts) => {
                        self.pinned_barrier_ts = Some(new_ts);
                        self.record_barrier_pin(new_ts, repin_started_at);
                    }
                    Err(repin_err) => {
                        error!("backup worker: failed to re-pin global gc barrier"; "err" => ?repin_err);
                        self.barrier_renewed_at = None;
                    }
                }
                SafePointUpdateOutcome::RejectedUnsafe(err)
            }
            Err(err) => {
                error!("backup worker: update safepoint failed"; "err" => ?err);
                NATIVE_BR_BACKUP_ERROR.inc();
                // PD may have applied the explicit advance before losing its reply.
                self.raise_chain_safe_ts_floor(backup_ts);
                // Tolerate an uncertain update while the previous pin is still valid.
                if self
                    .barrier_renewed_at
                    .is_some_and(|at| at.saturating_elapsed() < backup::BACKUP_GC_BARRIER_TTL)
                {
                    SafePointUpdateOutcome::ToleratedUncertain
                } else {
                    self.barrier_renewed_at = None;
                    SafePointUpdateOutcome::FailedUncertain(err)
                }
            }
        }
    }

    fn needs_barrier_pin(&self) -> bool {
        self.periodic_backup_enabled()
            && self
                .barrier_renewed_at
                .is_none_or(|at| at.saturating_elapsed() >= backup::BACKUP_GC_BARRIER_TTL / 2)
    }

    fn pin_barrier_if_needed(&mut self) -> Result<()> {
        if self.needs_barrier_pin() {
            let started_at = Instant::now_coarse();
            let safe_point =
                backup::init_gc_barrier(self.pd_client.as_ref()).inspect_err(|err| {
                    error!("backup worker: failed to pin global gc barrier"; "err" => ?err);
                    NATIVE_BR_BACKUP_ERROR.inc();
                })?;
            self.record_barrier_pin(safe_point, started_at);
            self.pinned_barrier_ts = Some(
                self.pinned_barrier_ts
                    .map_or(safe_point, |prev| prev.max(safe_point)),
            );
        }
        Ok(())
    }

    fn record_barrier_pin(&mut self, safe_point: u64, started_at: Instant) {
        self.barrier_renewed_at = Some(started_at);
        self.raise_chain_safe_ts_floor(safe_point);
    }

    fn raise_chain_safe_ts_floor(&mut self, safe_point: u64) {
        self.chain_safe_ts_floor = Some(
            self.chain_safe_ts_floor
                .map_or(safe_point, |prev| prev.max(safe_point)),
        );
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
    use kvengine::dfs::new_dfs_from_config;
    use protobuf::Message;
    use test_cloud_server::oss::prepare_dfs;
    use test_pd_client::TestPdClient;
    use txn_types::TimeStamp;

    use super::*;
    use crate::pd_meta::PdMetaSnapshot;

    #[test]
    fn test_periodic_backup_uses_advanced_barrier_for_next_manifest() {
        struct EmptyPdMeta;

        impl PdMetaProvider for EmptyPdMeta {
            fn snapshot(&self, _: Duration) -> Result<PdMetaSnapshot> {
                Ok(PdMetaSnapshot {
                    revision: 1,
                    kvs: Default::default(),
                })
            }
        }

        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_gc_safe_point(ts(80)).unwrap();
        pd.set_tso_window_floor(Some(ts(100)));
        let (_dir, mut oss, dfs_config) = prepare_dfs("periodic-barrier-floor");
        let dfs = new_dfs_from_config(dfs_config.clone());
        let config = BackupConfig {
            dfs: dfs_config,
            ..Default::default()
        };
        let mut runner =
            BackupRunner::new(config, pd.clone(), MIN_BACKUP_INTERVAL, MIN_BATCH_INTERVAL);
        runner.pd_meta_provider = Some(Arc::new(EmptyPdMeta));
        runner.init();
        assert_eq!(runner.chain_safe_ts_floor, Some(ts(100)));

        for (backup_ts, safe_ts) in [(ts(200), ts(100)), (ts(300), ts(200))] {
            pd.set_group_tso(0, backup_ts);
            runner
                .pending_reqs
                .push(BackupRequest::new_periodic_backup());
            runner.handle_pending_backups();

            assert_eq!(runner.chain_safe_ts_floor, Some(backup_ts));
            assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, backup_ts);
            let path =
                IncrementalBackupFile::from_backup_ts(backup_ts).full_path(&dfs.get_prefix());
            let bytes = dfs
                .get_runtime()
                .block_on(dfs.get_object(path.clone(), path, Default::default()))
                .unwrap();
            let mut meta = ClusterBackupMeta::new();
            meta.merge_from_bytes(&bytes).unwrap();
            assert_eq!(meta.safe_ts, safe_ts);
        }
        assert_eq!(
            futures::executor::block_on(pd.get_gc_safe_point()).unwrap(),
            ts(80)
        );
        oss.shutdown();
    }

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
        assert_eq!(runner.pinned_barrier_ts, Some(ts(2)));
        assert_eq!(runner.chain_safe_ts_floor, Some(ts(2)));

        pd.advance_global_gc_barrier_clock(Duration::from_secs(1));
        pd.set_tso_window_floor(Some(ts(6)));
        let errors = NATIVE_BR_BACKUP_ERROR.get();
        assert!(matches!(
            runner.try_update_gc_barrier(ts(1)),
            SafePointUpdateOutcome::RejectedUnsafe(_)
        ));
        let renewed = pd.global_gc_barrier("native_br").unwrap();
        assert_eq!(renewed.0, ts(2));
        assert!(renewed.1.unwrap() >= initial_barrier.1.unwrap() + Duration::from_secs(1));
        assert_eq!(runner.pinned_barrier_ts, Some(ts(2)));
        assert!(NATIVE_BR_BACKUP_ERROR.get() > errors);

        assert!(matches!(
            runner.try_update_gc_barrier(ts(3)),
            SafePointUpdateOutcome::Updated
        ));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(3));
        assert_eq!(runner.pinned_barrier_ts, None);
        assert_eq!(runner.chain_safe_ts_floor, Some(ts(3)));

        pd.advance_global_gc_barrier_clock(Duration::from_secs(12 * 60 * 60 + 1));
        let errors = NATIVE_BR_BACKUP_ERROR.get();
        assert!(matches!(
            runner.try_update_gc_barrier(ts(5)),
            SafePointUpdateOutcome::RejectedUnsafe(_)
        ));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(6));
        assert_eq!(runner.pinned_barrier_ts, Some(ts(6)));
        assert_eq!(runner.chain_safe_ts_floor, Some(ts(6)));
        assert!(NATIVE_BR_BACKUP_ERROR.get() > errors);

        assert!(matches!(
            runner.try_update_gc_barrier(ts(7)),
            SafePointUpdateOutcome::Updated
        ));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(7));
        assert_eq!(runner.pinned_barrier_ts, None);
        assert_eq!(runner.chain_safe_ts_floor, Some(ts(7)));

        // A lower PD pin after expiry cannot widen the advertised PITR window.
        runner.barrier_renewed_at = Some(Instant::now_coarse() - backup::BACKUP_GC_BARRIER_TTL);
        pd.advance_global_gc_barrier_clock(backup::BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(Some(ts(4)));
        runner.pin_barrier_if_needed().unwrap();
        assert_eq!(runner.pinned_barrier_ts, Some(ts(4)));
        assert_eq!(runner.chain_safe_ts_floor, Some(ts(7)));
    }

    #[test]
    fn test_periodic_backup_retries_failed_startup_pin_before_gathering() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.set_tso_window_floor(None);
        let low_ts = TimeStamp::compose(2_000, 0).into_inner();
        let floor = TimeStamp::compose(5_000, 0).into_inner();
        pd.set_group_tso(0, low_ts);
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        assert!(runner.barrier_renewed_at.is_none());
        assert!(runner.pinned_barrier_ts.is_none());

        // Another pin failure fails instant requests and deduplicates periodic work.
        runner.pending_reqs.extend([
            BackupRequest::new_periodic_backup(),
            BackupRequest::new_periodic_backup(),
        ]);
        let (cb, rx) = paired_callback();
        runner.handle_instant_backup(cb);
        runner.gather_batch();
        let err = rx.recv().unwrap().unwrap_err();
        assert!(err.to_string().contains("missing persisted TSO window"));
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(runner.pending_batches.is_empty());
        assert!(runner.barrier_renewed_at.is_none());
        assert_eq!(runner.pending_reqs.len(), 1);
        assert!(runner.pending_reqs[0].cb.is_none());

        pd.set_tso_window_floor(Some(floor));
        runner.gather_batch();
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, floor);
        assert_eq!(runner.pinned_barrier_ts, Some(floor));
        assert!(runner.barrier_renewed_at.is_some());
        assert!(runner.pending_batches.is_empty());
        assert_eq!(runner.pending_reqs.len(), 1);

        pd.set_group_tso(0, floor);
        runner.gather_batch();
        assert_eq!(runner.pending_batches[0].backup_ts, floor);
        assert!(runner.pending_reqs.is_empty());
    }

    #[test]
    fn test_periodic_backup_repins_aged_barrier_before_gathering() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let old_ts = TimeStamp::compose(2_000, 0).into_inner();
        let new_floor = TimeStamp::compose(5_000, 0).into_inner();
        pd.set_tso_window_floor(Some(old_ts));
        pd.set_group_tso(0, old_ts);
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        assert!(matches!(
            runner.try_update_gc_barrier(old_ts),
            SafePointUpdateOutcome::Updated
        ));
        assert!(runner.pinned_barrier_ts.is_none());

        let aged = Instant::now_coarse() - (backup::BACKUP_GC_BARRIER_TTL / 2);
        runner.barrier_renewed_at = Some(aged);
        pd.advance_global_gc_barrier_clock(backup::BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(Some(new_floor));
        runner
            .pending_reqs
            .push(BackupRequest::new_periodic_backup());
        runner.gather_batch();

        assert!(runner.barrier_renewed_at.unwrap() > aged);
        assert_eq!(runner.pinned_barrier_ts, Some(new_floor));
        assert_eq!(runner.chain_safe_ts_floor, Some(new_floor));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, new_floor);
        assert!(runner.pending_batches.is_empty());
        assert_eq!(runner.pending_reqs.len(), 1);
    }

    #[test]
    fn test_unsafe_backup_result_preserves_previous_backup_and_retries_periodic_request() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let previous_ts = TimeStamp::compose(2_000, 0).into_inner();
        let backup_ts = TimeStamp::compose(3_000, 0).into_inner();
        let new_floor = TimeStamp::compose(5_000, 0).into_inner();
        pd.set_tso_window_floor(Some(previous_ts));
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        assert!(matches!(
            runner.try_update_gc_barrier(previous_ts),
            SafePointUpdateOutcome::Updated
        ));
        runner.last_backup_ts = previous_ts;
        let previous_meta = ClusterBackupMeta {
            backup_ts: previous_ts,
            ..Default::default()
        };
        runner.last_backup_meta = Some(previous_meta.clone());
        pd.advance_global_gc_barrier_clock(backup::BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(Some(new_floor));

        let (cb, rx) = paired_callback();
        let path = backup::backup_file_full_path("test".to_owned(), String::new(), Some(backup_ts));
        let meta = ClusterBackupMeta {
            backup_ts,
            ..Default::default()
        };
        let batch = BackupBatch {
            reqs: vec![BackupRequest::new_periodic_backup(), BackupRequest::new(cb)],
            backup_ts,
            backup_time: Instant::now(),
        };
        assert_eq!(
            runner.handle_backup_result(backup_ts, Ok((path.clone(), meta)), batch),
            Some(path)
        );

        assert_eq!(runner.last_backup_ts, previous_ts);
        assert_eq!(runner.last_backup_meta.as_ref(), Some(&previous_meta));
        assert!(runner.barrier_renewed_at.is_some());
        assert_eq!(runner.pinned_barrier_ts, Some(new_floor));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, new_floor);
        let err = rx.recv().unwrap().unwrap_err();
        assert!(matches!(
            err.inner(),
            Error::PdError(pd_client::Error::UnsafeGlobalGcBarrier { requested, .. })
                if requested.into_inner() == backup_ts
        ));
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert_eq!(runner.pending_reqs.len(), 1);
        assert!(runner.pending_reqs[0].cb.is_none());
    }

    #[test]
    fn test_worker_keeps_metadata_on_retry_exhaustion_with_or_without_live_barrier() {
        struct ExhaustedUpdatePd(TestPdClient);

        impl security::GetSecurityManager for ExhaustedUpdatePd {}

        impl PdClient for ExhaustedUpdatePd {
            fn set_global_gc_barrier(
                &self,
                id: String,
                ts: TimeStamp,
                ttl: Duration,
            ) -> pd_client::PdFuture<TimeStamp> {
                let update = self.0.set_global_gc_barrier(id, ts, ttl);
                if ts.is_zero() {
                    update
                } else {
                    Box::pin(async move {
                        // PD applied the update, but the client never received the reply.
                        update.await?;
                        Err(pd_client::Error::Other(
                            "request retry exceeds limit".into(),
                        ))
                    })
                }
            }
        }

        let pd = TestPdClient::new(1, false);
        pd.set_bootstrap(true);
        let ts = |seconds: u64| TimeStamp::compose(seconds * 1000, 0).into_inner();
        pd.set_tso_window_floor(Some(ts(100)));
        let pd = Arc::new(ExhaustedUpdatePd(pd));
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        );
        runner.init();
        // Age the confirmed pin so a mistaken refresh is visible on the coarse clock.
        let pinned_at = runner.barrier_renewed_at.unwrap() - Duration::from_secs(1);
        runner.barrier_renewed_at = Some(pinned_at);
        let handle = |runner: &mut BackupRunner, backup_ts| {
            let (cb, rx) = paired_callback();
            let path =
                backup::backup_file_full_path("test".to_owned(), String::new(), Some(backup_ts));
            let meta = ClusterBackupMeta {
                backup_ts,
                ..Default::default()
            };
            let batch = BackupBatch {
                reqs: vec![BackupRequest::new(cb)],
                backup_ts,
                backup_time: Instant::now(),
            };
            assert_eq!(
                runner.handle_backup_result(backup_ts, Ok((path, meta)), batch),
                None
            );
            rx.recv().unwrap()
        };
        let first_ts = ts(200);
        assert_eq!(handle(&mut runner, first_ts).unwrap().backup_ts, first_ts);
        assert_eq!(pd.0.global_gc_barrier("native_br").unwrap().0, first_ts);
        assert_eq!(runner.barrier_renewed_at, Some(pinned_at));
        assert_eq!(runner.pinned_barrier_ts, Some(ts(100)));
        assert_eq!(runner.chain_safe_ts_floor, Some(first_ts));
        assert_eq!(runner.last_backup_ts, first_ts);
        assert_eq!(
            runner.last_backup_meta.as_ref().unwrap().backup_ts,
            first_ts
        );

        runner.barrier_renewed_at = Some(pinned_at - backup::BACKUP_GC_BARRIER_TTL);
        let previous_meta = runner.last_backup_meta.clone();
        let second_ts = ts(300);
        let err = handle(&mut runner, second_ts).unwrap_err();
        assert!(matches!(
            err.inner(),
            Error::PdError(pd_client::Error::Other(message))
                if message.to_string() == "request retry exceeds limit"
        ));
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert_eq!(pd.0.global_gc_barrier("native_br").unwrap().0, second_ts);
        assert!(runner.barrier_renewed_at.is_none());
        assert_eq!(runner.chain_safe_ts_floor, Some(second_ts));
        assert_eq!(runner.last_backup_ts, first_ts);
        assert_eq!(runner.last_backup_meta, previous_meta);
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
        assert_eq!(runner.pinned_barrier_ts, Some(ts(5)));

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

        assert!(matches!(
            runner.try_update_gc_barrier(ts(5)),
            SafePointUpdateOutcome::Updated
        ));
        assert_eq!(runner.pinned_barrier_ts, None);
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
        assert_eq!(runner.pinned_barrier_ts, Some(ts(2)));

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

        // Let the barrier expire while the batch waits to be dispatched.
        runner.barrier_renewed_at = Some(Instant::now_coarse() - backup::BACKUP_GC_BARRIER_TTL);
        pd.advance_global_gc_barrier_clock(backup::BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(Some(ts(5)));

        // Dispatching the stale delayed batch must not run store capture; it fails the
        // instant callback with a retriable error and requeues one periodic request.
        runner.do_lightweight_backup(queued);
        assert_eq!(runner.pinned_barrier_ts, Some(ts(5)));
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
            elapsed < Duration::from_millis(1450),
            "instant_backup_with_retry exceeded bounded timeout: {:?}",
            elapsed
        );
    }

    #[test]
    fn test_instant_backup_times_out_waiting_for_callback() {
        // Keep the callback queued without starting the worker.
        let worker = LazyWorker::new("stalled-backup-worker");
        let scheduler = worker.scheduler();
        let worker = BackupWorker { worker, scheduler };
        let start = Instant::now();
        let err = futures::executor::block_on(async {
            let backup = worker.instant_backup_with_retry(Duration::from_millis(100));
            let watchdog = sleep_async(Duration::from_secs(1));
            pin_mut!(backup, watchdog);
            let Either::Left((result, _)) = select(backup, watchdog).await else {
                panic!("instant backup kept waiting for its callback");
            };
            result.unwrap_err()
        });
        let elapsed = start.saturating_elapsed();
        assert!(
            matches!(err, Error::BackupError(message) if message == "instant backup timed out")
        );
        assert!(elapsed < Duration::from_millis(500), "elapsed: {elapsed:?}");
    }

    #[test]
    fn test_instant_backup_with_zero_timeout() {
        let worker = LazyWorker::new("unused-backup-worker");
        let scheduler = worker.scheduler();
        let worker = BackupWorker { worker, scheduler };
        let err = futures::executor::block_on(worker.instant_backup_with_retry(Duration::ZERO))
            .unwrap_err();
        assert!(
            matches!(err, Error::BackupError(message) if message == "instant backup timed out")
        );
    }

    #[test]
    fn test_instant_backup_without_periodic_backup_leaves_shared_barrier_alone() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let first_ts = TimeStamp::compose(1_000, 0).into_inner();
        pd.set_tso_window_floor(Some(first_ts));
        let (cb, rx) = paired_callback();
        let mut runner = BackupRunner::new(
            BackupConfig::default(),
            pd.clone(),
            Duration::ZERO,
            Duration::from_secs(1),
        );
        runner.init();
        assert!(pd.global_gc_barrier("native_br").is_none());

        let backup_ts = TimeStamp::compose(2_000, 0).into_inner();
        pd.set_group_tso(0, backup_ts);
        runner.handle_instant_backup(cb);
        runner.gather_batch();
        let batch = runner.pending_batches.pop().unwrap();
        assert_eq!(batch.backup_ts, backup_ts);
        assert!(pd.global_gc_barrier("native_br").is_none());
        let path = backup::backup_file_full_path("test".to_owned(), String::new(), Some(backup_ts));
        assert!(
            runner
                .handle_backup_result(backup_ts, Ok((path, ClusterBackupMeta::default())), batch)
                .is_none()
        );
        assert_eq!(rx.recv().unwrap().unwrap().backup_ts, backup_ts);
        assert_eq!(runner.last_backup_ts, backup_ts);
        assert!(runner.barrier_renewed_at.is_none());
        assert!(runner.chain_safe_ts_floor.is_none());
        assert!(pd.global_gc_barrier("native_br").is_none());
        assert!(
            pd.get_gc_service_safe_points()
                .iter()
                .all(|point| point.service != "native_br")
        );
    }
}
