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
    deadline::Deadline,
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
    backup::{BackupConfig, IncrementalBackupFile, Result, SharedResult, update_gc_barrier},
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

/// Records the runner's local view of the shared pin, with
/// `Some(PinnedBarrier)` alone leaving the target write and lease validity
/// unverified.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PinnedBarrier {
    /// Acknowledged PD barrier, possibly with an unacknowledged explicit write.
    Confirmed {
        ts: u64,
        /// Start of the acknowledged RPC, a conservative bound for the TTL.
        renewed_at: Instant,
        pending_ts: Option<u64>,
    },
    /// No live confirmed lease. PD may still hold this unacknowledged explicit
    /// write.
    PendingAdvance { ts: u64 },
}

impl PinnedBarrier {
    fn confirmed(ts: u64, renewed_at: Instant) -> Self {
        Self::Confirmed {
            ts,
            renewed_at,
            pending_ts: None,
        }
    }

    fn pending_ts(self) -> Option<u64> {
        match self {
            Self::Confirmed { pending_ts, .. } => pending_ts,
            Self::PendingAdvance { ts } => Some(ts),
        }
    }

    fn is_live(self, now: Instant) -> bool {
        matches!(self, Self::Confirmed { renewed_at, .. }
            if now.saturating_duration_since(renewed_at) < backup::BACKUP_GC_BARRIER_TTL)
    }

    fn min_safe_ts(self) -> u64 {
        match self {
            Self::Confirmed { ts, pending_ts, .. } => pending_ts.map_or(ts, |p| ts.max(p)),
            Self::PendingAdvance { ts } => ts,
        }
    }

    fn deadline(self) -> Option<Deadline> {
        match self {
            Self::Confirmed { renewed_at, .. } => {
                Some(Deadline::new(renewed_at + backup::BACKUP_GC_BARRIER_TTL))
            }
            Self::PendingAdvance { .. } => None,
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
    pinned_barrier: Option<PinnedBarrier>,
    last_backup_meta: Option<ClusterBackupMeta>,
    pd_meta_provider: Option<Arc<dyn PdMetaProvider>>,

    pending_reqs: Vec<BackupRequest>,
    pending_batches: Vec<BackupBatch>,

    stop: bool,
    #[cfg(test)]
    barrier_clock: Option<Arc<std::sync::Mutex<Instant>>>,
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
            pinned_barrier: None,
            last_backup_meta: None,
            pd_meta_provider,
            pending_reqs: vec![],
            pending_batches: vec![],
            stop: false,
            #[cfg(test)]
            barrier_clock: None,
        }
    }

    fn init(&mut self) {
        if self.periodic_backup_enabled() {
            match self.init_pinned_barrier() {
                Ok(safe_point) => {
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
        if let Err(err) = self.ensure_pinned_barrier() {
            Self::fail_reqs(reqs, err);
            return;
        }

        let backup_ts = match self.prepare_backup() {
            Ok(backup_ts) => backup_ts,
            Err(err) => {
                error!("backup worker: prepare backup failed"; "err" => ?err);
                NATIVE_BR_BACKUP_ERROR.inc();
                Self::fail_reqs(reqs, err);
                return;
            }
        };
        if let Some(barrier) = self.pinned_barrier {
            let min_ts = barrier.min_safe_ts();
            if backup_ts < min_ts {
                info!(
                    "backup worker: backup_ts is behind pinned global gc barrier, skipping batch";
                    "backup_ts" => backup_ts,
                    "barrier_ts" => min_ts,
                );
                let err = Error::BackupError(format!(
                    "backup_ts {backup_ts} is behind pinned global gc barrier {min_ts}"
                ));
                Self::fail_reqs(reqs, err);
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

    fn fail_reqs(reqs: Vec<BackupRequest>, err: Error) {
        let err = SharedError::from(err);
        for req in reqs {
            req.cb(Err(err.clone()));
        }
    }

    fn do_lightweight_backup(&mut self, batch: BackupBatch) {
        // A queued batch may outlive the barrier that protected its timestamp.
        if let Err(err) = self.ensure_pinned_barrier() {
            Self::fail_reqs(batch.reqs, err);
            return;
        }
        let backup_ts = batch.backup_ts;
        if let Some(barrier) = self.pinned_barrier {
            let min_ts = barrier.min_safe_ts();
            if backup_ts < min_ts {
                warn!(
                    "backup worker: queued batch backup_ts is behind pinned global gc barrier, failing batch";
                    "backup_ts" => backup_ts,
                    "barrier_ts" => min_ts,
                );
                let err = Error::BackupError(format!(
                    "backup_ts {backup_ts} is behind pinned global gc barrier {min_ts}"
                ));
                Self::fail_reqs(batch.reqs, err);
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
        let res = backup::backup_cluster_with_ts_and_deadline(
            self.config.clone(),
            "".to_string(),
            self.pd_client.as_ref(),
            backup_ts,
            self.last_backup_meta.clone(),
            self.pd_meta_provider.as_deref(),
            self.pinned_barrier.and_then(PinnedBarrier::deadline),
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
                let periodic_backup_enabled = self.periodic_backup_enabled();
                if periodic_backup_enabled {
                    if let Err(err) = self.try_update_gc_barrier(backup_ts, &backup_path) {
                        Self::fail_reqs(batch.reqs, err);
                        return;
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
                NATIVE_BR_BACKUP_ERROR.inc();
                Self::fail_reqs(batch.reqs, err);
            }
        }
    }

    fn try_update_gc_barrier(&mut self, backup_ts: u64, backup_path: &str) -> Result<()> {
        let started_at = self.barrier_now();
        match update_gc_barrier(self.pd_client.as_ref(), backup_ts) {
            Ok(()) => {
                self.pinned_barrier = Some(PinnedBarrier::confirmed(backup_ts, started_at));
                Ok(())
            }
            Err(err) if backup::is_unsafe_backup_ts(&err) => {
                error!("backup worker: backup_ts is behind global gc barrier floor, re-pinning";
                    "path" => backup_path, "backup_ts" => backup_ts, "err" => %err);
                NATIVE_BR_BACKUP_ERROR.inc();
                // TODO: Use logical deletion with is_removed filtering in backup readers.
                // Physical delete_object is forbidden because tibr lacks delete privileges.
                if let Err(repin_err) = self.init_pinned_barrier() {
                    error!("backup worker: failed to re-pin global gc barrier"; "err" => ?repin_err);
                }
                Err(err)
            }
            Err(err) => {
                error!("backup worker: update safepoint failed";
                    "path" => backup_path, "backup_ts" => backup_ts, "err" => %err);
                NATIVE_BR_BACKUP_ERROR.inc();
                let pending_ts = self
                    .pinned_barrier
                    .and_then(PinnedBarrier::pending_ts)
                    .map_or(backup_ts, |ts| ts.max(backup_ts));
                // The previous lease bounds delivery. The uncertain write may have
                // started a newer lease on PD, so retain its target after expiry.
                if let Some(PinnedBarrier::Confirmed { ts, renewed_at, .. }) = self
                    .pinned_barrier
                    .filter(|barrier| barrier.is_live(self.barrier_now()))
                {
                    self.pinned_barrier = Some(PinnedBarrier::Confirmed {
                        ts,
                        renewed_at,
                        pending_ts: Some(pending_ts),
                    });
                    Ok(())
                } else {
                    self.pinned_barrier = Some(PinnedBarrier::PendingAdvance { ts: pending_ts });
                    Err(err)
                }
            }
        }
    }

    fn init_pinned_barrier(&mut self) -> Result<u64> {
        self.pinned_barrier = None;
        let started_at = self.barrier_now();
        let ts = backup::init_gc_barrier(self.pd_client.as_ref())?;
        self.pinned_barrier = Some(PinnedBarrier::confirmed(ts, started_at));
        Ok(ts)
    }

    fn ensure_pinned_barrier(&mut self) -> Result<()> {
        if !self.periodic_backup_enabled() {
            return Ok(());
        }

        let pending_ts = self.pinned_barrier.and_then(PinnedBarrier::pending_ts);
        let target = match (pending_ts, self.pinned_barrier) {
            // Replay even after the old local deadline. PD may have committed the write.
            (Some(ts), _) => Some(ts),
            (None, Some(PinnedBarrier::Confirmed { ts, renewed_at, .. })) => {
                let elapsed = self.barrier_now().saturating_duration_since(renewed_at);
                if elapsed < backup::BACKUP_GC_BARRIER_TTL / 2 {
                    return Ok(());
                }
                (ts > 0 && elapsed < backup::BACKUP_GC_BARRIER_TTL).then_some(ts)
            }
            _ => None,
        };
        if let Some(ts) = target {
            let started_at = self.barrier_now();
            match update_gc_barrier(self.pd_client.as_ref(), ts) {
                Ok(()) => {
                    self.pinned_barrier = Some(PinnedBarrier::confirmed(ts, started_at));
                    return self.check_pinned_barrier_lease();
                }
                Err(err) if backup::is_unsafe_backup_ts(&err) => {
                    warn!("backup worker: global gc barrier rejected, re-pinning";
                        "barrier_ts" => ts, "err" => %err);
                }
                Err(err) => {
                    self.pinned_barrier = Some(
                        match self
                            .pinned_barrier
                            .filter(|barrier| barrier.is_live(self.barrier_now()))
                        {
                            Some(PinnedBarrier::Confirmed {
                                ts: confirmed_ts,
                                renewed_at,
                                ..
                            }) => PinnedBarrier::Confirmed {
                                ts: confirmed_ts,
                                renewed_at,
                                pending_ts: Some(ts),
                            },
                            _ => PinnedBarrier::PendingAdvance { ts },
                        },
                    );
                    error!("backup worker: failed to renew global gc barrier";
                        "barrier_ts" => ts, "err" => ?err);
                    NATIVE_BR_BACKUP_ERROR.inc();
                    return Err(err);
                }
            }
        }

        self.init_pinned_barrier().inspect_err(|err| {
            error!("backup worker: failed to pin global gc barrier"; "err" => ?err);
            NATIVE_BR_BACKUP_ERROR.inc();
        })?;
        self.check_pinned_barrier_lease()
    }

    fn check_pinned_barrier_lease(&self) -> Result<()> {
        if self
            .pinned_barrier
            .is_some_and(|barrier| barrier.is_live(self.barrier_now()))
        {
            return Ok(());
        }
        warn!("backup worker: global gc barrier lease already expired");
        NATIVE_BR_BACKUP_ERROR.inc();
        Err(Error::BackupError(
            "global gc barrier lease already expired".to_owned(),
        ))
    }

    fn barrier_now(&self) -> Instant {
        #[cfg(test)]
        if let Some(clock) = &self.barrier_clock {
            return *clock.lock().unwrap();
        }
        Instant::now_coarse()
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
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use futures::future::ready;
    use kvengine::dfs::new_dfs_from_config;
    use pd_client::{Error as PdError, PdFuture};
    use protobuf::Message;
    use test_cloud_server::oss::prepare_dfs;
    use test_pd_client::TestPdClient;
    use txn_types::TimeStamp;

    use super::*;
    use crate::pd_meta::PdMetaSnapshot;

    const TTL: Duration = backup::BACKUP_GC_BARRIER_TTL;

    #[derive(Clone, Copy)]
    enum PdGeneration {
        Starter,
        PreAutomaticSelection,
        Nextgen,
    }

    enum BarrierRpcFault {
        BeforeWrite(Duration),
        LostResponse(Duration),
        SlowSuccess(Duration),
    }

    #[derive(Default)]
    struct LegacyBarrier {
        now: Duration,
        native_br: Option<(u64, Duration)>,
        writes: Vec<u64>,
    }

    impl LegacyBarrier {
        fn active_ts(&self) -> Option<u64> {
            self.native_br
                .filter(|&(_, expires_at)| self.now < expires_at)
                .map(|(ts, _)| ts)
        }

        fn write(&mut self, ts: u64, ttl: Duration) {
            self.native_br = Some((ts, self.now + ttl));
            self.writes.push(ts);
        }
    }

    struct BarrierTestPd {
        inner: TestPdClient,
        generation: PdGeneration,
        legacy_floor: u64,
        legacy: Mutex<LegacyBarrier>,
        native_requests: Mutex<Vec<u64>>,
        client_clock: Arc<Mutex<Instant>>,
        next_fault: Mutex<Option<(u64, BarrierRpcFault)>>,
        store_capture_calls: AtomicUsize,
    }

    impl BarrierTestPd {
        fn new(generation: PdGeneration, floor: u64) -> Arc<Self> {
            let inner = TestPdClient::new(1, false);
            inner.set_bootstrap(true);
            inner.set_tso_window_floor(Some(floor));
            Arc::new(Self {
                inner,
                generation,
                legacy_floor: floor,
                legacy: Mutex::default(),
                native_requests: Mutex::default(),
                client_clock: Arc::new(Mutex::new(Instant::now_coarse())),
                next_fault: Mutex::default(),
                store_capture_calls: AtomicUsize::new(0),
            })
        }

        fn runner(self: &Arc<Self>) -> BackupRunner {
            let mut runner = new_delayed_periodic_runner(self.clone());
            runner.barrier_clock = Some(self.client_clock.clone());
            runner.init();
            runner
        }

        fn advance_client_clock(&self, elapsed: Duration) {
            let mut now = self.client_clock.lock().unwrap();
            *now += elapsed;
        }

        fn advance_pd_clock(&self, elapsed: Duration) {
            self.inner.advance_global_gc_barrier_clock(elapsed);
            self.legacy.lock().unwrap().now += elapsed;
        }

        fn inject_fault(&self, ts: u64, fault: BarrierRpcFault) {
            assert!(
                self.next_fault
                    .lock()
                    .unwrap()
                    .replace((ts, fault))
                    .is_none()
            );
        }

        fn barrier_rpc<T: Send + 'static>(
            &self,
            requested: TimeStamp,
            write: impl FnOnce() -> PdFuture<T>,
        ) -> PdFuture<T> {
            let fault = self
                .next_fault
                .lock()
                .unwrap()
                .take_if(|(ts, _)| *ts == requested.into_inner())
                .map(|(_, fault)| fault);
            let response = match fault {
                Some(BarrierRpcFault::BeforeWrite(_)) => Box::pin(ready(Err(PdError::Other(
                    "barrier RPC failed before write".into(),
                )))),
                _ => write(),
            };
            let clock = self.client_clock.clone();
            Box::pin(async move {
                let result = response.await;
                if let Some(fault) = fault {
                    let elapsed = match fault {
                        BarrierRpcFault::BeforeWrite(elapsed)
                        | BarrierRpcFault::LostResponse(elapsed)
                        | BarrierRpcFault::SlowSuccess(elapsed) => elapsed,
                    };
                    let mut now = clock.lock().unwrap();
                    *now += elapsed;
                    if matches!(fault, BarrierRpcFault::LostResponse(_)) {
                        result?;
                        return Err(PdError::Other("barrier RPC response lost".into()));
                    }
                }
                result
            })
        }

        fn assert_no_store_capture(&self) {
            assert_eq!(self.store_capture_calls.load(Ordering::Relaxed), 0);
        }
    }

    impl security::GetSecurityManager for BarrierTestPd {}

    impl PdClient for BarrierTestPd {
        fn get_min_tso(&self) -> PdFuture<TimeStamp> {
            self.inner.get_min_tso()
        }

        fn get_gc_safe_point(&self) -> PdFuture<u64> {
            Box::pin(ready(Ok(self.legacy_floor)))
        }

        fn set_global_gc_barrier(
            &self,
            id: String,
            requested: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<TimeStamp> {
            assert_eq!(id, "native_br");
            assert_eq!(ttl, TTL);
            self.native_requests
                .lock()
                .unwrap()
                .push(requested.into_inner());
            match self.generation {
                PdGeneration::Starter => Box::pin(ready(Err(PdError::Incompatible))),
                PdGeneration::PreAutomaticSelection => self.barrier_rpc(requested, || {
                    // G2 uses maxT for admission and shares the native_br record with V1.
                    let ts = requested.into_inner();
                    let result = if ts < self.legacy_floor {
                        Err(PdError::GlobalGcBarrierBehindTxnSafePoint {
                            requested,
                            message: "behind txn safe point".to_owned(),
                        })
                    } else {
                        self.legacy.lock().unwrap().write(ts, ttl);
                        Ok(requested)
                    };
                    Box::pin(ready(result))
                }),
                PdGeneration::Nextgen => self.barrier_rpc(requested, || {
                    self.inner.set_global_gc_barrier(id, requested, ttl)
                }),
            }
        }

        fn update_service_safe_point(
            &self,
            id: String,
            requested: TimeStamp,
            ttl: Duration,
        ) -> PdFuture<()> {
            assert_eq!(id, "native_br");
            assert_eq!(ttl, TTL);
            self.barrier_rpc(requested, || {
                let mut legacy = self.legacy.lock().unwrap();
                // Starter admits writes against the minimum across active services.
                let current_minimal = match self.generation {
                    PdGeneration::Starter => self
                        .legacy_floor
                        .min(legacy.active_ts().unwrap_or(u64::MAX)),
                    _ => self.legacy_floor,
                };
                let ts = requested.into_inner();
                let result = if ts < current_minimal {
                    Err(PdError::UnsafeServiceGcSafePoint {
                        requested,
                        current_minimal: current_minimal.into(),
                    })
                } else {
                    legacy.write(ts, ttl);
                    Ok(())
                };
                Box::pin(ready(result))
            })
        }

        fn get_all_stores_async(&self, _: bool) -> PdFuture<Vec<kvproto::metapb::Store>> {
            self.store_capture_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(ready(Err(PdError::Other(
                "unexpected store capture".into(),
            ))))
        }
    }

    // Keep gathered batches queued so scheduler tests can control when capture
    // runs.
    fn new_delayed_periodic_runner(pd: Arc<dyn PdClient>) -> BackupRunner {
        let config = BackupConfig {
            backup_delay: ReadableDuration::secs(60),
            ..Default::default()
        };
        BackupRunner::new(config, pd, Duration::from_secs(3600), MIN_BATCH_INTERVAL)
    }

    fn delayed_periodic_runner(pd: Arc<dyn PdClient>) -> BackupRunner {
        let mut runner = new_delayed_periodic_runner(pd);
        runner.init();
        runner
    }

    fn assert_confirmed_barrier(runner: &BackupRunner, expected_ts: u64) -> Instant {
        let Some(PinnedBarrier::Confirmed {
            ts,
            renewed_at,
            pending_ts: None,
        }) = runner.pinned_barrier
        else {
            panic!(
                "expected confirmed barrier without pending advance, got {:?}",
                runner.pinned_barrier
            );
        };
        assert_eq!(ts, expected_ts);
        renewed_at
    }

    fn schedule_instant_backup(
        runner: &mut BackupRunner,
    ) -> tikv_util::mpsc::Receiver<SharedResult<Arc<InstantBackupResult>>> {
        let (cb, rx) = paired_callback();
        runner.run(BackupTask::InstantBackup { cb });
        rx
    }

    fn assert_instant_error(
        rx: tikv_util::mpsc::Receiver<SharedResult<Arc<InstantBackupResult>>>,
        message: &str,
    ) {
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(err.to_string().contains(message), "unexpected error: {err}");
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(matches!(rx.try_recv(), Err(e) if e.is_disconnected()));
    }

    fn dispatch_queued_backup(runner: &mut BackupRunner) {
        let dispatch_time = Instant::now_coarse() - runner.config.backup_delay.0;
        runner.pending_batches.last_mut().unwrap().backup_time = dispatch_time;
        runner.last_backup_time = dispatch_time;
        runner.on_timeout();
    }

    fn finish_backup(
        runner: &mut BackupRunner,
        backup_ts: u64,
    ) -> SharedResult<Arc<InstantBackupResult>> {
        let (cb, rx) = paired_callback();
        let batch = BackupBatch {
            reqs: vec![BackupRequest::new(cb)],
            backup_ts,
            backup_time: Instant::now_coarse(),
        };
        let path = backup::backup_file_full_path("test".to_owned(), String::new(), Some(backup_ts));
        let meta = ClusterBackupMeta {
            backup_ts,
            ..Default::default()
        };
        runner.handle_backup_result(backup_ts, Ok((path, meta)), batch);
        rx.try_recv().unwrap()
    }

    fn ts(seconds: u64) -> u64 {
        TimeStamp::compose(seconds * 1000, 0).into_inner()
    }

    fn assert_periodic_retry_waits_for_next_interval(runner: &mut BackupRunner, backup_ts: u64) {
        // Let the minimum batching interval elapse while the periodic tick is not due.
        runner.last_backup_time = Instant::now_coarse() - MIN_BACKUP_INTERVAL;
        let last_backup_time = runner.last_backup_time;
        runner.on_timeout();
        assert!(runner.pending_reqs.is_empty());
        assert!(runner.pending_batches.is_empty());
        assert_eq!(runner.last_backup_time, last_backup_time);

        runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
        runner.on_timeout();
        assert!(runner.pending_reqs.is_empty());
        assert_eq!(runner.pending_batches.len(), 1);
        assert_eq!(runner.pending_batches[0].backup_ts, backup_ts);
        assert_eq!(runner.pending_batches[0].reqs.len(), 1);
        assert!(runner.pending_batches[0].reqs[0].cb.is_none());
    }

    #[test]
    fn test_half_ttl_renews_explicit_barrier_on_all_pd_generations() {
        for generation in [
            PdGeneration::Starter,
            PdGeneration::PreAutomaticSelection,
            PdGeneration::Nextgen,
        ] {
            let pd = BarrierTestPd::new(generation, 50);
            let mut runner = pd.runner();
            assert_confirmed_barrier(&runner, 50);
            if matches!(generation, PdGeneration::PreAutomaticSelection) {
                assert_eq!(pd.legacy.lock().unwrap().native_br, Some((50, TTL)));
            }
            runner.try_update_gc_barrier(100, "previous.meta").unwrap();
            let old_renewed_at = assert_confirmed_barrier(&runner, 100);
            let old_pd_barrier = pd.inner.global_gc_barrier("native_br");

            pd.advance_client_clock(TTL / 2);
            pd.advance_pd_clock(TTL / 2);
            runner.ensure_pinned_barrier().unwrap();

            assert_eq!(
                assert_confirmed_barrier(&runner, 100),
                old_renewed_at + TTL / 2
            );
            let expected_native_requests: &[u64] = match generation {
                PdGeneration::PreAutomaticSelection => &[0, 50, 100, 100],
                PdGeneration::Starter | PdGeneration::Nextgen => &[0, 100, 100],
            };
            assert_eq!(
                *pd.native_requests.lock().unwrap(),
                expected_native_requests
            );
            match generation {
                PdGeneration::Starter | PdGeneration::PreAutomaticSelection => {
                    {
                        let legacy = pd.legacy.lock().unwrap();
                        let expected_legacy_writes: &[u64] = match generation {
                            PdGeneration::PreAutomaticSelection => &[50, 50, 100, 100],
                            PdGeneration::Starter => &[50, 100, 100],
                            PdGeneration::Nextgen => unreachable!(),
                        };
                        assert_eq!(legacy.writes, expected_legacy_writes);
                        assert_eq!(legacy.native_br, Some((100, TTL + TTL / 2)));
                    }
                    if matches!(generation, PdGeneration::PreAutomaticSelection) {
                        assert!(matches!(
                            update_gc_barrier(pd.as_ref(), 49),
                            Err(Error::PdError(
                                PdError::GlobalGcBarrierBehindTxnSafePoint { .. }
                            ))
                        ));
                        update_gc_barrier(pd.as_ref(), 80).unwrap();
                        assert_eq!(
                            pd.legacy.lock().unwrap().native_br,
                            Some((80, TTL + TTL / 2))
                        );
                    }
                }
                PdGeneration::Nextgen => {
                    let (ts, expires_at) = pd.inner.global_gc_barrier("native_br").unwrap();
                    assert_eq!(ts, 100);
                    assert!(expires_at.unwrap() >= old_pd_barrier.unwrap().1.unwrap() + TTL / 2);
                    assert!(pd.legacy.lock().unwrap().writes.is_empty());
                    assert!(matches!(
                        update_gc_barrier(pd.as_ref(), 80),
                        Err(Error::PdError(PdError::UnsafeGlobalGcBarrier { .. }))
                    ));
                }
            }
        }
    }

    #[test]
    fn test_expired_barrier_adopts_lower_pd_floor_after_init_or_advance() {
        for advanced in [false, true] {
            let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(100));
            let mut runner = pd.runner();
            let mut expected_requests = vec![0];
            if advanced {
                runner
                    .try_update_gc_barrier(ts(120), "previous.meta")
                    .unwrap();
                expected_requests.push(ts(120));
            }
            assert_confirmed_barrier(&runner, if advanced { ts(120) } else { ts(100) });

            let elapsed = TTL + Duration::from_secs(1);
            pd.advance_client_clock(elapsed);
            pd.advance_pd_clock(elapsed);
            pd.inner.set_tso_window_floor(Some(ts(50)));
            pd.inner.set_group_tso(0, ts(50));
            runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
            runner.on_timeout();

            assert_eq!(
                assert_confirmed_barrier(&runner, ts(50)),
                runner.barrier_now()
            );
            assert_eq!(pd.inner.global_gc_barrier("native_br").unwrap().0, ts(50));
            expected_requests.push(0);
            assert_eq!(*pd.native_requests.lock().unwrap(), expected_requests);
            assert_eq!(runner.pending_batches.len(), 1);
            assert_eq!(runner.pending_batches[0].backup_ts, ts(50));
        }
    }

    #[test]
    fn test_pending_advance_retries_before_gather_and_checks_delayed_batch_floor() {
        for fault in [
            BarrierRpcFault::LostResponse(Duration::ZERO),
            BarrierRpcFault::BeforeWrite(Duration::ZERO),
        ] {
            let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(100));
            let mut runner = pd.runner();
            pd.inner.set_group_tso(0, ts(110));
            let delayed = schedule_instant_backup(&mut runner);
            runner.on_timeout();

            let renewed_at = assert_confirmed_barrier(&runner, ts(100));
            let deadline = runner.pinned_barrier.unwrap().deadline();
            let applied = matches!(fault, BarrierRpcFault::LostResponse(_));
            pd.advance_client_clock(Duration::from_secs(1));
            pd.inject_fault(ts(120), fault);
            assert_eq!(
                finish_backup(&mut runner, ts(120)).unwrap().backup_ts,
                ts(120)
            );
            assert_eq!(
                pd.inner.global_gc_barrier("native_br").unwrap().0,
                if applied { ts(120) } else { ts(100) }
            );
            let pending = PinnedBarrier::Confirmed {
                ts: ts(100),
                renewed_at,
                pending_ts: Some(ts(120)),
            };
            assert_eq!(runner.pinned_barrier, Some(pending));
            assert_eq!(pending.min_safe_ts(), ts(120));
            assert_eq!(runner.last_backup_ts, ts(120));
            assert_eq!(runner.last_backup_meta.as_ref().unwrap().backup_ts, ts(120));

            // A tick with only a delayed batch does not replay until it is ready.
            runner.last_backup_time = Instant::now_coarse() - MIN_BACKUP_INTERVAL;
            runner.on_timeout();
            assert_eq!(*pd.native_requests.lock().unwrap(), [0, ts(120)]);

            pd.inject_fault(ts(120), BarrierRpcFault::BeforeWrite(Duration::ZERO));
            let next = schedule_instant_backup(&mut runner);
            runner.on_timeout();
            assert_instant_error(next, "barrier RPC failed before write");
            assert!(runner.pending_reqs.is_empty());
            assert_eq!(runner.pending_batches.len(), 1);
            assert_eq!(runner.pinned_barrier, Some(pending));
            assert_eq!(runner.pinned_barrier.unwrap().deadline(), deadline);
            pd.assert_no_store_capture();

            // Dispatch replays successfully, then checks the original queued TSO.
            dispatch_queued_backup(&mut runner);
            assert_instant_error(delayed, "behind pinned global gc barrier");
            assert!(runner.pending_batches.is_empty());
            assert!(assert_confirmed_barrier(&runner, ts(120)) > renewed_at);
            assert_eq!(pd.inner.global_gc_barrier("native_br").unwrap().0, ts(120));
            assert_eq!(
                *pd.native_requests.lock().unwrap(),
                [0, ts(120), ts(120), ts(120)]
            );
            pd.assert_no_store_capture();
        }
    }

    #[test]
    fn test_starter_replays_lost_advance_after_old_deadline_without_writing_lower_floor() {
        let five_hours = Duration::from_secs(5 * 3600);
        let past_old_deadline = TTL - five_hours + Duration::from_secs(1);
        for rpc_delay in [Duration::ZERO, past_old_deadline] {
            let pd = BarrierTestPd::new(PdGeneration::Starter, 50);
            let mut runner = pd.runner();
            finish_backup(&mut runner, 100).unwrap();
            let previous_meta = runner.last_backup_meta.clone();
            let renewed_at = assert_confirmed_barrier(&runner, 100);

            pd.advance_client_clock(five_hours);
            pd.advance_pd_clock(five_hours);
            pd.inject_fault(120, BarrierRpcFault::LostResponse(rpc_delay));
            let result = finish_backup(&mut runner, 120);
            if rpc_delay.is_zero() {
                assert_eq!(result.unwrap().backup_ts, 120);
                assert_eq!(
                    runner.pinned_barrier,
                    Some(PinnedBarrier::Confirmed {
                        ts: 100,
                        renewed_at,
                        pending_ts: Some(120),
                    })
                );
            } else {
                let err = result.unwrap_err();
                assert!(
                    matches!(err.inner(), Error::PdError(PdError::Other(message)) if message.to_string() == "barrier RPC response lost")
                );
                assert_eq!(
                    runner.pinned_barrier,
                    Some(PinnedBarrier::PendingAdvance { ts: 120 })
                );
                assert_eq!(runner.last_backup_ts, 100);
                assert_eq!(runner.last_backup_meta, previous_meta);
            }

            // The lost response advances only the client clock.
            pd.advance_client_clock(past_old_deadline - rpc_delay);
            pd.advance_pd_clock(past_old_deadline);
            assert_eq!(pd.legacy.lock().unwrap().active_ts(), Some(120));

            if rpc_delay.is_zero() {
                pd.inject_fault(120, BarrierRpcFault::BeforeWrite(Duration::ZERO));
                let replay = schedule_instant_backup(&mut runner);
                runner.on_timeout();
                assert_instant_error(replay, "barrier RPC failed before write");
                assert_eq!(
                    runner.pinned_barrier,
                    Some(PinnedBarrier::PendingAdvance { ts: 120 })
                );
                assert_eq!(runner.pinned_barrier.unwrap().deadline(), None);
                pd.assert_no_store_capture();

                runner.ensure_pinned_barrier().unwrap();
                assert_eq!(assert_confirmed_barrier(&runner, 120), runner.barrier_now());
                assert_eq!(*pd.native_requests.lock().unwrap(), [0, 100, 120, 120, 120]);
            } else {
                runner.ensure_pinned_barrier().unwrap();
                assert_confirmed_barrier(&runner, 120);
                assert_eq!(*pd.native_requests.lock().unwrap(), [0, 100, 120, 120]);
            }
            let legacy = pd.legacy.lock().unwrap();
            assert_eq!(legacy.writes, [50, 100, 120, 120]);
            assert_eq!(legacy.active_ts(), Some(120));
        }
    }

    #[test]
    fn test_starter_replays_lost_renewal_after_old_deadline_without_writing_lower_floor() {
        let half_ttl = TTL / 2;
        let past_old_deadline = half_ttl + Duration::from_secs(1);
        for rpc_delay in [Duration::ZERO, past_old_deadline] {
            let pd = BarrierTestPd::new(PdGeneration::Starter, 50);
            let mut runner = pd.runner();
            runner.try_update_gc_barrier(100, "previous.meta").unwrap();
            let renewed_at = assert_confirmed_barrier(&runner, 100);

            // PD renews at 06:00 even when the error reaches the worker after 12:00.
            pd.advance_client_clock(half_ttl);
            pd.advance_pd_clock(half_ttl);
            pd.inject_fault(100, BarrierRpcFault::LostResponse(rpc_delay));
            let renewal = schedule_instant_backup(&mut runner);
            runner.on_timeout();
            assert_instant_error(renewal, "barrier RPC response lost");
            let pending = if rpc_delay.is_zero() {
                PinnedBarrier::Confirmed {
                    ts: 100,
                    renewed_at,
                    pending_ts: Some(100),
                }
            } else {
                PinnedBarrier::PendingAdvance { ts: 100 }
            };
            assert_eq!(runner.pinned_barrier, Some(pending));

            // At 12:00:01 the old local lease is expired and PD still has 100 until 18:00.
            pd.advance_client_clock(past_old_deadline - rpc_delay);
            pd.advance_pd_clock(past_old_deadline);
            assert_eq!(
                pd.legacy.lock().unwrap().native_br,
                Some((100, TTL + half_ttl))
            );
            pd.inject_fault(100, BarrierRpcFault::BeforeWrite(Duration::ZERO));
            let replay = schedule_instant_backup(&mut runner);
            runner.on_timeout();
            assert_instant_error(replay, "barrier RPC failed before write");
            assert!(runner.pending_reqs.is_empty());
            assert!(runner.pending_batches.is_empty());
            assert_eq!(
                runner.pinned_barrier,
                Some(PinnedBarrier::PendingAdvance { ts: 100 })
            );
            pd.assert_no_store_capture();

            runner.ensure_pinned_barrier().unwrap();
            assert_eq!(assert_confirmed_barrier(&runner, 100), runner.barrier_now());
            let legacy = pd.legacy.lock().unwrap();
            assert_eq!(legacy.writes, [50, 100, 100, 100]);
            assert_eq!(legacy.active_ts(), Some(100));
        }
    }

    #[test]
    fn test_uncertain_replay_and_renewal_errors_preserve_only_live_lease() {
        for pending in [false, true] {
            let pd = BarrierTestPd::new(PdGeneration::Nextgen, 100);
            let mut runner = pd.runner();
            let renewed_at = assert_confirmed_barrier(&runner, 100);
            let target = if pending { 120 } else { 100 };
            if pending {
                pd.inject_fault(target, BarrierRpcFault::BeforeWrite(Duration::ZERO));
                runner
                    .try_update_gc_barrier(target, "previous.meta")
                    .unwrap();
            }
            pd.advance_client_clock(TTL / 2);
            pd.inject_fault(target, BarrierRpcFault::BeforeWrite(Duration::ZERO));
            assert!(runner.ensure_pinned_barrier().is_err());
            assert_eq!(
                runner.pinned_barrier,
                Some(PinnedBarrier::Confirmed {
                    ts: 100,
                    renewed_at,
                    pending_ts: Some(target),
                })
            );

            pd.inject_fault(target, BarrierRpcFault::BeforeWrite(TTL / 2));
            assert!(runner.ensure_pinned_barrier().is_err());
            assert_eq!(
                runner.pinned_barrier,
                Some(PinnedBarrier::PendingAdvance { ts: target })
            );
            assert!(
                pd.native_requests.lock().unwrap()[1..]
                    .iter()
                    .all(|&ts| ts == target)
            );
        }
    }

    #[test]
    fn test_unsafe_replay_and_renewal_reinitialize_with_success_or_failure() {
        for pending in [false, true] {
            for init_succeeds in [false, true] {
                let pd = BarrierTestPd::new(PdGeneration::Nextgen, 100);
                let mut runner = pd.runner();
                let target = if pending { 120 } else { 100 };
                let mut expected_requests = vec![0];
                if pending {
                    pd.inject_fault(target, BarrierRpcFault::BeforeWrite(Duration::ZERO));
                    runner
                        .try_update_gc_barrier(target, "previous.meta")
                        .unwrap();
                    expected_requests.push(target);
                }

                pd.advance_client_clock(TTL / 2);
                pd.advance_pd_clock(TTL + Duration::from_secs(1));
                pd.inner.set_tso_window_floor(Some(150));
                if !init_succeeds {
                    pd.inject_fault(0, BarrierRpcFault::BeforeWrite(Duration::ZERO));
                }
                let result = runner.ensure_pinned_barrier();
                expected_requests.extend([target, 0]);
                assert_eq!(*pd.native_requests.lock().unwrap(), expected_requests);
                if init_succeeds {
                    result.unwrap();
                    assert_confirmed_barrier(&runner, 150);
                    assert_eq!(pd.inner.global_gc_barrier("native_br").unwrap().0, 150);
                } else {
                    let err = result.unwrap_err();
                    assert!(err.to_string().contains("barrier RPC failed before write"));
                    assert_eq!(runner.pinned_barrier, None);
                }
            }
        }
    }

    #[test]
    fn test_zero_barrier_initializes_at_half_ttl_and_replays_pending_explicit_target() {
        for generation in [
            PdGeneration::Starter,
            PdGeneration::PreAutomaticSelection,
            PdGeneration::Nextgen,
        ] {
            let pd = BarrierTestPd::new(generation, 0);
            let mut runner = pd.runner();
            let initial = assert_confirmed_barrier(&runner, 0);
            pd.advance_client_clock(TTL / 2 - Duration::from_secs(1));
            runner.ensure_pinned_barrier().unwrap();
            assert_eq!(assert_confirmed_barrier(&runner, 0), initial);
            assert_eq!(*pd.native_requests.lock().unwrap(), [0]);

            pd.advance_client_clock(Duration::from_secs(1));
            runner.ensure_pinned_barrier().unwrap();
            let renewed_at = assert_confirmed_barrier(&runner, 0);
            assert_eq!(renewed_at, initial + TTL / 2);

            pd.inject_fault(120, BarrierRpcFault::BeforeWrite(Duration::ZERO));
            runner.try_update_gc_barrier(120, "previous.meta").unwrap();
            assert_eq!(
                runner.pinned_barrier,
                Some(PinnedBarrier::Confirmed {
                    ts: 0,
                    renewed_at,
                    pending_ts: Some(120)
                })
            );
            runner.ensure_pinned_barrier().unwrap();
            assert_confirmed_barrier(&runner, 120);
            assert_eq!(*pd.native_requests.lock().unwrap(), [0, 0, 120, 120]);
        }
    }

    #[test]
    fn test_slow_successful_barrier_rpc_fails_requests_before_capture() {
        for (target, elapsed) in [(0, TTL), (ts(100), TTL / 2), (ts(120), Duration::ZERO)] {
            for dispatch in [false, true] {
                let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(100));
                pd.inner.set_group_tso(0, ts(130));
                let mut runner = pd.runner();
                let callback = schedule_instant_backup(&mut runner);
                if dispatch {
                    runner.on_timeout();
                }
                let mut expected_requests = vec![0];
                if target == ts(120) {
                    pd.inject_fault(target, BarrierRpcFault::BeforeWrite(Duration::ZERO));
                    runner
                        .try_update_gc_barrier(target, "previous.meta")
                        .unwrap();
                    expected_requests.push(target);
                }

                pd.advance_client_clock(elapsed);
                pd.advance_pd_clock(elapsed + Duration::from_secs(1));
                let started_at = runner.barrier_now();
                pd.inject_fault(target, BarrierRpcFault::SlowSuccess(TTL));
                if dispatch {
                    dispatch_queued_backup(&mut runner);
                } else {
                    runner.on_timeout();
                }

                assert_instant_error(callback, "global gc barrier lease already expired");
                assert!(runner.pending_reqs.is_empty());
                assert!(runner.pending_batches.is_empty());
                assert_eq!(runner.last_backup_ts, 0);
                assert_eq!(
                    assert_confirmed_barrier(&runner, target.max(ts(100))),
                    started_at
                );
                assert!(!runner.pinned_barrier.unwrap().is_live(runner.barrier_now()));
                expected_requests.push(target);
                assert_eq!(*pd.native_requests.lock().unwrap(), expected_requests);
                pd.assert_no_store_capture();
            }
        }
    }

    #[test]
    fn test_advanced_barrier_rejects_stale_gather_and_delayed_batch_before_capture() {
        let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(100));
        let mut runner = pd.runner();
        pd.inner.set_group_tso(0, ts(110));
        let delayed = schedule_instant_backup(&mut runner);
        runner.on_timeout();

        assert_eq!(
            finish_backup(&mut runner, ts(120)).unwrap().backup_ts,
            ts(120)
        );
        pd.inner.set_group_tso(0, ts(115));
        runner.last_backup_time = Instant::now_coarse() - MIN_BACKUP_INTERVAL;
        let stale = schedule_instant_backup(&mut runner);
        runner.on_timeout();
        assert_instant_error(stale, "behind pinned global gc barrier");
        assert_eq!(runner.pending_batches.len(), 1);

        dispatch_queued_backup(&mut runner);
        assert_instant_error(delayed, "behind pinned global gc barrier");
        assert!(runner.pending_batches.is_empty());
        assert!(runner.pending_reqs.is_empty());
        assert_confirmed_barrier(&runner, ts(120));
        assert_eq!(*pd.native_requests.lock().unwrap(), [0, ts(120)]);
        pd.assert_no_store_capture();
    }

    #[test]
    fn test_unsafe_post_backup_advance_returns_original_error_when_repin_fails() {
        let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(100));
        let mut runner = pd.runner();
        finish_backup(&mut runner, ts(100)).unwrap();
        let previous_meta = runner.last_backup_meta.clone();
        pd.advance_pd_clock(TTL + Duration::from_secs(1));
        pd.inner.set_tso_window_floor(Some(ts(130)));
        pd.inject_fault(0, BarrierRpcFault::BeforeWrite(Duration::ZERO));

        let err = finish_backup(&mut runner, ts(120)).unwrap_err();
        assert!(
            matches!(err.inner(), Error::PdError(PdError::UnsafeGlobalGcBarrier { requested, .. }) if requested.into_inner() == ts(120))
        );
        assert_eq!(runner.pinned_barrier, None);
        assert_eq!(runner.last_backup_ts, ts(100));
        assert_eq!(runner.last_backup_meta, previous_meta);
        assert_eq!(
            *pd.native_requests.lock().unwrap(),
            [0, ts(100), ts(120), 0]
        );
    }

    #[test]
    fn test_periodic_backup_advances_barrier_and_preserves_gc_safe_point_in_manifest() {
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

        for backup_ts in [ts(200), ts(300)] {
            pd.set_group_tso(0, backup_ts);
            runner
                .pending_reqs
                .push(BackupRequest::new_periodic_backup());
            runner.handle_pending_backups();

            assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, backup_ts);
            assert_confirmed_barrier(&runner, backup_ts);
            let path =
                IncrementalBackupFile::from_backup_ts(backup_ts).full_path(&dfs.get_prefix());
            let bytes = dfs
                .get_runtime()
                .block_on(dfs.get_object(path.clone(), path, Default::default()))
                .unwrap();
            let mut meta = ClusterBackupMeta::new();
            meta.merge_from_bytes(&bytes).unwrap();
            assert_eq!(meta.safe_ts, ts(80));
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
        assert_confirmed_barrier(&runner, ts(2));

        pd.advance_global_gc_barrier_clock(Duration::from_secs(1));
        pd.set_tso_window_floor(Some(ts(6)));
        let errors = NATIVE_BR_BACKUP_ERROR.get();
        assert!(matches!(
            runner.try_update_gc_barrier(ts(1), "rejected.meta"),
            Err(Error::PdError(
                pd_client::Error::UnsafeGlobalGcBarrier { .. }
            ))
        ));
        let renewed = pd.global_gc_barrier("native_br").unwrap();
        assert_eq!(renewed.0, ts(2));
        assert!(renewed.1.unwrap() >= initial_barrier.1.unwrap() + Duration::from_secs(1));
        assert_confirmed_barrier(&runner, ts(2));
        assert!(NATIVE_BR_BACKUP_ERROR.get() > errors);

        runner.try_update_gc_barrier(ts(3), "current.meta").unwrap();
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(3));
        assert_confirmed_barrier(&runner, ts(3));

        pd.advance_global_gc_barrier_clock(Duration::from_secs(12 * 60 * 60 + 1));
        let errors = NATIVE_BR_BACKUP_ERROR.get();
        assert!(matches!(
            runner.try_update_gc_barrier(ts(5), "rejected.meta"),
            Err(Error::PdError(
                pd_client::Error::UnsafeGlobalGcBarrier { .. }
            ))
        ));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(6));
        assert_confirmed_barrier(&runner, ts(6));
        assert!(NATIVE_BR_BACKUP_ERROR.get() > errors);

        runner.try_update_gc_barrier(ts(7), "current.meta").unwrap();
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(7));
        assert_confirmed_barrier(&runner, ts(7));
    }

    #[test]
    fn test_periodic_backup_retries_failed_startup_pin_before_gathering() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.set_tso_window_floor(None);
        let low_ts = TimeStamp::compose(2_000, 0).into_inner();
        let floor = TimeStamp::compose(5_000, 0).into_inner();
        pd.set_group_tso(0, low_ts);
        let mut runner = delayed_periodic_runner(pd.clone());
        assert_eq!(runner.pinned_barrier, None);

        // A due tick tries the pin again and fails both gathered requests.
        runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
        let last_backup_time = runner.last_backup_time;
        let (cb, rx) = paired_callback();
        runner.handle_instant_backup(cb);
        runner.on_timeout();
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(err.to_string().contains("missing persisted TSO window"));
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(runner.pending_batches.is_empty());
        assert!(runner.pending_reqs.is_empty());
        assert_eq!(runner.pinned_barrier, None);
        assert_eq!(runner.last_backup_time, last_backup_time);

        pd.set_tso_window_floor(Some(floor));
        runner.on_timeout();
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, floor);
        assert_confirmed_barrier(&runner, floor);
        assert!(runner.pending_batches.is_empty());
        assert!(runner.pending_reqs.is_empty());
        assert_eq!(runner.last_backup_time, last_backup_time);

        pd.set_group_tso(0, floor);
        runner.on_timeout();
        assert!(runner.pending_reqs.is_empty());
        assert_eq!(runner.pending_batches.len(), 1);
        assert_eq!(runner.pending_batches[0].backup_ts, floor);
        assert_eq!(runner.pending_batches[0].reqs.len(), 1);
        assert!(runner.pending_batches[0].reqs[0].cb.is_none());
        assert!(runner.last_backup_time > last_backup_time);
    }

    #[test]
    fn test_unsafe_backup_result_preserves_previous_backup_and_repins() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let previous_ts = TimeStamp::compose(2_000, 0).into_inner();
        let backup_ts = TimeStamp::compose(3_000, 0).into_inner();
        let new_floor = TimeStamp::compose(5_000, 0).into_inner();
        pd.set_tso_window_floor(Some(previous_ts));
        pd.set_group_tso(0, backup_ts);
        let mut runner = delayed_periodic_runner(pd.clone());
        let previous_path =
            backup::backup_file_full_path("test".to_owned(), String::new(), Some(previous_ts));
        runner
            .try_update_gc_barrier(previous_ts, &previous_path)
            .unwrap();
        runner.last_backup_ts = previous_ts;
        let previous_meta = ClusterBackupMeta {
            backup_ts: previous_ts,
            ..Default::default()
        };
        runner.last_backup_meta = Some(previous_meta.clone());

        runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
        let (cb, rx) = paired_callback();
        runner.handle_instant_backup(cb);
        runner.on_timeout();
        let batch = runner.pending_batches.pop().unwrap();
        assert_eq!(batch.backup_ts, backup_ts);
        assert_eq!(batch.reqs.len(), 2);
        let last_backup_time = runner.last_backup_time;

        pd.advance_global_gc_barrier_clock(backup::BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(Some(new_floor));
        let path = backup::backup_file_full_path("test".to_owned(), String::new(), Some(backup_ts));
        let meta = ClusterBackupMeta {
            backup_ts,
            ..Default::default()
        };
        runner.handle_backup_result(backup_ts, Ok((path, meta)), batch);

        assert_eq!(runner.last_backup_time, last_backup_time);
        assert_eq!(runner.last_backup_ts, previous_ts);
        assert_eq!(runner.last_backup_meta.as_ref(), Some(&previous_meta));
        assert_confirmed_barrier(&runner, new_floor);
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, new_floor);
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(matches!(
            err.inner(),
            Error::PdError(pd_client::Error::UnsafeGlobalGcBarrier { requested, .. })
                if requested.into_inner() == backup_ts
        ));
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(runner.pending_reqs.is_empty());

        pd.set_group_tso(0, new_floor);
        assert_periodic_retry_waits_for_next_interval(&mut runner, new_floor);
    }

    #[test]
    fn test_periodic_backup_waits_for_backup_ts_to_reach_pinned_barrier() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        pd.set_tso_window_floor(Some(ts(5)));
        pd.set_group_tso(0, ts(2));
        let mut runner = delayed_periodic_runner(pd.clone());
        assert_confirmed_barrier(&runner, ts(5));

        // Each due tick tries gathering again while backup_ts trails the pin.
        runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
        let last_backup_time = runner.last_backup_time;
        for _ in 0..2 {
            runner.on_timeout();
            assert!(runner.pending_reqs.is_empty());
            assert!(runner.pending_batches.is_empty());
            assert_eq!(runner.last_backup_time, last_backup_time);
        }

        // Once TSO catches up, a long interval that is not due still gates capture.
        pd.set_group_tso(0, ts(5));
        assert_periodic_retry_waits_for_next_interval(&mut runner, ts(5));

        runner.try_update_gc_barrier(ts(5), "current.meta").unwrap();
        assert_confirmed_barrier(&runner, ts(5));
        assert_eq!(pd.global_gc_barrier("native_br").unwrap().0, ts(5));
    }

    #[test]
    fn test_periodic_backup_recovers_after_same_second_conflict_then_gather_failure() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
        let previous_ts = TimeStamp::compose(2_000, 0).into_inner();
        let conflicting_ts = TimeStamp::compose(2_500, 0).into_inner();
        let new_floor = TimeStamp::compose(5_000, 0).into_inner();
        pd.set_tso_window_floor(Some(previous_ts));
        pd.set_group_tso(0, conflicting_ts);
        let mut runner = delayed_periodic_runner(pd.clone());
        runner.last_backup_ts = previous_ts;

        // A periodic request survives each same-second filename conflict. A due tick
        // must not add a second periodic request while one is already queued.
        for _ in 0..2 {
            runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
            runner.on_timeout();
            let batch = runner.pending_batches.pop().unwrap();
            assert_eq!(batch.backup_ts, conflicting_ts);
            assert_eq!(batch.reqs.len(), 1);
            runner.do_lightweight_backup(batch);
            assert_eq!(runner.pending_reqs.len(), 1);
            assert!(runner.pending_reqs[0].cb.is_none());
        }

        // A pin failure consumes the requeued request at gather time, even on a
        // tick when a new periodic request is not due yet.
        runner.last_backup_time = Instant::now_coarse() - MIN_BACKUP_INTERVAL;
        let last_backup_time = runner.last_backup_time;
        runner.pinned_barrier = None;
        pd.advance_global_gc_barrier_clock(backup::BACKUP_GC_BARRIER_TTL + Duration::from_secs(1));
        pd.set_tso_window_floor(None);
        let (cb, rx) = paired_callback();
        runner.handle_instant_backup(cb);
        runner.on_timeout();
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(err.to_string().contains("missing persisted TSO window"));
        assert!(runner.pending_reqs.is_empty());
        assert!(runner.pending_batches.is_empty());
        assert_eq!(runner.last_backup_time, last_backup_time);
        assert_eq!(runner.last_backup_ts, previous_ts);

        pd.set_tso_window_floor(Some(new_floor));
        pd.set_group_tso(0, new_floor);
        assert_periodic_retry_waits_for_next_interval(&mut runner, new_floor);
    }

    #[test]
    fn test_delayed_batch_behind_repinned_barrier_fails_before_capture() {
        let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(2));
        pd.inner.set_group_tso(0, ts(2));
        let mut runner = pd.runner();
        assert_confirmed_barrier(&runner, ts(2));

        runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
        let (cb, rx) = paired_callback();
        runner.handle_instant_backup(cb);
        runner.on_timeout();
        assert_eq!(runner.pending_batches.len(), 1);
        assert_eq!(runner.pending_batches[0].backup_ts, ts(2));
        assert_eq!(runner.pending_batches[0].reqs.len(), 2);

        // Let the barrier expire while the batch waits to be dispatched.
        let dispatch_time = Instant::now_coarse() - runner.config.backup_delay.0;
        runner.pending_batches[0].backup_time = dispatch_time;
        runner.last_backup_time = dispatch_time;
        pd.advance_client_clock(TTL);
        pd.advance_pd_clock(TTL + Duration::from_secs(1));
        pd.inner.set_tso_window_floor(Some(ts(5)));

        runner.on_timeout();
        pd.assert_no_store_capture();
        assert_confirmed_barrier(&runner, ts(5));
        assert_eq!(runner.last_backup_time, dispatch_time);
        assert_eq!(runner.last_backup_ts, 0);
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(
            err.to_string().contains("behind pinned global gc barrier"),
            "unexpected error: {}",
            err
        );
        assert!(runner.pending_reqs.is_empty());
        assert!(runner.pending_batches.is_empty());

        pd.inner.set_group_tso(0, ts(5));
        assert_periodic_retry_waits_for_next_interval(&mut runner, ts(5));
    }

    #[test]
    fn test_delayed_batch_pin_failure_waits_for_next_periodic_interval() {
        let pd = BarrierTestPd::new(PdGeneration::Nextgen, ts(2));
        pd.inner.set_group_tso(0, ts(2));
        let mut runner = pd.runner();

        runner.last_backup_time = Instant::now_coarse() - runner.periodic_backup_interval;
        let (cb, rx) = paired_callback();
        runner.handle_instant_backup(cb);
        runner.on_timeout();
        assert_eq!(runner.pending_batches.len(), 1);
        assert_eq!(runner.pending_batches[0].reqs.len(), 2);

        // Dispatch the delayed batch after both the local lease and PD pin expire,
        // while the next periodic backup is still not due.
        let dispatch_time = Instant::now_coarse() - runner.config.backup_delay.0;
        runner.pending_batches[0].backup_time = dispatch_time;
        runner.last_backup_time = dispatch_time;
        pd.advance_client_clock(TTL);
        pd.advance_pd_clock(TTL + Duration::from_secs(1));
        pd.inner.set_tso_window_floor(None);
        runner.on_timeout();
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(err.to_string().contains("missing persisted TSO window"));
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(runner.pending_reqs.is_empty());
        assert!(runner.pending_batches.is_empty());
        assert_eq!(runner.last_backup_time, dispatch_time);
        assert_eq!(runner.last_backup_ts, 0);
        assert!(runner.last_backup_meta.is_none());

        pd.assert_no_store_capture();

        let new_floor = ts(5);
        pd.inner.set_tso_window_floor(Some(new_floor));
        pd.inner.set_group_tso(0, new_floor);
        assert_periodic_retry_waits_for_next_interval(&mut runner, new_floor);
    }

    #[test]
    fn test_instant_backup_respects_timeout_while_barrier_is_ahead() {
        let pd = Arc::new(TestPdClient::new(1, false));
        pd.set_bootstrap(true);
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
        let err = rx.try_recv().unwrap().unwrap_err();
        assert!(BackupWorker::is_err_retryable(err.inner()));
        assert!(runner.pending_reqs.is_empty());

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
        let res = rt.block_on(worker.instant_backup_with_retry(Duration::from_millis(1600)));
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
            elapsed < Duration::from_millis(2500),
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
        runner.handle_backup_result(backup_ts, Ok((path, ClusterBackupMeta::default())), batch);
        assert_eq!(rx.try_recv().unwrap().unwrap().backup_ts, backup_ts);
        assert_eq!(runner.last_backup_ts, backup_ts);
        assert_eq!(runner.pinned_barrier, None);
        assert!(pd.global_gc_barrier("native_br").is_none());
        assert!(
            pd.get_gc_service_safe_points()
                .iter()
                .all(|point| point.service != "native_br")
        );
    }
}
