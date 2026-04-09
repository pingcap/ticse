// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{any::Any, fmt, panic::AssertUnwindSafe, time::Duration};

use futures::FutureExt;
use kvproto::kvrpcpb;
use rfstore::store::{
    ResolveSource, ResolveTxnFileLocksTask, TxnFileLockResolveLimiter, TxnFileLockResolveScheduler,
    metrics::{
        TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL, TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS,
        TXN_FILE_ACTIVE_RESOLVE_TASK_DURATION_HISTOGRAM,
    },
};
use security::SecurityConfig;
use tikv_client::{
    Config as TxnClientConfig, Timestamp as TxnTimestamp, TimestampExt as _, TransactionClient,
    backoff::OPTIMISTIC_BACKOFF, transaction::ProtoLockInfo,
};
use tikv_util::{box_try, error, info, time::Instant, warn, worker::Runnable};
use tokio::runtime::{Builder, Runtime};
use txn_types::TimeStamp;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024; // 128MB
const RESOLVER_RUNTIME_WORKER_THREADS: usize = 2;
const RESOLVER_RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Copy)]
struct ResolveTaskMetadata {
    tag: rfstore::store::PeerTag,
    source: ResolveSource,
    total_locks: usize,
    min_age_ms: u64,
    max_age_ms: u64,
}

impl ResolveTaskMetadata {
    fn from_task(task: &ResolveTxnFileLocksTask) -> Self {
        let physical_now = TimeStamp::physical_now();
        let (first_lock, other_locks) = task.locks.split_first().unwrap();
        let first_age_ms = txn_file_lock_age_ms(first_lock.get_lock_version(), physical_now);
        let (min_age_ms, max_age_ms) = other_locks.iter().fold(
            (first_age_ms, first_age_ms),
            |(min_age_ms, max_age_ms), lock| {
                let age_ms = txn_file_lock_age_ms(lock.get_lock_version(), physical_now);
                (min_age_ms.min(age_ms), max_age_ms.max(age_ms))
            },
        );
        Self {
            tag: task.tag,
            source: task.source,
            total_locks: task.locks.len(),
            min_age_ms,
            max_age_ms,
        }
    }
}

struct RunningTaskGuard;

impl RunningTaskGuard {
    fn new() -> Self {
        TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS.inc();
        Self
    }
}

impl Drop for RunningTaskGuard {
    fn drop(&mut self) {
        TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS.dec();
    }
}

enum ResolveExecutor {
    Client(TransactionClient),
    #[cfg(test)]
    Stub(std::sync::Arc<dyn Fn(ResolveTxnFileLocksTask) -> ResolveTaskFuture + Send + Sync>),
}

#[cfg(test)]
type ResolveTaskFuture = std::pin::Pin<Box<dyn std::future::Future<Output = Result<usize>> + Send>>;

#[cfg(test)]
#[derive(Default)]
struct TxnFileLockResolverTestState {
    force_init_error: bool,
    resolve_task:
        Option<std::sync::Arc<dyn Fn(ResolveTxnFileLocksTask) -> ResolveTaskFuture + Send + Sync>>,
}

/// Background runner that reuses the normal online resolve-lock path.
pub(crate) struct TxnFileLockResolverRunner {
    runtime: Option<Runtime>,
    scheduler: TxnFileLockResolveScheduler,
    limiter: TxnFileLockResolveLimiter,
    pd_endpoints: Vec<String>,
    client_config: TxnClientConfig,
    txn_client: Option<TransactionClient>,
    #[cfg(test)]
    test_state: TxnFileLockResolverTestState,
}

impl TxnFileLockResolverRunner {
    pub(crate) fn new(
        pd_endpoints: Vec<String>,
        security_config: SecurityConfig,
        scheduler: TxnFileLockResolveScheduler,
        limiter: TxnFileLockResolveLimiter,
    ) -> Self {
        let mut client_config = TxnClientConfig::default()
            .with_grpc_max_decoding_message_size(DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE);
        if !security_config.ca_path.is_empty()
            || !security_config.cert_path.is_empty()
            || !security_config.key_path.is_empty()
        {
            let SecurityConfig {
                ca_path,
                cert_path,
                key_path,
                ..
            } = security_config;
            client_config = client_config.with_security(ca_path, cert_path, key_path);
        }

        Self {
            runtime: None,
            scheduler,
            limiter,
            pd_endpoints,
            client_config,
            txn_client: None,
            #[cfg(test)]
            test_state: TxnFileLockResolverTestState::default(),
        }
    }

    fn ensure_runtime(&mut self) -> Result<()> {
        if self.runtime.is_none() {
            self.runtime = Some(box_try!(
                Builder::new_multi_thread()
                    .worker_threads(RESOLVER_RUNTIME_WORKER_THREADS)
                    .thread_name("txn-file-lock-resolve")
                    .enable_all()
                    .build()
            ));
        }
        Ok(())
    }

    fn ensure_txn_client(&mut self) -> Result<()> {
        self.ensure_runtime()?;

        #[cfg(test)]
        if self.test_state.force_init_error {
            return Err(tikv_util::box_err!(
                "txn file lock resolver init failure (test)"
            ));
        }

        #[cfg(test)]
        if self.test_state.resolve_task.is_some() {
            return Ok(());
        }

        if self.txn_client.is_none() {
            let runtime = self.runtime.as_ref().unwrap();
            let txn_client = box_try!(runtime.block_on(
                TransactionClient::new_with_config_api_v2_no_prefix(
                    self.pd_endpoints.clone(),
                    self.client_config.clone(),
                )
            ));
            self.txn_client = Some(txn_client);
        }
        Ok(())
    }

    fn resolve_executor(&self) -> ResolveExecutor {
        #[cfg(test)]
        if let Some(resolve_task) = &self.test_state.resolve_task {
            return ResolveExecutor::Stub(resolve_task.clone());
        }

        ResolveExecutor::Client(self.txn_client.as_ref().unwrap().clone())
    }
}

impl Runnable for TxnFileLockResolverRunner {
    type Task = ResolveTxnFileLocksTask;

    fn run(&mut self, task: Self::Task) {
        if task.locks.is_empty() {
            self.scheduler.cancel(task.region_id);
            return;
        }

        let start = Instant::now_coarse();
        let metadata = ResolveTaskMetadata::from_task(&task);
        let region_id = task.region_id;

        if let Err(err) = self.ensure_txn_client() {
            self.scheduler.cancel(region_id);
            record_resolve_error(metadata, start, err);
            return;
        }

        let runtime = self.runtime.as_ref().unwrap();
        let permit = match runtime.block_on(self.limiter.acquire()) {
            Ok(permit) => permit,
            Err(err) => {
                self.scheduler.cancel(region_id);
                record_resolve_error(metadata, start, err);
                return;
            }
        };
        let executor = self.resolve_executor();
        let mut attempt_guard = self.scheduler.attempt_guard(region_id);
        runtime.spawn(async move {
            attempt_guard.mark_started();
            let attempt_guard = attempt_guard;
            if let Err(panic_payload) = AssertUnwindSafe(async move {
                let _attempt_guard = attempt_guard;
                let _running_guard = RunningTaskGuard::new();
                let _permit = permit;

                match executor.resolve(task).await {
                    Ok(live_locks) => record_resolve_completion(metadata, start, live_locks),
                    Err(err) => record_resolve_error(metadata, start, err),
                }
            })
            .catch_unwind()
            .await
            {
                record_resolve_panic(metadata, start, panic_payload);
            }
        });
    }

    fn shutdown(&mut self) {
        self.txn_client.take();
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_timeout(RESOLVER_RUNTIME_SHUTDOWN_TIMEOUT);
        }
    }
}

impl ResolveExecutor {
    async fn resolve(self, task: ResolveTxnFileLocksTask) -> Result<usize> {
        match self {
            Self::Client(txn_client) => resolve_task(task.locks, txn_client).await,
            #[cfg(test)]
            Self::Stub(resolve_task) => resolve_task(task).await,
        }
    }
}

fn txn_file_lock_age_ms(lock_version: u64, physical_now: u64) -> u64 {
    physical_now.saturating_sub(TimeStamp::new(lock_version).physical())
}

async fn resolve_task(
    locks: Vec<kvrpcpb::LockInfo>,
    txn_client: TransactionClient,
) -> Result<usize> {
    let client_locks = locks.into_iter().map(convert_lock_info).collect::<Vec<_>>();

    // Use a zero start_ts to avoid pushing min_commit_ts, matching the
    // server-side resolve-lock flow used elsewhere in the repo.
    let live_locks = box_try!(
        txn_client
            .resolve_locks(
                client_locks,
                TxnTimestamp::from_version(0),
                OPTIMISTIC_BACKOFF,
            )
            .await
    );

    Ok(live_locks.len())
}

fn record_resolve_completion(metadata: ResolveTaskMetadata, start: Instant, live_locks: usize) {
    let resolved_locks = metadata.total_locks.saturating_sub(live_locks);
    if resolved_locks > 0 {
        TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
            .with_label_values(&["resolved"])
            .inc_by(resolved_locks as u64);
    }
    if live_locks > 0 {
        TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
            .with_label_values(&["live"])
            .inc_by(live_locks as u64);
        warn!(
            "{} active resolve txn file locks completed with live locks",
            metadata.tag;
            "source" => metadata.source.as_str(),
            "total_locks" => metadata.total_locks,
            "resolved_locks" => resolved_locks,
            "live_locks" => live_locks,
            "min_age_ms" => metadata.min_age_ms,
            "max_age_ms" => metadata.max_age_ms,
        );
    } else {
        info!("{} active resolve txn file locks completed", metadata.tag;
            "source" => metadata.source.as_str(),
            "total_locks" => metadata.total_locks,
            "resolved_locks" => resolved_locks,
            "live_locks" => live_locks,
            "min_age_ms" => metadata.min_age_ms,
            "max_age_ms" => metadata.max_age_ms,
        );
    }
    observe_resolve_duration(start);
}

fn record_resolve_error<E>(metadata: ResolveTaskMetadata, start: Instant, err: E)
where
    E: fmt::Debug,
{
    TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
        .with_label_values(&["error"])
        .inc_by(metadata.total_locks as u64);
    error!("{} active resolve txn file locks failed", metadata.tag;
        "source" => metadata.source.as_str(),
        "total_locks" => metadata.total_locks,
        "min_age_ms" => metadata.min_age_ms,
        "max_age_ms" => metadata.max_age_ms,
        "err" => ?err,
    );
    observe_resolve_duration(start);
}

fn record_resolve_panic(
    metadata: ResolveTaskMetadata,
    start: Instant,
    panic_payload: Box<dyn Any + Send>,
) {
    TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
        .with_label_values(&["panic"])
        .inc_by(metadata.total_locks as u64);
    error!("{} active resolve txn file locks panicked", metadata.tag;
        "source" => metadata.source.as_str(),
        "total_locks" => metadata.total_locks,
        "min_age_ms" => metadata.min_age_ms,
        "max_age_ms" => metadata.max_age_ms,
        "panic" => panic_payload_message(panic_payload.as_ref()),
    );
    observe_resolve_duration(start);
    debug_assert!(false, "txn file lock resolve task panicked");
}

fn observe_resolve_duration(start: Instant) {
    TXN_FILE_ACTIVE_RESOLVE_TASK_DURATION_HISTOGRAM
        .observe(start.saturating_elapsed().as_secs_f64());
}

fn panic_payload_message(panic_payload: &(dyn Any + Send)) -> String {
    if let Some(message) = panic_payload.downcast_ref::<&'static str>() {
        return (*message).to_owned();
    }
    if let Some(message) = panic_payload.downcast_ref::<String>() {
        return message.clone();
    }
    "Box<Any>".to_owned()
}

fn convert_lock_info(mut lock: kvrpcpb::LockInfo) -> ProtoLockInfo {
    ProtoLockInfo {
        primary_lock: lock.take_primary_lock(),
        lock_version: lock.get_lock_version(),
        key: lock.take_key(),
        lock_ttl: lock.get_lock_ttl(),
        txn_size: lock.get_txn_size(),
        lock_type: lock.get_lock_type() as i32,
        lock_for_update_ts: lock.get_lock_for_update_ts(),
        use_async_commit: lock.get_use_async_commit(),
        min_commit_ts: lock.get_min_commit_ts(),
        secondaries: lock.take_secondaries().into_iter().collect(),
        duration_to_last_update_ms: lock.get_duration_to_last_update_ms(),
        is_txn_file: lock.get_is_txn_file(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex as StdMutex, mpsc},
        thread,
        time::Duration as StdDuration,
    };

    use rfstore::store::ResolveScheduleCheck;
    use security::SecurityConfig;
    use tikv_util::worker::dummy_scheduler;
    use tokio::{runtime::Builder, sync::oneshot, time::timeout};

    use super::*;

    static TEST_GUARD: StdMutex<()> = StdMutex::new(());

    fn block_on<F>(future: F) -> F::Output
    where
        F: std::future::Future,
    {
        Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn wait_until(timeout: StdDuration, mut condition: impl FnMut() -> bool) {
        let start = std::time::Instant::now();
        while start.elapsed() < timeout {
            if condition() {
                return;
            }
            thread::sleep(StdDuration::from_millis(10));
        }
        panic!("condition not met within {:?}", timeout);
    }

    fn build_task(region_id: u64) -> ResolveTxnFileLocksTask {
        let mut lock = kvrpcpb::LockInfo::default();
        lock.set_primary_lock(b"primary".to_vec());
        lock.set_key(b"key".to_vec());
        lock.set_lock_version(1);
        ResolveTxnFileLocksTask {
            tag: Default::default(),
            region_id,
            source: ResolveSource::AutoSplit,
            locks: vec![lock],
        }
    }

    fn build_runner(
        scheduler: TxnFileLockResolveScheduler,
        limiter: TxnFileLockResolveLimiter,
    ) -> TxnFileLockResolverRunner {
        TxnFileLockResolverRunner::new(
            vec!["127.0.0.1:2379".to_owned()],
            SecurityConfig::default(),
            scheduler,
            limiter,
        )
    }

    fn schedule_task(
        scheduler: &TxnFileLockResolveScheduler,
        region_id: u64,
        rate_limit: StdDuration,
    ) {
        assert_eq!(
            scheduler
                .schedule(build_task(region_id), rate_limit)
                .unwrap(),
            rfstore::store::ResolveScheduleOutcome::Scheduled
        );
    }

    #[test]
    fn test_run_cancels_region_on_init_failure() {
        let _guard = TEST_GUARD.lock().unwrap();
        let (raw_scheduler, _receiver) = dummy_scheduler();
        let scheduler = TxnFileLockResolveScheduler::new(raw_scheduler);
        let limiter = TxnFileLockResolveLimiter::new(1);
        let mut runner = build_runner(scheduler.clone(), limiter);
        runner.test_state.force_init_error = true;
        let rate_limit = StdDuration::from_millis(50);

        let task = build_task(1);
        schedule_task(&scheduler, task.region_id, rate_limit);
        let error_before = TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
            .with_label_values(&["error"])
            .get();

        runner.run(task);

        assert_eq!(scheduler.check(1), ResolveScheduleCheck::Ready);
        assert_eq!(
            TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
                .with_label_values(&["error"])
                .get(),
            error_before + 1
        );
    }

    #[test]
    fn test_cooldown_starts_after_spawned_future_completes() {
        let _guard = TEST_GUARD.lock().unwrap();
        let (raw_scheduler, _receiver) = dummy_scheduler();
        let scheduler = TxnFileLockResolveScheduler::new(raw_scheduler);
        let limiter = TxnFileLockResolveLimiter::new(1);
        let mut runner = build_runner(scheduler.clone(), limiter);
        let rate_limit = StdDuration::from_millis(50);

        let (started_tx, started_rx) = mpsc::channel();
        let (finish_tx, finish_rx) = oneshot::channel();
        let finish_rx = Arc::new(StdMutex::new(Some(finish_rx)));
        runner.test_state.resolve_task = Some(Arc::new(move |_task| {
            let started_tx = started_tx.clone();
            let finish_rx = finish_rx.lock().unwrap().take().unwrap();
            Box::pin(async move {
                started_tx.send(()).unwrap();
                finish_rx.await.unwrap();
                Ok(0)
            })
        }));

        let task = build_task(2);
        schedule_task(&scheduler, task.region_id, rate_limit);

        runner.run(task);
        started_rx.recv_timeout(StdDuration::from_secs(1)).unwrap();
        assert_eq!(scheduler.check(2), ResolveScheduleCheck::Inflight);

        finish_tx.send(()).unwrap();
        wait_until(StdDuration::from_secs(1), || {
            matches!(
                scheduler.check(2),
                ResolveScheduleCheck::RateLimited { remaining } if remaining > StdDuration::ZERO
            )
        });
    }

    #[test]
    fn test_running_task_gauge_tracks_spawned_future_lifetime() {
        let _guard = TEST_GUARD.lock().unwrap();
        let (raw_scheduler, _receiver) = dummy_scheduler();
        let scheduler = TxnFileLockResolveScheduler::new(raw_scheduler);
        let limiter = TxnFileLockResolveLimiter::new(1);
        let mut runner = build_runner(scheduler.clone(), limiter);
        let rate_limit = StdDuration::from_millis(50);

        let baseline = TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS.get();
        let (started_tx, started_rx) = mpsc::channel();
        let (finish_tx, finish_rx) = oneshot::channel();
        let finish_rx = Arc::new(StdMutex::new(Some(finish_rx)));
        runner.test_state.resolve_task = Some(Arc::new(move |_task| {
            let started_tx = started_tx.clone();
            let finish_rx = finish_rx.lock().unwrap().take().unwrap();
            Box::pin(async move {
                started_tx.send(()).unwrap();
                finish_rx.await.unwrap();
                Ok(0)
            })
        }));

        let task = build_task(3);
        schedule_task(&scheduler, task.region_id, rate_limit);

        runner.run(task);
        started_rx.recv_timeout(StdDuration::from_secs(1)).unwrap();
        assert_eq!(TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS.get(), baseline + 1);

        finish_tx.send(()).unwrap();
        wait_until(StdDuration::from_secs(1), || {
            TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS.get() == baseline
        });
    }

    #[test]
    fn test_panic_in_spawned_task_counts_panic_and_enters_cooldown() {
        let _guard = TEST_GUARD.lock().unwrap();
        let (raw_scheduler, _receiver) = dummy_scheduler();
        let scheduler = TxnFileLockResolveScheduler::new(raw_scheduler);
        let limiter = TxnFileLockResolveLimiter::new(1);
        let mut runner = build_runner(scheduler.clone(), limiter.clone());
        let rate_limit = StdDuration::from_millis(50);
        let panic_before = TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
            .with_label_values(&["panic"])
            .get();

        runner.test_state.resolve_task = Some(Arc::new(move |_task| {
            Box::pin(async move {
                panic!("resolve task panic");
                #[allow(unreachable_code)]
                Ok(0)
            })
        }));

        let task = build_task(4);
        schedule_task(&scheduler, task.region_id, rate_limit);

        runner.run(task);

        wait_until(StdDuration::from_secs(1), || {
            matches!(
                scheduler.check(4),
                ResolveScheduleCheck::RateLimited { remaining } if remaining > StdDuration::ZERO
            )
        });
        assert_eq!(
            TXN_FILE_ACTIVE_RESOLVE_LOCKS_TOTAL
                .with_label_values(&["panic"])
                .get(),
            panic_before + 1
        );
        assert_eq!(TXN_FILE_ACTIVE_RESOLVE_RUNNING_TASKS.get(), 0);

        let _permit = block_on(async {
            timeout(StdDuration::from_secs(1), limiter.acquire())
                .await
                .unwrap()
                .unwrap()
        });
    }

    #[test]
    fn test_queued_future_dropped_before_first_poll_cancels_without_cooldown() {
        let _guard = TEST_GUARD.lock().unwrap();
        let (raw_scheduler, _receiver) = dummy_scheduler();
        let scheduler = TxnFileLockResolveScheduler::new(raw_scheduler);
        let limiter = TxnFileLockResolveLimiter::new(1);
        let mut runner = build_runner(scheduler.clone(), limiter);
        let rate_limit = StdDuration::from_millis(50);

        runner.ensure_runtime().unwrap();
        let runtime = runner.runtime.as_ref().unwrap();
        let (blocker_started_tx, blocker_started_rx) = mpsc::channel();
        for _ in 0..2 {
            let blocker_started_tx = blocker_started_tx.clone();
            runtime.spawn(async move {
                blocker_started_tx.send(()).unwrap();
                std::thread::sleep(StdDuration::from_millis(200));
            });
        }
        blocker_started_rx
            .recv_timeout(StdDuration::from_secs(1))
            .unwrap();
        blocker_started_rx
            .recv_timeout(StdDuration::from_secs(1))
            .unwrap();

        let task = build_task(5);
        schedule_task(&scheduler, task.region_id, rate_limit);
        runner.run(task);

        runner
            .runtime
            .take()
            .unwrap()
            .shutdown_timeout(StdDuration::from_millis(10));

        wait_until(StdDuration::from_secs(1), || {
            scheduler.check(5) == ResolveScheduleCheck::Ready
        });
    }
}
