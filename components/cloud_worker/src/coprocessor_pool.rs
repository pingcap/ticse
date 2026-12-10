// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Worker-owned execution and cancellation for HTTP remote coprocessor tasks.

use std::{
    collections::HashMap,
    future::Future,
    panic::AssertUnwindSafe,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU8, Ordering},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use futures::{
    FutureExt,
    future::{AbortHandle, Abortable, pending, poll_fn},
};
use kvproto::kvrpcpb::CommandPri;
use tikv::{
    config::{FairnessConfig, UnifiedReadPoolConfig},
    read_pool::{
        ReadPool, ReadPoolError, ReadPoolHandle, ReadPoolTaskOptions, build_keyspace_fair_read_pool,
    },
};
use tikv_util::{
    config::ReadableSize,
    deadline::Deadline,
    sys::thread::StdThreadBuildWrapper,
    yatp_pool::{
        KeyspaceQueuePolicy,
        cop_fairness::{CopFairness, CopRequest},
    },
};

const POOL_NAME: &str = "cop-worker";
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(1);

fn start_maintenance(
    interval: Duration,
    mut maintain: impl FnMut() + Send + 'static,
) -> (mpsc::Sender<()>, JoinHandle<()>) {
    let (stop, receiver) = mpsc::channel();
    let thread = thread::Builder::new()
        .name("cop-worker-maintenance".into())
        .spawn_wrapper(move || {
            while let Err(mpsc::RecvTimeoutError::Timeout) = receiver.recv_timeout(interval) {
                maintain();
            }
        })
        .unwrap();
    (stop, thread)
}

pub(crate) fn pool_config(
    fairness: FairnessConfig,
    threads: usize,
    enable_keyspace_metrics: bool,
) -> Result<UnifiedReadPoolConfig, Box<dyn std::error::Error>> {
    fairness.validate_scheduling("coprocessor-fairness")?;
    if fairness.max_read_cpu_ratio != 0.0 {
        return Err(
            "coprocessor-fairness.max-read-cpu-ratio must be 0: worker CPU caps are unsupported"
                .into(),
        );
    }
    if threads == 0 {
        return Err(
            "coprocessor fair pool requires a positive effective worker thread count".into(),
        );
    }
    let config = UnifiedReadPoolConfig {
        min_thread_count: threads,
        max_thread_count: threads,
        enable_yatp_keyspace_metrics: enable_keyspace_metrics,
        keyspace_fairness: fairness,
        ..Default::default()
    };
    if config.stack_size < ReadableSize::mb(2) {
        return Err("coprocessor fair pool stack size must be at least 2 MiB".into());
    }
    Ok(config)
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum ExecutionError {
    #[error("{0}")]
    Pool(#[from] ReadPoolError),
    #[error("coprocessor deadline exceeded")]
    Deadline,
    #[error("coprocessor execution cancelled")]
    Cancelled,
    #[error("coprocessor execution panicked")]
    Panicked,
    #[error("coprocessor pool stopped")]
    Stopped,
}

struct State {
    handle: Option<ReadPoolHandle>,
    next_id: u64,
    tasks: HashMap<u64, AbortHandle>,
}

struct Shared {
    state: Mutex<State>,
    drained: Condvar,
}

/// Only this synchronous service owner can destroy the pool. Shutdown first
/// closes admission, cancels and drains tasks, then joins maintenance and YATP.
pub(crate) struct CoprocessorPool {
    pool: ReadPool,
    handle: CoprocessorPoolHandle,
    stop_maintenance: mpsc::Sender<()>,
    maintenance: Option<JoinHandle<()>>,
}

#[derive(Clone)]
pub(crate) struct CoprocessorPoolHandle {
    pub(super) cop_fairness: Option<Arc<CopFairness>>,
    pub(super) task_limit: usize,
    shared: Arc<Shared>,
    runtime: tokio::runtime::Handle,
}

impl CoprocessorPool {
    pub fn new(
        fairness: FairnessConfig,
        threads: usize,
        enable_keyspace_metrics: bool,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        Self::with_name(
            POOL_NAME,
            fairness,
            threads,
            enable_keyspace_metrics,
            runtime,
        )
    }

    fn with_name(
        name: &str,
        fairness: FairnessConfig,
        threads: usize,
        enable_keyspace_metrics: bool,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        // Reuse the effective count used to construct the Tokio runtime.
        let config = pool_config(fairness, threads, enable_keyspace_metrics)
            .expect("invalid coprocessor fairness configuration");
        // Offloaded requests are typically large. Keep ready slices in FIFO
        // order within each keyspace instead of favoring newly started queries.
        let pool = build_keyspace_fair_read_pool(name, &config, KeyspaceQueuePolicy::Fifo);
        let read_handle = pool.handle();
        let handle = CoprocessorPoolHandle {
            cop_fairness: read_handle.cop_fairness().cloned(),
            task_limit: read_handle.cop_task_limit(),
            shared: Arc::new(Shared {
                state: Mutex::new(State {
                    handle: Some(read_handle.clone()),
                    next_id: 0,
                    tasks: HashMap::new(),
                }),
                drained: Condvar::new(),
            }),
            runtime,
        };
        let (stop_maintenance, maintenance) = start_maintenance(MAINTENANCE_INTERVAL, move || {
            read_handle.maintain_keyspaces_if_needed();
        });
        Self {
            pool,
            handle,
            stop_maintenance,
            maintenance: Some(maintenance),
        }
    }

    pub fn handle(&self) -> CoprocessorPoolHandle {
        self.handle.clone()
    }
}

impl Drop for CoprocessorPool {
    fn drop(&mut self) {
        let shared = &self.handle.shared;
        let mut state = shared.state.lock().unwrap();
        state.handle.take();
        for abort in state.tasks.values() {
            abort.abort();
        }
        while !state.tasks.is_empty() {
            state = shared.drained.wait(state).unwrap();
        }
        drop(state);
        let _ = self.stop_maintenance.send(());
        if let Some(maintenance) = self.maintenance.take() {
            maintenance.join().unwrap();
        }
        // Joining after draining also finishes the read pool's per-task accounting.
        if let ReadPool::Yatp { pool, .. } = &self.pool {
            pool.shutdown();
        }
    }
}

struct TaskCompletion {
    shared: Arc<Shared>,
    id: u64,
}

impl Drop for TaskCompletion {
    fn drop(&mut self) {
        self.shared.state.lock().unwrap().tasks.remove(&self.id);
        self.shared.drained.notify_all();
    }
}

struct CancelOnDrop(AbortHandle);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Snapshot construction awaits non-abortable blocking txn-file and IA-meta
/// operations. Once started, it must drain before releasing resource owners.
#[derive(Clone)]
pub(crate) struct ExecutionControl {
    phase: Arc<AtomicU8>,
    abort: AbortHandle,
    deadline: Deadline,
}

#[repr(u8)]
// Queued -> Preparing (snapshot only) -> Executing (prefetch, scan, encode)
// -> Finished. Queued/Executing can be cancelled. Preparing drains and checks
// cancellation on exit. Finished has already selected its terminal outcome.
enum ExecutionPhase {
    Queued,
    Preparing,
    Executing,
    Finished,
}

impl ExecutionControl {
    pub fn begin_preparation(&self) {
        self.phase
            .store(ExecutionPhase::Preparing as u8, Ordering::Relaxed);
    }

    pub fn finish_preparation(&self) -> Result<(), ExecutionError> {
        self.phase
            .store(ExecutionPhase::Executing as u8, Ordering::Relaxed);
        self.check()
    }

    /// The handler has selected a terminal response or error. Do not replace
    /// it after it has recorded the corresponding outcome.
    pub fn finish(&self) {
        self.phase
            .store(ExecutionPhase::Finished as u8, Ordering::Relaxed);
    }

    pub fn check(&self) -> Result<(), ExecutionError> {
        let phase = self.phase.load(Ordering::Relaxed);
        if phase == ExecutionPhase::Preparing as u8 || phase == ExecutionPhase::Finished as u8 {
            return Ok(());
        }
        if self.abort.is_aborted() {
            return Err(ExecutionError::Cancelled);
        }
        self.deadline
            .check()
            .map(|_| ())
            .map_err(|_| ExecutionError::Deadline)
    }
}

impl CoprocessorPoolHandle {
    /// Schedules the whole request, including preparation. Queued requests can
    /// be cancelled before their first poll. Started snapshot construction
    /// retains its owners until it finishes, including during pool shutdown.
    /// Each submission has independent cancellation even if task IDs coincide.
    pub async fn execute_request<F, T>(
        &self,
        keyspace_id: u32,
        task_id: u64,
        deadline: Deadline,
        scan: Option<Arc<CopRequest>>,
        build: impl FnOnce(ExecutionControl) -> F,
    ) -> Result<T, ExecutionError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let (abort, registration) = AbortHandle::new_pair();
        let control = ExecutionControl {
            phase: Arc::new(AtomicU8::new(ExecutionPhase::Queued as u8)),
            abort: abort.clone(),
            deadline,
        };
        let future = build(control.clone());
        let (handle, completion) = {
            let mut state = self.shared.state.lock().unwrap();
            let handle = state.handle.clone().ok_or(ExecutionError::Stopped)?;
            let id = state.next_id;
            state.next_id += 1;
            state.tasks.insert(id, abort.clone());
            (
                handle,
                TaskCompletion {
                    shared: self.shared.clone(),
                    id,
                },
            )
        };
        let _cancel = CancelOnDrop(abort);
        let runtime = self.runtime.clone();
        // Fix the timer before enqueueing. An expired queued task never polls
        // the request, and queue wait cannot extend the original deadline.
        let expires = tokio::time::Instant::now() + deadline.check().unwrap_or_default();
        let execution = async move {
            let mut future = std::pin::pin!(future);
            let mut cancelled = std::pin::pin!(Abortable::new(pending::<()>(), registration));
            let mut expired = std::pin::pin!(tokio::time::sleep_until(expires));
            poll_fn(|cx| {
                // Register both wakes even while preparation is protected.
                // Cancellation never interrupts a synchronous poll.
                let _ = cancelled.as_mut().poll(cx);
                let _ = expired.as_mut().poll(cx);
                if let Err(err) = control.check() {
                    return std::task::Poll::Ready(Err(err));
                }
                future
                    .as_mut()
                    .poll(cx)
                    .map(|result| control.check().map(|_| result))
            })
            .await
        };
        let mut execution = Some(Box::pin(AssertUnwindSafe(execution).catch_unwind()));
        let task = async move {
            let _completion = completion;
            poll_fn(move |cx| {
                // This thread-local guard ends after each poll, before a task
                // can resume on another YATP thread. DFS/IA can use Tokio IO.
                let _runtime = runtime.enter();
                kvengine::ia::ia_file::with_cop_worker_read_context(keyspace_id, || {
                    let result = execution.as_mut().unwrap().as_mut().poll(cx);
                    if result.is_ready() {
                        // Drop with the same contexts used for execution polls.
                        execution.take();
                    }
                    result
                })
            })
            .await
            .map_err(|_| ExecutionError::Panicked)?
        };
        handle
            .spawn_handle_with_options(
                task,
                CommandPri::Normal,
                keyspace_id,
                task_id,
                ReadPoolTaskOptions::default().with_cop_request(scan),
            )
            .await?
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use futures::executor::block_on;
    use tikv_util::memory::MemoryLimiter;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tracker::{
        GLOBAL_TRACKERS, RequestInfo, RequestType, get_tls_tracker_token, set_tls_tracker_token,
    };

    use super::*;

    impl CoprocessorPoolHandle {
        async fn execute<F, T>(
            &self,
            keyspace_id: u32,
            task_id: u64,
            deadline: Deadline,
            future: F,
        ) -> Result<T, ExecutionError>
        where
            F: Future<Output = T> + Send + 'static,
            T: Send + 'static,
        {
            self.execute_request(keyspace_id, task_id, deadline, None, |_| future)
                .await
        }
    }

    fn runtime(threads: usize) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .unwrap()
    }

    fn pool(runtime: &tokio::runtime::Runtime, threads: usize) -> CoprocessorPool {
        static ID: AtomicUsize = AtomicUsize::new(0);
        CoprocessorPool::with_name(
            &format!("cop-worker-test-{}", ID.fetch_add(1, Ordering::Relaxed)),
            FairnessConfig {
                enabled: true,
                max_tasks_per_keyspace: 2,
                ..Default::default()
            },
            threads,
            true,
            runtime.handle().clone(),
        )
    }

    fn deadline() -> Deadline {
        Deadline::from_now(Duration::from_secs(10))
    }

    // Wait for submission without relying on how quickly a future gets polled.
    fn wait_tasks(handle: &CoprocessorPoolHandle, count: usize) {
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while handle.shared.state.lock().unwrap().tasks.len() != count {
            assert!(
                std::time::Instant::now() < until,
                "task count did not reach {}",
                count
            );
            thread::yield_now();
        }
    }

    fn wait_admitted_tasks(handle: &CoprocessorPoolHandle, count: i64) {
        let running = match handle.shared.state.lock().unwrap().handle.as_ref().unwrap() {
            ReadPoolHandle::Yatp { running_tasks, .. } => running_tasks.clone(),
            _ => unreachable!(),
        };
        let until = std::time::Instant::now() + Duration::from_secs(5);
        while running.get() != count {
            assert!(
                std::time::Instant::now() < until,
                "admission did not complete"
            );
            thread::yield_now();
        }
    }

    struct Dropped(mpsc::Sender<()>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    #[test]
    fn test_fairness_config_validation_and_roundtrip() {
        let mut config = crate::Config::default();
        config.validate().unwrap();
        assert!(!config.coprocessor_fairness.enabled);
        assert!(!config.coprocessor_keyspace_metrics);
        assert_eq!(config.coprocessor_fairness, FairnessConfig::default());
        assert_eq!(config.coprocessor_fairness.max_tasks_per_keyspace, 65536);
        assert_eq!(config.coprocessor_fairness.max_time_slice_us, 1000);
        assert!(config.coprocessor_fairness.use_wall_time);
        config.coprocessor_fairness.enabled = true;
        config.coprocessor_fairness.cop.mode =
            tikv_util::yatp_pool::cop_fairness::CopFairnessMode::Enforce;
        config.coprocessor_keyspace_metrics = true;
        let serialized = toml::to_string(&config).unwrap();
        assert!(serialized.contains("[coprocessor-fairness]"));
        assert_eq!(
            toml::from_str::<crate::Config>(&serialized).unwrap(),
            config
        );
        for ratio in [0.1, -0.1, f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            let mut invalid = config.clone();
            invalid.coprocessor_fairness.max_read_cpu_ratio = ratio;
            assert!(invalid.validate().is_err());
        }
        for slice in [0, 99, 100_001, u64::MAX] {
            let mut invalid = config.clone();
            invalid.coprocessor_fairness.max_time_slice_us = slice;
            assert!(invalid.validate().is_err());
        }
        for tasks in [0, 1] {
            let mut invalid = config.clone();
            invalid.coprocessor_fairness.max_tasks_per_keyspace = tasks;
            assert!(invalid.validate().is_err());
        }
        for max_active_keyspaces in [0, 2, 16, 32] {
            let mut active = config.clone();
            active.coprocessor_fairness.max_active_keyspaces = max_active_keyspaces;
            active.validate().unwrap();
            assert_eq!(
                toml::from_str::<crate::Config>(&toml::to_string(&active).unwrap()).unwrap(),
                active
            );
            assert_eq!(
                pool_config(active.coprocessor_fairness, 1, true)
                    .unwrap()
                    .keyspace_fairness
                    .max_active_keyspaces,
                max_active_keyspaces
            );
        }
        for max_active_keyspaces in [1, 33, usize::MAX] {
            let mut invalid = config.clone();
            invalid.coprocessor_fairness.max_active_keyspaces = max_active_keyspaces;
            assert!(invalid.validate().is_err());
        }
        config.coprocessor_fairness.slice_precharge_us = 1_000_001;
        assert!(config.validate().is_err());
        pool_config(FairnessConfig::default(), 0, false).unwrap_err();
        assert_eq!(
            pool_config(FairnessConfig::default(), 17, false)
                .unwrap()
                .max_thread_count,
            17
        );
        for enabled in [false, true] {
            assert_eq!(
                pool_config(FairnessConfig::default(), 1, enabled)
                    .unwrap()
                    .enable_yatp_keyspace_metrics,
                enabled
            );
        }
    }

    #[test]
    fn test_explicit_threads_tokio_io_and_tracker_context() {
        let runtime = runtime(2);
        let pool = pool(&runtime, 2);
        let handle = pool.handle();
        assert_eq!(
            handle
                .shared
                .state
                .lock()
                .unwrap()
                .handle
                .as_ref()
                .unwrap()
                .get_normal_pool_size(),
            2
        );
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = runtime.spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut data = [0; 4];
            stream.read_exact(&mut data).await.unwrap();
            assert_eq!(&data, b"ping");
            stream.write_all(b"pong").await.unwrap();
        });
        let token = GLOBAL_TRACKERS.insert(tracker::Tracker::new(RequestInfo::new(
            &Default::default(),
            RequestType::Unknown,
            0,
        )));
        let previous = get_tls_tracker_token();
        set_tls_tracker_token(token);
        let future = tracker::TrackedFuture::new(async move {
            handle
                .execute(41, 0, deadline(), async move {
                    assert_eq!(get_tls_tracker_token(), token);
                    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
                    stream.write_all(b"ping").await.unwrap();
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    let mut data = [0; 4];
                    stream.read_exact(&mut data).await.unwrap();
                    assert_eq!(get_tls_tracker_token(), token);
                    data
                })
                .await
        });
        set_tls_tracker_token(previous);
        assert_eq!(&runtime.block_on(future).unwrap(), b"pong");
        assert_eq!(get_tls_tracker_token(), previous);
        runtime.block_on(server).unwrap();
        drop(pool);
        GLOBAL_TRACKERS.remove(token);
    }

    #[test]
    fn test_keyspace_metrics_can_be_disabled_without_disabling_fairness() {
        let runtime = runtime(1);
        for enabled in [false, true] {
            let name = format!("cop-worker-metrics-{enabled}");
            let pool = CoprocessorPool::with_name(
                &name,
                FairnessConfig {
                    enabled: true,
                    ..Default::default()
                },
                1,
                enabled,
                runtime.handle().clone(),
            );
            assert_eq!(
                runtime
                    .block_on(pool.handle().execute(1, 7, deadline(), async { 42 }))
                    .unwrap(),
                42
            );
            let exported = prometheus::gather()
                .iter()
                .filter(|family| {
                    family.get_name()
                        == "tikv_yatp_pool_keyspace_task_dispatch_wait_duration_seconds"
                })
                .flat_map(|family| family.get_metric())
                .any(|metric| {
                    metric
                        .get_label()
                        .iter()
                        .any(|label| label.get_name() == "name" && label.get_value() == name)
                        && metric.get_histogram().get_sample_count() > 0
                });
            assert_eq!(exported, enabled);
        }
    }

    #[test]
    fn test_large_query_keeps_fifo_scheduling_across_requests_and_io_wakes() {
        const NAME: &str = "cop-worker-fifo-query-history";
        let runtime = runtime(1);
        let pool = CoprocessorPool::with_name(
            NAME,
            FairnessConfig {
                enabled: true,
                ..Default::default()
            },
            1,
            true,
            runtime.handle().clone(),
        );
        let handle = pool.handle();
        let (started_tx, started_rx) = mpsc::channel();
        let (wake_tx, wake_rx) = tokio::sync::oneshot::channel();
        let request_handle = handle.clone();
        let request = runtime.spawn(async move {
            request_handle
                .execute(1, 42, deadline(), async move {
                    // Exceed both multilevel thresholds in a single poll.
                    thread::sleep(Duration::from_millis(110));
                    yatp::task::future::yield_to_scheduler().await;
                    started_tx.send(()).unwrap();
                    wake_rx.await.unwrap();
                })
                .await
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        // The sole YATP thread must finish accounting the long poll before
        // another request with the same query ID is submitted.
        runtime
            .block_on(handle.execute(2, 0, deadline(), async {}))
            .unwrap();
        runtime
            .block_on(handle.execute(1, 42, deadline(), async {}))
            .unwrap();
        wake_tx.send(()).unwrap();
        runtime.block_on(request).unwrap().unwrap();
        drop(pool); // Join the worker and flush its poll metrics.

        let polls = |level| {
            yatp::metrics::TASK_POLL_DURATION
                .with_label_values(&[NAME, level])
                .get_sample_count()
        };
        assert_eq!(polls("1"), 0, "FIFO must not demote query polls");
        assert_eq!(polls("2"), 0, "FIFO must not demote query polls");
        assert!(polls("0") >= 5, "missing worker poll metrics");
    }

    #[test]
    fn test_queued_deadline_does_not_poll_request() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let handle = pool.handle();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let blocker_handle = handle.clone();
        let blocker = runtime.spawn(async move {
            blocker_handle
                .execute(1, 0, deadline(), async move {
                    started_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                })
                .await
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let (dropped_tx, dropped_rx) = mpsc::channel();
        let owned = Dropped(dropped_tx);
        let queued = runtime.spawn(async move {
            handle
                .execute(
                    2,
                    0,
                    Deadline::from_now(Duration::from_millis(10)),
                    async move {
                        let _owned = owned;
                        panic!("expired request must not be polled");
                    },
                )
                .await
        });
        wait_tasks(&pool.handle(), 2);
        thread::sleep(Duration::from_millis(30));
        assert!(dropped_rx.try_recv().is_err());
        release_tx.send(()).unwrap();
        runtime.block_on(blocker).unwrap().unwrap();
        assert!(matches!(
            runtime.block_on(queued).unwrap(),
            Err(ExecutionError::Deadline)
        ));
        dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(pool);
    }

    #[test]
    fn test_cancellation_holds_resources_until_poll_finishes() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let handle = pool.handle();
        let limiter = MemoryLimiter::new(1024, None);
        let memory = limiter.acquire(512).unwrap();
        let permits = crate::worker_limiter::WorkerLimiter::new(
            0.0,
            0.0,
            0.0,
            Duration::from_secs(10),
            100,
            crate::worker_limiter::WorkerType::Coprocessor,
        );
        let _other_permit = runtime.block_on(permits.acquire_permit(1)).unwrap();
        let permit = runtime.block_on(permits.acquire_permit(1)).unwrap();
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (dropped_tx, dropped_rx) = mpsc::channel();
        let owned = Dropped(dropped_tx);
        let task = runtime.spawn(async move {
            handle
                .execute(1, 0, deadline(), async move {
                    let _memory = memory;
                    let _permit = permit;
                    let _owned = owned;
                    started_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    futures::future::pending::<()>().await;
                })
                .await
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        task.abort();
        assert!(runtime.block_on(task).unwrap_err().is_cancelled());
        assert!(dropped_rx.try_recv().is_err());
        assert!(limiter.acquire(513).is_err());
        assert!(
            runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_millis(10), permits.acquire_permit(1)).await
                })
                .is_err()
        );
        release_tx.send(()).unwrap();
        dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        wait_tasks(&pool.handle(), 0);
        limiter.acquire(1024).unwrap();
        assert!(
            runtime
                .block_on(async {
                    tokio::time::timeout(Duration::from_secs(1), permits.acquire_permit(1)).await
                })
                .unwrap()
                .is_some()
        );
        drop(pool);
    }

    #[test]
    fn test_preparation_drains_before_cancel_deadline_or_shutdown_releases_resources() {
        #[derive(Clone, Copy)]
        enum Stop {
            Cancel,
            Deadline,
            Shutdown,
        }
        for stop in [Stop::Cancel, Stop::Deadline, Stop::Shutdown] {
            let runtime = runtime(1);
            let pool = pool(&runtime, 1);
            let handle = pool.handle();
            let memory = MemoryLimiter::new(1024, None);
            let memory_guard = memory.acquire(512).unwrap();
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = runtime.block_on(permits.clone().acquire_owned()).unwrap();
            let (started, started_rx) = mpsc::channel();
            let (release, release_rx) = tokio::sync::oneshot::channel();
            let (finished, finished_rx) = mpsc::channel();
            let request_deadline = if matches!(stop, Stop::Deadline) {
                Deadline::from_now(Duration::from_millis(250))
            } else {
                deadline()
            };
            let request_handle = handle.clone();
            let request = runtime.spawn(async move {
                request_handle
                    .execute_request(1, 0, request_deadline, None, move |control| async move {
                        let _memory = memory_guard;
                        let _permit = permit;
                        control.begin_preparation();
                        started.send(()).unwrap();
                        release_rx.await.unwrap();
                        let error = control.finish_preparation().unwrap_err();
                        assert!(match stop {
                            Stop::Deadline => matches!(error, ExecutionError::Deadline),
                            _ => matches!(error, ExecutionError::Cancelled),
                        });
                        finished.send(()).unwrap();
                        // A cancelled preparation must never enter scan execution.
                        Err::<(), _>(error)
                    })
                    .await
            });
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            // Pending preparation must leave the sole YATP thread available.
            runtime
                .block_on(handle.execute(2, 0, deadline(), async {}))
                .unwrap();
            let mut request = Some(request);
            let mut pool = Some(pool);
            let shutdown = match stop {
                Stop::Cancel => {
                    let request = request.take().unwrap();
                    request.abort();
                    assert!(runtime.block_on(request).unwrap_err().is_cancelled());
                    None
                }
                Stop::Deadline => {
                    thread::sleep(Duration::from_millis(300));
                    None
                }
                Stop::Shutdown => {
                    let pool = pool.take().unwrap();
                    let shutdown = thread::spawn(move || drop(pool));
                    let until = std::time::Instant::now() + Duration::from_secs(5);
                    while handle.shared.state.lock().unwrap().handle.is_some() {
                        assert!(std::time::Instant::now() < until);
                        thread::yield_now();
                    }
                    Some(shutdown)
                }
            };
            // Cancellation wakes the task, but its preparation still owns IO.
            assert!(finished_rx.try_recv().is_err());
            assert!(memory.acquire(513).is_err());
            assert_eq!(permits.available_permits(), 0);
            release.send(()).unwrap();
            finished_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            wait_tasks(&handle, 0);
            assert_eq!(permits.available_permits(), 1);
            memory.acquire(1024).unwrap();
            if let Some(request) = request {
                runtime.block_on(request).unwrap().unwrap_err();
            }
            if let Some(shutdown) = shutdown {
                shutdown.join().unwrap();
            }
        }
    }

    #[test]
    fn test_inflight_deadline_drops_pending_io_and_resources() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let limiter = MemoryLimiter::new(1024, None);
        let memory = limiter.acquire(1024).unwrap();
        let result = runtime.block_on(pool.handle().execute(
            1,
            0,
            Deadline::from_now(Duration::from_millis(20)),
            async move {
                let _memory = memory;
                futures::future::pending::<()>().await;
            },
        ));
        assert!(matches!(result, Err(ExecutionError::Deadline)));
        assert_eq!(limiter.used(), 0);
        drop(pool);
    }

    struct CheckDropContext(mpsc::Sender<bool>);

    impl Drop for CheckDropContext {
        fn drop(&mut self) {
            let _ = self.0.send(tokio::runtime::Handle::try_current().is_ok());
        }
    }

    #[test]
    fn test_cancellation_drops_pending_future_in_runtime_context() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let handle = pool.handle();
        let (started, started_rx) = mpsc::channel();
        let (dropped, dropped_rx) = mpsc::channel();
        let owned = CheckDropContext(dropped);
        let task = runtime.spawn(async move {
            handle
                .execute(1, 7, deadline(), async move {
                    let _owned = owned;
                    started.send(()).unwrap();
                    futures::future::pending::<()>().await;
                })
                .await
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        task.abort();
        assert!(runtime.block_on(task).unwrap_err().is_cancelled());
        assert!(dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        wait_tasks(&pool.handle(), 0);
    }

    #[test]
    fn test_cancelled_queued_task_releases_resources_without_polling() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let handle = pool.handle();
        let (started, started_rx) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let blocker_handle = handle.clone();
        let blocker = runtime.spawn(async move {
            blocker_handle
                .execute(1, 7, deadline(), async move {
                    started.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                })
                .await
        });
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let memory = MemoryLimiter::new(1024, None);
        let guard = memory.acquire(1024).unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = runtime.block_on(permits.clone().acquire_owned()).unwrap();
        let (dropped, dropped_rx) = mpsc::channel();
        let owned = CheckDropContext(dropped);
        let queued = runtime.spawn(async move {
            // Reusing a query's scheduling ID must not overwrite its sibling's
            // independent cancellation registration.
            handle
                .execute(1, 7, deadline(), async move {
                    let _owned = owned;
                    let _memory = guard;
                    let _permit = permit;
                    panic!("cancelled queued execution must never be polled");
                })
                .await
        });
        wait_admitted_tasks(&pool.handle(), 2);
        queued.abort();
        assert!(runtime.block_on(queued).unwrap_err().is_cancelled());
        assert_eq!(memory.used(), 1024);
        assert_eq!(permits.available_permits(), 0);
        assert_eq!(
            dropped_rx.try_recv().unwrap_err(),
            mpsc::TryRecvError::Empty
        );
        release.send(()).unwrap();
        runtime.block_on(blocker).unwrap().unwrap();
        assert!(dropped_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        wait_tasks(&pool.handle(), 0);
        assert_eq!(memory.used(), 0);
        assert_eq!(permits.available_permits(), 1);
    }

    #[test]
    fn test_admission_is_per_keyspace_and_shutdown_drains_pending_tasks() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let handle = pool.handle();
        let mut tasks = vec![];
        for _ in 0..2 {
            let handle = handle.clone();
            tasks.push(runtime.spawn(async move {
                handle
                    .execute(1, 0, deadline(), futures::future::pending::<()>())
                    .await
            }));
        }
        // Registry insertion precedes admission. Wait for the read-pool gauge,
        // which is incremented only after the per-keyspace permit is acquired.
        wait_admitted_tasks(&handle, 2);
        runtime
            .block_on(handle.execute(2, 0, deadline(), async {}))
            .unwrap();
        assert!(matches!(
            runtime.block_on(handle.execute(1, 0, deadline(), async {})),
            Err(ExecutionError::Pool(ReadPoolError::UnifiedReadPoolFull))
        ));
        drop(pool);
        for task in tasks {
            assert!(matches!(
                runtime.block_on(task).unwrap(),
                Err(ExecutionError::Cancelled)
            ));
        }
        assert!(matches!(
            block_on(handle.execute(2, 0, deadline(), async {})),
            Err(ExecutionError::Stopped)
        ));
        wait_tasks(&handle, 0);
    }

    #[test]
    fn test_panic_releases_admission_and_pool_remains_usable() {
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let handle = pool.handle();
        assert!(matches!(
            runtime.block_on(handle.execute(1, 0, deadline(), async { panic!("test panic") })),
            Err(ExecutionError::Panicked)
        ));
        assert_eq!(
            runtime
                .block_on(handle.execute(1, 0, deadline(), async { 42 }))
                .unwrap(),
            42
        );
        drop(pool);
    }

    #[test]
    fn test_resource_tag_survives_yields_and_detaches_between_tasks() {
        use resource_metering::{Collector, FutureExt as _, RawRecords};

        struct Records(mpsc::Sender<Arc<RawRecords>>);
        impl Collector for Records {
            fn collect(&self, records: Arc<RawRecords>) {
                let _ = self.0.send(records);
            }
        }
        let runtime = runtime(1);
        let pool = pool(&runtime, 1);
        let (_, registration, factory, recorder) = resource_metering::init_recorder(10, false);
        let (records_tx, records_rx) = mpsc::channel();
        let _collector = registration.register(Box::new(Records(records_tx)), false);
        let mut context = kvproto::kvrpcpb::Context::default();
        context.set_region_id(42);
        context.set_resource_group_tag(b"fair-task-tag".to_vec());
        let handle = pool.handle();
        let task = runtime.spawn(async move {
            handle
                .execute(
                    1,
                    0,
                    deadline(),
                    async move {
                        loop {
                            resource_metering::record_read_keys(7);
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                    .in_resource_metering_tag(factory.new_tag(&context)),
                )
                .await
        });
        let until = std::time::Instant::now() + Duration::from_secs(5);
        let mut read_keys = 0;
        while read_keys < 14 {
            let records = records_rx
                .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
                .unwrap();
            for (tag, record) in &records.records {
                assert_eq!(tag.region_id, 42);
                assert_eq!(tag.extra_attachment.as_slice(), b"fair-task-tag");
                read_keys += record.read_keys;
            }
        }
        task.abort();
        assert!(runtime.block_on(task).unwrap_err().is_cancelled());
        wait_tasks(&pool.handle(), 0);
        // A second attachment on the same execution thread would assert if the
        // first task leaked its resource-metering guard across a poll or drop.
        let factory = resource_metering::ResourceTagFactory::new_for_test();
        runtime
            .block_on(pool.handle().execute(
                2,
                0,
                deadline(),
                async {}.in_resource_metering_tag(factory.new_tag(&Default::default())),
            ))
            .unwrap();
        drop(pool);
        drop(_collector);
        recorder.stop_worker();
    }

    #[test]
    fn test_periodic_maintenance_runs_and_stops_while_idle() {
        let (tick, ticks) = mpsc::channel();
        let (stop, thread) = start_maintenance(Duration::from_millis(10), move || {
            tick.send(()).unwrap();
        });
        // No submissions are needed to drive periodic maintenance.
        for _ in 0..2 {
            ticks.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        stop.send(()).unwrap();
        thread.join().unwrap();
        while ticks.try_recv().is_ok() {}
        assert!(matches!(
            ticks.try_recv(),
            Err(mpsc::TryRecvError::Disconnected)
        ));
    }
}
