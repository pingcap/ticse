// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::{Cell, RefCell},
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use collections::HashMap;
use cpu_time::ThreadTime;
use file_system::{IoType, set_io_type};
use futures::{channel::oneshot, future::TryFutureExt};
use kvproto::kvrpcpb::CommandPri;
use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use pin_project::pin_project;
use prometheus::{IntCounter, IntGauge, local::LocalHistogram};
use thiserror::Error;
use tikv_util::{
    sys::{SysQuota, cpu_time::ProcessStat, thread::ThreadBuildWrapper},
    time::Instant,
    worker::{Runnable, RunnableWithTimer, Scheduler, Worker},
    yatp_pool::{
        self, FuturePool, PoolTicker, ScalableTokioHandle, ScalableTokioRuntime, YatpPoolBuilder,
    },
};
use tracker::TrackedFuture;
use yatp::{
    metrics::MULTILEVEL_LEVEL_ELAPSED, pool::Remote, queue::Extras, task::future::TaskCell,
};

use self::metrics::*;
use crate::{
    config::{UNIFIED_READPOOL_MIN_CONCURRENCY, UnifiedReadPoolConfig},
    storage::kv::{Engine, FlowStatsReporter, destroy_tls_engine, set_tls_engine},
};

// the duration to check auto-scale unified-thread-pool's thread
const READ_POOL_THREAD_CHECK_DURATION: Duration = Duration::from_secs(10);
// consider scale out read pool size if the average thread cpu usage is higher
// than this threshold.
const READ_POOL_THREAD_HIGH_THRESHOLD: f64 = 0.8;
// consider scale in read pool size if the average thread cpu usage is lower
// than this threshold.
const READ_POOL_THREAD_LOW_THRESHOLD: f64 = 0.7;
// avg running tasks per-thread that indicates read-pool is busy
const RUNNING_TASKS_PER_THREAD_THRESHOLD: i64 = 3;
const TOKIO_REPORTER_TICK_CHECK_INTERVAL: Duration = Duration::from_millis(100);
const READ_POOL_TASK_METRICS_FLUSH_INTERVAL: Duration = Duration::from_secs(1);
const READ_POOL_TASK_METRICS_IDLE_DURATION: Duration = Duration::from_secs(600);

pub enum ReadPool {
    FuturePools {
        read_pool_high: FuturePool,
        read_pool_normal: FuturePool,
        read_pool_low: FuturePool,
    },
    Yatp {
        pool: yatp::ThreadPool<TaskCell>,
        running_tasks: IntGauge,
        running_threads: IntGauge,
        max_tasks: Arc<AtomicUsize>,
        pool_size: Arc<AtomicUsize>,
    },
    Tokio {
        runtime: ScalableTokioRuntime,
        running_tasks: IntGauge,
        max_tasks: Arc<AtomicUsize>,
        pool_size: Arc<AtomicUsize>,
        task_monitor: tokio_metrics::TaskMonitor,
        pool_name: String,
    },
}

/// Consumer for read-pool task poll CPU time.
pub trait ReadPoolTaskPollCpuRecorder: fmt::Debug + Send + Sync {
    /// Records thread CPU time consumed by one poll call.
    fn observe_poll_cpu_time(&self, cpu_time: Duration);

    /// Called when read-pool task observation finishes.
    fn finish(&self) {}
}

/// Identifies a read-pool task for per-keyspace task latency metrics.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct ReadPoolTaskMetricsContext {
    keyspace_id: u32,
    task_type: &'static str,
}

impl ReadPoolTaskMetricsContext {
    /// Creates a metrics context with a bounded static task type label.
    pub fn new(keyspace_id: u32, task_type: &'static str) -> Self {
        Self {
            keyspace_id,
            task_type,
        }
    }
}

#[pin_project(PinnedDrop)]
pub struct ObserveReadPoolTaskFuture<F> {
    #[pin]
    delegate: F,
    recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
    task_metrics: Option<ReadPoolTaskMetricsContext>,
    spawn_time: Instant,
    last_poll_end_time: Option<Instant>,
    total_poll_cpu_time: Duration,
    total_wait_time: Duration,
    completed: bool,
}

impl<F> ObserveReadPoolTaskFuture<F> {
    fn new(
        delegate: F,
        recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
        task_metrics: Option<ReadPoolTaskMetricsContext>,
    ) -> Self {
        Self {
            delegate,
            recorder,
            task_metrics,
            spawn_time: Instant::now(),
            last_poll_end_time: None,
            total_poll_cpu_time: Duration::ZERO,
            total_wait_time: Duration::ZERO,
            completed: false,
        }
    }
}

impl<F: Future> Future for ObserveReadPoolTaskFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let observe_metrics = this.task_metrics.is_some();
        let timer = (this.recorder.is_some() || observe_metrics).then(ThreadTime::now);
        let poll_start_time = observe_metrics.then(Instant::now);
        let wait_time = poll_start_time.map(|poll_start_time| {
            if let Some(last_poll_end_time) = this.last_poll_end_time {
                poll_start_time.saturating_duration_since(*last_poll_end_time)
            } else {
                poll_start_time.saturating_duration_since(*this.spawn_time)
            }
        });
        let res = this.delegate.poll(cx);
        let poll_cpu_time = timer.map(|timer| timer.elapsed());
        if let (Some(poll_cpu_time), Some(recorder)) = (poll_cpu_time, this.recorder.as_ref()) {
            recorder.observe_poll_cpu_time(poll_cpu_time);
        }
        if let (Some(task_metrics), Some(poll_start_time), Some(wait_time)) =
            (*this.task_metrics, poll_start_time, wait_time)
        {
            let poll_wall_time = poll_start_time.saturating_elapsed();
            let poll_cpu_time = poll_cpu_time.unwrap_or_default();
            record_read_pool_task_slice_metrics(
                task_metrics,
                poll_cpu_time,
                poll_wall_time,
                wait_time,
            );
            *this.total_poll_cpu_time += poll_cpu_time;
            *this.total_wait_time += wait_time;
            *this.last_poll_end_time = Some(Instant::now());
            if res.is_ready() {
                *this.completed = true;
            }
        }
        res
    }
}

#[pin_project::pinned_drop]
impl<F> PinnedDrop for ObserveReadPoolTaskFuture<F> {
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        if let (Some(task_metrics), Some(last_poll_end_time)) =
            (*this.task_metrics, *this.last_poll_end_time)
        {
            let now = Instant::now();
            let task_wall_time = now.saturating_duration_since(*this.spawn_time);
            let mut task_wait_time = *this.total_wait_time;
            if !*this.completed {
                let pending_wait_time = now.saturating_duration_since(last_poll_end_time);
                task_wait_time += pending_wait_time;
            }
            record_read_pool_task_metrics(
                task_metrics,
                *this.total_poll_cpu_time,
                task_wall_time,
                task_wait_time,
            );
        }
        if let Some(recorder) = this.recorder.as_ref() {
            recorder.finish();
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum ReadPoolTaskMetricScope {
    Task,
    TaskSlice,
}

struct LocalReadPoolTaskMetrics {
    cpu_time: LocalHistogram,
    wall_time: LocalHistogram,
    wait_time: LocalHistogram,
    last_updated_at: Instant,
}

impl LocalReadPoolTaskMetrics {
    fn new(scope: ReadPoolTaskMetricScope, task_metrics: ReadPoolTaskMetricsContext) -> Self {
        let keyspace_id = task_metrics.keyspace_id.to_string();
        let label_values = &[task_metrics.task_type, keyspace_id.as_str()];
        let (cpu_time, wall_time, wait_time) = match scope {
            ReadPoolTaskMetricScope::Task => (
                READ_POOL_TASK_CPU_TIME_HISTOGRAM
                    .with_label_values(label_values)
                    .local(),
                READ_POOL_TASK_WALL_TIME_HISTOGRAM
                    .with_label_values(label_values)
                    .local(),
                READ_POOL_TASK_WAIT_TIME_HISTOGRAM
                    .with_label_values(label_values)
                    .local(),
            ),
            ReadPoolTaskMetricScope::TaskSlice => (
                READ_POOL_TASK_SLICE_CPU_TIME_HISTOGRAM
                    .with_label_values(label_values)
                    .local(),
                READ_POOL_TASK_SLICE_WALL_TIME_HISTOGRAM
                    .with_label_values(label_values)
                    .local(),
                READ_POOL_TASK_SLICE_WAIT_TIME_HISTOGRAM
                    .with_label_values(label_values)
                    .local(),
            ),
        };
        Self {
            cpu_time,
            wall_time,
            wait_time,
            last_updated_at: Instant::now_coarse(),
        }
    }

    fn observe(&mut self, cpu_time: Duration, wall_time: Duration, wait_time: Duration) {
        self.cpu_time.observe(cpu_time.as_secs_f64());
        self.wall_time.observe(wall_time.as_secs_f64());
        self.wait_time.observe(wait_time.as_secs_f64());
        self.last_updated_at = Instant::now_coarse();
    }

    fn flush(&self) {
        self.cpu_time.flush();
        self.wall_time.flush();
        self.wait_time.flush();
    }
}

type LocalReadPoolTaskMetricsKey = (ReadPoolTaskMetricScope, ReadPoolTaskMetricsContext);

thread_local! {
    static LOCAL_READ_POOL_TASK_METRICS: RefCell<HashMap<LocalReadPoolTaskMetricsKey, LocalReadPoolTaskMetrics>> =
        RefCell::new(HashMap::default());
    static LAST_READ_POOL_TASK_METRICS_FLUSH_TIME: Cell<Instant> = Cell::new(Instant::now_coarse());
}

fn record_read_pool_task_metrics(
    task_metrics: ReadPoolTaskMetricsContext,
    cpu_time: Duration,
    wall_time: Duration,
    wait_time: Duration,
) {
    record_read_pool_task_metrics_by_scope(
        ReadPoolTaskMetricScope::Task,
        task_metrics,
        cpu_time,
        wall_time,
        wait_time,
    );
}

fn record_read_pool_task_slice_metrics(
    task_metrics: ReadPoolTaskMetricsContext,
    cpu_time: Duration,
    wall_time: Duration,
    wait_time: Duration,
) {
    record_read_pool_task_metrics_by_scope(
        ReadPoolTaskMetricScope::TaskSlice,
        task_metrics,
        cpu_time,
        wall_time,
        wait_time,
    );
}

fn record_read_pool_task_metrics_by_scope(
    scope: ReadPoolTaskMetricScope,
    task_metrics: ReadPoolTaskMetricsContext,
    cpu_time: Duration,
    wall_time: Duration,
    wait_time: Duration,
) {
    LOCAL_READ_POOL_TASK_METRICS.with(|local_metrics| {
        let mut local_metrics = local_metrics.borrow_mut();
        local_metrics
            .entry((scope, task_metrics))
            .or_insert_with(|| LocalReadPoolTaskMetrics::new(scope, task_metrics))
            .observe(cpu_time, wall_time, wait_time);
        maybe_flush_read_pool_task_metrics(&mut local_metrics);
    });
}

fn maybe_flush_read_pool_task_metrics(
    local_metrics: &mut HashMap<LocalReadPoolTaskMetricsKey, LocalReadPoolTaskMetrics>,
) {
    let need_flush = LAST_READ_POOL_TASK_METRICS_FLUSH_TIME.with(|last_flush_time| {
        let now = Instant::now_coarse();
        if now.saturating_duration_since(last_flush_time.get())
            < READ_POOL_TASK_METRICS_FLUSH_INTERVAL
        {
            return false;
        }
        last_flush_time.set(now);
        true
    });
    if !need_flush {
        return;
    }

    let now = Instant::now_coarse();
    local_metrics.retain(|_, metric| {
        metric.flush();
        now.saturating_duration_since(metric.last_updated_at)
            <= READ_POOL_TASK_METRICS_IDLE_DURATION
    });
    local_metrics.shrink_to_fit();
}

impl ReadPool {
    pub fn handle(&self) -> ReadPoolHandle {
        match self {
            ReadPool::FuturePools {
                read_pool_high,
                read_pool_normal,
                read_pool_low,
            } => ReadPoolHandle::FuturePools {
                read_pool_high: read_pool_high.clone(),
                read_pool_normal: read_pool_normal.clone(),
                read_pool_low: read_pool_low.clone(),
            },
            ReadPool::Yatp {
                pool,
                running_tasks,
                running_threads,
                max_tasks,
                pool_size,
            } => ReadPoolHandle::Yatp {
                remote: pool.remote().clone(),
                running_tasks: running_tasks.clone(),
                running_threads: running_threads.clone(),
                max_tasks: max_tasks.clone(),
                pool_size: pool_size.clone(),
            },
            ReadPool::Tokio {
                runtime,
                running_tasks,
                max_tasks,
                pool_size,
                task_monitor,
                pool_name,
            } => ReadPoolHandle::Tokio {
                // here, the runtime must not be stop or dropped, so it safe
                // to unwrap.
                handle: runtime.handle().unwrap(),
                running_tasks: running_tasks.clone(),
                max_tasks: max_tasks.clone(),
                pool_size: pool_size.clone(),
                task_monitor: task_monitor.clone(),
                pool_name: pool_name.clone(),
            },
        }
    }

    pub fn shutdown(self) {
        if let ReadPool::Tokio { mut runtime, .. } = self {
            runtime.shutdown();
        }
    }
}

#[derive(Clone)]
pub enum ReadPoolHandle {
    FuturePools {
        read_pool_high: FuturePool,
        read_pool_normal: FuturePool,
        read_pool_low: FuturePool,
    },
    Yatp {
        remote: Remote<TaskCell>,
        running_tasks: IntGauge,
        running_threads: IntGauge,
        max_tasks: Arc<AtomicUsize>,
        pool_size: Arc<AtomicUsize>,
    },
    Tokio {
        handle: ScalableTokioHandle,
        running_tasks: IntGauge,
        max_tasks: Arc<AtomicUsize>,
        pool_size: Arc<AtomicUsize>,
        task_monitor: tokio_metrics::TaskMonitor,
        pool_name: String,
    },
}

impl ReadPoolHandle {
    pub fn spawn<F>(&self, f: F, priority: CommandPri, task_id: u64) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_inner(f, priority, task_id)
    }

    pub fn spawn_with_poll_cpu_recorder<F>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        poll_cpu_recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
    ) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_with_poll_cpu_recorder_and_metrics(f, priority, task_id, poll_cpu_recorder, None)
    }

    /// Spawns a read-pool task and records per-keyspace task metrics.
    pub fn spawn_with_metrics<F>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        task_metrics: ReadPoolTaskMetricsContext,
    ) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_with_poll_cpu_recorder_and_metrics(
            f,
            priority,
            task_id,
            None,
            Some(task_metrics),
        )
    }

    /// Spawns a read-pool task with both poll CPU recording and per-keyspace
    /// task metrics.
    pub fn spawn_with_poll_cpu_recorder_and_metrics<F>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        poll_cpu_recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
        task_metrics: Option<ReadPoolTaskMetricsContext>,
    ) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if poll_cpu_recorder.is_some() || task_metrics.is_some() {
            self.spawn_inner(
                ObserveReadPoolTaskFuture::new(f, poll_cpu_recorder, task_metrics),
                priority,
                task_id,
            )
        } else {
            self.spawn_inner(f, priority, task_id)
        }
    }

    fn spawn_inner<F>(&self, f: F, priority: CommandPri, task_id: u64) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_high,
                read_pool_normal,
                read_pool_low,
            } => {
                let pool = match priority {
                    CommandPri::High => read_pool_high,
                    CommandPri::Normal => read_pool_normal,
                    CommandPri::Low => read_pool_low,
                };

                pool.spawn(f)?;
            }
            ReadPoolHandle::Yatp {
                remote,
                running_tasks,
                max_tasks,
                ..
            } => {
                let running_tasks = running_tasks.clone();
                // Note that the running task number limit is not strict.
                // If several tasks are spawned at the same time while the running task number
                // is close to the limit, they may all pass this check and the number of running
                // tasks may exceed the limit.
                if priority != CommandPri::High
                    && running_tasks.get() as usize >= max_tasks.load(Ordering::Relaxed)
                {
                    return Err(ReadPoolError::UnifiedReadPoolFull);
                }

                running_tasks.inc();
                let fixed_level = match priority {
                    CommandPri::High => Some(0),
                    CommandPri::Normal => None,
                    CommandPri::Low => Some(2),
                };
                let extras = Extras::new_multilevel(task_id, fixed_level);
                let task_cell = TaskCell::new(
                    TrackedFuture::new(async move {
                        f.await;
                        running_tasks.dec();
                    }),
                    extras,
                );
                remote.spawn(task_cell);
            }
            ReadPoolHandle::Tokio {
                handle,
                running_tasks,
                max_tasks,
                task_monitor,
                ..
            } => {
                let running_tasks = running_tasks.clone();
                // Note that the running task number limit is not strict.
                // If several tasks are spawned at the same time while the running task number
                // is close to the limit, they may all pass this check and the number of running
                // tasks may exceed the limit.
                if priority != CommandPri::High
                    && running_tasks.get() as usize >= max_tasks.load(Ordering::Relaxed)
                {
                    return Err(ReadPoolError::UnifiedReadPoolFull);
                }
                running_tasks.inc();
                let tracked = TrackedFuture::new(async move {
                    tikv_util::init_task_local(f).await;
                    try_tick_reporter_ticker_if_due();
                    running_tasks.dec();
                });
                // Instrument with tokio-metrics to track schedule wait time
                let instrumented = task_monitor.instrument(tracked);
                handle.spawn(instrumented);
            }
        }
        Ok(())
    }

    pub fn spawn_handle<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_handle_with_poll_cpu_recorder(f, priority, task_id, None)
    }

    /// Spawns a read-pool task with a result handle and per-keyspace task
    /// metrics.
    pub fn spawn_handle_with_metrics<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        task_metrics: ReadPoolTaskMetricsContext,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_handle_with_poll_cpu_recorder_and_metrics(
            f,
            priority,
            task_id,
            None,
            Some(task_metrics),
        )
    }

    /// Spawns a read-pool task with a result handle and optional per-keyspace
    /// task metrics.
    pub fn spawn_handle_with_optional_metrics<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        task_metrics: Option<ReadPoolTaskMetricsContext>,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_handle_with_poll_cpu_recorder_and_metrics(
            f,
            priority,
            task_id,
            None,
            task_metrics,
        )
    }

    pub fn spawn_handle_with_poll_cpu_recorder<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        poll_cpu_recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        self.spawn_handle_with_poll_cpu_recorder_and_metrics(
            f,
            priority,
            task_id,
            poll_cpu_recorder,
            None,
        )
    }

    /// Spawns a result-bearing read-pool task with poll CPU recording and
    /// per-keyspace metrics.
    pub fn spawn_handle_with_poll_cpu_recorder_and_metrics<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        poll_cpu_recorder: Option<Arc<dyn ReadPoolTaskPollCpuRecorder>>,
        task_metrics: Option<ReadPoolTaskMetricsContext>,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel::<T>();
        let res = self.spawn_with_poll_cpu_recorder_and_metrics(
            async move {
                let res = f.await;
                let _ = tx.send(res);
            },
            priority,
            task_id,
            poll_cpu_recorder,
            task_metrics,
        );
        async move {
            res?;
            rx.map_err(ReadPoolError::from).await
        }
    }

    pub fn get_normal_pool_size(&self) -> usize {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_normal, ..
            } => read_pool_normal.get_pool_size(),
            ReadPoolHandle::Yatp { pool_size, .. } => pool_size.load(Ordering::Relaxed),
            ReadPoolHandle::Tokio { pool_size, .. } => pool_size.load(Ordering::Relaxed),
        }
    }

    pub fn get_queue_size_per_worker(&self) -> usize {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_normal, ..
            } => read_pool_normal.get_running_task_count() / read_pool_normal.get_pool_size(),
            ReadPoolHandle::Yatp {
                running_tasks,
                pool_size,
                ..
            } => running_tasks.get() as usize / pool_size.load(Ordering::Relaxed),
            ReadPoolHandle::Tokio {
                running_tasks,
                pool_size,
                ..
            } => running_tasks.get() as usize / pool_size.load(Ordering::Relaxed),
        }
    }

    pub fn scale_pool_size(&mut self, max_thread_count: usize) {
        match self {
            ReadPoolHandle::FuturePools { .. } => {
                unreachable!()
            }
            ReadPoolHandle::Yatp {
                remote,
                running_threads,
                max_tasks,
                pool_size,
                ..
            } => {
                remote.scale_workers(max_thread_count);
                let max_task_count = max_tasks
                    .load(Ordering::Relaxed)
                    .saturating_div(pool_size.load(Ordering::Relaxed))
                    .saturating_mul(max_thread_count);
                max_tasks.store(max_task_count, Ordering::Relaxed);
                running_threads.set(max_thread_count as i64);
                pool_size.store(max_thread_count, Ordering::Relaxed);
            }
            ReadPoolHandle::Tokio {
                handle,
                max_tasks,
                pool_size,
                ..
            } => {
                handle.scale_pool_size(max_thread_count);
                let max_task_count = max_tasks
                    .load(Ordering::Relaxed)
                    .saturating_div(pool_size.load(Ordering::Relaxed))
                    .saturating_mul(max_thread_count);
                max_tasks.store(max_task_count, Ordering::Relaxed);
                pool_size.store(max_thread_count, Ordering::Relaxed);
            }
        }
    }
}

#[derive(Clone)]
pub struct ReporterTicker<R: FlowStatsReporter> {
    reporter: R,
}

impl<R: FlowStatsReporter> PoolTicker for ReporterTicker<R> {
    fn on_tick(&mut self) {
        self.flush_metrics_on_tick();
    }
}

impl<R: FlowStatsReporter> ReporterTicker<R> {
    fn flush_metrics_on_tick(&mut self) {
        crate::storage::metrics::tls_flush(&self.reporter);
        crate::coprocessor::metrics::tls_flush(&self.reporter);
    }
}

#[cfg(test)]
fn get_unified_read_pool_name() -> String {
    use std::sync::atomic::AtomicU64;

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    format!(
        "unified-read-pool-test-{}",
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

#[cfg(not(test))]
fn get_unified_read_pool_name() -> String {
    "unified-read-pool".to_string()
}

pub fn build_yatp_read_pool<E: Engine, R: FlowStatsReporter>(
    config: &UnifiedReadPoolConfig,
    reporter: R,
    engine: E,
) -> ReadPool {
    let unified_read_pool_name = get_unified_read_pool_name();
    let mut builder = YatpPoolBuilder::new(ReporterTicker { reporter });
    let raftkv = Arc::new(Mutex::new(engine));
    let pool = builder
        .name_prefix(&unified_read_pool_name)
        .stack_size(config.stack_size.0 as usize)
        .thread_count(
            config.min_thread_count,
            config.max_thread_count,
            std::cmp::max(
                UNIFIED_READPOOL_MIN_CONCURRENCY,
                SysQuota::cpu_cores_quota() as usize,
            ),
        )
        .after_start(move || {
            let engine = raftkv.lock().unwrap().clone();
            set_tls_engine(engine);
            set_io_type(IoType::ForegroundRead);
        })
        .before_stop(|| unsafe {
            destroy_tls_engine::<E>();
        })
        .build_multi_level_pool();
    let max_tasks = config
        .max_tasks_per_worker
        .saturating_mul(config.max_thread_count);
    ReadPool::Yatp {
        pool,
        running_tasks: UNIFIED_READ_POOL_RUNNING_TASKS
            .with_label_values(&[&unified_read_pool_name]),
        running_threads: UNIFIED_READ_POOL_RUNNING_THREADS
            .with_label_values(&[&unified_read_pool_name]),
        max_tasks: Arc::new(AtomicUsize::new(max_tasks)),
        pool_size: Arc::new(AtomicUsize::new(config.max_thread_count)),
    }
}

pub fn build_tokio_pool<E: Engine, R: FlowStatsReporter>(
    config: &UnifiedReadPoolConfig,
    reporter: R,
    engine: E,
) -> ReadPool {
    let unified_read_pool_name = get_unified_read_pool_name();
    let thread_name_prefix = unified_read_pool_name.clone();
    let ticker = yatp_pool::TickerWrapper::new(ReporterTicker { reporter });
    let raftkv = Arc::new(Mutex::new(engine));
    let props = tikv_util::thread_group::current_properties();
    // The config thread count can exceed cpu quota when the cpu quota is low.
    let total_thread_count = std::cmp::max(
        SysQuota::cpu_cores_quota().ceil() as usize,
        UNIFIED_READPOOL_MIN_CONCURRENCY,
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .thread_name_fn(move || {
            static ATOMIC_ID: AtomicUsize = AtomicUsize::new(0);
            let id = ATOMIC_ID.fetch_add(1, Ordering::SeqCst);
            format!("{}-{}", thread_name_prefix, id)
        })
        .worker_threads(total_thread_count)
        .after_start_wrapper(move || {
            let engine = raftkv.lock().unwrap().clone();
            set_tls_engine(engine);
            set_reporter_ticker(ticker.clone());
            tikv_util::thread_group::set_properties(props.clone());
            tikv_util::sys::thread::add_thread_name_to_map();
        })
        .before_stop_wrapper(|| unsafe {
            destroy_tls_engine::<E>();
            destroy_reporter_ticker();
        })
        .on_thread_park(move || {
            try_tick_reporter_ticker();
        })
        .enable_all()
        .build()
        .unwrap();

    // Create TaskMonitor for schedule wait time metrics
    // TODO: Consider using separate TaskMonitors for different task types
    // (e.g., storage read, coprocessor, write cmds) for finer-grained debugging.
    // See tokio-metrics best practices: distinct monitors per task kind.
    let task_monitor = tokio_metrics::TaskMonitor::new();

    // Spawn background task to collect and export metrics
    let metrics_task_monitor = task_monitor.clone();
    let metrics_pool_name = unified_read_pool_name.clone();
    runtime.spawn(async move {
        let mut intervals = metrics_task_monitor.intervals();
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if let Some(metrics) = intervals.next() {
                TOKIO_POOL_MEAN_FIRST_POLL_DELAY
                    .with_label_values(&[&metrics_pool_name])
                    .set(metrics.mean_first_poll_delay().as_secs_f64());
                TOKIO_POOL_FIRST_POLL_COUNT
                    .with_label_values(&[&metrics_pool_name])
                    .inc_by(metrics.first_poll_count);
                TOKIO_POOL_MEAN_IDLE_DURATION
                    .with_label_values(&[&metrics_pool_name])
                    .set(metrics.mean_idle_duration().as_secs_f64());
                TOKIO_POOL_MEAN_SCHEDULED_DURATION
                    .with_label_values(&[&metrics_pool_name])
                    .set(metrics.mean_scheduled_duration().as_secs_f64());
                TOKIO_POOL_MEAN_POLL_DURATION
                    .with_label_values(&[&metrics_pool_name])
                    .set(metrics.mean_poll_duration().as_secs_f64());
            }
        }
    });

    let scalable_runtime =
        ScalableTokioRuntime::new(runtime, total_thread_count, config.max_thread_count);
    let max_tasks = config
        .max_tasks_per_worker
        .saturating_mul(config.max_thread_count);
    ReadPool::Tokio {
        runtime: scalable_runtime,
        running_tasks: UNIFIED_READ_POOL_RUNNING_TASKS
            .with_label_values(&[&unified_read_pool_name]),
        max_tasks: Arc::new(AtomicUsize::new(max_tasks)),
        pool_size: Arc::new(AtomicUsize::new(config.max_thread_count)),
        task_monitor,
        pool_name: unified_read_pool_name,
    }
}

impl From<Vec<FuturePool>> for ReadPool {
    fn from(mut v: Vec<FuturePool>) -> ReadPool {
        assert_eq!(v.len(), 3);
        let read_pool_high = v.remove(2);
        let read_pool_normal = v.remove(1);
        let read_pool_low = v.remove(0);
        ReadPool::FuturePools {
            read_pool_high,
            read_pool_normal,
            read_pool_low,
        }
    }
}

struct ReadPoolCpuTimeTracker {
    yatp_total_time_elapsed: IntCounter,
    // the total time duration of each thread busy with handling tasks. This time also includes
    // the time when the threads are off-cpu, so it might be much higher than the actual cpu time.
    prev_total_task_handling_time_us: u64,
    prev_check_time: Instant,
    prev_cpu_per_sec: f64,
}

impl ReadPoolCpuTimeTracker {
    fn new(pool_name: &str) -> Self {
        let prev_check_time = Instant::now_coarse();
        let yatp_total_time_elapsed = MULTILEVEL_LEVEL_ELAPSED
            .get_metric_with_label_values(&[pool_name, "total"])
            .unwrap();
        let prev_total_task_handling_time_us = yatp_total_time_elapsed.get();
        Self {
            yatp_total_time_elapsed,
            prev_total_task_handling_time_us,
            prev_check_time,
            prev_cpu_per_sec: 0.0,
        }
    }

    fn prev_avg_cpu_used(&mut self) -> f64 {
        let check_time = Instant::now_coarse();
        let duration = check_time.saturating_duration_since(self.prev_check_time);
        // if the check duration is too small, just return the latest cached value.
        if duration < Duration::from_millis(100) {
            return self.prev_cpu_per_sec;
        }
        let total_cpu_time = self.yatp_total_time_elapsed.get();
        let total_cpu_per_sec = (total_cpu_time - self.prev_total_task_handling_time_us) as f64
            / duration.as_micros() as f64;
        self.prev_total_task_handling_time_us = total_cpu_time;
        self.prev_check_time = check_time;
        self.prev_cpu_per_sec = total_cpu_per_sec;
        total_cpu_per_sec
    }
}
struct ReadPoolConfigRunner {
    interval: Duration,
    handle: ReadPoolHandle,
    cpu_time_tracker: ReadPoolCpuTimeTracker,
    process_stats: ProcessStat,
    // configed thread pool size, it's the min thread count to be scale
    core_thread_count: usize,
    // the max thread count can be scaled
    max_thread_count: usize,
    // the current active thread count
    cur_thread_count: usize,
    auto_adjust: bool,
}

impl Runnable for ReadPoolConfigRunner {
    type Task = Task;
    fn run(&mut self, task: Self::Task) {
        match task {
            Task::PoolSize(s) => {
                if s != self.core_thread_count {
                    self.handle.scale_pool_size(s);
                    self.core_thread_count = s;
                    self.cur_thread_count = s;
                }
            }
            Task::AutoAdjust(s) => {
                self.auto_adjust = s;
                // when auto adjust is disabled, reset to the config pool size.
                if !s && self.cur_thread_count != self.core_thread_count {
                    self.handle.scale_pool_size(self.core_thread_count);
                    self.cur_thread_count = self.core_thread_count;
                }
            }
        }
    }
}

impl RunnableWithTimer for ReadPoolConfigRunner {
    fn get_interval(&self) -> Duration {
        self.interval
    }

    fn on_timeout(&mut self) {
        self.adjust_pool_size();
    }
}

impl ReadPoolConfigRunner {
    fn running_tasks(&self) -> i64 {
        match &self.handle {
            ReadPoolHandle::Yatp { running_tasks, .. } => running_tasks.get(),
            _ => unreachable!(),
        }
    }

    // only yatp support auto_adjust thread count.
    fn support_auto_adjust(&self) -> bool {
        matches!(&self.handle, ReadPoolHandle::Yatp { .. })
    }

    fn adjust_pool_size(&mut self) {
        if !(self.auto_adjust && self.support_auto_adjust())
            || (self.cur_thread_count == self.max_thread_count
                && self.core_thread_count == self.max_thread_count)
        {
            return;
        }

        let read_pool_cpu = self.cpu_time_tracker.prev_avg_cpu_used();
        let running_tasks = self.running_tasks();
        let process_cpu = match self.process_stats.cpu_usage() {
            Ok(p) => p,
            Err(e) => {
                warn!("fetch process cpu usage failed"; "err" => ?e);
                return;
            }
        };
        let cpu_quota = SysQuota::cpu_cores_quota();

        // scale out the thread pool size by 1 iff:
        // - current thread count is small than the maximum thread count
        // - process cpu is not overloaded after scaling out one more thread
        // - all read pool threads are busy handling tasks(thread busy time >= 80%)
        // - there are enough tasks waiting in the scheduling queue.
        // scale in the thread pool size by 1 iff:
        // - current thread count is bigger than the configed thread count
        // - the average thread usage percent is under the low water mark(70%)
        // - the running tasks in the scheduling queue is under the threshold
        let new_thread_count = if self.cur_thread_count < self.max_thread_count
            && process_cpu * (self.cur_thread_count as f64 + 1.0) / (self.cur_thread_count as f64)
                < cpu_quota
            && read_pool_cpu > self.cur_thread_count as f64 * READ_POOL_THREAD_HIGH_THRESHOLD
            && running_tasks > self.cur_thread_count as i64 * RUNNING_TASKS_PER_THREAD_THRESHOLD
        {
            self.cur_thread_count + 1
        } else if self.cur_thread_count > self.core_thread_count
            && read_pool_cpu < (self.cur_thread_count - 1) as f64 * READ_POOL_THREAD_LOW_THRESHOLD
            && running_tasks < self.cur_thread_count as i64 * RUNNING_TASKS_PER_THREAD_THRESHOLD
        {
            self.cur_thread_count - 1
        } else {
            self.cur_thread_count
        };

        if new_thread_count != self.cur_thread_count {
            self.handle.scale_pool_size(new_thread_count);
            self.cur_thread_count = new_thread_count;
        }
    }
}

enum Task {
    PoolSize(usize),
    AutoAdjust(bool),
}

impl std::fmt::Display for Task {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Task::PoolSize(s) => write!(f, "PoolSize({})", *s),
            Task::AutoAdjust(s) => write!(f, "AutoAdjust({})", *s),
        }
    }
}

pub struct ReadPoolConfigManager {
    scheduler: Scheduler<Task>,
}

impl ReadPoolConfigManager {
    pub fn new(
        handle: ReadPoolHandle,
        worker: &Worker,
        thread_count: usize,
        auto_adjust: bool,
    ) -> Self {
        let max_thread_count = std::cmp::max(
            UNIFIED_READPOOL_MIN_CONCURRENCY,
            SysQuota::cpu_cores_quota().round() as usize,
        );
        let runner = ReadPoolConfigRunner {
            interval: READ_POOL_THREAD_CHECK_DURATION,
            handle,
            cpu_time_tracker: ReadPoolCpuTimeTracker::new(&get_unified_read_pool_name()),
            process_stats: ProcessStat::cur_proc_stat().unwrap(),
            core_thread_count: thread_count,
            cur_thread_count: thread_count,
            max_thread_count,
            auto_adjust,
        };
        let scheduler = worker.start_with_timer("read-pool-config-worker", runner);

        Self { scheduler }
    }
}

impl Drop for ReadPoolConfigManager {
    fn drop(&mut self) {
        self.scheduler.stop();
    }
}

impl ConfigManager for ReadPoolConfigManager {
    fn dispatch(&mut self, change: ConfigChange) -> CfgResult<()> {
        if let Some(ConfigValue::Module(unified)) = change.get("unified") {
            if let Some(ConfigValue::Usize(max_thread_count)) = unified.get("max_thread_count") {
                self.scheduler.schedule(Task::PoolSize(*max_thread_count))?;
            }
            if let Some(ConfigValue::Bool(b)) = unified.get("auto_adjust_pool_size") {
                self.scheduler.schedule(Task::AutoAdjust(*b))?;
            }
        }
        info!(
            "readpool config changed";
            "change" => ?change,
        );
        Ok(())
    }
}

#[derive(Debug, Error)]
pub enum ReadPoolError {
    #[error("{0}")]
    FuturePoolFull(#[from] yatp_pool::Full),

    #[error("Unified read pool is full")]
    UnifiedReadPoolFull,

    #[error("{0}")]
    Canceled(#[from] oneshot::Canceled),
}

mod metrics {
    use lazy_static::lazy_static;
    use prometheus::*;

    lazy_static! {
        pub static ref UNIFIED_READ_POOL_RUNNING_TASKS: IntGaugeVec = register_int_gauge_vec!(
            "tikv_unified_read_pool_running_tasks",
            "The number of running tasks in the unified read pool",
            &["name"]
        )
        .unwrap();
        pub static ref UNIFIED_READ_POOL_RUNNING_THREADS: IntGaugeVec = register_int_gauge_vec!(
            "tikv_unified_read_pool_thread_count",
            "The number of running threads in the unified read pool",
            &["name"]
        )
        .unwrap();
        pub static ref TOKIO_POOL_MEAN_FIRST_POLL_DELAY: GaugeVec = register_gauge_vec!(
            "tikv_tokio_pool_mean_first_poll_delay_seconds",
            "Mean time from task spawn to first poll (schedule wait time) for tokio pools",
            &["name"]
        )
        .unwrap();
        pub static ref TOKIO_POOL_FIRST_POLL_COUNT: IntCounterVec = register_int_counter_vec!(
            "tikv_tokio_pool_first_poll_total",
            "Total number of tasks polled for first time in tokio pools",
            &["name"]
        )
        .unwrap();
        pub static ref TOKIO_POOL_MEAN_IDLE_DURATION: GaugeVec = register_gauge_vec!(
            "tikv_tokio_pool_mean_idle_duration_seconds",
            "Mean time tasks spent idle waiting on external events (I/O) for tokio pools",
            &["name"]
        )
        .unwrap();
        pub static ref TOKIO_POOL_MEAN_SCHEDULED_DURATION: GaugeVec = register_gauge_vec!(
            "tikv_tokio_pool_mean_scheduled_duration_seconds",
            "Mean time tasks spent waiting to be polled after being woken for tokio pools",
            &["name"]
        )
        .unwrap();
        pub static ref TOKIO_POOL_MEAN_POLL_DURATION: GaugeVec = register_gauge_vec!(
            "tikv_tokio_pool_mean_poll_duration_seconds",
            "Mean time tasks spent executing (being polled) for tokio pools",
            &["name"]
        )
        .unwrap();
        pub static ref READ_POOL_TASK_CPU_TIME_HISTOGRAM: HistogramVec = register_histogram_vec!(
            "tikv_readpool_task_cpu_time_seconds",
            "Bucketed histogram of read-pool task CPU time by keyspace",
            &["type", "keyspace_id"],
            exponential_buckets(1e-6, 2.0, 28).unwrap()
        )
        .unwrap();
        pub static ref READ_POOL_TASK_WALL_TIME_HISTOGRAM: HistogramVec = register_histogram_vec!(
            "tikv_readpool_task_wall_time_seconds",
            "Bucketed histogram of read-pool task wall time by keyspace",
            &["type", "keyspace_id"],
            exponential_buckets(1e-6, 2.0, 28).unwrap()
        )
        .unwrap();
        pub static ref READ_POOL_TASK_WAIT_TIME_HISTOGRAM: HistogramVec = register_histogram_vec!(
            "tikv_readpool_task_wait_time_seconds",
            "Bucketed histogram of read-pool task wait time by keyspace",
            &["type", "keyspace_id"],
            exponential_buckets(1e-6, 2.0, 28).unwrap()
        )
        .unwrap();
        pub static ref READ_POOL_TASK_SLICE_CPU_TIME_HISTOGRAM: HistogramVec =
            register_histogram_vec!(
                "tikv_readpool_task_slice_cpu_time_seconds",
                "Bucketed histogram of read-pool task slice CPU time by keyspace",
                &["type", "keyspace_id"],
                exponential_buckets(1e-6, 2.0, 28).unwrap()
            )
            .unwrap();
        pub static ref READ_POOL_TASK_SLICE_WALL_TIME_HISTOGRAM: HistogramVec =
            register_histogram_vec!(
                "tikv_readpool_task_slice_wall_time_seconds",
                "Bucketed histogram of read-pool task slice wall time by keyspace",
                &["type", "keyspace_id"],
                exponential_buckets(1e-6, 2.0, 28).unwrap()
            )
            .unwrap();
        pub static ref READ_POOL_TASK_SLICE_WAIT_TIME_HISTOGRAM: HistogramVec =
            register_histogram_vec!(
                "tikv_readpool_task_slice_wait_time_seconds",
                "Bucketed histogram of read-pool task slice wait time by keyspace",
                &["type", "keyspace_id"],
                exponential_buckets(1e-6, 2.0, 28).unwrap()
            )
            .unwrap();
    }
}

trait ReporterTickerHandle {
    fn try_tick(&mut self);
    fn try_tick_if_due(&mut self);
}

struct TokioReporterTicker<R: FlowStatsReporter> {
    ticker: yatp_pool::TickerWrapper<ReporterTicker<R>>,
    next_check_time: Instant,
}

impl<R: FlowStatsReporter> TokioReporterTicker<R> {
    fn new(ticker: yatp_pool::TickerWrapper<ReporterTicker<R>>) -> Self {
        Self {
            ticker,
            next_check_time: Instant::now_coarse() + TOKIO_REPORTER_TICK_CHECK_INTERVAL,
        }
    }
}

impl<R: FlowStatsReporter> ReporterTickerHandle for TokioReporterTicker<R> {
    fn try_tick(&mut self) {
        self.next_check_time = Instant::now_coarse() + TOKIO_REPORTER_TICK_CHECK_INTERVAL;
        let _ = self.ticker.try_tick();
    }

    fn try_tick_if_due(&mut self) {
        let now = Instant::now_coarse();
        if now < self.next_check_time {
            return;
        }
        self.next_check_time = now + TOKIO_REPORTER_TICK_CHECK_INTERVAL;
        let _ = self.ticker.try_tick();
    }
}

thread_local! {
    static REPORTER_TICKER: RefCell<Option<Box<dyn ReporterTickerHandle>>> = RefCell::new(None);
}

fn set_reporter_ticker<R: FlowStatsReporter>(ticker: yatp_pool::TickerWrapper<ReporterTicker<R>>) {
    REPORTER_TICKER.with(move |t| {
        let mut t = t.borrow_mut();
        if t.is_none() {
            *t = Some(Box::new(TokioReporterTicker::new(ticker)));
        }
    });
}

fn destroy_reporter_ticker() {
    REPORTER_TICKER.with(|t| {
        t.borrow_mut().take();
    });
}

fn try_tick_reporter_ticker() {
    REPORTER_TICKER.with(|t| {
        if let Some(ticker) = t.borrow_mut().as_mut() {
            ticker.try_tick();
        }
    });
}

fn try_tick_reporter_ticker_if_due() {
    REPORTER_TICKER.with(|t| {
        if let Some(ticker) = t.borrow_mut().as_mut() {
            ticker.try_tick_if_due();
        }
    });
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use futures::{channel::oneshot, executor::block_on};
    use kvproto::{kvrpcpb::KeyRange, metapb::Peer, pdpb::QueryKind};
    use raftstore::store::{ReadStats, WriteStats};

    use super::*;
    use crate::storage::TestEngineBuilder;

    #[derive(Clone)]
    struct DummyReporter;

    impl FlowStatsReporter for DummyReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {}
        fn report_write_stats(&self, _write_stats: WriteStats) {}
    }

    #[derive(Clone)]
    struct CountingReporter {
        read_reports: Arc<AtomicUsize>,
        write_reports: Arc<AtomicUsize>,
    }

    impl FlowStatsReporter for CountingReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {
            self.read_reports.fetch_add(1, Ordering::SeqCst);
        }

        fn report_write_stats(&self, _write_stats: WriteStats) {
            self.write_reports.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[derive(Debug)]
    struct TestPollCpuRecorder {
        observed_nanos: AtomicU64,
        finishes: AtomicUsize,
    }

    impl ReadPoolTaskPollCpuRecorder for TestPollCpuRecorder {
        fn observe_poll_cpu_time(&self, cpu_time: Duration) {
            self.observed_nanos
                .fetch_add(cpu_time.as_nanos() as u64, Ordering::SeqCst);
        }

        fn finish(&self) {
            self.finishes.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn test_read_pool_task_poll_cpu_recorder_observes_and_finishes_once() {
        let recorder = Arc::new(TestPollCpuRecorder {
            observed_nanos: AtomicU64::new(0),
            finishes: AtomicUsize::new(0),
        });
        let recorder_trait = recorder.clone() as Arc<dyn ReadPoolTaskPollCpuRecorder>;

        block_on(ObserveReadPoolTaskFuture::new(
            async {
                let start = ThreadTime::now();
                while start.elapsed() < Duration::from_millis(5) {
                    std::hint::black_box(());
                }
            },
            Some(recorder_trait),
            None,
        ));

        assert!(recorder.observed_nanos.load(Ordering::SeqCst) > 0);
        assert_eq!(recorder.finishes.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_tokio_ticker_ticks_under_load() {
        const TASK_COUNT: usize = 2000;
        const WORK_MS: u64 = 1;
        const TICK_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
        const COMPLETE_WAIT_TIMEOUT: Duration = Duration::from_secs(20);

        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 1,
            max_tasks_per_worker: TASK_COUNT + 100,
            ..Default::default()
        };

        let read_reports = Arc::new(AtomicUsize::new(0));
        let reporter = CountingReporter {
            read_reports: read_reports.clone(),
            write_reports: Arc::new(AtomicUsize::new(0)),
        };
        let completed = Arc::new(AtomicUsize::new(0));

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_tokio_pool(&config, reporter, engine);
        let handle = pool.handle();

        for task_id in 0..TASK_COUNT {
            let completed = completed.clone();
            let res = handle.spawn(
                async move {
                    let mut read_stats = ReadStats::default();
                    read_stats.add_query_num(
                        1,
                        &Peer::default(),
                        KeyRange::default(),
                        QueryKind::Get,
                    );
                    crate::storage::metrics::tls_merge_read_stats(read_stats);
                    let start = Instant::now();
                    while start.elapsed() < Duration::from_millis(WORK_MS) {
                        std::hint::spin_loop();
                    }
                    completed.fetch_add(1, Ordering::SeqCst);
                },
                CommandPri::Normal,
                task_id as u64,
            );
            res.unwrap();
        }

        let wait_start = Instant::now();
        while read_reports.load(Ordering::SeqCst) == 0 && wait_start.elapsed() < TICK_WAIT_TIMEOUT {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(read_reports.load(Ordering::SeqCst) > 0);
        assert!(completed.load(Ordering::SeqCst) <= TASK_COUNT);

        let complete_start = Instant::now();
        while completed.load(Ordering::SeqCst) < TASK_COUNT
            && complete_start.elapsed() < COMPLETE_WAIT_TIMEOUT
        {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(completed.load(Ordering::SeqCst), TASK_COUNT);
    }

    #[test]
    fn test_tokio_ticker_ticks_by_elapsed_time_under_long_tasks() {
        const TASK_COUNT: usize = 10;
        const WORK_MS: u64 = 250;
        const TICK_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
        const COMPLETE_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 1,
            max_tasks_per_worker: TASK_COUNT + 100,
            ..Default::default()
        };

        let read_reports = Arc::new(AtomicUsize::new(0));
        let reporter = CountingReporter {
            read_reports: read_reports.clone(),
            write_reports: Arc::new(AtomicUsize::new(0)),
        };
        let completed = Arc::new(AtomicUsize::new(0));

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_tokio_pool(&config, reporter, engine);
        let handle = pool.handle();

        for task_id in 0..TASK_COUNT {
            let completed = completed.clone();
            let res = handle.spawn(
                async move {
                    let mut read_stats = ReadStats::default();
                    read_stats.add_query_num(
                        1,
                        &Peer::default(),
                        KeyRange::default(),
                        QueryKind::Get,
                    );
                    crate::storage::metrics::tls_merge_read_stats(read_stats);
                    let start = Instant::now();
                    while start.elapsed() < Duration::from_millis(WORK_MS) {
                        std::hint::spin_loop();
                    }
                    completed.fetch_add(1, Ordering::SeqCst);
                },
                CommandPri::Normal,
                task_id as u64,
            );
            res.unwrap();
        }

        let wait_start = Instant::now();
        loop {
            let reports = read_reports.load(Ordering::SeqCst);
            let completed_tasks = completed.load(Ordering::SeqCst);
            if reports > 0 && completed_tasks < TASK_COUNT {
                break;
            }
            assert!(
                wait_start.elapsed() < TICK_WAIT_TIMEOUT,
                "report count: {}, completed tasks: {}",
                reports,
                completed_tasks
            );
            thread::sleep(Duration::from_millis(10));
        }

        let complete_start = Instant::now();
        while completed.load(Ordering::SeqCst) < TASK_COUNT
            && complete_start.elapsed() < COMPLETE_WAIT_TIMEOUT
        {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(completed.load(Ordering::SeqCst), TASK_COUNT);
    }

    #[test]
    fn test_yatp_scale_up() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            max_tasks_per_worker: 1,
            ..Default::default()
        };
        // max running tasks number should be 2*1 = 2

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(&config, DummyReporter, engine);

        let gen_task = || {
            let (tx, rx) = oneshot::channel::<()>();
            let task = async move {
                let _ = rx.await;
            };
            (task, tx)
        };

        let mut handle = pool.handle();
        let (task1, _tx1) = gen_task();
        let (task2, _tx2) = gen_task();
        let (task3, _tx3) = gen_task();
        let (task4, _tx4) = gen_task();
        let (task5, _tx5) = gen_task();

        handle.spawn(task1, CommandPri::Normal, 1).unwrap();
        handle.spawn(task2, CommandPri::Normal, 2).unwrap();

        thread::sleep(Duration::from_millis(300));
        match handle.spawn(task3, CommandPri::Normal, 3) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }

        handle.scale_pool_size(3);
        assert_eq!(handle.get_normal_pool_size(), 3);

        handle.spawn(task4, CommandPri::Normal, 4).unwrap();

        thread::sleep(Duration::from_millis(300));
        match handle.spawn(task5, CommandPri::Normal, 5) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }
    }

    #[test]
    fn test_yatp_scale_down() {
        let config = UnifiedReadPoolConfig {
            min_thread_count: 1,
            max_thread_count: 2,
            max_tasks_per_worker: 1,
            ..Default::default()
        };
        // max running tasks number should be 2*1 = 2

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(&config, DummyReporter, engine);

        let gen_task = || {
            let (tx, rx) = oneshot::channel::<()>();
            let task = async move {
                let _ = rx.await;
            };
            (task, tx)
        };

        let mut handle = pool.handle();
        let (task1, tx1) = gen_task();
        let (task2, tx2) = gen_task();
        let (task3, _tx3) = gen_task();
        let (task4, _tx4) = gen_task();
        let (task5, _tx5) = gen_task();

        handle.spawn(task1, CommandPri::Normal, 1).unwrap();
        handle.spawn(task2, CommandPri::Normal, 2).unwrap();

        thread::sleep(Duration::from_millis(300));
        match handle.spawn(task3, CommandPri::Normal, 3) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }

        tx1.send(()).unwrap();
        tx2.send(()).unwrap();
        thread::sleep(Duration::from_millis(300));

        handle.scale_pool_size(1);
        assert_eq!(handle.get_normal_pool_size(), 1);

        handle.spawn(task4, CommandPri::Normal, 4).unwrap();

        thread::sleep(Duration::from_millis(300));
        match handle.spawn(task5, CommandPri::Normal, 5) {
            Err(ReadPoolError::UnifiedReadPoolFull) => {}
            _ => panic!("should return full error"),
        }
    }
}
