// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cell::{Cell, RefCell},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use api_version::api_v2::DEFAULT_KEYSPACE_ID;
use cpu_time::ThreadTime;
use dashmap::DashMap;
use file_system::{IoType, set_io_type};
use futures::{channel::oneshot, future::TryFutureExt};
use kvproto::kvrpcpb::CommandPri;
use online_config::{ConfigChange, ConfigManager, ConfigValue, Result as CfgResult};
use pd_client::keyspace::to_keyspace_name;
use pin_project::pin_project;
use prometheus::{IntCounter, IntGauge};
use thiserror::Error;
use tidb_query_common::storage::scanner::set_max_time_slice;
use tikv_util::{
    future::{PoolObserveMetadata, observe_pool},
    sys::{SysQuota, cpu_time::ProcessStat, thread::ThreadBuildWrapper},
    time::Instant,
    worker::{Runnable, RunnableWithTimer, Scheduler, Worker},
    yatp_pool::{
        self, FuturePool, PoolTicker, ScalableTokioHandle, ScalableTokioRuntime, YatpPoolBuilder,
    },
};
use tracker::TrackedFuture;
use yatp::{
    metrics::MULTILEVEL_LEVEL_ELAPSED,
    pool::Remote,
    queue::{
        Extras, TaskCell as QueueTaskCell,
        priority::{
            PriorityQueue, PriorityQueueFactory, SkipMapPriorityQueue, TaskPriorityProvider,
        },
    },
    task::future::TaskCell,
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
const TOKIO_REPORTER_TICK_TASKS: u64 = 1000;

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
        keyspace_fair_scheduler: Option<Arc<KeyspaceFairScheduler>>,
        pool_name: String,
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
                keyspace_fair_scheduler,
                pool_name,
            } => ReadPoolHandle::Yatp {
                remote: pool.remote().clone(),
                running_tasks: running_tasks.clone(),
                running_threads: running_threads.clone(),
                max_tasks: max_tasks.clone(),
                pool_size: pool_size.clone(),
                keyspace_fair_scheduler: keyspace_fair_scheduler.clone(),
                pool_name: pool_name.clone(),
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
        keyspace_fair_scheduler: Option<Arc<KeyspaceFairScheduler>>,
        pool_name: String,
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

/// Metadata known by callers when submitting a task to the read pool.
#[derive(Clone, Debug)]
pub struct ReadPoolTaskMeta {
    pub task_source: &'static str,
    pub task_type: &'static str,
    pub keyspace_id: Option<u32>,
    pub keyspace_name: Option<Cow<'static, str>>,
    pub observe_poll_cpu_time: bool,
}

impl ReadPoolTaskMeta {
    pub fn new(
        task_source: &'static str,
        task_type: &'static str,
        keyspace_id: Option<u32>,
    ) -> Self {
        Self {
            task_source,
            task_type,
            keyspace_id,
            keyspace_name: None,
            observe_poll_cpu_time: true,
        }
    }

    pub fn with_keyspace_name(mut self, keyspace_name: impl Into<Cow<'static, str>>) -> Self {
        self.keyspace_name = Some(keyspace_name.into());
        self
    }

    pub fn with_resolved_keyspace_name(self) -> Self {
        if let Some(keyspace_id) = self.keyspace_id {
            if let Some(keyspace_name) = to_keyspace_name(keyspace_id) {
                return self.with_keyspace_name((*keyspace_name).clone());
            }
        }
        self
    }

    pub fn with_poll_cpu_time_observed(mut self, observe: bool) -> Self {
        self.observe_poll_cpu_time = observe;
        self
    }

    fn into_pool_observe_metadata(
        self,
        pool_name: impl Into<Cow<'static, str>>,
    ) -> PoolObserveMetadata {
        match self.keyspace_name {
            Some(keyspace_name) => PoolObserveMetadata::new_with_keyspace_name(
                pool_name,
                self.task_source,
                self.task_type,
                self.keyspace_id,
                keyspace_name,
            ),
            None => PoolObserveMetadata::new(
                pool_name,
                self.task_source,
                self.task_type,
                self.keyspace_id,
            ),
        }
    }
}

impl Default for ReadPoolTaskMeta {
    fn default() -> Self {
        Self::new("unknown", "unknown", None)
    }
}

const READ_POOL_TASK_METADATA_VERSION: u8 = 1;
const READ_POOL_TASK_METADATA_LEN: usize = 5;
const KEYSPACE_VIRTUAL_TIME_PRECHARGE: u64 = 50;
const KEYSPACE_FAIR_SCHEDULER_WEIGHT: u64 = 1;
// Allow a keyspace to lag behind the global maximum virtual time by at most one
// virtual second.
const KEYSPACE_VIRTUAL_TIME_LAG_LIMIT: u64 = 1_000_000;

fn encode_read_pool_task_metadata(keyspace_id: u32) -> Vec<u8> {
    let mut metadata = Vec::with_capacity(READ_POOL_TASK_METADATA_LEN);
    metadata.push(READ_POOL_TASK_METADATA_VERSION);
    metadata.extend_from_slice(&keyspace_id.to_be_bytes());
    metadata
}

fn keyspace_id_from_read_pool_task_metadata(metadata: &[u8]) -> u32 {
    if metadata.len() != READ_POOL_TASK_METADATA_LEN
        || metadata[0] != READ_POOL_TASK_METADATA_VERSION
    {
        return DEFAULT_KEYSPACE_ID;
    }
    u32::from_be_bytes([metadata[1], metadata[2], metadata[3], metadata[4]])
}

fn advance_atomic_u64(value: &AtomicU64, floor: u64) {
    let mut current = value.load(Ordering::Acquire);
    while current < floor {
        match value.compare_exchange_weak(current, floor, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

fn add_atomic_u64(value: &AtomicU64, delta: u64) -> u64 {
    let mut current = value.load(Ordering::Acquire);
    loop {
        let next = current.saturating_add(delta);
        match value.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return next,
            Err(actual) => current = actual,
        }
    }
}

fn duration_to_keyspace_virtual_time(duration: Duration) -> u64 {
    (duration.as_micros().min(u64::MAX as u128) as u64)
        .saturating_mul(KEYSPACE_FAIR_SCHEDULER_WEIGHT)
}

#[derive(Clone)]
struct KeyspaceFairQueueFactory {
    scheduler: Arc<KeyspaceFairScheduler>,
    task_priority_provider: Arc<dyn TaskPriorityProvider>,
}

impl KeyspaceFairQueueFactory {
    fn new(scheduler: Arc<KeyspaceFairScheduler>) -> Self {
        Self {
            scheduler,
            task_priority_provider: Arc::new(ReadPoolTaskPriorityProvider),
        }
    }
}

impl Default for KeyspaceFairQueueFactory {
    fn default() -> Self {
        Self::new(Arc::new(KeyspaceFairScheduler::default()))
    }
}

impl PriorityQueueFactory for KeyspaceFairQueueFactory {
    fn build<T>(&self) -> Arc<dyn PriorityQueue<T>>
    where
        T: QueueTaskCell + Send + 'static,
    {
        Arc::new(KeyspaceFairQueue::new(
            self.scheduler.clone(),
            self.task_priority_provider.clone(),
        ))
    }
}

struct ReadPoolTaskPriorityProvider;

impl TaskPriorityProvider for ReadPoolTaskPriorityProvider {
    fn priority_of(&self, extras: &Extras) -> u64 {
        u64::from(extras.current_level())
    }
}

/// Shared virtual-time accounting state for YATP keyspace fair scheduling.
#[derive(Default)]
pub struct KeyspaceFairScheduler {
    accounting_by_keyspace: DashMap<u32, Arc<KeyspaceAccounting>>,
    max_virtual_time: AtomicU64,
}

impl KeyspaceFairScheduler {
    fn get_or_create_accounting(&self, keyspace_id: u32) -> Arc<KeyspaceAccounting> {
        let virtual_time_floor = self.virtual_time_floor();
        self.accounting_by_keyspace
            .entry(keyspace_id)
            .or_insert_with(|| Arc::new(KeyspaceAccounting::new(virtual_time_floor)))
            .clone()
    }

    fn virtual_time_floor(&self) -> u64 {
        self.max_virtual_time()
            .saturating_sub(KEYSPACE_VIRTUAL_TIME_LAG_LIMIT)
    }

    fn max_virtual_time(&self) -> u64 {
        self.max_virtual_time.load(Ordering::Acquire)
    }

    fn advance_max_virtual_time(&self, virtual_time: u64) {
        advance_atomic_u64(&self.max_virtual_time, virtual_time);
    }

    fn charge_extra_if_exceeds_precharge(&self, keyspace_id: u32, actual_virtual_time: u64) {
        let extra = actual_virtual_time.saturating_sub(KEYSPACE_VIRTUAL_TIME_PRECHARGE);
        if extra == 0 {
            return;
        }
        let accounting = self.get_or_create_accounting(keyspace_id);
        accounting.catch_up_to(self.virtual_time_floor());
        let virtual_time = accounting.increase_virtual_time(extra);
        self.advance_max_virtual_time(virtual_time);
    }
}

struct KeyspaceAccounting {
    virtual_time: AtomicU64,
    queued_tasks: AtomicUsize,
}

impl KeyspaceAccounting {
    fn new(initial_virtual_time: u64) -> Self {
        Self {
            virtual_time: AtomicU64::new(initial_virtual_time),
            queued_tasks: AtomicUsize::new(0),
        }
    }

    fn catch_up_to(&self, virtual_time_floor: u64) {
        advance_atomic_u64(&self.virtual_time, virtual_time_floor);
    }

    fn virtual_time_or_floor(&self, virtual_time_floor: u64) -> u64 {
        self.virtual_time
            .load(Ordering::Acquire)
            .max(virtual_time_floor)
    }

    fn increase_virtual_time(&self, delta: u64) -> u64 {
        add_atomic_u64(&self.virtual_time, delta)
    }
}

struct KeyspaceQueue<T> {
    queue: SkipMapPriorityQueue<T>,
    accounting: Arc<KeyspaceAccounting>,
}

impl<T> KeyspaceQueue<T> {
    fn new(
        task_priority_provider: Arc<dyn TaskPriorityProvider>,
        accounting: Arc<KeyspaceAccounting>,
    ) -> Self {
        Self {
            queue: SkipMapPriorityQueue::new(task_priority_provider),
            accounting,
        }
    }
}

struct KeyspaceFairQueue<T> {
    scheduler: Arc<KeyspaceFairScheduler>,
    keyspaces: DashMap<u32, Arc<KeyspaceQueue<T>>>,
    task_priority_provider: Arc<dyn TaskPriorityProvider>,
}

impl<T> KeyspaceFairQueue<T> {
    fn new(
        scheduler: Arc<KeyspaceFairScheduler>,
        task_priority_provider: Arc<dyn TaskPriorityProvider>,
    ) -> Self {
        Self {
            scheduler,
            keyspaces: DashMap::new(),
            task_priority_provider,
        }
    }

    fn get_or_create_keyspace(&self, keyspace_id: u32) -> Arc<KeyspaceQueue<T>> {
        self.keyspaces
            .entry(keyspace_id)
            .or_insert_with(|| {
                let accounting = self.scheduler.get_or_create_accounting(keyspace_id);
                Arc::new(KeyspaceQueue::new(
                    self.task_priority_provider.clone(),
                    accounting,
                ))
            })
            .clone()
    }

    fn next_keyspace(&self) -> Option<Arc<KeyspaceQueue<T>>> {
        let virtual_time_floor = self.scheduler.virtual_time_floor();
        self.keyspaces
            .iter()
            .filter(|entry| {
                entry
                    .value()
                    .accounting
                    .queued_tasks
                    .load(Ordering::Acquire)
                    > 0
            })
            .min_by_key(|entry| {
                (
                    entry
                        .value()
                        .accounting
                        .virtual_time_or_floor(virtual_time_floor),
                    *entry.key(),
                )
            })
            .map(|entry| entry.value().clone())
    }
}

impl<T> PriorityQueue<T> for KeyspaceFairQueue<T>
where
    T: QueueTaskCell + Send + 'static,
{
    fn push(&self, mut task_cell: T) {
        let keyspace_id =
            keyspace_id_from_read_pool_task_metadata(task_cell.mut_extras().metadata());
        let queue = self.get_or_create_keyspace(keyspace_id);
        queue.queue.push(task_cell);

        queue.accounting.queued_tasks.fetch_add(1, Ordering::AcqRel);
    }

    fn pop(&self) -> Option<T> {
        loop {
            let queue = self.next_keyspace()?;

            let task_cell = match queue.queue.pop() {
                Some(task_cell) => task_cell,
                None => continue,
            };

            let old_len = queue.accounting.queued_tasks.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(old_len > 0);
            queue
                .accounting
                .catch_up_to(self.scheduler.virtual_time_floor());
            let virtual_time = queue
                .accounting
                .increase_virtual_time(KEYSPACE_VIRTUAL_TIME_PRECHARGE);
            self.scheduler.advance_max_virtual_time(virtual_time);
            return Some(task_cell);
        }
    }

    fn is_empty(&self) -> bool {
        self.keyspaces.iter().all(|entry| {
            entry
                .value()
                .accounting
                .queued_tasks
                .load(Ordering::Acquire)
                == 0
        })
    }
}

#[pin_project]
struct KeyspaceRuntimeAccountingFuture<F> {
    #[pin]
    future: F,
    scheduler: Arc<KeyspaceFairScheduler>,
    keyspace_id: u32,
}

impl<F> KeyspaceRuntimeAccountingFuture<F> {
    fn new(future: F, scheduler: Arc<KeyspaceFairScheduler>, keyspace_id: u32) -> Self {
        Self {
            future,
            scheduler,
            keyspace_id,
        }
    }
}

impl<F> Future for KeyspaceRuntimeAccountingFuture<F>
where
    F: Future,
{
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let cpu_timer = ThreadTime::now();
        let poll = this.future.poll(cx);
        this.scheduler.charge_extra_if_exceeds_precharge(
            *this.keyspace_id,
            duration_to_keyspace_virtual_time(cpu_timer.elapsed()),
        );
        poll
    }
}

impl ReadPoolHandle {
    pub fn spawn<F>(&self, f: F, priority: CommandPri, task_id: u64) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_with_meta(f, priority, task_id, ReadPoolTaskMeta::default())
    }

    pub fn spawn_with_meta<F>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        meta: ReadPoolTaskMeta,
    ) -> Result<(), ReadPoolError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match self {
            ReadPoolHandle::FuturePools {
                read_pool_high,
                read_pool_normal,
                read_pool_low,
            } => {
                let (pool, pool_name) = match priority {
                    CommandPri::High => (read_pool_high, "readpool-high"),
                    CommandPri::Normal => (read_pool_normal, "readpool-normal"),
                    CommandPri::Low => (read_pool_low, "readpool-low"),
                };
                let observe_poll_cpu_time = meta.observe_poll_cpu_time;
                let f = observe_pool(f, meta.into_pool_observe_metadata(pool_name))
                    .with_poll_cpu_time_observed(observe_poll_cpu_time);
                pool.spawn(f)?;
            }
            ReadPoolHandle::Yatp {
                remote,
                running_tasks,
                max_tasks,
                keyspace_fair_scheduler,
                pool_name,
                ..
            } => {
                let running_tasks = running_tasks.clone();
                let keyspace_id = meta.keyspace_id.unwrap_or(DEFAULT_KEYSPACE_ID);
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
                let mut extras = Extras::new_multilevel(task_id, fixed_level);
                extras.set_metadata(encode_read_pool_task_metadata(keyspace_id));
                let observe_poll_cpu_time = meta.observe_poll_cpu_time;
                let f = observe_pool(f, meta.into_pool_observe_metadata(pool_name.clone()))
                    .with_poll_cpu_time_observed(observe_poll_cpu_time);
                let task_cell = if let Some(scheduler) = keyspace_fair_scheduler.clone() {
                    let f = KeyspaceRuntimeAccountingFuture::new(f, scheduler, keyspace_id);
                    TaskCell::new(
                        TrackedFuture::new(async move {
                            f.await;
                            running_tasks.dec();
                        }),
                        extras,
                    )
                } else {
                    TaskCell::new(
                        TrackedFuture::new(async move {
                            f.await;
                            running_tasks.dec();
                        }),
                        extras,
                    )
                };
                remote.spawn(task_cell);
            }
            ReadPoolHandle::Tokio {
                handle,
                running_tasks,
                max_tasks,
                task_monitor,
                pool_name,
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
                let observe_poll_cpu_time = meta.observe_poll_cpu_time;
                let f = observe_pool(f, meta.into_pool_observe_metadata(pool_name.clone()))
                    .with_poll_cpu_time_observed(observe_poll_cpu_time);
                let tracked = TrackedFuture::new(async move {
                    tikv_util::init_task_local(f).await;
                    try_tick_reporter_ticker_every_n_tasks(TOKIO_REPORTER_TICK_TASKS);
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
        self.spawn_handle_with_meta(f, priority, task_id, ReadPoolTaskMeta::default())
    }

    pub fn spawn_handle_with_meta<F, T>(
        &self,
        f: F,
        priority: CommandPri,
        task_id: u64,
        meta: ReadPoolTaskMeta,
    ) -> impl Future<Output = Result<T, ReadPoolError>>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = oneshot::channel::<T>();
        let res = self.spawn_with_meta(
            async move {
                let res = f.await;
                let _ = tx.send(res);
            },
            priority,
            task_id,
            meta,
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
    set_max_time_slice(config.max_time_slice.0);
    let unified_read_pool_name = get_unified_read_pool_name();
    let keyspace_fair_scheduler = config
        .fair_schedule_enabled
        .then(|| Arc::new(KeyspaceFairScheduler::default()));
    let mut builder = YatpPoolBuilder::new(ReporterTicker { reporter });
    let raftkv = Arc::new(Mutex::new(engine));
    builder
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
        });
    let pool = if let Some(scheduler) = &keyspace_fair_scheduler {
        builder.build_custom_priority_pool(KeyspaceFairQueueFactory::new(scheduler.clone()))
    } else {
        builder.build_priority_pool(Arc::new(ReadPoolTaskPriorityProvider))
    };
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
        keyspace_fair_scheduler,
        pool_name: unified_read_pool_name,
    }
}

pub fn build_tokio_pool<E: Engine, R: FlowStatsReporter>(
    config: &UnifiedReadPoolConfig,
    reporter: R,
    engine: E,
) -> ReadPool {
    set_max_time_slice(config.max_time_slice.0);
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
            if let Some(ConfigValue::Duration(max_time_slice)) = unified.get("max_time_slice") {
                set_max_time_slice(Duration::from_millis(*max_time_slice));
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
    }
}

trait ReporterTickerHandle {
    fn try_tick(&mut self);
}

impl<R: FlowStatsReporter> ReporterTickerHandle for yatp_pool::TickerWrapper<ReporterTicker<R>> {
    fn try_tick(&mut self) {
        let _ = yatp_pool::TickerWrapper::try_tick(self);
    }
}

thread_local! {
    static REPORTER_TICKER: RefCell<Option<Box<dyn ReporterTickerHandle>>> = RefCell::new(None);
    static TOKIO_TASKS_SINCE_TICK: Cell<u64> = const { Cell::new(0) };
}

fn set_reporter_ticker<R: FlowStatsReporter>(ticker: yatp_pool::TickerWrapper<ReporterTicker<R>>) {
    REPORTER_TICKER.with(move |t| {
        let mut t = t.borrow_mut();
        if t.is_none() {
            *t = Some(Box::new(ticker));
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

fn try_tick_reporter_ticker_every_n_tasks(n: u64) {
    TOKIO_TASKS_SINCE_TICK.with(|counter| {
        let next = counter.get() + 1;
        if next >= n {
            counter.set(0);
            try_tick_reporter_ticker();
        } else {
            counter.set(next);
        }
    });
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        thread,
        time::{Duration, Instant},
    };

    use futures::channel::oneshot;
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

    fn task_cell_with_keyspace(
        keyspace_id: u32,
        task_id: u64,
        fixed_level: Option<u8>,
    ) -> TaskCell {
        let mut extras = Extras::new_multilevel(task_id, fixed_level);
        extras.set_metadata(encode_read_pool_task_metadata(keyspace_id));
        TaskCell::new(async {}, extras)
    }

    fn pop_keyspace_id(queue: &KeyspaceFairQueue<TaskCell>) -> u32 {
        let mut task_cell = queue.pop().unwrap();
        keyspace_id_from_read_pool_task_metadata(task_cell.mut_extras().metadata())
    }

    fn keyspace_fair_queue_for_test() -> (Arc<KeyspaceFairScheduler>, KeyspaceFairQueue<TaskCell>) {
        let scheduler = Arc::new(KeyspaceFairScheduler::default());
        let queue =
            KeyspaceFairQueue::new(scheduler.clone(), Arc::new(ReadPoolTaskPriorityProvider));
        (scheduler, queue)
    }

    #[test]
    fn test_keyspace_fair_queue_round_robin_keyspaces() {
        let (_, queue) = keyspace_fair_queue_for_test();
        queue.push(task_cell_with_keyspace(1, 1, None));
        queue.push(task_cell_with_keyspace(1, 2, None));
        queue.push(task_cell_with_keyspace(1, 3, None));
        queue.push(task_cell_with_keyspace(2, 4, None));

        assert_eq!(pop_keyspace_id(&queue), 1);
        assert_eq!(pop_keyspace_id(&queue), 2);
        assert_eq!(pop_keyspace_id(&queue), 1);
        assert_eq!(pop_keyspace_id(&queue), 1);
        assert!(queue.is_empty());
    }

    #[test]
    fn test_keyspace_fair_queue_preserves_task_priority_within_keyspace() {
        let (_, queue) = keyspace_fair_queue_for_test();
        queue.push(task_cell_with_keyspace(1, 1, Some(2)));
        queue.push(task_cell_with_keyspace(1, 2, Some(0)));

        let mut task_cell = queue.pop().unwrap();
        assert_eq!(task_cell.mut_extras().current_level(), 0);
        let mut task_cell = queue.pop().unwrap();
        assert_eq!(task_cell.mut_extras().current_level(), 2);
    }

    #[test]
    fn test_keyspace_fair_queue_new_keyspace_starts_from_virtual_time_floor() {
        let (scheduler, queue) = keyspace_fair_queue_for_test();
        let high_virtual_time = KEYSPACE_VIRTUAL_TIME_LAG_LIMIT * 2;
        scheduler.advance_max_virtual_time(high_virtual_time);

        queue.push(task_cell_with_keyspace(2, 10, None));

        let expected_virtual_time = high_virtual_time - KEYSPACE_VIRTUAL_TIME_LAG_LIMIT;
        let accounting = scheduler.get_or_create_accounting(2);
        assert_eq!(
            accounting.virtual_time.load(Ordering::Acquire),
            expected_virtual_time
        );
    }

    #[test]
    fn test_keyspace_fair_queue_precharges_on_pop() {
        let (scheduler, queue) = keyspace_fair_queue_for_test();
        queue.push(task_cell_with_keyspace(1, 1, None));

        assert_eq!(pop_keyspace_id(&queue), 1);

        let accounting = scheduler.get_or_create_accounting(1);
        assert_eq!(
            accounting.virtual_time.load(Ordering::Acquire),
            KEYSPACE_VIRTUAL_TIME_PRECHARGE
        );
    }

    #[test]
    fn test_keyspace_fair_queue_extra_charge_pushes_keyspace_back() {
        let (scheduler, queue) = keyspace_fair_queue_for_test();
        queue.push(task_cell_with_keyspace(1, 1, None));
        queue.push(task_cell_with_keyspace(1, 2, None));

        assert_eq!(pop_keyspace_id(&queue), 1);
        scheduler.charge_extra_if_exceeds_precharge(1, KEYSPACE_VIRTUAL_TIME_PRECHARGE + 100);
        queue.push(task_cell_with_keyspace(0, 3, None));

        assert_eq!(pop_keyspace_id(&queue), 0);
    }

    #[test]
    fn test_keyspace_fair_queue_low_frequency_keyspace_uses_virtual_time_floor() {
        let (scheduler, queue) = keyspace_fair_queue_for_test();
        queue.push(task_cell_with_keyspace(1, 1, None));
        queue.push(task_cell_with_keyspace(1, 2, None));

        assert_eq!(pop_keyspace_id(&queue), 1);
        queue.push(task_cell_with_keyspace(2, 3, None));
        scheduler.charge_extra_if_exceeds_precharge(
            1,
            KEYSPACE_VIRTUAL_TIME_PRECHARGE + KEYSPACE_VIRTUAL_TIME_LAG_LIMIT * 2,
        );
        queue.push(task_cell_with_keyspace(3, 4, None));

        let expected_virtual_time = scheduler.virtual_time_floor();
        let accounting = scheduler.get_or_create_accounting(3);
        assert_eq!(
            accounting.virtual_time.load(Ordering::Acquire),
            expected_virtual_time
        );
    }

    #[test]
    fn test_keyspace_fair_queue_catches_up_stale_keyspace_before_precharge() {
        let (scheduler, queue) = keyspace_fair_queue_for_test();
        queue.push(task_cell_with_keyspace(1, 1, None));

        let high_virtual_time = KEYSPACE_VIRTUAL_TIME_LAG_LIMIT * 2;
        scheduler.advance_max_virtual_time(high_virtual_time);

        assert_eq!(pop_keyspace_id(&queue), 1);

        let expected_virtual_time =
            high_virtual_time - KEYSPACE_VIRTUAL_TIME_LAG_LIMIT + KEYSPACE_VIRTUAL_TIME_PRECHARGE;
        let accounting = scheduler.get_or_create_accounting(1);
        assert_eq!(
            accounting.virtual_time.load(Ordering::Acquire),
            expected_virtual_time
        );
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
    fn test_yatp_fair_schedule_can_be_disabled() {
        let config = UnifiedReadPoolConfig {
            fair_schedule_enabled: false,
            ..Default::default()
        };

        let engine = TestEngineBuilder::new().build().unwrap();
        let pool = build_yatp_read_pool(&config, DummyReporter, engine);

        match pool {
            ReadPool::Yatp {
                keyspace_fair_scheduler,
                ..
            } => assert!(keyspace_fair_scheduler.is_none()),
            _ => panic!("expected yatp read pool"),
        }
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
