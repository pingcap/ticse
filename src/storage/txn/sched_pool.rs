// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::{Cell, RefCell},
    future::Future,
    mem,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use collections::HashMap;
use cpu_time::ThreadTime;
use file_system::{IoType, set_io_type};
use futures::future::BoxFuture;
use kvproto::{kvrpcpb::CommandPri, pdpb::QueryKind};
use pd_client::{Feature, FeatureGate, keyspace::to_keyspace_name};
use pin_project::pin_project;
use prometheus::local::*;
use raftstore::store::{RegionPeerId, WriteStats};
use tikv_util::{
    sys::{SysQuota, thread::ThreadBuildWrapper},
    task_reschedule::PollRescheduleContextGuard,
    yatp_pool::{
        self, FuturePool, KeyspaceFairnessRecorder, KeyspaceMetrics, KeyspaceMetricsKeyResolver,
        KeyspaceQueuePolicy, KeyspaceTaskObserver, PoolTicker, ScalableTokioHandle,
        ScalableTokioRuntime, TaskMetadata, Turns, YatpKeyspaceFairQueue, YatpPoolBuilder,
        keyspace_metrics_key_resolver,
    },
};
use tracker::TrackedFuture;
use yatp::queue::Extras;

use crate::{
    read_pool::ReadPoolHandle,
    storage::{
        config::{SCHED_MIN_WORKER_POOL_SIZE, SchedulerKeyspaceFairnessConfig},
        kv::{Engine, FlowStatsReporter, Statistics, destroy_tls_engine, set_tls_engine},
        metrics::*,
        test_util::latest_feature_gate,
    },
};

pub struct SchedLocalMetrics {
    local_scan_details: HashMap<&'static str, Statistics>,
    command_keyread_histogram_vec: LocalHistogramVec,
    local_write_stats: WriteStats,
}

thread_local! {
    static TLS_SCHED_METRICS_INITIALIZED: Cell<bool> = const { Cell::new(false) };
    static TLS_SCHED_METRICS: RefCell<SchedLocalMetrics> = {
        TLS_SCHED_METRICS_INITIALIZED.set(true);
        RefCell::new(SchedLocalMetrics {
            local_scan_details: HashMap::default(),
            command_keyread_histogram_vec: KV_COMMAND_KEYREAD_HISTOGRAM_VEC.local(),
            local_write_stats: WriteStats::default(),
        })
    };

    static TLS_FEATURE_GATE: RefCell<FeatureGate> = RefCell::new(latest_feature_gate());

    static TLS_SCHED_TICKER: RefCell<Option<Box<dyn SchedTickerHandle>>> = RefCell::new(None);

    /// The pool this borrowed thread is prepared for. See `Lodging`.
    static TLS_LODGER: Cell<usize> = const { Cell::new(0) };
}

/// Starts a task on threads that belong to someone else.
pub type TaskSpawner = Box<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Lets the pool run its commands on borrowed threads, next to the network
/// tasks that receive them, so that a command needs no hand-off to a thread.
#[derive(Clone)]
pub struct Lodging {
    spawner: Arc<ArcSwapOption<TaskSpawner>>,
    /// Sets the thread locals that commands need, if another pool used this
    /// thread last.
    prepare: Arc<dyn Fn() + Send + Sync>,
}

impl Lodging {
    fn new<E: Engine, R: FlowStatsReporter>(
        engine: Arc<Mutex<E>>,
        ticker: yatp_pool::TickerWrapper<SchedTicker<R>>,
        feature_gate: FeatureGate,
    ) -> Self {
        // Not an address: a later pool may get the same one, and its commands
        // would then use the engine of this one.
        static LODGERS: AtomicUsize = AtomicUsize::new(1);
        let id = LODGERS.fetch_add(1, Ordering::Relaxed);
        let state = Mutex::new((ticker, feature_gate));
        Self {
            spawner: Arc::default(),
            prepare: Arc::new(move || {
                if TLS_LODGER.replace(id) == id {
                    return;
                }
                flush_sched_ticker();
                destroy_sched_ticker();
                // Safety: only this function sets the engine of a borrowed
                // thread, always with the same type.
                unsafe { destroy_tls_engine::<E>() };
                set_tls_engine(engine.lock().unwrap().clone());
                let (ticker, feature_gate) = &*state.lock().unwrap();
                set_sched_ticker(ticker.clone());
                TLS_FEATURE_GATE.with(|c| *c.borrow_mut() = feature_gate.clone());
                // Once per thread, not around each command: on Linux every
                // change reads the thread's counters from /proc. All local
                // I/O of a borrowed thread counts as foreground write.
                set_io_type(IoType::ForegroundWrite);
            }),
        }
    }

    fn lodge(&self, future: impl Future<Output = ()> + Send + 'static) -> BoxFuture<'static, ()> {
        Box::pin(Lodger {
            future,
            prepare: self.prepare.clone(),
        })
    }
}

/// Borrowed threads that take the read pool's tasks. They are prepared as for
/// commands, so both can take turns on one thread.
pub struct ReadLodging {
    prepare: Arc<dyn Fn() + Send + Sync>,
    turns: Arc<Turns>,
}

impl ReadLodging {
    /// `prepare` readies the current thread for a read. Of the borrowed
    /// threads, reads keep at most `threads` busy at a time.
    pub(crate) fn new(
        spawner: TaskSpawner,
        prepare: Arc<dyn Fn() + Send + Sync>,
        reads: &ReadPoolHandle,
        threads: usize,
    ) -> Self {
        let turns = Turns::new(threads, reads.keyspace_fair_queue(), Arc::new(spawner));
        Self { prepare, turns }
    }

    pub fn spawn(
        &self,
        future: impl Future<Output = ()> + Send + 'static,
        metadata: TaskMetadata,
        task_id: u64,
        fixed_level: Option<u8>,
    ) {
        let future = Lodger {
            future: async move {
                future.await;
                try_tick_sched_ticker();
            },
            prepare: self.prepare.clone(),
        };
        self.turns.spawn(metadata, task_id, fixed_level, future);
    }

    /// Decides whose turn it is.
    pub fn turns(&self) -> &Turns {
        &self.turns
    }
}

#[pin_project]
struct Lodger<F> {
    #[pin]
    future: F,
    prepare: Arc<dyn Fn() + Send + Sync>,
}

impl<F: Future> Future for Lodger<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        (this.prepare)();
        this.future.poll(cx)
    }
}

#[derive(Clone)]
pub enum SchedPool {
    Yatp {
        pool: FuturePool,
        fair_queue: Option<Arc<YatpKeyspaceFairQueue>>,
        fairness_config: SchedulerKeyspaceFairnessConfig,
        keyspace_metrics: Option<(Arc<KeyspaceMetrics>, KeyspaceMetricsKeyResolver)>,
    },
    Tokio {
        handle: ScalableTokioHandle,
        task_monitor: tokio_metrics::TaskMonitor,
        lodging: Lodging,
    },
}

/// Accounts every scheduler poll, including resumed and internal tasks. This
/// observer is independent of request diagnostics and RPC lifetime.
#[pin_project]
struct ObserveSchedFuture<F> {
    #[pin]
    future: F,
    recorder: Option<KeyspaceFairnessRecorder>,
    metrics: Option<KeyspaceTaskObserver>,
}

impl<F: Future> Future for ObserveSchedFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let cpu_start = ThreadTime::now();
        let wall_start = Instant::now();
        if let Some(metrics) = this.metrics.as_mut() {
            metrics.on_poll_start();
        }
        // Charge this poll to the group its dispatch popped the task from.
        let charge = this
            .recorder
            .as_ref()
            .map(KeyspaceFairnessRecorder::precharge);
        // Observability alone must not enable cooperative checkpoints. Zero
        // retains the write pool's queue-only fairness policy.
        let guard = this
            .recorder
            .as_ref()
            .map(KeyspaceFairnessRecorder::max_time_slice)
            .filter(|slice| !slice.is_zero())
            .map(|slice| PollRescheduleContextGuard::new(wall_start, slice));
        let result = this.future.poll(cx);
        drop(guard);
        let cpu_time = cpu_start.elapsed();
        let wall_time = wall_start.elapsed();
        if let Some(charge) = charge {
            charge.complete(cpu_time, wall_time);
        }
        if let Some(metrics) = this.metrics.as_mut() {
            metrics.on_poll_end(cpu_time, wall_time, result.is_ready());
        }
        result
    }
}

#[derive(Clone)]
pub struct SchedTicker<R: FlowStatsReporter> {
    reporter: R,
}

impl<R: FlowStatsReporter> PoolTicker for SchedTicker<R> {
    fn on_tick(&mut self) {
        tls_flush(&self.reporter);
        // A borrowed thread may also have run reads.
        if TLS_LODGER.get() != 0 {
            crate::storage::metrics::tls_flush(&self.reporter);
            crate::coprocessor::metrics::tls_flush(&self.reporter);
        }
    }
}

trait SchedTickerHandle {
    fn try_tick(&mut self);
    fn on_tick(&mut self);
}

impl<R: FlowStatsReporter> SchedTickerHandle for yatp_pool::TickerWrapper<SchedTicker<R>> {
    fn try_tick(&mut self) {
        let _ = yatp_pool::TickerWrapper::try_tick(self);
    }

    fn on_tick(&mut self) {
        yatp_pool::TickerWrapper::on_tick(self);
    }
}

impl SchedPool {
    /// Moves the pool's commands to other threads, or back with `None`. Only
    /// the Tokio pool can move.
    pub fn lodge_with(&self, spawner: Option<TaskSpawner>) -> bool {
        match self {
            SchedPool::Yatp { .. } => false,
            SchedPool::Tokio { lodging, .. } => {
                lodging.spawner.store(spawner.map(Arc::new));
                true
            }
        }
    }

    /// Moves the read pool's tasks to other threads, or back with `None`.
    /// Of the borrowed threads, reads keep at most `threads` busy at a time.
    pub fn lodge_reads(
        &self,
        reads: &ReadPoolHandle,
        spawner: Option<TaskSpawner>,
        threads: usize,
    ) -> bool {
        match self {
            SchedPool::Yatp { .. } => false,
            SchedPool::Tokio { lodging, .. } => {
                reads.lodge_with(spawner.map(|spawner| {
                    ReadLodging::new(spawner, lodging.prepare.clone(), reads, threads)
                }))
            }
        }
    }

    pub fn new_yatp<E: Engine, R: FlowStatsReporter>(
        engine: E,
        pool_size: usize,
        reporter: R,
        feature_gate: FeatureGate,
        name_prefix: &str,
        fairness_config: SchedulerKeyspaceFairnessConfig,
        enable_keyspace_metrics: bool,
    ) -> Self {
        let engine = Arc::new(Mutex::new(engine));
        // for low cpu quota env, set the max-thread-count as 4 to allow potential cases
        // that we need more thread than cpu num.
        let max_pool_size = std::cmp::max(
            pool_size,
            std::cmp::max(4, SysQuota::cpu_cores_quota() as usize),
        );
        let keyspace_metrics = enable_keyspace_metrics
            .then(|| yatp_pool::create_keyspace_metrics(name_prefix, to_keyspace_name));
        let mut builder = YatpPoolBuilder::new(SchedTicker {
            reporter: reporter.clone(),
        });
        builder
            .thread_count(1, pool_size, max_pool_size)
            .name_prefix(name_prefix)
            .keyspace_metrics(keyspace_metrics.clone())
            // Safety: by setting `after_start` and `before_stop`, `FuturePool` ensures
            // the tls_engine invariants.
            .after_start(move || {
                set_tls_engine(engine.lock().unwrap().clone());
                set_io_type(IoType::ForegroundWrite);
                TLS_FEATURE_GATE.with(|c| *c.borrow_mut() = feature_gate.clone());
            })
            .before_stop(move || unsafe {
                // Safety: we ensure the `set_` and `destroy_` calls use the same engine type.
                destroy_tls_engine::<E>();
                tls_flush(&reporter);
            });
        let (pool, fair_queue) = if fairness_config.enabled {
            // Writes use their own ledger without the read pool's CPU gate or
            // per-keyspace task cap. Internal force_spawn must remain accepted.
            // Yielded commands retain latches. Do not demote them behind newer
            // commands in the same keyspace based on accumulated running time.
            let (pool, queue) = builder
                .keyspace_queue_policy(KeyspaceQueuePolicy::Fifo)
                .max_active_keyspaces(fairness_config.max_active_keyspaces)
                .build_keyspace_fair_pool(None);
            (
                FuturePool::from_pool(pool, name_prefix, pool_size, usize::MAX),
                Some(queue),
            )
        } else {
            (builder.build_future_pool(), None)
        };
        let keyspace_metrics = keyspace_metrics
            .map(|metrics| (metrics, keyspace_metrics_key_resolver(fair_queue.clone())));
        SchedPool::Yatp {
            pool,
            fair_queue,
            fairness_config,
            keyspace_metrics,
        }
    }

    /// Build a Tokio-based scheduler pool.
    ///
    /// Returns the pool plus the owned runtime so callers can shut it down
    /// explicitly (e.g., during server shutdown) while cloned pools keep only a
    /// handle.
    pub fn new_tokio<E: Engine, R: FlowStatsReporter>(
        engine: E,
        pool_size: usize,
        reporter: R,
        feature_gate: FeatureGate,
        name_prefix: &str,
    ) -> (Self, ScalableTokioRuntime) {
        let engine = Arc::new(Mutex::new(engine));
        let thread_name_prefix = name_prefix.to_string();
        let props = tikv_util::thread_group::current_properties();
        let max_pool_size = std::cmp::max(
            SCHED_MIN_WORKER_POOL_SIZE,
            SysQuota::cpu_cores_quota().ceil() as usize,
        );
        let ticker = yatp_pool::TickerWrapper::new(SchedTicker { reporter });
        let lodging = Lodging::new(engine.clone(), ticker.clone(), feature_gate.clone());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .thread_name_fn(move || {
                static ATOMIC_ID: AtomicUsize = AtomicUsize::new(0);
                let id = ATOMIC_ID.fetch_add(1, Ordering::SeqCst);
                format!("{}-{}", thread_name_prefix, id)
            })
            .worker_threads(max_pool_size)
            .after_start_wrapper(move || {
                let engine = engine.lock().unwrap().clone();
                set_tls_engine(engine);
                set_io_type(IoType::ForegroundWrite);
                set_sched_ticker(ticker.clone());
                TLS_FEATURE_GATE.with(|c| *c.borrow_mut() = feature_gate.clone());
                tikv_util::thread_group::set_properties(props.clone());
            })
            .before_stop_wrapper(|| unsafe {
                flush_sched_ticker();
                destroy_sched_ticker();
                destroy_tls_engine::<E>();
            })
            .on_thread_park(|| {
                try_tick_sched_ticker();
            })
            .enable_all()
            .build()
            .unwrap();

        let scalable_runtime = ScalableTokioRuntime::new(runtime, max_pool_size, pool_size, || {
            flush_sched_ticker();
        });
        let handle = scalable_runtime.handle().unwrap();
        // Create TaskMonitor for schedule wait time metrics
        let task_monitor = tokio_metrics::TaskMonitor::new();

        // Spawn background task to collect and export metrics
        let metrics_task_monitor = task_monitor.clone();
        handle.spawn(async move {
            use std::time::Duration;
            let mut intervals = metrics_task_monitor.intervals();
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if let Some(metrics) = intervals.next() {
                    SCHED_TOKIO_POOL_MEAN_FIRST_POLL_DELAY
                        .set(metrics.mean_first_poll_delay().as_secs_f64());
                    SCHED_TOKIO_POOL_FIRST_POLL_COUNT.inc_by(metrics.first_poll_count);
                    SCHED_TOKIO_POOL_MEAN_IDLE_DURATION
                        .set(metrics.mean_idle_duration().as_secs_f64());
                    SCHED_TOKIO_POOL_MEAN_SCHEDULED_DURATION
                        .set(metrics.mean_scheduled_duration().as_secs_f64());
                    SCHED_TOKIO_POOL_MEAN_POLL_DURATION
                        .set(metrics.mean_poll_duration().as_secs_f64());
                }
            }
        });

        (
            SchedPool::Tokio {
                handle,
                task_monitor,
                lodging,
            },
            scalable_runtime,
        )
    }

    pub fn spawn<F>(
        &self,
        future: F,
        _priority: CommandPri,
        keyspace_id: u32,
        task_id: u64,
    ) -> Result<(), yatp_pool::Full>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        // Wrap future to track running tasks
        let tracked_future = async move {
            SCHED_POOL_RUNNING_TASKS_GAUGE.inc();
            future.await;
            SCHED_POOL_RUNNING_TASKS_GAUGE.dec();
        };

        // TODO: queue depth based backpressure
        // We want consistent behavior as the merged pool.
        // We rely solely on the running_write_bytes based backpressure.
        match self {
            SchedPool::Yatp {
                pool,
                fair_queue,
                fairness_config,
                keyspace_metrics,
            } => {
                if fair_queue.is_none() && keyspace_metrics.is_none() {
                    return pool.spawn(tracked_future);
                }
                let metrics = keyspace_metrics.as_ref().map(|(metrics, resolve_key)| {
                    metrics.maintain_keyspace_metrics_if_needed();
                    KeyspaceTaskObserver::new(metrics.clone(), keyspace_id, resolve_key.clone())
                });
                let recorder = fair_queue.as_ref().map(|queue| {
                    queue.maintain_queue_if_needed();
                    KeyspaceFairnessRecorder::new(
                        keyspace_id,
                        queue.get_fairness_ledger(),
                        fairness_config.use_wall_time,
                        fairness_config.slice_precharge_us,
                        Duration::from_micros(fairness_config.max_time_slice_us),
                    )
                });
                let future = ObserveSchedFuture {
                    future: tracked_future,
                    recorder,
                    metrics,
                };
                if fair_queue.is_none() {
                    return pool.spawn(future);
                }
                // The custom YATP runner needs per-task timing from these
                // extras. FIFO preserves the command ID without using levels
                // or attaching accumulated execution history.
                let mut extras = Extras::new_multilevel(task_id, None);
                yatp_pool::set_task_meta(
                    &mut extras,
                    &TaskMetadata {
                        keyspace_id,
                        fair_cpu_admission: None,
                    },
                );
                pool.spawn_with_extras(future, extras)
            }
            SchedPool::Tokio {
                handle,
                task_monitor,
                lodging,
            } => {
                let future = TrackedFuture::new(async move {
                    tikv_util::init_task_local(tracked_future).await;
                    try_tick_sched_ticker();
                });
                // Instrument with tokio-metrics to track schedule wait time
                let instrumented = task_monitor.instrument(future);
                match lodging.spawner.load().as_deref() {
                    Some(spawn) => spawn(lodging.lodge(instrumented)),
                    None => {
                        handle.spawn(instrumented);
                    }
                }
                Ok(())
            }
        }
    }
}

pub fn tls_collect_scan_details(cmd: &'static str, stats: &Statistics) {
    TLS_SCHED_METRICS.with(|m| {
        m.borrow_mut()
            .local_scan_details
            .entry(cmd)
            .or_default()
            .add(stats);
    });
}

/// Checks whether this thread has collected scheduler metrics.
pub(crate) fn tls_metrics_initialized() -> bool {
    TLS_SCHED_METRICS_INITIALIZED.get()
}

pub fn tls_flush<R: FlowStatsReporter>(reporter: &R) {
    TLS_SCHED_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        for (cmd, stat) in m.local_scan_details.drain() {
            for (cf, cf_details) in stat.details().iter() {
                for (tag, count) in cf_details.iter() {
                    KV_COMMAND_SCAN_DETAILS
                        .with_label_values(&[cmd, *cf, *tag])
                        .inc_by(*count as u64);
                }
            }
        }
        m.command_keyread_histogram_vec.flush();

        // Report PD metrics
        if !m.local_write_stats.is_empty() {
            let mut write_stats = WriteStats::default();
            mem::swap(&mut write_stats, &mut m.local_write_stats);
            reporter.report_write_stats(write_stats);
        }
    });
}

pub fn tls_collect_query(peer: RegionPeerId, kind: QueryKind) {
    TLS_SCHED_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        m.local_write_stats.add_query_num(peer, kind);
    });
}

pub fn tls_collect_keyread_histogram_vec(cmd: &str, count: f64) {
    TLS_SCHED_METRICS.with(|m| {
        m.borrow_mut()
            .command_keyread_histogram_vec
            .with_label_values(&[cmd])
            .observe(count);
    });
}

fn set_sched_ticker<R: FlowStatsReporter>(ticker: yatp_pool::TickerWrapper<SchedTicker<R>>) {
    TLS_SCHED_TICKER.with(move |t| {
        let mut t = t.borrow_mut();
        if t.is_none() {
            *t = Some(Box::new(ticker));
        }
    });
}

fn destroy_sched_ticker() {
    TLS_SCHED_TICKER.with(|t| {
        t.borrow_mut().take();
    });
}

fn try_tick_sched_ticker() {
    TLS_SCHED_TICKER.with(|t| {
        if let Some(ticker) = t.borrow_mut().as_mut() {
            ticker.try_tick();
        }
    });
}

fn flush_sched_ticker() {
    TLS_SCHED_TICKER.with(|t| {
        if let Some(ticker) = t.borrow_mut().as_mut() {
            ticker.on_tick();
        }
    });
}

pub fn tls_can_enable(feature: Feature) -> bool {
    TLS_FEATURE_GATE.with(|feature_gate| feature_gate.borrow().can_enable(feature))
}

#[cfg(test)]
pub fn set_tls_feature_gate(feature_gate: FeatureGate) {
    TLS_FEATURE_GATE.with(|f| *f.borrow_mut() = feature_gate);
}

#[cfg(test)]
pub mod tests {
    use std::{
        sync::{Arc, mpsc},
        thread,
        time::{Duration, Instant},
    };

    use engine_traits::CF_LOCK;
    use futures::{channel::oneshot, executor::block_on, future::poll_fn, task::noop_waker};
    use raftstore::store::ReadStats;
    use tikv_util::{
        fairness::FairnessRecorder,
        task_reschedule::is_reschedule_context_active,
        yatp_pool::{KeyspaceFairnessLedger, KeyspaceGroupKey},
    };
    use txn_types::Key;
    use yatp::{
        queue::{PopResult, TaskCell as _, TaskQueue},
        task::future::TaskCell,
    };

    use super::*;
    use crate::storage::{
        MockLockManager, Snapshot, TestEngineBuilder,
        kv::{BTreeEngine, SnapContext, snapshot, with_tls_engine},
        mvcc::SnapshotReader,
        txn::{
            commands::{Rollback, WriteContext, test_util::prewrite},
            txn_status_cache::TxnStatusCache,
        },
    };

    const TEST_CMD: &str = "sched_tokio_tls_flush_test";

    #[derive(Clone, Default)]
    struct TestReporter {
        write_stats_count: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl FlowStatsReporter for TestReporter {
        fn report_read_stats(&self, _read_stats: ReadStats) {}

        fn report_write_stats(&self, _write_stats: WriteStats) {
            self.write_stats_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn new_fair_pool(name: &str, max_time_slice_us: u64) -> SchedPool {
        // Fix max as well as core workers: a scalable YATP pool starts all
        // workers before surplus workers reach their first pause boundary.
        let (pool, queue) = YatpPoolBuilder::new(SchedTicker {
            reporter: TestReporter::default(),
        })
        .thread_count(1, 1, 1)
        .name_prefix(name)
        .keyspace_queue_policy(KeyspaceQueuePolicy::Fifo)
        .build_keyspace_fair_pool(None);
        SchedPool::Yatp {
            pool: FuturePool::from_pool(pool, name, 1, usize::MAX),
            fair_queue: Some(queue),
            keyspace_metrics: None,
            fairness_config: SchedulerKeyspaceFairnessConfig {
                enabled: true,
                max_time_slice_us,
                ..Default::default()
            },
        }
    }

    /// A later pool can get the memory of one that is gone. Here all pools take
    /// their engine from the same place.
    #[test]
    fn test_borrowed_thread_never_keeps_the_engine_of_another_pool() {
        let place = Arc::new(Mutex::new(TestEngineBuilder::new().build().unwrap()));
        for i in 0..3_u8 {
            let key = Key::from_raw(&[i]);
            let engine = TestEngineBuilder::new().build().unwrap();
            engine.put_unversioned(CF_LOCK, key.clone(), vec![i]);
            *place.lock().unwrap() = engine;
            let ticker = yatp_pool::TickerWrapper::new(SchedTicker {
                reporter: TestReporter::default(),
            });
            let lodging = Lodging::new(place.clone(), ticker, latest_feature_gate());
            (lodging.prepare)();
            // Safety: `prepare` sets an engine of this type.
            let snapshot = unsafe {
                with_tls_engine(|engine: &mut BTreeEngine| {
                    block_on(snapshot(engine, SnapContext::default())).unwrap()
                })
            };
            assert_eq!(snapshot.get_cf(CF_LOCK, &key).unwrap(), Some(vec![i]));
        }
        destroy_sched_ticker();
        // Safety: as above.
        unsafe { destroy_tls_engine::<BTreeEngine>() };
    }

    #[test]
    fn test_scheduler_keyspace_fairness_preserves_fifo_on_requeue() {
        let pool = SchedPool::new_yatp(
            TestEngineBuilder::new().build().unwrap(),
            1,
            TestReporter::default(),
            latest_feature_gate(),
            "sched-fair-fifo",
            SchedulerKeyspaceFairnessConfig {
                enabled: true,
                ..Default::default()
            },
            false,
        );
        let SchedPool::Yatp {
            pool,
            fair_queue: Some(queue),
            ..
        } = pool
        else {
            panic!("expected a fair YATP pool");
        };
        // Use the production constructor, then stop workers so they cannot
        // consume tasks while checking the configured queue's ordering.
        pool.shutdown();
        for (id, fixed_level) in [(1, None), (2, Some(0)), (3, Some(2)), (4, None)] {
            let mut extras = Extras::new_multilevel(id, fixed_level);
            yatp_pool::set_task_meta(
                &mut extras,
                &TaskMetadata {
                    keyspace_id: 7,
                    fair_cpu_admission: None,
                },
            );
            queue.push(TaskCell::new(std::future::pending::<()>(), extras));
        }
        for (index, expected_id) in [1, 2, 3, 4, 1].iter().copied().enumerate() {
            let PopResult::Ready(mut task) = queue.pop() else {
                panic!("expected a ready scheduler task");
            };
            let extras = task.task_cell.mut_extras();
            assert_eq!(extras.task_id(), expected_id);
            // FIFO must not attach execution history that could demote a
            // command while it continues holding scheduler latches.
            assert!(extras.running_time().is_none());
            if index == 0 {
                queue.push(task.task_cell);
            }
        }
        assert!(queue.pop().is_empty());
    }

    #[test]
    fn test_scheduler_keyspace_fairness_selects_first_and_woken_tasks_by_tenant() {
        // Hold the only worker while queuing noisy work before the victim. This
        // makes selection deterministic, without depending on wall-time P99s.
        for resumed in [false, true] {
            let pool = new_fair_pool(
                if resumed {
                    "sched-fair-wake"
                } else {
                    "sched-fair-first"
                },
                0,
            );
            let (result_tx, result_rx) = mpsc::channel();
            let (wake_tx, wake_rx) = oneshot::channel();
            if resumed {
                let (polled_tx, polled_rx) = mpsc::channel();
                let tx = result_tx.clone();
                pool.spawn(
                    async move {
                        polled_tx.send(()).unwrap();
                        wake_rx.await.unwrap();
                        tx.send(2).unwrap();
                    },
                    CommandPri::High,
                    2,
                    2,
                )
                .unwrap();
                polled_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            }
            let (blocked_tx, blocked_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            pool.spawn(
                async move {
                    blocked_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                },
                CommandPri::High,
                3,
                3,
            )
            .unwrap();
            blocked_rx.recv_timeout(Duration::from_secs(5)).unwrap();

            for id in 10..30 {
                let tx = result_tx.clone();
                pool.spawn(
                    async move {
                        tx.send(1).unwrap();
                    },
                    CommandPri::High,
                    1,
                    id,
                )
                .unwrap();
            }
            if resumed {
                wake_tx.send(()).unwrap();
            } else {
                let tx = result_tx.clone();
                pool.spawn(
                    async move {
                        tx.send(2).unwrap();
                    },
                    CommandPri::High,
                    2,
                    2,
                )
                .unwrap();
            }
            let SchedPool::Yatp {
                fair_queue: Some(queue),
                pool: inner,
                ..
            } = &pool
            else {
                panic!("expected a fair YATP pool");
            };
            queue
                .get_fairness_ledger()
                .increase_vt(KeyspaceGroupKey::Keyspace(1), 1_000_000);
            release_tx.send(()).unwrap();
            assert_eq!(
                result_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                2,
                "resumed={resumed}"
            );
            for _ in 0..20 {
                assert_eq!(result_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
            }
            inner.shutdown();
        }
    }

    #[test]
    fn test_scheduler_keyspace_fairness_checkpoint_yields_to_waiting_tenant() {
        assert_yields_to_waiting_tenant(
            "sched-fair-checkpoint",
            tikv_util::cooperative_checkpoint(),
        );
    }

    /// Run work in an expired first poll with another tenant queued on the
    /// only worker. The other tenant must run before the work completes.
    pub fn assert_yields_to_waiting_tenant(
        name: &str,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        let pool = new_fair_pool(name, 100);
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        let tx = result_tx.clone();
        pool.spawn(
            async move {
                started_tx.send(()).unwrap();
                release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                // Ensure this poll has exhausted the configured slice.
                let start = Instant::now();
                while start.elapsed() < Duration::from_millis(1) {
                    std::hint::spin_loop();
                }
                work.await;
                tx.send(1).unwrap();
            },
            CommandPri::Normal,
            1,
            1,
        )
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        pool.spawn(
            async move {
                result_tx.send(2).unwrap();
            },
            CommandPri::Normal,
            2,
            2,
        )
        .unwrap();
        release_tx.send(()).unwrap();
        assert_eq!(result_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 2);
        assert_eq!(result_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
        let SchedPool::Yatp { pool, .. } = pool else {
            unreachable!()
        };
        pool.shutdown();
    }

    #[test]
    fn test_scheduler_keyspace_fairness_batch_rollback_yields_without_changing_writes() {
        use concurrency_manager::ConcurrencyManager;
        use txn_types::{Key, Mutation, WriteType};

        let keys: Vec<_> = (0..64)
            .map(|i| Key::from_raw(format!("key-{i:03}").as_bytes()))
            .collect();
        let mut engine = TestEngineBuilder::new().build().unwrap();
        prewrite(
            &mut engine,
            &mut Statistics::default(),
            keys.iter()
                .map(|key| Mutation::Put((key.clone(), b"value".to_vec()), Default::default()))
                .collect(),
            keys[0].to_raw().unwrap(),
            10,
            None,
        )
        .unwrap();
        let snapshot = engine.snapshot(Default::default()).unwrap();
        assert!(snapshot.is_sync());
        let mut expected_writes = None;
        for slice in [0, 100] {
            let pool = new_fair_pool(&format!("sched-fair-rollback-{slice}"), slice);
            let (started_tx, started_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let (order_tx, order_rx) = mpsc::channel();
            let (write_tx, write_rx) = mpsc::channel();
            let tx = order_tx.clone();
            let snapshot = snapshot.clone();
            let cmd = Rollback::new(keys.clone(), 10.into(), false, Default::default()).cmd;
            pool.spawn(
                async move {
                    started_tx.send(()).unwrap();
                    release_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                    // Exhaust this poll's slice with real elapsed time. The
                    // command itself must yield; do not alter tenant virtual time.
                    let start = Instant::now();
                    while start.elapsed() < Duration::from_millis(1) {
                        std::hint::spin_loop();
                    }
                    let mut statistics = Statistics::default();
                    let lock_mgr = MockLockManager::new();
                    let txn_status_cache = TxnStatusCache::new_for_test();
                    let context = WriteContext {
                        lock_mgr: &lock_mgr,
                        concurrency_manager: ConcurrencyManager::new(10.into()),
                        extra_op: Default::default(),
                        extra_cf_scan_mode: Default::default(),
                        statistics: &mut statistics,
                        async_apply_prewrite: false,
                        txn_status_cache: &txn_status_cache,
                    };
                    let result = crate::command_process_write!(cmd, snapshot, context).unwrap();
                    assert_eq!(result.rows, 64);
                    tx.send(1).unwrap();
                    write_tx.send(result.to_be_write).unwrap();
                },
                CommandPri::Normal,
                1,
                1,
            )
            .unwrap();
            started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            pool.spawn(
                async move { order_tx.send(2).unwrap() },
                CommandPri::Normal,
                2,
                2,
            )
            .unwrap();
            release_tx.send(()).unwrap();
            let order = [
                order_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
                order_rx.recv_timeout(Duration::from_secs(5)).unwrap(),
            ];
            assert_eq!(order, if slice == 0 { [1, 2] } else { [2, 1] });
            let writes = write_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            if let Some(expected) = &expected_writes {
                assert_eq!(&writes.modifies, expected);
                engine.write(&Default::default(), writes).unwrap();
            } else {
                assert!(!writes.modifies.is_empty());
                expected_writes = Some(writes.modifies);
            }
            let SchedPool::Yatp { pool, .. } = pool else {
                unreachable!()
            };
            pool.shutdown();
        }
        // Check the completed write batch, not just scheduling order.
        let snapshot = engine.snapshot(Default::default()).unwrap();
        let mut reader = SnapshotReader::new(10.into(), snapshot, true);
        for key in keys {
            assert!(reader.load_lock(&key).unwrap().is_none());
            assert_eq!(
                reader.get_txn_commit_record(&key).unwrap().info(),
                Some((10.into(), WriteType::Rollback)),
            );
        }
    }

    #[derive(Default)]
    struct PollCharges(Mutex<Vec<(KeyspaceGroupKey, bool)>>);

    impl FairnessRecorder<KeyspaceGroupKey> for PollCharges {
        fn increase_vt(&self, group: KeyspaceGroupKey, _vt: u64) {
            self.0.lock().unwrap().push((group, true));
        }
        fn decrease_vt(&self, group: KeyspaceGroupKey, _vt: u64) {
            self.0.lock().unwrap().push((group, false));
        }
    }

    impl KeyspaceFairnessLedger for PollCharges {
        fn route(&self, keyspace_id: u32) -> KeyspaceGroupKey {
            KeyspaceGroupKey::Keyspace(keyspace_id)
        }

        fn record_usage(&self, _keyspace_id: u32, _used_us: u64) {}
    }

    #[test]
    fn test_scheduler_keyspace_fairness_charges_each_poll_without_request_metrics() {
        for slice in [0, 1_000] {
            let charges = Arc::new(PollCharges::default());
            let mut polls = 0;
            let future = poll_fn(|_| {
                assert_eq!(is_reschedule_context_active(), slice != 0);
                polls += 1;
                if polls == 1 {
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            });
            let mut future = Box::pin(ObserveSchedFuture {
                metrics: None,
                future,
                recorder: Some(KeyspaceFairnessRecorder::new(
                    42,
                    charges.clone(),
                    true,
                    1_000_000_000,
                    Duration::from_micros(slice),
                )),
            });
            let waker = noop_waker();
            let mut cx = Context::from_waker(&waker);
            assert!(future.as_mut().poll(&mut cx).is_pending());
            assert!(!is_reschedule_context_active());
            let group = KeyspaceGroupKey::Keyspace(42);
            assert_eq!(
                *charges.0.lock().unwrap(),
                vec![(group, true), (group, false)]
            );
            assert!(future.as_mut().poll(&mut cx).is_ready());
            assert!(!is_reschedule_context_active());
            assert_eq!(
                *charges.0.lock().unwrap(),
                vec![(group, true), (group, false), (group, true), (group, false)]
            );
        }
    }

    fn keyspace_histogram(
        name: &str,
        pool: &str,
        keyspace: &str,
    ) -> Option<prometheus::proto::Histogram> {
        prometheus::gather()
            .iter()
            .find(|family| family.get_name() == name)?
            .get_metric()
            .iter()
            .find(|metric| {
                let labels = metric.get_label();
                let has = |name: &str, value: &str| {
                    labels
                        .iter()
                        .any(|label| label.get_name() == name && label.get_value() == value)
                };
                has("name", pool) && has("keyspace_id", keyspace)
            })
            .map(|metric| metric.get_histogram().clone())
    }

    #[test]
    fn test_scheduler_keyspace_metrics_cover_polls_after_response_with_and_without_fairness() {
        const CPU: &str = "tikv_yatp_pool_keyspace_task_slice_cpu_duration_seconds";
        const WALL: &str = "tikv_yatp_pool_keyspace_task_active_wall_duration_seconds";
        const WAIT: &str = "tikv_yatp_pool_keyspace_task_dispatch_wait_duration_seconds";
        for fairness in [false, true] {
            for enabled in [false, true] {
                let name = format!("sched-metrics-{fairness}-{enabled}");
                let pool = SchedPool::new_yatp(
                    TestEngineBuilder::new().build().unwrap(),
                    1,
                    TestReporter::default(),
                    latest_feature_gate(),
                    &name,
                    SchedulerKeyspaceFairnessConfig {
                        enabled: fairness,
                        max_time_slice_us: 0,
                        ..Default::default()
                    },
                    enabled,
                );
                let (early_tx, early_rx) = mpsc::channel();
                let mut first_poll = true;
                // An early response leaves the scheduler task pending on write
                // completion; the following wake must remain attributed.
                pool.spawn(
                    poll_fn(move |cx| {
                        assert!(!is_reschedule_context_active());
                        if first_poll {
                            first_poll = false;
                            early_tx.send(cx.waker().clone()).unwrap();
                            Poll::Pending
                        } else {
                            Poll::Ready(())
                        }
                    }),
                    CommandPri::Normal,
                    2,
                    2,
                )
                .unwrap();
                let waker = early_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                pool.spawn(async {}, CommandPri::Normal, 1, 1).unwrap();
                let SchedPool::Yatp {
                    pool: inner,
                    keyspace_metrics,
                    ..
                } = &pool
                else {
                    unreachable!()
                };
                assert_eq!(keyspace_metrics.is_some(), enabled);
                // Wait for both first polls to finish before emulating the
                // durable-write callback, so immediate repoll cannot mask wake.
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let first_polls_recorded = !enabled
                        || keyspace_histogram(CPU, &name, "2")
                            .is_some_and(|histogram| histogram.get_sample_count() == 1);
                    if inner.get_running_task_count() == 1 && first_polls_recorded {
                        break;
                    }
                    assert!(Instant::now() < deadline);
                    thread::sleep(Duration::from_millis(1));
                }
                assert_eq!(
                    keyspace_histogram(WALL, &name, "2").map(|h| h.get_sample_count()),
                    enabled.then_some(0),
                );
                waker.wake();
                while inner.get_running_task_count() != 0 {
                    assert!(Instant::now() < deadline);
                    thread::sleep(Duration::from_millis(1));
                }
                inner.shutdown();
                for (keyspace, polls) in [("1", 1), ("2", 2)] {
                    for (metric, samples) in [(CPU, polls), (WAIT, polls), (WALL, 1)] {
                        let histogram = keyspace_histogram(metric, &name, keyspace);
                        assert_eq!(
                            histogram.as_ref().map(|h| h.get_sample_count()),
                            enabled.then_some(samples),
                            "{name} {keyspace} {metric}",
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_tokio_pool_flushes_scheduler_tls_metrics_while_running() {
        let engine = TestEngineBuilder::new().build().unwrap();
        let reporter = TestReporter::default();
        let (pool, mut runtime) = SchedPool::new_tokio(
            engine,
            1,
            reporter.clone(),
            latest_feature_gate(),
            "sched-tokio-flush-test",
        );

        let scan_counter = KV_COMMAND_SCAN_DETAILS.with_label_values(&[TEST_CMD, CF_LOCK, "get"]);
        let scan_count_before = scan_counter.get();
        let (tx, rx) = mpsc::channel();
        pool.spawn(
            async move {
                let mut stats = Statistics::default();
                stats.lock.get = 1;
                tls_collect_scan_details(TEST_CMD, &stats);
                tls_collect_query(RegionPeerId::new(1, 2), QueryKind::Commit);
                tx.send(()).unwrap();
            },
            CommandPri::Normal,
            0,
            0,
        )
        .unwrap();
        rx.recv_timeout(Duration::from_secs(3)).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        while scan_counter.get() == scan_count_before && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }

        assert_eq!(scan_counter.get(), scan_count_before + 1);
        assert_eq!(
            reporter
                .write_stats_count
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );

        runtime.shutdown();
    }
}
