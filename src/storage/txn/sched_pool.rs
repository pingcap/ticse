// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    borrow::Cow,
    cell::RefCell,
    mem,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use collections::HashMap;
use file_system::{IoType, set_io_type};
use kvproto::pdpb::QueryKind;
use pd_client::{Feature, FeatureGate, keyspace::to_keyspace_name};
use prometheus::local::*;
use raftstore::store::WriteStats;
use tikv_util::{
    future::{PoolObserveMetadata, observe_pool},
    sys::{SysQuota, thread::ThreadBuildWrapper},
    yatp_pool::{
        self, FuturePool, PoolTicker, ScalableTokioHandle, ScalableTokioRuntime, YatpPoolBuilder,
    },
};
use tracker::TrackedFuture;

use crate::storage::{
    config::SCHED_MIN_WORKER_POOL_SIZE,
    kv::{Engine, FlowStatsReporter, Statistics, destroy_tls_engine, set_tls_engine},
    metrics::*,
    test_util::latest_feature_gate,
};

pub struct SchedLocalMetrics {
    local_scan_details: HashMap<&'static str, Statistics>,
    command_keyread_histogram_vec: LocalHistogramVec,
    local_write_stats: WriteStats,
}

thread_local! {
    static TLS_SCHED_METRICS: RefCell<SchedLocalMetrics> = RefCell::new(
        SchedLocalMetrics {
            local_scan_details: HashMap::default(),
            command_keyread_histogram_vec: KV_COMMAND_KEYREAD_HISTOGRAM_VEC.local(),
            local_write_stats:WriteStats::default(),
        }
    );

    static TLS_FEATURE_GATE: RefCell<FeatureGate> = RefCell::new(latest_feature_gate());

    static TLS_SCHED_TICKER: RefCell<Option<Box<dyn SchedTickerHandle>>> = RefCell::new(None);
}

#[derive(Clone)]
pub enum SchedPool {
    Yatp {
        pool: FuturePool,
        pool_name: String,
    },
    Tokio {
        handle: ScalableTokioHandle,
        task_monitor: tokio_metrics::TaskMonitor,
        pool_name: String,
    },
}

#[derive(Clone, Debug)]
pub struct SchedPoolTaskMeta {
    pub task_source: &'static str,
    pub task_type: &'static str,
    pub keyspace_id: Option<u32>,
    pub keyspace_name: Option<Cow<'static, str>>,
    pub observe_poll_cpu_time: bool,
}

impl SchedPoolTaskMeta {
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

impl Default for SchedPoolTaskMeta {
    fn default() -> Self {
        Self::new("unknown", "unknown", None)
    }
}

#[derive(Clone)]
pub struct SchedTicker<R: FlowStatsReporter> {
    reporter: R,
}

impl<R: FlowStatsReporter> PoolTicker for SchedTicker<R> {
    fn on_tick(&mut self) {
        tls_flush(&self.reporter);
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
    pub fn new_yatp<E: Engine, R: FlowStatsReporter>(
        engine: E,
        pool_size: usize,
        reporter: R,
        feature_gate: FeatureGate,
        name_prefix: &str,
    ) -> Self {
        let engine = Arc::new(Mutex::new(engine));
        // for low cpu quota env, set the max-thread-count as 4 to allow potential cases
        // that we need more thread than cpu num.
        let max_pool_size = std::cmp::max(
            pool_size,
            std::cmp::max(4, SysQuota::cpu_cores_quota() as usize),
        );
        let pool = YatpPoolBuilder::new(SchedTicker {
            reporter: reporter.clone(),
        })
            .thread_count(1, pool_size, max_pool_size)
            .name_prefix(name_prefix)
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
            })
            .build_future_pool();
        SchedPool::Yatp {
            pool,
            pool_name: name_prefix.to_owned(),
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

        let scalable_runtime =
            ScalableTokioRuntime::new_with_before_pause(runtime, max_pool_size, pool_size, || {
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
                pool_name: name_prefix.to_owned(),
            },
            scalable_runtime,
        )
    }

    pub fn spawn<F>(&self, future: F) -> Result<(), yatp_pool::Full>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        self.spawn_with_meta(future, SchedPoolTaskMeta::default())
    }

    pub fn spawn_with_meta<F>(
        &self,
        future: F,
        meta: SchedPoolTaskMeta,
    ) -> Result<(), yatp_pool::Full>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let pool_name = match self {
            SchedPool::Yatp { pool_name, .. } | SchedPool::Tokio { pool_name, .. } => {
                pool_name.clone()
            }
        };
        let observe_poll_cpu_time = meta.observe_poll_cpu_time;
        let future = observe_pool(future, meta.into_pool_observe_metadata(pool_name))
            .with_poll_cpu_time_observed(observe_poll_cpu_time);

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
            SchedPool::Yatp { pool, .. } => pool.spawn(tracked_future),
            SchedPool::Tokio {
                handle,
                task_monitor,
                ..
            } => {
                let future = TrackedFuture::new(async move {
                    tikv_util::init_task_local(tracked_future).await;
                    try_tick_sched_ticker();
                });
                // Instrument with tokio-metrics to track schedule wait time
                let instrumented = task_monitor.instrument(future);
                handle.spawn(instrumented);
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

pub fn tls_collect_query(region_id: u64, kind: QueryKind) {
    TLS_SCHED_METRICS.with(|m| {
        let mut m = m.borrow_mut();
        m.local_write_stats.add_query_num(region_id, kind);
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
mod tests {
    use std::{
        sync::{Arc, mpsc},
        thread,
        time::{Duration, Instant},
    };

    use engine_traits::CF_LOCK;
    use raftstore::store::ReadStats;

    use super::*;
    use crate::storage::TestEngineBuilder;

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
        pool.spawn(async move {
            let mut stats = Statistics::default();
            stats.lock.get = 1;
            tls_collect_scan_details(TEST_CMD, &stats);
            tls_collect_query(1, QueryKind::Commit);
            tx.send(()).unwrap();
        })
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
