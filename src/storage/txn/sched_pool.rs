// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cell::RefCell,
    convert::TryFrom,
    mem,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use collections::HashMap;
use file_system::{IoType, set_io_type};
use kvproto::pdpb::QueryKind;
use pd_client::{Feature, FeatureGate};
use prometheus::local::*;
use raftstore::store::WriteStats;
use tikv_util::{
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
    },
    Tokio {
        handle: ScalableTokioHandle,
        task_monitor: tokio_metrics::TaskMonitor,
        metrics_flusher_taken: Arc<AtomicBool>,
    },
}

#[derive(Clone)]
pub struct SchedTicker<R: FlowStatsReporter> {
    reporter: R,
}

const SCHED_TOKIO_POOL_SLOW_POLL_THRESHOLD: Duration = Duration::from_micros(50);

// Keep interval totals as Prometheus counters so scrape-aligned means preserve
// all work between scrapes. The current first-poll backlog needs the cumulative
// snapshot because an interval delta cannot represent outstanding tasks.
fn record_tokio_pool_metrics(
    metrics: tokio_metrics::TaskMetrics,
    cumulative: tokio_metrics::TaskMetrics,
    active_thread_count: usize,
    global_queue_depth: usize,
) {
    SCHED_TOKIO_POOL_MEAN_FIRST_POLL_DELAY.set(metrics.mean_first_poll_delay().as_secs_f64());
    SCHED_TOKIO_POOL_FIRST_POLL_COUNT.inc_by(metrics.first_poll_count);
    SCHED_TOKIO_POOL_FIRST_POLL_DELAY.inc_by(metrics.total_first_poll_delay.as_secs_f64());
    SCHED_TOKIO_POOL_MEAN_IDLE_DURATION.set(metrics.mean_idle_duration().as_secs_f64());
    SCHED_TOKIO_POOL_MEAN_SCHEDULED_DURATION.set(metrics.mean_scheduled_duration().as_secs_f64());
    SCHED_TOKIO_POOL_MEAN_POLL_DURATION.set(metrics.mean_poll_duration().as_secs_f64());

    SCHED_TOKIO_POOL_SCHEDULED_COUNT.inc_by(metrics.total_scheduled_count);
    SCHED_TOKIO_POOL_SCHEDULED_DURATION.inc_by(metrics.total_scheduled_duration.as_secs_f64());
    SCHED_TOKIO_POOL_POLL_COUNT.inc_by(metrics.total_poll_count);
    SCHED_TOKIO_POOL_POLL_DURATION.inc_by(metrics.total_poll_duration.as_secs_f64());
    SCHED_TOKIO_POOL_SLOW_POLL_COUNT.inc_by(metrics.total_slow_poll_count);
    SCHED_TOKIO_POOL_SLOW_POLL_DURATION.inc_by(metrics.total_slow_poll_duration.as_secs_f64());

    let pending_first_poll = cumulative
        .instrumented_count
        .saturating_sub(cumulative.first_poll_count);
    SCHED_TOKIO_POOL_PENDING_FIRST_POLL_TASKS
        .set(i64::try_from(pending_first_poll).unwrap_or(i64::MAX));
    SCHED_TOKIO_POOL_ACTIVE_THREAD_COUNT
        .set(i64::try_from(active_thread_count).unwrap_or(i64::MAX));
    SCHED_TOKIO_POOL_GLOBAL_QUEUE_DEPTH.set(i64::try_from(global_queue_depth).unwrap_or(i64::MAX));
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
        SchedPool::Yatp { pool }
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
        let task_monitor = tokio_metrics::TaskMonitor::with_slow_poll_threshold(
            SCHED_TOKIO_POOL_SLOW_POLL_THRESHOLD,
        );
        let initial_metrics = task_monitor.cumulative();
        record_tokio_pool_metrics(
            initial_metrics,
            initial_metrics,
            handle.get_pool_size(),
            handle.global_queue_depth(),
        );
        // Keep scheduler-local metrics moving even when application traffic is
        // idle. Pool health metrics are collected by an independent worker.
        handle.spawn(async {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                try_tick_sched_ticker();
            }
        });

        (
            SchedPool::Tokio {
                handle,
                task_monitor,
                metrics_flusher_taken: Arc::new(AtomicBool::new(false)),
            },
            scalable_runtime,
        )
    }

    /// Returns a callback that exports Tokio scheduler metrics.
    ///
    /// Run it outside the scheduler runtime so starvation of that runtime does
    /// not also prevent its metrics from being refreshed. The callback can be
    /// taken only once so interval counters cannot be exported twice.
    pub fn tokio_metrics_flusher(&self) -> Option<impl FnMut() + Send + 'static> {
        let SchedPool::Tokio {
            handle,
            task_monitor,
            metrics_flusher_taken,
        } = self
        else {
            return None;
        };
        if metrics_flusher_taken.swap(true, Ordering::AcqRel) {
            return None;
        }
        let handle = handle.clone();
        let task_monitor = task_monitor.clone();
        let mut intervals = task_monitor.intervals();
        Some(move || {
            let metrics = intervals.next().expect("task metrics iterator is infinite");
            record_tokio_pool_metrics(
                metrics,
                task_monitor.cumulative(),
                handle.get_pool_size(),
                handle.global_queue_depth(),
            );
        })
    }

    pub fn spawn<F>(&self, future: F) -> Result<(), yatp_pool::Full>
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
            SchedPool::Yatp { pool } => pool.spawn(tracked_future),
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
        sync::{Arc, Mutex, mpsc},
        task::Poll,
        thread,
        time::{Duration, Instant},
    };

    use engine_traits::CF_LOCK;
    use futures::{executor::block_on, future::poll_fn};
    use raftstore::store::ReadStats;

    use super::*;
    use crate::storage::TestEngineBuilder;

    const TEST_CMD: &str = "sched_tokio_tls_flush_test";
    static TOKIO_POOL_METRIC_TEST_LOCK: Mutex<()> = Mutex::new(());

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
        let _guard = TOKIO_POOL_METRIC_TEST_LOCK.lock().unwrap();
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

    #[test]
    fn test_tokio_metrics_flusher_observes_starved_scheduler() {
        let _guard = TOKIO_POOL_METRIC_TEST_LOCK.lock().unwrap();
        let engine = TestEngineBuilder::new().build().unwrap();
        let (pool, mut runtime) = SchedPool::new_tokio(
            engine,
            1,
            TestReporter::default(),
            latest_feature_gate(),
            "sched-tokio-metrics-test",
        );
        let mut flush_metrics = pool.tokio_metrics_flusher().unwrap();
        assert!(pool.tokio_metrics_flusher().is_none());
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        pool.spawn(async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap();
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        let (done_tx, done_rx) = mpsc::channel();
        pool.spawn(async move { done_tx.send(()).unwrap() })
            .unwrap();
        flush_metrics();

        assert_eq!(SCHED_TOKIO_POOL_PENDING_FIRST_POLL_TASKS.get(), 1);
        assert!(SCHED_TOKIO_POOL_GLOBAL_QUEUE_DEPTH.get() >= 1);

        release_tx.send(()).unwrap();
        done_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        runtime.shutdown();
    }

    #[test]
    fn test_record_tokio_pool_metrics_exports_cause_signals() {
        let _guard = TOKIO_POOL_METRIC_TEST_LOCK.lock().unwrap();
        let monitor = tokio_metrics::TaskMonitor::with_slow_poll_threshold(Duration::ZERO);
        let mut intervals = monitor.intervals();
        intervals.next().unwrap();

        let mut first_poll = true;
        block_on(monitor.instrument(poll_fn(move |cx| {
            if first_poll {
                first_poll = false;
                cx.waker().wake_by_ref();
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })));
        let _pending_task = monitor.instrument(async {});

        let metrics = intervals.next().unwrap();
        let scheduled_count_before = SCHED_TOKIO_POOL_SCHEDULED_COUNT.get();
        let first_poll_delay_before = SCHED_TOKIO_POOL_FIRST_POLL_DELAY.get();
        let scheduled_duration_before = SCHED_TOKIO_POOL_SCHEDULED_DURATION.get();
        let poll_count_before = SCHED_TOKIO_POOL_POLL_COUNT.get();
        let poll_duration_before = SCHED_TOKIO_POOL_POLL_DURATION.get();
        let slow_poll_count_before = SCHED_TOKIO_POOL_SLOW_POLL_COUNT.get();
        let slow_poll_duration_before = SCHED_TOKIO_POOL_SLOW_POLL_DURATION.get();

        record_tokio_pool_metrics(metrics, monitor.cumulative(), 3, 5);

        assert_eq!(
            SCHED_TOKIO_POOL_SCHEDULED_COUNT.get() - scheduled_count_before,
            metrics.total_scheduled_count
        );
        assert_eq!(
            SCHED_TOKIO_POOL_POLL_COUNT.get() - poll_count_before,
            metrics.total_poll_count
        );
        assert_eq!(
            SCHED_TOKIO_POOL_SLOW_POLL_COUNT.get() - slow_poll_count_before,
            metrics.total_slow_poll_count
        );
        assert_eq!(
            SCHED_TOKIO_POOL_FIRST_POLL_DELAY.get() - first_poll_delay_before,
            metrics.total_first_poll_delay.as_secs_f64()
        );
        assert_eq!(
            SCHED_TOKIO_POOL_SCHEDULED_DURATION.get() - scheduled_duration_before,
            metrics.total_scheduled_duration.as_secs_f64()
        );
        assert_eq!(
            SCHED_TOKIO_POOL_POLL_DURATION.get() - poll_duration_before,
            metrics.total_poll_duration.as_secs_f64()
        );
        assert_eq!(
            SCHED_TOKIO_POOL_SLOW_POLL_DURATION.get() - slow_poll_duration_before,
            metrics.total_slow_poll_duration.as_secs_f64()
        );
        assert_eq!(SCHED_TOKIO_POOL_PENDING_FIRST_POLL_TASKS.get(), 1);
        assert_eq!(SCHED_TOKIO_POOL_ACTIVE_THREAD_COUNT.get(), 3);
        assert_eq!(SCHED_TOKIO_POOL_GLOBAL_QUEUE_DEPTH.get(), 5);
    }
}
