// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::{self, Display, Formatter},
    io::Write,
    path::PathBuf,
    sync::{
        mpsc::{self, Receiver as StdReceiver, RecvTimeoutError, Sender as StdSender},
        Arc, Mutex,
    },
    thread::JoinHandle,
    time::Duration,
};

use health_controller::types::LatencyInspector;
use tikv_util::{
    time::Instant,
    warn,
    worker::{Builder, Runnable, Worker},
};

#[derive(Debug)]
pub enum Task {
    InspectLatency {
        start_ts: Instant,
        inspector: LatencyInspector,
    },
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match *self {
            Task::InspectLatency { .. } => write!(f, "InspectLatency"),
        }
    }
}

#[derive(Clone)]
/// A simple inspector to measure the latency of disk IO.
///
/// This is used to measure the latency of disk IO, which is used to determine
/// the health status of the TiKV server.
/// The inspector writes a file to the disk and measures the time it takes to
/// complete the write operation.
pub struct Runner {
    /// One or more target file paths used to probe individual disk paths.
    /// Each entry is the full path to a temporary file (inspect filename
    /// joined into the directory to inspect).
    _targets: Arc<Cleanup>,
    bg_worker: Option<Worker>,
    /// Internal thread pool used to execute per-target inspections. Shared
    /// through an Arc so `Runner` remains cheap to clone.
    pool: Arc<InnerPool>,
    state: Arc<Mutex<RunnerState>>,
}

struct PendingInspect {
    start_ts: Instant,
    inspector: LatencyInspector,
}

#[derive(Default)]
struct RunnerState {
    /// Whether a physical disk inspection refresh is currently running.
    /// At most one refresh is allowed so the checker itself never forms an
    /// internal queue of stale inspect jobs.
    in_flight: bool,
    /// Latest completed inspect sample. Hot-path requests consume this sample
    /// immediately and only use the background refresh to update the cache.
    last_latency: Option<Duration>,
    /// Requests that arrive before the first sample exists. Only cold-start
    /// callers wait for a real inspect to complete.
    waiting_inspectors: Vec<PendingInspect>,
}

/// Shared cleanup guard to ensure temp files are removed exactly once when the
/// last `Runner` reference is dropped.
struct Cleanup {
    targets: Vec<PathBuf>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        for target in &self.targets {
            if let Err(e) = std::fs::remove_file(target) {
                warn!("remove disk latency inspector file failed"; "err" => ?e, "file" => ?target);
            }
        }
    }
}

struct InnerPool {
    cmd_senders: Vec<StdSender<StdSender<Option<Duration>>>>,
    handles: Vec<JoinHandle<()>>,
}

impl Drop for InnerPool {
    fn drop(&mut self) {
        // Dropping the senders will cause worker threads to exit their recv
        // loop. Join the threads to ensure clean shutdown.
        self.cmd_senders.clear();
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

impl Runner {
    /// The filename to write to the disk to measure the latency.
    const DISK_IO_LATENCY_INSPECT_FILENAME: &'static str = ".disk_latency_inspector.tmp";
    /// The content to write to the file to measure the latency.
    const DISK_IO_LATENCY_INSPECT_FLUSH_STR: &'static [u8] = b"inspect disk io latency";
    /// Timeout for one inspection.
    const DISK_IO_LATENCY_INSPECT_TIMEOUT: Duration = Duration::from_secs(5);

    #[inline]
    fn build(target_paths: Vec<PathBuf>) -> Self {
        // Create an inner pool with one worker thread per target. Each
        // worker listens for a oneshot Sender<Option<Duration>> which it
        // uses to return the measurement result.
        let mut cmd_senders = Vec::with_capacity(target_paths.len());
        let mut handles = Vec::with_capacity(target_paths.len());
        for target in target_paths.clone() {
            let (cmd_tx, cmd_rx): (
                StdSender<StdSender<Option<Duration>>>,
                StdReceiver<StdSender<Option<Duration>>>,
            ) = mpsc::channel();
            let handle = std::thread::spawn(move || {
                // Worker loop: wait for a oneshot sender to perform the
                // inspection and return the result. If the channel is closed
                // we exit the loop and terminate the thread.
                while let Ok(resp_tx) = cmd_rx.recv() {
                    let res = (|| -> Option<Duration> {
                        let mut file = std::fs::OpenOptions::new()
                            .create(true)
                            .write(true)
                            .truncate(true)
                            .open(target.clone())
                            .ok()?;
                        let start = Instant::now();
                        file.write_all(Self::DISK_IO_LATENCY_INSPECT_FLUSH_STR)
                            .ok()?;
                        file.sync_all().ok()?;
                        Some(start.saturating_elapsed())
                    })();
                    // Ignore send errors (receiver might be dropped).
                    let _ = resp_tx.send(res);
                }
            });
            cmd_senders.push(cmd_tx);
            handles.push(handle);
        }

        let pool = InnerPool {
            cmd_senders,
            handles,
        };

        Self {
            _targets: Arc::new(Cleanup {
                targets: target_paths,
            }),
            // Use individual background thread for inspecting latencies to prevent mutual
            // interference between tasks.
            bg_worker: Some(Builder::new("disk_checker").thread_count(1).create()),
            pool: Arc::new(pool),
            state: Arc::new(Mutex::new(RunnerState::default())),
        }
    }

    #[inline]
    /// Create a new runner that inspects the given directory. For backwards
    /// compatibility this constructor accepts a single `inspect_dir` and will
    /// probe the standard temporary filename under that directory.
    pub fn new(inspect_dir: PathBuf) -> Self {
        Self::build(vec![
            inspect_dir.join(Self::DISK_IO_LATENCY_INSPECT_FILENAME),
        ])
    }

    /// Create a new runner that will inspect multiple directories concurrently.
    /// Each directory is probed by writing the standard temporary filename
    /// under the directory.
    pub fn new_multi(inspect_dirs: Vec<PathBuf>) -> Self {
        let targets = inspect_dirs
            .into_iter()
            .map(|d| d.join(Self::DISK_IO_LATENCY_INSPECT_FILENAME))
            .collect();
        Self::build(targets)
    }

    #[cfg(test)]
    #[inline]
    /// Only for test.
    /// Generate a dummy Runner.
    /// Only for test. Generate a dummy Runner that inspects the current
    /// directory.
    pub fn dummy() -> Self {
        Self::new_multi(vec![PathBuf::from("./")])
    }

    #[inline]
    pub fn bind_background_worker(&mut self, bg_worker: Worker) {
        if let Some(bg_worker) = self.bg_worker.take() {
            bg_worker.stop();
        }
        self.bg_worker = Some(bg_worker);
    }

    /// Inspect all configured targets (each target corresponds to a specific
    /// disk path). When a background `Worker` is bound, schedule per-target
    /// inspections on the worker's task queue; otherwise fall back to a
    /// sequential inspection. The function returns the slowest successful
    /// duration among the targets. If all targets fail, `None` is returned.
    fn inspect(&self) -> Option<Duration> {
        // Use the internal per-target worker threads to perform concurrent
        // inspections. For each worker we send a oneshot response sender and
        // receive its measurement.
        let n = self.pool.cmd_senders.len();
        let mut recvers = Vec::with_capacity(n);
        for sender in &self.pool.cmd_senders {
            let (resp_tx, resp_rx) = mpsc::channel();
            // If send fails the worker thread may have exited; treat as a
            // failed probe for that target.
            if sender.send(resp_tx).is_ok() {
                recvers.push(resp_rx);
            }
        }

        let mut max: Option<Duration> = None;
        for rx in recvers {
            match rx.recv_timeout(Self::DISK_IO_LATENCY_INSPECT_TIMEOUT) {
                Ok(Some(dur)) => {
                    max = Some(match max {
                        Some(prev) if prev > dur => prev,
                        _ => dur,
                    });
                }
                Err(RecvTimeoutError::Timeout) => {
                    max = Some(Self::DISK_IO_LATENCY_INSPECT_TIMEOUT);
                }
                _ => {}
            }
        }
        max
    }

    fn finish_waiting_inspector(pending: PendingInspect, latency: Duration) {
        let PendingInspect {
            start_ts,
            mut inspector,
        } = pending;
        inspector.record_process_wait_duration(start_ts.saturating_elapsed());
        inspector.record_process_duration(latency);
        inspector.finish();
    }

    fn finish_cached_inspector(
        start_ts: Instant,
        mut inspector: LatencyInspector,
        latency: Duration,
    ) {
        // Cached dispatch should still preserve the time spent between the
        // rfstore scheduler handing over the inspect task and this runner
        // returning the cached result. It intentionally does not inherit the
        // in-flight refresh latency itself.
        inspector.record_process_wait_duration(start_ts.saturating_elapsed());
        inspector.record_process_duration(latency);
        inspector.finish();
    }

    fn refresh(&self) {
        let measured_latency = self.inspect();
        let fallback_to_timeout = measured_latency.is_none();
        // Treat a fully failed refresh as a timeout sample instead of leaving
        // the old cache untouched. This keeps real inspect failures visible to
        // SlowScore rather than masking them behind a stale "healthy" sample.
        let refreshed_latency = measured_latency.unwrap_or(Self::DISK_IO_LATENCY_INSPECT_TIMEOUT);
        let (cached_latency, waiting_inspectors) = {
            let mut state = self.state.lock().unwrap();
            state.last_latency = Some(refreshed_latency);
            let cached_latency = state.last_latency;
            let waiting_inspectors = std::mem::take(&mut state.waiting_inspectors);
            state.in_flight = false;
            (cached_latency, waiting_inspectors)
        };

        if fallback_to_timeout {
            warn!("failed to inspect disk io latency, fallback to timeout sample");
        }

        if let Some(latency) = cached_latency {
            // Only cold-start waiters are drained here. Once a cache exists,
            // later requests are completed immediately from `run()`.
            for pending in waiting_inspectors {
                Self::finish_waiting_inspector(pending, latency);
            }
        }
    }

    fn schedule_refresh(&self) {
        if let Some(bg_worker) = self.bg_worker.as_ref() {
            let runner = self.clone();
            bg_worker.spawn_async_task(async move {
                runner.refresh();
            });
        } else {
            self.refresh();
        }
    }
}

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Task) {
        let Task::InspectLatency {
            start_ts,
            inspector,
        } = task;

        let mut inspector = Some(inspector);
        let mut cached_dispatch = None;
        let should_refresh = {
            let mut state = self.state.lock().unwrap();
            if let Some(latency) = state.last_latency {
                // Hot path: answer immediately from the freshest completed
                // sample and decouple this request from the background refresh.
                cached_dispatch = Some((start_ts, inspector.take().unwrap(), latency));
            } else {
                // Cold start: the first requests wait for an actual sample so
                // the cache can be initialized once.
                state.waiting_inspectors.push(PendingInspect {
                    start_ts,
                    inspector: inspector.take().unwrap(),
                });
            }

            if !state.in_flight {
                // Kick off exactly one refresh to keep the cache moving
                // forward without building a per-request queue.
                state.in_flight = true;
                true
            } else {
                false
            }
        };

        if let Some((start_ts, inspector, latency)) = cached_dispatch {
            Self::finish_cached_inspector(start_ts, inspector, latency);
        }

        if should_refresh {
            self.schedule_refresh();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            mpsc::{self, Sender as StdSender},
            Arc, Mutex,
        },
        thread::{self, JoinHandle},
    };

    use health_controller::{
        reporters::{Config as ReporterConfig, RfStoreReporter},
        slow_score::DISK_ROUND_TICKS,
        types::InspectFactor,
        HealthController, InspectDuration,
    };
    use tikv_util::worker::Builder;

    use super::*;

    // Test-only model of the old "serial queue" behavior. It is used to prove
    // that large process_wait alone can manufacture late callbacks and raise
    // SlowScore even when the actual inspect work stays fast.
    struct LegacyQueuedChecker {
        tx: Option<StdSender<PendingInspect>>,
        handle: Option<JoinHandle<()>>,
    }

    impl LegacyQueuedChecker {
        fn new(inspect_delay: Duration, reported_latency: Duration) -> Self {
            let (tx, rx) = mpsc::channel::<PendingInspect>();
            let handle = thread::spawn(move || {
                while let Ok(pending) = rx.recv() {
                    thread::sleep(inspect_delay);
                    Runner::finish_waiting_inspector(pending, reported_latency);
                }
            });
            Self {
                tx: Some(tx),
                handle: Some(handle),
            }
        }

        fn submit(&self, start_ts: Instant, inspector: LatencyInspector) {
            self.tx
                .as_ref()
                .unwrap()
                .send(PendingInspect {
                    start_ts,
                    inspector,
                })
                .unwrap();
        }
    }

    impl Drop for LegacyQueuedChecker {
        fn drop(&mut self) {
            self.tx.take();
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn create_test_reporter(timeout_threshold: Duration) -> Arc<Mutex<RfStoreReporter>> {
        let health_controller = HealthController::new();
        Arc::new(Mutex::new(RfStoreReporter::new(
            &health_controller,
            ReporterConfig {
                inspect_raft_interval: timeout_threshold,
                inspect_kvdb_interval: timeout_threshold,
                inspect_network_interval: timeout_threshold,
            },
        )))
    }

    fn make_reporting_inspector(
        reporter: &Arc<Mutex<RfStoreReporter>>,
        duration_tx: &std::sync::mpsc::Sender<InspectDuration>,
        factor: InspectFactor,
        id: u64,
    ) -> LatencyInspector {
        let reporter = reporter.clone();
        let duration_tx = duration_tx.clone();
        LatencyInspector::new(
            id,
            Box::new(move |id, duration| {
                duration_tx.send(duration.clone()).unwrap();
                reporter
                    .lock()
                    .unwrap()
                    .record_disk_duration(id, factor, duration, true);
            }),
        )
    }

    fn collect_durations(
        rx: &std::sync::mpsc::Receiver<InspectDuration>,
        count: usize,
    ) -> Vec<InspectDuration> {
        (0..count)
            .map(|_| rx.recv_timeout(Duration::from_secs(5)).unwrap())
            .collect()
    }

    fn max_process_wait(durations: &[InspectDuration]) -> Duration {
        durations
            .iter()
            .map(|duration| duration.process_wait_duration.unwrap_or_default())
            .max()
            .unwrap_or_default()
    }

    fn install_mock_inspection_pool(
        runner: &mut Runner,
        inspect_delay: Duration,
        reported_latency: Duration,
    ) {
        // Replace the real disk inspect pool with a deterministic mock that
        // keeps inspect duration low while making the background refresh slow.
        // This isolates "refresh delay" from genuine disk latency.
        let pool = Arc::get_mut(&mut runner.pool).unwrap();
        pool.cmd_senders.clear();
        for handle in pool.handles.drain(..) {
            let _ = handle.join();
        }

        let (cmd_tx, cmd_rx): (
            StdSender<StdSender<Option<Duration>>>,
            StdReceiver<StdSender<Option<Duration>>>,
        ) = mpsc::channel();
        let handle = thread::spawn(move || {
            while let Ok(resp_tx) = cmd_rx.recv() {
                thread::sleep(inspect_delay);
                let _ = resp_tx.send(Some(reported_latency));
            }
        });
        pool.cmd_senders.push(cmd_tx);
        pool.handles.push(handle);
    }

    #[test]
    fn test_disk_check_runner() {
        let background_worker = Builder::new("disk-check-worker")
            .pending_capacity(256)
            .create();
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let mut runner = Runner::dummy();
        runner.bind_background_worker(background_worker);
        // Validate the disk check runner.
        {
            let tx_1 = tx.clone();
            let inspector = LatencyInspector::new(
                1,
                Box::new(move |_, duration| {
                    let dur = duration.sum(true);
                    tx_1.send(dur).unwrap();
                }),
            );
            runner.run(Task::InspectLatency {
                start_ts: Instant::now(),
                inspector,
            });
            let latency = rx.recv().unwrap();
            assert!(latency > Duration::from_secs(0));
        }
        // Invalid bg_worker and out of capacity
        {
            runner.bg_worker = None;
            for i in 2..=10 {
                let tx_2 = tx.clone();
                let inspector = LatencyInspector::new(
                    i as u64,
                    Box::new(move |_, duration| {
                        let dur = duration.sum(true);
                        tx_2.send(dur).unwrap();
                    }),
                );
                runner.run(Task::InspectLatency {
                    start_ts: Instant::now(),
                    inspector,
                });
                rx.recv_timeout(Duration::from_secs(1)).unwrap();
            }
        }
        drop(runner);
    }

    #[test]
    fn test_disk_check_runner_uses_cached_latency_for_burst_requests() {
        let (tx, rx) = std::sync::mpsc::channel();
        let background_worker = Builder::new("disk-check-worker-burst")
            .pending_capacity(256)
            .create();
        let mut runner = Runner::dummy();
        runner.bind_background_worker(background_worker);

        let warmup_tx = tx.clone();
        let warmup = LatencyInspector::new(
            0,
            Box::new(move |id, duration| {
                warmup_tx.send((id, duration.sum(true))).unwrap();
            }),
        );
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector: warmup,
        });
        rx.recv_timeout(Duration::from_secs(1)).unwrap();

        for i in 1..=20 {
            let tx = tx.clone();
            let inspector = LatencyInspector::new(
                i,
                Box::new(move |id, duration| {
                    tx.send((id, duration.sum(true))).unwrap();
                }),
            );
            runner.run(Task::InspectLatency {
                start_ts: Instant::now(),
                inspector,
            });
        }

        let mut ids = Vec::new();
        for _ in 0..20 {
            let (id, dur) = rx.recv_timeout(Duration::from_secs(1)).unwrap();
            assert!(dur > Duration::from_secs(0));
            ids.push(id);
        }
        ids.sort_unstable();
        assert_eq!(ids, (1..=20).collect::<Vec<_>>());
        assert!(runner.state.lock().unwrap().waiting_inspectors.is_empty());
    }

    #[test]
    fn test_disk_check_runner_cached_path_preserves_process_wait_metric() {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let mut runner = Runner::dummy();
        runner.bg_worker = None;

        let warmup = LatencyInspector::new(0, Box::new(|_, _| {}));
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector: warmup,
        });

        let start_ts = Instant::now();
        std::thread::sleep(Duration::from_millis(20));
        let inspector = LatencyInspector::new(
            1,
            Box::new(move |_, duration| {
                tx.send(duration).unwrap();
            }),
        );
        runner.run(Task::InspectLatency {
            start_ts,
            inspector,
        });

        let duration = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(duration.process_wait_duration.unwrap() >= Duration::from_millis(20));
        assert!(duration.process_duration.unwrap() > Duration::from_secs(0));
    }

    #[test]
    fn test_disk_check_runner_finishes_waiters_when_refresh_fails_without_cache() {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let mut runner = Runner::dummy();
        runner.bg_worker = None;
        Arc::get_mut(&mut runner.pool).unwrap().cmd_senders.clear();

        let inspector = LatencyInspector::new(
            1,
            Box::new(move |id, duration| {
                tx.send((id, duration.sum(false))).unwrap();
            }),
        );
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector,
        });

        let (id, duration) = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(id, 1);
        assert_eq!(duration, Runner::DISK_IO_LATENCY_INSPECT_TIMEOUT);
        assert!(runner.state.lock().unwrap().waiting_inspectors.is_empty());
        assert_eq!(
            runner.state.lock().unwrap().last_latency,
            Some(Runner::DISK_IO_LATENCY_INSPECT_TIMEOUT)
        );
    }

    #[test]
    fn test_disk_check_runner_promotes_refresh_failure_to_timeout_sample_with_cache() {
        let (tx, rx) = std::sync::mpsc::sync_channel(2);
        let mut runner = Runner::dummy();
        runner.bg_worker = None;

        let warmup_tx = tx.clone();
        let warmup = LatencyInspector::new(
            0,
            Box::new(move |id, duration| {
                warmup_tx.send((id, duration.sum(false))).unwrap();
            }),
        );
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector: warmup,
        });
        let (_, warmup_duration) = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert!(warmup_duration > Duration::from_secs(0));

        Arc::get_mut(&mut runner.pool).unwrap().cmd_senders.clear();

        let trigger = LatencyInspector::new(1, Box::new(|_, _| {}));
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector: trigger,
        });
        assert_eq!(
            runner.state.lock().unwrap().last_latency,
            Some(Runner::DISK_IO_LATENCY_INSPECT_TIMEOUT)
        );

        let timeout_tx = tx.clone();
        let inspector = LatencyInspector::new(
            2,
            Box::new(move |id, duration| {
                timeout_tx.send((id, duration.sum(false))).unwrap();
            }),
        );
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector,
        });

        let (id, duration) = rx.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(id, 2);
        assert_eq!(duration, Runner::DISK_IO_LATENCY_INSPECT_TIMEOUT);
    }

    #[test]
    fn test_high_process_wait_is_enough_to_raise_slow_score() {
        // Reproduce the original failure mode: callbacks are delayed by the
        // checker's own queueing even though the inspect work itself stays
        // below the timeout threshold.
        let factor = InspectFactor::RaftDisk;
        let timeout_threshold = Duration::from_millis(100);
        let inspect_delay = Duration::from_millis(40);
        let reported_latency = Duration::from_millis(10);
        let reporter = create_test_reporter(timeout_threshold);
        let checker = LegacyQueuedChecker::new(inspect_delay, reported_latency);
        let (duration_tx, duration_rx) = std::sync::mpsc::channel();

        for _ in 0..DISK_ROUND_TICKS {
            let id = reporter.lock().unwrap().tick(false, factor).tick_id;
            let inspector = make_reporting_inspector(&reporter, &duration_tx, factor, id);
            checker.submit(Instant::now(), inspector);
        }

        let durations = collect_durations(&duration_rx, DISK_ROUND_TICKS as usize);
        let score = reporter.lock().unwrap().get_disk_slow_score();

        assert!(
            durations.iter().all(|duration| {
                duration.process_duration.unwrap_or_default() < timeout_threshold
            })
        );
        assert!(max_process_wait(&durations) >= Duration::from_millis(200));
        assert!(
            score > 1.0,
            "late callbacks driven by high process_wait should still raise slow score"
        );
    }

    #[test]
    fn test_cached_runner_fix_breaks_process_wait_timeout_chain() {
        // Validate the new refresh/cache model: the refresh can be slow, but
        // requests no longer inherit that delay as process_wait and therefore
        // should not inflate SlowScore when the actual inspect latency is low.
        let factor = InspectFactor::RaftDisk;
        let timeout_threshold = Duration::from_millis(100);
        let inspect_delay = Duration::from_millis(40);
        let reported_latency = Duration::from_millis(10);
        let reporter = create_test_reporter(timeout_threshold);
        let (duration_tx, duration_rx) = std::sync::mpsc::channel();

        let background_worker = Builder::new("disk-check-worker-validation")
            .pending_capacity(256)
            .create();
        let mut runner = Runner::dummy();
        install_mock_inspection_pool(&mut runner, inspect_delay, reported_latency);
        runner.bind_background_worker(background_worker);

        let (warmup_tx, warmup_rx) = std::sync::mpsc::sync_channel(1);
        let warmup = LatencyInspector::new(
            0,
            Box::new(move |_, _| {
                warmup_tx.send(()).unwrap();
            }),
        );
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            inspector: warmup,
        });
        warmup_rx.recv_timeout(Duration::from_secs(1)).unwrap();

        for _ in 0..DISK_ROUND_TICKS {
            let id = reporter.lock().unwrap().tick(false, factor).tick_id;
            let inspector = make_reporting_inspector(&reporter, &duration_tx, factor, id);
            runner.run(Task::InspectLatency {
                start_ts: Instant::now(),
                inspector,
            });
        }

        let durations = collect_durations(&duration_rx, DISK_ROUND_TICKS as usize);
        let score = reporter.lock().unwrap().get_disk_slow_score();

        assert!(
            durations.iter().all(|duration| {
                duration.process_duration.unwrap_or_default() < timeout_threshold
            })
        );
        assert!(
            max_process_wait(&durations) < inspect_delay,
            "cached fast-path should not inherit refresh delay as process_wait"
        );
        assert_eq!(
            score, 1.0,
            "cached runner should avoid synthetic timeout inflation when process duration is normal"
        );
    }
}
