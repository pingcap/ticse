// Copyright 2026 PingCAP, Inc.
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
    fmt::{self, Display, Formatter},
    io::Write,
    path::PathBuf,
    sync::{
        Arc,
        mpsc::{self, Receiver as StdReceiver, RecvTimeoutError, Sender as StdSender},
    },
    thread::JoinHandle,
    time::Duration,
};

use crossbeam::channel::{Receiver, Sender, bounded};
use health_controller::types::LatencyInspector;
use tikv_util::{
    sys::thread::StdThreadBuildWrapper,
    time::Instant,
    warn,
    worker::{Builder, Runnable, Worker},
};

#[derive(Debug)]
pub enum Task {
    InspectLatency {
        start_ts: Instant,
        // Maximum allowed queueing delay before the inspect task becomes stale.
        ttl: Duration,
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
    notifier: Sender<Task>,
    receiver: Receiver<Task>,
    /// Background worker for executing disk inspections.
    bg_worker: Option<Worker>,
    /// Internal thread pool used to execute per-target inspections. Shared
    /// through an Arc so `Runner` remains cheap to clone.
    pool: Arc<InnerPool>,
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
        // The disk check mechanism only cares about the latency of the most
        // recent request; older requests become stale and irrelevant. To avoid
        // unnecessary accumulation of multiple requests, we set a small
        // `capacity` for the disk check worker.
        // The queue capacity is set to 16. This provides a reasonable buffer for
        // inspection tasks, which are generated at up to 10 per second by default
        // (100ms interval). This is especially useful under high load where
        // processing may be delayed.
        let (notifier, receiver) = bounded(16);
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
            let handle = std::thread::Builder::new()
                .name("disk-io-probe".to_owned())
                .spawn_wrapper(move || {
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
                })
                .unwrap();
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
            notifier,
            receiver,
            // Use individual background thread for inspecting latencies to prevent mutual
            // interference between tasks.
            bg_worker: Some(Builder::new("disk_checker").thread_count(1).create()),
            pool: Arc::new(pool),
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

    #[cfg(test)]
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

    fn execute(&self) {
        if let Ok(task) = self.receiver.try_recv() {
            match task {
                Task::InspectLatency {
                    start_ts,
                    ttl,
                    mut inspector,
                } => {
                    let elapsed = start_ts.saturating_elapsed();
                    inspector.record_process_wait_duration(elapsed);
                    // Drop stale inspections instead of reporting a late callback.
                    // The next tick will observe the unfinished previous tick and
                    // account it through `record_timeout()`.
                    if elapsed > ttl {
                        warn!("disk inspection timeout"; "start_ts" => ?start_ts, "ttl" => ?ttl);
                        return;
                    }
                    if let Some(latency) = self.inspect() {
                        inspector.record_process_duration(latency);
                        inspector.finish();
                    } else {
                        warn!("failed to inspect disk io latency");
                    }
                }
            }
        }
    }
}

impl Runnable for Runner {
    type Task = Task;

    fn run(&mut self, task: Task) {
        // Send the task to the limited capacity channel.
        if let Err(e) = self.notifier.try_send(task) {
            warn!(
                "failed to send task to disk check bg_worker: {:?}, maybe the queue is full",
                e
            );
        } else {
            let runner = self.clone();
            if let Some(bg_worker) = self.bg_worker.as_ref() {
                bg_worker.spawn_async_task(async move {
                    runner.execute();
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            mpsc::{self, RecvTimeoutError, SyncSender},
        },
        time::Duration,
    };

    use health_controller::types::InspectDuration;
    use tempfile::Builder as TempDirBuilder;
    use tikv_util::worker::Builder;

    use super::*;

    fn new_test_runner() -> (Runner, tempfile::TempDir) {
        let dir = TempDirBuilder::new()
            .prefix("disk-check-runner")
            .tempdir()
            .unwrap();
        (Runner::new(dir.path().to_path_buf()), dir)
    }

    fn new_inspector(tx: SyncSender<InspectDuration>) -> LatencyInspector {
        LatencyInspector::new(
            1,
            Box::new(move |_, duration| {
                tx.send(duration).unwrap();
            }),
        )
    }

    fn block_worker(worker: &Worker) -> SyncSender<()> {
        let (started_tx, started_rx) = mpsc::sync_channel(1);
        let (release_tx, release_rx) = mpsc::sync_channel(1);
        worker.spawn_async_task(async move {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        started_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        release_tx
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
                ttl: Duration::from_secs(5),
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
                    ttl: Duration::from_secs(5),
                    inspector,
                });
                rx.recv_timeout(Duration::from_secs(1)).unwrap_err();
            }
        }
        drop(runner);
    }

    #[test]
    fn test_cloned_runner_drop_keeps_internal_bg_worker_alive() {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let (mut runner, _dir) = new_test_runner();

        let new_task = |inspector| Task::InspectLatency {
            start_ts: Instant::now(),
            ttl: Duration::from_secs(5),
            inspector,
        };

        runner.run(new_task(new_inspector(tx.clone())));
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            !runner.bg_worker.as_ref().unwrap().is_busy(),
            "internal bg_worker should stay runnable after the cloned runner is dropped",
        );

        runner.run(new_task(new_inspector(tx)));
        rx.recv_timeout(Duration::from_secs(1)).unwrap();
    }

    #[test]
    fn test_disk_check_runner_queue_capacity() {
        let callback_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut runner = Runner::dummy();
        runner.bg_worker = None;

        for i in 0..20 {
            let callback_count = callback_count.clone();
            let inspector = LatencyInspector::new(
                i,
                Box::new(move |_, _| {
                    callback_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }),
            );
            runner.run(Task::InspectLatency {
                start_ts: Instant::now(),
                ttl: Duration::from_secs(5),
                inspector,
            });
        }

        assert_eq!(runner.receiver.len(), 16);
        assert_eq!(callback_count.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn test_shared_background_worker_delay_inflates_process_wait() {
        // Reproduce the original production topology: the outer disk-check
        // runnable shares the global background worker. If that worker is
        // blocked by unrelated work, the inspect callback is delayed before it
        // can even enter DiskChecker's dedicated background worker.
        let shared_background = Builder::new("shared-background-worker")
            .thread_count(1)
            .create();
        let (runner, _dir) = new_test_runner();
        let scheduler = shared_background.start("legacy-raft-disk-check-worker", runner);
        let release_blocker = block_worker(&shared_background);

        let (tx, rx) = mpsc::sync_channel(1);
        scheduler
            .schedule(Task::InspectLatency {
                start_ts: Instant::now(),
                ttl: Duration::from_secs(5),
                inspector: new_inspector(tx),
            })
            .unwrap();

        assert_eq!(
            rx.recv_timeout(Duration::from_millis(100)).unwrap_err(),
            RecvTimeoutError::Timeout
        );

        release_blocker.send(()).unwrap();
        let duration = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(
            duration.process_wait_duration.unwrap_or_default() >= Duration::from_millis(100),
            "shared background worker delay should be visible in process_wait: {:?}",
            duration
        );
    }

    #[test]
    fn test_dedicated_dispatch_worker_isolates_process_wait() {
        // Validate the new topology: even if the shared background worker is
        // blocked, the disk-check outer runnable should still make progress on
        // a dedicated foreground worker and keep process_wait low.
        let shared_background = Builder::new("shared-background-worker")
            .thread_count(1)
            .create();
        let release_blocker = block_worker(&shared_background);
        let dedicated_dispatch_worker = Builder::new("disk-check-dispatcher")
            .thread_count(1)
            .create();

        let (runner, _dir) = new_test_runner();
        let scheduler = dedicated_dispatch_worker.start("dedicated-raft-disk-check-worker", runner);

        let (tx, rx) = mpsc::sync_channel(1);
        scheduler
            .schedule(Task::InspectLatency {
                start_ts: Instant::now(),
                ttl: Duration::from_secs(5),
                inspector: new_inspector(tx),
            })
            .unwrap();

        let duration = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(
            duration.process_wait_duration.unwrap_or_default() < Duration::from_millis(100),
            "dedicated dispatch worker should keep process_wait off the shared background path: {:?}",
            duration
        );

        release_blocker.send(()).unwrap();
    }

    #[test]
    fn test_expired_latency_inspect_is_dropped_without_blocking_following_tasks() {
        let (mut runner, _dir) = new_test_runner();
        let release_blocker = block_worker(runner.bg_worker.as_ref().unwrap());

        let (stale_tx, stale_rx) = mpsc::sync_channel(1);
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            ttl: Duration::from_millis(50),
            inspector: new_inspector(stale_tx),
        });

        std::thread::sleep(Duration::from_millis(100));
        release_blocker.send(()).unwrap();

        assert_eq!(
            stale_rx
                .recv_timeout(Duration::from_millis(200))
                .unwrap_err(),
            RecvTimeoutError::Disconnected,
            "expired inspections should drop the inspector without finishing a stale callback",
        );

        let (fresh_tx, fresh_rx) = mpsc::sync_channel(1);
        runner.run(Task::InspectLatency {
            start_ts: Instant::now(),
            ttl: Duration::from_secs(5),
            inspector: new_inspector(fresh_tx),
        });

        fresh_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    }
}
