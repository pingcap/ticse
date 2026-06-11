// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{Receiver, channel},
    },
    thread::JoinHandle,
    time::Duration,
};

use prometheus::{HistogramVec, exponential_buckets, register_histogram_vec};
use tikv_util::{
    config::VersionTrack,
    crit, error, logger,
    metrics::CRITICAL_ERROR,
    sys::thread::StdThreadBuildWrapper,
    time::{monotonic_raw_now, timespec_to_ns},
    warn,
    worker::Worker,
};

use super::{Config, disk_probe::ProbeRunner};

const PROBE_INTERVAL: Duration = Duration::from_secs(1);
const FAIL_FAST_LOG_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);
const PROBE_THREAD_STOP_TIMEOUT: Duration = Duration::from_secs(2);
const PROBE_PAYLOAD: &[u8] = b"rfstore disk fail fast probe";

#[derive(Clone, Copy, Debug)]
enum ProbeKind {
    RaftWal,
    RaftData,
    Kv,
}

impl ProbeKind {
    fn name(self) -> &'static str {
        match self {
            Self::RaftWal => "raft_wal",
            Self::RaftData => "raft_data",
            Self::Kv => "kv",
        }
    }

    fn probe_filename(self) -> &'static str {
        match self {
            Self::RaftWal => ".raft_wal_fail_fast_probe.tmp",
            Self::RaftData => ".raft_data_fail_fast_probe.tmp",
            Self::Kv => ".kv_fail_fast_probe.tmp",
        }
    }

    fn stuck_critical_error_kind(self) -> &'static str {
        match self {
            Self::RaftWal => "disk_probe_stuck_raft_wal",
            Self::RaftData => "disk_probe_stuck_raft_data",
            Self::Kv => "disk_probe_stuck_kv",
        }
    }

    fn fail_fast_critical_error_kind(self) -> &'static str {
        match self {
            Self::RaftWal => "disk_probe_fail_fast_raft_wal",
            Self::RaftData => "disk_probe_fail_fast_raft_data",
            Self::Kv => "disk_probe_fail_fast_kv",
        }
    }
}

#[derive(Clone, Debug)]
struct ProbeTarget {
    kind: ProbeKind,
    probe: ProbeRunner,
    last_sync_success_at_millis: Option<Arc<AtomicU64>>,
}

impl ProbeTarget {
    fn new(
        kind: ProbeKind,
        dir: PathBuf,
        last_sync_success_at_millis: Option<Arc<AtomicU64>>,
    ) -> Self {
        Self {
            kind,
            probe: match kind {
                ProbeKind::Kv => ProbeRunner::new_publish_and_sync_dir(
                    dir.join(kind.probe_filename()),
                    PROBE_PAYLOAD,
                ),
                ProbeKind::RaftWal | ProbeKind::RaftData => {
                    ProbeRunner::new(dir.join(kind.probe_filename()), PROBE_PAYLOAD)
                }
            },
            last_sync_success_at_millis,
        }
    }
}

lazy_static::lazy_static! {
    pub static ref DISK_PROBE_DURATION_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_rfstore_disk_probe_duration_seconds",
        "Bucketed histogram of rfstore fail-fast disk probe duration.",
        &["disk", "outcome"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    ).unwrap();
}

fn record_probe_duration(disk: &str, outcome: &str, duration: Duration) {
    DISK_PROBE_DURATION_HISTOGRAM
        .with_label_values(&[disk, outcome])
        .observe(duration.as_secs_f64());
}

fn fail_fast_timeout(cfg: &Config) -> Option<Duration> {
    cfg.disk_hang_timeout
        .and_then(|timeout| (!timeout.0.is_zero()).then_some(timeout.0))
}

fn current_monotonic_millis() -> u64 {
    timespec_to_ns(monotonic_raw_now()) / 1_000_000
}

fn run_probe(stop: &AtomicBool, target: &ProbeTarget) -> bool {
    let started = target.probe.try_start_probe();
    debug_assert!(started, "fail-fast probe must not overlap");
    if !started {
        return true;
    }

    match target.probe.probe_once() {
        Ok(duration) => {
            target.probe.finish_probe_success();
            if stop.load(Ordering::Acquire) {
                return false;
            }
            record_probe_duration(target.kind.name(), "success", duration);
        }
        Err(e) => {
            let duration = target.probe.current_probe_elapsed().unwrap_or_default();
            target.probe.finish_probe_failure();
            if stop.load(Ordering::Acquire) {
                return false;
            }
            record_probe_duration(target.kind.name(), "failure", duration);
            warn!(
                "fail-fast probe failed";
                "disk" => target.kind.name(),
                "path" => %target.probe.path().display(),
                "elapsed" => ?duration,
                "err" => ?e,
            );
        }
    }

    true
}

fn spawn_probe_thread(
    name: &'static str,
    cfg: Arc<VersionTrack<Config>>,
    stop: Arc<AtomicBool>,
    targets: Vec<ProbeTarget>,
) -> std::io::Result<(JoinHandle<()>, Receiver<()>)> {
    let (exit_tx, exit_rx) = channel();
    let handle = std::thread::Builder::new()
        .name(name.to_owned())
        .spawn_wrapper(move || {
            while !stop.load(Ordering::Acquire) {
                if fail_fast_timeout(&cfg.value()).is_none() {
                    std::thread::sleep(PROBE_INTERVAL);
                    continue;
                }

                for target in &targets {
                    if !run_probe(&stop, target) {
                        break;
                    }
                }
                if stop.load(Ordering::Acquire) {
                    break;
                }

                std::thread::sleep(PROBE_INTERVAL);
            }
            let _ = exit_tx.send(());
        })?;
    Ok((handle, exit_rx))
}

fn should_fail_fast(target: &ProbeTarget, timeout: Duration) -> bool {
    let current_probe_elapsed = target.probe.current_probe_elapsed();
    let stuck_log_threshold = timeout / 2;
    if let Some(elapsed) = current_probe_elapsed
        && elapsed >= stuck_log_threshold
    {
        CRITICAL_ERROR
            .with_label_values(&[target.kind.stuck_critical_error_kind()])
            .inc();
        error!(
            "fail-fast probe: disk still not responsive after elapsed";
            "disk" => target.kind.name(),
            "path" => %target.probe.path().display(),
            "elapsed" => ?elapsed,
        );
    }

    let last_sync_success_elapsed =
        last_sync_success_elapsed(target.last_sync_success_at_millis.as_deref());
    let base_signal = current_probe_elapsed.is_some_and(|elapsed| elapsed >= timeout)
        || should_fail_fast_on_repeated_failures(&target.probe, timeout);
    if !base_signal {
        return false;
    }

    if last_sync_success_elapsed.is_some_and(|elapsed| elapsed < timeout) {
        warn!(
            "fail-fast vetoed by recent sync-backed progress";
            "disk" => target.kind.name(),
            "timeout" => ?timeout,
            "current_probe_elapsed" => ?current_probe_elapsed,
            "last_sync_success_elapsed" => ?last_sync_success_elapsed,
        );
        return false;
    }

    CRITICAL_ERROR
        .with_label_values(&[target.kind.fail_fast_critical_error_kind()])
        .inc();
    crit!(
        "fail-fast: disk probe timed out, shutting down to avoid serving on an unhealthy disk";
        "disk" => target.kind.name(),
        "timeout" => ?timeout,
        "current_probe_elapsed" => ?current_probe_elapsed,
        "last_sync_success_elapsed" => ?last_sync_success_elapsed,
    );
    true
}

pub struct FailFastMonitor {
    stop: Arc<AtomicBool>,
    targets: Vec<ProbeTarget>,
    probe_thread_handle: Mutex<Option<JoinHandle<()>>>,
    probe_thread_exit_rx: Mutex<Option<Receiver<()>>>,
}

impl FailFastMonitor {
    pub fn new(
        cfg: Arc<VersionTrack<Config>>,
        raft_wal_probe_dir: PathBuf,
        raft_data_probe_dir: Option<PathBuf>,
        kv_probe_dirs: Vec<(PathBuf, Arc<AtomicU64>)>,
        check_worker: Worker,
        last_raft_append_success_at_millis: Arc<AtomicU64>,
    ) -> std::io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let mut targets = vec![ProbeTarget::new(
            ProbeKind::RaftWal,
            raft_wal_probe_dir,
            Some(last_raft_append_success_at_millis),
        )];
        if let Some(dir) = raft_data_probe_dir {
            targets.push(ProbeTarget::new(ProbeKind::RaftData, dir, None));
        }
        targets.extend(
            kv_probe_dirs
                .into_iter()
                .map(|(dir, last_sync_success_at_millis)| {
                    ProbeTarget::new(ProbeKind::Kv, dir, Some(last_sync_success_at_millis))
                }),
        );

        let (probe_thread_handle, probe_thread_exit_rx) = spawn_probe_thread(
            "rfstore-fail-fast-probe",
            cfg.clone(),
            stop.clone(),
            targets.clone(),
        )?;

        let stop_for_check = stop.clone();
        let targets_for_check = targets.clone();
        check_worker.spawn_interval_task(PROBE_INTERVAL, move || {
            if stop_for_check.load(Ordering::Acquire) {
                return;
            }

            let Some(timeout) = fail_fast_timeout(&cfg.value()) else {
                return;
            };

            if targets_for_check
                .iter()
                .any(|target| should_fail_fast(target, timeout))
            {
                logger::panic_after_best_effort_flush(
                    FAIL_FAST_LOG_FLUSH_TIMEOUT,
                    "fail-fast: rfstore self-killed due to storage disk unavailability",
                );
            }
        });

        Ok(Self {
            stop,
            targets,
            probe_thread_handle: Mutex::new(Some(probe_thread_handle)),
            probe_thread_exit_rx: Mutex::new(Some(probe_thread_exit_rx)),
        })
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.try_join_probe_thread();
        self.cleanup_probe_files();
    }

    fn try_join_probe_thread(&self) {
        let Some(exit_rx) = self.probe_thread_exit_rx.lock().unwrap().take() else {
            return;
        };
        let Some(probe_thread_handle) = self.probe_thread_handle.lock().unwrap().take() else {
            return;
        };
        if exit_rx.recv_timeout(PROBE_THREAD_STOP_TIMEOUT).is_ok()
            && let Err(e) = probe_thread_handle.join()
        {
            warn!("fail-fast probe thread panicked during shutdown"; "err" => ?e);
        }
    }

    fn cleanup_probe_files(&self) {
        for target in &self.targets {
            for path in [Some(target.probe.path()), target.probe.temp_path()] {
                let Some(path) = path else {
                    continue;
                };
                if let Err(e) = fs::remove_file(path)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    warn!(
                        "failed to remove fail-fast probe file";
                        "err" => ?e,
                        "path" => %path.display(),
                    );
                }
            }
        }
    }
}

fn should_fail_fast_on_repeated_failures(probe: &ProbeRunner, timeout: Duration) -> bool {
    probe.current_probe_elapsed().is_none()
        && probe.failure_count_since_last_success() > 0
        && probe
            .time_since_last_success()
            .is_some_and(|elapsed| elapsed >= timeout)
}

fn last_sync_success_elapsed(last_sync_success_at_millis: Option<&AtomicU64>) -> Option<Duration> {
    let last = last_sync_success_at_millis?.load(Ordering::Relaxed);
    if last == 0 {
        return None;
    }
    Some(Duration::from_millis(
        current_monotonic_millis().saturating_sub(last),
    ))
}

impl Drop for FailFastMonitor {
    fn drop(&mut self) {
        self.cleanup_probe_files();
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    fn new_target(
        kind: ProbeKind,
        dir: PathBuf,
        last_sync_success_at_millis: Option<Arc<AtomicU64>>,
    ) -> ProbeTarget {
        ProbeTarget::new(kind, dir, last_sync_success_at_millis)
    }

    #[test]
    fn test_fail_fast_timeout_none_disables() {
        let mut cfg = Config::default();
        cfg.disk_hang_timeout = None;
        assert_eq!(fail_fast_timeout(&cfg), None);
    }

    #[test]
    fn test_should_fail_fast_on_timeout() {
        let dir = tempdir().unwrap();
        let target = new_target(ProbeKind::RaftWal, dir.path().to_path_buf(), None);
        let timeout = Duration::from_millis(10);

        assert!(target.probe.try_start_probe());
        std::thread::sleep(timeout + Duration::from_millis(5));
        assert!(should_fail_fast(&target, timeout));
    }

    #[test]
    fn test_should_fail_fast_on_repeated_failures_after_prior_success() {
        let dir = tempdir().unwrap();
        let target = new_target(ProbeKind::RaftWal, dir.path().to_path_buf(), None);
        let timeout = Duration::from_millis(10);

        assert!(!should_fail_fast_on_repeated_failures(
            &target.probe,
            timeout
        ));
        target.probe.finish_probe_success();
        assert!(target.probe.try_start_probe());
        target.probe.finish_probe_failure();
        std::thread::sleep(timeout + Duration::from_millis(5));
        assert!(should_fail_fast_on_repeated_failures(
            &target.probe,
            timeout
        ));
    }

    #[test]
    fn test_should_fail_fast_repeated_failures_respect_progress_veto() {
        let dir = tempdir().unwrap();
        let progress = Arc::new(AtomicU64::new(0));
        let target = new_target(
            ProbeKind::RaftWal,
            dir.path().to_path_buf(),
            Some(progress.clone()),
        );
        let timeout = Duration::from_millis(10);

        target.probe.finish_probe_success();
        assert!(target.probe.try_start_probe());
        target.probe.finish_probe_failure();
        std::thread::sleep(timeout + Duration::from_millis(5));

        progress.store(current_monotonic_millis(), Ordering::Relaxed);
        assert!(!should_fail_fast(&target, timeout));

        progress.store(
            current_monotonic_millis().saturating_sub(timeout.as_millis() as u64 + 1),
            Ordering::Relaxed,
        );
        assert!(should_fail_fast(&target, timeout));
    }
}
