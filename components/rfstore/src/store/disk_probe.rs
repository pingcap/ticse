// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    fs,
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use file_system::sync_dir;
use tikv_util::time::Instant;

/// Performs one blocking `write + sync_all` probe on the given path.
pub(crate) fn write_sync_once(path: &Path, payload: &[u8]) -> std::io::Result<Duration> {
    let start = Instant::now();
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(path)?;
    file.write_all(payload)?;
    file.sync_all()?;
    Ok(start.saturating_elapsed())
}

/// Performs one blocking temp-file publish probe:
/// `write + sync_data + rename + sync_dir(parent)`.
pub(crate) fn publish_and_sync_dir_once(
    path: &Path,
    tmp_path: &Path,
    payload: &[u8],
) -> std::io::Result<Duration> {
    let start = Instant::now();
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(tmp_path)?;
    file.write_all(payload)?;
    file.sync_data()?;
    fs::rename(tmp_path, path)?;
    let Some(parent) = path.parent() else {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("probe path has no parent dir: {}", path.display()),
        ));
    };
    sync_dir(parent)?;
    Ok(start.saturating_elapsed())
}

fn publish_tmp_path(path: &Path) -> PathBuf {
    let ext = path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| format!("{ext}.publish_tmp"))
        .unwrap_or_else(|| "publish_tmp".to_owned());
    path.with_extension(ext)
}

#[derive(Debug)]
struct ProbeState {
    current_probe_started_at: Option<Instant>,
    last_success_at: Option<Instant>,
    failure_count_since_last_success: u64,
}

impl ProbeState {
    fn new() -> Self {
        Self {
            current_probe_started_at: None,
            last_success_at: Some(Instant::now()),
            failure_count_since_last_success: 0,
        }
    }

    fn try_start_probe(&mut self) -> bool {
        if self.current_probe_started_at.is_some() {
            return false;
        }
        self.current_probe_started_at = Some(Instant::now());
        true
    }

    fn finish_probe_success(&mut self) {
        self.current_probe_started_at = None;
        self.last_success_at = Some(Instant::now());
        self.failure_count_since_last_success = 0;
    }

    fn finish_probe_failure(&mut self) {
        self.current_probe_started_at = None;
        self.failure_count_since_last_success += 1;
    }

    fn current_probe_elapsed(&self) -> Option<Duration> {
        self.current_probe_started_at
            .map(|start| start.saturating_elapsed())
    }

    fn time_since_last_success(&self) -> Option<Duration> {
        self.last_success_at.map(|t| t.saturating_elapsed())
    }

    fn failure_count_since_last_success(&self) -> u64 {
        self.failure_count_since_last_success
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ProbeRunner {
    path: PathBuf,
    payload: &'static [u8],
    mode: ProbeMode,
    state: Arc<Mutex<ProbeState>>,
}

#[derive(Clone, Debug)]
enum ProbeMode {
    WriteSync,
    PublishAndSyncDir { tmp_path: PathBuf },
}

impl ProbeRunner {
    pub(crate) fn new(path: PathBuf, payload: &'static [u8]) -> Self {
        Self {
            path,
            payload,
            mode: ProbeMode::WriteSync,
            state: Arc::new(Mutex::new(ProbeState::new())),
        }
    }

    pub(crate) fn new_publish_and_sync_dir(path: PathBuf, payload: &'static [u8]) -> Self {
        Self {
            mode: ProbeMode::PublishAndSyncDir {
                tmp_path: publish_tmp_path(&path),
            },
            path,
            payload,
            state: Arc::new(Mutex::new(ProbeState::new())),
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn probe_once(&self) -> std::io::Result<Duration> {
        match &self.mode {
            ProbeMode::WriteSync => write_sync_once(self.path(), self.payload),
            ProbeMode::PublishAndSyncDir { tmp_path } => {
                publish_and_sync_dir_once(self.path(), tmp_path, self.payload)
            }
        }
    }

    pub(crate) fn temp_path(&self) -> Option<&Path> {
        match &self.mode {
            ProbeMode::WriteSync => None,
            ProbeMode::PublishAndSyncDir { tmp_path } => Some(tmp_path),
        }
    }

    pub(crate) fn try_start_probe(&self) -> bool {
        self.state.lock().unwrap().try_start_probe()
    }

    pub(crate) fn finish_probe_success(&self) {
        self.state.lock().unwrap().finish_probe_success();
    }

    pub(crate) fn finish_probe_failure(&self) {
        self.state.lock().unwrap().finish_probe_failure();
    }

    pub(crate) fn current_probe_elapsed(&self) -> Option<Duration> {
        self.state.lock().unwrap().current_probe_elapsed()
    }

    pub(crate) fn time_since_last_success(&self) -> Option<Duration> {
        self.state.lock().unwrap().time_since_last_success()
    }

    pub(crate) fn failure_count_since_last_success(&self) -> u64 {
        self.state
            .lock()
            .unwrap()
            .failure_count_since_last_success()
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn test_probe_runner_probe_once() {
        let dir = tempdir().unwrap();
        let runner = ProbeRunner::new(dir.path().join("probe.tmp"), b"payload");

        let duration = runner.probe_once().unwrap();
        assert!(duration > Duration::ZERO);
        assert!(runner.path().exists());
    }

    #[test]
    fn test_probe_runner_publish_and_sync_dir_once() {
        let dir = tempdir().unwrap();
        let runner =
            ProbeRunner::new_publish_and_sync_dir(dir.path().join("probe.tmp"), b"payload");

        let duration = runner.probe_once().unwrap();
        assert!(duration > Duration::ZERO);
        assert!(runner.path().exists());
        assert!(!runner.temp_path().unwrap().exists());
    }

    #[test]
    fn test_probe_runner_state() {
        let dir = tempdir().unwrap();
        let runner = ProbeRunner::new(dir.path().join("probe.tmp"), b"payload");

        assert!(runner.time_since_last_success().is_some());
        assert!(runner.current_probe_elapsed().is_none());
        assert!(runner.try_start_probe());
        assert!(!runner.try_start_probe());
        assert!(runner.current_probe_elapsed().is_some());
        runner.finish_probe_failure();
        assert!(runner.current_probe_elapsed().is_none());

        assert!(runner.try_start_probe());
        assert!(runner.current_probe_elapsed().is_some());
        runner.finish_probe_success();
        assert!(runner.current_probe_elapsed().is_none());
        assert!(runner.time_since_last_success().is_some());
        assert_eq!(runner.failure_count_since_last_success(), 0);

        assert!(runner.try_start_probe());
        runner.finish_probe_failure();
        assert!(runner.time_since_last_success().is_some());
        assert_eq!(runner.failure_count_since_last_success(), 1);
    }
}
