// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock, RwLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

use tikv_util::time::{monotonic_raw_now, timespec_to_ns};

#[derive(Debug)]
struct RegisteredLocalDir {
    dir: PathBuf,
    last_sync_success_at_millis: Weak<AtomicU64>,
}

fn registry() -> &'static RwLock<Vec<RegisteredLocalDir>> {
    static REGISTRY: OnceLock<RwLock<Vec<RegisteredLocalDir>>> = OnceLock::new();
    REGISTRY.get_or_init(|| RwLock::new(Vec::new()))
}

fn current_monotonic_millis() -> u64 {
    timespec_to_ns(monotonic_raw_now()) / 1_000_000
}

/// Keeps one per-local-dir sync-progress timestamp registered for fail-fast.
#[derive(Debug)]
pub struct LocalDiskSyncProgressRegistration {
    dir: PathBuf,
    last_sync_success_at_millis: Arc<AtomicU64>,
}

impl LocalDiskSyncProgressRegistration {
    pub fn new(dir: PathBuf) -> Self {
        let last_sync_success_at_millis = Arc::new(AtomicU64::new(0));
        registry().write().unwrap().push(RegisteredLocalDir {
            dir: dir.clone(),
            last_sync_success_at_millis: Arc::downgrade(&last_sync_success_at_millis),
        });
        Self {
            dir,
            last_sync_success_at_millis,
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn last_sync_success_at_millis(&self) -> Arc<AtomicU64> {
        self.last_sync_success_at_millis.clone()
    }
}

impl Drop for LocalDiskSyncProgressRegistration {
    fn drop(&mut self) {
        let last_sync_success_at_ptr = Arc::as_ptr(&self.last_sync_success_at_millis);
        registry().write().unwrap().retain(|entry| {
            entry.dir != self.dir
                || entry.last_sync_success_at_millis.upgrade().is_some_and(
                    |last_sync_success_at_millis| {
                        Arc::as_ptr(&last_sync_success_at_millis) != last_sync_success_at_ptr
                    },
                )
        });
    }
}

/// Records one successful sync-backed local write for the given registered dir.
pub fn record_local_dir_sync_success(dir: &Path) {
    let now = current_monotonic_millis();
    let mut stale_entry_exists = false;
    let registrations = registry().read().unwrap();
    for entry in registrations.iter().filter(|entry| entry.dir == dir) {
        if let Some(last_sync_success_at_millis) = entry.last_sync_success_at_millis.upgrade() {
            last_sync_success_at_millis.fetch_max(now, Ordering::Relaxed);
        } else {
            stale_entry_exists = true;
        }
    }
    drop(registrations);

    if stale_entry_exists {
        registry()
            .write()
            .unwrap()
            .retain(|entry| entry.last_sync_success_at_millis.upgrade().is_some());
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use tempfile::tempdir;

    use super::*;

    #[test]
    fn test_record_local_dir_sync_success_updates_matching_dir_only() {
        let dir1 = tempdir().unwrap();
        let dir2 = tempdir().unwrap();
        let reg1 = LocalDiskSyncProgressRegistration::new(dir1.path().to_path_buf());
        let reg2 = LocalDiskSyncProgressRegistration::new(dir2.path().to_path_buf());

        record_local_dir_sync_success(dir1.path());

        assert_ne!(
            reg1.last_sync_success_at_millis().load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            reg2.last_sync_success_at_millis().load(Ordering::Relaxed),
            0
        );
    }
}
