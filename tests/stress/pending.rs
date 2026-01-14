// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Pending operation tracker for crash consistency.
//!
//! Tracks in-flight operations per thread. Each thread writes its current key
//! to a file before operation, and removes it after completion. Keys found in
//! pending files after crash are skipped during verification.
//!
//! Current: Simple mode - one key per file, clear after each operation.
//! Sync count: 2 per op (pending + refstore).
//!
//! Future optimization: Batch mode
//! - Change file format to append mode (multiple keys, newline separated)
//! - RefStore batches N writes before sync
//! - Pending keys cleared only after RefStore sync
//! - Sync count: 1 + 1/N per op

use std::{
    collections::HashSet,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
};

/// Tracks in-flight operations for a single thread.
pub struct PendingTracker {
    path: PathBuf,
}

impl PendingTracker {
    /// Create a new PendingTracker for the given thread.
    pub fn new(dir: &Path, thread_id: u32) -> Self {
        fs::create_dir_all(dir).expect("failed to create pending directory");
        let path = dir.join(format!("thread_{}", thread_id));
        Self { path }
    }

    /// Mark a key as pending (sync write).
    pub fn set(&self, key: &[u8]) {
        let mut file = File::create(&self.path).expect("failed to create pending file");
        file.write_all(key).expect("failed to write pending key");
        file.sync_all().expect("failed to sync pending file");
    }

    /// Clear the pending marker.
    pub fn clear(&self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Load all pending keys from the directory.
///
/// Reads all thread pending files and returns the set of keys that were
/// in-flight when crash occurred.
pub fn load_pending_keys(dir: &Path) -> HashSet<Vec<u8>> {
    let mut keys = HashSet::new();

    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return keys,
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            if let Ok(content) = fs::read(&path) {
                if !content.is_empty() {
                    keys.insert(content);
                }
            }
        }
    }

    keys
}

/// Clear all pending files in the directory.
pub fn clear_pending_dir(dir: &Path) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Count the number of pending keys in the directory.
#[allow(dead_code)]
pub fn count_pending(dir: &Path) -> usize {
    match fs::read_dir(dir) {
        Ok(entries) => entries
            .flatten()
            .filter(|e| e.path().is_file())
            .filter(|e| fs::read(e.path()).map(|c| !c.is_empty()).unwrap_or(false))
            .count(),
        Err(_) => 0,
    }
}
