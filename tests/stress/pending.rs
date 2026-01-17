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
    cell::RefCell,
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::Path,
};

/// Tracks in-flight operations for a single thread.
///
/// Uses O_APPEND mode to batch multiple pending keys in a single file.
/// Keys are newline-separated. CLEAR truncates to 0 bytes and syncs.
///
/// Uses RefCell<File> for interior mutability because set() and clear()
/// take &self (to allow calling from multiple places without mut reference).
/// Safe because each PendingTracker is used by only one thread.
pub struct PendingTracker {
    file: RefCell<File>,
}

impl PendingTracker {
    /// Create a new PendingTracker for the given thread.
    ///
    /// Opens the pending file with O_APPEND mode for batched writes.
    pub fn new(dir: &Path, thread_id: u32) -> Self {
        fs::create_dir_all(dir).expect("failed to create pending directory");
        let path = dir.join(format!("thread_{}", thread_id));

        // Open with O_APPEND mode for batched writes
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("failed to open pending file");

        Self {
            file: RefCell::new(file),
        }
    }

    /// Mark a key as pending (append only, no sync).
    ///
    /// Appends key + newline to the pending file buffer.
    /// Call flush() to sync all pending keys to disk.
    pub fn set(&self, key: &[u8]) {
        let mut file = self.file.borrow_mut();

        // Append key + newline (buffered, no sync)
        file.write_all(key).expect("failed to write pending key");
        file.write_all(b"\n").expect("failed to write newline");
    }

    /// Flush pending keys to disk.
    ///
    /// Syncs all buffered pending keys. Call this after a batch of set() operations.
    pub fn flush(&self) {
        let mut file = self.file.borrow_mut();
        file.sync_data().expect("failed to sync pending file");
    }

    /// Clear pending markers (truncate to 0 + fdatasync).
    ///
    /// This batched clear is called after refstore sync completes.
    /// Truncates file to 0 bytes and syncs to ensure clear is durable.
    pub fn clear(&self) {
        let mut file = self.file.borrow_mut();

        // Truncate to 0 bytes
        file.set_len(0).expect("failed to truncate pending file");

        // Sync data to ensure truncation is durable (fdatasync)
        file.sync_data().expect("failed to sync pending file");

        // Seek back to start for next append
        file.seek(SeekFrom::Start(0))
            .expect("failed to seek pending file");
    }
}

/// Load all pending keys from the directory.
///
/// Reads all thread pending files and returns the set of keys that were
/// in-flight when crash occurred. Each file contains newline-separated keys.
pub fn load_pending_keys(dir: &Path) -> HashSet<Vec<u8>> {
    let mut keys = HashSet::new();

    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return keys,
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            // Read file as string and parse newline-separated keys
            if let Ok(content) = fs::read_to_string(&path) {
                for line in content.lines() {
                    if !line.is_empty() {
                        keys.insert(line.as_bytes().to_vec());
                    }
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
