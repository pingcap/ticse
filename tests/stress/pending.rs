// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Pending operation tracker for crash consistency.
//!
//! Tracks in-flight operations per thread. Each thread writes its current key
//! to a file before operation, and removes it after completion. Keys found in
//! pending files after crash are skipped during verification.
//!
//! Current: Batched mode - append keys per op, clear after RefStore sync.
//! Sync count: 1 + 1/N per op (pending + refstore).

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
/// Keys are stored as length-prefixed binary records: [u16-LE length][key
/// bytes]. This is binary-safe (keys may contain arbitrary bytes including \n).
/// CLEAR truncates to 0 bytes and syncs.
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
    /// Appends [u16-LE length][key bytes] to the pending file buffer.
    /// Call flush() to sync all pending keys to disk.
    pub fn set(&self, key: &[u8]) {
        let mut file = self.file.borrow_mut();
        let len = key.len() as u16;

        file.write_all(&len.to_le_bytes())
            .expect("failed to write pending key length");
        file.write_all(key).expect("failed to write pending key");
    }

    /// Flush pending keys to disk.
    ///
    /// Syncs all buffered pending keys. Call this after a batch of set()
    /// operations.
    pub fn flush(&self) {
        let file = self.file.borrow_mut();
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
/// in-flight when crash occurred. Each file contains length-prefixed binary
/// records: [u16-LE length][key bytes].
pub fn load_pending_keys(dir: &Path) -> HashSet<Vec<u8>> {
    let mut keys = HashSet::new();

    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(_) => return keys,
    };

    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_file() {
            if let Ok(data) = fs::read(&path) {
                parse_pending_records(&data, &mut keys);
            }
        }
    }

    keys
}

/// Parse length-prefixed binary records from pending file data.
///
/// Tolerates partial records at the end (crash during write).
fn parse_pending_records(data: &[u8], keys: &mut HashSet<Vec<u8>>) {
    let mut offset = 0;
    while offset + 2 <= data.len() {
        let len = u16::from_le_bytes([data[offset], data[offset + 1]]) as usize;
        offset += 2;

        if offset + len > data.len() {
            // Partial record at end — crash interrupted the write.
            break;
        }

        keys.insert(data[offset..offset + len].to_vec());
        offset += len;
    }
}

/// Clear all pending files in the directory.
pub fn clear_pending_dir(dir: &Path) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let _ = fs::remove_file(entry.path());
        }
    }
}
