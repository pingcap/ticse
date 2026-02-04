// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Test Oracle for stress test verification.
//!
//! This module provides the expected state tracking for crash consistency
//! testing:
//! - RefStore: RocksDB-backed oracle that persists expected key-value state
//! - PendingTracker: Tracks in-flight operations per thread to avoid false
//!   positives

use std::{
    cell::RefCell,
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result};
use file_system::calc_crc32_bytes;
use rocksdb::{DBOptions, SeekKey, Writable, DB};

// =============================================================================
// RefStore - Reference Store (Test Oracle)
// =============================================================================

/// Reference store using RocksDB for persistence.
///
/// Thread-safe (RocksDB handles concurrency internally).
/// Each write is synced to disk to survive crashes.
#[derive(Clone)]
pub struct RefStore {
    db: Arc<DB>,
}

impl RefStore {
    /// Open RefStore at the given path (creates if missing).
    pub fn open(path: &Path) -> Result<Self> {
        let mut opts = DBOptions::new();
        opts.create_if_missing(true);
        let path_str = path.to_str().context("invalid path")?;
        let db =
            DB::open(opts, path_str).map_err(|e| anyhow::anyhow!("failed to open db: {}", e))?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Record multiple put operations in a single WriteBatch (buffered write,
    /// no sync).
    ///
    /// The writes are buffered in RocksDB WAL. Call sync() to ensure
    /// durability.
    pub fn put_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        if std::env::var("REFSTORE_FAIL_PUT").is_ok() {
            return Err(anyhow::anyhow!("injected refstore put failure"));
        }
        let batch = rocksdb::WriteBatch::default();
        for (key, value) in kvs {
            batch
                .put(key, value)
                .map_err(|e| anyhow::anyhow!("batch put failed: {}", e))?;
        }
        self.db
            .write(&batch)
            .map_err(|e| anyhow::anyhow!("refstore write_batch failed: {}", e))?;
        Ok(())
    }

    /// Record multiple delete operations in a single WriteBatch (buffered
    /// write, no sync).
    ///
    /// The writes are buffered in RocksDB WAL. Call sync() to ensure
    /// durability.
    pub fn delete_batch(&self, keys: &[Vec<u8>]) -> Result<()> {
        if std::env::var("REFSTORE_FAIL_DELETE").is_ok() {
            return Err(anyhow::anyhow!("injected refstore delete failure"));
        }
        let batch = rocksdb::WriteBatch::default();
        for key in keys {
            batch
                .delete(key)
                .map_err(|e| anyhow::anyhow!("batch delete failed: {}", e))?;
        }
        self.db
            .write(&batch)
            .map_err(|e| anyhow::anyhow!("refstore delete_batch failed: {}", e))?;
        Ok(())
    }

    /// Sync RocksDB WAL to disk.
    ///
    /// Call this after a batch of put/delete operations to ensure durability.
    /// This forces all buffered writes to persist to disk.
    pub fn sync(&self) -> Result<()> {
        if std::env::var("REFSTORE_FAIL_SYNC").is_ok() {
            return Err(anyhow::anyhow!("injected refstore sync failure"));
        }
        self.db
            .sync_wal()
            .map_err(|e| anyhow::anyhow!("refstore sync failed: {}", e))?;
        Ok(())
    }

    /// Get a value from the RefStore.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.db
            .get(key)
            .map(|opt| opt.map(|v| v.to_vec()))
            .map_err(|e| anyhow::anyhow!("refstore get failed: {}", e))
    }

    /// Iterate over all key-value pairs in the RefStore.
    pub fn iter(&self) -> RefStoreIterator<'_> {
        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Start);
        RefStoreIterator { inner: iter }
    }

    fn iter_from(&self, start_key: &[u8]) -> rocksdb::DBIterator<&DB> {
        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Key(start_key));
        iter
    }

    fn iter_from_end(&self, end_key: &[u8]) -> rocksdb::DBIterator<&DB> {
        let mut iter = self.db.iter();
        let _ = iter.seek_for_prev(SeekKey::Key(end_key));
        if iter.valid().unwrap_or(false) && iter.key() >= end_key {
            let _ = iter.prev();
        }
        iter
    }

    /// Scan keys in range [start_key, end_key), up to limit entries.
    pub fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut result = Vec::with_capacity(limit.min(1024));

        let mut iter = self.iter_from(start_key);

        while iter.valid().unwrap_or(false) && result.len() < limit {
            let key = iter.key();
            if key >= end_key {
                break;
            }
            let value = iter.value();
            result.push((key.to_vec(), value.to_vec()));
            let _ = iter.next();
        }

        Ok(result)
    }

    /// Scan keys in range [start_key, end_key) in reverse order, up to limit
    /// entries.
    pub fn scan_range_reverse(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut result = Vec::with_capacity(limit.min(1024));
        let mut iter = self.iter_from_end(end_key);

        while iter.valid().unwrap_or(false) && result.len() < limit {
            let key = iter.key();
            if key < start_key {
                break;
            }
            let value = iter.value();
            result.push((key.to_vec(), value.to_vec()));
            let _ = iter.prev();
        }

        Ok(result)
    }
}

/// Iterator over RefStore key-value pairs.
pub struct RefStoreIterator<'a> {
    inner: rocksdb::DBIterator<&'a DB>,
}

impl Iterator for RefStoreIterator<'_> {
    type Item = (Vec<u8>, Vec<u8>);

    fn next(&mut self) -> Option<Self::Item> {
        if self.inner.valid().unwrap_or(false) {
            let key = self.inner.key().to_vec();
            let value = self.inner.value().to_vec();
            let _ = self.inner.next();
            Some((key, value))
        } else {
            None
        }
    }
}

// =============================================================================
// PendingTracker - In-flight operation tracking
// =============================================================================

/// Tracks in-flight operations for a single thread.
///
/// Uses O_APPEND mode to batch multiple pending keys in a single file.
/// Keys are stored as length-prefixed binary records:
/// [u16-LE length][u32-LE crc32][key bytes].
/// This is binary-safe (keys may contain arbitrary bytes including \n).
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
    /// Appends [u16-LE length][u32-LE crc32][key bytes] to the pending file
    /// buffer. Call flush() to sync all pending keys to disk.
    pub fn set(&self, key: &[u8]) {
        let mut file = self.file.borrow_mut();
        let len = key.len() as u16;
        let crc = calc_crc32_bytes(key);

        let mut buf = Vec::with_capacity(2 + 4 + key.len());
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(&crc.to_le_bytes());
        buf.extend_from_slice(key);

        file.write_all(&buf)
            .expect("failed to write pending key record");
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
/// records: [u16-LE length][u32-LE crc32][key bytes].
/// If a partial or corrupted tail record is detected, the file is truncated
/// back to the last valid record.
pub fn load_pending_keys(dir: &Path) -> Result<HashSet<Vec<u8>>> {
    let mut keys = HashSet::new();

    let entries = fs::read_dir(dir)
        .with_context(|| format!("failed to read pending dir {}", dir.display()))?;

    for entry in entries {
        let entry = entry
            .with_context(|| format!("failed to read pending dir entry in {}", dir.display()))?;
        let path = entry.path();
        if path.is_file() {
            let data = fs::read(&path)
                .with_context(|| format!("failed to read pending file {}", path.display()))?;
            let last_good = parse_pending_records(&data, &mut keys);
            if last_good < data.len() {
                let file = OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .with_context(|| format!("failed to open pending file {}", path.display()))?;
                file.set_len(last_good as u64).with_context(|| {
                    format!(
                        "failed to truncate pending file {} to {}",
                        path.display(),
                        last_good
                    )
                })?;
                file.sync_data()
                    .with_context(|| format!("failed to sync pending file {}", path.display()))?;
            }
        }
    }

    Ok(keys)
}

/// Parse length-prefixed binary records from pending file data.
///
/// Returns the offset of the last fully valid record.
fn parse_pending_records(data: &[u8], keys: &mut HashSet<Vec<u8>>) -> usize {
    let mut offset = 0;
    let mut last_good = 0;
    while offset + 2 + 4 <= data.len() {
        let len = u16::from_le_bytes([data[offset], data[offset + 1]]) as usize;
        offset += 2;

        if offset + 4 + len > data.len() {
            // Partial record at end — crash interrupted the write.
            break;
        }

        let crc = u32::from_le_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ]);
        offset += 4;

        let key = &data[offset..offset + len];
        if calc_crc32_bytes(key) != crc {
            // Corrupted tail record — stop and truncate.
            break;
        }

        keys.insert(key.to_vec());
        offset += len;
        last_good = offset;
    }
    last_good
}

/// Clear all pending files in the directory.
pub fn clear_pending_dir(dir: &Path) {
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let _ = fs::remove_file(entry.path());
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::OpenOptions;

    use tempfile::TempDir;

    use super::*;

    #[test]
    fn test_pending_partial_record_truncate_allows_new_records() {
        let tmp = TempDir::new().expect("create temp dir");
        let pending_dir = tmp.path();
        let pending = PendingTracker::new(pending_dir, 0);
        let file_path = pending_dir.join("thread_0");

        let key1 = b"key1".to_vec();
        let key2 = b"key2".to_vec();
        let key3 = b"key3".to_vec();

        pending.set(&key1);
        pending.flush();
        pending.set(&key2);
        pending.flush();

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&file_path)
            .expect("open pending file");
        let len = file.metadata().expect("file metadata").len();
        assert!(len > 0, "pending file should be non-empty");
        file.set_len(len - 1)
            .expect("truncate pending file to simulate partial record");
        file.sync_data().expect("sync pending file");

        let keys = load_pending_keys(pending_dir).expect("load pending keys");
        assert!(keys.contains(&key1), "expected key1 present");
        assert!(!keys.contains(&key2), "partial record should be ignored");

        pending.set(&key3);
        pending.flush();

        let keys_after = load_pending_keys(pending_dir).expect("load pending keys");
        assert!(
            keys_after.contains(&key1),
            "expected key1 present after repair"
        );
        assert!(
            keys_after.contains(&key3),
            "expected key3 visible after repair"
        );
    }

    #[test]
    fn test_pending_clear_is_per_thread() {
        let tmp = TempDir::new().expect("create temp dir");
        let pending_dir = tmp.path();
        let pending0 = PendingTracker::new(pending_dir, 0);
        let pending1 = PendingTracker::new(pending_dir, 1);

        let key0 = b"thread0_key".to_vec();
        let key1 = b"thread1_key".to_vec();

        pending0.set(&key0);
        pending0.flush();
        pending1.set(&key1);
        pending1.flush();

        pending0.clear();

        let keys = load_pending_keys(pending_dir).expect("load pending keys");
        assert!(!keys.contains(&key0), "expected thread0 key cleared");
        assert!(keys.contains(&key1), "expected thread1 key preserved");
    }
}
