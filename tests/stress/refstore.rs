// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Reference Store (Test Oracle) for stress test verification.
//!
//! Uses RocksDB with sync writes to persist the expected state.
//! After a crash, we can verify that TiKV's state is consistent with the
//! RefStore.

use std::{path::Path, sync::Arc};

use anyhow::{Context, Result};
use rocksdb::{DBOptions, Direction, IteratorMode, SeekKey, Writable, DB};

/// Reference store using RocksDB for persistence.
///
/// Thread-safe (RocksDB handles concurrency internally).
/// Each write is synced to disk to survive crashes.
#[derive(Clone)]
pub struct RefStore {
    db: Arc<DB>,
}

impl RefStore {
    /// Create a new RefStore at the given path.
    ///
    /// If the path exists, it will be removed first.
    pub fn new(path: &Path) -> Result<Self> {
        if path.exists() {
            std::fs::remove_dir_all(path).context("failed to remove existing refstore data")?;
        }
        Self::open(path)
    }

    /// Reopen an existing RefStore at the given path.
    pub fn reopen(path: &Path) -> Result<Self> {
        Self::open(path)
    }

    /// Create new or reopen existing RefStore.
    pub fn new_or_reopen(path: &Path) -> Result<Self> {
        Self::open(path)
    }

    fn open(path: &Path) -> Result<Self> {
        let mut opts = DBOptions::new();
        opts.create_if_missing(true);
        let path_str = path.to_str().context("invalid path")?;
        let db =
            DB::open(opts, path_str).map_err(|e| anyhow::anyhow!("failed to open db: {}", e))?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Record a put operation (buffered write, no sync).
    ///
    /// The write is buffered in RocksDB WAL. Call sync() to ensure durability.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.db
            .put(key, value)
            .map_err(|e| anyhow::anyhow!("refstore put failed: {}", e))?;
        Ok(())
    }

    /// Record a delete operation (buffered write, no sync).
    ///
    /// The write is buffered in RocksDB WAL. Call sync() to ensure durability.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.db
            .delete(key)
            .map_err(|e| anyhow::anyhow!("refstore delete failed: {}", e))?;
        Ok(())
    }

    /// Record multiple put operations in a single WriteBatch (buffered write,
    /// no sync).
    ///
    /// More efficient than calling put() in a loop.
    /// The writes are buffered in RocksDB WAL. Call sync() to ensure
    /// durability.
    pub fn put_batch(&self, kvs: &[(Vec<u8>, Vec<u8>)]) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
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
    /// More efficient than calling delete() in a loop.
    /// The writes are buffered in RocksDB WAL. Call sync() to ensure
    /// durability.
    pub fn delete_batch(&self, keys: &[Vec<u8>]) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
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
    pub fn iter(&self) -> RefStoreIterator {
        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Start);
        RefStoreIterator { inner: iter }
    }

    /// Get the number of keys in the RefStore.
    #[allow(dead_code)]
    pub fn len(&self) -> usize {
        self.iter().count()
    }

    /// Delete a range of keys [start_key, end_key).
    ///
    /// Similar to TiKV's unsafe_destroy_range, deletes all keys in the range.
    /// This is a buffered write - call sync() to ensure durability.
    pub fn delete_range(&self, start_key: &[u8], end_key: &[u8]) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();

        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Key(start_key));

        while iter.valid().unwrap_or(false) {
            let key = iter.key();
            if key >= end_key {
                break;
            }
            batch
                .delete(key)
                .map_err(|e| anyhow::anyhow!("batch delete failed: {}", e))?;
            let _ = iter.next();
        }

        self.db
            .write(&batch)
            .map_err(|e| anyhow::anyhow!("refstore delete_range failed: {}", e))?;
        Ok(())
    }

    /// Scan keys starting from start_key, up to limit entries.
    ///
    /// Returns key-value pairs sorted by key.
    pub fn scan(&self, start_key: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut result = Vec::with_capacity(limit);

        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Key(start_key));

        while iter.valid().unwrap_or(false) && result.len() < limit {
            let key = iter.key().to_vec();
            let value = iter.value().to_vec();
            result.push((key, value));
            let _ = iter.next();
        }

        Ok(result)
    }

    /// Scan keys in range [start_key, end_key), up to limit entries.
    pub fn scan_range(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut result = Vec::with_capacity(limit.min(1024));

        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Key(start_key));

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

    /// Scan keys in range [start_key, end_key) in reverse order, up to limit entries.
    pub fn scan_range_reverse(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut result = Vec::with_capacity(limit.min(1024));
        let mut iter = self
            .db
            .iterator(IteratorMode::From(end_key, Direction::Reverse));

        while iter.valid().unwrap_or(false) && result.len() < limit {
            let key = iter.key();
            if key >= end_key {
                let _ = iter.next();
                continue;
            }
            if key < start_key {
                break;
            }
            let value = iter.value();
            result.push((key.to_vec(), value.to_vec()));
            let _ = iter.next();
        }

        Ok(result)
    }

    /// Collect keys in range [start_key, end_key) for pending tracking.
    pub fn scan_range_keys(&self, start_key: &[u8], end_key: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut result = Vec::new();

        let mut iter = self.db.iter();
        let _ = iter.seek(SeekKey::Key(start_key));

        while iter.valid().unwrap_or(false) {
            let key = iter.key();
            if key >= end_key {
                break;
            }
            result.push(key.to_vec());
            let _ = iter.next();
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
