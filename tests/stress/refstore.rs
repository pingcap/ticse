// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Reference Store (Test Oracle) for stress test verification.
//!
//! Uses a file-based approach with sync writes to persist the expected state.
//! After a crash, we can verify that TiKV's state is consistent with the
//! RefStore.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::Path,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};

/// Reference store using file-based persistence with sync writes.
///
/// Thread-safe wrapper for recording expected state. Each write is immediately
/// synced to disk to survive crashes.
#[derive(Clone)]
pub struct RefStore {
    inner: Arc<Mutex<RefStoreInner>>,
}

struct RefStoreInner {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    wal_file: File,
}

/// WAL entry format: <op>:<key_hex>:<value_hex>\n
/// op: P (put) or D (delete)
fn encode_wal_entry(op: char, key: &[u8], value: Option<&[u8]>) -> String {
    match value {
        Some(v) => format!("{}:{}:{}\n", op, hex::encode(key), hex::encode(v)),
        None => format!("{}:{}:\n", op, hex::encode(key)),
    }
}

fn decode_wal_entry(line: &str) -> Option<(char, Vec<u8>, Option<Vec<u8>>)> {
    let parts: Vec<&str> = line.splitn(3, ':').collect();
    if parts.len() < 2 {
        return None;
    }
    let op = parts[0].chars().next()?;
    let key = hex::decode(parts[1]).ok()?;
    let value = if parts.len() == 3 && !parts[2].is_empty() {
        Some(hex::decode(parts[2]).ok()?)
    } else {
        None
    };
    Some((op, key, value))
}

impl RefStore {
    /// Create a new RefStore at the given path.
    ///
    /// If the path exists, it will be removed first.
    pub fn new(path: &Path) -> Result<Self> {
        if path.exists() {
            fs::remove_dir_all(path).context("failed to remove existing refstore data")?;
        }
        fs::create_dir_all(path).context("failed to create refstore directory")?;

        let wal_path = path.join("wal");
        let wal_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)
            .context("failed to create WAL file")?;

        Ok(Self {
            inner: Arc::new(Mutex::new(RefStoreInner {
                data: BTreeMap::new(),
                wal_file,
            })),
        })
    }

    /// Reopen an existing RefStore at the given path.
    pub fn reopen(path: &Path) -> Result<Self> {
        let wal_path = path.join("wal");

        // Replay WAL to rebuild state
        let mut data = BTreeMap::new();
        if wal_path.exists() {
            let file = File::open(&wal_path).context("failed to open WAL file")?;
            let reader = BufReader::new(file);
            for line in reader.lines() {
                let line = line.context("failed to read WAL line")?;
                if line.is_empty() {
                    continue;
                }
                if let Some((op, key, value)) = decode_wal_entry(&line) {
                    match op {
                        'P' => {
                            if let Some(v) = value {
                                data.insert(key, v);
                            }
                        }
                        'D' => {
                            data.remove(&key);
                        }
                        _ => {}
                    }
                }
            }
        }

        // Reopen WAL for appending
        let wal_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&wal_path)
            .context("failed to open WAL file for append")?;

        Ok(Self {
            inner: Arc::new(Mutex::new(RefStoreInner { data, wal_file })),
        })
    }

    /// Create new or reopen existing RefStore.
    pub fn new_or_reopen(path: &Path) -> Result<Self> {
        if path.exists() && path.join("wal").exists() {
            Self::reopen(path)
        } else {
            Self::new(path)
        }
    }

    /// Record a put operation with sync write.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut guard = self.inner.lock().unwrap();
        let entry = encode_wal_entry('P', key, Some(value));
        guard
            .wal_file
            .write_all(entry.as_bytes())
            .context("refstore write failed")?;
        guard.wal_file.sync_all().context("refstore sync failed")?;
        guard.data.insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    /// Record a delete operation with sync write.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        let mut guard = self.inner.lock().unwrap();
        let entry = encode_wal_entry('D', key, None);
        guard
            .wal_file
            .write_all(entry.as_bytes())
            .context("refstore write failed")?;
        guard.wal_file.sync_all().context("refstore sync failed")?;
        guard.data.remove(key);
        Ok(())
    }

    /// Get a value from the RefStore.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let guard = self.inner.lock().unwrap();
        Ok(guard.data.get(key).cloned())
    }

    /// Iterate over all key-value pairs in the RefStore.
    pub fn iter(&self) -> RefStoreIterator {
        let guard = self.inner.lock().unwrap();
        let items: Vec<_> = guard
            .data
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        RefStoreIterator { items, index: 0 }
    }

    /// Get the number of keys in the RefStore.
    #[allow(dead_code)]
    pub fn len(&self) -> usize {
        let guard = self.inner.lock().unwrap();
        guard.data.len()
    }
}

/// Iterator over RefStore key-value pairs.
pub struct RefStoreIterator {
    items: Vec<(Vec<u8>, Vec<u8>)>,
    index: usize,
}

impl Iterator for RefStoreIterator {
    type Item = (Vec<u8>, Vec<u8>);

    fn next(&mut self) -> Option<Self::Item> {
        if self.index < self.items.len() {
            let item = self.items[self.index].clone();
            self.index += 1;
            Some(item)
        } else {
            None
        }
    }
}
