// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeBounds,
    sync::{Arc, Mutex, atomic::AtomicU64},
};

use async_trait::async_trait;
use tikv_client::{Key, KvPair, Timestamp, TimestampExt, Value, transaction::Mutation};
use tokio::sync::Notify;

use crate::{
    kv_txn_client::{KvClientTxnTrait, KvTxnClientTrait},
    store_error::{Error, Result},
};

type TxnId = u64;
type TsVersion = u64;

#[derive(Debug, Clone, Copy)]
struct LastWrite {
    start_ts: TsVersion,
    commit_ts: TsVersion,
}

/// Process-local lock table for `get_for_update` / `batch_get_for_update`.
///
/// This is a best-effort simulation of TiKV's pessimistic locking: only one
/// transaction may hold the "for update" lock for a given key at a time.
#[derive(Debug)]
struct MockLockTable {
    locked: Mutex<BTreeMap<Key, TxnId>>,
    waiting: Mutex<BTreeMap<TxnId, WaitForInfo>>,
    notify: Notify,
}

#[derive(Debug, Clone)]
struct WaitForInfo {
    wait_for_txn: TxnId,
}

impl MockLockTable {
    fn new() -> Self {
        Self {
            locked: Mutex::new(BTreeMap::new()),
            waiting: Mutex::new(BTreeMap::new()),
            notify: Notify::new(),
        }
    }

    async fn lock_key(&self, txn_id: TxnId, key: &Key) -> Result<()> {
        loop {
            // Avoid missed wakeups by creating the waiter before checking the
            // condition.
            let notified = self.notify.notified();
            {
                let mut locked = self.locked.lock().unwrap();
                match locked.get(key) {
                    None => {
                        locked.insert(key.clone(), txn_id);
                        self.waiting.lock().unwrap().remove(&txn_id);
                        return Ok(());
                    }
                    Some(owner) if *owner == txn_id => {
                        self.waiting.lock().unwrap().remove(&txn_id);
                        return Ok(());
                    }
                    Some(owner) => {
                        let mut waiting = self.waiting.lock().unwrap();
                        waiting.insert(
                            txn_id,
                            WaitForInfo {
                                wait_for_txn: *owner,
                            },
                        );

                        if find_deadlock_cycle(&waiting, txn_id).is_some() {
                            waiting.remove(&txn_id);
                            return Err(deadlock_error(txn_id, *owner, key));
                        }
                    }
                }
            }
            notified.await;
        }
    }

    fn unlock_keys(&self, txn_id: TxnId, keys: &BTreeSet<Key>) {
        if keys.is_empty() {
            return;
        }

        let mut changed = false;
        {
            let mut locked = self.locked.lock().unwrap();
            for key in keys {
                if locked.get(key) == Some(&txn_id) {
                    locked.remove(key);
                    changed = true;
                }
            }
        }

        if changed {
            self.notify.notify_waiters();
        }
    }
}

fn find_deadlock_cycle(
    waiting: &BTreeMap<TxnId, WaitForInfo>,
    start_txn: TxnId,
) -> Option<Vec<WaitForInfo>> {
    // Detect a wait-for cycle that includes `start_txn` by following the chain of
    // wait edges until we either terminate or loop back to `start_txn`.
    let mut chain = Vec::new();
    let mut cur = start_txn;
    let mut visited = BTreeSet::new();
    loop {
        if !visited.insert(cur) {
            return None;
        }
        let info = waiting.get(&cur)?.clone();
        chain.push(info.clone());
        cur = info.wait_for_txn;
        if cur == start_txn {
            return Some(chain);
        }
    }
}

/// A mock implementation of [`KvClientTxnTrait`] backed by an in-memory map.
#[derive(Debug)]
pub struct MockKvClientTxn {
    data: Arc<Mutex<BTreeMap<Key, Value>>>,
    clock: Arc<AtomicU64>,
    lock_table: Arc<MockLockTable>,
    last_writes: Arc<Mutex<BTreeMap<Key, LastWrite>>>,
    for_update_trace: Arc<Mutex<Vec<Key>>>,
    txn_id: TxnId,
    start_ts: TsVersion,
    locked_keys: BTreeSet<Key>,
    puts: BTreeMap<Key, Value>,
    deletes: Vec<Key>,
}

impl MockKvClientTxn {
    /// Creates a new in-memory transaction over the shared `data` store.
    fn new(
        data: Arc<Mutex<BTreeMap<Key, Value>>>,
        clock: Arc<AtomicU64>,
        lock_table: Arc<MockLockTable>,
        last_writes: Arc<Mutex<BTreeMap<Key, LastWrite>>>,
        for_update_trace: Arc<Mutex<Vec<Key>>>,
        txn_id: TxnId,
        start_ts: TsVersion,
    ) -> Self {
        Self {
            data,
            clock,
            lock_table,
            last_writes,
            for_update_trace,
            txn_id,
            start_ts,
            locked_keys: BTreeSet::new(),
            puts: BTreeMap::new(),
            deletes: Vec::new(),
        }
    }

    async fn lock_for_update(&mut self, key: &Key) -> Result<()> {
        if self.locked_keys.contains(key) {
            return Ok(());
        }
        // TiKV pessimistic transactions use a per-request `for_update_ts`.
        // If we wait on another transaction's lock and it commits a newer
        // version after our `for_update_ts`, TiKV returns a write conflict
        // (PessimisticRetry). The client is expected to retry the lock request
        // with a newer `for_update_ts`.
        //
        // The mock simulates this by allocating a fresh `for_update_ts` for each
        // lock attempt and retrying internally until the lock can be acquired.
        const MAX_PESSIMISTIC_RETRIES: usize = 32;
        let mut remaining = MAX_PESSIMISTIC_RETRIES;
        loop {
            let for_update_ts = self
                .clock
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.lock_table.lock_key(self.txn_id, key).await?;

            let conflict = {
                let last_writes = self.last_writes.lock().unwrap();
                last_writes.get(key).copied()
            };
            if let Some(conflict) = conflict.filter(|ts| ts.commit_ts > for_update_ts) {
                let mut release = BTreeSet::new();
                release.insert(key.clone());
                self.lock_table.unlock_keys(self.txn_id, &release);
                remaining -= 1;
                if remaining == 0 {
                    return Err(pessimistic_retry_error(key, self.start_ts, conflict));
                }
                continue;
            }

            self.locked_keys.insert(key.clone());
            self.for_update_trace.lock().unwrap().push(key.clone());
            return Ok(());
        }
    }

    fn unlock_all(&mut self) {
        self.lock_table.unlock_keys(self.txn_id, &self.locked_keys);
        self.locked_keys.clear();
    }
}

fn pessimistic_retry_error(key: &Key, start_ts: TsVersion, conflict: LastWrite) -> Error {
    let key_bytes: Vec<u8> = key.to_owned().into();
    let mut key_err = tikv_client::ProtoKeyError::default();
    key_err.retryable = "pessimistic retry".to_string();
    let conflict_info = key_err.conflict.get_or_insert(Default::default());
    conflict_info.start_ts = start_ts;
    conflict_info.conflict_ts = conflict.start_ts;
    conflict_info.key = key_bytes.clone();
    conflict_info.primary = key_bytes.clone();
    conflict_info.conflict_commit_ts = conflict.commit_ts;

    Error::TikvError {
        source: tikv_client::Error::PessimisticLockError {
            inner: Box::new(tikv_client::Error::MultipleKeyErrors(vec![
                tikv_client::Error::KeyError(Box::new(key_err)),
            ])),
            success_keys: Vec::new(),
        },
        context: Some(format!("get_for_update(key={:?})", key)),
    }
}

fn deadlock_error(waiting_txn: TxnId, wait_for_txn: TxnId, key: &Key) -> Error {
    use std::hash::{Hash, Hasher};

    let key_bytes: Vec<u8> = key.to_owned().into();
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key_bytes.hash(&mut hasher);
    let key_hash = hasher.finish();

    let mut key_err = tikv_client::ProtoKeyError::default();
    let deadlock = key_err.deadlock.get_or_insert(Default::default());
    deadlock.lock_ts = wait_for_txn;
    deadlock.lock_key = key_bytes.clone();
    deadlock.deadlock_key_hash = key_hash;
    deadlock.wait_chain.push(Default::default());
    let entry = deadlock
        .wait_chain
        .last_mut()
        .expect("wait_chain should have one entry");
    entry.txn = waiting_txn;
    entry.wait_for_txn = wait_for_txn;
    entry.key_hash = key_hash;
    entry.key = key_bytes.clone();

    Error::TikvError {
        source: tikv_client::Error::PessimisticLockError {
            inner: Box::new(tikv_client::Error::MultipleKeyErrors(vec![
                tikv_client::Error::KeyError(Box::new(key_err)),
            ])),
            success_keys: Vec::new(),
        },
        context: Some(format!("get_for_update(key={:?})", key)),
    }
}

#[async_trait]
impl KvClientTxnTrait for MockKvClientTxn {
    async fn get(&mut self, key: Key) -> Result<Option<Value>> {
        if let Some(val) = self.puts.get(&key) {
            return Ok(Some(val.clone()));
        }
        if self.deletes.contains(&key) {
            return Ok(None);
        }
        let data = self.data.lock().unwrap();
        Ok(data.get(&key).cloned())
    }

    async fn get_for_update(&mut self, key: Key) -> Result<Option<Value>> {
        self.lock_for_update(&key).await?;
        self.get(key).await
    }

    async fn key_exists(&mut self, key: Key) -> Result<bool> {
        if self.puts.contains_key(&key) {
            return Ok(true);
        }
        if self.deletes.contains(&key) {
            return Ok(false);
        }
        let data = self.data.lock().unwrap();
        Ok(data.contains_key(&key))
    }

    async fn batch_get(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        let mut pairs = Vec::new();
        for key in keys {
            if let Some(value) = self.get(key.clone()).await? {
                pairs.push(KvPair(key, value));
            }
        }
        Ok(pairs)
    }

    async fn batch_get_for_update(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        // Lock keys in a canonical order to avoid deadlocks in the mock.
        let mut lock_keys = keys.clone();
        lock_keys.sort();
        lock_keys.dedup();
        for key in &lock_keys {
            self.lock_for_update(key).await?;
        }
        self.batch_get(keys).await
    }

    async fn scan(&mut self, range: tikv_client::BoundRange, limit: u32) -> Result<Vec<KvPair>> {
        let data = self.data.lock().unwrap();
        let mut merged_data = data.clone();
        for (k, v) in &self.puts {
            merged_data.insert(k.clone(), v.clone());
        }
        for k in &self.deletes {
            merged_data.remove(k);
        }

        let start_bound = range.start_bound();
        let end_bound = range.end_bound();

        let results = merged_data
            .range((start_bound, end_bound))
            .take(limit as usize)
            .map(|(k, v)| KvPair(k.clone(), v.clone()))
            .collect();
        Ok(results)
    }

    async fn scan_keys(&mut self, range: tikv_client::BoundRange, limit: u32) -> Result<Vec<Key>> {
        let data = self.data.lock().unwrap();
        let mut merged_data = data.clone();
        for (k, v) in &self.puts {
            merged_data.insert(k.clone(), v.clone());
        }
        for k in &self.deletes {
            merged_data.remove(k);
        }

        let start_bound = range.start_bound();
        let end_bound = range.end_bound();
        let results = merged_data
            .range((start_bound, end_bound))
            .take(limit as usize)
            .map(|(k, _)| k.clone())
            .collect();
        Ok(results)
    }

    async fn put(&mut self, key: Key, value: Value) -> Result<()> {
        self.deletes.retain(|k| k != &key);
        self.puts.insert(key, value);
        Ok(())
    }

    async fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        if self.key_exists(key.clone()).await? {
            return Err(Error::TikvError {
                source: tikv_client::Error::DuplicateKeyInsertion,
                context: Some(format!("key={:?}", key)),
            });
        }
        self.put(key, value).await
    }

    async fn delete(&mut self, key: Key) -> Result<()> {
        self.puts.remove(&key);
        self.deletes.push(key);
        Ok(())
    }

    async fn batch_mutate(&mut self, mutations: Vec<Mutation>) -> Result<()> {
        for mutation in mutations {
            match mutation {
                Mutation::Put(key, value) => self.put(key, value).await?,
                Mutation::Delete(key) => self.delete(key).await?,
            }
        }
        Ok(())
    }

    async fn commit(&mut self) -> Result<Option<Timestamp>> {
        let mut mutated_keys = BTreeSet::new();
        mutated_keys.extend(self.puts.keys().cloned());
        mutated_keys.extend(self.deletes.iter().cloned());
        let commit_ts = (!mutated_keys.is_empty()).then(|| {
            self.clock
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        });

        {
            let mut data = self.data.lock().unwrap();
            for (k, v) in std::mem::take(&mut self.puts) {
                data.insert(k, v);
            }
            for k in self.deletes.drain(..) {
                data.remove(&k);
            }
        }

        if let Some(commit_ts) = commit_ts {
            let mut last_writes = self.last_writes.lock().unwrap();
            for key in mutated_keys {
                last_writes.insert(
                    key,
                    LastWrite {
                        start_ts: self.start_ts,
                        commit_ts,
                    },
                );
            }
        }

        self.unlock_all();
        Ok(commit_ts.map(Timestamp::from_version))
    }

    async fn rollback(&mut self) -> Result<()> {
        self.puts.clear();
        self.deletes.clear();
        self.unlock_all();
        Ok(())
    }
}

impl Drop for MockKvClientTxn {
    fn drop(&mut self) {
        // `KvClientTxnTrait` users are expected to call `commit`/`rollback`, but
        // keep the mock robust in the face of early drops.
        self.unlock_all();
    }
}

/// A mock implementation of [`KvTxnClientTrait`] that uses [`MockKvClientTxn`].
#[derive(Debug, Clone)]
pub struct MockKvTxnClient {
    /// Shared, process-local backing data for all mock transactions.
    pub data: Arc<Mutex<BTreeMap<Key, Value>>>,
    clock: Arc<AtomicU64>,
    lock_table: Arc<MockLockTable>,
    last_writes: Arc<Mutex<BTreeMap<Key, LastWrite>>>,
    next_txn_id: Arc<std::sync::atomic::AtomicU64>,
    for_update_trace: Arc<Mutex<Vec<Key>>>,
}

impl MockKvTxnClient {
    /// Creates an empty in-memory KV client.
    pub fn new() -> Self {
        Self {
            data: Arc::new(Mutex::new(BTreeMap::new())),
            clock: Arc::new(AtomicU64::new(1)),
            lock_table: Arc::new(MockLockTable::new()),
            last_writes: Arc::new(Mutex::new(BTreeMap::new())),
            next_txn_id: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            for_update_trace: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// Clears the recorded `get_for_update` key trace.
    pub fn clear_for_update_trace(&self) {
        self.for_update_trace.lock().unwrap().clear();
    }

    /// Takes and returns the recorded `get_for_update` key trace.
    pub fn take_for_update_trace(&self) -> Vec<Key> {
        std::mem::take(&mut *self.for_update_trace.lock().unwrap())
    }
}

impl Default for MockKvTxnClient {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl KvTxnClientTrait for MockKvTxnClient {
    async fn begin_txn(&self) -> Result<Box<dyn KvClientTxnTrait + Send>> {
        let txn_id = self
            .next_txn_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let start_ts = self
            .clock
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Box::new(MockKvClientTxn::new(
            self.data.clone(),
            self.clock.clone(),
            self.lock_table.clone(),
            self.last_writes.clone(),
            self.for_update_trace.clone(),
            txn_id,
            start_ts,
        )))
    }

    async fn unsafe_destroy_range(&self, start_key: Key, end_key: Key) -> Result<()> {
        let mut data = self.data.lock().unwrap();
        data.retain(|k, _| k < &start_key || k >= &end_key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use super::*;

    #[tokio::test]
    async fn test_get_for_update_exclusive_between_transactions() {
        let client = MockKvTxnClient::new();
        let key: Key = vec![b'k'].into();

        // Seed data so `get_for_update` has something to read.
        let mut txn = client.begin_txn().await.unwrap();
        txn.put(key.clone(), b"v".to_vec()).await.unwrap();
        txn.commit().await.unwrap();

        let mut txn1 = client.begin_txn().await.unwrap();
        txn1.get_for_update(key.clone()).await.unwrap();

        let mut txn2 = client.begin_txn().await.unwrap();
        let res =
            tokio::time::timeout(Duration::from_millis(200), txn2.get_for_update(key.clone()))
                .await;
        res.expect_err("expected second get_for_update to block while key is locked");

        txn1.rollback().await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), txn2.get_for_update(key.clone()))
            .await
            .expect("lock should be acquired after release")
            .unwrap();
        txn2.rollback().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_get_for_update_deadlock_returns_error() {
        fn tikv_error_has_deadlock(err: &tikv_client::Error) -> bool {
            match err {
                tikv_client::Error::KeyError(key_err) => key_err.deadlock.is_some(),
                tikv_client::Error::MultipleKeyErrors(errors)
                | tikv_client::Error::ExtractedErrors(errors) => {
                    errors.iter().any(tikv_error_has_deadlock)
                }
                tikv_client::Error::PessimisticLockError { inner, .. }
                | tikv_client::Error::UndeterminedError(inner) => tikv_error_has_deadlock(inner),
                _ => false,
            }
        }

        let client = MockKvTxnClient::new();
        let k1: Key = vec![b'a'].into();
        let k2: Key = vec![b'b'].into();

        // Seed data so `get_for_update` has something to read.
        let mut seed = client.begin_txn().await.unwrap();
        seed.put(k1.clone(), b"v1".to_vec()).await.unwrap();
        seed.put(k2.clone(), b"v2".to_vec()).await.unwrap();
        seed.commit().await.unwrap();

        let barrier = Arc::new(tokio::sync::Barrier::new(2));

        let t1 = tokio::spawn({
            let client = client.clone();
            let barrier = barrier.clone();
            let k1 = k1.clone();
            let k2 = k2.clone();
            async move {
                let mut txn = client.begin_txn().await.unwrap();
                txn.get_for_update(k1).await.unwrap();
                barrier.wait().await;
                let res = txn.get_for_update(k2).await;
                let _ = txn.rollback().await;
                res
            }
        });

        let t2 = tokio::spawn({
            let client = client.clone();
            let barrier = barrier.clone();
            let k1 = k1.clone();
            let k2 = k2.clone();
            async move {
                let mut txn = client.begin_txn().await.unwrap();
                txn.get_for_update(k2).await.unwrap();
                barrier.wait().await;
                let res = txn.get_for_update(k1).await;
                let _ = txn.rollback().await;
                res
            }
        });

        let r1 = tokio::time::timeout(Duration::from_secs(1), t1)
            .await
            .expect("task 1 should finish")
            .expect("task 1 should not panic");
        let r2 = tokio::time::timeout(Duration::from_secs(1), t2)
            .await
            .expect("task 2 should finish")
            .expect("task 2 should not panic");

        let deadlocks = [r1, r2]
            .iter()
            .filter(|r| matches!(r, Err(Error::TikvError { source, .. }) if tikv_error_has_deadlock(source)))
            .count();
        assert_eq!(deadlocks, 1, "expected exactly one deadlock error");
    }
}
