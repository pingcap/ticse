// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use async_trait::async_trait;
use tikv_client::{
    BoundRange, Key, KvPair, Timestamp, Transaction, TransactionClient, Value,
    transaction::Mutation,
};

use crate::store_error::{
    Result, is_pessimistic_retry_error, is_resolve_lock_error, map_tikv_error_with_context,
};

#[async_trait]
trait RawGetForUpdate {
    async fn get_for_update_raw(
        &mut self,
        key: Key,
    ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error>;
}

#[async_trait]
impl RawGetForUpdate for Transaction {
    async fn get_for_update_raw(
        &mut self,
        key: Key,
    ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
        self.get_for_update(key).await
    }
}

async fn get_for_update_with_retry<T: RawGetForUpdate>(
    txn: &mut T,
    key: Key,
    context: String,
    max_retries: usize,
) -> Result<Option<Vec<u8>>> {
    use std::time::Duration;

    const RESOLVE_LOCK_INITIAL_BACKOFF: Duration = Duration::from_millis(5);
    const RESOLVE_LOCK_MAX_BACKOFF: Duration = Duration::from_millis(200);

    let mut remaining = max_retries;
    let mut resolve_lock_backoff = RESOLVE_LOCK_INITIAL_BACKOFF;
    loop {
        match txn.get_for_update_raw(key.clone()).await {
            Ok(v) => return Ok(v),
            Err(e) => {
                let err = map_tikv_error_with_context(e, context.clone());
                if is_pessimistic_retry_error(&err) {
                    remaining = remaining.saturating_sub(1);
                    if remaining == 0 {
                        return Err(err);
                    }
                    continue;
                }
                if is_resolve_lock_error(&err) {
                    remaining = remaining.saturating_sub(1);
                    if remaining == 0 {
                        return Err(err);
                    }
                    tokio::time::sleep(resolve_lock_backoff).await;
                    resolve_lock_backoff = std::cmp::min(
                        resolve_lock_backoff.saturating_mul(2),
                        RESOLVE_LOCK_MAX_BACKOFF,
                    );
                    continue;
                }
                return Err(err);
            }
        }
    }
}

#[async_trait]
/// Abstraction over a TiKV client capable of starting transactions.
pub trait KvTxnClientTrait: Send + Sync {
    /// Begins a new transaction.
    async fn begin_txn(&self) -> Result<Box<dyn KvClientTxnTrait + Send>>;
    /// Destroys all keys in `[start_key, end_key)`.
    ///
    /// This is an unsafe, administrative operation primarily intended for
    /// tests.
    async fn unsafe_destroy_range(&self, start_key: Key, end_key: Key) -> Result<()>;
}

/// Concrete [`KvTxnClientTrait`] backed by `tikv-client`'s
/// [`TransactionClient`].
pub struct KvTxnClient {
    /// Underlying TiKV transaction client.
    pub client: TransactionClient,
}

impl KvTxnClient {
    /// Wraps a `tikv-client` [`TransactionClient`].
    pub fn new(client: TransactionClient) -> Self {
        Self { client }
    }
}

#[async_trait]
impl KvTxnClientTrait for KvTxnClient {
    async fn begin_txn(&self) -> Result<Box<dyn KvClientTxnTrait + Send>> {
        let txn = self
            .client
            .begin_pessimistic()
            .await
            .map_err(|e| map_tikv_error_with_context(e, "begin_pessimistic".to_string()))?;
        let kv_txn = KvClientTxn { txn };
        Ok(Box::new(kv_txn))
    }

    async fn unsafe_destroy_range(&self, start_key: Key, end_key: Key) -> Result<()> {
        self.client
            .unsafe_destroy_range(start_key.clone()..end_key.clone())
            .await
            .map_err(|e| {
                map_tikv_error_with_context(
                    e,
                    format!(
                        "unsafe_destroy_range(start_key={:?}, end_key={:?})",
                        start_key, end_key
                    ),
                )
            })
    }
}

#[async_trait]
/// Transaction API used by the store layer (backed by TiKV or mocks).
pub trait KvClientTxnTrait: Send + Sync {
    /// Get the value of a key.
    async fn get(&mut self, key: Key) -> Result<Option<Vec<u8>>>;
    /// Get the value of a key for update.
    async fn get_for_update(&mut self, key: Key) -> Result<Option<Vec<u8>>>;
    /// Check if a key exists.
    async fn key_exists(&mut self, key: Key) -> Result<bool>;
    /// Batch get the value of multiple keys.
    async fn batch_get(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>>;
    /// Batch get the value of multiple keys for update.
    async fn batch_get_for_update(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>>;
    /// Scan the range of keys.
    async fn scan(&mut self, range: BoundRange, limit: u32) -> Result<Vec<KvPair>>;
    /// Scan the range of keys and return only the keys.
    async fn scan_keys(&mut self, range: BoundRange, limit: u32) -> Result<Vec<Key>>;
    /// Put a key-value pair.
    async fn put(&mut self, key: Key, value: Value) -> Result<()>;
    /// Inserts the value associated with the given key. Similar to `put', but
    /// it has an additional constraint that the key should not exist before
    /// this operation.
    async fn insert(&mut self, key: Key, value: Value) -> Result<()>;
    /// Delete a key.
    async fn delete(&mut self, key: Key) -> Result<()>;
    /// Batch mutate the database.
    ///
    /// Only `Put` and `Delete` are supported.
    async fn batch_mutate(&mut self, mutations: Vec<Mutation>) -> Result<()>;
    /// Commit the transaction.
    async fn commit(&mut self) -> Result<Option<Timestamp>>;
    /// Rollback the transaction.
    async fn rollback(&mut self) -> Result<()>;
}

/// A [`KvClientTxnTrait`] implementation wrapping a `tikv-client`
/// [`Transaction`].
pub struct KvClientTxn {
    /// Underlying TiKV transaction handle.
    pub txn: Transaction,
}

#[async_trait]
impl KvClientTxnTrait for KvClientTxn {
    async fn get(&mut self, key: Key) -> Result<Option<Vec<u8>>> {
        self.txn
            .get(key.clone())
            .await
            .map_err(|e| map_tikv_error_with_context(e, format!("get(key={:?})", key)))
    }

    async fn get_for_update(&mut self, key: Key) -> Result<Option<Vec<u8>>> {
        // TiKV can return a write conflict with reason "PessimisticRetry" for
        // `get_for_update` after waiting on another transaction's lock and
        // observing a newer committed version. Real clients are expected to
        // retry the lock request with a newer per-request `for_update_ts`.
        //
        // It can also surface `txn_not_found` while resolving a conflicting lock
        // (e.g. the lock owner rolled back its pessimistic lock and left no
        // commit/rollback record). Treat this as retryable too.
        //
        // In addition, `tikv-client` can surface `ResolveLockError` when it
        // exhausts its internal resolve-lock backoff while waiting on a lock.
        // Retrying (with our own bounded backoff) helps the operation succeed
        // once the lock owner commits/rolls back.
        //
        // `tikv-client` does not currently retry this automatically, so we
        // retry here to match the expected `SELECT ... FOR UPDATE` behavior.
        let context = format!("get_for_update(key={:?})", key);
        get_for_update_with_retry(&mut self.txn, key, context, 32).await
    }

    async fn key_exists(&mut self, key: Key) -> Result<bool> {
        self.txn
            .key_exists(key.clone())
            .await
            .map_err(|e| map_tikv_error_with_context(e, format!("key_exists(key={:?})", key)))
    }

    async fn batch_get(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        Ok(self
            .txn
            .batch_get(keys.clone())
            .await
            .map_err(|e| map_tikv_error_with_context(e, format!("batch_get(keys={:?})", keys)))?
            .collect())
    }

    async fn batch_get_for_update(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        Ok(self
            .txn
            .batch_get_for_update(keys.clone())
            .await
            .map_err(|e| {
                map_tikv_error_with_context(e, format!("batch_get_for_update(keys={:?})", keys))
            })?)
    }

    async fn scan(&mut self, range: BoundRange, limit: u32) -> Result<Vec<KvPair>> {
        Ok(self
            .txn
            .scan(range.clone(), limit)
            .await
            .map_err(|e| {
                map_tikv_error_with_context(e, format!("scan({:?}, limit={limit})", range))
            })?
            .collect())
    }

    async fn scan_keys(&mut self, range: BoundRange, limit: u32) -> Result<Vec<Key>> {
        Ok(self
            .txn
            .scan_keys(range.clone(), limit)
            .await
            .map_err(|e| {
                map_tikv_error_with_context(e, format!("scan_keys({:?}, limit={limit})", range))
            })?
            .collect())
    }

    async fn put(&mut self, key: Key, value: Value) -> Result<()> {
        self.txn
            .put(key.clone(), value)
            .await
            .map_err(|e| map_tikv_error_with_context(e, format!("put(key={:?})", key)))
    }

    async fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        self.txn
            .insert(key.clone(), value)
            .await
            .map_err(|e| map_tikv_error_with_context(e, format!("insert(key={:?})", key)))
    }

    async fn delete(&mut self, key: Key) -> Result<()> {
        self.txn
            .delete(key.clone())
            .await
            .map_err(|e| map_tikv_error_with_context(e, format!("delete(key={:?})", key)))
    }

    async fn batch_mutate(&mut self, mutations: Vec<Mutation>) -> Result<()> {
        let len = mutations.len();
        self.txn.batch_mutate(mutations).await.map_err(|e| {
            map_tikv_error_with_context(e, format!("batch_mutate(mutations.len()={len})"))
        })
    }

    async fn commit(&mut self) -> Result<Option<Timestamp>> {
        self.txn
            .commit()
            .await
            .map_err(|e| map_tikv_error_with_context(e, "commit".to_string()))
    }

    async fn rollback(&mut self) -> Result<()> {
        self.txn
            .rollback()
            .await
            .map_err(|e| map_tikv_error_with_context(e, "rollback".to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_for_update_with_retry_retries_resolve_lock_error() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawGetForUpdate for StubTxn {
            async fn get_for_update_raw(
                &mut self,
                _key: Key,
            ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
                self.attempts += 1;
                if self.attempts == 1 {
                    Err(tikv_client::Error::PessimisticLockError {
                        inner: Box::new(tikv_client::Error::ResolveLockError(Vec::new())),
                        success_keys: Vec::new(),
                    })
                } else {
                    Ok(Some(b"v".to_vec()))
                }
            }
        }

        let key: Key = b"k".to_vec().into();
        let context = format!("get_for_update(key={:?})", key);
        let mut txn = StubTxn { attempts: 0 };
        let res = get_for_update_with_retry(&mut txn, key, context, 3)
            .await
            .unwrap();

        assert_eq!(txn.attempts, 2);
        assert_eq!(res, Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn get_for_update_with_retry_stops_after_exhausting_retries() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawGetForUpdate for StubTxn {
            async fn get_for_update_raw(
                &mut self,
                _key: Key,
            ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
                self.attempts += 1;
                Err(tikv_client::Error::PessimisticLockError {
                    inner: Box::new(tikv_client::Error::ResolveLockError(Vec::new())),
                    success_keys: Vec::new(),
                })
            }
        }

        let key: Key = b"k".to_vec().into();
        let context = format!("get_for_update(key={:?})", key);
        let mut txn = StubTxn { attempts: 0 };
        let err = get_for_update_with_retry(&mut txn, key, context, 2)
            .await
            .unwrap_err();

        assert_eq!(txn.attempts, 2);
        assert!(is_resolve_lock_error(&err));
    }
}
