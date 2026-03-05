// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use async_trait::async_trait;
use tikv_client::{
    BoundRange, Key, KvPair, Snapshot, Timestamp, Transaction, TransactionClient,
    TransactionOptions, Value, transaction::Mutation,
};

use crate::{
    metrics,
    store_error::{
        Result, is_pessimistic_retry_error, is_resolve_lock_error, map_tikv_error_with_context,
    },
};

const RPC_RESULT_OK: &str = "ok";
const RPC_RESULT_ERR: &str = "err";

/// Aggregated tikv-client RPC stats collected within a
/// [`with_tikv_client_rpc_stats`] scope.
#[derive(Clone, Copy, Debug, Default)]
pub struct TikvClientRpcStats {
    /// Total number of tikv-client calls observed within the scope.
    pub rpc_count: u64,
    /// Total time spent in tikv-client calls observed within the scope, in
    /// microseconds.
    pub rpc_micros: u64,
}

#[derive(Debug, Default)]
struct TikvClientRpcStatsCollector {
    rpc_count: AtomicU64,
    rpc_micros: AtomicU64,
}

impl TikvClientRpcStatsCollector {
    fn observe(&self, duration: Duration) {
        saturating_fetch_add(&self.rpc_count, 1);
        saturating_fetch_add(&self.rpc_micros, duration_to_micros_u64(duration));
    }

    fn snapshot(&self) -> TikvClientRpcStats {
        TikvClientRpcStats {
            rpc_count: self.rpc_count.load(Ordering::Relaxed),
            rpc_micros: self.rpc_micros.load(Ordering::Relaxed),
        }
    }
}

fn saturating_fetch_add(cell: &AtomicU64, delta: u64) {
    let mut prev = cell.load(Ordering::Relaxed);
    loop {
        let next = prev.saturating_add(delta);
        match cell.compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return,
            Err(current) => prev = current,
        }
    }
}

fn duration_to_micros_u64(duration: Duration) -> u64 {
    let micros = duration.as_micros();
    if micros >= u64::MAX as u128 {
        u64::MAX
    } else {
        micros as u64
    }
}

tokio::task_local! {
    static TIKV_CLIENT_RPC_STATS: Arc<TikvClientRpcStatsCollector>;
}

/// Runs `f` within a task-local scope that collects aggregated tikv-client RPC
/// count and total duration.
pub async fn with_tikv_client_rpc_stats<F, Fut, T>(f: F) -> (T, TikvClientRpcStats)
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = T>,
{
    let collector = Arc::new(TikvClientRpcStatsCollector::default());
    let out = TIKV_CLIENT_RPC_STATS.scope(collector.clone(), f()).await;
    (out, collector.snapshot())
}

/// Observes a single external tikv-client RPC duration for the active
/// [`with_tikv_client_rpc_stats`] scope (if any).
///
/// This is intended for tikv-client calls that bypass `spfresh`'s
/// [`KvTxnClientTrait`] wrappers.
pub fn observe_tikv_client_rpc_for_stats(duration: Duration) {
    let _ = TIKV_CLIENT_RPC_STATS.try_with(|collector| {
        collector.observe(duration);
    });
}

fn observe_tikv_client_rpc(op: &'static str, started_at: Instant, result: &'static str) {
    let duration = started_at.elapsed();
    metrics::SPFRESH_TIKV_CLIENT_RPC_TOTAL
        .with_label_values(&[op, result])
        .inc();
    metrics::SPFRESH_TIKV_CLIENT_RPC_DURATION_SECONDS
        .with_label_values(&[op])
        .observe(duration.as_secs_f64());
    observe_tikv_client_rpc_for_stats(duration);
}

#[async_trait]
trait RawForUpdate {
    async fn get_for_update_raw(
        &mut self,
        _key: Key,
    ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
        Err(tikv_client::Error::Unimplemented)
    }

    async fn batch_get_for_update_raw(
        &mut self,
        _keys: Vec<Key>,
    ) -> std::result::Result<Vec<KvPair>, tikv_client::Error> {
        Err(tikv_client::Error::Unimplemented)
    }
}

#[async_trait]
impl RawForUpdate for Transaction {
    async fn get_for_update_raw(
        &mut self,
        key: Key,
    ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
        self.get_for_update(key).await
    }

    async fn batch_get_for_update_raw(
        &mut self,
        keys: Vec<Key>,
    ) -> std::result::Result<Vec<KvPair>, tikv_client::Error> {
        self.batch_get_for_update(keys).await
    }
}

type ForUpdateFuture<'a, T> = std::pin::Pin<
    Box<dyn std::future::Future<Output = std::result::Result<T, tikv_client::Error>> + Send + 'a>,
>;

async fn for_update_with_retry<T, R, Op, ContextFn>(
    txn: &mut T,
    context_fn: ContextFn,
    max_retries: usize,
    mut op: Op,
) -> Result<R>
where
    for<'a> Op: FnMut(&'a mut T) -> ForUpdateFuture<'a, R>,
    ContextFn: FnOnce() -> String,
{
    use std::time::Duration;

    const RESOLVE_LOCK_INITIAL_BACKOFF: Duration = Duration::from_millis(5);
    const RESOLVE_LOCK_MAX_BACKOFF: Duration = Duration::from_millis(200);

    let mut context: Option<String> = None;
    let mut context_fn = Some(context_fn);
    let mut remaining = max_retries;
    let mut resolve_lock_backoff = RESOLVE_LOCK_INITIAL_BACKOFF;
    loop {
        match op(txn).await {
            Ok(v) => return Ok(v),
            Err(e) => {
                if context.is_none() {
                    let make_context = context_fn
                        .take()
                        .expect("context_fn must be available on first error");
                    context = Some(make_context());
                }
                let context = context
                    .as_ref()
                    .expect("context must be populated on error");
                let err = map_tikv_error_with_context(e, context.clone());
                if is_pessimistic_retry_error(&err) {
                    remaining = remaining.saturating_sub(1);
                    if remaining == 0 {
                        return Err(err);
                    }
                    // Avoid tight-looping under persistent contention.
                    tokio::task::yield_now().await;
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

async fn get_for_update_with_retry<T: RawForUpdate + Send>(
    txn: &mut T,
    key: &Key,
    context_fn: impl FnOnce() -> String,
    max_retries: usize,
) -> Result<Option<Vec<u8>>> {
    for_update_with_retry(txn, context_fn, max_retries, |txn| {
        txn.get_for_update_raw(key.clone())
    })
    .await
}

async fn batch_get_for_update_with_retry<T: RawForUpdate + Send>(
    txn: &mut T,
    keys: &[Key],
    context_fn: impl FnOnce() -> String,
    max_retries: usize,
) -> Result<Vec<KvPair>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    for_update_with_retry(txn, context_fn, max_retries, |txn| {
        txn.batch_get_for_update_raw(keys.to_vec())
    })
    .await
}

#[async_trait]
/// Abstraction over a TiKV client capable of starting transactions.
pub trait KvTxnClientTrait: Send + Sync {
    /// Returns a fresh timestamp from TiKV/PD.
    async fn current_timestamp(&self) -> Result<Timestamp>;
    /// Begins a new transaction.
    async fn begin_txn(&self) -> Result<Box<dyn KvClientTxnTrait + Send>>;
    /// Begins a read-only snapshot transaction at `timestamp`.
    async fn begin_snapshot(
        &self,
        timestamp: Timestamp,
    ) -> Result<Box<dyn KvClientTxnTrait + Send>>;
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
    async fn current_timestamp(&self) -> Result<Timestamp> {
        const OP: &str = "client_current_timestamp";
        let start = Instant::now();
        let res = self.client.current_timestamp().await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, "current_timestamp".to_string()))
    }

    async fn begin_txn(&self) -> Result<Box<dyn KvClientTxnTrait + Send>> {
        const OP: &str = "client_begin_pessimistic";
        let start = Instant::now();
        let res = self.client.begin_pessimistic().await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        let txn =
            res.map_err(|e| map_tikv_error_with_context(e, "begin_pessimistic".to_string()))?;
        let kv_txn = KvClientTxn { txn };
        Ok(Box::new(kv_txn))
    }

    async fn begin_snapshot(
        &self,
        timestamp: Timestamp,
    ) -> Result<Box<dyn KvClientTxnTrait + Send>> {
        let snapshot = self
            .client
            .snapshot(timestamp.clone(), TransactionOptions::new_pessimistic());
        Ok(Box::new(KvClientSnapshotTxn {
            snapshot,
            read_ts: timestamp,
        }))
    }

    async fn unsafe_destroy_range(&self, start_key: Key, end_key: Key) -> Result<()> {
        const OP: &str = "client_unsafe_destroy_range";
        let start = Instant::now();
        let res = self
            .client
            .unsafe_destroy_range(start_key.clone()..end_key.clone())
            .await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| {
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
    /// Returns the transaction's start timestamp.
    ///
    /// For read-write transactions this is the TiKV transaction start
    /// timestamp. For snapshot transactions this is the snapshot read
    /// timestamp.
    fn start_timestamp(&self) -> Timestamp;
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

/// A read-only [`KvClientTxnTrait`] implementation backed by a TiKV
/// [`Snapshot`].
pub struct KvClientSnapshotTxn {
    /// Underlying TiKV snapshot handle.
    pub snapshot: Snapshot,
    read_ts: Timestamp,
}

fn unsupported_in_snapshot(operation: &str) -> crate::store_error::Error {
    map_tikv_error_with_context(
        tikv_client::Error::Unimplemented,
        format!("{operation} is not supported in snapshot transaction"),
    )
}

#[async_trait]
impl KvClientTxnTrait for KvClientTxn {
    fn start_timestamp(&self) -> Timestamp {
        self.txn.start_timestamp()
    }

    async fn get(&mut self, key: Key) -> Result<Option<Vec<u8>>> {
        const OP: &str = "txn_get";
        let start = Instant::now();
        let res = self.txn.get(key.clone()).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, format!("get(key={:?})", key)))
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
        const OP: &str = "txn_get_for_update";
        let start = Instant::now();
        let res = get_for_update_with_retry(
            &mut self.txn,
            &key,
            || format!("get_for_update(key={:?})", key),
            32,
        )
        .await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res
    }

    async fn key_exists(&mut self, key: Key) -> Result<bool> {
        const OP: &str = "txn_key_exists";
        let start = Instant::now();
        let res = self.txn.key_exists(key.clone()).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, format!("key_exists(key={:?})", key)))
    }

    async fn batch_get(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        const OP: &str = "txn_batch_get";
        let start = Instant::now();
        let res = self.txn.batch_get(keys.clone()).await;
        let res = res.map(|pairs| pairs.collect::<Vec<_>>());
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        Ok(res.map_err(|e| map_tikv_error_with_context(e, format!("batch_get(keys={:?})", keys)))?)
    }

    async fn batch_get_for_update(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        // See the comment in `get_for_update`: TiKV can return "PessimisticRetry"
        // write conflicts or `txn_not_found` during pessimistic locking, which
        // callers are expected to retry with a newer per-request `for_update_ts`.
        // `tikv-client` does not currently retry these for `batch_get_for_update`,
        // so we handle them here.
        const OP: &str = "txn_batch_get_for_update";
        let start = Instant::now();
        let res = batch_get_for_update_with_retry(
            &mut self.txn,
            &keys,
            || format!("batch_get_for_update(keys={:?})", keys),
            32,
        )
        .await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res
    }

    async fn scan(&mut self, range: BoundRange, limit: u32) -> Result<Vec<KvPair>> {
        const OP: &str = "txn_scan";
        let start = Instant::now();
        let res = self.txn.scan(range.clone(), limit).await;
        let res = res.map(|pairs| pairs.collect::<Vec<_>>());
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        Ok(res.map_err(|e| {
            map_tikv_error_with_context(e, format!("scan({:?}, limit={limit})", range))
        })?)
    }

    async fn scan_keys(&mut self, range: BoundRange, limit: u32) -> Result<Vec<Key>> {
        const OP: &str = "txn_scan_keys";
        let start = Instant::now();
        let res = self.txn.scan_keys(range.clone(), limit).await;
        let res = res.map(|keys| keys.collect::<Vec<_>>());
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        Ok(res.map_err(|e| {
            map_tikv_error_with_context(e, format!("scan_keys({:?}, limit={limit})", range))
        })?)
    }

    async fn put(&mut self, key: Key, value: Value) -> Result<()> {
        const OP: &str = "txn_put";
        let start = Instant::now();
        let res = self.txn.put(key.clone(), value).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, format!("put(key={:?})", key)))
    }

    async fn insert(&mut self, key: Key, value: Value) -> Result<()> {
        const OP: &str = "txn_insert";
        let start = Instant::now();
        let res = self.txn.insert(key.clone(), value).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, format!("insert(key={:?})", key)))
    }

    async fn delete(&mut self, key: Key) -> Result<()> {
        const OP: &str = "txn_delete";
        let start = Instant::now();
        let res = self.txn.delete(key.clone()).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, format!("delete(key={:?})", key)))
    }

    async fn batch_mutate(&mut self, mutations: Vec<Mutation>) -> Result<()> {
        const OP: &str = "txn_batch_mutate";
        let len = mutations.len();
        let start = Instant::now();
        let res = self.txn.batch_mutate(mutations).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| {
            map_tikv_error_with_context(e, format!("batch_mutate(mutations.len()={len})"))
        })
    }

    async fn commit(&mut self) -> Result<Option<Timestamp>> {
        const OP: &str = "txn_commit";
        let start = Instant::now();
        let res = self.txn.commit().await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, "commit".to_string()))
    }

    async fn rollback(&mut self) -> Result<()> {
        const OP: &str = "txn_rollback";
        let start = Instant::now();
        let res = self.txn.rollback().await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, "rollback".to_string()))
    }
}

#[async_trait]
impl KvClientTxnTrait for KvClientSnapshotTxn {
    fn start_timestamp(&self) -> Timestamp {
        self.read_ts.clone()
    }

    async fn get(&mut self, key: Key) -> Result<Option<Vec<u8>>> {
        const OP: &str = "snapshot_get";
        let start = Instant::now();
        let res = self.snapshot.get(key.clone()).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| map_tikv_error_with_context(e, format!("snapshot.get(key={:?})", key)))
    }

    async fn get_for_update(&mut self, _key: Key) -> Result<Option<Vec<u8>>> {
        Err(unsupported_in_snapshot("get_for_update"))
    }

    async fn key_exists(&mut self, key: Key) -> Result<bool> {
        const OP: &str = "snapshot_key_exists";
        let start = Instant::now();
        let res = self.snapshot.key_exists(key.clone()).await;
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        res.map_err(|e| {
            map_tikv_error_with_context(e, format!("snapshot.key_exists(key={:?})", key))
        })
    }

    async fn batch_get(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        const OP: &str = "snapshot_batch_get";
        let start = Instant::now();
        let res = self.snapshot.batch_get(keys.clone()).await;
        let res = res.map(|pairs| pairs.collect::<Vec<_>>());
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        Ok(res.map_err(|e| {
            map_tikv_error_with_context(e, format!("snapshot.batch_get(keys={:?})", keys))
        })?)
    }

    async fn batch_get_for_update(&mut self, _keys: Vec<Key>) -> Result<Vec<KvPair>> {
        Err(unsupported_in_snapshot("batch_get_for_update"))
    }

    async fn scan(&mut self, range: BoundRange, limit: u32) -> Result<Vec<KvPair>> {
        const OP: &str = "snapshot_scan";
        let start = Instant::now();
        let res = self.snapshot.scan(range.clone(), limit).await;
        let res = res.map(|pairs| pairs.collect::<Vec<_>>());
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        Ok(res.map_err(|e| {
            map_tikv_error_with_context(e, format!("snapshot.scan({:?}, limit={limit})", range))
        })?)
    }

    async fn scan_keys(&mut self, range: BoundRange, limit: u32) -> Result<Vec<Key>> {
        const OP: &str = "snapshot_scan_keys";
        let start = Instant::now();
        let res = self.snapshot.scan_keys(range.clone(), limit).await;
        let res = res.map(|keys| keys.collect::<Vec<_>>());
        let result = if res.is_ok() {
            RPC_RESULT_OK
        } else {
            RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP, start, result);
        Ok(res.map_err(|e| {
            map_tikv_error_with_context(
                e,
                format!("snapshot.scan_keys({:?}, limit={limit})", range),
            )
        })?)
    }

    async fn put(&mut self, _key: Key, _value: Value) -> Result<()> {
        Err(unsupported_in_snapshot("put"))
    }

    async fn insert(&mut self, _key: Key, _value: Value) -> Result<()> {
        Err(unsupported_in_snapshot("insert"))
    }

    async fn delete(&mut self, _key: Key) -> Result<()> {
        Err(unsupported_in_snapshot("delete"))
    }

    async fn batch_mutate(&mut self, _mutations: Vec<Mutation>) -> Result<()> {
        Err(unsupported_in_snapshot("batch_mutate"))
    }

    async fn commit(&mut self) -> Result<Option<Timestamp>> {
        Ok(None)
    }

    async fn rollback(&mut self) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn for_update_with_retry_does_not_build_context_on_success() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct StubTxn;

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn get_for_update_raw(
                &mut self,
                _key: Key,
            ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
                Ok(Some(b"v".to_vec()))
            }
        }

        let key: Key = b"k".to_vec().into();
        let context_built = Arc::new(AtomicBool::new(false));
        let context_built_clone = context_built.clone();

        let mut txn = StubTxn;
        let res = get_for_update_with_retry(
            &mut txn,
            &key,
            || {
                context_built_clone.store(true, Ordering::Relaxed);
                "context".to_string()
            },
            3,
        )
        .await
        .unwrap();

        assert_eq!(res, Some(b"v".to_vec()));
        assert!(
            !context_built.load(Ordering::Relaxed),
            "context closure should not run on the success path"
        );
    }

    #[tokio::test]
    async fn get_for_update_with_retry_retries_resolve_lock_error() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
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
        let mut txn = StubTxn { attempts: 0 };
        let res = get_for_update_with_retry(
            &mut txn,
            &key,
            || format!("get_for_update(key={:?})", key),
            3,
        )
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
        impl RawForUpdate for StubTxn {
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
        let mut txn = StubTxn { attempts: 0 };
        let err = get_for_update_with_retry(
            &mut txn,
            &key,
            || format!("get_for_update(key={:?})", key),
            2,
        )
        .await
        .unwrap_err();

        assert_eq!(txn.attempts, 2);
        assert!(is_resolve_lock_error(&err));
    }

    #[tokio::test]
    async fn get_for_update_with_retry_retries_pessimistic_retry_conflict() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn get_for_update_raw(
                &mut self,
                _key: Key,
            ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
                self.attempts += 1;
                if self.attempts == 1 {
                    let mut key_err = tikv_client::ProtoKeyError::default();
                    let conflict = key_err.conflict.get_or_insert(Default::default());
                    // TiKV protobuf enum `WriteConflict::Reason::PessimisticRetry` = 2.
                    conflict.reason = 2;
                    Err(tikv_client::Error::KeyError(Box::new(key_err)))
                } else {
                    Ok(Some(b"v".to_vec()))
                }
            }
        }

        let key: Key = b"k".to_vec().into();
        let mut txn = StubTxn { attempts: 0 };
        let res = get_for_update_with_retry(
            &mut txn,
            &key,
            || format!("get_for_update(key={:?})", key),
            3,
        )
        .await
        .unwrap();

        assert_eq!(txn.attempts, 2);
        assert_eq!(res, Some(b"v".to_vec()));
    }

    #[tokio::test]
    async fn get_for_update_with_retry_does_not_retry_non_pessimistic_retry_conflict() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn get_for_update_raw(
                &mut self,
                _key: Key,
            ) -> std::result::Result<Option<Vec<u8>>, tikv_client::Error> {
                self.attempts += 1;
                let mut key_err = tikv_client::ProtoKeyError::default();
                let conflict = key_err.conflict.get_or_insert(Default::default());
                // TiKV protobuf enum `WriteConflict::Reason::Optimistic` = 1.
                conflict.reason = 1;
                Err(tikv_client::Error::KeyError(Box::new(key_err)))
            }
        }

        let key: Key = b"k".to_vec().into();
        let mut txn = StubTxn { attempts: 0 };
        let err = get_for_update_with_retry(
            &mut txn,
            &key,
            || format!("get_for_update(key={:?})", key),
            3,
        )
        .await
        .unwrap_err();

        assert_eq!(txn.attempts, 1);
        assert!(!is_pessimistic_retry_error(&err));
    }

    #[tokio::test]
    async fn batch_get_for_update_with_retry_retries_pessimistic_retry_error() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn batch_get_for_update_raw(
                &mut self,
                keys: Vec<Key>,
            ) -> std::result::Result<Vec<KvPair>, tikv_client::Error> {
                self.attempts += 1;
                if self.attempts == 1 {
                    let mut key_err = tikv_client::ProtoKeyError::default();
                    let txn_not_found = key_err.txn_not_found.get_or_insert(Default::default());
                    txn_not_found.start_ts = 42;
                    txn_not_found.primary_key = b"p".to_vec();
                    let inner =
                        tikv_client::Error::MultipleKeyErrors(vec![tikv_client::Error::KeyError(
                            Box::new(key_err),
                        )]);
                    return Err(tikv_client::Error::PessimisticLockError {
                        inner: Box::new(inner),
                        success_keys: Vec::new(),
                    });
                }

                let key = keys.into_iter().next().unwrap();
                Ok(vec![KvPair(key, b"v".to_vec())])
            }
        }

        let key: Key = b"k".to_vec().into();
        let keys = vec![key.clone()];
        let mut txn = StubTxn { attempts: 0 };
        let res = batch_get_for_update_with_retry(
            &mut txn,
            &keys,
            || format!("batch_get_for_update(keys={:?})", keys),
            3,
        )
        .await
        .unwrap();

        assert_eq!(txn.attempts, 2);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].0, key);
        assert_eq!(res[0].1, b"v".to_vec());
    }

    #[tokio::test]
    async fn batch_get_for_update_with_retry_retries_resolve_lock_error() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn batch_get_for_update_raw(
                &mut self,
                keys: Vec<Key>,
            ) -> std::result::Result<Vec<KvPair>, tikv_client::Error> {
                self.attempts += 1;
                if self.attempts == 1 {
                    return Err(tikv_client::Error::PessimisticLockError {
                        inner: Box::new(tikv_client::Error::ResolveLockError(Vec::new())),
                        success_keys: Vec::new(),
                    });
                }
                let key = keys.into_iter().next().unwrap();
                Ok(vec![KvPair(key, b"v".to_vec())])
            }
        }

        let key: Key = b"k".to_vec().into();
        let keys = vec![key.clone()];
        let mut txn = StubTxn { attempts: 0 };
        let res = batch_get_for_update_with_retry(
            &mut txn,
            &keys,
            || format!("batch_get_for_update(keys={:?})", keys),
            3,
        )
        .await
        .unwrap();

        assert_eq!(txn.attempts, 2);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].0, key);
        assert_eq!(res[0].1, b"v".to_vec());
    }

    #[tokio::test]
    async fn batch_get_for_update_with_retry_retries_deadlock_error() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn batch_get_for_update_raw(
                &mut self,
                keys: Vec<Key>,
            ) -> std::result::Result<Vec<KvPair>, tikv_client::Error> {
                self.attempts += 1;
                if self.attempts == 1 {
                    let mut key_err = tikv_client::ProtoKeyError::default();
                    let _ = key_err.deadlock.get_or_insert(Default::default());
                    return Err(tikv_client::Error::MultipleKeyErrors(vec![
                        tikv_client::Error::KeyError(Box::new(key_err)),
                    ]));
                }

                let key = keys.into_iter().next().unwrap();
                Ok(vec![KvPair(key, b"v".to_vec())])
            }
        }

        let key: Key = b"k".to_vec().into();
        let keys = vec![key.clone()];
        let mut txn = StubTxn { attempts: 0 };
        let res = batch_get_for_update_with_retry(
            &mut txn,
            &keys,
            || format!("batch_get_for_update(keys={:?})", keys),
            3,
        )
        .await
        .unwrap();

        assert_eq!(txn.attempts, 2);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].0, key);
        assert_eq!(res[0].1, b"v".to_vec());
    }

    #[tokio::test]
    async fn batch_get_for_update_with_retry_stops_after_exhausting_retries() {
        struct StubTxn {
            attempts: usize,
        }

        #[async_trait]
        impl RawForUpdate for StubTxn {
            async fn batch_get_for_update_raw(
                &mut self,
                _keys: Vec<Key>,
            ) -> std::result::Result<Vec<KvPair>, tikv_client::Error> {
                self.attempts += 1;
                Err(tikv_client::Error::PessimisticLockError {
                    inner: Box::new(tikv_client::Error::ResolveLockError(Vec::new())),
                    success_keys: Vec::new(),
                })
            }
        }

        let keys: Vec<Key> = vec![b"k".to_vec().into()];
        let mut txn = StubTxn { attempts: 0 };
        let err = batch_get_for_update_with_retry(
            &mut txn,
            &keys,
            || format!("batch_get_for_update(keys={:?})", keys),
            2,
        )
        .await
        .unwrap_err();

        assert_eq!(txn.attempts, 2);
        assert!(is_resolve_lock_error(&err));
    }
}
