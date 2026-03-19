// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Process-local manager for SPFresh index instances.
//!
//! SPFresh [`crate::index::Index`] and [`crate::store::Store`] implementations
//! are designed to have a single in-process instance per logical vector index.
//! `IndexManager` enforces that invariant and keeps track of the per-node state
//! (loaded/unloaded) for each active index.

use std::{fmt, sync::Arc, time::Instant};

use anyhow::Context;
use dashmap::DashMap;
use tikv_client::TransactionClient;
use tokio::sync::{Notify, RwLock};

use crate::{
    DistanceMetric, PartitionCacheConfig,
    index::{Index, IndexOptions},
    kv_txn_client::{KvTxnClient, KvTxnClientTrait},
    kvstore::KvStore,
    metrics,
    partition_cache::PartitionCache,
};

/// Identifies a vector index in TiKV.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IndexKey {
    /// TiKV keyspace ID that owns this index.
    pub keyspace_id: u32,
    /// Table ID that owns this index.
    pub table_id: i64,
    /// Index ID within the table.
    pub index_id: i64,
}

/// An active (loaded) index instance on this node.
#[derive(Clone)]
pub struct ActiveIndex {
    /// Backing store used by the index.
    pub kv_store: Arc<KvStore>,
    /// In-process SPFresh index handle.
    pub index: Arc<Index>,
}

/// Parameters used to (lazily) initialize an index.
#[derive(Clone, Debug)]
pub struct IndexInitConfig {
    /// Vector dimension.
    pub dims: usize,
    /// Distance metric used by this index.
    pub distance_metric: DistanceMetric,
    /// Per-index seed used for randomized transforms and clustering.
    pub seed: u64,
    /// Base table vector column id (used for exact vector lookups).
    pub vector_column_id: i64,
    /// Tunable options that affect search/write behavior.
    pub options: IndexOptions,
    /// Raw configuration value stored in TiKV under the index's metadata key.
    pub index_config_value: Vec<u8>,
}

/// Errors returned by [`IndexManager`] operations.
#[derive(Debug)]
pub enum IndexManagerError {
    /// Input argument is invalid.
    InvalidArgument(String),
    /// The index does not exist in TiKV (e.g. config key missing).
    IndexNotFound,
    /// The stored index config does not match the expected config.
    ConfigMismatch,
    /// Any other error (e.g. TiKV client error or internal failure).
    Other(anyhow::Error),
}

impl fmt::Display for IndexManagerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexManagerError::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            IndexManagerError::IndexNotFound => write!(f, "index not found"),
            IndexManagerError::ConfigMismatch => write!(f, "index config mismatch"),
            IndexManagerError::Other(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for IndexManagerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            IndexManagerError::Other(err) => Some(err.as_ref()),
            _ => None,
        }
    }
}

/// Factory used by [`IndexManager`] to create TiKV transaction clients for new
/// [`KvStore`] instances.
pub trait KvTxnClientFactory: Send + Sync {
    /// Creates a new transaction client handle.
    fn new_client(&self) -> Box<dyn KvTxnClientTrait>;
}

struct TikvTxnClientFactory {
    client: TransactionClient,
}

impl KvTxnClientFactory for TikvTxnClientFactory {
    fn new_client(&self) -> Box<dyn KvTxnClientTrait> {
        Box::new(KvTxnClient::new(self.client.clone()))
    }
}

#[derive(Default)]
struct IndexSlot {
    state: IndexSlotState,
}

enum IndexSlotState {
    Empty,
    Loading {
        index_config_value: Vec<u8>,
        notify: Arc<Notify>,
    },
    Loaded {
        index_config_value: Vec<u8>,
        loaded: Arc<ActiveIndex>,
    },
}

impl Default for IndexSlotState {
    fn default() -> Self {
        Self::Empty
    }
}

/// Best-effort cleanup guard for `IndexSlotState::Loading`.
///
/// `IndexManager` deliberately avoids holding an async lock across `.await`
/// while loading an index. That makes it possible for the initiating future
/// to be cancelled (or unwind) after setting the slot state to `Loading` but
/// before it can transition the slot to `Loaded`/`Empty` and wake waiters.
///
/// When dropped while armed, this guard schedules an async task that:
/// - resets the slot back to `Empty` if it is still `Loading` for the same
///   [`Notify`] instance, and
/// - calls `notify_waiters` to unblock tasks waiting on that notification.
struct LoadingCleanup {
    armed: bool,
    slot: Arc<RwLock<IndexSlot>>,
    notify: Arc<Notify>,
}

impl LoadingCleanup {
    fn new(slot: Arc<RwLock<IndexSlot>>, notify: Arc<Notify>) -> Self {
        Self {
            armed: true,
            slot,
            notify,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for LoadingCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }

        let slot = self.slot.clone();
        let notify = self.notify.clone();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            // Best-effort fallback: if there is no runtime on this thread, we
            // cannot acquire the async lock. Notify anyway to avoid leaving
            // waiters parked when a runtime still exists elsewhere.
            notify.notify_waiters();
            return;
        };

        handle.spawn(async move {
            let mut guard = slot.write().await;
            if let IndexSlotState::Loading {
                notify: current_notify,
                ..
            } = &guard.state
            {
                if Arc::ptr_eq(current_notify, &notify) {
                    guard.state = IndexSlotState::Empty;
                }
            }
            drop(guard);

            // Always notify: callers may have observed `Loading` before the
            // cancellation/unwind and are now awaiting this notify instance.
            notify.notify_waiters();
        });
    }
}

struct IndexManagerInner {
    txn_client_factory: Arc<dyn KvTxnClientFactory>,
    partition_cache: Arc<PartitionCache>,
    slots: DashMap<IndexKey, Arc<RwLock<IndexSlot>>>,
}

/// A process-local cache for per-index [`ActiveIndex`] handles.
///
/// The manager ensures there is only one [`crate::index::Index`] and one
/// [`crate::kvstore::KvStore`] instance per [`IndexKey`] in the process.
#[derive(Clone)]
pub struct IndexManager {
    inner: Arc<IndexManagerInner>,
}

impl IndexManager {
    /// Creates a new index manager backed by a transaction client factory and
    /// a shared process-local [`PartitionCache`].
    pub fn new(
        txn_client_factory: Arc<dyn KvTxnClientFactory>,
        partition_cache: PartitionCacheConfig,
    ) -> Self {
        Self {
            inner: Arc::new(IndexManagerInner {
                txn_client_factory,
                partition_cache: Arc::new(PartitionCache::new(partition_cache)),
                slots: DashMap::default(),
            }),
        }
    }

    /// Creates an index manager backed by a `tikv-client`
    /// [`TransactionClient`] and a shared process-local partition cache.
    pub fn new_tikv(txn_client: TransactionClient, partition_cache: PartitionCacheConfig) -> Self {
        Self::new(
            Arc::new(TikvTxnClientFactory { client: txn_client }),
            partition_cache,
        )
    }

    /// Returns the active index for `key`, initializing it if needed.
    ///
    /// If the index is already loaded in memory, `init.index_config_value` is
    /// compared against the cached value and
    /// [`IndexManagerError::ConfigMismatch`] is returned on mismatch.
    ///
    /// If the index is not loaded, the store config is validated (or
    /// initialized) against `init.index_config_value` before the index is
    /// created.
    pub async fn get_or_init(
        &self,
        key: IndexKey,
        init: IndexInitConfig,
    ) -> Result<Arc<ActiveIndex>, IndexManagerError> {
        self.get_or_load_impl("get_or_init", key, init, LoadMode::Init)
            .await
    }

    /// Returns the active index for `key`, loading it in **read-only** mode if
    /// needed.
    ///
    /// Compared to [`Self::get_or_init`], this method will not create missing
    /// metadata keys as a side effect. In particular:
    /// - `KvStore` is opened with [`KvStore::open_existing`] (no sentinel
    ///   writes).
    /// - The index config is validated but **never initialized**; missing
    ///   config returns [`IndexManagerError::IndexNotFound`].
    pub async fn get_or_load(
        &self,
        key: IndexKey,
        init: IndexInitConfig,
    ) -> Result<Arc<ActiveIndex>, IndexManagerError> {
        self.get_or_load_impl("get_or_load", key, init, LoadMode::OpenExisting)
            .await
    }

    /// Returns the in-process loaded index handle for `key`, if present.
    ///
    /// This is a read-only fast path: it never performs TiKV I/O and never
    /// initializes missing metadata. Callers that require strict config
    /// validation should use [`Self::get_or_load`] (or [`Self::get_or_init`])
    /// instead.
    pub async fn get_loaded(&self, key: IndexKey) -> Option<Arc<ActiveIndex>> {
        const OP: &str = "get_loaded";
        let slot = match self.inner.slots.get(&key) {
            Some(slot) => slot.clone(),
            None => {
                metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                    .with_label_values(&[OP, "miss"])
                    .inc();
                return None;
            }
        };

        let guard = slot.read().await;
        let loaded = match &guard.state {
            IndexSlotState::Loaded { loaded, .. } => Some(loaded.clone()),
            _ => None,
        };
        drop(guard);
        let result = if loaded.is_some() { "hit" } else { "miss" };
        metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
            .with_label_values(&[OP, result])
            .inc();
        loaded
    }

    /// Returns the cached raw index-config value for `key`, if this process
    /// has already loaded/initialized the index.
    pub async fn get_index_config_value(&self, key: IndexKey) -> Option<Vec<u8>> {
        const OP: &str = "get_index_config_value";
        let slot = match self.inner.slots.get(&key) {
            Some(slot) => slot.clone(),
            None => {
                metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                    .with_label_values(&[OP, "miss"])
                    .inc();
                return None;
            }
        };
        let guard = slot.read().await;
        let value = match &guard.state {
            IndexSlotState::Loaded {
                index_config_value, ..
            } => Some(index_config_value.clone()),
            _ => None,
        };
        drop(guard);
        let result = if value.is_some() { "hit" } else { "miss" };
        metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
            .with_label_values(&[OP, result])
            .inc();
        value
    }
}

fn index_manager_result_label(res: &Result<Arc<ActiveIndex>, IndexManagerError>) -> &'static str {
    match res {
        Ok(_) => "load_ok",
        Err(IndexManagerError::InvalidArgument(_)) => "invalid_arg",
        Err(IndexManagerError::IndexNotFound) => "not_found",
        Err(IndexManagerError::ConfigMismatch) => "config_mismatch",
        Err(IndexManagerError::Other(_)) => "err",
    }
}

/// Load mode for [`IndexManager::get_or_load_impl`].
enum LoadMode {
    /// Create the index if it doesn't exist (initialization mode).
    Init,
    /// Only open an existing index (read-only mode).
    OpenExisting,
}

impl IndexManager {
    /// Shared implementation for `get_or_init` and `get_or_load`.
    async fn get_or_load_impl(
        &self,
        op: &'static str,
        key: IndexKey,
        init: IndexInitConfig,
        mode: LoadMode,
    ) -> Result<Arc<ActiveIndex>, IndexManagerError> {
        if init.dims == 0 {
            metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                .with_label_values(&[op, "invalid_arg"])
                .inc();
            return Err(IndexManagerError::InvalidArgument(
                "dims must be > 0".to_string(),
            ));
        }

        let IndexInitConfig {
            dims,
            distance_metric,
            seed,
            vector_column_id,
            options,
            index_config_value,
        } = init;

        let slot = self
            .inner
            .slots
            .entry(key)
            .or_insert_with(|| Arc::new(RwLock::new(IndexSlot::default())))
            .clone();

        loop {
            let mut guard = slot.write().await;
            match &guard.state {
                IndexSlotState::Loaded {
                    index_config_value: loaded_config,
                    loaded,
                } => {
                    if loaded_config.as_slice() != index_config_value.as_slice() {
                        drop(guard);
                        metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                            .with_label_values(&[op, "config_mismatch"])
                            .inc();
                        return Err(IndexManagerError::ConfigMismatch);
                    }
                    let loaded = loaded.clone();
                    drop(guard);
                    metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                        .with_label_values(&[op, "hit"])
                        .inc();
                    return Ok(loaded);
                }
                IndexSlotState::Loading { notify, .. } => {
                    // A different caller may be loading with stale or otherwise
                    // invalid config and eventually fail. Wait for the loading
                    // attempt to reach a terminal state, then re-check against
                    // the authoritative slot state in the next loop iteration.
                    let notify = notify.clone();
                    let notified = notify.notified();
                    drop(guard);
                    notified.await;
                    continue;
                }
                IndexSlotState::Empty => {}
            }

            // Install a loading marker and perform the actual load without
            // holding the slot lock. This avoids blocking concurrent
            // get_loaded/get_index_config_value calls on slow `Index::new`.
            let notify = Arc::new(Notify::new());
            let mut cleanup = LoadingCleanup::new(slot.clone(), notify.clone());
            guard.state = IndexSlotState::Loading {
                index_config_value: index_config_value.clone(),
                notify: notify.clone(),
            };
            drop(guard);

            let load_start = Instant::now();
            let res = async {
                let kv_store = Arc::new(match mode {
                    LoadMode::Init => KvStore::new_with_shared_partition_cache(
                        self.inner.txn_client_factory.new_client(),
                        key.keyspace_id,
                        key.table_id,
                        key.index_id,
                        dims,
                        self.inner.partition_cache.clone(),
                    )
                    .await
                    .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
                    .context("create kv store")
                    .map_err(IndexManagerError::Other)?,
                    LoadMode::OpenExisting => KvStore::open_existing_with_shared_partition_cache(
                        self.inner.txn_client_factory.new_client(),
                        key.keyspace_id,
                        key.table_id,
                        key.index_id,
                        dims,
                        self.inner.partition_cache.clone(),
                    )
                    .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
                    .context("open kv store")
                    .map_err(IndexManagerError::Other)?,
                });

                match mode {
                    LoadMode::Init => {
                        validate_or_init_index_config_value(&kv_store, &index_config_value).await?
                    }
                    LoadMode::OpenExisting => {
                        validate_existing_index_config_value(&kv_store, &index_config_value).await?
                    }
                }

                let index = Index::new(
                    kv_store.clone(),
                    dims,
                    distance_metric,
                    seed,
                    options,
                    vector_column_id,
                )
                .await
                .context("create index")
                .map_err(IndexManagerError::Other)?;

                metrics::register();

                Ok(Arc::new(ActiveIndex { kv_store, index }))
            }
            .await;

            metrics::SPFRESH_INDEX_MANAGER_LOAD_DURATION_SECONDS
                .with_label_values(&[op])
                .observe(load_start.elapsed().as_secs_f64());
            metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                .with_label_values(&[op, index_manager_result_label(&res)])
                .inc();

            let mut guard = slot.write().await;
            match &res {
                Ok(loaded) => {
                    let loaded_config = match &mut guard.state {
                        IndexSlotState::Loading {
                            index_config_value: cfg,
                            ..
                        } => std::mem::take(cfg),
                        _ => index_config_value.clone(),
                    };
                    guard.state = IndexSlotState::Loaded {
                        index_config_value: loaded_config,
                        loaded: loaded.clone(),
                    };
                }
                Err(_) => {
                    guard.state = IndexSlotState::Empty;
                }
            }
            // Ensure waiters are unblocked after the state is visible.
            drop(guard);
            notify.notify_waiters();
            cleanup.disarm();
            return res;
        }
    }
}

async fn validate_or_init_index_config_value(
    store: &KvStore,
    expected: &[u8],
) -> Result<(), IndexManagerError> {
    let existing = store
        .get_index_config_value()
        .await
        .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
        .context("get index config value")
        .map_err(IndexManagerError::Other)?;
    if let Some(value) = existing {
        if value != expected {
            return Err(IndexManagerError::ConfigMismatch);
        }
        return Ok(());
    }

    store
        .init_index_config_value(expected.to_vec())
        .await
        .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
        .context("init index config value")
        .map_err(IndexManagerError::Other)?;

    let existing = store
        .get_index_config_value()
        .await
        .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
        .context("get index config value after init")
        .map_err(IndexManagerError::Other)?
        .ok_or_else(|| {
            IndexManagerError::Other(anyhow::anyhow!("index config not found after init"))
        })?;
    if existing != expected {
        return Err(IndexManagerError::ConfigMismatch);
    }
    Ok(())
}

async fn validate_existing_index_config_value(
    store: &KvStore,
    expected: &[u8],
) -> Result<(), IndexManagerError> {
    let existing = store
        .get_index_config_value()
        .await
        .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
        .context("get index config value")
        .map_err(IndexManagerError::Other)?;
    let Some(value) = existing else {
        return Err(IndexManagerError::IndexNotFound);
    };
    if value != expected {
        return Err(IndexManagerError::ConfigMismatch);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use tikv_client::{Key, Timestamp};
    use tokio::{sync::Semaphore, time::Duration};

    use super::*;
    use crate::{
        DistanceMetric,
        index::IndexOptions,
        kv_client_mock::MockKvTxnClient,
        kv_txn_client::{KvClientTxnTrait, KvTxnClientTrait},
        store_error::Result,
    };

    struct TestFactory {
        calls: Arc<AtomicUsize>,
    }

    impl KvTxnClientFactory for TestFactory {
        fn new_client(&self) -> Box<dyn KvTxnClientTrait> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::new(MockKvTxnClient::new())
        }
    }

    struct SharedClientFactory {
        calls: Arc<AtomicUsize>,
        client: MockKvTxnClient,
    }

    impl KvTxnClientFactory for SharedClientFactory {
        fn new_client(&self) -> Box<dyn KvTxnClientTrait> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::new(self.client.clone())
        }
    }

    fn make_index_options() -> IndexOptions {
        IndexOptions::new_deterministic(true, 0)
    }

    struct BeginTxnBlockControl {
        block_next_begin_txn: AtomicBool,
        begin_txn_started: Notify,
        begin_txn_block: Semaphore,
    }

    impl BeginTxnBlockControl {
        fn new() -> Self {
            Self {
                block_next_begin_txn: AtomicBool::new(true),
                begin_txn_started: Notify::new(),
                begin_txn_block: Semaphore::new(0),
            }
        }
    }

    #[derive(Clone)]
    struct BlockingKvTxnClient {
        inner: MockKvTxnClient,
        control: Arc<BeginTxnBlockControl>,
    }

    #[async_trait]
    impl KvTxnClientTrait for BlockingKvTxnClient {
        async fn current_timestamp(&self) -> Result<Timestamp> {
            self.inner.current_timestamp().await
        }

        async fn begin_txn(&self) -> Result<Box<dyn KvClientTxnTrait + Send>> {
            if self
                .control
                .block_next_begin_txn
                .swap(false, Ordering::SeqCst)
            {
                self.control.begin_txn_started.notify_one();
                // Keep the first begin_txn call blocked until cancelled by the
                // test. This simulates a slow load after `IndexSlotState` has
                // transitioned to `Loading`.
                let _permit = self.control.begin_txn_block.acquire().await.unwrap();
            }
            self.inner.begin_txn().await
        }

        async fn begin_snapshot(
            &self,
            timestamp: Timestamp,
        ) -> Result<Box<dyn KvClientTxnTrait + Send>> {
            self.inner.begin_snapshot(timestamp).await
        }

        async fn unsafe_destroy_range(&self, start_key: Key, end_key: Key) -> Result<()> {
            self.inner.unsafe_destroy_range(start_key, end_key).await
        }
    }

    struct BlockingFactory {
        calls: Arc<AtomicUsize>,
        client: BlockingKvTxnClient,
    }

    impl KvTxnClientFactory for BlockingFactory {
        fn new_client(&self) -> Box<dyn KvTxnClientTrait> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Box::new(self.client.clone())
        }
    }

    #[tokio::test]
    async fn test_index_manager_caches_and_validates_config() {
        let calls = Arc::new(AtomicUsize::new(0));
        let manager = IndexManager::new(
            Arc::new(TestFactory {
                calls: calls.clone(),
            }),
            PartitionCacheConfig::default(),
        );
        let key = IndexKey {
            keyspace_id: 2,
            table_id: 3,
            index_id: 4,
        };

        let init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-a".to_vec(),
        };

        let a1 = manager.get_or_init(key, init.clone()).await.unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            a1.kv_store.get_index_config_value().await.unwrap(),
            Some(b"cfg-a".to_vec())
        );

        let a2 = manager.get_or_init(key, init).await.unwrap();
        assert!(Arc::ptr_eq(&a1, &a2));
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        let mismatch = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-b".to_vec(),
        };
        let err = manager.get_or_init(key, mismatch).await.err().unwrap();
        assert!(matches!(err, IndexManagerError::ConfigMismatch));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_index_manager_cancellation_unblocks_waiters() {
        let calls = Arc::new(AtomicUsize::new(0));
        let control = Arc::new(BeginTxnBlockControl::new());
        let manager = IndexManager::new(
            Arc::new(BlockingFactory {
                calls: calls.clone(),
                client: BlockingKvTxnClient {
                    inner: MockKvTxnClient::new(),
                    control: control.clone(),
                },
            }),
            PartitionCacheConfig::default(),
        );

        let key = IndexKey {
            keyspace_id: 2,
            table_id: 3,
            index_id: 4,
        };
        let init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-a".to_vec(),
        };

        // Start a load that will block after transitioning the slot to Loading.
        let manager_clone = manager.clone();
        let init_clone = init.clone();
        let handle_a =
            tokio::spawn(async move { manager_clone.get_or_init(key, init_clone).await });

        tokio::time::timeout(Duration::from_secs(1), control.begin_txn_started.notified())
            .await
            .expect("expected begin_txn to be called");

        // A concurrent caller should wait on the Loading slot.
        let manager_clone = manager.clone();
        let init_clone = init.clone();
        let mut handle_b =
            tokio::spawn(async move { manager_clone.get_or_init(key, init_clone).await });

        // The waiter should not complete while the first loader is still blocked.
        tokio::select! {
            _ = &mut handle_b => panic!("waiter completed unexpectedly"),
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }

        // Cancel the blocked load and ensure the waiter can make progress.
        handle_a.abort();
        match handle_a.await {
            Ok(_) => panic!("loader completed unexpectedly"),
            Err(err) => assert!(err.is_cancelled()),
        }

        let loaded = tokio::time::timeout(Duration::from_secs(2), handle_b)
            .await
            .expect("waiter should complete after cancellation")
            .expect("waiter task failed")
            .expect("waiter should load index");

        assert_eq!(calls.load(Ordering::Relaxed), 2);

        let loaded2 = manager.get_or_init(key, init).await.unwrap();
        assert!(Arc::ptr_eq(&loaded, &loaded2));
    }

    #[tokio::test]
    async fn test_index_manager_waits_for_loading_mismatch_to_resolve() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = MockKvTxnClient::new();

        let key = IndexKey {
            keyspace_id: 1,
            table_id: 2,
            index_id: 3,
        };
        let expected_cfg = b"cfg-b".to_vec();
        let prefix =
            crate::encoding::encode_index_key_prefix(key.keyspace_id, key.table_id, key.index_id);
        let config_key = KvStore::index_config_key(&prefix);
        let mut txn = client.begin_txn().await.unwrap();
        txn.insert(config_key, expected_cfg.clone()).await.unwrap();
        txn.commit().await.unwrap();

        let control = Arc::new(BeginTxnBlockControl::new());
        let manager = IndexManager::new(
            Arc::new(BlockingFactory {
                calls: calls.clone(),
                client: BlockingKvTxnClient {
                    inner: client,
                    control: control.clone(),
                },
            }),
            PartitionCacheConfig::default(),
        );

        let wrong_init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-a".to_vec(),
        };
        let correct_init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: expected_cfg.clone(),
        };

        let manager_clone = manager.clone();
        let wrong_init_clone = wrong_init.clone();
        let handle_a =
            tokio::spawn(async move { manager_clone.get_or_load(key, wrong_init_clone).await });

        tokio::time::timeout(Duration::from_secs(1), control.begin_txn_started.notified())
            .await
            .expect("expected begin_txn to be called");

        let manager_clone = manager.clone();
        let correct_init_clone = correct_init.clone();
        let mut handle_b =
            tokio::spawn(async move { manager_clone.get_or_load(key, correct_init_clone).await });

        tokio::select! {
            _ = &mut handle_b => panic!("waiter completed unexpectedly"),
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }

        control.begin_txn_block.add_permits(1);

        let err = handle_a.await.unwrap().err().unwrap();
        assert!(matches!(err, IndexManagerError::ConfigMismatch));

        let loaded = tokio::time::timeout(Duration::from_secs(2), handle_b)
            .await
            .expect("waiter should complete after the first load fails")
            .expect("waiter task failed")
            .expect("waiter should reload with the correct config");

        assert_eq!(calls.load(Ordering::Relaxed), 2);

        let loaded2 = manager.get_or_load(key, correct_init).await.unwrap();
        assert!(Arc::ptr_eq(&loaded, &loaded2));
        assert_eq!(
            manager.get_index_config_value(key).await,
            Some(expected_cfg)
        );
    }

    #[tokio::test]
    async fn test_index_manager_only_initializes_once_concurrently() {
        let calls = Arc::new(AtomicUsize::new(0));
        let manager = IndexManager::new(
            Arc::new(TestFactory {
                calls: calls.clone(),
            }),
            PartitionCacheConfig::default(),
        );
        let key = IndexKey {
            keyspace_id: 2,
            table_id: 3,
            index_id: 4,
        };
        let init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-a".to_vec(),
        };

        let mut tasks = Vec::new();
        for _ in 0..16 {
            let manager = manager.clone();
            let init = init.clone();
            tasks.push(tokio::spawn(
                async move { manager.get_or_init(key, init).await },
            ));
        }

        let mut loaded = Vec::new();
        for t in tasks {
            loaded.push(t.await.unwrap().unwrap());
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1);

        for idx in &loaded[1..] {
            assert!(Arc::ptr_eq(&loaded[0], idx));
        }
    }

    #[tokio::test]
    async fn test_index_manager_get_or_load_not_found() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = MockKvTxnClient::new();
        let manager = IndexManager::new(
            Arc::new(SharedClientFactory {
                calls: calls.clone(),
                client,
            }),
            PartitionCacheConfig::default(),
        );

        let key = IndexKey {
            keyspace_id: 1,
            table_id: 2,
            index_id: 3,
        };
        let init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-a".to_vec(),
        };

        let err = manager.get_or_load(key, init).await.err().unwrap();
        assert!(matches!(err, IndexManagerError::IndexNotFound));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn test_index_manager_get_or_load_validates_config_and_caches() {
        let calls = Arc::new(AtomicUsize::new(0));
        let client = MockKvTxnClient::new();

        // Seed the expected config value.
        let key = IndexKey {
            keyspace_id: 1,
            table_id: 2,
            index_id: 3,
        };
        let expected_cfg = b"cfg-a".to_vec();
        let prefix =
            crate::encoding::encode_index_key_prefix(key.keyspace_id, key.table_id, key.index_id);
        let config_key = KvStore::index_config_key(&prefix);
        let mut txn = client.begin_txn().await.unwrap();
        txn.insert(config_key, expected_cfg.clone()).await.unwrap();
        txn.commit().await.unwrap();

        let manager = IndexManager::new(
            Arc::new(SharedClientFactory {
                calls: calls.clone(),
                client,
            }),
            PartitionCacheConfig::default(),
        );

        let init = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: expected_cfg.clone(),
        };

        assert_eq!(manager.get_index_config_value(key).await, None);

        let loaded1 = manager.get_or_load(key, init.clone()).await.unwrap();
        let loaded2 = manager.get_or_load(key, init).await.unwrap();
        assert!(Arc::ptr_eq(&loaded1, &loaded2));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            manager.get_index_config_value(key).await,
            Some(expected_cfg.clone())
        );

        let mismatch = IndexInitConfig {
            dims: 2,
            distance_metric: DistanceMetric::L2Squared,
            seed: 42,
            vector_column_id: 1,
            options: make_index_options(),
            index_config_value: b"cfg-b".to_vec(),
        };
        let err = manager.get_or_load(key, mismatch).await.err().unwrap();
        assert!(matches!(err, IndexManagerError::ConfigMismatch));
    }
}
