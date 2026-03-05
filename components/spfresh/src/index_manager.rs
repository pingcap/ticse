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
use tokio::sync::Mutex;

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
    loaded: Option<Arc<ActiveIndex>>,
    index_config_value: Option<Vec<u8>>,
}

struct IndexManagerInner {
    txn_client_factory: Arc<dyn KvTxnClientFactory>,
    partition_cache: Arc<PartitionCache>,
    slots: DashMap<IndexKey, Arc<Mutex<IndexSlot>>>,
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
        const OP: &str = "get_or_init";
        if init.dims == 0 {
            metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                .with_label_values(&[OP, "invalid_arg"])
                .inc();
            return Err(IndexManagerError::InvalidArgument(
                "dims must be > 0".to_string(),
            ));
        }

        let slot = self
            .inner
            .slots
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(IndexSlot::default())))
            .clone();

        let mut guard = slot.lock().await;
        if let Some(loaded) = guard.loaded.clone() {
            if guard.index_config_value.as_deref() != Some(&init.index_config_value) {
                metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                    .with_label_values(&[OP, "config_mismatch"])
                    .inc();
                return Err(IndexManagerError::ConfigMismatch);
            }
            metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                .with_label_values(&[OP, "hit"])
                .inc();
            return Ok(loaded);
        }

        let load_start = Instant::now();
        let res = async {
            let kv_store = Arc::new(
                KvStore::new_with_shared_partition_cache(
                    self.inner.txn_client_factory.new_client(),
                    key.keyspace_id,
                    key.table_id,
                    key.index_id,
                    init.dims,
                    self.inner.partition_cache.clone(),
                )
                .await
                .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
                .context("create kv store")
                .map_err(IndexManagerError::Other)?,
            );

            validate_or_init_index_config_value(&kv_store, &init.index_config_value).await?;

            let index = Index::new(
                kv_store.clone(),
                init.dims,
                init.distance_metric,
                init.seed,
                init.options,
            )
            .await
            .context("create index")
            .map_err(IndexManagerError::Other)?;

            metrics::install_for_index(index.as_ref());

            let loaded = Arc::new(ActiveIndex { kv_store, index });
            guard.index_config_value = Some(init.index_config_value);
            guard.loaded = Some(loaded.clone());
            Ok(loaded)
        }
        .await;

        metrics::SPFRESH_INDEX_MANAGER_LOAD_DURATION_SECONDS
            .with_label_values(&[OP])
            .observe(load_start.elapsed().as_secs_f64());
        metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
            .with_label_values(&[OP, index_manager_result_label(&res)])
            .inc();

        res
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
        const OP: &str = "get_or_load";
        if init.dims == 0 {
            metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                .with_label_values(&[OP, "invalid_arg"])
                .inc();
            return Err(IndexManagerError::InvalidArgument(
                "dims must be > 0".to_string(),
            ));
        }

        let slot = self
            .inner
            .slots
            .entry(key)
            .or_insert_with(|| Arc::new(Mutex::new(IndexSlot::default())))
            .clone();

        let mut guard = slot.lock().await;
        if let Some(loaded) = guard.loaded.clone() {
            if guard.index_config_value.as_deref() != Some(&init.index_config_value) {
                metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                    .with_label_values(&[OP, "config_mismatch"])
                    .inc();
                return Err(IndexManagerError::ConfigMismatch);
            }
            metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
                .with_label_values(&[OP, "hit"])
                .inc();
            return Ok(loaded);
        }

        let load_start = Instant::now();
        let res = async {
            let kv_store = Arc::new(
                KvStore::open_existing_with_shared_partition_cache(
                    self.inner.txn_client_factory.new_client(),
                    key.keyspace_id,
                    key.table_id,
                    key.index_id,
                    init.dims,
                    self.inner.partition_cache.clone(),
                )
                .map_err(|e| IndexManagerError::Other(anyhow::Error::new(e)))
                .context("open kv store")
                .map_err(IndexManagerError::Other)?,
            );

            validate_existing_index_config_value(&kv_store, &init.index_config_value).await?;

            let index = Index::new(
                kv_store.clone(),
                init.dims,
                init.distance_metric,
                init.seed,
                init.options,
            )
            .await
            .context("create index")
            .map_err(IndexManagerError::Other)?;

            metrics::install_for_index(index.as_ref());

            let loaded = Arc::new(ActiveIndex { kv_store, index });
            guard.index_config_value = Some(init.index_config_value);
            guard.loaded = Some(loaded.clone());
            Ok(loaded)
        }
        .await;

        metrics::SPFRESH_INDEX_MANAGER_LOAD_DURATION_SECONDS
            .with_label_values(&[OP])
            .observe(load_start.elapsed().as_secs_f64());
        metrics::SPFRESH_INDEX_MANAGER_CALLS_TOTAL
            .with_label_values(&[OP, index_manager_result_label(&res)])
            .inc();

        res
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
        let guard = slot.lock().await;
        let value = guard.index_config_value.clone();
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::{
        DistanceMetric, index::IndexOptions, kv_client_mock::MockKvTxnClient,
        kv_txn_client::KvTxnClientTrait,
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
            options: make_index_options(),
            index_config_value: b"cfg-b".to_vec(),
        };
        let err = manager.get_or_init(key, mismatch).await.err().unwrap();
        assert!(matches!(err, IndexManagerError::ConfigMismatch));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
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
            options: make_index_options(),
            index_config_value: b"cfg-b".to_vec(),
        };
        let err = manager.get_or_load(key, mismatch).await.err().unwrap();
        assert!(matches!(err, IndexManagerError::ConfigMismatch));
    }
}
