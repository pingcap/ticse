// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Process-local manager for SPFresh index instances.
//!
//! SPFresh [`crate::index::Index`] and [`crate::store::Store`] implementations
//! are designed to have a single in-process instance per logical vector index.
//! `IndexManager` enforces that invariant and keeps track of the per-node state
//! (loaded/unloaded) for each active index.

use std::{fmt, sync::Arc};

use anyhow::Context;
use dashmap::DashMap;
use tikv_client::TransactionClient;
use tokio::sync::Mutex;

use crate::{
    DistanceMetric,
    index::{Index, IndexOptions},
    kv_txn_client::{KvTxnClient, KvTxnClientTrait},
    kvstore::KvStore,
};

/// Identifies a vector index in TiKV.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct IndexKey {
    pub keyspace_id: u32,
    pub table_id: i64,
    pub index_id: i64,
}

/// An active (loaded) index instance on this node.
#[derive(Clone)]
pub struct ActiveIndex {
    pub kv_store: Arc<KvStore>,
    pub index: Arc<Index>,
}

/// Parameters used to (lazily) initialize an index.
#[derive(Clone, Debug)]
pub struct IndexInitConfig {
    pub dims: usize,
    pub distance_metric: DistanceMetric,
    pub seed: u64,
    pub options: IndexOptions,
    /// Raw configuration value stored in TiKV under the index's metadata key.
    pub index_config_value: Vec<u8>,
}

#[derive(Debug)]
pub enum IndexManagerError {
    InvalidArgument(String),
    ConfigMismatch,
    Other(anyhow::Error),
}

impl fmt::Display for IndexManagerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IndexManagerError::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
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

pub trait KvTxnClientFactory: Send + Sync {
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
    pub fn new(txn_client_factory: Arc<dyn KvTxnClientFactory>) -> Self {
        Self {
            inner: Arc::new(IndexManagerInner {
                txn_client_factory,
                slots: DashMap::default(),
            }),
        }
    }

    /// Creates an index manager backed by a `tikv-client`
    /// [`TransactionClient`].
    pub fn new_tikv(txn_client: TransactionClient) -> Self {
        Self::new(Arc::new(TikvTxnClientFactory { client: txn_client }))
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
        if init.dims == 0 {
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
                return Err(IndexManagerError::ConfigMismatch);
            }
            return Ok(loaded);
        }

        let kv_store = Arc::new(
            KvStore::new(
                self.inner.txn_client_factory.new_client(),
                key.keyspace_id,
                key.table_id,
                key.index_id,
                init.dims,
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

        let loaded = Arc::new(ActiveIndex { kv_store, index });
        guard.index_config_value = Some(init.index_config_value);
        guard.loaded = Some(loaded.clone());
        Ok(loaded)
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

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use super::*;
    use crate::{
        DistanceMetric, index::IndexOptions, kv_client_mock::MockKvTxnClient, rot::RotAlgorithm,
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

    fn make_index_options() -> IndexOptions {
        IndexOptions {
            rot_algorithm: RotAlgorithm::None,
            min_partition_size: 16,
            max_partition_size: 128,
            base_beam_size: 8,
            is_deterministic: true,
            max_workers: 0,
            stalled_op_timeout: Duration::from_millis(1_000),
            max_insert_attempts: 32,
            max_delete_attempts: 2,
        }
    }

    #[tokio::test]
    async fn test_index_manager_caches_and_validates_config() {
        let calls = Arc::new(AtomicUsize::new(0));
        let manager = IndexManager::new(Arc::new(TestFactory {
            calls: calls.clone(),
        }));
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
        let manager = IndexManager::new(Arc::new(TestFactory {
            calls: calls.clone(),
        }));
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
}
