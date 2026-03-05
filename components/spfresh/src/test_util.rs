// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use crate::{
    Vector,
    childkey::ChildKey,
    kv_client_mock::MockKvTxnClient,
    kvstore::KvStore,
    partition::Partition,
    partition_meta::{INVALID_LEVEL, LEAF_LEVEL, PartitionKey, PartitionMetadata},
    search_set::{SearchResults, SearchSet},
    store::{PartitionToSearch, Store},
};

/// Creates a mock `KvStore` with the given vector dimensions.
pub async fn new_mock_store(dims: usize) -> KvStore {
    let mock_client = MockKvTxnClient::new();
    KvStore::new(Box::new(mock_client), 1, 1, 1, dims)
        .await
        .unwrap()
}

/// Creates a shared `Arc<KvStore>` for tests that need cloned store handles.
pub async fn new_mock_store_arc(dims: usize) -> Arc<KvStore> {
    Arc::new(new_mock_store(dims).await)
}

/// Returns ready leaf metadata with a zero centroid of `dims` dimensions.
pub fn new_ready_leaf_metadata(dims: usize) -> PartitionMetadata {
    PartitionMetadata::new_ready(LEAF_LEVEL, Vector::zeros(dims))
}

/// Creates an empty ready leaf partition and returns its metadata.
pub async fn create_ready_leaf_partition(
    store: &KvStore,
    partition_key: PartitionKey,
    dims: usize,
) -> PartitionMetadata {
    let metadata = new_ready_leaf_metadata(dims);
    store
        .try_create_empty_partition(partition_key, &metadata)
        .await
        .unwrap();
    metadata
}

/// Builds a [`SearchSet`] with a fixed result limit.
pub fn search_set_with_limit(max_results: usize) -> SearchSet {
    let mut search_set = SearchSet::new();
    search_set.max_results = max_results;
    search_set
}

/// Drains all currently available result batches from a [`SearchSet`].
pub fn drain_search_set(search_set: &mut SearchSet) -> SearchResults {
    let mut all = Vec::new();
    loop {
        let batch = search_set.pop_results();
        if batch.is_empty() {
            break;
        }
        all.extend(batch);
    }
    all
}

/// Returns a default [`PartitionToSearch`] for leaf search tests.
pub fn default_partition_to_search(partition_key: PartitionKey) -> PartitionToSearch {
    PartitionToSearch {
        key: partition_key,
        count: 0,
        exclude_leaf_vectors: false,
        level: INVALID_LEVEL,
        state_details: Default::default(),
    }
}

/// Returns true if a partition contains the given vector primary key bytes.
pub fn partition_has_vector_key(partition: &Partition, key: &[u8]) -> bool {
    partition
        .child_keys()
        .iter()
        .any(|child_key| matches!(child_key, ChildKey::VectorKey(bytes) if bytes.as_ref() == key))
}
