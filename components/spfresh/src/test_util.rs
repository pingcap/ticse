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

/// Encodes a TiDB row v1 value that contains a single `VECTOR_FLOAT32` datum at
/// `vector_column_id`.
///
/// This is used by unit tests that need to seed base-table rows so split/merge
/// fixups can fetch the original vectors (rather than dequantizing leaf codes).
pub fn encode_row_v1_vector_value(vector_column_id: i64, vector: &[f32]) -> Vec<u8> {
    use tidb_query_datatype::codec::{
        datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
        mysql::VectorFloat32,
    };

    let mut row = Vec::new();
    row.write_column_id_datum(vector_column_id)
        .expect("write column id");
    row.write_evaluable_datum_vector_float32(VectorFloat32::copy_from_f32(vector).as_ref())
        .expect("write vector datum");
    row
}

/// Writes a base-table row for `handle` into the provided `store`.
pub async fn put_base_table_vector_row(
    store: &KvStore,
    vector_column_id: i64,
    handle: &[u8],
    vector: &[f32],
) -> crate::store_error::Result<()> {
    let index_key = store.index_key();
    let mut row_key = crate::tikv_row_vector::encode_table_row_key_prefix(
        index_key.keyspace_id,
        index_key.table_id,
    );
    row_key.extend_from_slice(handle);
    store
        .put_raw(
            row_key,
            encode_row_v1_vector_value(vector_column_id, vector),
        )
        .await
}

/// Seeds base-table rows for `(vector, child_key)` pairs.
///
/// `child_keys` must contain [`ChildKey::VectorKey`] entries.
pub async fn put_base_table_vector_rows_for_partition(
    store: &KvStore,
    vector_column_id: i64,
    vectors: &[Vector],
    child_keys: &[ChildKey],
) -> crate::store_error::Result<()> {
    assert_eq!(
        vectors.len(),
        child_keys.len(),
        "vectors/keys length mismatch: {} vs {}",
        vectors.len(),
        child_keys.len()
    );

    let index_key = store.index_key();
    let row_prefix = crate::tikv_row_vector::encode_table_row_key_prefix(
        index_key.keyspace_id,
        index_key.table_id,
    );
    let mut pairs = Vec::with_capacity(child_keys.len());
    for (vec, ck) in vectors.iter().zip(child_keys.iter()) {
        let ChildKey::VectorKey(handle) = ck else {
            panic!("expected vector child keys when seeding base-table rows");
        };
        let mut row_key = Vec::with_capacity(row_prefix.len() + handle.len());
        row_key.extend_from_slice(row_prefix.as_slice());
        row_key.extend_from_slice(handle.as_ref());
        pairs.push((
            row_key,
            encode_row_v1_vector_value(vector_column_id, vec.as_ref().data()),
        ));
    }

    store.batch_put_raw(pairs).await
}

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
