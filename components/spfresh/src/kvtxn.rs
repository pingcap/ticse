// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::convert::TryInto;

use async_trait::async_trait;
use bytes::Bytes;
use tikv_client::{BoundRange, Key, transaction::Mutation};

use crate::{
    DistanceMetric, Vector, VectorRef,
    childkey::ChildKey,
    encoding::{
        decode_metadata_value, decode_vector_value, encode_end_vector_key, encode_metadata_key,
        encode_metadata_value, encode_prefix_vector_key, encode_start_vector_key,
        encode_vector_key, encode_vector_value,
    },
    kv_txn_client::KvClientTxnTrait,
    kvstore::get_partition_metadata,
    partition::{MAX_PARTITION_SIZE, Partition, ROOT_KEY},
    partition_meta::{
        INVALID_LEVEL, LEAF_LEVEL, LEVEL_LEN, Level, PARTITION_KEY_LEN, PartitionKey,
        PartitionMetadata, PartitionStateDetails, SECOND_LEVEL,
    },
    search_set::SearchSet,
    store::PartitionToSearch,
    store_error::{Error, is_key_already_exists_error},
    txn::Txn,
};

pub struct KvTxn<'a> {
    pub txn: &'a mut dyn KvClientTxnTrait,
    pub prefix: &'a [u8],
    pub empty_vec: &'a Vector,
}

#[async_trait]
impl Txn for KvTxn<'_> {
    async fn get_partition_metadata(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<PartitionMetadata, Error> {
        let metadata_key = encode_metadata_key(self.prefix, partition_key);
        let metadata_value_op = if for_update {
            self.txn.get_for_update(metadata_key.clone().into()).await?
        } else {
            self.txn.get(metadata_key.clone().into()).await?
        };
        match metadata_value_op {
            Some(metadata_value) => decode_metadata_value(&metadata_value).map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to decode metadata: {}", e),
                )))
            }),
            None => {
                if for_update && partition_key == ROOT_KEY {
                    self.create_root_partition(metadata_key.into()).await
                } else {
                    Err(Error::PartitionNotFound)
                }
            }
        }
    }

    async fn add_to_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        vec: VectorRef<'_>,
        child_key: ChildKey,
    ) -> Result<(), Error> {
        // Lock and validate partition metadata so concurrent split/merge state
        // transitions cannot race with the KV write.
        let metadata = self
            .get_partition_metadata(partition_key, true /* for_update */)
            .await?;
        if !metadata.state_details.state.allow_add() {
            return Err(Error::ConditionFailed);
        }
        let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
        let vector_value = encode_vector_value(vec);
        self.txn.put(vector_key.into(), vector_value).await?;
        Ok(())
    }

    async fn add_to_partition_batch(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        records: Vec<(ChildKey, Vec<u8>)>,
    ) -> Result<(), Error> {
        if records.is_empty() {
            return Ok(());
        }

        // Lock and validate partition metadata so concurrent split/merge state
        // transitions cannot race with the KV write.
        let metadata = self
            .get_partition_metadata(partition_key, true /* for_update */)
            .await?;
        if !metadata.state_details.state.allow_add() {
            return Err(Error::ConditionFailed);
        }

        let mut mutations = Vec::with_capacity(records.len());
        for (child_key, value) in records {
            let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
            mutations.push(Mutation::Put(vector_key.into(), value));
        }
        self.txn.batch_mutate(mutations).await?;
        Ok(())
    }

    async fn remove_from_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        child_key: ChildKey,
    ) -> Result<(), Error> {
        let metadata = get_partition_metadata(self.txn, self.prefix, partition_key).await?;
        if !metadata.state_details.state.allow_remove() {
            return Err(Error::ConditionFailed);
        }

        let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
        self.txn.delete(vector_key.into()).await?;
        Ok(())
    }

    async fn search_partitions(
        &mut self,
        to_search: &mut [PartitionToSearch],
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> Result<(), Error> {
        // Load partitions and perform search
        for item in to_search.iter_mut() {
            // During insert routing we never need to scan leaf vectors; starting at
            // `SECOND_LEVEL` skips `LEAF_LEVEL` keys due to the `[...][level:u32]`
            // encoding.
            let start_key = if item.exclude_leaf_vectors {
                encode_prefix_vector_key(self.prefix, item.key, SECOND_LEVEL)
            } else {
                encode_start_vector_key(self.prefix, item.key)
            };
            let end_key = encode_end_vector_key(self.prefix, item.key);

            // Load partition
            let partition = {
                let metadata = match get_partition_metadata(self.txn, self.prefix, item.key).await {
                    Ok(metadata) => metadata,
                    Err(Error::PartitionNotFound) => {
                        // Partition may have been deleted; treat as missing.
                        item.count = 0;
                        item.level = INVALID_LEVEL;
                        item.state_details = PartitionStateDetails::default();
                        continue;
                    }
                    Err(e) => return Err(e),
                };

                let mut vectors = Vec::new();
                let mut child_keys = Vec::new();

                let scan_result = self
                    .txn
                    .scan(
                        BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                        MAX_PARTITION_SIZE,
                    )
                    .await?;
                for tikv_client::KvPair(key, value) in scan_result {
                    // Key layout: [prefix][partition_key:u64][level:u32][child_key...].
                    let key_bytes: Vec<u8> = key.into();
                    let key_suffix =
                        &key_bytes[self.prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN..];
                    let child_key = if metadata.level != LEAF_LEVEL {
                        let pk = PartitionKey::from_be_bytes(
                            key_suffix[..PARTITION_KEY_LEN].try_into().map_err(|_| {
                                Error::Other(Box::new(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "invalid partition key length",
                                )))
                            })?,
                        );
                        ChildKey::PartitionKey(pk)
                    } else {
                        ChildKey::VectorKey(Bytes::copy_from_slice(key_suffix))
                    };

                    let vector = decode_vector_value(&value).map_err(|e| {
                        Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("failed to decode vector: {}", e),
                        )))
                    })?;

                    vectors.push(vector);
                    child_keys.push(child_key);
                }

                Partition::new(metadata, vectors, child_keys)
            };

            // Perform search
            partition
                .search(item.key, query_vector, search_set, distance_metric)
                .map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        format!("search failed: {}", e),
                    )))
                })?;
            item.level = partition.metadata().level;
            item.state_details = partition.metadata().state_details.clone();
            item.count = partition.count();
        }
        Ok(())
    }
}

impl KvTxn<'_> {
    /// Creates the root partition metadata record if it does not already exist.
    async fn create_root_partition(
        &mut self,
        metadata_key: tikv_client::Key,
    ) -> Result<PartitionMetadata, Error> {
        let metadata = PartitionMetadata::new_ready(LEAF_LEVEL, self.empty_vec.clone());
        let encoded = encode_metadata_value(&metadata);

        match self.txn.insert(metadata_key.clone(), encoded).await {
            Ok(()) => Ok(metadata),
            Err(e) if is_key_already_exists_error(&e) => {
                let metadata_value = match self.txn.get(metadata_key).await? {
                    Some(metadata_value) => metadata_value,
                    None => return Err(e),
                };
                decode_metadata_value(&metadata_value).map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("failed to decode metadata: {}", e),
                    )))
                })
            }
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Vector,
        childkey::ChildKey,
        kv_client_mock::MockKvTxnClient,
        kvstore::KvStore,
        partition_meta::{LEAF_LEVEL, PartitionMetadata},
        search_set::SearchSet,
        store::{PartitionToSearch, Store},
        store_error::{Error, Result},
    };

    async fn new_mock_store() -> KvStore {
        let mock_client = MockKvTxnClient::new();
        KvStore::new(Box::new(mock_client), 1, 1, 1, 3)
            .await
            .unwrap()
    }

    fn new_metadata_for_test(_partition_key: PartitionKey) -> PartitionMetadata {
        let centroid = Vector::copy_from_f32(&[0.0, 0.0, 0.0]); // Example centroid
        PartitionMetadata::new_ready(LEAF_LEVEL, centroid)
    }

    // Helper function for test_get_partition_metadata
    async fn get_partition_metadata_helper(
        txn: &mut dyn Txn,
        p_key: PartitionKey,
        metadata: PartitionMetadata,
    ) -> Result<()> {
        let fetched_meta = txn.get_partition_metadata(p_key, false).await.unwrap();
        assert!(
            fetched_meta.equal(&metadata),
            "Fetched metadata does not match expected, expected: {:?}, got: {:?}",
            metadata,
            fetched_meta
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_get_partition_metadata() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        store
            .run_transaction_typed(move |txn| {
                Box::pin(get_partition_metadata_helper(txn, p_key, metadata))
            })
            .await
            .unwrap();
    }

    // Helper function for test_add_remove_from_partition - Add part
    async fn add_to_partition_helper(
        txn: &mut dyn Txn,
        p_key: PartitionKey,
        metadata: PartitionMetadata,
        vec: Vector,
        ckey: ChildKey,
    ) -> Result<()> {
        txn.add_to_partition(p_key, metadata.level, vec.as_ref(), ckey)
            .await
            .unwrap();
        Ok(())
    }

    // Helper function for test_add_remove_from_partition - Remove part
    async fn remove_from_partition_helper(
        txn: &mut dyn Txn,
        p_key: PartitionKey,
        metadata: PartitionMetadata,
        ckey: ChildKey,
    ) -> Result<()> {
        txn.remove_from_partition(p_key, metadata.level, ckey)
            .await
            .unwrap();
        Ok(())
    }

    #[tokio::test]
    async fn test_add_remove_from_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let vec = Vector::copy_from_f32(&[1.0]);
        let ckey = ChildKey::VectorKey(Bytes::from(vec![1]));

        // Add
        let ckey_add = ckey.clone();
        let vec_add = vec.clone(); // Clone vec for the helper
        let metadata_cloned = metadata.clone();
        store
            .run_transaction_typed(move |txn| {
                Box::pin(add_to_partition_helper(
                    txn,
                    p_key,
                    metadata_cloned,
                    vec_add,
                    ckey_add,
                ))
            })
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 1);

        // Remove
        let ckey_remove = ckey.clone();
        store
            .run_transaction_typed(move |txn| {
                Box::pin(remove_from_partition_helper(
                    txn,
                    p_key,
                    metadata,
                    ckey_remove,
                ))
            })
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 0);
    }

    #[tokio::test]
    async fn test_add_to_partition_rejects_disallowed_state() {
        let store = new_mock_store().await;
        let p_key = 1;
        let mut metadata = new_metadata_for_test(p_key);
        metadata.state_details.make_merging();
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let res = store
            .run_transaction(Box::new(move |txn| {
                Box::pin(async move {
                    let vec = Vector::copy_from_f32(&[1.0]);
                    let ckey = ChildKey::VectorKey(Bytes::from(vec![1]));
                    txn.add_to_partition(p_key, metadata.level, vec.as_ref(), ckey)
                        .await
                })
            }))
            .await;

        assert!(matches!(res, Err(Error::ConditionFailed)));
    }

    #[tokio::test]
    async fn test_search_partitions() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let vectors = [
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[3.0, 4.0]),
        ];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let query_vector = Vector::copy_from_f32(&[1.1, 2.1]);
        let mut search_set = SearchSet::new();
        search_set.max_results = 10;

        let mut to_search = [PartitionToSearch {
            key: p_key,
            count: 0,
            exclude_leaf_vectors: false,
            level: metadata.level,
            state_details: metadata.state_details.clone(),
        }];
        let child_key_0_for_assert = child_keys[0].clone(); // Clone for assertion

        store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    txn.search_partitions(
                        &mut to_search,
                        query_vector.as_ref(),
                        &mut search_set,
                        crate::DistanceMetric::L2Squared,
                    )
                    .await
                    .unwrap();

                    assert_eq!(to_search[0].count, 2);
                    assert!(search_set.count() > 0);
                    let top = search_set.pop_best_result().unwrap();
                    assert_eq!(top.child_key, child_key_0_for_assert);
                    Ok(())
                })
            })
            .await
            .unwrap();
    }
}
