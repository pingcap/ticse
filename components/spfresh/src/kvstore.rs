// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, convert::TryInto};

use async_trait::async_trait;
use bytes::Bytes;
use tikv_client::{BoundRange, Key, transaction::Mutation};
use tikv_util::codec::number::NumberEncoder;

use crate::{
    Vector, VectorRef,
    childkey::ChildKey,
    encoding::{
        decode_metadata_value, decode_vector_value, encode_end_vector_key, encode_index_key_prefix,
        encode_index_metadata_key, encode_metadata_key, encode_metadata_value,
        encode_start_vector_key, encode_vector_key, encode_vector_value,
    },
    index_meta::IndexMetaItem,
    kv_txn_client::{KvClientTxnTrait, KvTxnClientTrait},
    kvtxn::KvTxn,
    partition::{MAX_PARTITION_SIZE, Partition, ROOT_KEY},
    partition_meta::{
        INVALID_LEVEL, LEAF_LEVEL, LEVEL_LEN, PARTITION_KEY_LEN, PartitionKey, PartitionMetadata,
        PartitionStateDetails,
    },
    store::PartitionMetadataToGet,
    store_error::{Error, Result, is_key_already_exists_error, map_other_error},
    txn::Txn,
};

/// Fetches the metadata record for `partition_key`.
pub async fn get_partition_metadata(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_key: PartitionKey,
) -> Result<PartitionMetadata> {
    let metadata_key = encode_metadata_key(index_prefix, partition_key);
    let metadata_value = txn
        .get(metadata_key.into())
        .await?
        .ok_or(Error::PartitionNotFound)?;

    decode_metadata_value(&metadata_value).map_err(|e| {
        Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("failed to decode metadata: {}", e),
        )))
    })
}

/// Fetches partition metadata, acquiring a lock for update.
async fn get_partition_metadata_with_lock(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_key: PartitionKey,
) -> Result<PartitionMetadata> {
    let metadata_key = encode_metadata_key(index_prefix, partition_key);
    let metadata_value = txn
        .get_for_update(metadata_key.into())
        .await?
        .ok_or(Error::PartitionNotFound)?;

    decode_metadata_value(&metadata_value).map_err(|e| {
        Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("failed to decode metadata: {}", e),
        )))
    })
}

/// A TiKV-backed [`crate::store::Store`] implementation.
pub struct KvStore {
    client: Box<dyn KvTxnClientTrait>,
    prefix: Vec<u8>,
    empty_vec: Vector, // A zero-valued vector, used when root centroid does not exist.
    /// A reserved key used to allocate globally unique partition IDs for this
    /// index.
    pub(crate) max_partition_id_key: tikv_client::Key,
}

impl KvStore {
    /// Creates (or opens) a store scoped to a keyspace/table/index prefix.
    pub async fn new(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
    ) -> Result<Self> {
        let prefix = encode_index_key_prefix(keyspace_id, table_id, index_id);
        let max_partition_id_key = Self::max_partition_id_key(&prefix);

        let mut txn = client.begin_txn().await?;
        let mut val = Vec::with_capacity(8);
        val.encode_u64(ROOT_KEY).unwrap();
        match txn.insert(max_partition_id_key.clone(), val).await {
            Ok(()) => {
                txn.commit().await?;
            }
            Err(e) if is_key_already_exists_error(&e) => {
                let _ = txn.rollback().await;
            }
            Err(e) => {
                let _ = txn.rollback().await;
                return Err(e);
            }
        };
        Ok(KvStore {
            client,
            prefix,
            empty_vec: Vector::zeros(dims),
            max_partition_id_key,
        })
    }

    /// Returns the metadata key used to allocate globally unique partition IDs.
    pub fn max_partition_id_key(prefix: &[u8]) -> tikv_client::Key {
        encode_index_metadata_key(prefix, IndexMetaItem::MaxPartitionId).into()
    }

    /// Returns the key used to store index configuration metadata.
    pub fn index_config_key(prefix: &[u8]) -> tikv_client::Key {
        encode_index_metadata_key(prefix, IndexMetaItem::IndexConfig).into()
    }

    /// Returns the index configuration metadata key for this store.
    pub fn index_config_key_for_store(&self) -> tikv_client::Key {
        Self::index_config_key(&self.prefix)
    }

    /// Reads the raw index configuration blob, if present.
    pub async fn get_index_config_value(&self) -> Result<Option<Vec<u8>>> {
        let mut txn = self.client.begin_txn().await?;
        let value = txn.get(self.index_config_key_for_store()).await;
        let _ = txn.rollback().await;
        value
    }

    /// Initializes the raw index configuration blob if it does not already
    /// exist.
    pub async fn init_index_config_value(&self, value: Vec<u8>) -> Result<()> {
        let mut txn = self.client.begin_txn().await?;
        match txn.insert(self.index_config_key_for_store(), value).await {
            Ok(()) => {
                txn.commit().await?;
                Ok(())
            }
            Err(e) if is_key_already_exists_error(&e) => {
                let _ = txn.rollback().await;
                Ok(())
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    /// Test-only helper to ensure `make_partition_key` will allocate keys
    /// greater than `max_id`.
    ///
    /// This is useful for loading hand-crafted trees in integration tests,
    /// where we want to recreate a specific partition-key layout and then
    /// continue allocating new keys without collisions.
    pub async fn set_max_partition_id_for_tests(&self, max_id: PartitionKey) -> Result<()> {
        let mut txn = self.client.begin_txn().await?;
        let mut val = Vec::with_capacity(8);
        val.encode_u64(max_id).unwrap();
        if let Err(e) = txn.put(self.max_partition_id_key.clone(), val).await {
            let _ = txn.rollback().await;
            return Err(e);
        }
        txn.commit().await?;
        Ok(())
    }
}

#[async_trait]
impl crate::store::Store for KvStore {
    async fn run_transaction(&self, f: Box<crate::store::TxnRunner<'_>>) -> Result<()> {
        let mut txn = self.client.begin_txn().await?;
        let mut kv_txn = KvTxn {
            txn: &mut *txn,
            prefix: &self.prefix,
            empty_vec: &self.empty_vec,
        };
        let result = f(&mut kv_txn as &mut dyn Txn).await;
        match result {
            Ok(()) => {
                txn.commit().await?;
                Ok(())
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    async fn make_partition_key(&self) -> Result<PartitionKey> {
        // Serialize ID allocation by taking a pessimistic lock on the sentinel key.
        let mut txn = self.client.begin_txn().await?;
        let value = match txn.get_for_update(self.max_partition_id_key.clone()).await {
            Ok(Some(v)) => v,
            Ok(None) => {
                let _ = txn.rollback().await;
                return Err(Error::ConditionFailed);
            }
            Err(e) => {
                let _ = txn.rollback().await;
                return Err(e);
            }
        };
        let mut value_slice = value.as_slice();
        let current_id =
            match tikv_util::codec::number::decode_u64(&mut value_slice).map_err(map_other_error) {
                Ok(v) => v,
                Err(e) => {
                    let _ = txn.rollback().await;
                    return Err(e);
                }
            };
        let partition_id = match current_id.checked_add(1) {
            Some(id) => id,
            None => {
                let err = Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    "partition key space exhausted",
                )));
                let _ = txn.rollback().await;
                return Err(err);
            }
        };
        let mut val = Vec::with_capacity(8);
        val.encode_u64(partition_id).unwrap();
        if let Err(e) = txn.put(self.max_partition_id_key.clone(), val).await {
            let _ = txn.rollback().await;
            return Err(e);
        }
        txn.commit().await?;
        Ok(partition_id as PartitionKey)
    }

    async fn estimate_partition_count(
        &self,
        partition_key: PartitionKey,
        max_count: usize,
    ) -> Result<usize> {
        if max_count == 0 {
            return Ok(0);
        }
        let limit = max_count.min(MAX_PARTITION_SIZE as usize) as u32;

        let start_key = encode_start_vector_key(&self.prefix, partition_key);
        let end_key = encode_end_vector_key(&self.prefix, partition_key);
        let mut txn = self.client.begin_txn().await?;
        let count_res = txn
            .scan_keys(
                BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                limit,
            )
            .await;
        let _ = txn.rollback().await;
        Ok(count_res?.len())
    }

    async fn try_create_empty_partition(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
    ) -> Result<()> {
        let metadata_key = encode_metadata_key(&self.prefix, partition_key);
        let mut txn = self.client.begin_txn().await?;
        // Check if partition already exists
        let exists = match txn.key_exists(metadata_key.clone().into()).await {
            Ok(v) => v,
            Err(e) => {
                let _ = txn.rollback().await;
                return Err(e);
            }
        };
        if exists {
            let _ = txn.rollback().await;
            return Err(Error::ConditionFailed);
        }

        let metadata_value = encode_metadata_value(metadata);
        if let Err(e) = txn.put(metadata_key.into(), metadata_value).await {
            let _ = txn.rollback().await;
            return Err(e);
        }
        txn.commit().await?;
        Ok(())
    }

    async fn try_delete_partition(&self, partition_key: PartitionKey) -> Result<()> {
        let start_key = encode_metadata_key(&self.prefix, partition_key);
        let mut txn = self.client.begin_txn().await?;
        let exists = txn.key_exists(start_key.clone().into()).await;
        let _ = txn.rollback().await;
        if !exists? {
            return Err(Error::PartitionNotFound);
        }

        let end_key = encode_end_vector_key(&self.prefix, partition_key);
        self.client
            .unsafe_destroy_range(start_key.into(), end_key.into())
            .await?;
        Ok(())
    }

    async fn try_get_partition(&self, partition_key: PartitionKey) -> Result<Partition> {
        let mut txn = self.client.begin_txn().await?;
        let res: Result<Partition> = async {
            let metadata = get_partition_metadata(&mut *txn, &self.prefix, partition_key).await?;

            // Load all vectors in the partition
            let start_key = encode_start_vector_key(&self.prefix, partition_key);
            let end_key = encode_end_vector_key(&self.prefix, partition_key);

            let mut vectors = Vec::new();
            let mut child_keys = Vec::new();

            let scan_result = txn
                .scan(
                    BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                    MAX_PARTITION_SIZE,
                )
                .await?;
            for tikv_client::KvPair(key, value) in scan_result {
                // Key layout: [prefix][partition_key:u64][level:u32][child_key...].
                // Leaf partitions use raw primary key bytes; interior partitions use a u64
                // child key.
                let key_bytes: Vec<u8> = key.into();
                let key_suffix = &key_bytes[self.prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN..];
                let child_key = if metadata.level != LEAF_LEVEL {
                    // Partition key
                    let pk =
                        PartitionKey::from_be_bytes(key_suffix[..8].try_into().map_err(|_| {
                            Error::Other(Box::new(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "invalid partition key length",
                            )))
                        })?);
                    ChildKey::PartitionKey(pk)
                } else {
                    // Vector key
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

            Ok(Partition::new(metadata, vectors, child_keys))
        }
        .await;
        let _ = txn.rollback().await;
        res
    }

    async fn try_get_partition_metadata(
        &self,
        to_get: &mut [PartitionMetadataToGet],
    ) -> Result<()> {
        if to_get.is_empty() {
            return Ok(());
        }
        let mut txn = self.client.begin_txn().await?;

        let res: Result<()> = async {
            let mut metadata_keys = Vec::with_capacity(to_get.len());
            for item in to_get.iter() {
                let key_bytes = encode_metadata_key(&self.prefix, item.key);
                metadata_keys.push(key_bytes.into());
            }

            let found = txn.batch_get(metadata_keys.clone()).await?;
            let mut found_by_key = HashMap::with_capacity(found.len().saturating_mul(2));
            for tikv_client::KvPair(key, value) in found {
                found_by_key.insert(key, value);
            }

            for (item, key) in to_get.iter_mut().zip(metadata_keys.into_iter()) {
                if let Some(value) = found_by_key.get(&key) {
                    let metadata = decode_metadata_value(value).map_err(|e| {
                        Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("failed to decode metadata: {}", e),
                        )))
                    })?;
                    item.set_metadata(metadata);
                } else {
                    item.set_metadata(PartitionMetadata {
                        level: INVALID_LEVEL,
                        centroid: Vector::zeros(0),
                        state_details: PartitionStateDetails::default(),
                    });
                }
            }

            Ok(())
        }
        .await;
        let _ = txn.rollback().await;
        res
    }

    async fn try_update_partition_metadata(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
        expected: &PartitionMetadata,
    ) -> Result<()> {
        let metadata_key = encode_metadata_key(&self.prefix, partition_key);

        let mut txn = self.client.begin_txn().await?;
        let res: Result<()> = async {
            let current_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if !current_metadata.equal(expected) {
                return Err(Error::ConditionFailed);
            }

            let metadata_value = encode_metadata_value(metadata);
            txn.put(metadata_key.into(), metadata_value).await?;
            Ok(())
        }
        .await;
        match res {
            Ok(()) => {
                txn.commit().await?;
                Ok(())
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    async fn try_start_merge(
        &self,
        partition_key: PartitionKey,
        expected: &PartitionMetadata,
        if_ready_key: PartitionKey,
    ) -> Result<()> {
        // Check if_ready_key is Ready
        let mut txn = self.client.begin_txn().await?;
        let res: Result<()> = async {
            let ready_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, if_ready_key).await?;

            if ready_metadata.state_details.state != crate::partition_meta::PartitionState::Ready {
                return Err(Error::ConditionFailed);
            }

            // Update partition to Merging state
            let metadata_key = encode_metadata_key(&self.prefix, partition_key);
            let mut current_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if !current_metadata.equal(expected) {
                return Err(Error::ConditionFailed);
            }

            current_metadata.state_details.make_merging();
            let metadata_value = encode_metadata_value(&current_metadata);
            txn.put(metadata_key.into(), metadata_value).await?;
            Ok(())
        }
        .await;
        match res {
            Ok(()) => {
                txn.commit().await?;
                Ok(())
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    async fn try_add_to_partition(
        &self,
        partition_key: PartitionKey,
        vectors: &[Vector],
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<bool> {
        if vectors.len() != child_keys.len() {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "vectors and child_keys must have the same length",
            ))));
        }

        let mut txn = self.client.begin_txn().await?;
        let res: Result<bool> = async {
            let current_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if !current_metadata.equal(expected) {
                return Err(Error::ConditionFailed);
            }

            let mut vector_keys = Vec::with_capacity(child_keys.len());
            for child_key in child_keys {
                vector_keys.push(Key::from(encode_vector_key(
                    &self.prefix,
                    partition_key,
                    child_key,
                    current_metadata.level,
                )));
            }

            let mut existing_keys =
                std::collections::HashSet::with_capacity(vector_keys.len().saturating_mul(2));
            let found = txn.batch_get(vector_keys.clone()).await?;
            for tikv_client::KvPair(key, _) in found {
                existing_keys.insert(Vec::<u8>::from(key));
            }

            let mut mutations = Vec::new();
            for (vec, key) in vectors.iter().zip(vector_keys.iter()) {
                let key_bytes: Vec<u8> = key.clone().into();
                if existing_keys.contains(&key_bytes) {
                    continue;
                }

                let value = encode_vector_value(vec.as_ref());
                mutations.push(Mutation::Put(key.clone(), value));
                existing_keys.insert(key_bytes);
            }
            if mutations.is_empty() {
                return Ok(false);
            }
            txn.batch_mutate(mutations).await?;
            Ok(true)
        }
        .await;
        match res {
            Ok(added) => {
                if added {
                    txn.commit().await?;
                } else {
                    let _ = txn.rollback().await;
                }
                Ok(added)
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    async fn try_remove_from_partition(
        &self,
        partition_key: PartitionKey,
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<bool> {
        let mut txn = self.client.begin_txn().await?;
        let res: Result<bool> = async {
            let current_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if !current_metadata.equal(expected) {
                return Err(Error::ConditionFailed);
            }

            let mut vector_keys = Vec::with_capacity(child_keys.len());
            for child_key in child_keys {
                vector_keys.push(Key::from(encode_vector_key(
                    &self.prefix,
                    partition_key,
                    child_key,
                    current_metadata.level,
                )));
            }

            let mut existing_keys =
                std::collections::HashSet::with_capacity(vector_keys.len().saturating_mul(2));
            let found = txn.batch_get(vector_keys).await?;
            for tikv_client::KvPair(key, _) in found {
                existing_keys.insert(Vec::<u8>::from(key));
            }

            if existing_keys.is_empty() {
                return Ok(false);
            }

            let mutations = existing_keys
                .into_iter()
                .map(|key_bytes| Mutation::Delete(key_bytes.into()))
                .collect();
            txn.batch_mutate(mutations).await?;
            Ok(true)
        }
        .await;
        match res {
            Ok(removed) => {
                if removed {
                    txn.commit().await?;
                } else {
                    let _ = txn.rollback().await;
                }
                Ok(removed)
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    async fn try_move_vectors(
        &self,
        source_partition_key: PartitionKey,
        target_partition_key: PartitionKey,
        vectors: &[VectorRef<'_>],
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<usize> {
        if vectors.len() != child_keys.len() {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "vectors and child_keys must have the same length",
            ))));
        }
        if vectors.is_empty() || source_partition_key == target_partition_key {
            return Ok(0);
        }

        let mut txn = self.client.begin_txn().await?;
        let res: Result<usize> = async {
            // Acquire partition metadata locks in a deterministic order to
            // avoid deadlocks between concurrent moves (e.g. A->B racing B->A).
            let (first_key, second_key, source_is_first) =
                if source_partition_key < target_partition_key {
                    (source_partition_key, target_partition_key, true)
                } else {
                    (target_partition_key, source_partition_key, false)
                };

            let first_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, first_key).await?;
            let second_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, second_key).await?;

            let (source_metadata, target_metadata) = if source_is_first {
                (first_metadata, second_metadata)
            } else {
                (second_metadata, first_metadata)
            };
            if !target_metadata.equal(expected) {
                return Err(Error::ConditionFailed);
            }

            let mut source_vector_keys = Vec::with_capacity(child_keys.len());
            let mut target_vector_keys = Vec::with_capacity(child_keys.len());
            let mut to_check = Vec::with_capacity(child_keys.len() * 2);
            for child_key in child_keys {
                let source_vector_key = encode_vector_key(
                    &self.prefix,
                    source_partition_key,
                    child_key,
                    source_metadata.level,
                );
                let target_vector_key = encode_vector_key(
                    &self.prefix,
                    target_partition_key,
                    child_key,
                    target_metadata.level,
                );
                source_vector_keys.push(Key::from(source_vector_key.clone()));
                target_vector_keys.push(Key::from(target_vector_key.clone()));
                to_check.push(Key::from(source_vector_key));
                to_check.push(Key::from(target_vector_key));
            }

            let mut existing_keys =
                std::collections::HashSet::with_capacity(to_check.len().saturating_mul(2));
            let found = txn.batch_get(to_check).await?;
            for tikv_client::KvPair(key, _) in found {
                existing_keys.insert(Vec::<u8>::from(key));
            }

            let mut moved = 0;
            let mut mutations = Vec::new();
            for i in 0..child_keys.len() {
                let source_key_bytes: Vec<u8> = source_vector_keys[i].clone().into();
                let target_key_bytes: Vec<u8> = target_vector_keys[i].clone().into();
                if !existing_keys.contains(&source_key_bytes)
                    || existing_keys.contains(&target_key_bytes)
                {
                    continue;
                }

                let vector_value = encode_vector_value(vectors[i]);
                mutations.push(Mutation::Delete(source_vector_keys[i].clone()));
                mutations.push(Mutation::Put(target_vector_keys[i].clone(), vector_value));

                moved += 1;
                existing_keys.remove(&source_key_bytes);
                existing_keys.insert(target_key_bytes);
            }
            if !mutations.is_empty() {
                txn.batch_mutate(mutations).await?;
            }

            Ok(moved)
        }
        .await;
        match res {
            Ok(moved) => {
                if moved > 0 {
                    txn.commit().await?;
                } else {
                    let _ = txn.rollback().await;
                }
                Ok(moved)
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }

    async fn try_clear_partition(
        &self,
        partition_key: PartitionKey,
        expected: &PartitionMetadata,
    ) -> Result<usize> {
        let mut txn = self.client.begin_txn().await?;
        let res: Result<usize> = async {
            let current_metadata =
                get_partition_metadata_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if !current_metadata.equal(expected) {
                return Err(Error::ConditionFailed);
            }

            let start_key = encode_start_vector_key(&self.prefix, partition_key);
            let end_key = encode_end_vector_key(&self.prefix, partition_key);

            let scan_result = txn
                .scan_keys(
                    BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                    MAX_PARTITION_SIZE,
                )
                .await?;
            let count = scan_result.len();
            if count > 0 {
                let mutations = scan_result.into_iter().map(Mutation::Delete).collect();
                txn.batch_mutate(mutations).await?;
            }
            Ok(count)
        }
        .await;
        match res {
            Ok(count) => {
                txn.commit().await?;
                Ok(count)
            }
            Err(e) => {
                let _ = txn.rollback().await;
                Err(e)
            }
        }
    }
}

#[cfg(test)]
impl KvStore {
    pub async fn run_transaction_typed<T, F>(&self, f: F) -> Result<T>
    where
        F: for<'a> FnOnce(&'a mut dyn Txn) -> crate::store::BoxFuture<'a, Result<T>>
            + Send
            + 'static,
        T: Send + 'static,
    {
        use std::sync::{Arc, Mutex};

        use crate::store::Store;

        let result_slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let result_slot_inner = result_slot.clone();
        let mut f = Some(f);

        self.run_transaction(Box::new(move |txn| {
            let f = f
                .take()
                .expect("transaction closure should only be called once");
            let result_slot = result_slot_inner.clone();
            Box::pin(async move {
                let result = f(txn).await?;
                *result_slot.lock().unwrap() = Some(result);
                Ok(())
            })
        }))
        .await?;

        let result = result_slot.lock().unwrap().take();
        result.ok_or_else(|| {
            crate::store_error::Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "transaction did not return a result",
            )))
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::{
        Vector,
        childkey::ChildKey,
        encoding::encode_index_key_prefix,
        kv_client_mock::MockKvTxnClient,
        partition_meta::{
            INVALID_LEVEL, LEAF_LEVEL, PartitionMetadata, PartitionState, SECOND_LEVEL,
        },
        store::{PartitionMetadataToGet, Store},
        store_error::Error,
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

    #[test]
    fn test_max_partition_id_key() {
        let prefix = vec![1, 2, 3];
        let key: Vec<u8> = KvStore::max_partition_id_key(&prefix).into();
        assert_eq!(key, vec![1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn test_run_transaction_commit() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let p_key_cloned = p_key;
        store
            .run_transaction(Box::new(|txn| {
                Box::pin(async move {
                    let vec = Vector::copy_from_f32(&[1.0, 2.0]);
                    let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
                    txn.add_to_partition(p_key_cloned, metadata.level, vec.as_ref(), child_key)
                        .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 1);
    }

    // Helper function for test_run_transaction_rollback
    async fn rollback_add_to_partition_helper(
        txn: &mut dyn Txn,
        p_key: PartitionKey,
        metadata: PartitionMetadata,
    ) -> Result<()> {
        let vec = Vector::copy_from_f32(&[1.0, 2.0]);
        let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        txn.add_to_partition(p_key, metadata.level, vec.as_ref(), child_key)
            .await?;
        Err(Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            "test",
        ))))
    }

    #[tokio::test]
    async fn test_run_transaction_rollback() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let p_key_cloned = p_key;
        let res = store
            .run_transaction(Box::new(|txn| {
                Box::pin(rollback_add_to_partition_helper(
                    txn,
                    p_key_cloned,
                    metadata,
                ))
            }))
            .await;
        assert!(res.is_err());

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 0);
    }

    #[tokio::test]
    async fn test_make_partition_key() {
        let store = new_mock_store().await;
        let key1 = store.make_partition_key().await.unwrap();
        assert_eq!(key1, 2); // Reads 1, writes 2
        let key2 = store.make_partition_key().await.unwrap();
        assert_eq!(key2, 3); // Reads 2, writes 3
    }

    #[tokio::test]
    async fn test_make_partition_key_overflow_returns_error() {
        let store = new_mock_store().await;
        store
            .set_max_partition_id_for_tests(u64::MAX)
            .await
            .unwrap();
        let res = store.make_partition_key().await;
        assert!(matches!(res, Err(Error::Other(_))));
    }

    #[tokio::test]
    async fn test_kvstore_new_does_not_reset_existing_max_partition_id() {
        let client = MockKvTxnClient::new();
        let prefix = encode_index_key_prefix(1, 1, 1);
        let max_partition_id_key = KvStore::max_partition_id_key(&prefix);

        {
            let mut data = client.data.lock().unwrap();
            let mut val = Vec::with_capacity(8);
            val.encode_u64(42).unwrap();
            data.insert(max_partition_id_key, val);
        }

        let store = KvStore::new(Box::new(client), 1, 1, 1, 3).await.unwrap();
        let key = store.make_partition_key().await.unwrap();
        assert_eq!(key, 43);
    }

    #[tokio::test]
    async fn test_set_max_partition_id_for_tests_affects_allocator() {
        let store = new_mock_store().await;
        store.set_max_partition_id_for_tests(42).await.unwrap();
        let key = store.make_partition_key().await.unwrap();
        assert_eq!(key, 43);
    }

    #[tokio::test]
    async fn test_estimate_partition_count() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let count = store
            .estimate_partition_count(p_key, usize::MAX)
            .await
            .unwrap();
        assert_eq!(count, 0);

        store
            .try_add_to_partition(
                p_key,
                &[Vector::copy_from_f32(&[1.0])],
                &[ChildKey::VectorKey(Bytes::from(vec![1]))],
                &metadata,
            )
            .await
            .unwrap();

        let count = store
            .estimate_partition_count(p_key, usize::MAX)
            .await
            .unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_try_create_and_get_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);

        // Create
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        // Try to create again, should fail
        let res = store.try_create_empty_partition(p_key, &metadata).await;
        assert!(matches!(res, Err(Error::ConditionFailed)));

        // Get
        let part = store.try_get_partition(p_key).await.unwrap();
        assert!(part.metadata().equal(&metadata));
        assert_eq!(part.vectors().len(), 0);
        assert_eq!(part.child_keys().len(), 0);
    }

    #[tokio::test]
    async fn test_try_get_partition_decodes_child_keys_for_leaf_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let vectors = vec![
            Vector::copy_from_f32(&[1.0]),
            Vector::copy_from_f32(&[2.0]),
            Vector::copy_from_f32(&[3.0]),
        ];
        let child_keys = vec![
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
            ChildKey::VectorKey(Bytes::from(vec![3])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.child_keys(), child_keys.as_slice());
        assert_eq!(part.vectors(), vectors.as_slice());
    }

    #[tokio::test]
    async fn test_try_get_partition_decodes_child_keys_for_non_leaf_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0]));
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let vectors = vec![Vector::copy_from_f32(&[1.0]), Vector::copy_from_f32(&[2.0])];
        let child_keys = vec![
            ChildKey::PartitionKey(0x0a0b_0c0d_0e0f_1011),
            ChildKey::PartitionKey(0x1112_1314_1516_1718),
        ];

        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.metadata().level, SECOND_LEVEL);
        assert_eq!(part.child_keys(), child_keys.as_slice());
        assert_eq!(part.vectors(), vectors.as_slice());
    }

    #[tokio::test]
    async fn test_try_delete_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();
        store.try_delete_partition(p_key).await.unwrap();
        let res = store.try_get_partition(p_key).await;
        assert!(matches!(res, Err(Error::PartitionNotFound)));
    }

    #[tokio::test]
    async fn test_try_delete_partition_missing() {
        let store = new_mock_store().await;
        let res = store.try_delete_partition(42).await;
        assert!(matches!(res, Err(Error::PartitionNotFound)));
    }

    #[tokio::test]
    async fn test_try_get_partition_metadata() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let mut to_get = [PartitionMetadataToGet::new(p_key)];
        store.try_get_partition_metadata(&mut to_get).await.unwrap();
        assert!(to_get[0].get_metadata().equal(&metadata));
    }

    #[tokio::test]
    async fn test_try_get_partition_metadata_missing_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let missing_key = 2;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let mut to_get = [
            PartitionMetadataToGet::new(p_key),
            PartitionMetadataToGet::new(missing_key),
        ];
        store.try_get_partition_metadata(&mut to_get).await.unwrap();

        assert!(to_get[0].get_metadata().equal(&metadata));
        let missing = to_get[1].get_metadata();
        assert_eq!(missing.level, INVALID_LEVEL);
        assert_eq!(missing.state_details.state, PartitionState::Missing);
        assert_eq!(missing.centroid.as_ref().len(), 0);
    }

    #[tokio::test]
    async fn test_try_update_partition_metadata() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let mut new_metadata = metadata.clone();
        new_metadata.level = SECOND_LEVEL; // Use SECOND_LEVEL

        // Fails due to wrong expected metadata
        let mut wrong_expected = metadata.clone();
        wrong_expected.state_details.state = PartitionState::Splitting; // Modify a different field
        let res = store
            .try_update_partition_metadata(p_key, &new_metadata, &wrong_expected)
            .await;
        assert!(matches!(res, Err(Error::ConditionFailed)));

        // Succeeds
        store
            .try_update_partition_metadata(p_key, &new_metadata, &metadata)
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.metadata().level, SECOND_LEVEL);
    }

    #[tokio::test]
    async fn test_try_start_merge() {
        let store = new_mock_store().await;
        let p_key1 = 1;
        let p_key2 = 2;
        let metadata1 = new_metadata_for_test(p_key1);
        let mut metadata2 = new_metadata_for_test(p_key2);
        metadata2.state_details.state = PartitionState::Splitting; // Not ready

        store
            .try_create_empty_partition(p_key1, &metadata1)
            .await
            .unwrap();
        store
            .try_create_empty_partition(p_key2, &metadata2)
            .await
            .unwrap();

        // Fail because p_key2 is not ready
        let res = store.try_start_merge(p_key1, &metadata1, p_key2).await;
        assert!(matches!(res, Err(Error::ConditionFailed)));

        // Make p_key2 ready and succeed
        let origin_metadata2 = metadata2.clone();
        metadata2.state_details.state = PartitionState::Ready;
        store
            .try_update_partition_metadata(p_key2, &metadata2, &origin_metadata2)
            .await
            .unwrap();

        store
            .try_start_merge(p_key1, &metadata1, p_key2)
            .await
            .unwrap();

        let part = store.try_get_partition(p_key1).await.unwrap();
        assert_eq!(part.metadata().state_details.state, PartitionState::Merging);
    }

    #[tokio::test]
    async fn test_try_add_and_remove_from_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let vectors = [Vector::copy_from_f32(&[1.0])];
        let child_keys = [ChildKey::VectorKey(Bytes::from(vec![1]))];

        // Add
        let added = store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();
        assert!(added);
        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 1);

        // Add again, should return false
        let added = store
            .try_add_to_partition(p_key, &vectors, &child_keys, part.metadata())
            .await
            .unwrap();
        assert!(!added);

        // Remove
        let removed = store
            .try_remove_from_partition(p_key, &child_keys, part.metadata())
            .await
            .unwrap();
        assert!(removed);
        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 0);

        // Remove again, should return false
        let removed = store
            .try_remove_from_partition(p_key, &child_keys, part.metadata())
            .await
            .unwrap();
        assert!(!removed);
    }

    #[tokio::test]
    async fn test_try_move_vectors() {
        let store = new_mock_store().await;
        let p_key1 = 1;
        let p_key2 = 2;
        let metadata1 = new_metadata_for_test(p_key1);
        let metadata2 = new_metadata_for_test(p_key2);

        store
            .try_create_empty_partition(p_key1, &metadata1)
            .await
            .unwrap();
        store
            .try_create_empty_partition(p_key2, &metadata2)
            .await
            .unwrap();

        let vec1 = Vector::copy_from_f32(&[1.0]);
        let vec2 = Vector::copy_from_f32(&[2.0]);
        let key1 = ChildKey::VectorKey(Bytes::from(vec![1]));
        let key2 = ChildKey::VectorKey(Bytes::from(vec![2]));

        store
            .try_add_to_partition(
                p_key1,
                &[vec1.clone(), vec2.clone()],
                &[key1.clone(), key2.clone()],
                &metadata1,
            )
            .await
            .unwrap();

        let moved = store
            .try_move_vectors(
                p_key1,
                p_key2,
                &[vec1.as_ref(), vec2.as_ref()],
                &[key1.clone(), key2.clone()],
                &metadata2,
            )
            .await
            .unwrap();
        assert_eq!(moved, 2);

        let part1 = store.try_get_partition(p_key1).await.unwrap();
        assert_eq!(part1.vectors().len(), 0);
        let part2 = store.try_get_partition(p_key2).await.unwrap();
        assert_eq!(part2.vectors().len(), 2);

        let moved_again = store
            .try_move_vectors(
                p_key1,
                p_key2,
                &[vec1.as_ref(), vec2.as_ref()],
                &[key1, key2],
                part2.metadata(),
            )
            .await
            .unwrap();
        assert_eq!(moved_again, 0);
    }

    #[tokio::test]
    async fn test_try_clear_partition() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let vectors = [Vector::copy_from_f32(&[1.0]), Vector::copy_from_f32(&[2.0])];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 2);

        let count = store
            .try_clear_partition(p_key, part.metadata())
            .await
            .unwrap();
        assert_eq!(count, 2);

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.vectors().len(), 0);
    }
}
