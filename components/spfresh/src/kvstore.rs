// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use bytes::Bytes;
use tikv_client::{BoundRange, Key, KvPair, Timestamp, TimestampExt, transaction::Mutation};
use tikv_util::codec::number::NumberEncoder;
use tokio::sync::Mutex as TokioMutex;

use crate::{
    Vector, VectorRef,
    childkey::ChildKey,
    encoding::{
        PartitionMetaItem, decode_applied_base_ts_value, decode_index_state_value,
        decode_partition_centroid_value, decode_partition_hints_value,
        decode_partition_state_value, decode_vector_value_owned, encode_end_vector_key,
        encode_index_key_prefix, encode_index_metadata_key, encode_partition_centroid_value,
        encode_partition_hints_value, encode_partition_meta_item_key, encode_partition_state_value,
        encode_start_vector_key, encode_vector_key, encode_vector_value,
    },
    index_manager::IndexKey,
    index_meta::IndexMetaItem,
    kv_txn_client::{KvClientTxnTrait, KvTxnClientTrait},
    kvtxn::KvTxn,
    partition::{LeafRabitqPartition, MAX_PARTITION_SIZE, Partition, ROOT_KEY},
    partition_cache::PartitionCache,
    partition_meta::{
        INVALID_LEVEL, LEAF_LEVEL, LEVEL_LEN, Level, PARTITION_KEY_LEN, PartitionKey,
        PartitionMetadata, PartitionStateDetails,
    },
    quantize::rabitq::{decode_leaf_value_rabitq, encoded_leaf_value_len},
    store::{MoveSourceBatch, PartitionMetadataToGet},
    store_error::{Error, Result, is_key_already_exists_error, map_other_error},
    txn::{AppliedBaseTs, IndexState, Txn},
    vector_key_decode::{decode_interior_child_key, decode_leaf_child_key},
};

const PARTITION_ID_ALLOC_BATCH_SIZE: PartitionKey = 1024;

/// MVCC-visible per-index metadata needed by `/vector_search`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexSearchMetadata {
    pub applied_base_ts: Option<AppliedBaseTs>,
    pub index_state: Option<IndexState>,
}

#[derive(Debug, Default)]
struct PartitionIdAllocator {
    next_id: PartitionKey,
    max_id: PartitionKey,
}

impl PartitionIdAllocator {
    fn try_alloc(&mut self) -> Option<PartitionKey> {
        if self.next_id == 0 || self.next_id > self.max_id {
            return None;
        }

        let id = self.next_id;
        if id == self.max_id {
            self.clear();
        } else {
            self.next_id += 1;
        }
        Some(id)
    }

    fn set_range(&mut self, start: PartitionKey, max: PartitionKey) {
        debug_assert!(
            start != 0 && start <= max,
            "invalid partition id range start={} max={}",
            start,
            max,
        );
        self.next_id = start;
        self.max_id = max;
    }

    fn clear(&mut self) {
        self.next_id = 0;
        self.max_id = 0;
    }
}

/// Fetches the metadata record for `partition_key`.
pub async fn get_partition_metadata(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_key: PartitionKey,
) -> Result<PartitionMetadata> {
    let state_key: Key =
        encode_partition_meta_item_key(index_prefix, partition_key, PartitionMetaItem::State)
            .into();
    let centroid_key: Key =
        encode_partition_meta_item_key(index_prefix, partition_key, PartitionMetaItem::Centroid)
            .into();

    let found = txn
        .batch_get(vec![state_key.clone(), centroid_key.clone()])
        .await?;

    let mut state_value = None;
    let mut centroid_value = None;
    for tikv_client::KvPair(key, value) in found {
        if key == state_key {
            state_value = Some(value);
        } else if key == centroid_key {
            centroid_value = Some(value);
        }
    }

    let state_present = state_value.is_some();
    let centroid_present = centroid_value.is_some();
    match (state_value, centroid_value) {
        (Some(state_value), Some(centroid_value)) => {
            let (level, state_details) =
                decode_partition_state_value(&state_value).map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("failed to decode partition state: {}", e),
                    )))
                })?;
            let centroid = decode_partition_centroid_value(&centroid_value).map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to decode partition centroid: {}", e),
                )))
            })?;
            Ok(PartitionMetadata {
                level,
                centroid,
                state_details,
            })
        }
        (None, None) => Err(Error::PartitionNotFound(partition_key)),
        _ => Err(Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "incomplete partition metadata for key={partition_key}: state_present={}, centroid_present={}",
                state_present, centroid_present,
            ),
        )))),
    }
}

/// Fetches the partition state record, acquiring a pessimistic lock (for
/// update) on the state metadata key.
async fn get_partition_state_with_lock(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_key: PartitionKey,
) -> Result<(Level, PartitionStateDetails)> {
    let state_key: Key =
        encode_partition_meta_item_key(index_prefix, partition_key, PartitionMetaItem::State)
            .into();
    let state_value = txn
        .get_for_update(state_key)
        .await?
        .ok_or(Error::PartitionNotFound(partition_key))?;

    decode_partition_state_value(&state_value).map_err(|e| {
        Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("failed to decode partition state: {}", e),
        )))
    })
}

/// Fetches partition state records for multiple partitions, acquiring
/// pessimistic locks (for update) on all state metadata keys.
///
/// Callers do not need to sort `partition_keys`; `batch_get_for_update` will
/// lock keys in a canonical order internally.
async fn get_partition_states_with_lock(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_keys: &[PartitionKey],
) -> Result<HashMap<PartitionKey, (Level, PartitionStateDetails)>> {
    if partition_keys.is_empty() {
        return Ok(HashMap::new());
    }

    let mut lock_keys = Vec::with_capacity(partition_keys.len());
    for partition_key in partition_keys {
        lock_keys.push(Key::from(encode_partition_meta_item_key(
            index_prefix,
            *partition_key,
            PartitionMetaItem::State,
        )));
    }

    let found = txn.batch_get_for_update(lock_keys).await?;

    let mut states_by_key = HashMap::with_capacity(partition_keys.len());
    for tikv_client::KvPair(key, value) in found {
        let key_bytes: &[u8] = (&key).into();
        let partition_key_offset = index_prefix.len();
        let partition_key_end = partition_key_offset + PARTITION_KEY_LEN;
        let partition_key_bytes: [u8; PARTITION_KEY_LEN] = key_bytes
            [partition_key_offset..partition_key_end]
            .try_into()
            .expect("slice length checked above");
        let partition_key = PartitionKey::from_be_bytes(partition_key_bytes);
        let (level, state_details) = decode_partition_state_value(&value).map_err(|e| {
            Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("failed to decode partition state: {}", e),
            )))
        })?;
        states_by_key.insert(partition_key, (level, state_details));
    }

    Ok(states_by_key)
}

async fn get_partition_hints(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_key: PartitionKey,
) -> Result<(u64, u32)> {
    let hints_key: Key =
        encode_partition_meta_item_key(index_prefix, partition_key, PartitionMetaItem::Hints)
            .into();
    match txn.get(hints_key).await? {
        Some(hints_value) => decode_partition_hints_value(&hints_value).map_err(|e| {
            Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("failed to decode partition hints: {}", e),
            )))
        }),
        None => Ok((0, 0)),
    }
}

fn build_partition_hints_put_mutation(
    index_prefix: &[u8],
    partition_key: PartitionKey,
    data_version: u64,
    count_hint: u32,
) -> Mutation {
    let hints_key: Key =
        encode_partition_meta_item_key(index_prefix, partition_key, PartitionMetaItem::Hints)
            .into();
    let hints_value = encode_partition_hints_value(data_version, count_hint);
    Mutation::Put(hints_key, hints_value)
}

async fn build_partition_hints_put_mutation_with_delta(
    txn: &mut dyn KvClientTxnTrait,
    index_prefix: &[u8],
    partition_key: PartitionKey,
    count_delta: i64,
) -> Result<Mutation> {
    let data_version = txn.start_timestamp().version();
    let (_old_version, old_count_hint) =
        get_partition_hints(txn, index_prefix, partition_key).await?;
    let new_count_hint = if count_delta >= 0 {
        old_count_hint.saturating_add(count_delta as u32)
    } else {
        old_count_hint.saturating_sub((-count_delta) as u32)
    };

    Ok(build_partition_hints_put_mutation(
        index_prefix,
        partition_key,
        data_version,
        new_count_hint,
    ))
}

/// A TiKV-backed [`crate::store::Store`] implementation.
pub struct KvStore {
    client: Box<dyn KvTxnClientTrait>,
    prefix: Vec<u8>,
    empty_vec: Vector, // A zero-valued vector, used when root centroid does not exist.
    partition_cache: Option<Arc<PartitionCache>>,
    partition_cache_index_key: IndexKey,
    /// A reserved key used to allocate globally unique partition IDs for this
    /// index.
    pub(crate) max_partition_id_key: tikv_client::Key,
    partition_id_allocator: Mutex<PartitionIdAllocator>,
    partition_id_refill_lock: TokioMutex<()>,
}

impl KvStore {
    /// Returns the `(keyspace_id, table_id, index_id)` identity for this store.
    pub fn index_key(&self) -> IndexKey {
        self.partition_cache_index_key
    }

    /// Fetches the current TiKV/PD timestamp.
    pub async fn current_timestamp(&self) -> Result<Timestamp> {
        self.client.current_timestamp().await
    }

    /// Starts a read-only snapshot transaction at `read_ts`.
    pub async fn begin_snapshot(
        &self,
        read_ts: Timestamp,
    ) -> Result<Box<dyn KvClientTxnTrait + Send>> {
        self.client.begin_snapshot(read_ts).await
    }

    /// Writes raw KV pairs in a single transaction.
    ///
    /// This bypasses the SPFresh index key prefix and is intended for seeding
    /// base-table rows in tests and other higher-level flows that need to write
    /// non-index keys.
    pub async fn batch_put_raw(&self, pairs: Vec<(Vec<u8>, Vec<u8>)>) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }

        let mut txn = self.client.begin_txn().await?;
        let res: Result<()> = async {
            let mut mutations = Vec::with_capacity(pairs.len());
            for (key, value) in pairs {
                mutations.push(Mutation::Put(key.into(), value));
            }
            txn.batch_mutate(mutations).await?;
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

    /// Writes a single raw KV pair via [`Self::batch_put_raw`].
    pub async fn put_raw(&self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        self.batch_put_raw(vec![(key, value)]).await
    }

    #[inline]
    fn lock_partition_id_allocator(&self) -> std::sync::MutexGuard<'_, PartitionIdAllocator> {
        match self.partition_id_allocator.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                // Drop any cached ID range: the panic may have interrupted an allocation,
                // and returning IDs from a partially-consumed range risks collisions.
                guard.clear();
                self.partition_id_allocator.clear_poison();
                guard
            }
        }
    }

    /// Creates (or opens) a store scoped to a keyspace/table/index prefix.
    ///
    /// Public callers do not get a process-local partition cache by default.
    /// Shared snapshot caching is installed by
    /// [`crate::index_manager::IndexManager`] in worker deployments.
    pub async fn new(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
    ) -> Result<Self> {
        Self::new_impl(client, keyspace_id, table_id, index_id, dims, None).await
    }

    /// Creates (or opens) a store using a caller-owned shared process-local
    /// partition cache.
    pub(crate) async fn new_with_shared_partition_cache(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
        partition_cache: Arc<PartitionCache>,
    ) -> Result<Self> {
        Self::new_impl(
            client,
            keyspace_id,
            table_id,
            index_id,
            dims,
            Some(partition_cache),
        )
        .await
    }

    async fn new_impl(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
        partition_cache: Option<Arc<PartitionCache>>,
    ) -> Result<Self> {
        if dims == 0 {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "dims must be > 0",
            ))));
        }
        let prefix = encode_index_key_prefix(keyspace_id, table_id, index_id);
        let max_partition_id_key = Self::max_partition_id_key(&prefix);
        let partition_cache_index_key = IndexKey {
            keyspace_id,
            table_id,
            index_id,
        };
        let partition_cache = partition_cache.filter(|cache| cache.is_enabled());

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
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("failed to initialize kv store: {}", e),
                ))));
            }
        }

        Ok(KvStore {
            client,
            prefix,
            empty_vec: Vector::zeros(dims),
            partition_cache,
            partition_cache_index_key,
            max_partition_id_key,
            partition_id_allocator: Mutex::new(PartitionIdAllocator::default()),
            partition_id_refill_lock: TokioMutex::new(()),
        })
    }

    /// Opens an existing store scoped to a keyspace/table/index prefix without
    /// performing any initialization writes.
    ///
    /// This is intended for read-only callers (e.g. `/vector_search`) that
    /// must not create metadata keys as a side effect of "opening" the store.
    /// Public callers do not get a process-local partition cache by default.
    pub fn open_existing(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
    ) -> Result<Self> {
        Self::open_existing_impl(client, keyspace_id, table_id, index_id, dims, None)
    }

    /// Opens an existing store using a caller-owned shared process-local
    /// partition cache.
    pub(crate) fn open_existing_with_shared_partition_cache(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
        partition_cache: Arc<PartitionCache>,
    ) -> Result<Self> {
        Self::open_existing_impl(
            client,
            keyspace_id,
            table_id,
            index_id,
            dims,
            Some(partition_cache),
        )
    }

    fn open_existing_impl(
        client: Box<dyn KvTxnClientTrait>,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
        dims: usize,
        partition_cache: Option<Arc<PartitionCache>>,
    ) -> Result<Self> {
        if dims == 0 {
            return Err(Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "dims must be > 0",
            ))));
        }
        let prefix = encode_index_key_prefix(keyspace_id, table_id, index_id);
        let max_partition_id_key = Self::max_partition_id_key(&prefix);
        let partition_cache_index_key = IndexKey {
            keyspace_id,
            table_id,
            index_id,
        };
        let partition_cache = partition_cache.filter(|cache| cache.is_enabled());
        Ok(Self {
            client,
            prefix,
            empty_vec: Vector::zeros(dims),
            partition_cache,
            partition_cache_index_key,
            max_partition_id_key,
            partition_id_allocator: Mutex::new(PartitionIdAllocator::default()),
            partition_id_refill_lock: TokioMutex::new(()),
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

    /// Reads the applied-base timestamp from an MVCC snapshot at `read_ts`.
    pub async fn get_applied_base_ts_at(
        &self,
        read_ts: Timestamp,
    ) -> Result<Option<AppliedBaseTs>> {
        let mut txn = self.client.begin_snapshot(read_ts).await?;
        let value = txn
            .get(encode_index_metadata_key(&self.prefix, IndexMetaItem::AppliedBaseTs).into())
            .await;
        let _ = txn.rollback().await;
        match value? {
            Some(value) => decode_applied_base_ts_value(&value).map(Some).map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to decode applied base ts: {e}"),
                )))
            }),
            None => Ok(None),
        }
    }

    /// Reads the index state from an MVCC snapshot at `read_ts`.
    pub async fn get_index_state_at(&self, read_ts: Timestamp) -> Result<Option<IndexState>> {
        let mut txn = self.client.begin_snapshot(read_ts).await?;
        let value = txn
            .get(encode_index_metadata_key(&self.prefix, IndexMetaItem::IndexState).into())
            .await;
        let _ = txn.rollback().await;
        match value? {
            Some(value) => decode_index_state_value(&value).map(Some).map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to decode index state: {e}"),
                )))
            }),
            None => Ok(None),
        }
    }

    /// Reads the metadata needed by `/vector_search` from one MVCC snapshot.
    pub async fn get_search_metadata_at(&self, read_ts: Timestamp) -> Result<IndexSearchMetadata> {
        let applied_base_ts_key: Key =
            encode_index_metadata_key(&self.prefix, IndexMetaItem::AppliedBaseTs).into();
        let index_state_key: Key =
            encode_index_metadata_key(&self.prefix, IndexMetaItem::IndexState).into();

        let mut txn = self.client.begin_snapshot(read_ts).await?;
        let found = txn
            .batch_get(vec![applied_base_ts_key.clone(), index_state_key.clone()])
            .await;
        let _ = txn.rollback().await;

        let mut applied_base_ts = None;
        let mut index_state = None;
        for KvPair(key, value) in found? {
            if key == applied_base_ts_key {
                applied_base_ts = Some(decode_applied_base_ts_value(&value).map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("failed to decode applied base ts: {e}"),
                    )))
                })?);
                continue;
            }

            if key == index_state_key {
                index_state = Some(decode_index_state_value(&value).map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("failed to decode index state: {e}"),
                    )))
                })?);
            }
        }

        Ok(IndexSearchMetadata {
            applied_base_ts,
            index_state,
        })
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
        let _guard = self.partition_id_refill_lock.lock().await;
        self.lock_partition_id_allocator().clear();

        let mut txn = self.client.begin_txn().await?;
        let mut val = Vec::with_capacity(8);
        val.encode_u64(max_id).unwrap();
        if let Err(e) = txn.put(self.max_partition_id_key.clone(), val).await {
            let _ = txn.rollback().await;
            return Err(e);
        }
        txn.commit().await?;
        self.lock_partition_id_allocator().clear();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn get_vector_value_for_tests(
        &self,
        partition_key: PartitionKey,
        level: Level,
        child_key: &ChildKey,
    ) -> Result<Option<Vec<u8>>> {
        let key: Key = encode_vector_key(&self.prefix, partition_key, child_key, level).into();
        let mut txn = self.client.begin_txn().await?;
        let value = txn.get(key).await;
        let _ = txn.rollback().await;
        value
    }

    async fn allocate_partition_id_range(&self) -> Result<(PartitionKey, PartitionKey)> {
        let mut txn = self.client.begin_txn().await?;
        let value = match txn.get_for_update(self.max_partition_id_key.clone()).await {
            Ok(Some(v)) => v,
            Ok(None) => {
                let _ = txn.rollback().await;
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::PartitionMetadataMissing,
                ));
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

        let remaining = u64::MAX - current_id;
        if remaining == 0 {
            let err = Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "partition key space exhausted",
            )));
            let _ = txn.rollback().await;
            return Err(err);
        }

        let batch = PARTITION_ID_ALLOC_BATCH_SIZE.min(remaining);
        let new_max = current_id + batch;

        let mut val = Vec::with_capacity(8);
        val.encode_u64(new_max).unwrap();
        if let Err(e) = txn.put(self.max_partition_id_key.clone(), val).await {
            let _ = txn.rollback().await;
            return Err(e);
        }
        txn.commit().await?;
        Ok((current_id + 1, new_max))
    }

    /// Runs a read-only snapshot transaction at `read_ts`.
    ///
    /// The closure receives a [`Txn`] view backed by a snapshot transaction, so
    /// mutating operations (e.g. `add_to_partition`) will fail.
    pub async fn run_snapshot_transaction_at(
        &self,
        read_ts: Timestamp,
        f: Box<crate::store::TxnRunner<'_>>,
    ) -> Result<()> {
        let mut txn = self.client.begin_snapshot(read_ts).await?;
        // Snapshot transactions use process_cache for cross-txn caching,
        // but don't need txn_cache since each partition is visited once.
        let mut kv_txn = KvTxn::new(
            &mut *txn,
            &self.prefix,
            &self.empty_vec,
            self.partition_cache.clone(),
            self.partition_cache_index_key,
            false, // enable_txn_cache
        );
        let result = f(&mut kv_txn as &mut dyn Txn).await;
        let _ = txn.rollback().await;
        result
    }
}

#[async_trait]
impl crate::store::Store for KvStore {
    async fn run_transaction(&self, f: Box<crate::store::TxnRunner<'_>>) -> Result<()> {
        let mut txn = self.client.begin_txn().await?;
        // Write transactions deliberately do not use the process-local
        // partition cache. They must observe in-transaction mutations and keep
        // searches consistent with writes performed through this `Txn`.
        //
        // Txn-local partition caching is intentionally opt-in: it is most
        // beneficial for `Index::batch_insert`, but can significantly increase
        // memory usage for wide one-shot traversals (e.g. split fixups).
        let mut kv_txn = KvTxn::new(
            &mut *txn,
            &self.prefix,
            &self.empty_vec,
            None, // process_cache
            self.partition_cache_index_key,
            false, // enable_txn_cache
        );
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
        let id = {
            let mut allocator = self.lock_partition_id_allocator();
            allocator.try_alloc()
        };
        if let Some(id) = id {
            return Ok(id);
        }

        let _guard = self.partition_id_refill_lock.lock().await;
        let id = {
            let mut allocator = self.lock_partition_id_allocator();
            allocator.try_alloc()
        };
        if let Some(id) = id {
            return Ok(id);
        }

        let (start, max) = self.allocate_partition_id_range().await?;
        let mut allocator = self.lock_partition_id_allocator();
        allocator.set_range(start, max);
        Ok(allocator
            .try_alloc()
            .expect("allocated partition id range should not be empty"))
    }

    async fn estimate_partition_count(
        &self,
        partition_key: PartitionKey,
        max_count: usize,
    ) -> Result<usize> {
        if max_count == 0 {
            return Ok(0);
        }
        let mut txn = self.client.begin_txn().await?;
        let count_res = get_partition_hints(&mut *txn, &self.prefix, partition_key)
            .await
            .map(|(_version, count_hint)| (count_hint as usize).min(max_count));
        let _ = txn.rollback().await;
        count_res
    }

    async fn try_create_empty_partition(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
    ) -> Result<()> {
        let state_key: Key =
            encode_partition_meta_item_key(&self.prefix, partition_key, PartitionMetaItem::State)
                .into();
        let centroid_key: Key = encode_partition_meta_item_key(
            &self.prefix,
            partition_key,
            PartitionMetaItem::Centroid,
        )
        .into();
        let hints_key: Key =
            encode_partition_meta_item_key(&self.prefix, partition_key, PartitionMetaItem::Hints)
                .into();

        let mut txn = self.client.begin_txn().await?;
        let res: Result<()> = async {
            // Serialize partition creation and avoid extra RPCs: the state key is
            // the canonical lock/CAS key for a partition.
            if txn.get_for_update(state_key.clone()).await?.is_some() {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::PartitionAlreadyExists,
                ));
            }

            let state_value = encode_partition_state_value(metadata.level, &metadata.state_details);
            let centroid_value = encode_partition_centroid_value(metadata.centroid.as_ref());
            let hints_value = encode_partition_hints_value(txn.start_timestamp().version(), 0);

            txn.batch_mutate(vec![
                Mutation::Put(state_key, state_value),
                Mutation::Put(centroid_key, centroid_value),
                Mutation::Put(hints_key, hints_value),
            ])
            .await?;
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

    async fn try_delete_partition(&self, partition_key: PartitionKey) -> Result<()> {
        let start_key =
            encode_partition_meta_item_key(&self.prefix, partition_key, PartitionMetaItem::State);
        let mut txn = self.client.begin_txn().await?;
        let exists = txn.key_exists(start_key.clone().into()).await;
        let _ = txn.rollback().await;
        if !exists? {
            return Err(Error::PartitionNotFound(partition_key));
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

            let scan_result = txn
                .scan(
                    BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                    MAX_PARTITION_SIZE,
                )
                .await?;

            let dims = self.empty_vec.as_ref().len();
            let leaf_value_len = encoded_leaf_value_len(dims);

            let base_len = self.prefix.len() + PARTITION_KEY_LEN + LEVEL_LEN;
            if metadata.level != LEAF_LEVEL {
                let mut vectors = Vec::with_capacity(scan_result.len());
                let mut child_keys = Vec::with_capacity(scan_result.len());
                for tikv_client::KvPair(key, value) in scan_result {
                    // Key layout: [prefix][partition_key:u64][level:u32][child_key...].
                    let key_bytes: &[u8] = (&key).into();
                    let child_key = decode_interior_child_key(key_bytes, base_len)?;

                    let vector = decode_vector_value_owned(value).map_err(|e| {
                        Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!("failed to decode vector: {}", e),
                        )))
                    })?;
                    vectors.push(vector);
                    child_keys.push(child_key);
                }
                return Ok(Partition::new(metadata, vectors, child_keys));
            }

            let scan_len = scan_result.len();
            let mut leaf_partition = LeafRabitqPartition::new_empty(dims);
            leaf_partition.reserve(scan_len);
            let mut child_keys = Vec::with_capacity(scan_len);
            for tikv_client::KvPair(key, value) in scan_result {
                // Key layout: [prefix][partition_key:u64][level:u32][child_key...].
                // Leaf partitions use raw primary key bytes.
                let key_bytes: Vec<u8> = key.into();
                let key_bytes = Bytes::from(key_bytes);
                let (child_key, _key_len) = decode_leaf_child_key(key_bytes, base_len)?;

                let leaf_value = decode_leaf_value_rabitq(value.as_ref(), dims).map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("failed to decode leaf value: {e}"),
                    )))
                })?;
                leaf_partition.push_value(leaf_value);
                child_keys.push(child_key);
            }

            let leaf_bytes = (leaf_partition.len() as u64).saturating_mul(leaf_value_len as u64);
            crate::metrics::SPFRESH_LEAF_QUANTIZED_BYTES.observe(leaf_bytes as f64);
            Ok(Partition::new_leaf_rabitq(
                metadata,
                child_keys,
                leaf_partition,
            ))
        }
        .await;
        let _ = txn.rollback().await;
        res
    }

    async fn try_get_partition_child_partition_keys(
        &self,
        partition_key: PartitionKey,
    ) -> Result<Vec<PartitionKey>> {
        let mut txn = self.client.begin_txn().await?;
        let res: Result<Vec<PartitionKey>> = async {
            let state_key: Key =
                encode_partition_meta_item_key(&self.prefix, partition_key, PartitionMetaItem::State)
                    .into();
            let state_value = txn
                .get(state_key)
                .await?
                .ok_or(Error::PartitionNotFound(partition_key))?;
            let (level, _state_details) = decode_partition_state_value(&state_value).map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to decode partition state: {}", e),
                )))
            })?;
            if level == LEAF_LEVEL {
                return Ok(Vec::new());
            }

            let start_key = encode_start_vector_key(&self.prefix, partition_key);
            let end_key = encode_end_vector_key(&self.prefix, partition_key);
            let scan_result = txn
                .scan_keys(
                    BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                    MAX_PARTITION_SIZE,
                )
                .await?;

            // Key layout: [prefix][partition_key:u64][level:u32][child_partition_key:u64].
            let prefix_len = self.prefix.len();
            let base_len = prefix_len + PARTITION_KEY_LEN + LEVEL_LEN;
            let mut child_partition_keys = Vec::with_capacity(scan_result.len());
            for key in scan_result {
                let key_bytes: &[u8] = (&key).into();
                if key_bytes.len() < base_len {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "vector key too short in try_get_partition_child_partition_keys: {}",
                            key_bytes.len()
                        ),
                    ))));
                }

                let key_suffix = &key_bytes[base_len..];
                if key_suffix.len() != PARTITION_KEY_LEN {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "unexpected key suffix length {} in try_get_partition_child_partition_keys for partition {}",
                            key_suffix.len(),
                            partition_key
                        ),
                    ))));
                }

                let child_partition_key = PartitionKey::from_be_bytes(
                    key_suffix
                        .try_into()
                        .expect("key_suffix length checked above"),
                );
                child_partition_keys.push(child_partition_key);
            }

            Ok(child_partition_keys)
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
            let mut keys = Vec::with_capacity(to_get.len().saturating_mul(2));
            for item in to_get.iter() {
                let state_key: Key = encode_partition_meta_item_key(
                    &self.prefix,
                    item.key,
                    PartitionMetaItem::State,
                )
                .into();
                let centroid_key: Key = encode_partition_meta_item_key(
                    &self.prefix,
                    item.key,
                    PartitionMetaItem::Centroid,
                )
                .into();
                keys.push(state_key.clone());
                keys.push(centroid_key.clone());
                metadata_keys.push((state_key, centroid_key));
            }

            let found = txn.batch_get(keys).await?;
            let mut found_by_key = HashMap::with_capacity(found.len());
            for tikv_client::KvPair(key, value) in found {
                found_by_key.insert(key, value);
            }

            for (item, (state_key, centroid_key)) in to_get.iter_mut().zip(metadata_keys.into_iter())
            {
                let state_value = found_by_key.get(&state_key);
                let centroid_value = found_by_key.get(&centroid_key);
                match (state_value, centroid_value) {
                    (Some(state_value), Some(centroid_value)) => {
                        let (level, state_details) =
                            decode_partition_state_value(state_value).map_err(|e| {
                                Error::Other(Box::new(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!("failed to decode partition state: {}", e),
                                )))
                            })?;
                        let centroid =
                            decode_partition_centroid_value(centroid_value).map_err(|e| {
                                Error::Other(Box::new(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!("failed to decode partition centroid: {}", e),
                                )))
                            })?;
                        item.set_metadata(PartitionMetadata {
                            level,
                            centroid,
                            state_details,
                        });
                    }
                    (None, None) => {
                        item.set_metadata(PartitionMetadata {
                            level: INVALID_LEVEL,
                            centroid: Vector::zeros(0),
                            state_details: PartitionStateDetails::default(),
                        });
                    }
                    _ => {
                        return Err(Error::Other(Box::new(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "incomplete partition metadata for key={}: state_present={}, centroid_present={}",
                                item.key,
                                state_value.is_some(),
                                centroid_value.is_some()
                            ),
                        ))));
                    }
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
        let state_key: Key =
            encode_partition_meta_item_key(&self.prefix, partition_key, PartitionMetaItem::State)
                .into();

        let mut txn = self.client.begin_txn().await?;
        let res: Result<()> = async {
            let (level, state_details) =
                get_partition_state_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if level != expected.level || state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_update_partition_metadata",
                        partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level: level,
                        current_state_details: state_details,
                    },
                ));
            }

            let state_value = encode_partition_state_value(metadata.level, &metadata.state_details);
            let hints_mutation = build_partition_hints_put_mutation_with_delta(
                &mut *txn,
                &self.prefix,
                partition_key,
                0,
            )
            .await?;
            txn.batch_mutate(vec![Mutation::Put(state_key, state_value), hints_mutation])
                .await?;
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
            let mut states = get_partition_states_with_lock(
                &mut *txn,
                &self.prefix,
                &[if_ready_key, partition_key],
            )
            .await?;
            let (ready_level, ready_state_details) = states
                .remove(&if_ready_key)
                .ok_or(Error::PartitionNotFound(if_ready_key))?;
            let (current_level, mut current_state_details) = if if_ready_key == partition_key {
                (ready_level, ready_state_details)
            } else {
                states
                    .remove(&partition_key)
                    .ok_or(Error::PartitionNotFound(partition_key))?
            };

            if ready_state_details.state != crate::partition_meta::PartitionState::Ready {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::PartitionStateDisallows {
                        operation: "merge",
                        state: ready_state_details.state,
                    },
                ));
            }

            // Update partition to Merging state
            let state_key: Key = encode_partition_meta_item_key(
                &self.prefix,
                partition_key,
                PartitionMetaItem::State,
            )
            .into();
            if current_level != expected.level || current_state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_start_merge",
                        partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level,
                        current_state_details,
                    },
                ));
            }

            current_state_details.make_merging();
            let state_value = encode_partition_state_value(current_level, &current_state_details);
            let hints_mutation = build_partition_hints_put_mutation_with_delta(
                &mut *txn,
                &self.prefix,
                partition_key,
                0,
            )
            .await?;
            txn.batch_mutate(vec![Mutation::Put(state_key, state_value), hints_mutation])
                .await?;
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
            let (level, state_details) =
                get_partition_state_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if level != expected.level || state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_add_to_partition",
                        partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level: level,
                        current_state_details: state_details,
                    },
                ));
            }

            let mut vector_keys = Vec::with_capacity(child_keys.len());
            for child_key in child_keys {
                vector_keys.push(Key::from(encode_vector_key(
                    &self.prefix,
                    partition_key,
                    child_key,
                    level,
                )));
            }

            let mut existing_keys = std::collections::HashSet::with_capacity(vector_keys.len());
            let found = txn.batch_get(vector_keys.clone()).await?;
            for tikv_client::KvPair(key, _) in found {
                existing_keys.insert(Vec::<u8>::from(key));
            }

            let mut mutations = Vec::with_capacity(vectors.len().saturating_add(1));
            for (vec, key) in vectors.iter().zip(vector_keys.into_iter()) {
                let key_bytes: &[u8] = (&key).into();
                if existing_keys.contains(key_bytes) {
                    continue;
                }

                let key_bytes = Vec::from(key_bytes);
                let value = if level == LEAF_LEVEL {
                    crate::quantize::rabitq::encode_leaf_value_rabitq(vec.as_ref())
                } else {
                    encode_vector_value(vec.as_ref())
                };
                mutations.push(Mutation::Put(key, value));
                existing_keys.insert(key_bytes);
            }
            if mutations.is_empty() {
                return Ok(false);
            }
            let added = mutations.len();
            let delta = i64::try_from(added).unwrap_or(i64::MAX);
            let hints_mutation = build_partition_hints_put_mutation_with_delta(
                &mut *txn,
                &self.prefix,
                partition_key,
                delta,
            )
            .await?;
            mutations.push(hints_mutation);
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
            let (level, state_details) =
                get_partition_state_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if level != expected.level || state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_remove_from_partition",
                        partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level: level,
                        current_state_details: state_details,
                    },
                ));
            }

            let mut vector_keys = Vec::with_capacity(child_keys.len());
            for child_key in child_keys {
                vector_keys.push(Key::from(encode_vector_key(
                    &self.prefix,
                    partition_key,
                    child_key,
                    level,
                )));
            }

            let mut existing_keys = std::collections::HashSet::with_capacity(vector_keys.len());
            let found = txn.batch_get(vector_keys).await?;
            for tikv_client::KvPair(key, _) in found {
                existing_keys.insert(Vec::<u8>::from(key));
            }

            if existing_keys.is_empty() {
                return Ok(false);
            }

            let removed = existing_keys.len();
            let delta = i64::try_from(removed).unwrap_or(i64::MAX);
            let hints_mutation = build_partition_hints_put_mutation_with_delta(
                &mut *txn,
                &self.prefix,
                partition_key,
                -delta,
            )
            .await?;

            let mut mutations: Vec<Mutation> = existing_keys
                .into_iter()
                .map(|key_bytes| Mutation::Delete(key_bytes.into()))
                .collect();
            mutations.push(hints_mutation);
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
        self.try_move_vectors_multi_source(
            target_partition_key,
            &[MoveSourceBatch {
                source_partition_key,
                child_keys,
            }],
            expected,
        )
        .await
    }

    async fn try_move_vectors_multi_source(
        &self,
        target_partition_key: PartitionKey,
        moves: &[MoveSourceBatch<'_>],
        expected: &PartitionMetadata,
    ) -> Result<usize> {
        if moves.is_empty() {
            return Ok(0);
        }

        let mut filtered_moves = Vec::with_capacity(moves.len());
        let mut total_child_keys = 0usize;
        for to_move in moves {
            if to_move.child_keys.is_empty() || to_move.source_partition_key == target_partition_key
            {
                continue;
            }
            total_child_keys = total_child_keys.saturating_add(to_move.child_keys.len());
            filtered_moves.push(*to_move);
        }
        if filtered_moves.is_empty() {
            return Ok(0);
        }

        let mut partition_keys = Vec::with_capacity(filtered_moves.len() + 1);
        partition_keys.push(target_partition_key);
        for to_move in &filtered_moves {
            partition_keys.push(to_move.source_partition_key);
        }
        partition_keys.sort_unstable();
        partition_keys.dedup();

        let mut txn = self.client.begin_txn().await?;
        let res: Result<usize> = async {
            let mut states =
                get_partition_states_with_lock(&mut *txn, &self.prefix, &partition_keys).await?;
            let (target_level, target_state_details) = states
                .remove(&target_partition_key)
                .ok_or(Error::PartitionNotFound(target_partition_key))?;
            if target_level != expected.level || target_state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_move_vectors_multi_source",
                        partition_key: target_partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level: target_level,
                        current_state_details: target_state_details,
                    },
                ));
            }

            let mut to_check = Vec::with_capacity(total_child_keys * 2 + partition_keys.len());
            let mut source_vector_keys = Vec::with_capacity(total_child_keys);
            let mut target_vector_keys = Vec::with_capacity(total_child_keys);
            let mut move_sources = Vec::with_capacity(total_child_keys);
            for to_move in &filtered_moves {
                let source_level = states
                    .get(&to_move.source_partition_key)
                    .map(|(level, _state_details)| *level)
                    .ok_or(Error::PartitionNotFound(to_move.source_partition_key))?;
                for child_key in to_move.child_keys {
                    let source_key = encode_vector_key(
                        &self.prefix,
                        to_move.source_partition_key,
                        child_key,
                        source_level,
                    );
                    let target_key = encode_vector_key(
                        &self.prefix,
                        target_partition_key,
                        child_key,
                        target_level,
                    );
                    source_vector_keys.push(Key::from(source_key.clone()));
                    target_vector_keys.push(Key::from(target_key.clone()));
                    move_sources.push(to_move.source_partition_key);
                    to_check.push(Key::from(source_key));
                    to_check.push(Key::from(target_key));
                }
            }

            let mut hints_partition_by_key = HashMap::with_capacity(partition_keys.len());
            for partition_key in &partition_keys {
                let hints_key: Key = encode_partition_meta_item_key(
                    &self.prefix,
                    *partition_key,
                    PartitionMetaItem::Hints,
                )
                .into();
                to_check.push(hints_key.clone());
                hints_partition_by_key.insert(hints_key, *partition_key);
            }

            let mut source_values =
                HashMap::<Key, Vec<u8>>::with_capacity(source_vector_keys.len());
            let mut existing_target_keys: std::collections::HashSet<Key> =
                std::collections::HashSet::new();
            let mut count_hints_by_partition = HashMap::with_capacity(partition_keys.len());
            let found = txn.batch_get(to_check).await?;
            let prefix_len = self.prefix.len();
            let partition_key_end = prefix_len + PARTITION_KEY_LEN;
            let target_partition_key_bytes = target_partition_key.to_be_bytes();
            for tikv_client::KvPair(key, value) in found {
                if let Some(partition_key) = hints_partition_by_key.get(&key).copied() {
                    let (_version, count_hint) =
                        decode_partition_hints_value(&value).map_err(|e| {
                            Error::Other(Box::new(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("failed to decode partition hints: {}", e),
                            )))
                        })?;
                    count_hints_by_partition.insert(partition_key, count_hint);
                    continue;
                }

                let key_bytes: &[u8] = (&key).into();
                if key_bytes.len() < partition_key_end {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "vector key too short in try_move_vectors_multi_source batch_get result",
                    ))));
                }
                let key_partition_bytes = &key_bytes[prefix_len..partition_key_end];
                if key_partition_bytes == target_partition_key_bytes {
                    existing_target_keys.insert(key);
                } else {
                    source_values.insert(key, value);
                }
            }

            let mut moved = 0usize;
            let mut moved_by_source = HashMap::<PartitionKey, u32>::new();
            let mut mutations = Vec::with_capacity(
                source_vector_keys
                    .len()
                    .saturating_mul(2)
                    .saturating_add(partition_keys.len()),
            );
            let have_existing_targets = !existing_target_keys.is_empty();
            for i in 0..source_vector_keys.len() {
                let source_key = &source_vector_keys[i];
                let target_key = &target_vector_keys[i];
                if have_existing_targets && existing_target_keys.contains(target_key) {
                    continue;
                }
                let Some(vector_value) = source_values.remove(source_key) else {
                    continue;
                };

                mutations.push(Mutation::Delete(source_key.clone()));
                mutations.push(Mutation::Put(target_key.clone(), vector_value));

                moved = moved.saturating_add(1);
                moved_by_source
                    .entry(move_sources[i])
                    .and_modify(|m| *m = m.saturating_add(1))
                    .or_insert(1);
            }

            if moved > 0 {
                let data_version = txn.start_timestamp().version();
                for (source_partition_key, moved_count) in moved_by_source {
                    let old_count = count_hints_by_partition
                        .get(&source_partition_key)
                        .copied()
                        .unwrap_or(0);
                    let new_count = old_count.saturating_sub(moved_count);
                    mutations.push(build_partition_hints_put_mutation(
                        &self.prefix,
                        source_partition_key,
                        data_version,
                        new_count,
                    ));
                }

                let moved_u32 = u32::try_from(moved).unwrap_or(u32::MAX);
                let old_target_count = count_hints_by_partition
                    .get(&target_partition_key)
                    .copied()
                    .unwrap_or(0);
                let new_target_count = old_target_count.saturating_add(moved_u32);
                mutations.push(build_partition_hints_put_mutation(
                    &self.prefix,
                    target_partition_key,
                    data_version,
                    new_target_count,
                ));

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

    async fn try_copy_vectors_by_child_keys(
        &self,
        source_partition_key: PartitionKey,
        target_partition_key: PartitionKey,
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<usize> {
        if child_keys.is_empty() || source_partition_key == target_partition_key {
            return Ok(0);
        }

        let mut txn = self.client.begin_txn().await?;
        let res: Result<usize> = async {
            let mut states = get_partition_states_with_lock(
                &mut *txn,
                &self.prefix,
                &[source_partition_key, target_partition_key],
            )
            .await?;
            let (source_level, _source_state_details) = states
                .remove(&source_partition_key)
                .ok_or(Error::PartitionNotFound(source_partition_key))?;
            let (target_level, target_state_details) = states
                .remove(&target_partition_key)
                .ok_or(Error::PartitionNotFound(target_partition_key))?;
            if target_level != expected.level || target_state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_copy_vectors_by_child_keys",
                        partition_key: target_partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level: target_level,
                        current_state_details: target_state_details,
                    },
                ));
            }

            let mut source_vector_keys = Vec::with_capacity(child_keys.len());
            let mut target_vector_keys = Vec::with_capacity(child_keys.len());
            let mut to_check = Vec::with_capacity(child_keys.len() * 2 + 1);
            for child_key in child_keys {
                let source_vector_key =
                    encode_vector_key(&self.prefix, source_partition_key, child_key, source_level);
                let target_vector_key =
                    encode_vector_key(&self.prefix, target_partition_key, child_key, target_level);
                source_vector_keys.push(Key::from(source_vector_key.clone()));
                target_vector_keys.push(Key::from(target_vector_key.clone()));
                to_check.push(Key::from(source_vector_key));
                to_check.push(Key::from(target_vector_key));
            }

            let target_hints_key: Key = encode_partition_meta_item_key(
                &self.prefix,
                target_partition_key,
                PartitionMetaItem::Hints,
            )
            .into();
            to_check.push(target_hints_key.clone());

            let mut source_values =
                HashMap::<Key, Vec<u8>>::with_capacity(source_vector_keys.len());
            let mut existing_target_keys: std::collections::HashSet<Key> =
                std::collections::HashSet::new();
            let found = txn.batch_get(to_check).await?;
            let mut target_count_hint = None;
            let prefix_len = self.prefix.len();
            let partition_key_end = prefix_len + PARTITION_KEY_LEN;
            let source_partition_key_bytes = source_partition_key.to_be_bytes();
            let target_partition_key_bytes = target_partition_key.to_be_bytes();
            for tikv_client::KvPair(key, value) in found {
                if key == target_hints_key {
                    let (_version, count_hint) =
                        decode_partition_hints_value(&value).map_err(|e| {
                            Error::Other(Box::new(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("failed to decode partition hints: {}", e),
                            )))
                        })?;
                    target_count_hint = Some(count_hint);
                    continue;
                }

                let key_bytes: &[u8] = (&key).into();
                if key_bytes.len() < partition_key_end {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "vector key too short in try_copy_vectors_by_child_keys batch_get result",
                    ))));
                }
                let key_partition_bytes = &key_bytes[prefix_len..partition_key_end];
                if key_partition_bytes == target_partition_key_bytes {
                    existing_target_keys.insert(key);
                } else if key_partition_bytes == source_partition_key_bytes {
                    source_values.insert(key, value);
                } else {
                    return Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "unexpected key in try_copy_vectors_by_child_keys batch_get result",
                    ))));
                }
            }

            let mut copied = 0usize;
            let mut mutations = Vec::with_capacity(child_keys.len().saturating_add(1));
            let have_existing_targets = !existing_target_keys.is_empty();
            for i in 0..child_keys.len() {
                let source_key = &source_vector_keys[i];
                let target_key = &target_vector_keys[i];
                if have_existing_targets && existing_target_keys.contains(target_key) {
                    continue;
                }
                let Some(vector_value) = source_values.remove(source_key) else {
                    continue;
                };

                mutations.push(Mutation::Put(target_key.clone(), vector_value));
                copied = copied.saturating_add(1);
            }

            if copied > 0 {
                let data_version = txn.start_timestamp().version();
                let copied_u32 = u32::try_from(copied).unwrap_or(u32::MAX);
                let new_target_count_hint =
                    target_count_hint.unwrap_or(0).saturating_add(copied_u32);
                mutations.push(build_partition_hints_put_mutation(
                    &self.prefix,
                    target_partition_key,
                    data_version,
                    new_target_count_hint,
                ));
                txn.batch_mutate(mutations).await?;
            }
            Ok(copied)
        }
        .await;
        match res {
            Ok(copied) => {
                if copied > 0 {
                    txn.commit().await?;
                } else {
                    let _ = txn.rollback().await;
                }
                Ok(copied)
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
            let (level, state_details) =
                get_partition_state_with_lock(&mut *txn, &self.prefix, partition_key).await?;

            if level != expected.level || state_details != expected.state_details {
                return Err(Error::ConditionFailed(
                    crate::store_error::ConditionFailedReason::InvalidStateTransition {
                        operation: "try_clear_partition",
                        partition_key,
                        expected_level: expected.level,
                        expected_state_details: expected.state_details,
                        current_level: level,
                        current_state_details: state_details,
                    },
                ));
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
                let data_version = txn.start_timestamp().version();
                let mut mutations = Vec::with_capacity(count.saturating_add(1));
                mutations.extend(scan_result.into_iter().map(Mutation::Delete));
                mutations.push(build_partition_hints_put_mutation(
                    &self.prefix,
                    partition_key,
                    data_version,
                    0,
                ));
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

impl KvStore {
    pub(crate) async fn run_transaction_typed<T, F>(&self, f: F) -> Result<T>
    where
        F: for<'a> FnOnce(&'a mut dyn Txn) -> crate::store::BoxFuture<'a, Result<T>>
            + Send
            + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = tokio::sync::oneshot::channel::<T>();

        crate::store::Store::run_transaction(
            self,
            Box::new(move |txn| {
                Box::pin(async move {
                    let result = f(txn).await?;
                    let _ = tx.send(result);
                    Ok(())
                })
            }),
        )
        .await?;

        rx.await.map_err(|_| {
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
    use tikv_client::Timestamp;

    use super::*;
    use crate::{
        DistanceMetric, Vector,
        childkey::ChildKey,
        encoding::{PartitionMetaItem, encode_index_key_prefix, encode_partition_meta_item_key},
        kv_client_mock::MockKvTxnClient,
        partition_meta::{INVALID_LEVEL, PartitionMetadata, PartitionState, SECOND_LEVEL},
        store::{MoveSourceBatch, PartitionMetadataToGet, PartitionToSearch, Store},
        store_error::Error,
        test_util::{default_partition_to_search, new_ready_leaf_metadata, search_set_with_limit},
        txn::{AppliedBaseTs, IncrementalOwnerLease, IndexState, Txn},
    };

    async fn new_mock_store() -> KvStore {
        crate::test_util::new_mock_store(3).await
    }

    fn new_metadata_for_test(_partition_key: PartitionKey) -> PartitionMetadata {
        new_ready_leaf_metadata(3)
    }

    async fn run_snapshot_txn_typed<T, F>(store: &KvStore, read_ts: Timestamp, f: F) -> Result<T>
    where
        F: for<'a> FnOnce(&'a mut dyn Txn) -> crate::store::BoxFuture<'a, Result<T>>
            + Send
            + 'static,
        T: Send + 'static,
    {
        let (tx, rx) = tokio::sync::oneshot::channel::<T>();
        store
            .run_snapshot_transaction_at(
                read_ts,
                Box::new(move |txn| {
                    Box::pin(async move {
                        let result = f(txn).await?;
                        let _ = tx.send(result);
                        Ok(())
                    })
                }),
            )
            .await?;

        rx.await.map_err(|_| {
            Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::Other,
                "snapshot transaction did not return a result",
            )))
        })
    }

    #[test]
    fn test_max_partition_id_key() {
        let prefix = vec![1, 2, 3];
        let key: Vec<u8> = KvStore::max_partition_id_key(&prefix).into();
        assert_eq!(key, vec![1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    }

    #[tokio::test]
    async fn test_applied_base_ts_visibility_across_commit_and_rollback() {
        let committed_store = new_mock_store().await;
        let committed_value = AppliedBaseTs(42);
        let initial_value = committed_store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    let before = txn.get_applied_base_ts().await?;
                    txn.put_applied_base_ts(committed_value).await?;
                    Ok(before)
                })
            })
            .await
            .unwrap();
        assert_eq!(initial_value, None);
        assert_eq!(
            committed_store
                .run_transaction_typed(|txn| Box::pin(
                    async move { txn.get_applied_base_ts().await }
                ))
                .await
                .unwrap(),
            Some(committed_value)
        );

        let rolled_back_store = new_mock_store().await;
        let rollback_res = Store::run_transaction(
            &rolled_back_store,
            Box::new(|txn| {
                Box::pin(async move {
                    txn.put_applied_base_ts(AppliedBaseTs(99)).await?;
                    Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "force rollback",
                    ))))
                })
            }),
        )
        .await;
        assert!(rollback_res.is_err());
        assert_eq!(
            rolled_back_store
                .run_transaction_typed(|txn| Box::pin(
                    async move { txn.get_applied_base_ts().await }
                ))
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn test_index_state_visibility_across_commit_and_rollback() {
        let committed_store = new_mock_store().await;
        let initial_value = committed_store
            .run_transaction_typed(|txn| {
                Box::pin(async move {
                    let before = txn.get_index_state().await?;
                    txn.put_index_state(IndexState::Ready).await?;
                    Ok(before)
                })
            })
            .await
            .unwrap();
        assert_eq!(initial_value, None);
        assert_eq!(
            committed_store
                .run_transaction_typed(|txn| Box::pin(async move { txn.get_index_state().await }))
                .await
                .unwrap(),
            Some(IndexState::Ready)
        );

        let rolled_back_store = new_mock_store().await;
        let rollback_res = Store::run_transaction(
            &rolled_back_store,
            Box::new(|txn| {
                Box::pin(async move {
                    txn.put_index_state(IndexState::NeedsRebuild).await?;
                    Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "force rollback",
                    ))))
                })
            }),
        )
        .await;
        assert!(rollback_res.is_err());
        assert_eq!(
            rolled_back_store
                .run_transaction_typed(|txn| Box::pin(async move { txn.get_index_state().await }))
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn test_incremental_owner_lease_visibility_across_commit_and_rollback() {
        let committed_store = new_mock_store().await;
        let lease = IncrementalOwnerLease {
            owner_id: 7,
            lease_expire_ts: 11,
        };
        committed_store
            .run_transaction_typed(move |txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(lease).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        assert_eq!(
            committed_store
                .run_transaction_typed(|txn| {
                    Box::pin(async move { txn.get_incremental_owner_lease().await })
                })
                .await
                .unwrap(),
            Some(lease)
        );

        let rolled_back_store = new_mock_store().await;
        let rollback_res = Store::run_transaction(
            &rolled_back_store,
            Box::new(|txn| {
                Box::pin(async move {
                    txn.put_incremental_owner_lease(IncrementalOwnerLease {
                        owner_id: 17,
                        lease_expire_ts: 19,
                    })
                    .await?;
                    Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "force rollback",
                    ))))
                })
            }),
        )
        .await;
        assert!(rollback_res.is_err());
        assert_eq!(
            rolled_back_store
                .run_transaction_typed(|txn| {
                    Box::pin(async move { txn.get_incremental_owner_lease().await })
                })
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn test_snapshot_meta_reads_follow_mvcc_and_snapshot_meta_writes_fail() {
        let store = new_mock_store().await;
        store
            .run_transaction_typed(|txn| {
                Box::pin(async move {
                    txn.put_applied_base_ts(AppliedBaseTs(10)).await?;
                    txn.put_index_state(IndexState::Building).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        let read_ts = store.client.current_timestamp().await.unwrap();
        store
            .run_transaction_typed(|txn| {
                Box::pin(async move {
                    txn.put_applied_base_ts(AppliedBaseTs(20)).await?;
                    txn.put_index_state(IndexState::Ready).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        assert_eq!(
            store.get_applied_base_ts_at(read_ts.clone()).await.unwrap(),
            Some(AppliedBaseTs(10))
        );
        assert_eq!(
            store.get_index_state_at(read_ts.clone()).await.unwrap(),
            Some(IndexState::Building)
        );
        assert_eq!(
            store.get_search_metadata_at(read_ts.clone()).await.unwrap(),
            IndexSearchMetadata {
                applied_base_ts: Some(AppliedBaseTs(10)),
                index_state: Some(IndexState::Building),
            }
        );

        let err = run_snapshot_txn_typed(&store, read_ts.clone(), |txn| {
            Box::pin(async move {
                txn.put_applied_base_ts(AppliedBaseTs(30)).await?;
                Ok(())
            })
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("snapshot transaction"),
            "unexpected error: {}",
            err
        );

        let err = run_snapshot_txn_typed(&store, read_ts.clone(), |txn| {
            Box::pin(async move {
                txn.put_index_state(IndexState::NeedsRebuild).await?;
                Ok(())
            })
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("snapshot transaction"),
            "unexpected error: {}",
            err
        );

        let err = run_snapshot_txn_typed(&store, read_ts, |txn| {
            Box::pin(async move {
                txn.put_incremental_owner_lease(IncrementalOwnerLease {
                    owner_id: 1,
                    lease_expire_ts: 2,
                })
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("snapshot transaction"),
            "unexpected error: {}",
            err
        );
    }

    #[tokio::test]
    async fn test_new_does_not_enable_process_cache_by_default() {
        let store = KvStore::new(Box::new(MockKvTxnClient::new()), 1, 1, 1, 3)
            .await
            .unwrap();

        assert!(store.partition_cache.is_none());
    }

    #[test]
    fn test_open_existing_does_not_enable_process_cache_by_default() {
        let store = KvStore::open_existing(Box::new(MockKvTxnClient::new()), 1, 1, 1, 3).unwrap();

        assert!(store.partition_cache.is_none());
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
                    let vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
                    let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
                    txn.add_to_partition(p_key_cloned, metadata.level, vec.as_ref(), child_key)
                        .await?;
                    Ok(())
                })
            }))
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.count(), 1);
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
                Box::pin(async move {
                    let vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
                    let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
                    txn.add_to_partition(p_key_cloned, metadata.level, vec.as_ref(), child_key)
                        .await?;
                    Err(Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "test",
                    ))))
                })
            }))
            .await;
        assert!(res.is_err());

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.count(), 0);
    }

    #[tokio::test]
    async fn test_run_snapshot_transaction_reads_latest_partition_data() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        let first_vector = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let second_vector = Vector::copy_from_f32(&[4.0, 5.0, 6.0]);
        let first_child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        let second_child_key = ChildKey::VectorKey(Bytes::from(vec![2]));

        store
            .try_add_to_partition(
                p_key,
                std::slice::from_ref(&first_vector),
                std::slice::from_ref(&first_child_key),
                &metadata,
            )
            .await
            .unwrap();
        store
            .try_add_to_partition(
                p_key,
                std::slice::from_ref(&second_vector),
                std::slice::from_ref(&second_child_key),
                &metadata,
            )
            .await
            .unwrap();

        let expected_key = second_child_key.clone();
        let read_ts = store.client.current_timestamp().await.unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        store
            .run_snapshot_transaction_at(
                read_ts,
                Box::new(move |txn| {
                    Box::pin(async move {
                        let mut to_search = [PartitionToSearch {
                            level: metadata.level,
                            state_details: metadata.state_details,
                            ..default_partition_to_search(p_key)
                        }];
                        let mut search_set = search_set_with_limit(10);
                        let query = Vector::copy_from_f32(&[4.0, 5.0, 6.0]);

                        txn.search_partitions(
                            &mut to_search,
                            query.as_ref(),
                            &mut search_set,
                            DistanceMetric::L2Squared,
                        )
                        .await?;

                        let top_child_key = search_set.pop_best_result().map(|r| r.child_key);
                        let _ = tx.send((to_search[0].count, top_child_key));
                        Ok(())
                    })
                }),
            )
            .await
            .unwrap();
        let (count, top_child_key) = rx.await.unwrap();

        assert_eq!(count, 2);
        assert_eq!(top_child_key, Some(expected_key));
    }

    #[tokio::test]
    async fn test_make_partition_key() {
        let store = new_mock_store().await;
        let key1 = store.make_partition_key().await.unwrap();
        assert_eq!(key1, 2);
        let key2 = store.make_partition_key().await.unwrap();
        assert_eq!(key2, 3);
    }

    #[tokio::test]
    async fn test_make_partition_key_recovers_after_allocator_lock_poisoning() {
        let store = new_mock_store().await;

        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = store.partition_id_allocator.lock().unwrap();
            panic!("poison partition_id_allocator");
        }));
        assert!(res.is_err());

        let key1 = store.make_partition_key().await.unwrap();
        assert_eq!(key1, 2);
        let key2 = store.make_partition_key().await.unwrap();
        assert_eq!(key2, 3);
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
                &[Vector::copy_from_f32(&[1.0, 2.0, 3.0])],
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
        assert!(matches!(res, Err(Error::ConditionFailed(_))));

        // Get
        let part = store.try_get_partition(p_key).await.unwrap();
        assert!(part.metadata().equal(&metadata));
        assert_eq!(part.count(), 0);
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
            Vector::copy_from_f32(&[1.0, 2.0, 3.0]),
            Vector::copy_from_f32(&[2.0, 3.0, 4.0]),
            Vector::copy_from_f32(&[3.0, 4.0, 5.0]),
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
        assert_eq!(part.count(), vectors.len());
        assert!(part.vectors().is_empty());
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
    async fn test_try_get_partition_rejects_malformed_vector_key_for_interior_partition() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 1)
            .await
            .unwrap();

        let p_key = 1;
        let metadata = PartitionMetadata::new_ready(SECOND_LEVEL, Vector::copy_from_f32(&[0.0]));
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        // Insert a malformed vector key that is missing its child-key suffix.
        // `try_get_partition` should reject this key without panicking.
        let key: tikv_client::Key =
            crate::encoding::encode_start_vector_key(&store.prefix, p_key).into();
        let value = crate::encoding::encode_vector_value(crate::VectorRef::from_f32(&[1.0]));
        client.data.lock().unwrap().insert(key, value);

        let res = store.try_get_partition(p_key).await;
        assert!(matches!(res, Err(Error::Other(_))));
    }

    #[tokio::test]
    async fn test_try_get_partition_rejects_invalid_leaf_value_encoding() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();

        let p_key = 1;
        let metadata = new_metadata_for_test(p_key);
        store
            .try_create_empty_partition(p_key, &metadata)
            .await
            .unwrap();

        // Write a RaBitQ-encoded leaf entry via the store API.
        let vector = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        store
            .try_add_to_partition(
                p_key,
                std::slice::from_ref(&vector),
                std::slice::from_ref(&child_key),
                &metadata,
            )
            .await
            .unwrap();

        // Inject an invalid leaf value encoding for a different key.
        let invalid_key = ChildKey::VectorKey(Bytes::from(vec![2]));
        let key: tikv_client::Key =
            crate::encoding::encode_vector_key(&store.prefix, p_key, &invalid_key, metadata.level)
                .into();
        let value =
            crate::encoding::encode_vector_value(crate::VectorRef::from_f32(&[4.0, 5.0, 6.0]));
        client.data.lock().unwrap().insert(key, value);

        let res = store.try_get_partition(p_key).await;
        match res {
            Err(Error::Other(e)) => {
                assert!(e.to_string().contains("leaf value length mismatch"));
            }
            Err(e) => panic!("expected leaf-encoding error, got {}", e),
            Ok(_) => panic!("expected leaf-encoding error, got Ok"),
        }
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
        assert!(matches!(res, Err(Error::PartitionNotFound(pk)) if pk == p_key));
    }

    #[tokio::test]
    async fn test_try_delete_partition_missing() {
        let store = new_mock_store().await;
        let res = store.try_delete_partition(42).await;
        assert!(matches!(res, Err(Error::PartitionNotFound(pk)) if pk == 42));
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
        assert!(matches!(res, Err(Error::ConditionFailed(_))));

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
        assert!(matches!(res, Err(Error::ConditionFailed(_))));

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
    async fn test_try_start_merge_acquires_partition_metadata_locks_in_key_order() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();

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

        // Acquire locks for partitions out of key order; the implementation must
        // still lock metadata keys in canonical order.
        client.clear_for_update_trace();
        store
            .try_start_merge(p_key2, &metadata2, p_key1)
            .await
            .unwrap();

        let locks = client.take_for_update_trace();
        let prefix = encode_index_key_prefix(1, 1, 1);
        let key1: Key =
            encode_partition_meta_item_key(&prefix, p_key1, PartitionMetaItem::State).into();
        let key2: Key =
            encode_partition_meta_item_key(&prefix, p_key2, PartitionMetaItem::State).into();
        assert_eq!(locks, vec![key1, key2]);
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

        let vectors = [Vector::copy_from_f32(&[1.0, 2.0, 3.0])];
        let child_keys = [ChildKey::VectorKey(Bytes::from(vec![1]))];

        // Add
        let added = store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();
        assert!(added);
        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.count(), 1);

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
        assert_eq!(part.count(), 0);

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

        let vec1 = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let vec2 = Vector::copy_from_f32(&[2.0, 3.0, 4.0]);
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
        assert_eq!(part1.count(), 0);
        let part2 = store.try_get_partition(p_key2).await.unwrap();
        assert_eq!(part2.count(), 2);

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
    async fn test_try_move_vectors_multi_source() {
        let store = new_mock_store().await;
        let source1 = 1;
        let source2 = 2;
        let target = 3;
        let metadata1 = new_metadata_for_test(source1);
        let metadata2 = new_metadata_for_test(source2);
        let metadata_target = new_metadata_for_test(target);

        store
            .try_create_empty_partition(source1, &metadata1)
            .await
            .unwrap();
        store
            .try_create_empty_partition(source2, &metadata2)
            .await
            .unwrap();
        store
            .try_create_empty_partition(target, &metadata_target)
            .await
            .unwrap();

        let vec1 = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let vec2 = Vector::copy_from_f32(&[2.0, 3.0, 4.0]);
        let key1 = ChildKey::VectorKey(Bytes::from(vec![11]));
        let key2 = ChildKey::VectorKey(Bytes::from(vec![22]));
        store
            .try_add_to_partition(
                source1,
                std::slice::from_ref(&vec1),
                std::slice::from_ref(&key1),
                &metadata1,
            )
            .await
            .unwrap();
        store
            .try_add_to_partition(
                source2,
                std::slice::from_ref(&vec2),
                std::slice::from_ref(&key2),
                &metadata2,
            )
            .await
            .unwrap();

        let batches = [
            MoveSourceBatch {
                source_partition_key: source1,
                child_keys: std::slice::from_ref(&key1),
            },
            MoveSourceBatch {
                source_partition_key: source2,
                child_keys: std::slice::from_ref(&key2),
            },
        ];
        let moved = store
            .try_move_vectors_multi_source(target, &batches, &metadata_target)
            .await
            .unwrap();
        assert_eq!(moved, 2);

        let source1_partition = store.try_get_partition(source1).await.unwrap();
        assert_eq!(source1_partition.count(), 0);
        let source2_partition = store.try_get_partition(source2).await.unwrap();
        assert_eq!(source2_partition.count(), 0);
        let target_partition = store.try_get_partition(target).await.unwrap();
        assert_eq!(target_partition.count(), 2);
    }

    #[tokio::test]
    async fn test_try_move_vectors_multi_source_acquires_partition_metadata_locks_once_in_key_order()
     {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();

        let source1 = 1;
        let source2 = 2;
        let target = 3;
        let metadata1 = new_metadata_for_test(source1);
        let metadata2 = new_metadata_for_test(source2);
        let metadata_target = new_metadata_for_test(target);

        store
            .try_create_empty_partition(source1, &metadata1)
            .await
            .unwrap();
        store
            .try_create_empty_partition(source2, &metadata2)
            .await
            .unwrap();
        store
            .try_create_empty_partition(target, &metadata_target)
            .await
            .unwrap();

        let vec1 = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let vec2 = Vector::copy_from_f32(&[2.0, 3.0, 4.0]);
        let key1 = ChildKey::VectorKey(Bytes::from(vec![31]));
        let key2 = ChildKey::VectorKey(Bytes::from(vec![32]));
        store
            .try_add_to_partition(
                source1,
                std::slice::from_ref(&vec1),
                std::slice::from_ref(&key1),
                &metadata1,
            )
            .await
            .unwrap();
        store
            .try_add_to_partition(
                source2,
                std::slice::from_ref(&vec2),
                std::slice::from_ref(&key2),
                &metadata2,
            )
            .await
            .unwrap();

        client.clear_for_update_trace();
        let batches = [
            MoveSourceBatch {
                source_partition_key: source2,
                child_keys: std::slice::from_ref(&key2),
            },
            MoveSourceBatch {
                source_partition_key: source1,
                child_keys: std::slice::from_ref(&key1),
            },
        ];
        let moved = store
            .try_move_vectors_multi_source(target, &batches, &metadata_target)
            .await
            .unwrap();
        assert_eq!(moved, 2);

        let locks = client.take_for_update_trace();
        let prefix = encode_index_key_prefix(1, 1, 1);
        let key1: Key =
            encode_partition_meta_item_key(&prefix, source1, PartitionMetaItem::State).into();
        let key2: Key =
            encode_partition_meta_item_key(&prefix, source2, PartitionMetaItem::State).into();
        let key3: Key =
            encode_partition_meta_item_key(&prefix, target, PartitionMetaItem::State).into();
        assert_eq!(locks, vec![key1, key2, key3]);
    }

    #[tokio::test]
    async fn test_try_move_vectors_reuses_source_value_bytes() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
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

        let source_vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let mismatched_vec = Vector::copy_from_f32(&[9.0, 8.0, 7.0]);
        let key = ChildKey::VectorKey(Bytes::from(vec![99]));

        store
            .try_add_to_partition(
                p_key1,
                std::slice::from_ref(&source_vec),
                std::slice::from_ref(&key),
                &metadata1,
            )
            .await
            .unwrap();

        let source_vector_key: Key =
            crate::encoding::encode_vector_key(&store.prefix, p_key1, &key, metadata1.level).into();
        let target_vector_key: Key =
            crate::encoding::encode_vector_key(&store.prefix, p_key2, &key, metadata2.level).into();
        let source_value_before = client
            .data
            .lock()
            .unwrap()
            .get(&source_vector_key)
            .cloned()
            .expect("source value missing");

        let mismatched_ref = mismatched_vec.as_ref();
        let moved = store
            .try_move_vectors(
                p_key1,
                p_key2,
                std::slice::from_ref(&mismatched_ref),
                std::slice::from_ref(&key),
                &metadata2,
            )
            .await
            .unwrap();
        assert_eq!(moved, 1);

        let target_value_after = client
            .data
            .lock()
            .unwrap()
            .get(&target_vector_key)
            .cloned()
            .expect("target value missing");
        assert_eq!(target_value_after, source_value_before);

        let mismatched_encoded = crate::quantize::rabitq::encode_leaf_value_rabitq(mismatched_ref);
        assert_ne!(target_value_after, mismatched_encoded);
    }

    #[tokio::test]
    async fn test_try_copy_vectors_by_child_keys_reuses_source_value_bytes() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let source_partition_key = 1;
        let target_partition_key = 2;
        let source_metadata = new_metadata_for_test(source_partition_key);
        let target_metadata = new_metadata_for_test(target_partition_key);

        store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();
        store
            .try_create_empty_partition(target_partition_key, &target_metadata)
            .await
            .unwrap();

        let source_vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let key = ChildKey::VectorKey(Bytes::from(vec![7]));
        store
            .try_add_to_partition(
                source_partition_key,
                std::slice::from_ref(&source_vec),
                std::slice::from_ref(&key),
                &source_metadata,
            )
            .await
            .unwrap();

        let source_vector_key: Key = crate::encoding::encode_vector_key(
            &store.prefix,
            source_partition_key,
            &key,
            source_metadata.level,
        )
        .into();
        let target_vector_key: Key = crate::encoding::encode_vector_key(
            &store.prefix,
            target_partition_key,
            &key,
            target_metadata.level,
        )
        .into();
        let source_value_before = client
            .data
            .lock()
            .unwrap()
            .get(&source_vector_key)
            .cloned()
            .expect("source value missing");

        let copied = store
            .try_copy_vectors_by_child_keys(
                source_partition_key,
                target_partition_key,
                std::slice::from_ref(&key),
                &target_metadata,
            )
            .await
            .unwrap();
        assert_eq!(copied, 1);

        let target_value_after = client
            .data
            .lock()
            .unwrap()
            .get(&target_vector_key)
            .cloned()
            .expect("target value missing");
        assert_eq!(target_value_after, source_value_before);

        let copied_again = store
            .try_copy_vectors_by_child_keys(
                source_partition_key,
                target_partition_key,
                std::slice::from_ref(&key),
                &target_metadata,
            )
            .await
            .unwrap();
        assert_eq!(copied_again, 0);
    }

    #[tokio::test]
    async fn test_try_copy_vectors_by_child_keys_does_not_overwrite_existing_target() {
        let store = new_mock_store().await;
        let source_partition_key = 1;
        let target_partition_key = 2;
        let source_metadata = new_metadata_for_test(source_partition_key);
        let target_metadata = new_metadata_for_test(target_partition_key);

        store
            .try_create_empty_partition(source_partition_key, &source_metadata)
            .await
            .unwrap();
        store
            .try_create_empty_partition(target_partition_key, &target_metadata)
            .await
            .unwrap();

        let key = ChildKey::VectorKey(Bytes::from(vec![9]));
        let source_vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let target_vec = Vector::copy_from_f32(&[9.0, 8.0, 7.0]);
        store
            .try_add_to_partition(
                source_partition_key,
                std::slice::from_ref(&source_vec),
                std::slice::from_ref(&key),
                &source_metadata,
            )
            .await
            .unwrap();
        store
            .try_add_to_partition(
                target_partition_key,
                std::slice::from_ref(&target_vec),
                std::slice::from_ref(&key),
                &target_metadata,
            )
            .await
            .unwrap();

        let copied = store
            .try_copy_vectors_by_child_keys(
                source_partition_key,
                target_partition_key,
                std::slice::from_ref(&key),
                &target_metadata,
            )
            .await
            .unwrap();
        assert_eq!(copied, 0);

        let target_vector_key: Key = crate::encoding::encode_vector_key(
            &store.prefix,
            target_partition_key,
            &key,
            target_metadata.level,
        )
        .into();
        let target_value_after = store
            .client
            .begin_txn()
            .await
            .unwrap()
            .get(target_vector_key.clone())
            .await
            .unwrap()
            .expect("target value missing");

        let expected_target_value =
            crate::quantize::rabitq::encode_leaf_value_rabitq(target_vec.as_ref());
        assert_eq!(target_value_after, expected_target_value);
    }

    #[tokio::test]
    async fn test_try_move_vectors_acquires_partition_metadata_locks_in_key_order() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();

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

        let vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
        let child_key = ChildKey::VectorKey(Bytes::from(vec![42]));
        store
            .try_add_to_partition(p_key2, &[vec.clone()], &[child_key.clone()], &metadata2)
            .await
            .unwrap();

        // Lock metadata keys out of order; the implementation must lock in a
        // canonical order to avoid deadlocks when moves race.
        client.clear_for_update_trace();
        let moved = store
            .try_move_vectors(p_key2, p_key1, &[vec.as_ref()], &[child_key], &metadata1)
            .await
            .unwrap();
        assert_eq!(moved, 1);

        let locks = client.take_for_update_trace();
        let prefix = encode_index_key_prefix(1, 1, 1);
        let key1: Key =
            encode_partition_meta_item_key(&prefix, p_key1, PartitionMetaItem::State).into();
        let key2: Key =
            encode_partition_meta_item_key(&prefix, p_key2, PartitionMetaItem::State).into();
        assert_eq!(locks, vec![key1, key2]);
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

        let vectors = [
            Vector::copy_from_f32(&[1.0, 2.0, 3.0]),
            Vector::copy_from_f32(&[2.0, 3.0, 4.0]),
        ];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.count(), 2);

        let count = store
            .try_clear_partition(p_key, part.metadata())
            .await
            .unwrap();
        assert_eq!(count, 2);

        let part = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(part.count(), 0);
    }
}
