// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    convert::TryInto,
    sync::Arc,
};

use async_trait::async_trait;
use bytes::Bytes;
use tikv_client::{BoundRange, Key, TimestampExt, transaction::Mutation};

use crate::{
    DistanceMetric, Vector, VectorRef,
    cache_eviction::{QueueEvictAction, QueuesByLevel, evict_one_from_queue},
    childkey::ChildKey,
    encoding::{
        PartitionMetaItem, decode_applied_base_ts_value, decode_incremental_owner_lease_value,
        decode_index_state_value, decode_partition_centroid_value, decode_partition_hints_value,
        decode_partition_state_value, decode_vector_value_owned, encode_applied_base_ts_value,
        encode_end_vector_key, encode_incremental_owner_lease_value, encode_index_metadata_key,
        encode_index_state_value, encode_partition_centroid_value, encode_partition_hints_value,
        encode_partition_meta_item_key, encode_partition_state_value, encode_prefix_vector_key,
        encode_start_vector_key, encode_vector_key, encode_vector_value,
    },
    index_manager::IndexKey,
    index_meta::IndexMetaItem,
    kv_txn_client::KvClientTxnTrait,
    partition::{LeafRabitqPartition, MAX_PARTITION_SIZE, Partition, ROOT_KEY},
    partition_cache::PartitionCache,
    partition_meta::{
        INVALID_LEVEL, LEAF_LEVEL, LEVEL_LEN, Level, PARTITION_KEY_LEN, PartitionKey,
        PartitionMetadata, PartitionStateDetails, SECOND_LEVEL,
    },
    quantize::rabitq::{decode_leaf_value_rabitq, encoded_leaf_value_len},
    search_set::SearchSet,
    store::PartitionToSearch,
    store_error::{Error, is_key_already_exists_error},
    txn::{
        AddToPartitionsBatchOutcome, AppliedBaseTs, BatchRejectedPartition, IncrementalOwnerLease,
        IndexState, PartitionBatch, Txn,
    },
    vector_key_decode::{decode_interior_child_key, decode_leaf_child_key},
};

fn invalid_partition_metadata_error(message: impl Into<String>) -> Error {
    Error::Other(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    )))
}

fn invalid_index_metadata_error(message: impl Into<String>) -> Error {
    Error::Other(Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message.into(),
    )))
}

#[inline]
const fn level_is_leaf_label(level: Level) -> &'static str {
    if level == LEAF_LEVEL { "true" } else { "false" }
}

pub struct KvTxn<'a> {
    pub txn: &'a mut dyn KvClientTxnTrait,
    pub prefix: &'a [u8],
    pub empty_vec: &'a Vector,
    process_cache: Option<Arc<PartitionCache>>,
    process_cache_index_key: IndexKey,
    /// Whether snapshot searches should validate process-local cache hits via
    /// `PartitionMetaItem::Hints` (`Hints.data_version`).
    ///
    /// When disabled, cached partitions are used directly without reading
    /// hints. This is only correctness-safe when the index is guaranteed
    /// immutable for the lifetime of this transaction.
    validate_process_cache_data_version: bool,
    /// Per-transaction cache for decoded partition state (`level` +
    /// `state_details`) read under a metadata lock.
    ///
    /// This is intentionally independent of `TxnPartitionCache`:
    /// - `TxnPartitionCache` stores full decoded [`Partition`] objects and is
    ///   invalidated on writes.
    /// - Partition state is read/locked frequently (e.g. for fixup scheduling)
    ///   and typically does not change as part of vector add/remove operations.
    ///
    /// This cache is only populated for "locked" reads (`for_update=true` or
    /// equivalent). Best-effort reads (`for_update=false`) may observe stale
    /// state and should not grow the cache.
    ///
    /// Keeping a dedicated cache avoids repeated reads of the same metadata
    /// key within a transaction without tying correctness to partition-cache
    /// invalidation behavior.
    partition_state_cache: HashMap<PartitionKey, (Level, PartitionStateDetails)>,
    /// Per-transaction cache for partitions. Only enabled for write
    /// transactions (batch_insert) where multiple records may route through
    /// the same intermediate partitions.
    partition_cache: Option<TxnPartitionCache>,
    partition_scan_count: usize,
    partition_metadata_batch_get_count: usize,
    partition_hints_batch_get_count: usize,
}

const TXN_PARTITION_CACHE_CAPACITY: usize = 128;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct CachedPartitionKey {
    partition_key: PartitionKey,
    exclude_leaf_vectors: bool,
}

impl CachedPartitionKey {
    fn new(partition_key: PartitionKey, exclude_leaf_vectors: bool) -> Self {
        Self {
            partition_key,
            exclude_leaf_vectors,
        }
    }
}

struct TxnPartitionCache {
    // Root is always visited during search/routing, but a single operation may
    // touch many other partitions. Keep root cached outside the main cache so it
    // cannot be evicted by a wide traversal.
    //
    // Root can be loaded with `exclude_leaf_vectors = true` during insert
    // routing when the tree temporarily consists of a single leaf partition.
    // Keep both shapes independently.
    root_with_leaf_vectors: Option<Arc<Partition>>,
    root_without_leaf_vectors: Option<Arc<Partition>>,
    // Non-root partitions are tracked in per-level FIFO queues (leaf to root)
    // with a per-entry reference bit for second-chance eviction. The queues are
    // intentionally approximate (stale keys, duplicates) and cleaned up lazily
    // on eviction.
    entries: HashMap<CachedPartitionKey, TxnPartitionCacheEntry>,
    queues_by_level: QueuesByLevel<CachedPartitionKey>,
}

impl TxnPartitionCache {
    fn get(&mut self, key: CachedPartitionKey) -> Option<Arc<Partition>> {
        if key.partition_key == ROOT_KEY {
            return match key.exclude_leaf_vectors {
                true => self.root_without_leaf_vectors.clone(),
                false => self.root_with_leaf_vectors.clone(),
            };
        }

        let entry = self.entries.get_mut(&key)?;
        entry.referenced = true;
        Some(entry.partition.clone())
    }

    fn insert(&mut self, key: CachedPartitionKey, partition: Arc<Partition>) {
        if TXN_PARTITION_CACHE_CAPACITY == 0 {
            return;
        }

        if key.partition_key == ROOT_KEY {
            match key.exclude_leaf_vectors {
                true => self.root_without_leaf_vectors = Some(partition),
                false => self.root_with_leaf_vectors = Some(partition),
            }
            return;
        }

        let level = partition.level();

        match self.entries.entry(key) {
            Entry::Occupied(mut occupied) => {
                let entry = occupied.get_mut();
                let old_level = entry.level;
                entry.partition = partition;
                entry.level = level;
                entry.referenced = true;
                if old_level != level {
                    self.queues_by_level.queue_for_level(level).push_back(key);
                }
            }
            Entry::Vacant(vacant) => {
                vacant.insert(TxnPartitionCacheEntry {
                    partition,
                    level,
                    referenced: true,
                });
                self.queues_by_level.queue_for_level(level).push_back(key);
            }
        }

        while self.entries.len() > TXN_PARTITION_CACHE_CAPACITY {
            if !self.evict_one() {
                break;
            }
        }
    }

    fn remove_partition(&mut self, partition_key: PartitionKey) {
        self.remove(CachedPartitionKey::new(partition_key, false));
        self.remove(CachedPartitionKey::new(partition_key, true));
    }

    fn remove(&mut self, key: CachedPartitionKey) {
        if key.partition_key == ROOT_KEY {
            match key.exclude_leaf_vectors {
                true => self.root_without_leaf_vectors = None,
                false => self.root_with_leaf_vectors = None,
            }
            // Be defensive: ensure the root never lives in the regular cache map
            // (e.g. if older code inserted it there).
            let _ = self.entries.remove(&key);
            return;
        }

        let _ = self.entries.remove(&key);
    }

    fn evict_one(&mut self) -> bool {
        for (level, queue) in self.queues_by_level.iter_mut() {
            if Self::evict_from_queue(&mut self.entries, queue, level) {
                return true;
            }
        }

        false
    }

    // Queue entries are intentionally approximate: stale keys, duplicates, and
    // entries whose level changed are cleaned up lazily on eviction.
    fn evict_from_queue(
        entries: &mut HashMap<CachedPartitionKey, TxnPartitionCacheEntry>,
        queue: &mut VecDeque<CachedPartitionKey>,
        expected_level: Level,
    ) -> bool {
        evict_one_from_queue(queue, |cache_key| {
            let mut occupied = match entries.entry(cache_key) {
                Entry::Occupied(occupied) => occupied,
                Entry::Vacant(_) => return QueueEvictAction::Skip,
            };

            {
                let entry = occupied.get_mut();
                if entry.level != expected_level {
                    return QueueEvictAction::Skip;
                }
                if std::mem::replace(&mut entry.referenced, false) {
                    return QueueEvictAction::Requeue;
                }
            }

            let _ = occupied.remove_entry();
            QueueEvictAction::Evicted
        })
    }
}

impl Default for TxnPartitionCache {
    fn default() -> Self {
        Self {
            root_with_leaf_vectors: None,
            root_without_leaf_vectors: None,
            entries: HashMap::with_capacity(TXN_PARTITION_CACHE_CAPACITY),
            queues_by_level: QueuesByLevel::default(),
        }
    }
}

struct TxnPartitionCacheEntry {
    partition: Arc<Partition>,
    level: Level,
    referenced: bool,
}

impl<'a> KvTxn<'a> {
    pub(crate) fn new(
        txn: &'a mut dyn KvClientTxnTrait,
        prefix: &'a [u8],
        empty_vec: &'a Vector,
        process_cache: Option<Arc<PartitionCache>>,
        process_cache_index_key: IndexKey,
        enable_txn_cache: bool,
    ) -> Self {
        assert!(
            !(process_cache.is_some() && enable_txn_cache),
            "KvTxn uses either process_cache or txn_cache, not both"
        );
        Self {
            txn,
            prefix,
            empty_vec,
            process_cache,
            process_cache_index_key,
            validate_process_cache_data_version: true,
            partition_state_cache: HashMap::new(),
            partition_cache: if enable_txn_cache {
                Some(TxnPartitionCache::default())
            } else {
                None
            },
            partition_scan_count: 0,
            partition_metadata_batch_get_count: 0,
            partition_hints_batch_get_count: 0,
        }
    }

    fn index_metadata_key(&self, item: IndexMetaItem) -> Key {
        encode_index_metadata_key(self.prefix, item).into()
    }

    async fn get_index_metadata_value(
        &mut self,
        item: IndexMetaItem,
    ) -> Result<Option<Vec<u8>>, Error> {
        self.txn.get(self.index_metadata_key(item)).await
    }

    async fn put_index_metadata_value(
        &mut self,
        item: IndexMetaItem,
        value: Vec<u8>,
    ) -> Result<(), Error> {
        self.txn.put(self.index_metadata_key(item), value).await
    }
}

#[async_trait]
impl Txn for KvTxn<'_> {
    fn enable_txn_partition_cache(&mut self) {
        if self.process_cache.is_some() {
            // `KvTxn` intentionally does not enable the txn cache when a
            // process-local cache is present. Snapshot transactions are
            // expected to rely on the process cache instead.
            return;
        }

        if self.partition_cache.is_none() {
            self.partition_cache = Some(TxnPartitionCache::default());
        }
    }

    fn set_search_process_cache_validation(&mut self, validate: bool) {
        self.validate_process_cache_data_version = validate;
    }

    async fn get_applied_base_ts(&mut self) -> Result<Option<AppliedBaseTs>, Error> {
        match self
            .get_index_metadata_value(IndexMetaItem::AppliedBaseTs)
            .await?
        {
            Some(value) => decode_applied_base_ts_value(&value).map(Some).map_err(|e| {
                invalid_index_metadata_error(format!("failed to decode applied base ts: {e}"))
            }),
            None => Ok(None),
        }
    }

    async fn put_applied_base_ts(&mut self, applied_base_ts: AppliedBaseTs) -> Result<(), Error> {
        self.put_index_metadata_value(
            IndexMetaItem::AppliedBaseTs,
            encode_applied_base_ts_value(applied_base_ts),
        )
        .await
    }

    async fn get_index_state(&mut self) -> Result<Option<IndexState>, Error> {
        match self
            .get_index_metadata_value(IndexMetaItem::IndexState)
            .await?
        {
            Some(value) => decode_index_state_value(&value).map(Some).map_err(|e| {
                invalid_index_metadata_error(format!("failed to decode index state: {e}"))
            }),
            None => Ok(None),
        }
    }

    async fn put_index_state(&mut self, index_state: IndexState) -> Result<(), Error> {
        self.put_index_metadata_value(
            IndexMetaItem::IndexState,
            encode_index_state_value(index_state),
        )
        .await
    }

    async fn get_incremental_owner_lease(
        &mut self,
    ) -> Result<Option<IncrementalOwnerLease>, Error> {
        match self
            .get_index_metadata_value(IndexMetaItem::IncrementalOwnerLease)
            .await?
        {
            Some(value) => decode_incremental_owner_lease_value(&value)
                .map(Some)
                .map_err(|e| {
                    invalid_index_metadata_error(format!(
                        "failed to decode incremental owner lease: {e}"
                    ))
                }),
            None => Ok(None),
        }
    }

    async fn put_incremental_owner_lease(
        &mut self,
        incremental_owner_lease: IncrementalOwnerLease,
    ) -> Result<(), Error> {
        self.put_index_metadata_value(
            IndexMetaItem::IncrementalOwnerLease,
            encode_incremental_owner_lease_value(incremental_owner_lease),
        )
        .await
    }

    async fn get_partition_metadata(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<PartitionMetadata, Error> {
        let state_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::State)
                .into();
        let centroid_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::Centroid)
                .into();

        let mut centroid_value_opt = None;
        let state_value_opt = if for_update {
            self.txn.get_for_update(state_key.clone()).await?
        } else {
            let found = self
                .txn
                .batch_get(vec![state_key.clone(), centroid_key.clone()])
                .await?;
            let mut state_value_opt = None;
            for tikv_client::KvPair(key, value) in found {
                if key == state_key {
                    state_value_opt = Some(value);
                } else if key == centroid_key {
                    centroid_value_opt = Some(value);
                }
            }
            state_value_opt
        };
        let state_value = match state_value_opt {
            Some(state_value) => state_value,
            None => {
                if for_update && partition_key == ROOT_KEY {
                    let metadata = self.create_root_partition(state_key, centroid_key).await?;
                    self.cache_partition_state(
                        partition_key,
                        metadata.level,
                        &metadata.state_details,
                    );
                    return Ok(metadata);
                }
                return Err(Error::PartitionNotFound(partition_key));
            }
        };

        let (level, state_details) = if for_update {
            self.decode_partition_state_value_and_cache(
                partition_key,
                &state_value,
                "failed to decode partition state",
            )?
        } else {
            self.decode_partition_state_value_with_context(
                &state_value,
                "failed to decode partition state",
            )?
        };
        let centroid_value = if for_update {
            self.txn
                .get(centroid_key)
                .await?
                .ok_or_else(|| invalid_partition_metadata_error("centroid value missing"))?
        } else {
            centroid_value_opt
                .ok_or_else(|| invalid_partition_metadata_error("centroid value missing"))?
        };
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

    async fn get_partition_state_details(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<(Level, PartitionStateDetails), Error> {
        if !for_update {
            if let Some(cached) = self.get_cached_partition_state(partition_key) {
                return Ok(cached);
            }
        }

        let state_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::State)
                .into();

        let state_value_opt = if for_update {
            self.txn.get_for_update(state_key.clone()).await?
        } else {
            self.txn.get(state_key.clone()).await?
        };

        let state_value = match state_value_opt {
            Some(state_value) => state_value,
            None => {
                if for_update && partition_key == ROOT_KEY {
                    let centroid_key: Key = encode_partition_meta_item_key(
                        self.prefix,
                        ROOT_KEY,
                        PartitionMetaItem::Centroid,
                    )
                    .into();
                    let metadata = self.create_root_partition(state_key, centroid_key).await?;
                    self.cache_partition_state(
                        partition_key,
                        metadata.level,
                        &metadata.state_details,
                    );
                    return Ok((metadata.level, metadata.state_details));
                }
                return Err(Error::PartitionNotFound(partition_key));
            }
        };

        let (level, state_details) = if for_update {
            self.decode_partition_state_value_and_cache(
                partition_key,
                &state_value,
                "failed to decode partition state",
            )?
        } else {
            self.decode_partition_state_value_with_context(
                &state_value,
                "failed to decode partition state",
            )?
        };
        Ok((level, state_details))
    }

    async fn get_partition_centroid(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<Vector, Error> {
        let centroid_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::Centroid)
                .into();

        let centroid_value_opt = if for_update {
            self.txn.get_for_update(centroid_key.clone()).await?
        } else {
            self.txn.get(centroid_key.clone()).await?
        };

        let centroid_value = match centroid_value_opt {
            Some(value) => value,
            None => return Err(Error::PartitionNotFound(partition_key)),
        };

        decode_partition_centroid_value(&centroid_value).map_err(|e| {
            Error::Other(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("failed to decode partition centroid: {}", e),
            )))
        })
    }

    async fn get_partition_centroids(
        &mut self,
        partition_keys: &[PartitionKey],
        for_update: bool,
    ) -> Result<HashMap<PartitionKey, Vector>, Error> {
        if partition_keys.is_empty() {
            return Ok(HashMap::new());
        }

        let mut deduped_partition_keys = partition_keys.to_vec();
        deduped_partition_keys.sort_unstable();
        deduped_partition_keys.dedup();

        let mut centroid_keys = Vec::with_capacity(deduped_partition_keys.len());
        for partition_key in deduped_partition_keys.iter().copied() {
            centroid_keys.push(
                encode_partition_meta_item_key(
                    self.prefix,
                    partition_key,
                    PartitionMetaItem::Centroid,
                )
                .into(),
            );
        }

        let found = if for_update {
            self.txn.batch_get_for_update(centroid_keys).await?
        } else {
            self.txn.batch_get(centroid_keys).await?
        };

        let prefix_len = self.prefix.len();
        let partition_key_offset = prefix_len;
        let partition_key_end = partition_key_offset + PARTITION_KEY_LEN;
        let mut centroids = HashMap::with_capacity(found.len());
        for tikv_client::KvPair(key, value) in found {
            let key_bytes: &[u8] = (&key).into();
            if key_bytes.len() < partition_key_end {
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid centroid key length: {}", key_bytes.len()),
                ))));
            }
            let partition_key_bytes: [u8; PARTITION_KEY_LEN] = key_bytes
                [partition_key_offset..partition_key_end]
                .try_into()
                .expect("slice length checked above");
            let partition_key = u64::from_be_bytes(partition_key_bytes);
            let centroid = decode_partition_centroid_value(&value).map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("failed to decode partition centroid: {}", e),
                )))
            })?;
            centroids.insert(partition_key, centroid);
        }
        Ok(centroids)
    }

    async fn add_to_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        vec: VectorRef<'_>,
        child_key: ChildKey,
    ) -> Result<(), Error> {
        // Lock and validate the partition state so concurrent split/merge state
        // transitions cannot race with the KV write.
        let state_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::State)
                .into();
        let state_value_opt = self.txn.get_for_update(state_key.clone()).await?;
        let state_value = match state_value_opt {
            Some(state_value) => state_value,
            None => {
                if partition_key != ROOT_KEY {
                    return Err(Error::PartitionNotFound(partition_key));
                }
                let centroid_key: Key = encode_partition_meta_item_key(
                    self.prefix,
                    ROOT_KEY,
                    PartitionMetaItem::Centroid,
                )
                .into();
                let metadata = self.create_root_partition(state_key, centroid_key).await?;
                self.cache_partition_state(partition_key, metadata.level, &metadata.state_details);
                if !metadata.state_details.state.allow_add() {
                    return Err(crate::store_error::partition_state_disallows(
                        "adding vectors",
                        metadata.state_details.state,
                    ));
                }

                let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
                let vector_value = if level == LEAF_LEVEL {
                    crate::quantize::rabitq::encode_leaf_value_rabitq(vec)
                } else {
                    encode_vector_value(vec)
                };
                let data_version = self.txn.start_timestamp().version();
                let hints_key: Key = encode_partition_meta_item_key(
                    self.prefix,
                    partition_key,
                    PartitionMetaItem::Hints,
                )
                .into();
                let hints_value = encode_partition_hints_value(data_version, 1);

                self.txn
                    .batch_mutate(vec![
                        Mutation::Put(vector_key.into(), vector_value),
                        Mutation::Put(hints_key, hints_value),
                    ])
                    .await?;
                self.invalidate_partition_cache(partition_key);
                return Ok(());
            }
        };

        let (_partition_level, state_details) = self.decode_partition_state_value_and_cache(
            partition_key,
            &state_value,
            "failed to decode partition state",
        )?;
        if !state_details.state.allow_add() {
            return Err(crate::store_error::partition_state_disallows(
                "adding vectors",
                state_details.state,
            ));
        }

        let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
        let vector_value = if level == LEAF_LEVEL {
            crate::quantize::rabitq::encode_leaf_value_rabitq(vec)
        } else {
            encode_vector_value(vec)
        };
        let data_version = self.txn.start_timestamp().version();
        let hints_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::Hints)
                .into();
        let (_old_version, old_count_hint) = match self.txn.get(hints_key.clone()).await? {
            Some(hints_value) => decode_partition_hints_value(&hints_value).map_err(|e| {
                invalid_partition_metadata_error(format!("failed to decode partition hints: {}", e))
            })?,
            None => (0, 0),
        };
        let new_count_hint = old_count_hint.saturating_add(1);
        let hints_value = encode_partition_hints_value(data_version, new_count_hint);

        self.txn
            .batch_mutate(vec![
                Mutation::Put(vector_key.into(), vector_value),
                Mutation::Put(hints_key, hints_value),
            ])
            .await?;
        self.invalidate_partition_cache(partition_key);
        Ok(())
    }

    async fn add_to_partitions_batch(
        &mut self,
        level: Level,
        mut partitions: Vec<PartitionBatch>,
    ) -> Result<AddToPartitionsBatchOutcome, Error> {
        partitions.retain(|(_, records)| !records.is_empty());
        if partitions.is_empty() {
            return Ok(AddToPartitionsBatchOutcome::Applied(Vec::new()));
        }

        // Lock and validate all partition metadata keys before writing any
        // vectors. This ensures split/merge state transitions cannot race with
        // the KV writes below.
        let mut partition_keys: Vec<PartitionKey> = partitions
            .iter()
            .map(|(partition_key, _)| *partition_key)
            .collect();
        partition_keys.sort_unstable();
        partition_keys.dedup();

        let lock_keys: Vec<Key> = partition_keys
            .iter()
            .map(|partition_key| {
                encode_partition_meta_item_key(
                    self.prefix,
                    *partition_key,
                    PartitionMetaItem::State,
                )
                .into()
            })
            .collect();
        let found = self.txn.batch_get_for_update(lock_keys).await?;

        let mut found_states = vec![false; partition_keys.len()];
        let mut rejected = Vec::new();
        for tikv_client::KvPair(key, value) in found {
            let key_bytes: &[u8] = (&key).into();
            let partition_key_offset = self.prefix.len();
            let partition_key_end = partition_key_offset + PARTITION_KEY_LEN;
            if key_bytes.len() < partition_key_end {
                return Err(Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid metadata key length: {}", key_bytes.len()),
                ))));
            }
            let partition_key_bytes: [u8; PARTITION_KEY_LEN] = key_bytes
                [partition_key_offset..partition_key_end]
                .try_into()
                .expect("slice length checked above");
            let partition_key = u64::from_be_bytes(partition_key_bytes);
            let idx = partition_keys.binary_search(&partition_key).map_err(|_| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("unexpected metadata key returned: {:?}", key),
                )))
            })?;

            found_states[idx] = true;
            let (_partition_level, state_details) = self.decode_partition_state_value_and_cache(
                partition_key,
                &value,
                "failed to decode partition state details",
            )?;
            if !state_details.state.allow_add() {
                rejected.push(BatchRejectedPartition {
                    partition_key,
                    state_details: Some(state_details),
                });
            }
        }

        for (idx, partition_key) in partition_keys.iter().enumerate() {
            if found_states[idx] {
                continue;
            }
            if *partition_key == ROOT_KEY {
                // Root metadata may not exist when inserting into an empty index.
                // The key is already locked by `batch_get_for_update`.
                let root_state_key: Key =
                    encode_partition_meta_item_key(self.prefix, ROOT_KEY, PartitionMetaItem::State)
                        .into();
                let root_centroid_key: Key = encode_partition_meta_item_key(
                    self.prefix,
                    ROOT_KEY,
                    PartitionMetaItem::Centroid,
                )
                .into();
                let metadata = self
                    .create_root_partition(root_state_key, root_centroid_key)
                    .await?;
                self.cache_partition_state(ROOT_KEY, metadata.level, &metadata.state_details);
                continue;
            }
            rejected.push(BatchRejectedPartition {
                partition_key: *partition_key,
                state_details: None,
            });
        }

        if !rejected.is_empty() {
            return Ok(AddToPartitionsBatchOutcome::Retry {
                partitions,
                rejected,
            });
        }

        // Apply all vector writes once metadata locks are held and states validated.
        let total_records: usize = partitions.iter().map(|(_, records)| records.len()).sum();
        let mut mutations = Vec::with_capacity(total_records + partition_keys.len());
        let mut count_deltas_by_partition: HashMap<PartitionKey, u32> =
            HashMap::with_capacity(partition_keys.len());
        let mut touched_partitions = Vec::with_capacity(partitions.len());
        for (partition_key, records) in partitions {
            touched_partitions.push(partition_key);
            let delta: u32 = records.len().try_into().unwrap_or(u32::MAX);
            count_deltas_by_partition
                .entry(partition_key)
                .and_modify(|v| *v = v.saturating_add(delta))
                .or_insert(delta);
            for record in records {
                let crate::txn::PartitionBatchRecord {
                    child_key,
                    encoded_vector_value,
                    transformed_vector: _,
                } = record;
                let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
                mutations.push(Mutation::Put(vector_key.into(), encoded_vector_value));
            }
        }

        // Update partition hints (data_version + count_hint) in the same txn as
        // the vector writes.
        let data_version = self.txn.start_timestamp().version();
        let hints_keys: Vec<Key> = partition_keys
            .iter()
            .map(|partition_key| {
                encode_partition_meta_item_key(
                    self.prefix,
                    *partition_key,
                    PartitionMetaItem::Hints,
                )
                .into()
            })
            .collect();
        let found_hints = self.txn.batch_get(hints_keys).await?;
        let mut old_counts_by_partition = HashMap::with_capacity(found_hints.len());
        for tikv_client::KvPair(key, value) in found_hints {
            let key_bytes: &[u8] = (&key).into();
            let partition_key_offset = self.prefix.len();
            let partition_key_end = partition_key_offset + PARTITION_KEY_LEN;
            if key_bytes.len() < partition_key_end {
                return Err(invalid_partition_metadata_error(format!(
                    "invalid partition hints key length: {}",
                    key_bytes.len()
                )));
            }
            let partition_key_bytes: [u8; PARTITION_KEY_LEN] = key_bytes
                [partition_key_offset..partition_key_end]
                .try_into()
                .expect("slice length checked above");
            let partition_key = PartitionKey::from_be_bytes(partition_key_bytes);
            let (_old_version, count_hint) = decode_partition_hints_value(&value).map_err(|e| {
                invalid_partition_metadata_error(format!("failed to decode partition hints: {}", e))
            })?;
            old_counts_by_partition.insert(partition_key, count_hint);
        }
        let mut committed_count_hints = Vec::with_capacity(partition_keys.len());
        for partition_key in &partition_keys {
            let delta = count_deltas_by_partition
                .get(partition_key)
                .copied()
                .unwrap_or_default();
            let old = old_counts_by_partition
                .get(partition_key)
                .copied()
                .unwrap_or_default();
            committed_count_hints.push((*partition_key, old));
            let new_count_hint = old.saturating_add(delta);
            let hints_key = encode_partition_meta_item_key(
                self.prefix,
                *partition_key,
                PartitionMetaItem::Hints,
            );
            let hints_value = encode_partition_hints_value(data_version, new_count_hint);
            mutations.push(Mutation::Put(hints_key.into(), hints_value));
        }

        self.txn.batch_mutate(mutations).await?;
        for partition_key in touched_partitions {
            self.invalidate_partition_cache(partition_key);
        }
        Ok(AddToPartitionsBatchOutcome::Applied(committed_count_hints))
    }

    async fn remove_from_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        child_key: ChildKey,
    ) -> Result<(), Error> {
        // Lock and validate the partition state so concurrent split/merge state
        // transitions cannot race with the KV write.
        let state_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::State)
                .into();
        let state_value = self
            .txn
            .get_for_update(state_key)
            .await?
            .ok_or(Error::PartitionNotFound(partition_key))?;
        let (_partition_level, state_details) = self.decode_partition_state_value_and_cache(
            partition_key,
            &state_value,
            "failed to decode partition state",
        )?;
        if !state_details.state.allow_remove() {
            return Err(crate::store_error::partition_state_disallows(
                "removing vectors",
                state_details.state,
            ));
        }

        let vector_key = encode_vector_key(self.prefix, partition_key, &child_key, level);
        let data_version = self.txn.start_timestamp().version();
        let hints_key: Key =
            encode_partition_meta_item_key(self.prefix, partition_key, PartitionMetaItem::Hints)
                .into();
        let (_old_version, old_count_hint) = match self.txn.get(hints_key.clone()).await? {
            Some(hints_value) => decode_partition_hints_value(&hints_value).map_err(|e| {
                invalid_partition_metadata_error(format!("failed to decode partition hints: {}", e))
            })?,
            None => (0, 0),
        };
        let new_count_hint = old_count_hint.saturating_sub(1);
        let hints_value = encode_partition_hints_value(data_version, new_count_hint);

        self.txn
            .batch_mutate(vec![
                Mutation::Delete(vector_key.into()),
                Mutation::Put(hints_key, hints_value),
            ])
            .await?;
        self.invalidate_partition_cache(partition_key);
        Ok(())
    }

    async fn search_partitions(
        &mut self,
        to_search: &mut [PartitionToSearch],
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> Result<(), Error> {
        let process_cache = self
            .process_cache
            .as_ref()
            .filter(|cache| cache.is_enabled())
            .cloned();
        if let Some(cache) = process_cache {
            return self
                .search_partitions_with_process_cache(
                    cache.as_ref(),
                    to_search,
                    query_vector,
                    search_set,
                    distance_metric,
                )
                .await;
        }

        self.search_partitions_with_txn_cache_only(
            to_search,
            query_vector,
            search_set,
            distance_metric,
        )
        .await
    }
}

impl KvTxn<'_> {
    #[inline]
    fn cache_partition_state(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        state_details: &PartitionStateDetails,
    ) {
        self.partition_state_cache
            .insert(partition_key, (level, *state_details));
    }

    #[inline]
    fn get_cached_partition_state(
        &self,
        partition_key: PartitionKey,
    ) -> Option<(Level, PartitionStateDetails)> {
        self.partition_state_cache
            .get(&partition_key)
            .map(|(level, details)| (*level, *details))
    }

    fn decode_partition_state_value_and_cache(
        &mut self,
        partition_key: PartitionKey,
        state_value: &[u8],
        error_context: &'static str,
    ) -> Result<(Level, PartitionStateDetails), Error> {
        let (level, state_details) =
            self.decode_partition_state_value_with_context(state_value, error_context)?;
        self.cache_partition_state(partition_key, level, &state_details);
        Ok((level, state_details))
    }

    fn decode_partition_state_value_with_context(
        &self,
        state_value: &[u8],
        error_context: &'static str,
    ) -> Result<(Level, PartitionStateDetails), Error> {
        decode_partition_state_value(state_value)
            .map_err(|e| invalid_partition_metadata_error(format!("{error_context}: {e}")))
    }

    #[inline]
    fn with_partition_cache<R>(
        &mut self,
        f: impl FnOnce(&mut TxnPartitionCache) -> R,
    ) -> Option<R> {
        self.partition_cache.as_mut().map(f)
    }

    #[cfg(test)]
    fn partition_scan_count_for_test(&self) -> usize {
        self.partition_scan_count
    }

    #[cfg(test)]
    fn partition_metadata_batch_get_count_for_test(&self) -> usize {
        self.partition_metadata_batch_get_count
    }

    #[cfg(test)]
    fn partition_hints_batch_get_count_for_test(&self) -> usize {
        self.partition_hints_batch_get_count
    }

    #[inline]
    fn get_cached_partition(&mut self, key: CachedPartitionKey) -> Option<Arc<Partition>> {
        self.with_partition_cache(|cache| cache.get(key)).flatten()
    }

    #[inline]
    fn insert_cached_partition(&mut self, key: CachedPartitionKey, partition: Arc<Partition>) {
        self.with_partition_cache(|cache| cache.insert(key, partition));
    }

    fn invalidate_partition_cache(&mut self, partition_key: PartitionKey) {
        self.with_partition_cache(|cache| cache.remove_partition(partition_key));
    }

    async fn search_partitions_with_txn_cache_only(
        &mut self,
        to_search: &mut [PartitionToSearch],
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> Result<(), Error> {
        let mut to_load = Vec::with_capacity(to_search.len());
        for item in to_search.iter() {
            let cache_key = CachedPartitionKey::new(item.key, item.exclude_leaf_vectors);
            if self.get_cached_partition(cache_key).is_none() {
                to_load.push(item.clone());
            }
        }
        let mut metadatas_by_partition = self.batch_get_partition_metadatas(&to_load).await?;

        // Load partitions and perform search.
        for item in to_search.iter_mut() {
            let partition_key = item.key;
            let exclude_leaf_vectors = item.exclude_leaf_vectors;
            let cache_key = CachedPartitionKey::new(partition_key, exclude_leaf_vectors);
            let partition = match self.get_cached_partition(cache_key) {
                Some(partition) => partition,
                None => {
                    let metadata = match metadatas_by_partition.remove(&partition_key) {
                        Some(metadata) => metadata,
                        None => match self.get_partition_metadata(partition_key, false).await {
                            Ok(metadata) => metadata,
                            Err(Error::PartitionNotFound(_)) => {
                                // Partition may have been deleted; treat as missing.
                                item.count = 0;
                                item.level = INVALID_LEVEL;
                                item.state_details = PartitionStateDetails::default();
                                continue;
                            }
                            Err(e) => return Err(e),
                        },
                    };
                    let (loaded, _loaded_bytes) = self
                        .load_partition(partition_key, exclude_leaf_vectors, metadata)
                        .await?;
                    let loaded = Arc::new(loaded);
                    self.insert_cached_partition(cache_key, loaded.clone());
                    loaded
                }
            };

            self.apply_partition_search(
                item,
                partition.as_ref(),
                query_vector,
                search_set,
                distance_metric,
            )?;
        }
        Ok(())
    }

    async fn search_partitions_with_process_cache(
        &mut self,
        cache: &PartitionCache,
        to_search: &mut [PartitionToSearch],
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> Result<(), Error> {
        // Keep process-cache hits in memory for the remainder of this call.
        let mut cached_partitions: HashMap<CachedPartitionKey, Arc<Partition>> =
            HashMap::with_capacity(to_search.len());

        let mut data_versions_by_partition = if self.validate_process_cache_data_version {
            // 1) Batch-read hints (data_version) only for partitions that may hit the
            //    process-local cache.
            let mut hint_keys = Vec::with_capacity(to_search.len());
            for item in to_search.iter() {
                if cache.contains(
                    self.process_cache_index_key,
                    item.key,
                    item.exclude_leaf_vectors,
                ) {
                    hint_keys.push(item.key);
                }
            }
            hint_keys.sort_unstable();
            hint_keys.dedup();

            let data_versions_by_partition =
                self.batch_get_partition_data_versions(&hint_keys).await?;

            for item in to_search.iter() {
                let cache_key = CachedPartitionKey::new(item.key, item.exclude_leaf_vectors);
                let Entry::Vacant(entry) = cached_partitions.entry(cache_key) else {
                    continue;
                };

                let Some(&data_version) = data_versions_by_partition.get(&item.key) else {
                    // Missing hints: treat as cache-miss and proceed with load.
                    continue;
                };

                if let Some(partition) = cache.get(
                    self.process_cache_index_key,
                    item.key,
                    item.exclude_leaf_vectors,
                    data_version,
                ) {
                    crate::metrics::SPFRESH_PARTITION_CACHE_HIT_TOTAL
                        .with_label_values(&[level_is_leaf_label(partition.level())])
                        .inc();
                    entry.insert(partition);
                }
            }

            data_versions_by_partition
        } else {
            // Read-only fast path: trust warmed process-cache entries and avoid
            // version validation reads (`PartitionMetaItem::Hints`).
            for item in to_search.iter() {
                let cache_key = CachedPartitionKey::new(item.key, item.exclude_leaf_vectors);
                let Entry::Vacant(entry) = cached_partitions.entry(cache_key) else {
                    continue;
                };

                if let Some(partition) = cache.get_unvalidated(
                    self.process_cache_index_key,
                    item.key,
                    item.exclude_leaf_vectors,
                ) {
                    crate::metrics::SPFRESH_PARTITION_CACHE_HIT_TOTAL
                        .with_label_values(&[level_is_leaf_label(partition.level())])
                        .inc();
                    entry.insert(partition);
                }
            }

            HashMap::new()
        };

        // When validation is disabled and the warmed process cache satisfies the entire
        // request, `data_versions_by_partition` stays empty. This is expected:
        // data versions are only needed for (a) validated process-cache hits
        // and (b) inserting freshly loaded partitions back into the process
        // cache on misses.

        // 2) Load missing partitions from TiKV (state+centroid + scan) and insert into
        //    caches.
        let mut to_load = Vec::with_capacity(to_search.len());
        for item in to_search.iter() {
            let cache_key = CachedPartitionKey::new(item.key, item.exclude_leaf_vectors);
            if !cached_partitions.contains_key(&cache_key) {
                to_load.push(item.clone());
            }
        }
        let mut to_load_partition_keys: Vec<PartitionKey> =
            to_load.iter().map(|item| item.key).collect();
        to_load_partition_keys.sort_unstable();
        to_load_partition_keys.dedup();

        let mut to_load_hint_keys = Vec::new();
        for partition_key in to_load_partition_keys.iter().copied() {
            if !data_versions_by_partition.contains_key(&partition_key) {
                to_load_hint_keys.push(partition_key);
            }
        }

        let (mut metadatas_by_partition, loaded_data_versions_by_partition) = self
            .batch_get_partition_metadatas_with_optional_hints(
                &to_load_partition_keys,
                &to_load_hint_keys,
            )
            .await?;
        data_versions_by_partition.extend(loaded_data_versions_by_partition);

        for item in to_search.iter_mut() {
            let partition_key = item.key;
            let exclude_leaf_vectors = item.exclude_leaf_vectors;
            let cache_key = CachedPartitionKey::new(partition_key, exclude_leaf_vectors);
            let partition = match cached_partitions.get(&cache_key).cloned() {
                Some(partition) => partition,
                None => {
                    let process_cached = if let Some(&data_version) =
                        data_versions_by_partition.get(&partition_key)
                    {
                        cache.get(
                            self.process_cache_index_key,
                            partition_key,
                            exclude_leaf_vectors,
                            data_version,
                        )
                    } else {
                        None
                    };

                    if let Some(partition) = process_cached {
                        crate::metrics::SPFRESH_PARTITION_CACHE_HIT_TOTAL
                            .with_label_values(&[level_is_leaf_label(partition.level())])
                            .inc();
                        cached_partitions.insert(cache_key, partition.clone());
                        partition
                    } else {
                        let metadata = match metadatas_by_partition.remove(&partition_key) {
                            Some(metadata) => metadata,
                            None => match self.get_partition_metadata(partition_key, false).await {
                                Ok(metadata) => metadata,
                                Err(Error::PartitionNotFound(_)) => {
                                    // Partition may have been deleted; treat as missing.
                                    item.count = 0;
                                    item.level = INVALID_LEVEL;
                                    item.state_details = PartitionStateDetails::default();
                                    continue;
                                }
                                Err(e) => return Err(e),
                            },
                        };

                        let (loaded, loaded_bytes) = self
                            .load_partition(partition_key, exclude_leaf_vectors, metadata)
                            .await?;
                        let loaded = Arc::new(loaded);
                        crate::metrics::SPFRESH_PARTITION_CACHE_MISS_TOTAL
                            .with_label_values(&[level_is_leaf_label(loaded.level())])
                            .inc();

                        cached_partitions.insert(cache_key, loaded.clone());

                        if let Some(&data_version) = data_versions_by_partition.get(&partition_key)
                        {
                            cache.insert(
                                self.process_cache_index_key,
                                partition_key,
                                exclude_leaf_vectors,
                                data_version,
                                loaded.clone(),
                                loaded_bytes,
                            );
                        }

                        loaded
                    }
                }
            };

            self.apply_partition_search(
                item,
                partition.as_ref(),
                query_vector,
                search_set,
                distance_metric,
            )?;
        }

        Ok(())
    }

    fn apply_partition_search(
        &self,
        item: &mut PartitionToSearch,
        partition: &Partition,
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> Result<(), Error> {
        partition
            .search(item.key, query_vector, search_set, distance_metric)
            .map_err(|e| {
                Error::Other(Box::new(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("search failed: {}", e),
                )))
            })?;

        item.level = partition.metadata().level;
        item.state_details = partition.metadata().state_details;
        item.count = partition.count();
        Ok(())
    }

    async fn batch_get_partition_data_versions(
        &mut self,
        partition_keys: &[PartitionKey],
    ) -> Result<HashMap<PartitionKey, u64>, Error> {
        if partition_keys.is_empty() {
            return Ok(HashMap::new());
        }

        self.partition_hints_batch_get_count += 1;
        crate::metrics::SPFRESH_PARTITION_CACHE_HINT_BATCH_GET_TOTAL.inc();
        crate::metrics::SPFRESH_PARTITION_CACHE_HINT_KEYS_TOTAL.inc_by(partition_keys.len() as u64);

        let mut keys = Vec::with_capacity(partition_keys.len());
        for partition_key in partition_keys {
            keys.push(
                encode_partition_meta_item_key(
                    self.prefix,
                    *partition_key,
                    PartitionMetaItem::Hints,
                )
                .into(),
            );
        }

        let found = self.txn.batch_get(keys).await?;
        let mut out = HashMap::with_capacity(found.len());
        for tikv_client::KvPair(key, value) in found {
            let key_bytes: &[u8] = (&key).into();
            let partition_key_offset = self.prefix.len();
            let partition_key_end = partition_key_offset + PARTITION_KEY_LEN;
            let item_offset = partition_key_end + LEVEL_LEN;
            if key_bytes.len() <= item_offset {
                return Err(invalid_partition_metadata_error(format!(
                    "invalid partition hints key length: {}",
                    key_bytes.len()
                )));
            }
            if key_bytes[item_offset] != PartitionMetaItem::Hints as u8 {
                continue;
            }

            let partition_key_bytes: [u8; PARTITION_KEY_LEN] = key_bytes
                [partition_key_offset..partition_key_end]
                .try_into()
                .expect("slice length checked above");
            let partition_key = PartitionKey::from_be_bytes(partition_key_bytes);
            let (data_version, _count_hint) =
                decode_partition_hints_value(&value).map_err(|e| {
                    invalid_partition_metadata_error(format!(
                        "failed to decode partition hints: {}",
                        e
                    ))
                })?;
            out.insert(partition_key, data_version);
        }

        Ok(out)
    }

    async fn load_partition(
        &mut self,
        partition_key: PartitionKey,
        exclude_leaf_vectors: bool,
        metadata: PartitionMetadata,
    ) -> Result<(Partition, usize), Error> {
        // If we know this is a leaf and the caller wants to skip leaf entries
        // (insert routing), avoid issuing a scan entirely.
        if exclude_leaf_vectors && metadata.level == LEAF_LEVEL {
            // The partition struct itself is stored behind an `Arc`, so
            // `size_of::<Partition>()` captures the fixed heap allocation.
            //
            // Account for the centroid's `Vec<f32>` buffer explicitly; there
            // are no vectors/child keys in this fast path.
            let estimated_bytes = std::mem::size_of::<Partition>()
                + metadata.centroid.as_ref().len() * std::mem::size_of::<f32>();
            let dims = self.empty_vec.as_ref().len();
            return Ok((
                Partition::new_leaf_rabitq(
                    metadata,
                    Vec::new(),
                    LeafRabitqPartition::new_empty(dims),
                ),
                estimated_bytes,
            ));
        }

        // During insert routing we never need to scan leaf vectors; starting at
        // `SECOND_LEVEL` skips `LEAF_LEVEL` keys due to the `[...][level:u32]`
        // encoding.
        let start_key = if exclude_leaf_vectors {
            encode_prefix_vector_key(self.prefix, partition_key, SECOND_LEVEL)
        } else {
            encode_start_vector_key(self.prefix, partition_key)
        };
        let end_key = encode_end_vector_key(self.prefix, partition_key);

        let scan_result = self
            .txn
            .scan(
                BoundRange::from(Key::from(start_key)..Key::from(end_key)),
                MAX_PARTITION_SIZE,
            )
            .await?;
        self.partition_scan_count += 1;

        let mut estimated_bytes = std::mem::size_of::<Partition>()
            + metadata.centroid.as_ref().len() * std::mem::size_of::<f32>()
            + scan_result.len() * std::mem::size_of::<ChildKey>();
        if metadata.level != LEAF_LEVEL {
            estimated_bytes = estimated_bytes
                .saturating_add(scan_result.len() * std::mem::size_of::<crate::Vector>());
        }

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

                let value_len = value.len();
                estimated_bytes = estimated_bytes.saturating_add(value_len);

                let vector = decode_vector_value_owned(value).map_err(|e| {
                    Error::Other(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("failed to decode vector: {}", e),
                    )))
                })?;
                vectors.push(vector);
                child_keys.push(child_key);
            }
            return Ok((
                Partition::new(metadata, vectors, child_keys),
                estimated_bytes,
            ));
        }

        let scan_len = scan_result.len();
        let mut leaf_partition = LeafRabitqPartition::new_empty(dims);
        leaf_partition.reserve(scan_len);
        let mut child_keys = Vec::with_capacity(scan_len);
        for tikv_client::KvPair(key, value) in scan_result {
            // Key layout: [prefix][partition_key:u64][level:u32][child_key...].
            // `ChildKey::VectorKey` retains the underlying `Bytes` buffer (which
            // includes the full encoded key prefix), so account for the full
            // key bytes in the cache weight estimate.
            let key_bytes: Vec<u8> = key.into();
            let key_bytes = Bytes::from(key_bytes);
            let (child_key, key_len) = decode_leaf_child_key(key_bytes, base_len)?;
            estimated_bytes = estimated_bytes.saturating_add(key_len);

            let value_len = value.len();
            estimated_bytes = estimated_bytes.saturating_add(value_len);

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
        let partition = Partition::new_leaf_rabitq(metadata, child_keys, leaf_partition);
        Ok((partition, estimated_bytes))
    }

    async fn batch_get_partition_metadatas_with_optional_hints(
        &mut self,
        partition_keys: &[PartitionKey],
        hint_keys: &[PartitionKey],
    ) -> Result<
        (
            HashMap<PartitionKey, PartitionMetadata>,
            HashMap<PartitionKey, u64>,
        ),
        Error,
    > {
        if partition_keys.is_empty() {
            return Ok((HashMap::new(), HashMap::new()));
        }
        self.partition_metadata_batch_get_count += 1;

        let mut keys = Vec::with_capacity(
            partition_keys
                .len()
                .saturating_mul(2)
                .saturating_add(hint_keys.len()),
        );
        for partition_key in partition_keys {
            keys.push(
                encode_partition_meta_item_key(
                    self.prefix,
                    *partition_key,
                    PartitionMetaItem::State,
                )
                .into(),
            );
            keys.push(
                encode_partition_meta_item_key(
                    self.prefix,
                    *partition_key,
                    PartitionMetaItem::Centroid,
                )
                .into(),
            );
        }
        for partition_key in hint_keys {
            keys.push(
                encode_partition_meta_item_key(
                    self.prefix,
                    *partition_key,
                    PartitionMetaItem::Hints,
                )
                .into(),
            );
        }

        let found = self.txn.batch_get(keys).await?;
        let mut states_by_partition = HashMap::with_capacity(partition_keys.len());
        let mut centroids_by_partition = HashMap::with_capacity(partition_keys.len());
        let mut data_versions_by_partition = HashMap::with_capacity(hint_keys.len());

        for tikv_client::KvPair(key, value) in found {
            let key_bytes: &[u8] = (&key).into();
            let partition_key_offset = self.prefix.len();
            let partition_key_end = partition_key_offset + PARTITION_KEY_LEN;
            let item_offset = partition_key_end + LEVEL_LEN;
            if key_bytes.len() <= item_offset {
                return Err(invalid_partition_metadata_error(format!(
                    "invalid partition metadata item key length: {}",
                    key_bytes.len()
                )));
            }

            let partition_key_bytes: [u8; PARTITION_KEY_LEN] = key_bytes
                [partition_key_offset..partition_key_end]
                .try_into()
                .expect("slice length checked above");
            let partition_key = PartitionKey::from_be_bytes(partition_key_bytes);

            let item = key_bytes[item_offset];
            match item {
                x if x == PartitionMetaItem::State as u8 => {
                    states_by_partition.insert(partition_key, value);
                }
                x if x == PartitionMetaItem::Centroid as u8 => {
                    centroids_by_partition.insert(partition_key, value);
                }
                x if x == PartitionMetaItem::Hints as u8 => {
                    let (data_version, _count_hint) = decode_partition_hints_value(&value)
                        .map_err(|e| {
                            invalid_partition_metadata_error(format!(
                                "failed to decode partition hints: {}",
                                e
                            ))
                        })?;
                    data_versions_by_partition.insert(partition_key, data_version);
                }
                _ => {}
            }
        }

        let mut metadatas_by_partition = HashMap::with_capacity(partition_keys.len());
        for (partition_key, state_value) in states_by_partition {
            let centroid_value = centroids_by_partition.get(&partition_key).ok_or_else(|| {
                invalid_partition_metadata_error(format!(
                    "incomplete partition metadata: centroid missing (partition_key={partition_key})"
                ))
            })?;
            let (level, state_details) =
                decode_partition_state_value(&state_value).map_err(|e| {
                    invalid_partition_metadata_error(format!(
                        "failed to decode partition state: {}",
                        e
                    ))
                })?;
            let centroid = decode_partition_centroid_value(centroid_value).map_err(|e| {
                invalid_partition_metadata_error(format!(
                    "failed to decode partition centroid: {}",
                    e
                ))
            })?;
            metadatas_by_partition.insert(
                partition_key,
                PartitionMetadata {
                    level,
                    centroid,
                    state_details,
                },
            );
        }
        if !centroids_by_partition.is_empty()
            && metadatas_by_partition.len() != centroids_by_partition.len()
        {
            let missing_state = centroids_by_partition
                .keys()
                .filter(|pk| !metadatas_by_partition.contains_key(pk))
                .collect::<Vec<_>>();
            return Err(invalid_partition_metadata_error(format!(
                "incomplete partition metadata: state missing for {:?}",
                missing_state
            )));
        }

        Ok((metadatas_by_partition, data_versions_by_partition))
    }

    async fn batch_get_partition_metadatas(
        &mut self,
        to_search: &[PartitionToSearch],
    ) -> Result<HashMap<PartitionKey, PartitionMetadata>, Error> {
        if to_search.is_empty() {
            return Ok(HashMap::new());
        }

        let mut partition_keys: Vec<PartitionKey> = to_search.iter().map(|item| item.key).collect();
        partition_keys.sort_unstable();
        partition_keys.dedup();

        let (metadatas_by_partition, _data_versions_by_partition) = self
            .batch_get_partition_metadatas_with_optional_hints(&partition_keys, &[])
            .await?;
        Ok(metadatas_by_partition)
    }

    /// Creates the root partition metadata record if it does not already exist.
    async fn create_root_partition(
        &mut self,
        state_key: tikv_client::Key,
        centroid_key: tikv_client::Key,
    ) -> Result<PartitionMetadata, Error> {
        let metadata = PartitionMetadata::new_ready(LEAF_LEVEL, self.empty_vec.clone());
        let state_value = encode_partition_state_value(metadata.level, &metadata.state_details);
        let centroid_value = encode_partition_centroid_value(metadata.centroid.as_ref());
        let hints_key: Key =
            encode_partition_meta_item_key(self.prefix, ROOT_KEY, PartitionMetaItem::Hints).into();
        let hints_value = encode_partition_hints_value(self.txn.start_timestamp().version(), 0);

        match self.txn.insert(state_key.clone(), state_value).await {
            Ok(()) => {
                self.txn
                    .insert(centroid_key.clone(), centroid_value)
                    .await?;
                self.txn.insert(hints_key, hints_value).await?;
                Ok(metadata)
            }
            Err(e) if is_key_already_exists_error(&e) => {
                let found = self
                    .txn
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

                let state_value = state_value
                    .ok_or_else(|| invalid_partition_metadata_error("root state missing"))?;
                let centroid_value = centroid_value
                    .ok_or_else(|| invalid_partition_metadata_error("root centroid missing"))?;
                let (level, state_details) =
                    decode_partition_state_value(&state_value).map_err(|e| {
                        invalid_partition_metadata_error(format!(
                            "failed to decode root state: {}",
                            e
                        ))
                    })?;
                let centroid = decode_partition_centroid_value(&centroid_value).map_err(|e| {
                    invalid_partition_metadata_error(format!(
                        "failed to decode root centroid: {}",
                        e
                    ))
                })?;
                Ok(PartitionMetadata {
                    level,
                    centroid,
                    state_details,
                })
            }
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use tikv_client::Timestamp;

    use super::*;
    use crate::{
        Vector,
        childkey::ChildKey,
        kv_client_mock::MockKvTxnClient,
        kv_txn_client::KvTxnClientTrait,
        kvstore::KvStore,
        partition_cache::{PartitionCache, PartitionCacheConfig},
        partition_meta::{LEAF_LEVEL, PartitionMetadata},
        store::{PartitionToSearch, Store},
        store_error::Error,
        test_util::{
            create_ready_leaf_partition, default_partition_to_search, partition_has_vector_key,
            search_set_with_limit,
        },
    };

    async fn new_mock_store() -> KvStore {
        crate::test_util::new_mock_store(3).await
    }

    fn new_metadata_for_test(_partition_key: PartitionKey) -> PartitionMetadata {
        crate::test_util::new_ready_leaf_metadata(3)
    }

    async fn create_ready_partition(
        store: &KvStore,
        partition_key: PartitionKey,
    ) -> PartitionMetadata {
        create_ready_leaf_partition(store, partition_key, 3).await
    }

    #[tokio::test]
    async fn test_load_partition_exclude_leaf_vectors_returns_leaf_rabitq_partition() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();

        let partition_key = 1;
        let metadata = create_ready_partition(&store, partition_key).await;

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let mut raw_txn = client.begin_txn().await.unwrap();
        let mut kv_txn = KvTxn::new(
            &mut *raw_txn,
            &prefix,
            &empty_vec,
            None,
            IndexKey {
                keyspace_id: 0,
                table_id: 0,
                index_id: 0,
            },
            false,
        );

        let (partition, _estimated_bytes) = kv_txn
            .load_partition(
                partition_key,
                true, // exclude_leaf_vectors
                metadata,
            )
            .await
            .unwrap();

        assert_eq!(partition.level(), LEAF_LEVEL);
        assert!(partition.leaf_rabitq_partition().is_some());
        assert_eq!(partition.count(), 0);
        assert!(partition.vectors().is_empty());
    }

    fn make_partition_for_cache(level: Level) -> Arc<Partition> {
        Arc::new(Partition::new(
            PartitionMetadata::new_ready(level, Vector::copy_from_f32(&[1.0])),
            Vec::new(),
            Vec::new(),
        ))
    }

    #[test]
    fn test_txn_partition_cache_pins_root() {
        let mut cache = TxnPartitionCache::default();

        cache.insert(
            CachedPartitionKey::new(ROOT_KEY, false /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL),
        );

        // Fill the cache with non-root partitions.
        for i in 0..TXN_PARTITION_CACHE_CAPACITY {
            let pk = 2_u64 + i as u64;
            cache.insert(
                CachedPartitionKey::new(pk, false /* exclude_leaf_vectors */),
                make_partition_for_cache(LEAF_LEVEL),
            );
        }

        // One more non-root insert must evict the oldest non-root, but keep root.
        let pk_evicted = 2_u64;
        let pk_new = 2_u64 + TXN_PARTITION_CACHE_CAPACITY as u64;
        cache.insert(
            CachedPartitionKey::new(pk_new, false /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL),
        );

        assert!(
            cache
                .get(CachedPartitionKey::new(
                    ROOT_KEY, false // exclude_leaf_vectors
                ))
                .is_some()
        );
        assert!(
            cache
                .get(CachedPartitionKey::new(
                    pk_evicted, false // exclude_leaf_vectors
                ))
                .is_none()
        );
        assert!(
            cache
                .get(CachedPartitionKey::new(
                    pk_new, false // exclude_leaf_vectors
                ))
                .is_some()
        );
    }

    #[test]
    fn test_txn_partition_cache_remove_partition_clears_root() {
        let mut cache = TxnPartitionCache::default();

        cache.insert(
            CachedPartitionKey::new(ROOT_KEY, false /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL),
        );
        cache.insert(
            CachedPartitionKey::new(ROOT_KEY, true /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL),
        );

        cache.remove_partition(ROOT_KEY);
        assert!(
            cache
                .get(CachedPartitionKey::new(
                    ROOT_KEY, false // exclude_leaf_vectors
                ))
                .is_none()
        );
        assert!(
            cache
                .get(CachedPartitionKey::new(
                    ROOT_KEY, true // exclude_leaf_vectors
                ))
                .is_none()
        );
    }

    #[test]
    fn test_txn_partition_cache_lower_level_churn_does_not_evict_higher_level() {
        let mut cache = TxnPartitionCache::default();
        let high_level_key: PartitionKey = 2;
        cache.insert(
            CachedPartitionKey::new(high_level_key, false /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL + 1),
        );

        // Overfill with leaf partitions: eviction should always prefer leaf
        // entries over higher levels.
        for i in 0..TXN_PARTITION_CACHE_CAPACITY {
            let pk = 3_u64 + i as u64;
            cache.insert(
                CachedPartitionKey::new(pk, false /* exclude_leaf_vectors */),
                make_partition_for_cache(LEAF_LEVEL),
            );
        }

        assert!(
            cache
                .get(CachedPartitionKey::new(
                    high_level_key,
                    false // exclude_leaf_vectors
                ))
                .is_some()
        );
        assert!(
            cache
                .get(CachedPartitionKey::new(
                    3, false // exclude_leaf_vectors
                ))
                .is_none()
        );
    }

    #[test]
    fn test_txn_partition_cache_level_change_skips_stale_queue_entry() {
        let mut cache = TxnPartitionCache::default();
        let partition_key: PartitionKey = 2;
        cache.insert(
            CachedPartitionKey::new(partition_key, false /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL),
        );
        cache.insert(
            CachedPartitionKey::new(partition_key, false /* exclude_leaf_vectors */),
            make_partition_for_cache(LEAF_LEVEL + 1),
        );

        for i in 0..TXN_PARTITION_CACHE_CAPACITY {
            let pk = 3_u64 + i as u64;
            cache.insert(
                CachedPartitionKey::new(pk, false /* exclude_leaf_vectors */),
                make_partition_for_cache(LEAF_LEVEL),
            );
        }

        assert!(
            cache
                .get(CachedPartitionKey::new(
                    partition_key,
                    false // exclude_leaf_vectors
                ))
                .is_some()
        );
    }

    #[tokio::test]
    async fn test_get_partition_metadata() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let fetched = store
            .run_transaction_typed(move |txn| {
                Box::pin(async move { txn.get_partition_metadata(p_key, false).await })
            })
            .await
            .unwrap();
        assert!(
            fetched.equal(&metadata),
            "Fetched metadata does not match expected, expected: {:?}, got: {:?}",
            metadata,
            fetched
        );
    }

    #[tokio::test]
    async fn test_partition_hints_update_on_add_remove() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let hints_key: Key =
            encode_partition_meta_item_key(&prefix, p_key, PartitionMetaItem::Hints).into();

        let initial_hints = client
            .data
            .lock()
            .unwrap()
            .get(&hints_key)
            .cloned()
            .expect("partition hints missing");
        let (_initial_version, initial_count) =
            decode_partition_hints_value(&initial_hints).expect("decode should succeed");
        assert_eq!(initial_count, 0);

        let empty_vec = Vector::zeros(3);
        let child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        let vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);

        let mut raw_txn = client.begin_txn().await.unwrap();
        let add_start_ts = raw_txn.start_timestamp().version();
        let mut kv_txn = KvTxn::new(
            &mut *raw_txn,
            &prefix,
            &empty_vec,
            None,
            IndexKey {
                keyspace_id: 0,
                table_id: 0,
                index_id: 0,
            },
            false,
        );
        kv_txn
            .add_to_partition(p_key, metadata.level, vec.as_ref(), child_key.clone())
            .await
            .unwrap();
        raw_txn.commit().await.unwrap();

        let hints_after_add = client
            .data
            .lock()
            .unwrap()
            .get(&hints_key)
            .cloned()
            .expect("partition hints missing");
        let (version_after_add, count_after_add) =
            decode_partition_hints_value(&hints_after_add).expect("decode should succeed");
        assert_eq!(version_after_add, add_start_ts);
        assert_eq!(count_after_add, 1);
        let partition_after_add = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(partition_after_add.count(), 1);
        assert!(
            partition_has_vector_key(&partition_after_add, &[1]),
            "expected inserted vector key to be present"
        );

        let mut raw_txn = client.begin_txn().await.unwrap();
        let remove_start_ts = raw_txn.start_timestamp().version();
        let mut kv_txn = KvTxn::new(
            &mut *raw_txn,
            &prefix,
            &empty_vec,
            None,
            IndexKey {
                keyspace_id: 0,
                table_id: 0,
                index_id: 0,
            },
            false,
        );
        kv_txn
            .remove_from_partition(p_key, metadata.level, child_key)
            .await
            .unwrap();
        raw_txn.commit().await.unwrap();

        let hints_after_remove = client
            .data
            .lock()
            .unwrap()
            .get(&hints_key)
            .cloned()
            .expect("partition hints missing");
        let (version_after_remove, count_after_remove) =
            decode_partition_hints_value(&hints_after_remove).expect("decode should succeed");
        assert_eq!(version_after_remove, remove_start_ts);
        assert_eq!(count_after_remove, 0);
        let partition_after_remove = store.try_get_partition(p_key).await.unwrap();
        assert_eq!(partition_after_remove.count(), 0);
    }

    #[tokio::test]
    async fn test_add_to_partitions_batch_returns_committed_count_hints() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        store
            .try_add_to_partition(
                p_key,
                &[Vector::copy_from_f32(&[1.0, 2.0, 3.0])],
                &[ChildKey::VectorKey(Bytes::from(vec![1]))],
                &metadata,
            )
            .await
            .unwrap();

        let level = metadata.level;
        let partitions = vec![(
            p_key,
            vec![
                crate::txn::PartitionBatchRecord {
                    child_key: ChildKey::VectorKey(Bytes::from(vec![2])),
                    encoded_vector_value: crate::quantize::rabitq::encode_leaf_value_rabitq(
                        VectorRef::from_f32(&[4.0, 5.0, 6.0]),
                    ),
                    transformed_vector: Vector::copy_from_f32(&[4.0, 5.0, 6.0]),
                },
                crate::txn::PartitionBatchRecord {
                    child_key: ChildKey::VectorKey(Bytes::from(vec![3])),
                    encoded_vector_value: crate::quantize::rabitq::encode_leaf_value_rabitq(
                        VectorRef::from_f32(&[7.0, 8.0, 9.0]),
                    ),
                    transformed_vector: Vector::copy_from_f32(&[7.0, 8.0, 9.0]),
                },
            ],
        )];

        let outcome = store
            .run_transaction_typed(move |txn| {
                Box::pin(async move { txn.add_to_partitions_batch(level, partitions).await })
            })
            .await
            .unwrap();
        let committed_hints = match outcome {
            crate::txn::AddToPartitionsBatchOutcome::Applied(hints) => hints,
            other => panic!("unexpected batch insert outcome: {:?}", other),
        };
        assert_eq!(committed_hints, vec![(p_key, 1)]);

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let hints_key: Key =
            encode_partition_meta_item_key(&prefix, p_key, PartitionMetaItem::Hints).into();
        let hints_after = client
            .data
            .lock()
            .unwrap()
            .get(&hints_key)
            .cloned()
            .expect("partition hints missing");
        let (_version, count_after) = decode_partition_hints_value(&hints_after).unwrap();
        assert_eq!(count_after, 3);
    }

    #[tokio::test]
    async fn test_add_to_partitions_batch_retry_is_atomic_when_partition_missing() {
        let store = new_mock_store().await;
        let existing_partition_key = 1;
        let missing_partition_key = 2;
        let metadata = create_ready_partition(&store, existing_partition_key).await;

        let existing_child_key = ChildKey::VectorKey(Bytes::from(vec![1]));
        store
            .try_add_to_partition(
                existing_partition_key,
                &[Vector::copy_from_f32(&[1.0, 2.0, 3.0])],
                std::slice::from_ref(&existing_child_key),
                &metadata,
            )
            .await
            .unwrap();

        let level = metadata.level;
        let retry_key_existing = ChildKey::VectorKey(Bytes::from(vec![2]));
        let retry_key_missing = ChildKey::VectorKey(Bytes::from(vec![3]));
        let partitions = vec![
            (
                existing_partition_key,
                vec![crate::txn::PartitionBatchRecord {
                    child_key: retry_key_existing.clone(),
                    encoded_vector_value: crate::quantize::rabitq::encode_leaf_value_rabitq(
                        VectorRef::from_f32(&[4.0, 5.0, 6.0]),
                    ),
                    transformed_vector: Vector::copy_from_f32(&[4.0, 5.0, 6.0]),
                }],
            ),
            (
                missing_partition_key,
                vec![crate::txn::PartitionBatchRecord {
                    child_key: retry_key_missing.clone(),
                    encoded_vector_value: crate::quantize::rabitq::encode_leaf_value_rabitq(
                        VectorRef::from_f32(&[7.0, 8.0, 9.0]),
                    ),
                    transformed_vector: Vector::copy_from_f32(&[7.0, 8.0, 9.0]),
                }],
            ),
        ];
        let outcome = store
            .run_transaction_typed(move |txn| {
                Box::pin(async move { txn.add_to_partitions_batch(level, partitions).await })
            })
            .await
            .unwrap();

        let (returned_partitions, rejected) = match outcome {
            AddToPartitionsBatchOutcome::Retry {
                partitions,
                rejected,
            } => (partitions, rejected),
            other => panic!("expected retry outcome, got {:?}", other),
        };
        assert_eq!(returned_partitions.len(), 2);
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].partition_key, missing_partition_key);
        assert!(rejected[0].state_details.is_none());

        let partition_after_retry = store
            .try_get_partition(existing_partition_key)
            .await
            .unwrap();
        assert_eq!(partition_after_retry.count(), 1);
        assert!(partition_has_vector_key(&partition_after_retry, &[1]));
        assert!(
            !partition_has_vector_key(&partition_after_retry, &[2]),
            "existing partition should not be partially mutated on retry"
        );
    }

    #[tokio::test]
    async fn test_kvtxn_add_to_partition_rejects_disallowed_state() {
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
                    let vec = Vector::copy_from_f32(&[1.0, 2.0, 3.0]);
                    let ckey = ChildKey::VectorKey(Bytes::from(vec![1]));
                    txn.add_to_partition(p_key, metadata.level, vec.as_ref(), ckey)
                        .await
                })
            }))
            .await;

        assert!(matches!(res, Err(Error::ConditionFailed(_))));
    }

    #[tokio::test]
    async fn test_search_partitions() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [
            Vector::copy_from_f32(&[1.0, 2.0, 3.0]),
            Vector::copy_from_f32(&[3.0, 4.0, 5.0]),
        ];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);
        let mut search_set = search_set_with_limit(10);

        let mut to_search = [PartitionToSearch {
            level: metadata.level,
            state_details: metadata.state_details,
            ..default_partition_to_search(p_key)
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

    #[tokio::test]
    async fn test_search_partitions_omits_vectors_when_include_vectors_false() {
        let store = new_mock_store().await;
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [Vector::copy_from_f32(&[1.0, 2.0, 3.0])];
        let child_keys = [ChildKey::VectorKey(Bytes::from(vec![1]))];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);
        let mut search_set = search_set_with_limit(10);
        search_set.include_vectors = false;

        let mut to_search = [PartitionToSearch {
            level: metadata.level,
            state_details: metadata.state_details,
            ..default_partition_to_search(p_key)
        }];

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

                    assert_eq!(to_search[0].count, 1);
                    let top = search_set.pop_best_result().expect("expected a result");
                    assert!(top.vector.is_none());
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_search_partitions_reuses_partition_cache_within_txn() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [
            Vector::copy_from_f32(&[1.0, 2.0, 3.0]),
            Vector::copy_from_f32(&[3.0, 4.0, 5.0]),
        ];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let mut raw_txn = client.begin_txn().await.unwrap();
        // This test explicitly verifies txn cache behavior, so enable it.
        let mut kv_txn = KvTxn::new(
            &mut *raw_txn,
            &prefix,
            &empty_vec,
            None,
            IndexKey {
                keyspace_id: 0,
                table_id: 0,
                index_id: 0,
            },
            true,
        );

        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);
        let mut first_search_set = search_set_with_limit(10);
        let mut second_search_set = search_set_with_limit(10);

        let mut first_to_search = [default_partition_to_search(p_key)];
        kv_txn
            .search_partitions(
                &mut first_to_search,
                query_vector.as_ref(),
                &mut first_search_set,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn.partition_metadata_batch_get_count_for_test(), 1);
        assert_eq!(kv_txn.partition_scan_count_for_test(), 1);

        let mut second_to_search = [default_partition_to_search(p_key)];
        kv_txn
            .search_partitions(
                &mut second_to_search,
                query_vector.as_ref(),
                &mut second_search_set,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn.partition_metadata_batch_get_count_for_test(), 1);
        assert_eq!(kv_txn.partition_scan_count_for_test(), 1);

        assert_eq!(first_to_search[0].count, 2);
        assert_eq!(second_to_search[0].count, 2);
        assert_eq!(first_search_set.count(), second_search_set.count());

        let mut first_result = first_search_set.pop_best_result().unwrap();
        let mut second_result = second_search_set.pop_best_result().unwrap();
        assert_eq!(first_result.child_key, second_result.child_key);
        assert_eq!(first_result.query_distance, second_result.query_distance);

        // Ensure results remain valid even after multiple cached reads.
        first_result.vector = None;
        second_result.vector = None;
    }

    #[tokio::test]
    async fn test_search_partitions_invalidates_cache_after_mutation() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [Vector::copy_from_f32(&[1.0, 2.0, 3.0])];
        let child_keys = [ChildKey::VectorKey(Bytes::from(vec![1]))];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let mut raw_txn = client.begin_txn().await.unwrap();
        // This test explicitly verifies txn cache invalidation behavior, so enable it.
        let mut kv_txn = KvTxn::new(
            &mut *raw_txn,
            &prefix,
            &empty_vec,
            None,
            IndexKey {
                keyspace_id: 0,
                table_id: 0,
                index_id: 0,
            },
            true,
        );

        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);
        let mut search_set = search_set_with_limit(10);
        let mut to_search = [default_partition_to_search(p_key)];
        kv_txn
            .search_partitions(
                &mut to_search,
                query_vector.as_ref(),
                &mut search_set,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn.partition_scan_count_for_test(), 1);

        let new_child_key = ChildKey::VectorKey(Bytes::from(vec![2]));
        let new_vector = Vector::copy_from_f32(&[3.0, 4.0, 5.0]);
        kv_txn
            .add_to_partition(p_key, metadata.level, new_vector.as_ref(), new_child_key)
            .await
            .unwrap();

        let mut search_set_after_add = search_set_with_limit(10);
        let mut to_search_after_add = [default_partition_to_search(p_key)];
        kv_txn
            .search_partitions(
                &mut to_search_after_add,
                query_vector.as_ref(),
                &mut search_set_after_add,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();

        assert_eq!(kv_txn.partition_scan_count_for_test(), 2);
        assert_eq!(to_search_after_add[0].count, 2);
    }

    #[tokio::test]
    async fn test_search_partitions_reuses_process_cache_across_snapshot_txns() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [
            Vector::copy_from_f32(&[1.0, 2.0, 3.0]),
            Vector::copy_from_f32(&[3.0, 4.0, 5.0]),
        ];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let process_cache = Arc::new(PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 1024 * 1024,
        }));

        let snapshot_ts = Timestamp::from_version(10_000);
        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);

        let mut snapshot1 = client.begin_snapshot(snapshot_ts.clone()).await.unwrap();
        let mut kv_txn_1 = KvTxn::new(
            &mut *snapshot1,
            &prefix,
            &empty_vec,
            Some(process_cache.clone()),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );

        let mut search_set_1 = search_set_with_limit(10);
        let mut to_search_1 = [default_partition_to_search(p_key)];
        kv_txn_1
            .search_partitions(
                &mut to_search_1,
                query_vector.as_ref(),
                &mut search_set_1,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn_1.partition_metadata_batch_get_count_for_test(), 1);
        assert_eq!(kv_txn_1.partition_hints_batch_get_count_for_test(), 0);
        assert_eq!(kv_txn_1.partition_scan_count_for_test(), 1);
        assert_eq!(to_search_1[0].count, 2);

        let mut snapshot2 = client.begin_snapshot(snapshot_ts).await.unwrap();
        let mut kv_txn_2 = KvTxn::new(
            &mut *snapshot2,
            &prefix,
            &empty_vec,
            Some(process_cache.clone()),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );

        let mut search_set_2 = search_set_with_limit(10);
        let mut to_search_2 = [default_partition_to_search(p_key)];
        kv_txn_2
            .search_partitions(
                &mut to_search_2,
                query_vector.as_ref(),
                &mut search_set_2,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();

        // Cache should eliminate the metadata/partition scan in the second
        // snapshot transaction, but still validates cached entries via hints.
        assert_eq!(kv_txn_2.partition_metadata_batch_get_count_for_test(), 0);
        assert_eq!(kv_txn_2.partition_hints_batch_get_count_for_test(), 1);
        assert_eq!(kv_txn_2.partition_scan_count_for_test(), 0);
        assert_eq!(to_search_2[0].count, 2);
    }

    #[tokio::test]
    async fn test_search_can_skip_process_cache_hint_validation() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [
            Vector::copy_from_f32(&[1.0, 2.0, 3.0]),
            Vector::copy_from_f32(&[3.0, 4.0, 5.0]),
        ];
        let child_keys = [
            ChildKey::VectorKey(Bytes::from(vec![1])),
            ChildKey::VectorKey(Bytes::from(vec![2])),
        ];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let process_cache = Arc::new(PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 1024 * 1024,
        }));

        let snapshot_ts = Timestamp::from_version(10_000);
        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);

        // Populate the cache.
        let mut snapshot1 = client.begin_snapshot(snapshot_ts.clone()).await.unwrap();
        let mut kv_txn_1 = KvTxn::new(
            &mut *snapshot1,
            &prefix,
            &empty_vec,
            Some(process_cache.clone()),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );
        let mut search_set_1 = search_set_with_limit(10);
        let mut to_search_1 = [default_partition_to_search(p_key)];
        kv_txn_1
            .search_partitions(
                &mut to_search_1,
                query_vector.as_ref(),
                &mut search_set_1,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn_1.partition_scan_count_for_test(), 1);

        // A second snapshot transaction can reuse the cache without validating
        // via hints when explicitly requested.
        let mut snapshot2 = client.begin_snapshot(snapshot_ts).await.unwrap();
        let mut kv_txn_2 = KvTxn::new(
            &mut *snapshot2,
            &prefix,
            &empty_vec,
            Some(process_cache.clone()),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );
        kv_txn_2.set_search_process_cache_validation(false);

        let mut search_set_2 = search_set_with_limit(10);
        let mut to_search_2 = [default_partition_to_search(p_key)];
        kv_txn_2
            .search_partitions(
                &mut to_search_2,
                query_vector.as_ref(),
                &mut search_set_2,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();

        assert_eq!(kv_txn_2.partition_metadata_batch_get_count_for_test(), 0);
        assert_eq!(kv_txn_2.partition_hints_batch_get_count_for_test(), 0);
        assert_eq!(kv_txn_2.partition_scan_count_for_test(), 0);
        assert_eq!(to_search_2[0].count, 2);
    }

    #[tokio::test]
    async fn test_process_cache_version_bump_invalidates() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [Vector::copy_from_f32(&[1.0, 2.0, 3.0])];
        let child_keys = [ChildKey::VectorKey(Bytes::from(vec![1]))];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let process_cache = Arc::new(PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 1024 * 1024,
        }));

        let snapshot_ts = Timestamp::from_version(10_000);
        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);

        // Populate the cache.
        let mut snapshot1 = client.begin_snapshot(snapshot_ts.clone()).await.unwrap();
        let mut kv_txn_1 = KvTxn::new(
            &mut *snapshot1,
            &prefix,
            &empty_vec,
            Some(process_cache.clone()),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );
        let mut search_set_1 = search_set_with_limit(10);
        let mut to_search_1 = [default_partition_to_search(p_key)];
        kv_txn_1
            .search_partitions(
                &mut to_search_1,
                query_vector.as_ref(),
                &mut search_set_1,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn_1.partition_scan_count_for_test(), 1);

        // Mutate the partition, bumping data_version.
        let vectors_2 = [Vector::copy_from_f32(&[3.0, 4.0, 5.0])];
        let child_keys_2 = [ChildKey::VectorKey(Bytes::from(vec![2]))];
        store
            .try_add_to_partition(p_key, &vectors_2, &child_keys_2, &metadata)
            .await
            .unwrap();

        // New snapshot should miss (different data_version) and rescan.
        let mut snapshot2 = client.begin_snapshot(snapshot_ts).await.unwrap();
        let mut kv_txn_2 = KvTxn::new(
            &mut *snapshot2,
            &prefix,
            &empty_vec,
            Some(process_cache),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );
        let mut search_set_2 = search_set_with_limit(10);
        let mut to_search_2 = [default_partition_to_search(p_key)];
        kv_txn_2
            .search_partitions(
                &mut to_search_2,
                query_vector.as_ref(),
                &mut search_set_2,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn_2.partition_scan_count_for_test(), 1);
        assert_eq!(to_search_2[0].count, 2);
    }

    #[tokio::test]
    async fn test_process_cache_delete_handling() {
        let client = MockKvTxnClient::new();
        let store = KvStore::new(Box::new(client.clone()), 1, 1, 1, 3)
            .await
            .unwrap();
        let p_key = 1;
        let metadata = create_ready_partition(&store, p_key).await;

        let vectors = [Vector::copy_from_f32(&[1.0, 2.0, 3.0])];
        let child_keys = [ChildKey::VectorKey(Bytes::from(vec![1]))];
        store
            .try_add_to_partition(p_key, &vectors, &child_keys, &metadata)
            .await
            .unwrap();

        let prefix = crate::encoding::encode_index_key_prefix(1, 1, 1);
        let empty_vec = Vector::zeros(3);
        let process_cache = Arc::new(PartitionCache::new(PartitionCacheConfig {
            enabled: true,
            max_bytes: 1024 * 1024,
        }));

        let snapshot_ts = Timestamp::from_version(10_000);
        let query_vector = Vector::copy_from_f32(&[1.1, 2.1, 3.1]);

        // Populate cache once.
        let mut snapshot1 = client.begin_snapshot(snapshot_ts.clone()).await.unwrap();
        let mut kv_txn_1 = KvTxn::new(
            &mut *snapshot1,
            &prefix,
            &empty_vec,
            Some(process_cache.clone()),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );
        let mut search_set_1 = search_set_with_limit(10);
        let mut to_search_1 = [default_partition_to_search(p_key)];
        kv_txn_1
            .search_partitions(
                &mut to_search_1,
                query_vector.as_ref(),
                &mut search_set_1,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();
        assert_eq!(kv_txn_1.partition_scan_count_for_test(), 1);

        // Delete the partition (all metadata items + vectors).
        store.try_delete_partition(p_key).await.unwrap();

        // Subsequent searches should treat it as missing.
        let mut snapshot2 = client.begin_snapshot(snapshot_ts).await.unwrap();
        let mut kv_txn_2 = KvTxn::new(
            &mut *snapshot2,
            &prefix,
            &empty_vec,
            Some(process_cache),
            IndexKey {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            false,
        );
        let mut search_set_2 = search_set_with_limit(10);
        let mut to_search_2 = [default_partition_to_search(p_key)];
        kv_txn_2
            .search_partitions(
                &mut to_search_2,
                query_vector.as_ref(),
                &mut search_set_2,
                crate::DistanceMetric::L2Squared,
            )
            .await
            .unwrap();

        assert_eq!(to_search_2[0].count, 0);
        assert_eq!(to_search_2[0].level, INVALID_LEVEL);
        assert_eq!(
            to_search_2[0].state_details,
            PartitionStateDetails::default()
        );
        assert_eq!(search_set_2.count(), 0);
    }
}
