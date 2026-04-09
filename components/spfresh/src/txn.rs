// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;

use async_trait::async_trait;

use crate::{
    DistanceMetric, Vector, VectorRef,
    childkey::ChildKey,
    partition_meta::{Level, PartitionKey, PartitionMetadata, PartitionStateDetails},
    search_set::SearchSet,
    store::PartitionToSearch,
    store_error::Result,
};

/// Record batch for a single target partition in
/// [`Txn::add_to_partitions_batch`].
pub type PartitionBatch = (PartitionKey, PartitionBatchRecords);

/// Record for a single vector write in [`Txn::add_to_partitions_batch`].
///
/// `encoded_vector_value` must match the on-disk value encoding for the target
/// partition `level` and is always for a vector already in the storage (ROT)
/// space:
/// - Leaf partitions: [`crate::quantize::rabitq::encode_leaf_value_rabitq`]
///   (absolute-vector RaBitQ payload).
/// - Interior partitions: [`crate::encoding::encode_vector_value`] (raw `f32`
///   bytes).
///
/// `transformed_vector` is carried through batch-insert retries so
/// [`crate::index::Index::batch_insert`] can reroute records without
/// recomputing ROT/normalization. Transactional implementations should ignore
/// it when applying KV writes.
#[derive(Debug)]
pub struct PartitionBatchRecord {
    pub child_key: ChildKey,
    pub encoded_vector_value: Vec<u8>,
    pub transformed_vector: Vector,
}

/// [`PartitionBatchRecord`] entries for a single partition.
pub type PartitionBatchRecords = Vec<PartitionBatchRecord>;

/// Outcome of [`Txn::add_to_partitions_batch`].
#[derive(Debug)]
pub enum AddToPartitionsBatchOutcome {
    /// All records were written successfully.
    ///
    /// Contains `(partition_key, committed_count_hint)` pairs for all touched
    /// partitions in partition-key order. The count hint reflects the
    /// best-effort committed size observed at the start of this transaction
    /// (i.e. it does not include the writes performed by this call).
    Applied(Vec<(PartitionKey, u32)>),
    /// Batch insert could not proceed because one or more referenced partitions
    /// were missing or did not allow adding vectors.
    ///
    /// No vector writes are applied. Callers should reroute the record batches
    /// for the rejected partitions and retry with the returned `partitions`.
    Retry {
        /// The original `(partition_key, records)` input, returned for retry.
        partitions: Vec<PartitionBatch>,
        /// Rejected partitions that require rerouting.
        rejected: Vec<BatchRejectedPartition>,
    },
}

/// Persisted CDC watermark for an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedBaseTs(pub u64);

/// Persisted lifecycle state for incremental CDC consumers of an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum IndexState {
    /// The index is still catching up and should not serve incremental reads.
    Building = 0,
    /// The index is fully caught up and can serve incremental reads.
    Ready = 1,
    /// The incremental state is invalid and must be rebuilt from base data.
    NeedsRebuild = 2,
}

impl IndexState {
    pub(crate) fn from_u32(value: u32) -> Option<Self> {
        match value {
            0 => Some(Self::Building),
            1 => Some(Self::Ready),
            2 => Some(Self::NeedsRebuild),
            _ => None,
        }
    }
}

/// Persisted owner lease for incremental CDC processing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IncrementalOwnerLease {
    pub owner_id: u64,
    pub lease_expire_ts: u64,
}

/// Rejected partition metadata returned by
/// [`AddToPartitionsBatchOutcome::Retry`].
#[derive(Debug)]
pub struct BatchRejectedPartition {
    pub partition_key: PartitionKey,
    /// State details for partitions that exist but do not allow adding vectors.
    /// `None` indicates the partition metadata record was missing.
    pub state_details: Option<PartitionStateDetails>,
}

/// Txn enables callers to make changes to the stored index in a transactional
/// context. Changes might be directly committed to the store or simply buffered
/// up for later commit. Changes might be committed as part of a larger
/// transaction that includes non-vector index changes as well.
///
/// The trait is carefully designed to allow batching of important
/// operations like searching so that the search could be conducted at remote
/// nodes, close to the data.
///
/// Txn implementations must not be used concurrently.
///
/// The transaction is passed around as `&mut dyn Txn`, which already enforces
/// exclusive access at the Rust type level. We still require `Send` so futures
/// that borrow the transaction can be safely moved between executor threads.
#[async_trait]
pub trait Txn: Send {
    /// Enables the per-transaction decoded-partition cache.
    ///
    /// This is a performance optimization for operations that repeatedly
    /// route/search through the same intermediate partitions within a single
    /// transaction (for example [`crate::index::Index::batch_insert`]).
    ///
    /// Implementations may ignore this hint.
    fn enable_txn_partition_cache(&mut self) {}

    /// Controls whether snapshot searches validate process-local
    /// partition-cache hits via `PartitionMetaItem::Hints`
    /// (`Hints.data_version`).
    ///
    /// When disabled (`validate=false`), cached partitions are used directly
    /// (if present) without reading hints for version validation. This is only
    /// correctness-safe when the index is guaranteed immutable for the
    /// lifetime of this transaction (for example, an offline read-only
    /// benchmark with no concurrent writers).
    ///
    /// Implementations may ignore this hint.
    fn set_search_process_cache_validation(&mut self, _validate: bool) {}

    /// Returns the applied base timestamp, if present.
    async fn get_applied_base_ts(&mut self) -> Result<Option<AppliedBaseTs>>;

    /// Stores the applied base timestamp.
    async fn put_applied_base_ts(&mut self, applied_base_ts: AppliedBaseTs) -> Result<()>;

    /// Returns the index state, if present.
    async fn get_index_state(&mut self) -> Result<Option<IndexState>>;

    /// Stores the index state.
    async fn put_index_state(&mut self, index_state: IndexState) -> Result<()>;

    /// Returns the incremental owner lease, if present.
    async fn get_incremental_owner_lease(&mut self) -> Result<Option<IncrementalOwnerLease>>;

    /// Stores the incremental owner lease.
    async fn put_incremental_owner_lease(
        &mut self,
        incremental_owner_lease: IncrementalOwnerLease,
    ) -> Result<()>;

    /// Returns metadata for the given partition.
    /// If `for_update` is true, the store may perform locking.
    async fn get_partition_metadata(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<PartitionMetadata>;

    /// Returns the level and state details for the given partition.
    ///
    /// This reads only the authoritative state record
    /// (`PartitionMetaItem::State`) and does not fetch the centroid blob.
    ///
    /// If `for_update` is true, the store may perform locking.
    async fn get_partition_state_details(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<(Level, PartitionStateDetails)>;

    /// Returns the centroid vector for the given partition.
    ///
    /// This reads only the centroid blob (`PartitionMetaItem::Centroid`)
    /// and does not fetch the state record.
    ///
    /// If `for_update` is true, the store may perform locking.
    async fn get_partition_centroid(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<Vector>;

    /// Returns centroid vectors for the requested partitions.
    ///
    /// Missing partitions are omitted from the returned map so callers can
    /// batch-fetch optional split targets without failing the whole operation.
    ///
    /// If `for_update` is true, the store may perform locking.
    async fn get_partition_centroids(
        &mut self,
        partition_keys: &[PartitionKey],
        for_update: bool,
    ) -> Result<HashMap<PartitionKey, Vector>> {
        let mut centroids = HashMap::with_capacity(partition_keys.len());
        for partition_key in partition_keys.iter().copied() {
            match self.get_partition_centroid(partition_key, for_update).await {
                Ok(centroid) => {
                    centroids.insert(partition_key, centroid);
                }
                Err(crate::store_error::Error::PartitionNotFound(_)) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(centroids)
    }

    /// Adds a vector to the given partition, overwriting if the key exists.
    /// Returns `Error::ConditionFailed(..)`, `Error::PartitionNotFound(..)`, or
    async fn add_to_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        vec: VectorRef<'_>,
        child_key: ChildKey,
    ) -> Result<()>;

    /// Adds multiple record batches across partitions.
    ///
    /// `partitions` contains `(partition_key, records)` pairs, where `records`
    /// contains [`PartitionBatchRecord`] entries.
    ///
    /// [`PartitionBatchRecord::encoded_vector_value`] must match the on-disk
    /// value encoding for the specified `level` and is always for a vector
    /// already in the storage
    /// (ROT) space:
    /// - Leaf partitions: [`crate::quantize::rabitq::encode_leaf_value_rabitq`]
    ///   (absolute-vector RaBitQ payload).
    /// - Interior partitions: [`crate::encoding::encode_vector_value`] (raw
    ///   `f32` bytes).
    ///
    /// Implementations must pessimistically lock all referenced partition
    /// metadata keys (for update) in a deterministic order before applying any
    /// writes. This prevents deadlocks between concurrent batch inserts and
    /// ensures split/merge state transitions cannot race with the KV writes.
    ///
    /// If any target partition is missing or does not allow adding vectors,
    /// returns [`AddToPartitionsBatchOutcome::Retry`]. In that case, no vector
    /// writes are applied and callers should reroute the rejected partition
    /// batches and retry.
    async fn add_to_partitions_batch(
        &mut self,
        level: Level,
        partitions: Vec<PartitionBatch>,
    ) -> Result<AddToPartitionsBatchOutcome>;

    /// Removes a vector from the partition. No-op if the key is not present.
    /// Returns `Error::ConditionFailed(..)`, `Error::PartitionNotFound(..)`, or
    async fn remove_from_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        child_key: ChildKey,
    ) -> Result<()>;

    /// Finds vectors closest to the query vector within specified partitions.
    /// Updates `count` in each `PartitionToSearch` entry.
    async fn search_partitions(
        &mut self,
        to_search: &mut [PartitionToSearch],
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> Result<()>;
}
