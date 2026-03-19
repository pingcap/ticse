// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{future::Future, pin::Pin};

use async_trait::async_trait;

use crate::{
    Vector, VectorRef,
    childkey::ChildKey,
    partition::Partition,
    partition_meta::{Level, PartitionKey, PartitionMetadata, PartitionStateDetails},
    store_error::Result,
    txn::Txn,
};

/// Contains information about a partition to be searched.
#[derive(Clone)]
pub struct PartitionToSearch {
    /// The key of the partition to search.
    pub key: PartitionKey,
    /// ExcludeLeafVectors indicates that the search should not return vectors
    /// if this turns out to be a leaf partition. When inserting a new
    /// vector into the index, it is never necessary to scan leaf vectors.
    /// However, until the partition metadata is scanned, it is not known
    /// whether a root partition is a leaf partition.
    pub exclude_leaf_vectors: bool,
    /// The partition's level in the K-means tree.
    pub level: Level,
    /// The latest state information from the partition metadata.
    /// This is used by workers to detect interference from other agents that
    /// are updating the partition.
    pub state_details: PartitionStateDetails,
    /// The number of vectors in the searched partition (output).
    pub count: usize,
}

/// Contains information for fetching partition metadata.
pub struct PartitionMetadataToGet {
    /// Specifies which partition's metadata to fetch.
    pub key: PartitionKey,
    /// The metadata for the partition (output).
    metadata: Option<PartitionMetadata>,
}

impl PartitionMetadataToGet {
    /// Creates a new `PartitionMetadataToGet` for the specified partition key.
    pub fn new(key: PartitionKey) -> Self {
        Self {
            key,
            metadata: None,
        }
    }

    /// Returns a reference to the fetched metadata.
    ///
    /// # Panics
    /// Panics if the metadata has not been populated via
    /// [`Store::try_get_partition_metadata`].
    pub fn get_metadata_ref(&self) -> &PartitionMetadata {
        self.metadata
            .as_ref()
            .expect("metadata not populated; call Store::try_get_partition_metadata first")
    }

    /// Returns an owned copy of the fetched metadata.
    ///
    /// This clones the metadata (including the centroid buffer) and can be
    /// expensive for high-dimensional indexes. Prefer
    /// [`Self::get_metadata_ref`] when a borrow is sufficient, or
    /// [`Self::take_metadata`] when you need owned metadata once and can
    /// consume this entry.
    ///
    /// # Panics
    /// Panics if the metadata has not been populated via
    /// [`Store::try_get_partition_metadata`].
    pub fn get_metadata(&self) -> PartitionMetadata {
        self.metadata
            .as_ref()
            .expect("metadata not populated; call Store::try_get_partition_metadata first")
            .clone()
    }

    /// Takes the fetched metadata, leaving this entry empty.
    ///
    /// This is useful for avoiding a potentially expensive clone of the
    /// centroid buffer when callers only need owned metadata once.
    ///
    /// # Panics
    /// Panics if the metadata has not been populated via
    /// [`Store::try_get_partition_metadata`].
    pub fn take_metadata(&mut self) -> PartitionMetadata {
        self.metadata
            .take()
            .expect("metadata not populated; call Store::try_get_partition_metadata first")
    }

    /// Sets the fetched metadata for this entry.
    pub fn set_metadata(&mut self, metadata: PartitionMetadata) {
        self.metadata = Some(metadata);
    }
}

/// A group of vectors to move from one source partition into a shared target.
#[derive(Clone, Copy)]
pub struct MoveSourceBatch<'a> {
    /// Source partition key.
    pub source_partition_key: PartitionKey,
    /// Child keys to move from this source partition.
    pub child_keys: &'a [ChildKey],
}

/// A boxed, `Send`-able future used by store/transaction traits.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// A transaction runner closure used by [`Store::run_transaction`].
pub type TxnRunner<'a> =
    dyn for<'b> FnOnce(&'b mut dyn Txn) -> BoxFuture<'b, Result<()>> + Send + 'a;

/// Store encapsulates the component that's actually storing the vectors.
/// Callers can use Store to start and commit transactions against the store
/// that update its structure and contents.
///
/// Store implementations must be thread-safe. There should typically be only
/// one Store instance in the process for each index.
#[async_trait]
pub trait Store: Send + Sync {
    /// Invokes the given function in the scope of a new transaction.
    /// If the function returns an error, the transaction is aborted,
    /// otherwise it is committed.
    async fn run_transaction(&self, f: Box<TxnRunner<'_>>) -> Result<()>;

    /// Allocates a new, globally unique partition key.
    async fn make_partition_key(&self) -> Result<PartitionKey>;

    /// Estimates the number of vectors in the given partition.
    ///
    /// Implementations may use persisted hints (e.g. partition `count_hint`)
    /// when available, and may fall back to scanning at most `max_count` keys.
    ///
    /// This is intended for threshold checks (e.g. "is this partition at least
    /// `max_partition_size` large?") without paying the cost of scanning an
    /// entire partition.
    ///
    /// Returns 0 if the partition does not exist.
    async fn estimate_partition_count(
        &self,
        partition_key: PartitionKey,
        max_count: usize,
    ) -> Result<usize>;

    /// Constructs a new, empty partition.
    /// Returns `Error::ConditionFailed(..)` if the partition already exists.
    async fn try_create_empty_partition(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
    ) -> Result<()>;

    /// Deletes the specified partition.
    /// Returns `Error::PartitionNotFound(..)` if the partition does not exist.
    async fn try_delete_partition(&self, partition_key: PartitionKey) -> Result<()>;

    /// Returns the requested partition.
    /// Returns `Error::PartitionNotFound(..)` if the partition does not exist.
    async fn try_get_partition(&self, partition_key: PartitionKey) -> Result<Partition>;

    /// Returns the child partition keys referenced by `partition_key`.
    ///
    /// This is intended for interior partitions that store child centroids
    /// keyed by `ChildKey::PartitionKey`.
    ///
    /// Implementations should avoid decoding vector values and should prefer
    /// scanning keys (e.g. `scan_keys`) to reduce CPU and allocation costs on
    /// read/write hot paths (such as insert fallback routing).
    ///
    /// For leaf partitions, this returns an empty vector.
    async fn try_get_partition_child_partition_keys(
        &self,
        partition_key: PartitionKey,
    ) -> Result<Vec<PartitionKey>> {
        let partition = self.try_get_partition(partition_key).await?;
        Ok(partition
            .child_keys()
            .iter()
            .filter_map(|child_key| match child_key {
                ChildKey::PartitionKey(partition_key) => Some(*partition_key),
                ChildKey::VectorKey(_) => None,
            })
            .collect())
    }

    /// Returns the metadata of the requested partitions.
    /// If a partition does not exist, its state is set to `Missing`.
    async fn try_get_partition_metadata(&self, to_get: &mut [PartitionMetadataToGet])
    -> Result<()>;

    /// Updates partition metadata if it matches the expected value.
    /// Returns `Error::ConditionFailed(..)` on mismatch or
    /// `Error::PartitionNotFound(..)`.
    async fn try_update_partition_metadata(
        &self,
        partition_key: PartitionKey,
        metadata: &PartitionMetadata,
        expected: &PartitionMetadata,
    ) -> Result<()>;

    /// Updates the partition's state to `Merging` if `if_ready_key` is `Ready`.
    /// Returns `Error::ConditionFailed(..)` on metadata mismatch or
    /// `Error::PartitionNotFound(..)`.
    async fn try_start_merge(
        &self,
        partition_key: PartitionKey,
        expected: &PartitionMetadata,
        if_ready_key: PartitionKey,
    ) -> Result<()>;

    /// Adds vectors to the specified partition.
    /// Returns `true` if at least one vector was added.
    /// Returns `Error::ConditionFailed(..)` on metadata mismatch or
    /// `Error::PartitionNotFound(..)`.
    async fn try_add_to_partition(
        &self,
        partition_key: PartitionKey,
        vectors: &[Vector],
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<bool>;

    /// Removes vectors from the partition by their child keys.
    /// Returns `true` if any vector was removed.
    /// Returns `Error::ConditionFailed(..)` on metadata mismatch or
    /// `Error::PartitionNotFound(..)`.
    async fn try_remove_from_partition(
        &self,
        partition_key: PartitionKey,
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<bool>;

    /// Atomically moves multiple vectors from a source partition to a target
    /// partition.
    ///
    /// Returns the number of vectors moved (each move removes the vector from
    /// the source and adds it to the target).
    ///
    /// Returns `Error::ConditionFailed(..)` on target metadata mismatch.
    async fn try_move_vectors(
        &self,
        source_partition_key: PartitionKey,
        target_partition_key: PartitionKey,
        vectors: &[VectorRef<'_>],
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<usize>;

    /// Atomically moves vectors from multiple source partitions into one target
    /// partition.
    ///
    /// The operation removes each moved vector from its source partition and
    /// inserts it into the target partition in the same transaction.
    ///
    /// Returns the total number of vectors moved.
    ///
    /// Returns `Error::ConditionFailed(..)` on target metadata mismatch.
    async fn try_move_vectors_multi_source(
        &self,
        target_partition_key: PartitionKey,
        moves: &[MoveSourceBatch<'_>],
        expected: &PartitionMetadata,
    ) -> Result<usize>;

    /// Atomically copies multiple vectors from a source partition to a target
    /// partition using the source's existing encoded value bytes.
    ///
    /// This operation is intended for split copy paths that want to avoid
    /// decode/re-encode overhead and preserve source value encoding semantics.
    ///
    /// Returns the number of vectors copied.
    ///
    /// Returns `Error::ConditionFailed(..)` on target metadata mismatch.
    async fn try_copy_vectors_by_child_keys(
        &self,
        source_partition_key: PartitionKey,
        target_partition_key: PartitionKey,
        child_keys: &[ChildKey],
        expected: &PartitionMetadata,
    ) -> Result<usize>;

    /// Removes all vectors in the specified partition.
    /// Returns the number of vectors cleared.
    /// Returns `Error::ConditionFailed(..)` on metadata mismatch or
    /// `Error::PartitionNotFound(..)`.
    async fn try_clear_partition(
        &self,
        partition_key: PartitionKey,
        expected: &PartitionMetadata,
    ) -> Result<usize>;
}
