// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use async_trait::async_trait;

use crate::{
    DistanceMetric, VectorRef,
    childkey::ChildKey,
    partition_meta::{Level, PartitionKey, PartitionMetadata},
    search_set::SearchSet,
    store::PartitionToSearch,
    store_error::Result,
};

/// Txn enables callers to make changes to the stored index in a transactional
/// context. Changes might be directly committed to the store or simply buffered
/// up for later commit. Changes might be committed as part of a larger
/// transaction that includes non-vector index changes as well.
///
/// The trait is carefully designed to allow batching of important
/// operations like searching so that the search could be conducted at remote
/// nodes, close to the data.
///
/// Txn implementations are not thread-safe.
#[async_trait]
pub trait Txn: Send + Sync {
    /// Returns metadata for the given partition.
    /// If `for_update` is true, the store may perform locking.
    async fn get_partition_metadata(
        &mut self,
        partition_key: PartitionKey,
        for_update: bool,
    ) -> Result<PartitionMetadata>;

    /// Adds a vector to the given partition, overwriting if the key exists.
    /// Returns `Error::ConditionFailed`, `Error::PartitionNotFound`, or
    async fn add_to_partition(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        vec: VectorRef<'_>,
        child_key: ChildKey,
    ) -> Result<()>;

    /// Adds multiple vectors to the given partition, overwriting if the keys
    /// exist.
    ///
    /// `records` contains `(child_key, encoded_vector_value)` pairs, where
    /// `encoded_vector_value` is the result of
    /// [`crate::encoding::encode_vector_value`] for a vector already in the
    /// storage (ROT) space.
    ///
    /// Returns `Error::ConditionFailed` or `Error::PartitionNotFound`.
    async fn add_to_partition_batch(
        &mut self,
        partition_key: PartitionKey,
        level: Level,
        records: Vec<(ChildKey, Vec<u8>)>,
    ) -> Result<()>;

    /// Removes a vector from the partition. No-op if the key is not present.
    /// Returns `Error::ConditionFailed`, `Error::PartitionNotFound`, or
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
