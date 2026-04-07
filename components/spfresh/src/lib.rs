// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
#![cfg_attr(
    target_arch = "x86_64",
    feature(avx512_target_feature, stdarch_x86_avx512)
)]

//! SPFresh-style vector index for TiDB/TiKV.
//!
//! This crate groups vectors into small leaf partitions and indexes partitions
//! with a single K-means tree. All vectors are stored and searched in a
//! randomized orthogonal transform (ROT) space to reduce skew while preserving
//! distances/angles.
//!
//! Normalization depends on [`DistanceMetric`]:
//! - `Cosine`: leaf vectors and routing centroids are unit-normalized.
//! - `InnerProduct`: routing centroids are unit-normalized (spherical
//!   centroids).
//! - `L2Squared`: no normalization.

mod cache_eviction;
/// Child key types used for routing (partitions) and payload vectors.
pub mod childkey;
// Utilities for de-duplicating `childkey::ChildKey` values during search.
mod childkey_dedup;
mod encoding;
/// Background maintenance tasks (split/merge) and worker orchestration.
pub mod fixup;
/// Main index API, configuration, and orchestration.
pub mod index;
/// Process-local cache for active index instances.
pub mod index_manager;
mod index_meta;
/// Balanced K-means tree construction and clustering utilities.
pub mod kmeans;
/// In-memory KV client used by unit tests.
pub mod kv_client_mock;
/// Thin wrapper over `tikv-client` transactions used by [`kvstore`].
pub mod kv_txn_client;
/// TiKV-backed implementation of the [`store::Store`] trait.
pub mod kvstore;
mod kvtxn;
// Prometheus metrics for this crate.
mod metrics;
/// In-memory representation of a partition (metadata + vectors).
pub mod partition;
mod partition_cache;
/// Persisted partition metadata and split/merge state machine.
pub mod partition_meta;
mod quantize;
/// Random orthogonal transform (ROT) for storage/search space.
pub mod rot;
/// Candidate set and result management for tree/leaf search.
pub mod search_set;
/// Beam searcher that traverses the K-means tree.
pub mod searcher;
/// Storage abstraction over TiKV (or mocks).
pub mod store;
/// Store-specific error types and conversions.
pub mod store_error;
#[cfg(test)]
/// Shared unit-test helpers reused across `src` test modules.
pub mod test_util;
/// Helpers for decoding original vectors from TiKV row values.
pub mod tikv_row_vector;
/// Transaction abstraction used by the store and index.
pub mod txn;
/// Vector types and distance metric helpers.
pub mod vector;
mod vector_key_decode;

pub use encoding::encode_index_key_prefix;
pub use partition_cache::PartitionCacheConfig;
pub use vector::{DistanceMetric, Vector, VectorRef};
