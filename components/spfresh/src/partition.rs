// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use bytes::Bytes;

use crate::{
    DistanceMetric, Vector, VectorRef,
    childkey::ChildKey,
    partition_meta::{Level, PartitionKey, PartitionMetadata},
    quantize::rabitq::{
        LeafValueRabitqDecodedRef, LeafValueRabitqRef, RabitqQueryContext, dot_f32_i8_x2,
        estimate_distance_and_bound, estimate_distance_and_bound_with_dot_sum,
        extend_leaf_signed_mags,
    },
    search_set::{SearchResult, SearchSet},
    vector::{measure_distance, norm},
};

/// RootKey is the well-known identifier for the root partition. All non-root
/// partition keys are greater than this.
pub const ROOT_KEY: PartitionKey = 1;

/// KeyBytes refers to the unique row in the primary index that contains the
/// indexed vector. It typically contains part or all of the primary key for the
/// row.
pub type KeyBytes = Bytes;

/// MAX_PARTITION_SIZE is the maximum number of vectors allowed in a partition.
pub const MAX_PARTITION_SIZE: u32 = 8192;

// Leaf search is a high-QPS path. Recording Prometheus histograms per leaf scan
// can be expensive, so we sample duration histograms while keeping the scanned
// candidate counter exact.
const LEAF_SEARCH_DURATION_SAMPLE_MASK: u64 = 0xff; // 1/256
static LEAF_SEARCH_DURATION_SAMPLE_COUNTER: AtomicU64 = AtomicU64::new(0);

// Leaf search computes distances for every vector, but most candidates are
// dropped before they ever matter globally. Keep only child indexes here so
// the hot path avoids cloning `Bytes` for losers.
#[derive(Clone, Debug, PartialEq)]
struct LeafSearchCandidate {
    child_idx: usize,
    query_distance: f64,
    error_bound: f64,
    centroid_distance: f64,
}

impl LeafSearchCandidate {
    fn compare(&self, other: &Self, child_keys: &[ChildKey]) -> std::cmp::Ordering {
        match self.query_distance.total_cmp(&other.query_distance) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }

        match self.error_bound.total_cmp(&other.error_bound) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }

        child_keys[self.child_idx].compare(&child_keys[other.child_idx])
    }
}

// `/vector_search` does not request centroid distances. Keep the default leaf
// candidate struct smaller on that path so we write less per scanned vector.
#[derive(Clone, Debug, PartialEq)]
struct LeafSearchCandidateNoCentroid {
    child_idx: usize,
    query_distance: f64,
    error_bound: f64,
}

impl LeafSearchCandidateNoCentroid {
    fn compare(&self, other: &Self, child_keys: &[ChildKey]) -> std::cmp::Ordering {
        match self.query_distance.total_cmp(&other.query_distance) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }

        match self.error_bound.total_cmp(&other.error_bound) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }

        child_keys[self.child_idx].compare(&child_keys[other.child_idx])
    }
}

fn prune_leaf_search_candidates(
    candidates: &mut Vec<LeafSearchCandidate>,
    child_keys: &[ChildKey],
    max_results: usize,
) {
    if max_results == 0 {
        candidates.clear();
        return;
    }

    if candidates.len() > max_results {
        candidates.select_nth_unstable_by(max_results, |a, b| a.compare(b, child_keys));
        candidates.truncate(max_results);
    }
    // The retained set is all the caller needs here. `SearchSet` re-sorts after
    // merging candidates across partitions, so per-partition output order does
    // not affect correctness.
}

fn prune_leaf_search_candidates_without_centroid(
    candidates: &mut Vec<LeafSearchCandidateNoCentroid>,
    child_keys: &[ChildKey],
    max_results: usize,
) {
    if max_results == 0 {
        candidates.clear();
        return;
    }

    if candidates.len() > max_results {
        candidates.select_nth_unstable_by(max_results, |a, b| a.compare(b, child_keys));
        candidates.truncate(max_results);
    }
}

#[inline]
fn should_sample_leaf_search_durations() -> bool {
    (LEAF_SEARCH_DURATION_SAMPLE_COUNTER.fetch_add(1, Ordering::Relaxed)
        & LEAF_SEARCH_DURATION_SAMPLE_MASK)
        == 0
}

/// Partition contains a set of vectors that are clustered around a
/// centroid in some level of the K-means tree. Each vector is associated with a
/// primary key if this is a leaf partition, or a child partition key if this is
/// a branch/root partition.
pub struct Partition {
    metadata: PartitionMetadata,
    child_keys: Vec<ChildKey>,
    data: PartitionData,
}

#[derive(Clone)]
enum PartitionData {
    Interior { vectors: Vec<Vector> },
    LeafRabitq(LeafRabitqPartition),
}

#[derive(Clone)]
pub(crate) struct LeafRabitqPartition {
    dims: usize,
    vls: Vec<f32>,
    rough_biases: Vec<f32>,
    rough_errors: Vec<f32>,
    signed_mags: Vec<i8>,
}

impl LeafRabitqPartition {
    pub(crate) fn new_empty(dims: usize) -> Self {
        Self {
            dims,
            vls: Vec::new(),
            rough_biases: Vec::new(),
            rough_errors: Vec::new(),
            signed_mags: Vec::new(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.vls.len()
    }

    #[cfg(test)]
    pub(crate) fn clear(&mut self) {
        self.vls.clear();
        self.rough_biases.clear();
        self.rough_errors.clear();
        self.signed_mags.clear();
    }

    pub(crate) fn reserve(&mut self, n: usize) {
        self.vls.reserve(n);
        self.rough_biases.reserve(n);
        self.rough_errors.reserve(n);
        self.signed_mags.reserve(n.saturating_mul(self.dims));
    }

    pub(crate) fn push_value(&mut self, leaf: LeafValueRabitqRef<'_>) {
        self.vls.push(leaf.vl);
        self.rough_biases.push(leaf.rough_bias);
        self.rough_errors.push(leaf.rough_error);
        extend_leaf_signed_mags(
            &mut self.signed_mags,
            self.dims,
            leaf.binary_code,
            leaf.ex_code,
        );
    }

    pub(crate) fn value(&self, idx: usize) -> LeafValueRabitqDecodedRef<'_> {
        let mags_start = idx * self.dims;
        LeafValueRabitqDecodedRef {
            vl: self.vls[idx],
            rough_bias: self.rough_biases[idx],
            rough_error: self.rough_errors[idx],
            signed_mags: &self.signed_mags[mags_start..mags_start + self.dims],
        }
    }
}

impl Partition {
    /// Creates a new in-memory partition from its metadata, vectors, and child
    /// keys.
    pub fn new(
        metadata: PartitionMetadata,
        vectors: Vec<Vector>,
        child_keys: Vec<ChildKey>,
    ) -> Self {
        assert_eq!(
            vectors.len(),
            child_keys.len(),
            "partition vectors/keys length mismatch: {} vs {}",
            vectors.len(),
            child_keys.len()
        );
        Partition {
            metadata,
            child_keys,
            data: PartitionData::Interior { vectors },
        }
    }

    pub(crate) fn new_leaf_rabitq(
        metadata: PartitionMetadata,
        child_keys: Vec<ChildKey>,
        leaf: LeafRabitqPartition,
    ) -> Self {
        assert_eq!(
            leaf.len(),
            child_keys.len(),
            "partition vectors/keys length mismatch: {} vs {}",
            leaf.len(),
            child_keys.len()
        );
        Partition {
            metadata,
            child_keys,
            data: PartitionData::LeafRabitq(leaf),
        }
    }

    /// clone_partition makes a deep copy of this partition. Changes to the
    /// original or clone do not affect the other.
    pub fn clone_partition(&self) -> Partition {
        Partition {
            metadata: self.metadata.clone(),
            child_keys: self.child_keys.clone(),
            data: self.data.clone(),
        }
    }

    /// metadata returns metadata for the partition.
    pub fn metadata(&self) -> &PartitionMetadata {
        &self.metadata
    }

    /// metadata_mut returns mutable metadata for the partition.
    pub fn metadata_mut(&mut self) -> &mut PartitionMetadata {
        &mut self.metadata
    }

    /// count is the number of vectors in the partition.
    pub fn count(&self) -> usize {
        self.child_keys.len()
    }

    /// level is the level of this partition in the K-means tree. The leaf level
    /// always has the well-known value of one.
    pub fn level(&self) -> Level {
        self.metadata.level
    }

    /// centroid is the full-sized centroid vector for this partition.
    /// NOTE: The centroid is immutable and therefore this method is
    /// thread-safe.
    pub fn centroid(&self) -> &Vector {
        &self.metadata.centroid
    }

    /// child_keys point to the location of the full-size vectors that are
    /// in this partition. If this is a leaf partition, then these are primary
    /// keys that point to rows in the primary index. If this is a
    /// branch/root partition, then these are the keys of child partitions.
    pub fn child_keys(&self) -> &[ChildKey] {
        &self.child_keys
    }

    /// vectors returns the in-memory vectors in this partition.
    ///
    /// Leaf partitions persist RaBitQ payloads and therefore do not keep full
    /// vectors resident in memory. For leaf partitions this returns an empty
    /// slice.
    pub fn vectors(&self) -> &[Vector] {
        match &self.data {
            PartitionData::Interior { vectors } => vectors,
            PartitionData::LeafRabitq(_) => &[],
        }
    }

    pub(crate) fn leaf_rabitq_partition(&self) -> Option<&LeafRabitqPartition> {
        match &self.data {
            PartitionData::LeafRabitq(leaf) => Some(leaf),
            PartitionData::Interior { .. } => None,
        }
    }

    fn interior_vectors_mut(&mut self) -> &mut Vec<Vector> {
        match &mut self.data {
            PartitionData::Interior { vectors } => vectors,
            PartitionData::LeafRabitq(_) => {
                panic!("attempted to mutate leaf rabitq partition via raw vector APIs")
            }
        }
    }

    /// Takes ownership of all vectors and child keys in this partition,
    /// leaving it empty.
    ///
    /// The returned vectors and child keys preserve one-to-one ordering.
    pub(crate) fn take_interior_vectors_and_child_keys(&mut self) -> (Vec<Vector>, Vec<ChildKey>) {
        match &mut self.data {
            PartitionData::Interior { vectors } => (
                std::mem::take(vectors),
                std::mem::take(&mut self.child_keys),
            ),
            PartitionData::LeafRabitq(_) => {
                panic!("attempted to drain leaf rabitq partition via raw vector APIs")
            }
        }
    }

    /// add the given vector as part of this partition. If a vector with
    /// the same key is already in the partition, update its value if
    /// "overwrite" is true, else no-op. Return true if no duplicate was
    /// found and a new vector was added to the partition.
    pub fn add(&mut self, vec: Vector, child_key: ChildKey, overwrite: bool) -> bool {
        let offset = self.find(&child_key);
        if let Some(offset) = offset {
            if overwrite {
                // Remove the vector from the partition and re-add it below.
                self.swap_remove(offset);
            } else {
                // Skip the add.
                return false;
            }
        }

        self.interior_vectors_mut().push(vec);
        self.child_keys.push(child_key);

        offset.is_none()
    }

    #[cfg(test)]
    /// add_set adds the given set of vectors as part of this partition. If a
    /// vector with the same key is already in the partition, its value is
    /// overwritten if "overwrite" is true, else it is not added. If at least
    /// one vector was added to the set, then add_set returns true.
    ///
    /// NOTE: add_set assumes that there are no duplicate keys in the input set.
    pub fn add_set(
        &mut self,
        vectors: Vec<Vector>,
        child_keys: Vec<ChildKey>,
        overwrite: bool,
    ) -> bool {
        if self.count() > 0 {
            // Check for duplicates.
            let mut added = false;
            for i in 0..vectors.len() {
                added = self.add(vectors[i].clone(), child_keys[i].clone(), overwrite) || added;
            }
            return added;
        }

        // No duplicates possible here, so add all vectors to the partition.
        let has_data = !child_keys.is_empty();
        self.interior_vectors_mut().extend(vectors);
        self.child_keys.extend(child_keys);
        has_data
    }

    /// swap_remove removes the vector at the given offset from the partition,
    /// replacing it with the last vector in the partition. The modified
    /// partition has one less element and the last vector's position changes.
    pub fn swap_remove(&mut self, offset: usize) {
        let last_idx = match &self.data {
            PartitionData::Interior { vectors } => vectors.len() - 1,
            PartitionData::LeafRabitq(_) => {
                panic!("attempted to mutate leaf rabitq partition via raw vector APIs")
            }
        };

        if offset != last_idx {
            match &mut self.data {
                PartitionData::Interior { vectors } => vectors.swap(offset, last_idx),
                PartitionData::LeafRabitq(_) => unreachable!(),
            }
            self.child_keys.swap(offset, last_idx);
        }

        match &mut self.data {
            PartitionData::Interior { vectors } => {
                vectors.pop();
            }
            PartitionData::LeafRabitq(_) => unreachable!(),
        }
        self.child_keys.pop();
    }

    /// swap_remove_by_key calls swap_remove with the offset of the given
    /// child key in the partition. If no matching child key can be found,
    /// it returns false.
    pub fn swap_remove_by_key(&mut self, child_key: &ChildKey) -> bool {
        if let Some(offset) = self.find(child_key) {
            self.swap_remove(offset);
            true
        } else {
            false
        }
    }

    /// find returns the offset of the given child key in the partition, or None
    /// if the key cannot be found.
    pub fn find(&self, child_key: &ChildKey) -> Option<usize> {
        self.child_keys.iter().position(|k| k == child_key)
    }

    #[cfg(test)]
    /// clear removes all vectors from the partition and returns the number of
    /// vectors that were cleared. The centroid stays the same.
    pub fn clear(&mut self) -> usize {
        let count = self.child_keys.len();
        match &mut self.data {
            PartitionData::Interior { vectors } => vectors.clear(),
            PartitionData::LeafRabitq(leaf) => leaf.clear(),
        }
        self.child_keys.clear();
        count
    }

    /// search estimates the set of data vectors that are nearest to the given
    /// query vector and returns them in the given search set. Search also
    /// returns the count of vectors in the partition.
    ///
    /// The caller must provide `query_vector` in the same space as this
    /// partition's stored vectors (ROT-applied, and possibly normalized).
    ///
    /// NOTE: Interior partitions compute exact distances. Leaf partitions
    /// compute approximate distances (with an error bound) from their RaBitQ
    /// payloads.
    pub fn search(
        &self,
        partition_key: PartitionKey,
        query_vector: VectorRef<'_>,
        search_set: &mut SearchSet,
        distance_metric: DistanceMetric,
    ) -> anyhow::Result<usize> {
        let count = self.count();
        if count == 0 {
            return Ok(0);
        }

        if !search_set.excluded_partitions.is_empty()
            && search_set.excluded_partitions.contains(&partition_key)
        {
            return Ok(count);
        }

        let match_key = search_set.match_key.clone();
        let include_centroid_distances = search_set.include_centroid_distances;
        let include_vectors = search_set.include_vectors;
        let centroid = self.metadata.centroid.as_ref();

        match &self.data {
            PartitionData::LeafRabitq(leaf) => {
                if leaf.dims != query_vector.len() {
                    anyhow::bail!(
                        "leaf vector dims mismatch: leaf={}, query={}",
                        leaf.dims,
                        query_vector.len()
                    );
                }

                let query_ctx = RabitqQueryContext::new(distance_metric, query_vector);
                let record_durations = should_sample_leaf_search_durations();
                let leaf_search_start = record_durations.then(Instant::now);
                let mut scanned = 0usize;

                if !include_centroid_distances {
                    if match_key.is_some() {
                        for (idx, child_key) in self.child_keys.iter().enumerate() {
                            if let Some(ref match_key) = match_key {
                                match child_key {
                                    ChildKey::VectorKey(bytes)
                                        if bytes.as_ref() == match_key.as_ref() => {}
                                    _ => continue,
                                }
                            }

                            let leaf_value = leaf.value(idx);
                            let (query_distance, error_bound) =
                                estimate_distance_and_bound(&query_ctx, &leaf_value);

                            search_set.add(SearchResult {
                                query_distance,
                                error_bound,
                                centroid_distance: 0.0,
                                parent_partition_key: partition_key,
                                child_key: child_key.clone(),
                                vector: None,
                            });

                            scanned = scanned.saturating_add(1);
                            break;
                        }
                    } else {
                        let max_results = search_set.max_results_limit();
                        let mut leaf_candidates =
                            Vec::<LeafSearchCandidateNoCentroid>::with_capacity(
                                self.child_keys.len(),
                            );
                        let query = query_vector.data();
                        let mut idx = 0usize;
                        while idx + 2 <= self.child_keys.len() {
                            let leaf_value0 = leaf.value(idx);
                            let leaf_value1 = leaf.value(idx + 1);
                            let (dot0, dot1) = dot_f32_i8_x2(
                                query,
                                leaf_value0.signed_mags,
                                leaf_value1.signed_mags,
                            );

                            let (query_distance0, error_bound0) =
                                estimate_distance_and_bound_with_dot_sum(
                                    &query_ctx,
                                    &leaf_value0,
                                    dot0,
                                );
                            leaf_candidates.push(LeafSearchCandidateNoCentroid {
                                child_idx: idx,
                                query_distance: query_distance0,
                                error_bound: error_bound0,
                            });

                            let (query_distance1, error_bound1) =
                                estimate_distance_and_bound_with_dot_sum(
                                    &query_ctx,
                                    &leaf_value1,
                                    dot1,
                                );
                            leaf_candidates.push(LeafSearchCandidateNoCentroid {
                                child_idx: idx + 1,
                                query_distance: query_distance1,
                                error_bound: error_bound1,
                            });

                            scanned = scanned.saturating_add(2);
                            idx += 2;
                        }

                        if idx < self.child_keys.len() {
                            let leaf_value = leaf.value(idx);
                            let (query_distance, error_bound) =
                                estimate_distance_and_bound(&query_ctx, &leaf_value);
                            leaf_candidates.push(LeafSearchCandidateNoCentroid {
                                child_idx: idx,
                                query_distance,
                                error_bound,
                            });
                            scanned = scanned.saturating_add(1);
                        }

                        prune_leaf_search_candidates_without_centroid(
                            &mut leaf_candidates,
                            &self.child_keys,
                            max_results,
                        );
                        for candidate in leaf_candidates {
                            search_set.add(SearchResult {
                                query_distance: candidate.query_distance,
                                error_bound: candidate.error_bound,
                                centroid_distance: 0.0,
                                parent_partition_key: partition_key,
                                child_key: self.child_keys[candidate.child_idx].clone(),
                                vector: None,
                            });
                        }
                    }
                } else {
                    let centroid_ctx = if matches!(
                        distance_metric,
                        DistanceMetric::L2Squared | DistanceMetric::InnerProduct
                    ) {
                        Some(RabitqQueryContext::new(distance_metric, centroid))
                    } else {
                        None
                    };
                    let centroid_norm = if matches!(distance_metric, DistanceMetric::Cosine) {
                        Some(norm(centroid))
                    } else {
                        None
                    };
                    let centroid_dot_ctx = if matches!(distance_metric, DistanceMetric::Cosine) {
                        Some(RabitqQueryContext::new(
                            DistanceMetric::InnerProduct,
                            centroid,
                        ))
                    } else {
                        None
                    };
                    let centroid_distance_for =
                        |leaf_value: &LeafValueRabitqDecodedRef<'_>| -> f64 {
                            match distance_metric {
                                DistanceMetric::Cosine => {
                                    let centroid_norm =
                                        centroid_norm.expect("centroid_norm must be computed");
                                    let centroid_dot_ctx = centroid_dot_ctx
                                        .as_ref()
                                        .expect("centroid_dot_ctx must be computed");
                                    let x_norm = (leaf_value.rough_bias as f64).max(0.0).sqrt();
                                    if centroid_norm == 0.0 || x_norm == 0.0 {
                                        1.0
                                    } else {
                                        let (dot_dist, _dot_bound) = estimate_distance_and_bound(
                                            centroid_dot_ctx,
                                            leaf_value,
                                        );
                                        let dot_hat = -dot_dist;
                                        let cosine_dist = 1.0 - dot_hat / (centroid_norm * x_norm);
                                        cosine_dist.clamp(0.0, 2.0)
                                    }
                                }
                                _ => {
                                    let centroid_ctx = centroid_ctx
                                        .as_ref()
                                        .expect("centroid_ctx must be present");
                                    let (dist, _bound) =
                                        estimate_distance_and_bound(centroid_ctx, leaf_value);
                                    dist
                                }
                            }
                        };

                    if match_key.is_some() {
                        for (idx, child_key) in self.child_keys.iter().enumerate() {
                            if let Some(ref match_key) = match_key {
                                match child_key {
                                    ChildKey::VectorKey(bytes)
                                        if bytes.as_ref() == match_key.as_ref() => {}
                                    _ => continue,
                                }
                            }

                            let leaf_value = leaf.value(idx);
                            let (query_distance, error_bound) =
                                estimate_distance_and_bound(&query_ctx, &leaf_value);
                            let centroid_distance = centroid_distance_for(&leaf_value);

                            search_set.add(SearchResult {
                                query_distance,
                                error_bound,
                                centroid_distance,
                                parent_partition_key: partition_key,
                                child_key: child_key.clone(),
                                vector: None,
                            });

                            scanned = scanned.saturating_add(1);
                            break;
                        }
                    } else {
                        let max_results = search_set.max_results_limit();
                        let mut leaf_candidates = Vec::with_capacity(self.child_keys.len());
                        let query = query_vector.data();
                        let mut idx = 0usize;
                        while idx + 2 <= self.child_keys.len() {
                            let leaf_value0 = leaf.value(idx);
                            let leaf_value1 = leaf.value(idx + 1);
                            let (dot0, dot1) = dot_f32_i8_x2(
                                query,
                                leaf_value0.signed_mags,
                                leaf_value1.signed_mags,
                            );

                            let (query_distance0, error_bound0) =
                                estimate_distance_and_bound_with_dot_sum(
                                    &query_ctx,
                                    &leaf_value0,
                                    dot0,
                                );
                            let centroid_distance0 = centroid_distance_for(&leaf_value0);
                            leaf_candidates.push(LeafSearchCandidate {
                                child_idx: idx,
                                query_distance: query_distance0,
                                error_bound: error_bound0,
                                centroid_distance: centroid_distance0,
                            });

                            let (query_distance1, error_bound1) =
                                estimate_distance_and_bound_with_dot_sum(
                                    &query_ctx,
                                    &leaf_value1,
                                    dot1,
                                );
                            let centroid_distance1 = centroid_distance_for(&leaf_value1);
                            leaf_candidates.push(LeafSearchCandidate {
                                child_idx: idx + 1,
                                query_distance: query_distance1,
                                error_bound: error_bound1,
                                centroid_distance: centroid_distance1,
                            });

                            scanned = scanned.saturating_add(2);
                            idx += 2;
                        }

                        if idx < self.child_keys.len() {
                            let leaf_value = leaf.value(idx);
                            let (query_distance, error_bound) =
                                estimate_distance_and_bound(&query_ctx, &leaf_value);
                            let centroid_distance = centroid_distance_for(&leaf_value);
                            leaf_candidates.push(LeafSearchCandidate {
                                child_idx: idx,
                                query_distance,
                                error_bound,
                                centroid_distance,
                            });
                            scanned = scanned.saturating_add(1);
                        }

                        prune_leaf_search_candidates(
                            &mut leaf_candidates,
                            &self.child_keys,
                            max_results,
                        );
                        for candidate in leaf_candidates {
                            search_set.add(SearchResult {
                                query_distance: candidate.query_distance,
                                error_bound: candidate.error_bound,
                                centroid_distance: candidate.centroid_distance,
                                parent_partition_key: partition_key,
                                child_key: self.child_keys[candidate.child_idx].clone(),
                                vector: None,
                            });
                        }
                    }
                }

                crate::metrics::SPFRESH_LEAF_SEARCH_CANDIDATES_TOTAL.inc_by(scanned as u64);
                if let Some(leaf_search_start) = leaf_search_start {
                    crate::metrics::SPFRESH_LEAF_SCAN_DURATION_SECONDS
                        .observe(leaf_search_start.elapsed().as_secs_f64());
                }
            }
            PartitionData::Interior { vectors } => {
                for (vector, child_key) in vectors.iter().zip(self.child_keys.iter()) {
                    if let Some(ref match_key) = match_key {
                        match child_key {
                            ChildKey::VectorKey(bytes) if bytes.as_ref() == match_key.as_ref() => {}
                            _ => continue,
                        }
                    }

                    let vector_ref = vector.as_ref();
                    let query_distance =
                        measure_distance(distance_metric, query_vector, vector_ref);

                    // Calculate centroid distance if needed.
                    let centroid_distance = if include_centroid_distances {
                        measure_distance(distance_metric, centroid, vector_ref)
                    } else {
                        0.0
                    };

                    let result = SearchResult {
                        query_distance,
                        error_bound: 0.0,
                        centroid_distance,
                        parent_partition_key: partition_key,
                        child_key: child_key.clone(),
                        vector: if include_vectors {
                            Some(vector.clone())
                        } else {
                            None
                        },
                    };

                    search_set.add(result);
                }
            }
        }

        Ok(count)
    }
}

/// create_empty_partition returns an empty partition for the given level and
/// centroid.
pub fn create_empty_partition(metadata: PartitionMetadata) -> Partition {
    Partition::new(metadata, Vec::new(), Vec::new())
}

#[cfg(test)]
mod tests {

    use bytes::Bytes;
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use super::*;
    use crate::{
        DistanceMetric,
        partition_meta::LEAF_LEVEL,
        quantize::rabitq::{
            RabitqQueryContext, decode_leaf_value_rabitq, dot_f32_i8_x2, encode_leaf_value_rabitq,
            estimate_distance_and_bound, estimate_distance_and_bound_with_dot_sum,
        },
        test_util::search_set_with_limit,
    };

    fn create_test_metadata(level: Level, centroid: Vector) -> PartitionMetadata {
        PartitionMetadata::new_ready(level, centroid)
    }

    #[test]
    #[should_panic(expected = "partition vectors/keys length mismatch")]
    fn test_partition_new_rejects_mismatched_lengths() {
        let metadata = create_test_metadata(LEAF_LEVEL, Vector::copy_from_f32(&[0.0]));
        let vectors = vec![Vector::copy_from_f32(&[1.0])];
        let child_keys = vec![ChildKey::PartitionKey(10), ChildKey::PartitionKey(20)];

        let _ = Partition::new(metadata, vectors, child_keys);
    }

    #[test]
    fn test_search_empty_partition() {
        let metadata = create_test_metadata(LEAF_LEVEL, Vector::copy_from_f32(&[0.0, 0.0]));
        let partition = create_empty_partition(metadata);
        let query = VectorRef::from_f32(&[1.0, 1.0]);

        let mut search_set = search_set_with_limit(10);

        let count = partition
            .search(1, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 0);
        assert_eq!(search_set.count(), 0);
    }

    #[test]
    fn test_search_multiple_vectors() {
        let centroid = Vector::copy_from_f32(&[0.0, 0.0, 0.0]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid.clone());

        // Three vectors at different distances from query
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 0.0, 0.0]), // Distance = 1
            Vector::copy_from_f32(&[2.0, 0.0, 0.0]), // Distance = 4
            Vector::copy_from_f32(&[0.5, 0.0, 0.0]), // Distance = 0.25
        ];
        let child_keys = vec![
            ChildKey::PartitionKey(100),
            ChildKey::PartitionKey(200),
            ChildKey::PartitionKey(300),
        ];

        let partition = Partition::new(metadata, vectors, child_keys);
        let query = VectorRef::from_f32(&[0.0, 0.0, 0.0]);

        let mut search_set = search_set_with_limit(10);

        let count = partition
            .search(1, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 3);
        assert_eq!(search_set.count(), 3);

        let results = search_set.pop_results();
        assert_eq!(results.len(), 3);

        // Results should be sorted by distance (closest first)
        assert_eq!(results[0].query_distance, 0.25);
        assert_eq!(results[1].query_distance, 1.0);
        assert_eq!(results[2].query_distance, 4.0);
    }

    #[test]
    fn test_search_with_centroid_distances() {
        let centroid = Vector::copy_from_f32(&[0.0, 0.0]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid.clone());

        let vectors = vec![Vector::copy_from_f32(&[1.0, 1.0])];
        let child_keys = vec![ChildKey::PartitionKey(100)];

        let partition = Partition::new(metadata, vectors, child_keys);
        let query = VectorRef::from_f32(&[2.0, 2.0]);

        let mut search_set = search_set_with_limit(10);
        search_set.include_centroid_distances = true;

        let count = partition
            .search(1, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 1);

        let results = search_set.pop_results();
        assert_eq!(results.len(), 1);

        // Distance from query (2,2) to vector (1,1) = (1^2 + 1^2) = 2
        assert_eq!(results[0].query_distance, 2.0);

        // Distance from centroid (0,0) to vector (1,1) = (1^2 + 1^2) = 2
        assert_eq!(results[0].centroid_distance, 2.0);
    }

    #[test]
    fn test_search_omits_vectors_when_not_requested() {
        let centroid = Vector::copy_from_f32(&[0.0, 0.0]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);

        let vectors = vec![Vector::copy_from_f32(&[1.0, 0.0])];
        let child_keys = vec![ChildKey::PartitionKey(100)];

        let partition = Partition::new(metadata, vectors, child_keys);
        let query = VectorRef::from_f32(&[0.0, 0.0]);

        let mut search_set = search_set_with_limit(10);
        search_set.include_vectors = false;

        let count = partition
            .search(1, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 1);

        let results = search_set.pop_results();
        assert_eq!(results.len(), 1);
        assert!(results[0].vector.is_none());
    }

    #[test]
    fn test_search_respects_match_key_filter() {
        let centroid = Vector::copy_from_f32(&[0.0, 0.0]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);

        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 0.0]),
            Vector::copy_from_f32(&[2.0, 0.0]),
        ];
        let child_keys = vec![
            ChildKey::VectorKey(Bytes::from_static(b"key-a")),
            ChildKey::VectorKey(Bytes::from_static(b"key-b")),
        ];

        let partition = Partition::new(metadata, vectors, child_keys);
        let query = VectorRef::from_f32(&[0.0, 0.0]);

        let mut search_set = search_set_with_limit(10);
        search_set.match_key = Some(Bytes::from_static(b"key-b"));
        search_set.include_vectors = false;

        let count = partition
            .search(1, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 2);

        let results = search_set.pop_results();
        assert_eq!(results.len(), 1);
        assert!(matches!(
            &results[0].child_key,
            ChildKey::VectorKey(bytes) if bytes.as_ref() == b"key-b"
        ));
        assert!(results[0].vector.is_none());
    }

    #[test]
    fn test_search_skips_excluded_partitions() {
        let centroid = Vector::copy_from_f32(&[0.0, 0.0]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);

        let vectors = vec![Vector::copy_from_f32(&[1.0, 0.0])];
        let child_keys = vec![ChildKey::VectorKey(Bytes::from_static(b"key-a"))];

        let partition = Partition::new(metadata, vectors, child_keys);
        let query = VectorRef::from_f32(&[0.0, 0.0]);

        let mut search_set = search_set_with_limit(10);
        search_set.excluded_partitions = vec![1];

        let count = partition
            .search(1, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 1);
        assert!(search_set.pop_results().is_empty());
    }

    #[test]
    fn test_leaf_rabitq_search_matches_full_scan_topk() {
        let dims = 32;
        let centroid = Vector::copy_from_f32(&vec![0.0; dims]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);

        let mut rng = StdRng::seed_from_u64(0x5bf1_3b37);
        let query = (0..dims)
            .map(|_| rng.gen_range(-1.0f32..1.0))
            .collect::<Vec<_>>();
        let query_ref = VectorRef::from_f32(&query);

        let mut leaf = LeafRabitqPartition::new_empty(dims);
        let mut child_keys = Vec::new();
        for i in 0..200usize {
            let v = (0..dims)
                .map(|_| rng.gen_range(-1.0f32..1.0))
                .collect::<Vec<_>>();
            let payload = encode_leaf_value_rabitq(VectorRef::from_f32(&v));
            let decoded = decode_leaf_value_rabitq(&payload, dims).unwrap();
            leaf.push_value(decoded);

            let handle = Bytes::copy_from_slice(&(i as u64).to_le_bytes());
            child_keys.push(ChildKey::VectorKey(handle));
        }

        let partition = Partition::new_leaf_rabitq(metadata, child_keys.clone(), leaf);

        let max_results = 15;
        let query_ctx = RabitqQueryContext::new(DistanceMetric::L2Squared, query_ref);
        let leaf = partition
            .leaf_rabitq_partition()
            .expect("expected leaf rabitq partition");

        // Expected results: full scan + sort by SearchResult ordering.
        let mut expected = Vec::new();
        let query_slice = query_ref.data();
        let mut idx = 0usize;
        while idx + 2 <= child_keys.len() {
            let v0 = leaf.value(idx);
            let v1 = leaf.value(idx + 1);
            let (dot0, dot1) = dot_f32_i8_x2(query_slice, v0.signed_mags, v1.signed_mags);
            let (dist0, bound0) = estimate_distance_and_bound_with_dot_sum(&query_ctx, &v0, dot0);
            let (dist1, bound1) = estimate_distance_and_bound_with_dot_sum(&query_ctx, &v1, dot1);

            expected.push(SearchResult {
                query_distance: dist0,
                error_bound: bound0,
                centroid_distance: 0.0,
                parent_partition_key: 1,
                child_key: child_keys[idx].clone(),
                vector: None,
            });
            expected.push(SearchResult {
                query_distance: dist1,
                error_bound: bound1,
                centroid_distance: 0.0,
                parent_partition_key: 1,
                child_key: child_keys[idx + 1].clone(),
                vector: None,
            });

            idx += 2;
        }
        if idx < child_keys.len() {
            let v = leaf.value(idx);
            let (dist, bound) = estimate_distance_and_bound(&query_ctx, &v);
            expected.push(SearchResult {
                query_distance: dist,
                error_bound: bound,
                centroid_distance: 0.0,
                parent_partition_key: 1,
                child_key: child_keys[idx].clone(),
                vector: None,
            });
        }
        expected.sort_unstable_by(|a, b| a.compare(b));
        expected.truncate(max_results);

        let mut search_set = search_set_with_limit(max_results);
        partition
            .search(1, query_ref, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        let actual = search_set.pop_results();

        assert_eq!(actual.len(), expected.len());
        for (actual, expected) in actual.iter().zip(expected.iter()) {
            assert_eq!(
                actual.child_key.compare(&expected.child_key),
                std::cmp::Ordering::Equal
            );
            assert_eq!(actual.query_distance, expected.query_distance);
            assert_eq!(actual.error_bound, expected.error_bound);
        }
    }

    #[test]
    fn test_prune_leaf_search_candidates_keeps_full_sort_top_k() {
        let child_keys = vec![
            ChildKey::VectorKey(Bytes::from_static(b"key-c")),
            ChildKey::VectorKey(Bytes::from_static(b"key-a")),
            ChildKey::VectorKey(Bytes::from_static(b"key-b")),
            ChildKey::VectorKey(Bytes::from_static(b"key-d")),
        ];
        let mut candidates = vec![
            LeafSearchCandidate {
                child_idx: 0,
                query_distance: 3.0,
                error_bound: 0.1,
                centroid_distance: 0.0,
            },
            LeafSearchCandidate {
                child_idx: 1,
                query_distance: 1.0,
                error_bound: 0.5,
                centroid_distance: 0.0,
            },
            LeafSearchCandidate {
                child_idx: 2,
                query_distance: 1.0,
                error_bound: 0.5,
                centroid_distance: 0.0,
            },
            LeafSearchCandidate {
                child_idx: 3,
                query_distance: 2.0,
                error_bound: 0.0,
                centroid_distance: 0.0,
            },
        ];

        let mut expected = candidates.clone();
        expected.sort_unstable_by(|a, b| a.compare(b, &child_keys));
        expected.truncate(2);

        prune_leaf_search_candidates(&mut candidates, &child_keys, 2);

        candidates.sort_unstable_by(|a, b| a.compare(b, &child_keys));
        assert_eq!(candidates, expected);
    }

    #[test]
    fn test_prune_leaf_search_candidates_without_centroid_keeps_full_sort_top_k() {
        let child_keys = vec![
            ChildKey::VectorKey(Bytes::from_static(b"key-c")),
            ChildKey::VectorKey(Bytes::from_static(b"key-a")),
            ChildKey::VectorKey(Bytes::from_static(b"key-b")),
            ChildKey::VectorKey(Bytes::from_static(b"key-d")),
        ];
        let mut candidates = vec![
            LeafSearchCandidateNoCentroid {
                child_idx: 0,
                query_distance: 3.0,
                error_bound: 0.1,
            },
            LeafSearchCandidateNoCentroid {
                child_idx: 1,
                query_distance: 1.0,
                error_bound: 0.5,
            },
            LeafSearchCandidateNoCentroid {
                child_idx: 2,
                query_distance: 1.0,
                error_bound: 0.5,
            },
            LeafSearchCandidateNoCentroid {
                child_idx: 3,
                query_distance: 2.0,
                error_bound: 0.0,
            },
        ];

        let mut expected = candidates.clone();
        expected.sort_unstable_by(|a, b| a.compare(b, &child_keys));
        expected.truncate(2);

        prune_leaf_search_candidates_without_centroid(&mut candidates, &child_keys, 2);

        candidates.sort_unstable_by(|a, b| a.compare(b, &child_keys));
        assert_eq!(candidates, expected);
    }

    #[test]
    fn test_leaf_search_candidate_without_centroid_is_compact() {
        assert_eq!(
            std::mem::size_of::<LeafSearchCandidateNoCentroid>(),
            24,
            "hot-path leaf candidates should not carry centroid distances when they are unused",
        );
    }

    #[test]
    fn test_add() {
        let centroid = Vector::copy_from_f32(&[4.0, 3.33]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[5.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
        ];
        let child_keys = vec![
            ChildKey::PartitionKey(10),
            ChildKey::PartitionKey(20),
            ChildKey::PartitionKey(30),
        ];

        let mut partition = Partition::new(metadata, vectors, child_keys);

        // Add new vector
        let new_vec = Vector::copy_from_f32(&[4.0, 3.0]);
        let new_key = ChildKey::PartitionKey(40);
        assert!(partition.add(new_vec.clone(), new_key.clone(), true));
        assert_eq!(partition.count(), 4);
        assert_eq!(partition.child_keys()[3], new_key);
        assert_eq!(partition.vectors()[3], new_vec);

        // Try to add duplicate with overwrite=false
        let dup_vec = Vector::copy_from_f32(&[-1.0, 2.0]);
        let dup_key = ChildKey::PartitionKey(20);
        assert!(!partition.add(dup_vec.clone(), dup_key, false));
        assert_eq!(partition.count(), 4);
        // Original vector should remain unchanged
        assert_eq!(partition.vectors()[1], Vector::copy_from_f32(&[5.0, 2.0]));

        // Add duplicate with overwrite=true
        assert!(!partition.add(dup_vec.clone(), ChildKey::PartitionKey(20), true));
        assert_eq!(partition.count(), 4);
        // Vector should be moved to end and updated
        assert_eq!(partition.child_keys()[3], ChildKey::PartitionKey(20));
        assert_eq!(partition.vectors()[3], dup_vec);
    }

    #[test]
    fn test_add_set() {
        let centroid = Vector::copy_from_f32(&[4.0, 3.0]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);
        let mut partition = create_empty_partition(metadata);

        // Add empty set
        assert!(!partition.add_set(vec![], vec![], false));
        assert_eq!(partition.count(), 0);

        // Add initial set
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[5.0, 2.0]),
        ];
        let child_keys = vec![ChildKey::PartitionKey(10), ChildKey::PartitionKey(20)];
        assert!(partition.add_set(vectors.clone(), child_keys.clone(), true));
        assert_eq!(partition.count(), 2);

        // Add set with duplicate, overwrite=false
        let new_vectors = vec![
            Vector::copy_from_f32(&[-1.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
        ];
        let new_keys = vec![ChildKey::PartitionKey(20), ChildKey::PartitionKey(30)];
        assert!(partition.add_set(new_vectors, new_keys, false));
        assert_eq!(partition.count(), 3);
        // vec20 should not be overwritten
        assert_eq!(partition.vectors()[1], Vector::copy_from_f32(&[5.0, 2.0]));

        // Add set with duplicate, overwrite=true
        let update_vectors = vec![
            Vector::copy_from_f32(&[4.0, 3.0]),
            Vector::copy_from_f32(&[-1.0, 2.0]),
        ];
        let update_keys = vec![ChildKey::PartitionKey(40), ChildKey::PartitionKey(20)];
        assert!(partition.add_set(update_vectors, update_keys, true));
        assert_eq!(partition.count(), 4);

        // Add set with only duplicates
        let dup_vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
        ];
        let dup_keys = vec![ChildKey::PartitionKey(10), ChildKey::PartitionKey(30)];
        assert!(!partition.add_set(dup_vectors, dup_keys, true));
        assert_eq!(partition.count(), 4);
    }

    #[test]
    fn test_swap_remove() {
        let centroid = Vector::copy_from_f32(&[4.0, 3.33]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[5.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
        ];
        let child_keys = vec![
            ChildKey::PartitionKey(10),
            ChildKey::PartitionKey(20),
            ChildKey::PartitionKey(30),
        ];

        let mut partition = Partition::new(metadata, vectors, child_keys);

        // Remove first element
        partition.swap_remove(0);
        assert_eq!(partition.count(), 2);
        assert_eq!(partition.child_keys()[0], ChildKey::PartitionKey(30));
        assert_eq!(partition.child_keys()[1], ChildKey::PartitionKey(20));

        // Remove remaining elements
        partition.swap_remove(1);
        partition.swap_remove(0);
        assert_eq!(partition.count(), 0);
        assert_eq!(partition.child_keys().len(), 0);
    }

    #[test]
    fn test_swap_remove_by_key() {
        let centroid = Vector::copy_from_f32(&[4.0, 3.33]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[5.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
        ];
        let child_keys = vec![
            ChildKey::PartitionKey(10),
            ChildKey::PartitionKey(20),
            ChildKey::PartitionKey(30),
        ];

        let mut partition = Partition::new(metadata, vectors, child_keys);

        // Test Find
        assert_eq!(partition.find(&ChildKey::PartitionKey(10)), Some(0));
        assert_eq!(partition.find(&ChildKey::PartitionKey(30)), Some(2));
        assert_eq!(partition.find(&ChildKey::PartitionKey(99)), None);

        // Test ReplaceWithLastByKey
        assert!(partition.swap_remove_by_key(&ChildKey::PartitionKey(10)));
        assert_eq!(partition.count(), 2);
        assert_eq!(partition.child_keys()[0], ChildKey::PartitionKey(30));
        assert_eq!(partition.child_keys()[1], ChildKey::PartitionKey(20));

        // Try to remove non-existent key
        assert!(!partition.swap_remove_by_key(&ChildKey::PartitionKey(40)));
        assert_eq!(partition.count(), 2);
    }

    #[test]
    fn test_clear() {
        let centroid = Vector::copy_from_f32(&[4.0, 3.33]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid.clone());
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[5.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
        ];
        let child_keys = vec![
            ChildKey::PartitionKey(10),
            ChildKey::PartitionKey(20),
            ChildKey::PartitionKey(30),
        ];

        let mut partition = Partition::new(metadata, vectors, child_keys);

        // Clear partition
        let cleared = partition.clear();
        assert_eq!(cleared, 3);
        assert_eq!(partition.count(), 0);
        assert_eq!(partition.child_keys().len(), 0);
        assert_eq!(partition.vectors().len(), 0);
        // Centroid should remain unchanged
        assert_eq!(partition.centroid(), &centroid);

        // Clear empty partition
        let cleared = partition.clear();
        assert_eq!(cleared, 0);
        assert_eq!(partition.count(), 0);
    }

    #[test]
    fn test_search_with_five_vectors() {
        let centroid = Vector::copy_from_f32(&[4.0, 3.33]);
        let metadata = create_test_metadata(LEAF_LEVEL, centroid);
        let vectors = vec![
            Vector::copy_from_f32(&[1.0, 2.0]),
            Vector::copy_from_f32(&[5.0, 2.0]),
            Vector::copy_from_f32(&[6.0, 6.0]),
            Vector::copy_from_f32(&[4.0, 3.0]),
            Vector::copy_from_f32(&[8.0, 10.0]),
        ];
        let child_keys = vec![
            ChildKey::PartitionKey(10),
            ChildKey::PartitionKey(20),
            ChildKey::PartitionKey(30),
            ChildKey::PartitionKey(40),
            ChildKey::PartitionKey(50),
        ];

        let partition = Partition::new(metadata, vectors, child_keys);
        let query = VectorRef::from_f32(&[1.0, 1.0]);

        let mut search_set = search_set_with_limit(3);

        let count = partition
            .search(ROOT_KEY, query, &mut search_set, DistanceMetric::L2Squared)
            .unwrap();
        assert_eq!(count, 5);

        let results = search_set.pop_results();
        assert_eq!(results.len(), 3);

        // Closest: (1,2) distance=1, (4,3) distance=13, (5,2) distance=17
        assert_eq!(results[0].query_distance, 1.0);
        assert_eq!(results[0].child_key, ChildKey::PartitionKey(10));
        assert_eq!(results[0].parent_partition_key, ROOT_KEY);

        assert_eq!(results[1].query_distance, 13.0);
        assert_eq!(results[1].child_key, ChildKey::PartitionKey(40));

        assert_eq!(results[2].query_distance, 17.0);
        assert_eq!(results[2].child_key, ChildKey::PartitionKey(20));
    }
}
