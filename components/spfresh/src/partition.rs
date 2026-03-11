// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::Bytes;

use crate::{
    DistanceMetric, Vector, VectorRef,
    childkey::ChildKey,
    partition_meta::{Level, PartitionKey, PartitionMetadata},
    search_set::{SearchResult, SearchSet},
    vector::{cosine_distance_unit, dot, l2_squared, measure_distance},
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

/// Partition contains a set of vectors that are clustered around a
/// centroid in some level of the K-means tree. Each vector is associated with a
/// primary key if this is a leaf partition, or a child partition key if this is
/// a branch/root partition.
pub struct Partition {
    metadata: PartitionMetadata,
    vectors: Vec<Vector>,
    child_keys: Vec<ChildKey>,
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
            vectors,
            child_keys,
        }
    }

    /// clone_partition makes a deep copy of this partition. Changes to the
    /// original or clone do not affect the other.
    pub fn clone_partition(&self) -> Partition {
        Partition {
            metadata: self.metadata.clone(),
            vectors: self.vectors.clone(),
            child_keys: self.child_keys.clone(),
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

    /// vectors returns the vectors in this partition.
    pub fn vectors(&self) -> &[Vector] {
        &self.vectors
    }

    /// Takes ownership of all vectors and child keys in this partition,
    /// leaving it empty.
    ///
    /// The returned vectors and child keys preserve one-to-one ordering.
    pub fn take_vectors_and_child_keys(&mut self) -> (Vec<Vector>, Vec<ChildKey>) {
        (
            std::mem::take(&mut self.vectors),
            std::mem::take(&mut self.child_keys),
        )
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

        self.vectors.push(vec);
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
        self.vectors.extend(vectors);
        self.child_keys.extend(child_keys);
        has_data
    }

    /// swap_remove removes the vector at the given offset from the partition,
    /// replacing it with the last vector in the partition. The modified
    /// partition has one less element and the last vector's position changes.
    pub fn swap_remove(&mut self, offset: usize) {
        let last_idx = self.vectors.len() - 1;
        if offset != last_idx {
            self.vectors.swap(offset, last_idx);
            self.child_keys.swap(offset, last_idx);
        }
        self.vectors.pop();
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
        self.vectors.clear();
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
    /// NOTE: This implementation computes exact distances without quantization.
    /// In a full implementation with quantization, this would
    /// use a quantizer to estimate distances more efficiently.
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

        // Calculate distances for all vectors in the partition.
        match distance_metric {
            DistanceMetric::L2Squared => {
                for (vector, child_key) in self.vectors.iter().zip(self.child_keys.iter()) {
                    if let Some(ref match_key) = match_key {
                        match child_key {
                            ChildKey::VectorKey(bytes) if bytes.as_ref() == match_key.as_ref() => {}
                            _ => continue,
                        }
                    }

                    let vector_ref = vector.as_ref();
                    let query_distance = l2_squared(query_vector, vector_ref);

                    // Calculate centroid distance if needed.
                    let centroid_distance = if include_centroid_distances {
                        l2_squared(centroid, vector_ref)
                    } else {
                        0.0
                    };

                    // Create search result.
                    let result = SearchResult {
                        query_distance,
                        error_bound: 0.0, // No error bound without quantization
                        centroid_distance,
                        parent_partition_key: partition_key,
                        child_key: child_key.clone(),
                        vector: if include_vectors {
                            Some(vector.clone())
                        } else {
                            None
                        },
                    };

                    // Add to search set
                    search_set.add(result);
                }
            }
            DistanceMetric::InnerProduct => {
                for (vector, child_key) in self.vectors.iter().zip(self.child_keys.iter()) {
                    if let Some(ref match_key) = match_key {
                        match child_key {
                            ChildKey::VectorKey(bytes) if bytes.as_ref() == match_key.as_ref() => {}
                            _ => continue,
                        }
                    }

                    let vector_ref = vector.as_ref();
                    let query_distance = -dot(query_vector, vector_ref);

                    // Calculate centroid distance if needed.
                    let centroid_distance = if include_centroid_distances {
                        -dot(centroid, vector_ref)
                    } else {
                        0.0
                    };

                    // Create search result.
                    let result = SearchResult {
                        query_distance,
                        error_bound: 0.0, // No error bound without quantization
                        centroid_distance,
                        parent_partition_key: partition_key,
                        child_key: child_key.clone(),
                        vector: if include_vectors {
                            Some(vector.clone())
                        } else {
                            None
                        },
                    };

                    // Add to search set
                    search_set.add(result);
                }
            }
            DistanceMetric::Cosine => {
                for (vector, child_key) in self.vectors.iter().zip(self.child_keys.iter()) {
                    if let Some(ref match_key) = match_key {
                        match child_key {
                            ChildKey::VectorKey(bytes) if bytes.as_ref() == match_key.as_ref() => {}
                            _ => continue,
                        }
                    }

                    let vector_ref = vector.as_ref();
                    let query_distance = cosine_distance_unit(query_vector, vector_ref);

                    // Calculate centroid distance if needed.
                    let centroid_distance = if include_centroid_distances {
                        measure_distance(DistanceMetric::Cosine, centroid, vector_ref)
                    } else {
                        0.0
                    };

                    // Create search result.
                    let result = SearchResult {
                        query_distance,
                        error_bound: 0.0, // No error bound without quantization
                        centroid_distance,
                        parent_partition_key: partition_key,
                        child_key: child_key.clone(),
                        vector: if include_vectors {
                            Some(vector.clone())
                        } else {
                            None
                        },
                    };

                    // Add to search set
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

    use super::*;
    use crate::{DistanceMetric, partition_meta::LEAF_LEVEL, test_util::search_set_with_limit};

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
