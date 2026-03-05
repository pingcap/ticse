// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

//! K-means clustering implementation with balanced partition constraints.
//!
//! This module provides a balanced K-means algorithm that ensures no partition
//! becomes too small, maintaining a minimum percentage of vectors in each
//! cluster.

use rand::{Rng, rngs::StdRng};

use crate::{
    VectorRef,
    vector::{DistanceMetric, Vector},
};

/// Minimum percentage of vectors that must be assigned to each partition.
/// For example, with 100 vectors and ALLOW_IMBALANCE=33, at least 33 vectors
/// will be assigned to each side.
const ALLOW_IMBALANCE: usize = 33;

/// Balanced K-means clustering algorithm.
///
/// This implementation ensures that partitions remain balanced according to
/// the `ALLOW_IMBALANCE` constraint.
///
/// For `InnerProduct` and `Cosine`, clustering assigns vectors using spherical
/// centroids (mean centroids normalized to unit length), but
/// `compute_centroids` always returns mean centroids.
pub struct BalancedKmeans {
    /// Maximum number of iterations for convergence.
    pub max_iterations: usize,
    /// Random number generator for initialization.
    pub rng: StdRng,
    /// Distance metric for measuring vector similarity.
    pub distance_metric: DistanceMetric,
}

impl BalancedKmeans {
    /// Separates input vectors into left and right partitions using K-means.
    ///
    /// # Arguments
    ///
    /// * `vectors` - The input vectors to partition
    /// * `left_centroid` - Mutable buffer for the left partition centroid
    /// * `right_centroid` - Mutable buffer for the right partition centroid
    /// * `pin_left_centroid` - If true, the left centroid is fixed and not
    ///   recomputed
    ///
    /// NOTE: For `InnerProduct` and `Cosine`, assignment uses spherical
    /// centroids, but the returned centroids are mean centroids.
    ///
    /// # Panics
    ///
    /// Panics if fewer than 2 vectors are provided or if vectors have
    /// inconsistent dimensions.
    pub fn compute_centroids(
        &mut self,
        vectors: &[Vector],
        left_centroid: &mut Vector,
        right_centroid: &mut Vector,
        pin_left_centroid: bool,
    ) {
        self.validate_vectors(vectors);
        let count = vectors.len();
        let dims = vectors[0].len();

        // Calculate tolerance for convergence checks based on vector variance
        let tolerance = self.calculate_tolerance(vectors);

        // Assignment buffer: false = Left partition, true = Right partition
        let mut temp_assignments = vec![false; count];
        let mut temp_distances: Vec<(f64, usize)> = Vec::with_capacity(count);

        // Working buffers for new centroid values
        let mut new_left_centroid = Vector::zeros(dims);
        let mut new_right_centroid = Vector::zeros(dims);

        // Initialize centroids using K-means++ for better convergence.
        if !pin_left_centroid {
            Self::select_initial_left_centroid(vectors, left_centroid, &mut self.rng);
        }
        Self::select_initial_right_centroid(
            self.distance_metric,
            vectors,
            left_centroid.as_ref(),
            right_centroid,
            &mut self.rng,
        );

        new_left_centroid.copy_from_slice(left_centroid);
        new_right_centroid.copy_from_slice(right_centroid);

        const DEFAULT_MAX_ITERATIONS: usize = 16;
        let max_iterations = if self.max_iterations == 0 {
            DEFAULT_MAX_ITERATIONS
        } else {
            self.max_iterations
        };

        // Iteratively refine centroids until convergence.
        for _ in 0..max_iterations {
            // Assign each vector to its nearest centroid
            let _ = Self::assign_partitions_with_metric_inner(
                self.distance_metric,
                vectors,
                left_centroid.as_ref(),
                right_centroid.as_ref(),
                &mut temp_assignments,
                &mut temp_distances,
            );

            // Recalculate centroids based on new assignments
            if !pin_left_centroid {
                self.calc_partition_centroid(
                    vectors,
                    &temp_assignments,
                    false,
                    &mut new_left_centroid,
                );
            } else {
                // Maintain pinned left centroid value
                new_left_centroid.copy_from_slice(left_centroid);
            }
            self.calc_partition_centroid(vectors, &temp_assignments, true, &mut new_right_centroid);

            // Check for convergence: stop if centroids have stabilized
            //
            // NOTE: This always uses L2 to avoid metric-specific distances that can be
            // negative (e.g., `InnerProduct` uses `-dot`), which would
            // incorrectly signal convergence.
            let left_shift =
                crate::vector::l2_squared(left_centroid.as_ref(), new_left_centroid.as_ref());
            let right_shift =
                crate::vector::l2_squared(right_centroid.as_ref(), new_right_centroid.as_ref());

            if left_shift + right_shift <= tolerance {
                // Convergence achieved
                if !pin_left_centroid {
                    left_centroid.copy_from_slice(&new_left_centroid);
                }
                right_centroid.copy_from_slice(&new_right_centroid);
                return;
            }

            // Update centroids for next iteration.
            if !pin_left_centroid {
                left_centroid.copy_from_slice(&new_left_centroid);
            }
            right_centroid.copy_from_slice(&new_right_centroid);
        }
    }

    /// Assigns input vectors to left or right partition based on distance to
    /// centroids.
    ///
    /// This method ensures balanced partitions by enforcing a minimum count on
    /// each side.
    ///
    /// # Arguments
    ///
    /// * `vectors` - Input vectors to assign
    /// * `left_centroid` - Left partition centroid
    /// * `right_centroid` - Right partition centroid
    /// * `assignments` - Output buffer (false = left, true = right)
    ///
    /// # Returns
    ///
    /// The number of vectors assigned to the left partition.
    pub fn assign_partitions(
        &self,
        vectors: &[Vector],
        left_centroid: VectorRef<'_>,
        right_centroid: VectorRef<'_>,
        assignments: &mut [bool],
    ) -> usize {
        Self::assign_partitions_with_metric(
            self.distance_metric,
            vectors,
            left_centroid,
            right_centroid,
            assignments,
        )
    }

    /// Assigns input vectors to left or right partition based on distance to
    /// centroids.
    ///
    /// This is a non-random, pure assignment step that does not require a
    /// `BalancedKmeans` instance. It is useful for callers that already have
    /// centroids and only need balanced assignments.
    ///
    /// Returns the number of vectors assigned to the left partition.
    pub fn assign_partitions_with_metric(
        distance_metric: DistanceMetric,
        vectors: &[Vector],
        left_centroid: VectorRef<'_>,
        right_centroid: VectorRef<'_>,
        assignments: &mut [bool],
    ) -> usize {
        let mut temp_distances = Vec::with_capacity(vectors.len());
        Self::assign_partitions_with_metric_inner(
            distance_metric,
            vectors,
            left_centroid,
            right_centroid,
            assignments,
            &mut temp_distances,
        )
    }

    fn assign_partitions_with_metric_inner(
        distance_metric: DistanceMetric,
        vectors: &[Vector],
        left_centroid: VectorRef<'_>,
        right_centroid: VectorRef<'_>,
        assignments: &mut [bool],
        temp_distances: &mut Vec<(f64, usize)>,
    ) -> usize {
        let count = vectors.len();
        assert_eq!(
            assignments.len(),
            count,
            "assignment slice must match vector count"
        );

        // Distance delta buffer: (left_dist - right_dist, original_index).
        //
        // Used for rebalancing if initial assignment is too imbalanced. This
        // buffer is passed in by the caller so K-means iterations can reuse it
        // without re-allocating.
        temp_distances.clear();
        temp_distances.reserve(count);

        let is_spherical = matches!(
            distance_metric,
            DistanceMetric::Cosine | DistanceMetric::InnerProduct
        );

        // Precompute inverse norms for spherical metrics
        let (inv_left_norm, inv_right_norm) = if is_spherical {
            let left_norm = crate::vector::norm(left_centroid);
            let right_norm = crate::vector::norm(right_centroid);
            (
                if left_norm != 0.0 {
                    1.0 / left_norm
                } else {
                    0.0
                },
                if right_norm != 0.0 {
                    1.0 / right_norm
                } else {
                    0.0
                },
            )
        } else {
            (0.0, 0.0)
        };

        let mut left_count = 0;

        for (i, vec) in vectors.iter().enumerate() {
            let (left_dist, right_dist) = if is_spherical {
                // Normalized negative dot product for spherical metrics
                (
                    -crate::vector::dot(vec.as_ref(), left_centroid) * inv_left_norm,
                    -crate::vector::dot(vec.as_ref(), right_centroid) * inv_right_norm,
                )
            } else {
                // Squared Euclidean distance
                (
                    crate::vector::l2_squared(vec.as_ref(), left_centroid),
                    crate::vector::l2_squared(vec.as_ref(), right_centroid),
                )
            };

            // Negative delta means closer to left centroid.
            //
            // Distances can become non-finite if inputs contain NaNs/Infs. Clamp
            // to a neutral delta to keep comparisons and sorting total-order.
            let mut delta = left_dist - right_dist;
            if !delta.is_finite() {
                delta = 0.0;
            }
            temp_distances.push((delta, i));

            if delta < 0.0 {
                left_count += 1;
            }
        }

        // Calculate minimum partition size based on imbalance tolerance
        // Using ceiling division to ensure at least ALLOW_IMBALANCE% per side
        let min_count = (count * ALLOW_IMBALANCE).div_ceil(100);

        // Fast path: partitions are already balanced
        if left_count >= min_count && (count - left_count) >= min_count {
            for &(delta, idx) in temp_distances.iter() {
                assignments[idx] = delta >= 0.0; // false=left, true=right
            }
            return left_count;
        }

        // Rebalance by sorting vectors by distance preference
        temp_distances.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

        // Clamp partition size to maintain balance constraints
        let effective_left_count = if left_count < min_count {
            min_count
        } else if count - left_count < min_count {
            count - min_count
        } else {
            left_count
        };

        // Assign first effective_left_count vectors (smallest deltas) to left
        for (idx, &(_, original_index)) in temp_distances.iter().enumerate() {
            assignments[original_index] = idx >= effective_left_count;
        }

        effective_left_count
    }

    /// Computes convergence tolerance threshold.
    ///
    /// Tolerance is calculated as the mean of per-dimension variances scaled by
    /// 1e-4. This provides an adaptive threshold based on the data's
    /// spread.
    fn calculate_tolerance(&self, vectors: &[Vector]) -> f64 {
        (self.calculate_mean_of_variances(vectors) as f64) * 1e-4
    }

    /// Selects the initial left centroid uniformly at random.
    fn select_initial_left_centroid<R: Rng + ?Sized>(
        vectors: &[Vector],
        left_centroid: &mut Vector,
        rng: &mut R,
    ) {
        let idx = rng.gen_range(0..vectors.len());
        left_centroid.copy_from_slice(&vectors[idx]);
    }

    /// Selects the initial right centroid using K-means++ logic.
    ///
    /// Chooses a vector with probability proportional to its squared distance
    /// from the left centroid, promoting better initial separation.
    fn select_initial_right_centroid<R: Rng + ?Sized>(
        distance_metric: DistanceMetric,
        vectors: &[Vector],
        left_centroid: VectorRef<'_>,
        right_centroid: &mut Vector,
        rng: &mut R,
    ) {
        let count = vectors.len();
        let mut distances: Vec<f64> = Vec::with_capacity(count);
        let mut distance_sum = 0.0f64;
        let mut distance_min = f64::MAX;

        for vec in vectors {
            let mut dist =
                crate::vector::measure_distance(distance_metric, vec.as_ref(), left_centroid);

            // Normalize by vector magnitude for inner product metric
            if distance_metric == DistanceMetric::InnerProduct {
                let norm = crate::vector::norm(vec.as_ref());
                if norm != 0.0 {
                    dist /= norm;
                }
            }

            distances.push(dist);
            distance_sum += dist;
            if dist < distance_min {
                distance_min = dist;
            }
        }

        // Shift distances to be non-negative (required for probability weights)
        distance_sum += (count as f64) * -distance_min;
        if distance_min != 0.0 {
            for d in &mut distances {
                *d -= distance_min;
            }
        }

        // Normalize distances to probability distribution
        if distance_sum != 0.0 {
            let inv_sum = 1.0 / distance_sum;
            for d in &mut distances {
                *d *= inv_sum;
            }
        }

        // Sample vector using cumulative probability distribution
        let random_value: f64 = rng.gen();
        let mut cumulative_prob = 0.0f64;
        let mut selected_idx = 0;

        for (i, &prob) in distances.iter().enumerate() {
            cumulative_prob += prob;
            if random_value < cumulative_prob {
                selected_idx = i;
                break;
            }
        }

        right_centroid.copy_from_slice(&vectors[selected_idx]);
    }

    /// Calculates the mean of per-dimension variances.
    ///
    /// Uses the corrected two-pass algorithm (Chan et al.) for numerical
    /// stability. This helps avoid catastrophic cancellation when computing
    /// variance.
    fn calculate_mean_of_variances(&self, vectors: &[Vector]) -> f32 {
        let count = vectors.len();
        let dims = vectors[0].len();
        if count < 2 {
            return 0.0;
        }

        let mut temp_mean = vec![0.0; dims];

        // First pass: compute mean for each dimension
        for vec in vectors {
            for (d, &val) in vec.iter().enumerate() {
                temp_mean[d] += val;
            }
        }
        let count_f32 = count as f32;
        for val in temp_mean.iter_mut() {
            *val /= count_f32;
        }

        // Second pass: compute variance with compensation term
        let mut temp_variance = vec![0.0; dims];
        let mut temp_compensation = vec![0.0; dims];

        for vec in vectors {
            for d in 0..dims {
                let diff = vec[d] - temp_mean[d];
                temp_compensation[d] += diff;
                temp_variance[d] += diff * diff;
            }
        }

        // Apply correction and normalize by N-1 (sample variance)
        // Corrected formula: variance = (S - (sum_diff)²/N) / (N-1)
        let inv_n = 1.0 / (count as f32);
        let inv_n_minus_1 = 1.0 / ((count - 1) as f32);

        for d in 0..dims {
            let compensation_squared = temp_compensation[d] * temp_compensation[d];
            temp_variance[d] = (temp_variance[d] - inv_n * compensation_squared) * inv_n_minus_1;
        }

        // Return mean of all dimension variances
        temp_variance.iter().sum::<f32>() / (dims as f32)
    }

    /// Validates input vectors meet algorithm requirements.
    ///
    /// # Panics
    ///
    /// Panics if fewer than 2 vectors provided, or if using Cosine distance
    /// with non-normalized vectors.
    fn validate_vectors(&self, vectors: &[Vector]) {
        if vectors.len() < 2 {
            panic!("K-means requires at least 2 vectors, got {}", vectors.len());
        }
        let dims = vectors[0].len();
        for (i, v) in vectors.iter().enumerate() {
            if v.len() != dims {
                panic!(
                    "K-means requires vectors with consistent dimensions: vector[{}] has dim {}, expected {}",
                    i,
                    v.len(),
                    dims
                );
            }
        }
        if self.distance_metric == DistanceMetric::Cosine {
            // Verify vectors are normalized (unit length)
            for (i, v) in vectors.iter().enumerate() {
                let norm = crate::vector::norm(v.as_ref());
                if !norm.is_finite() || (norm != 0.0 && (norm - 1.0).abs() > 1e-4) {
                    panic!(
                        "Cosine distance requires normalized vectors: vector[{}] has norm {:.6}",
                        i, norm
                    );
                }
            }
        }
    }

    /// Calculates the mean centroid of a partition.
    ///
    /// Computes the element-wise mean of all vectors assigned to the target
    /// partition.
    ///
    /// # Arguments
    ///
    /// * `vectors` - All input vectors
    /// * `assignments` - Partition assignments (false = left, true = right)
    /// * `target_is_right` - Which partition to compute (false = left, true =
    ///   right)
    /// * `centroid` - Output buffer for the computed centroid
    fn calc_partition_centroid(
        &self,
        vectors: &[Vector],
        assignments: &[bool],
        target_is_right: bool,
        centroid: &mut Vector,
    ) {
        centroid.fill(0.0);
        let mut count = 0;

        // Sum all vectors in the target partition
        for (i, &is_right) in assignments.iter().enumerate() {
            if is_right == target_is_right {
                for (d, &val) in vectors[i].iter().enumerate() {
                    centroid[d] += val;
                }
                count += 1;
            }
        }

        // Compute mean by dividing by count
        if count > 0 {
            let scale = 1.0 / (count as f32);
            for val in centroid.iter_mut() {
                *val *= scale;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use super::*;

    // --- Test Helper Functions ---

    /// Constructs vectors from a flat array by splitting into chunks of given
    /// dimension.
    fn make_vectors(raw: &[f32], dims: usize) -> Vec<Vector> {
        raw.chunks(dims)
            .map(|chunk| chunk.to_vec().into())
            .collect()
    }

    #[test]
    fn test_assign_partitions_handles_nan_delta() {
        let kmeans = BalancedKmeans {
            max_iterations: 1,
            rng: StdRng::seed_from_u64(0),
            distance_metric: DistanceMetric::L2Squared,
        };

        let vectors = make_vectors(&[f32::NAN, 0.0], 1);
        let left_centroid = VectorRef::from_f32(&[0.0]);
        let right_centroid = VectorRef::from_f32(&[1.0]);

        let mut assignments = vec![false; vectors.len()];
        let left_count =
            kmeans.assign_partitions(&vectors, left_centroid, right_centroid, &mut assignments);
        let right_count = assignments.iter().filter(|&&is_right| is_right).count();

        assert_eq!(left_count, 1);
        assert_eq!(right_count, 1);
    }

    /// Generates random vectors for testing.
    ///
    /// # Arguments
    ///
    /// * `count` - Number of vectors to generate
    /// * `dims` - Dimensionality of each vector
    /// * `seed` - Random seed for reproducibility
    /// * `normalized` - Whether to normalize vectors to unit length
    fn generate_vectors(count: usize, dims: usize, seed: u64, normalized: bool) -> Vec<Vector> {
        let mut rng = StdRng::seed_from_u64(seed);
        (0..count)
            .map(|_| {
                let mut v = vec![0.0f32; dims];
                loop {
                    for value in v.iter_mut() {
                        *value = rng.gen_range(-1.0..1.0);
                    }
                    if !normalized {
                        break;
                    }
                    let norm = crate::vector::norm(VectorRef::from_f32(&v));
                    if norm != 0.0 {
                        crate::vector::normalize_in_place(&mut v);
                        break;
                    }
                }
                v.into()
            })
            .collect()
    }

    /// Calculates the mean distance from vectors in a partition to a centroid.
    ///
    /// Used to verify cluster cohesion in tests.
    fn calc_mean_distance(
        metric: DistanceMetric,
        vectors: &[Vector],
        centroid: &[f32],
        assignments: &[bool],
        target_is_right: bool,
    ) -> f64 {
        let mut centroid_owned = centroid.to_vec();

        // Normalize centroid for spherical metrics
        if matches!(
            metric,
            DistanceMetric::Cosine | DistanceMetric::InnerProduct
        ) {
            crate::vector::normalize_in_place(&mut centroid_owned);
        }

        let centroid_ref = VectorRef::from_f32(&centroid_owned);
        let mut dist_sum = 0.0f64;
        let mut count = 0;

        for (i, &is_right) in assignments.iter().enumerate() {
            if is_right != target_is_right {
                continue;
            }

            let dist = crate::vector::measure_distance(metric, vectors[i].as_ref(), centroid_ref);
            dist_sum += dist;
            count += 1;
        }

        if count == 0 {
            0.0
        } else {
            dist_sum / (count as f64)
        }
    }

    /// Asserts that two slices are element-wise approximately equal within a
    /// tolerance.
    #[track_caller]
    fn assert_in_delta_slice(expected: &[f32], actual: &[f32], delta: f32) {
        let loc = std::panic::Location::caller();
        assert_eq!(expected.len(), actual.len());
        for (x, y) in expected.iter().zip(actual.iter()) {
            assert!(
                (x - y).abs() <= delta,
                "{}:{}: Expected {}, got {}, delta {}",
                loc.file(),
                loc.line(),
                x,
                y,
                delta
            );
        }
    }

    // --- Tests ---

    /// Tests the balanced K-means algorithm across various scenarios.
    ///
    /// Verifies:
    /// - Correct partition assignments
    /// - Centroid convergence
    /// - Balance constraints
    /// - Cluster cohesion
    #[test]
    fn test_balanced_kmeans() {
        struct TestCase {
            desc: &'static str,
            distance_metric: DistanceMetric,
            vectors: Vec<Vector>,
            /// Expected assignments: false = left, true = right
            assignments: Option<Vec<bool>>,
            left_centroid: Option<Vec<f32>>,
            right_centroid: Option<Vec<f32>>,
            skip_pin_test: bool,
        }

        // Generate synthetic high-dimensional test data
        let unit_vectors = generate_vectors(100, 128, 1, true);
        let non_unit_vectors = generate_vectors(100, 128, 2, false);

        let test_cases = vec![
            TestCase {
                desc: "partition vector set with only 2 elements",
                distance_metric: DistanceMetric::L2Squared,
                vectors: make_vectors(&[1.0, 2.0], 1),
                assignments: Some(vec![true, false]), /* 1 (Right), 0 (Left) -> [1, 2] -> 1 is
                                                       * closer to 1? Wait. */
                // Vectors: [1], [2]. L: [2], R: [1].
                // [1] dist to L(2)=1, R(1)=0 -> Right (true)
                // [2] dist to L(2)=0, R(1)=1 -> Left (false)
                // Go assignments: [1, 0] -> [Right, Left] -> Rust: [true, false]
                left_centroid: Some(vec![2.0]),
                right_centroid: Some(vec![1.0]),
                skip_pin_test: false,
            },
            TestCase {
                desc: "partition vector set with duplicate values",
                distance_metric: DistanceMetric::L2Squared,
                vectors: make_vectors(&[1., 1., 1., 1., 1., 1., 1., 1., 1., 1.], 2),
                assignments: Some(vec![false, false, true, true, true]),
                left_centroid: Some(vec![1.0, 1.0]),
                right_centroid: Some(vec![1.0, 1.0]),
                skip_pin_test: false,
            },
            TestCase {
                desc: "partition 5x3 set of vectors",
                distance_metric: DistanceMetric::L2Squared,
                vectors: make_vectors(
                    &[
                        1., 2., 3., 2., 5., 10., 4., 6., 1., 0., 0., 0., 10., 15., 20., 4., 7., 2.,
                    ],
                    3,
                ),
                assignments: Some(vec![false, true, false, false, true, false]),
                left_centroid: Some(vec![2.25, 3.75, 1.5]),
                right_centroid: Some(vec![6.0, 10.0, 15.0]),
                skip_pin_test: false,
            },
            TestCase {
                desc: "unbalanced vector set",
                distance_metric: DistanceMetric::L2Squared,
                vectors: make_vectors(&[3., 0., 2., 1., 1., 2., 4., 2., 20., 30.], 2),
                assignments: Some(vec![false, false, false, true, true]),
                left_centroid: Some(vec![2.0, 1.0]),
                right_centroid: Some(vec![12.0, 16.0]),
                skip_pin_test: false,
            },
            TestCase {
                desc: "very small values close to one another",
                distance_metric: DistanceMetric::L2Squared,
                vectors: make_vectors(
                    &[
                        1.23e-10, 2.58e-10, 1.25e-10, 2.60e-10, 1.26e-10, 2.61e-10, 1.24e-10,
                        2.59e-10,
                    ],
                    2,
                ),
                assignments: Some(vec![true, false, false, true]),
                left_centroid: Some(vec![1.255e-10, 2.605e-10]),
                right_centroid: Some(vec![1.235e-10, 2.585e-10]),
                skip_pin_test: false,
            },
            TestCase {
                desc: "inner product distance",
                distance_metric: DistanceMetric::InnerProduct,
                vectors: make_vectors(
                    &[
                        1., 2., 3., 2., 5., -10., -4., 6., 1., 0., 0., 0., 9., -14., 20., 5., 9.,
                        4.,
                    ],
                    3,
                ),
                assignments: None,
                left_centroid: None,
                right_centroid: None,
                skip_pin_test: true,
            },
            TestCase {
                desc: "cosine distance",
                distance_metric: DistanceMetric::Cosine,
                vectors: make_vectors(
                    &[
                        1., 0., 0., 0.57735, 0.57735, 0.57735, 0., 0., 1., 0., 0., 1., 0., 1., 0.,
                        0.95672, -0.06355, -0.28399,
                    ],
                    3,
                ),
                assignments: Some(vec![true, true, false, false, true, true]),
                left_centroid: None,
                right_centroid: None,
                skip_pin_test: false,
            },
            TestCase {
                desc: "high-dimensional unit vectors, Euclidean distance",
                distance_metric: DistanceMetric::L2Squared,
                vectors: unit_vectors.clone(),
                assignments: None,
                left_centroid: None,
                right_centroid: None,
                skip_pin_test: true,
            },
            TestCase {
                desc: "high-dimensional unit vectors, InnerProduct distance",
                distance_metric: DistanceMetric::InnerProduct,
                vectors: unit_vectors.clone(),
                assignments: None,
                left_centroid: None,
                right_centroid: None,
                skip_pin_test: true,
            },
            TestCase {
                desc: "high-dimensional unit vectors, Cosine distance",
                distance_metric: DistanceMetric::Cosine,
                vectors: unit_vectors.clone(),
                assignments: None,
                left_centroid: None,
                right_centroid: None,
                skip_pin_test: true,
            },
            TestCase {
                desc: "high-dimensional non-unit vectors, InnerProduct distance",
                distance_metric: DistanceMetric::InnerProduct,
                vectors: non_unit_vectors.clone(),
                assignments: None,
                left_centroid: None,
                right_centroid: None,
                skip_pin_test: true,
            },
        ];

        for tc in test_cases {
            let mut kmeans = BalancedKmeans {
                max_iterations: 0, // Uses default (16)
                rng: StdRng::seed_from_u64(42),
                distance_metric: tc.distance_metric,
            };

            let dims = tc.vectors[0].len();
            let mut left_centroid = Vector::zeros(dims);
            let mut right_centroid = Vector::zeros(dims);

            // Step 1: Compute centroids
            kmeans.compute_centroids(&tc.vectors, &mut left_centroid, &mut right_centroid, false);

            // Step 2: Assign vectors to partitions
            let mut assignments = vec![false; tc.vectors.len()];
            let left_count = kmeans.assign_partitions(
                &tc.vectors,
                left_centroid.as_ref(),
                right_centroid.as_ref(),
                &mut assignments,
            );

            // Step 3: Verify assignments match expected values (if specified)
            if let Some(ref expected_assigns) = tc.assignments {
                let expected_left_count = expected_assigns.iter().filter(|&&x| !x).count();
                assert_eq!(
                    left_count, expected_left_count,
                    "[{}] Left partition count mismatch",
                    tc.desc
                );
                assert_eq!(
                    assignments, *expected_assigns,
                    "[{}] Partition assignments mismatch",
                    tc.desc
                );
            }

            // Step 4: Verify centroids are correct
            if let Some(ref expected_left) = tc.left_centroid {
                assert_in_delta_slice(expected_left, &left_centroid, 1e-6);
            } else {
                let mut expected = Vector::zeros(tc.vectors[0].len());
                kmeans.calc_partition_centroid(&tc.vectors, &assignments, false, &mut expected);
                assert_in_delta_slice(&expected, &left_centroid, 1e-6);
            }

            if let Some(expected_right) = tc.right_centroid {
                assert_in_delta_slice(&expected_right, &right_centroid, 1e-6);
            } else {
                let mut expected = Vector::zeros(tc.vectors[0].len());
                kmeans.calc_partition_centroid(&tc.vectors, &assignments, true, &mut expected);
                assert_in_delta_slice(&expected, &right_centroid, 1e-6);
            }

            // Step 5: Verify partition balance ratio
            let right_count = tc.vectors.len() - left_count;
            if right_count > 0 {
                let ratio = (left_count as f64) / (right_count as f64);
                assert!(
                    (0.45..=2.05).contains(&ratio),
                    "[{}] Partition imbalance: ratio {:.2} (left={}, right={})",
                    tc.desc,
                    ratio,
                    left_count,
                    right_count
                );
            }

            // Step 6: Verify cluster cohesion (vectors closer to their own centroid)
            let left_to_left = calc_mean_distance(
                tc.distance_metric,
                &tc.vectors,
                &left_centroid,
                &assignments,
                false,
            );
            let left_to_right = calc_mean_distance(
                tc.distance_metric,
                &tc.vectors,
                &right_centroid,
                &assignments,
                false,
            );
            assert!(
                left_to_left <= left_to_right + 1e-5,
                "[{}] Left partition vectors not cohesive: dist_to_left={:.6}, dist_to_right={:.6}",
                tc.desc,
                left_to_left,
                left_to_right
            );

            let right_to_left = calc_mean_distance(
                tc.distance_metric,
                &tc.vectors,
                &left_centroid,
                &assignments,
                true,
            );
            let right_to_right = calc_mean_distance(
                tc.distance_metric,
                &tc.vectors,
                &right_centroid,
                &assignments,
                true,
            );
            assert!(
                right_to_right <= right_to_left + 1e-5,
                "[{}] Right partition vectors not cohesive: dist_to_right={:.6}, dist_to_left={:.6}",
                tc.desc,
                right_to_right,
                right_to_left
            );

            // Step 7: Test pinned left centroid behavior
            if !tc.skip_pin_test {
                let mut pinned_left = left_centroid.clone();
                let mut pinned_right = Vector::zeros(dims);

                // Recompute with left centroid pinned.
                let mut pinned_kmeans = BalancedKmeans {
                    max_iterations: 0,
                    rng: StdRng::seed_from_u64(42),
                    distance_metric: tc.distance_metric,
                };
                pinned_kmeans.compute_centroids(
                    &tc.vectors,
                    &mut pinned_left,
                    &mut pinned_right,
                    true,
                );

                assert_in_delta_slice(&left_centroid, &pinned_left, 1e-6);
                let mut pinned_assignments = vec![false; tc.vectors.len()];
                pinned_kmeans.assign_partitions(
                    &tc.vectors,
                    pinned_left.as_ref(),
                    pinned_right.as_ref(),
                    &mut pinned_assignments,
                );
                let mut expected = Vector::zeros(tc.vectors[0].len());
                pinned_kmeans.calc_partition_centroid(
                    &tc.vectors,
                    &pinned_assignments,
                    true,
                    &mut expected,
                );
                assert_in_delta_slice(&expected, &pinned_right, 1e-6);
            }
        }
    }

    /// Tests partition assignment with an empty vector set.
    #[test]
    fn test_assign_zero_vectors() {
        let kmeans = BalancedKmeans {
            max_iterations: 1,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::L2Squared,
        };
        let vectors: Vec<Vector> = vec![];
        let left_centroid = vec![1.0, 2.0];
        let right_centroid = vec![3.0, 4.0];
        let mut assignments = vec![];

        let left_count = kmeans.assign_partitions(
            &vectors,
            VectorRef::from_f32(&left_centroid),
            VectorRef::from_f32(&right_centroid),
            &mut assignments,
        );

        assert_eq!(left_count, 0, "No vectors should be assigned to left");
        assert_eq!(assignments.len(), 0, "Assignments should be empty");
    }

    /// Tests partition assignment with a single vector.
    ///
    /// With only one vector, balance constraints force it to the right
    /// partition to maintain minimum partition sizes.
    #[test]
    fn test_assign_one_vector() {
        let kmeans = BalancedKmeans {
            max_iterations: 1,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::L2Squared,
        };
        let vectors = make_vectors(&[0.0, 0.0], 2);
        let left_centroid = vec![1.0, 2.0];
        let right_centroid = vec![3.0, 4.0];
        let mut assignments = vec![false];

        let left_count = kmeans.assign_partitions(
            &vectors,
            VectorRef::from_f32(&left_centroid),
            VectorRef::from_f32(&right_centroid),
            &mut assignments,
        );

        // Balance constraint: min_count = ceil(1 * 33 / 100) = 1
        // With count=1, if left gets 1, right gets 0 (< min_count)
        // So rebalancing forces: left_count = count - min_count = 0
        assert_eq!(
            left_count, 0,
            "Single vector assigned to right due to balance"
        );
        assert_eq!(assignments, vec![true]);
    }

    /// Tests rebalancing when initial assignments would be too imbalanced.
    ///
    /// Verifies that the algorithm enforces minimum partition sizes by
    /// reassigning vectors based on distance deltas.
    #[test]
    fn test_imbalanced_partition_assignment() {
        let kmeans = BalancedKmeans {
            max_iterations: 1,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::L2Squared,
        };
        let vectors = make_vectors(&[3., 4., 5., 6., 7., 8., 1., 2., 9., 10.], 2);
        let left_centroid = vec![1.0, 2.0];
        let right_centroid = vec![3.0, 4.0];

        // Test case 1: Natural assignment would be 1 left, 4 right (imbalanced)
        // Rebalancing forces at least 2 vectors to each side
        let mut assignments = vec![false; 5];
        let left_count = kmeans.assign_partitions(
            &vectors,
            VectorRef::from_f32(&left_centroid),
            VectorRef::from_f32(&right_centroid),
            &mut assignments,
        );

        assert_eq!(
            left_count, 2,
            "Rebalanced to maintain minimum partition size"
        );
        assert_eq!(assignments, vec![false, true, true, false, true]);

        // Test case 2: Opposite imbalance (4 left, 1 right naturally)
        // Rebalancing forces 3 left, 2 right
        let left_c2 = vec![7.0, 8.0];
        let right_c2 = vec![9.0, 10.0];
        let left_count_2 = kmeans.assign_partitions(
            &vectors,
            VectorRef::from_f32(&left_c2),
            VectorRef::from_f32(&right_c2),
            &mut assignments,
        );

        assert_eq!(left_count_2, 3, "Rebalanced opposite direction");
        assert_eq!(assignments, vec![false, false, true, false, true]);
    }

    #[test]
    fn test_compute_centroids_two_identical_vectors() {
        let mut kmeans = BalancedKmeans {
            max_iterations: 0,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::L2Squared,
        };
        let vectors = make_vectors(&[1.0, 2.0, 1.0, 2.0], 2);
        let dims = vectors[0].len();
        let mut left_centroid = Vector::zeros(dims);
        let mut right_centroid = Vector::zeros(dims);

        kmeans.compute_centroids(&vectors, &mut left_centroid, &mut right_centroid, false);
        assert_in_delta_slice(&left_centroid, &[1.0, 2.0], 1e-6);
        assert_in_delta_slice(&right_centroid, &[1.0, 2.0], 1e-6);

        let mut assignments = vec![false; vectors.len()];
        let left_count = kmeans.assign_partitions(
            &vectors,
            left_centroid.as_ref(),
            right_centroid.as_ref(),
            &mut assignments,
        );
        assert_eq!(left_count, 1);
        assert!(
            assignments.iter().any(|&v| v) && assignments.iter().any(|&v| !v),
            "balance constraints should place at least one vector in each partition"
        );
    }

    #[test]
    #[should_panic]
    fn test_compute_centroids_panics_on_mismatched_dimensions() {
        let mut kmeans = BalancedKmeans {
            max_iterations: 1,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::L2Squared,
        };
        let vectors: Vec<Vector> = vec![vec![1.0].into(), vec![1.0, 2.0].into()];
        let mut left_centroid = Vector::zeros(1);
        let mut right_centroid = Vector::zeros(1);
        kmeans.compute_centroids(&vectors, &mut left_centroid, &mut right_centroid, false);
    }

    #[test]
    #[should_panic]
    fn test_cosine_distance_panics_on_non_normalized_vectors() {
        let mut kmeans = BalancedKmeans {
            max_iterations: 1,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::Cosine,
        };
        let vectors = make_vectors(&[2.0, 0.0, 2.0, 0.0], 2);
        let mut left_centroid = Vector::zeros(2);
        let mut right_centroid = Vector::zeros(2);
        kmeans.compute_centroids(&vectors, &mut left_centroid, &mut right_centroid, false);
    }

    /// Tests the numerically stable variance calculation algorithm.
    ///
    /// Uses the corrected two-pass algorithm (Chan et al.) to avoid
    /// catastrophic cancellation with large numbers.
    #[test]
    fn test_mean_of_variances() {
        struct TestCase {
            name: &'static str,
            vectors: Vec<Vector>,
            expected: f32,
        }

        let test_cases = vec![
            TestCase {
                name: "zero variance",
                vectors: make_vectors(&[1., 1., 1., 1., 1., 1., 1., 1., 1.], 3),
                expected: 0.0,
            },
            TestCase {
                name: "simple values",
                vectors: make_vectors(&[1., 2., 3., 4., 5., 6., 7., 8., 9.], 3),
                expected: 9.0,
            },
            TestCase {
                name: "one-dimensional vectors",
                vectors: make_vectors(
                    &[
                        1., 2., 3., 4., 5., 6., 2., 3., 4., 5., 6., 7., 3., 4., 5., 6., 7., 8.,
                    ],
                    1,
                ),
                expected: 3.7941,
            },
            TestCase {
                name: "large numbers with small variance",
                vectors: make_vectors(&[1e7 + 1., 1e7 + 2., 1e7 + 3., 1e7 + 4.], 1),
                expected: 1.6667,
            },
        ];

        let kmeans = BalancedKmeans {
            max_iterations: 0,
            rng: StdRng::seed_from_u64(42),
            distance_metric: DistanceMetric::L2Squared,
        };

        for tc in test_cases {
            let result = kmeans.calculate_mean_of_variances(&tc.vectors);
            let tolerance = 1e-3; // Relaxed for f32 vs f64 differences
            assert!(
                (result - tc.expected).abs() < tolerance,
                "[{}] Variance calculation mismatch: expected {:.6}, got {:.6}, diff {:.6}",
                tc.name,
                tc.expected,
                result,
                (result - tc.expected).abs()
            );
        }
    }
}
