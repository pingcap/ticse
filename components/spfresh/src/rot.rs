// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::f32::consts::PI;

use rand::{Rng, SeedableRng, rngs::StdRng};

use crate::{
    DistanceMetric, VectorRef,
    partition_meta::{LEAF_LEVEL, Level},
    search_set::SearchResult,
    vector::{dot, measure_distance, norm, normalize_in_place},
};

/// Algorithm used by [`RandomOrthoTransformer`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RotAlgorithm {
    /// Identity transform (vectors are left unchanged).
    None,
    /// Dense orthogonal matrix multiplication.
    Matrix,
    /// Orthogonal transform implemented as a sequence of Givens rotations.
    Givens,
}

#[derive(Clone, Copy, Debug)]
struct GivensRotation {
    offset1: usize,
    offset2: usize,
    cos: f32,
    sin: f32,
}

/// Applies a random orthogonal transformation (ROT) to vectors.
///
/// ROTs preserve angles, dot products, and Euclidean distances while spreading
/// skew across dimensions, improving downstream quantization and clustering.
#[derive(Clone, Debug)]
pub struct RandomOrthoTransformer {
    algo: RotAlgorithm,
    dims: usize,
    seed: u64,
    // Row-major dims x dims orthogonal matrix used when algo == Matrix.
    mat: Vec<f32>,
    // Precomputed Givens rotations used when algo == Givens.
    rotations: Vec<GivensRotation>,
}

impl RandomOrthoTransformer {
    /// Creates and initializes a new transformer.
    pub fn new(algo: RotAlgorithm, dims: usize, seed: u64) -> Self {
        let mut transformer = Self {
            algo: RotAlgorithm::None,
            dims: 0,
            seed: 0,
            mat: Vec::new(),
            rotations: Vec::new(),
        };
        transformer.init(algo, dims, seed);
        transformer
    }

    /// Initializes (or re-initializes) the transformer.
    pub fn init(&mut self, algo: RotAlgorithm, dims: usize, seed: u64) {
        *self = Self {
            algo,
            dims,
            seed,
            mat: Vec::new(),
            rotations: Vec::new(),
        };

        if dims == 0 || algo == RotAlgorithm::None {
            // Nothing to prepare.
            return;
        }

        let mut rng = StdRng::seed_from_u64(seed);

        match algo {
            RotAlgorithm::None => {}
            RotAlgorithm::Matrix => {
                self.mat = make_random_ortho_matrix(&mut rng, dims);
            }
            RotAlgorithm::Givens => {
                self.rotations = make_givens_rotations(&mut rng, dims);
            }
        }
    }

    /// Returns the configured ROT algorithm.
    pub fn algorithm(&self) -> RotAlgorithm {
        self.algo
    }

    /// Returns the expected vector dimensionality.
    pub fn dims(&self) -> usize {
        self.dims
    }

    /// Returns the PRNG seed used to generate the transform.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Performs the ROT on `original` and writes the result to `randomized`.
    pub fn randomize_vector(&self, original: &[f32], randomized: &mut [f32]) {
        self.check_dims(original, randomized);

        match self.algo {
            RotAlgorithm::None => randomized.copy_from_slice(original),
            RotAlgorithm::Matrix => {
                mul_matrix_by_vector(&self.mat, self.dims, original, randomized, false);
            }
            RotAlgorithm::Givens => {
                randomized.copy_from_slice(original);
                for rot in &self.rotations {
                    let left_val = randomized[rot.offset1];
                    let right_val = randomized[rot.offset2];
                    randomized[rot.offset1] = rot.cos * left_val + rot.sin * right_val;
                    randomized[rot.offset2] = -rot.sin * left_val + rot.cos * right_val;
                }
            }
        }
    }

    /// Inverts the ROT to recover the original vector from `randomized`.
    pub fn unrandomize_vector(&self, randomized: &[f32], original: &mut [f32]) {
        self.check_dims(randomized, original);

        match self.algo {
            RotAlgorithm::None => original.copy_from_slice(randomized),
            RotAlgorithm::Matrix => {
                mul_matrix_by_vector(&self.mat, self.dims, randomized, original, true);
            }
            RotAlgorithm::Givens => {
                original.copy_from_slice(randomized);
                for rot in self.rotations.iter().rev() {
                    let left_val = original[rot.offset1];
                    let right_val = original[rot.offset2];
                    original[rot.offset1] = rot.cos * left_val - rot.sin * right_val;
                    original[rot.offset2] = rot.sin * left_val + rot.cos * right_val;
                }
            }
        }
    }

    #[inline]
    /// Asserts that input slices match the transform dimensionality.
    fn check_dims(&self, a: &[f32], b: &[f32]) {
        assert_eq!(
            a.len(),
            self.dims,
            "vector length mismatch: expected {}, got {}",
            self.dims,
            a.len()
        );
        assert_eq!(
            b.len(),
            self.dims,
            "vector length mismatch: expected {}, got {}",
            self.dims,
            b.len()
        );
    }
}

/// Manages a query vector, applying ROT and normalization as needed, and
/// efficiently computing exact distances.
#[derive(Debug, Clone, Default)]
pub struct QueryVector {
    original: Option<crate::Vector>,
    transformed: Vec<f32>,
    /// Whether leaf vectors used for exact distance computation are still in
    /// randomized (ROT) space.
    ///
    /// Leaf vectors are stored in randomized space and are optionally
    /// unrandomized for returning to callers. Exact distance computation must
    /// use the query vector in the same space as the candidate vectors.
    leaf_vectors_randomized: bool,
    #[cfg(test)]
    init_for_insert_calls: usize,
}

impl QueryVector {
    /// Clears the query vector for potential reuse.
    pub fn clear(&mut self) {
        self.original = None;
        self.transformed.clear();
        self.leaf_vectors_randomized = false;
    }

    /// Sets whether leaf vectors passed to [`Self::compute_exact_distances`]
    /// are in randomized (ROT) space.
    pub fn set_leaf_vectors_randomized(&mut self, randomized: bool) {
        self.leaf_vectors_randomized = randomized;
    }

    /// Initializes from the original query vector, storing both original and
    /// transformed (and possibly normalized) versions.
    ///
    /// For `Cosine`, the transformed query is unit-normalized. For `L2Squared`
    /// and `InnerProduct`, the transformed query keeps its original magnitude.
    pub fn init_original(
        &mut self,
        distance_metric: DistanceMetric,
        original: VectorRef<'_>,
        rot: &RandomOrthoTransformer,
    ) {
        self.original = Some(crate::Vector::copy_from_f32(original.data()));
        self.alloc_transformed(original.len());

        rot.randomize_vector(original.data(), &mut self.transformed);

        if distance_metric == DistanceMetric::Cosine {
            normalize_in_place(&mut self.transformed);
        }
    }

    /// Initializes from the original vector for insert / batch_insert paths.
    ///
    /// Unlike [`Self::init_original`], this does **not** store the original
    /// vector, since insert paths only require the transformed representation
    /// (for routing and encoding).
    pub fn init_for_insert(
        &mut self,
        distance_metric: DistanceMetric,
        original: VectorRef<'_>,
        rot: &RandomOrthoTransformer,
    ) {
        self.original = None;
        self.alloc_transformed(original.len());
        #[cfg(test)]
        {
            self.init_for_insert_calls += 1;
        }

        rot.randomize_vector(original.data(), &mut self.transformed);

        if distance_metric == DistanceMetric::Cosine {
            normalize_in_place(&mut self.transformed);
        }
    }

    /// Initializes from an already transformed vector.
    pub fn init_transformed(&mut self, transformed: VectorRef<'_>) {
        self.original = None;
        self.transformed.clear();
        self.transformed.extend_from_slice(transformed.data());
    }

    /// Initializes from a transformed centroid. Centroids are randomized, but
    /// need to be normalized for `Cosine` and `InnerProduct` searches.
    ///
    /// Normalizing centroids for `InnerProduct` turns mean centroids into
    /// spherical centroids, avoiding magnitude bias during routing.
    pub fn init_centroid(&mut self, distance_metric: DistanceMetric, centroid: VectorRef<'_>) {
        self.original = None;
        self.alloc_transformed(centroid.len());
        self.transformed.copy_from_slice(centroid.data());

        match distance_metric {
            DistanceMetric::Cosine | DistanceMetric::InnerProduct => {
                normalize_in_place(&mut self.transformed)
            }
            DistanceMetric::L2Squared => {}
        }
    }

    /// Returns the transformed query vector.
    pub fn transformed(&self) -> VectorRef<'_> {
        VectorRef::from_f32(&self.transformed)
    }

    #[cfg(test)]
    pub(crate) fn init_for_insert_call_count(&self) -> usize {
        self.init_for_insert_calls
    }

    /// Computes exact distances to the given candidates, setting
    /// `query_distance` and `error_bound` in-place.
    ///
    /// At [`LEAF_LEVEL`], this is intended for reranking against full vectors.
    /// Depending on whether leaf vectors have been unrandomized for returning,
    /// this may operate in original space or in ROT space. For interior levels,
    /// it operates in ROT space (centroids/child vectors stored in partitions).
    pub fn compute_exact_distances(
        &self,
        distance_metric: DistanceMetric,
        level: Level,
        candidates: &mut [SearchResult],
    ) -> anyhow::Result<()> {
        let mut query_norm = 1.0;
        let (query_vector, normalize) = if level == LEAF_LEVEL && !self.leaf_vectors_randomized {
            // Leaf vectors have not been randomized, so compare with the original vector
            // rather than the randomized vector.
            let query_vector = self.original.as_ref().map(|v| v.as_ref()).ok_or_else(|| {
                anyhow::anyhow!(
                    "leaf-level exact distances in original space require original query"
                )
            })?;

            // If using Cosine distance, then ensure that data vectors are normalized.
            // Also, normalize the original query vector.
            if distance_metric == DistanceMetric::Cosine {
                query_norm = norm(query_vector);
                (query_vector, true)
            } else {
                (query_vector, false)
            }
        } else {
            // Interior centroids are already randomized, so compare with the randomized
            // (and normalized) query vector. If using Cosine or InnerProduct distance,
            // then the centroids need to be normalized.
            // NOTE: For InnerProduct, only the data vectors are normalized; the query
            // vector is not normalized (queryNorm = 1). For Cosine, the randomized
            // query vector has already been normalized.
            let query_vector = self.transformed();
            let normalize = distance_metric == DistanceMetric::Cosine
                || distance_metric == DistanceMetric::InnerProduct;
            (query_vector, normalize)
        };

        for candidate in candidates {
            let data_vector = candidate.vector.as_ref().ok_or_else(|| {
                anyhow::anyhow!("missing candidate vector for {:?}", candidate.child_key)
            })?;
            let data_vector = data_vector.as_ref();
            candidate.query_distance = if normalize {
                // Compute inner product distance and perform needed normalization.
                let mut distance =
                    measure_distance(DistanceMetric::InnerProduct, data_vector, query_vector);
                let product = query_norm * norm(data_vector);
                if product != 0.0 {
                    distance /= product;
                }
                if distance_metric == DistanceMetric::Cosine {
                    // Cosine distance for normalized vectors is 1 - (query ⋅ data).
                    // We've computed the negative inner product, so just add one.
                    distance += 1.0;
                }
                distance
            } else {
                measure_distance(distance_metric, data_vector, query_vector)
            };
            candidate.error_bound = 0.0;
        }

        Ok(())
    }

    /// Ensures the transformed buffer has length `len`.
    fn alloc_transformed(&mut self, len: usize) {
        self.transformed.resize(len, 0.0);
    }
}

/// Generates a sequence of random Givens rotations for a `dims`-dimensional
/// vector space.
fn make_givens_rotations(rng: &mut StdRng, dims: usize) -> Vec<GivensRotation> {
    let num_rotations = ((dims as f64) * (dims as f64).log2()).ceil() as usize;
    let mut rotations = Vec::with_capacity(num_rotations);

    for _ in 0..num_rotations {
        // Each rotation applies a 2x2 orthonormal matrix to a random coordinate pair.
        let offset1 = rng.gen_range(0..dims);
        let mut offset2 = rng.gen_range(0..(dims - 1));
        if offset2 >= offset1 {
            offset2 += 1;
        }

        let theta = rng.gen::<f32>() * 2.0 * PI;
        let (sin, cos) = theta.sin_cos();
        rotations.push(GivensRotation {
            offset1,
            offset2,
            cos,
            sin,
        });
    }

    rotations
}

#[derive(Default)]
struct NormalSampler {
    spare: Option<f64>,
}

impl NormalSampler {
    /// Samples a standard normal random variable, caching one value for the
    /// next call.
    fn sample(&mut self, rng: &mut StdRng) -> f32 {
        if let Some(z) = self.spare.take() {
            return z as f32;
        }

        loop {
            let u1: f64 = rng.gen();
            if u1 > 0.0 {
                let u2: f64 = rng.gen();
                let r = (-2.0 * u1.ln()).sqrt();
                let theta = 2.0 * std::f64::consts::PI * u2;
                let z0 = r * theta.cos();
                let z1 = r * theta.sin();
                self.spare = Some(z1);
                return z0 as f32;
            }
        }
    }
}

/// Generates a random orthonormal matrix using Gram-Schmidt orthonormalization.
fn make_random_ortho_matrix(rng: &mut StdRng, dims: usize) -> Vec<f32> {
    const MIN_NORM: f64 = 1e-8;
    const MAX_ATTEMPTS: usize = 16;

    let mut mat = vec![0.0f32; dims * dims];
    let mut row = vec![0.0f32; dims];
    let mut normal = NormalSampler::default();

    for row_idx in 0..dims {
        for attempt in 0..MAX_ATTEMPTS {
            for v in row.iter_mut() {
                *v = normal.sample(rng);
            }

            // Orthonormalize against previously generated rows.
            for prev in 0..row_idx {
                let prev_row = &mat[prev * dims..(prev + 1) * dims];
                let proj = dot(VectorRef::from_f32(prev_row), VectorRef::from_f32(&row)) as f32;
                for (row_val, &prev_val) in row.iter_mut().zip(prev_row) {
                    *row_val -= proj * prev_val;
                }
            }

            let row_norm = norm(VectorRef::from_f32(&row));
            if row_norm > MIN_NORM {
                let inv = 1.0 / (row_norm as f32);
                for row_val in row.iter_mut() {
                    *row_val *= inv;
                }
                mat[row_idx * dims..(row_idx + 1) * dims].copy_from_slice(&row);
                break;
            }

            if attempt + 1 == MAX_ATTEMPTS {
                panic!(
                    "failed to generate orthonormal basis (dims={}, attempts={})",
                    dims, MAX_ATTEMPTS
                );
            }
        }
    }

    mat
}

/// Multiplies `mat` (or its transpose) by `x`, writing the result into `y`.
fn mul_matrix_by_vector(mat: &[f32], dims: usize, x: &[f32], y: &mut [f32], transpose: bool) {
    debug_assert_eq!(mat.len(), dims * dims);
    debug_assert_eq!(x.len(), dims);
    debug_assert_eq!(y.len(), dims);

    if dims == 0 {
        return;
    }

    if !transpose {
        for i in 0..dims {
            let row = &mat[i * dims..(i + 1) * dims];
            let mut acc = 0.0f64;
            for j in 0..dims {
                acc += (row[j] as f64) * (x[j] as f64);
            }
            y[i] = acc as f32;
        }
        return;
    }

    for i in 0..dims {
        let mut acc = 0.0f64;
        for j in 0..dims {
            acc += (mat[j * dims + i] as f64) * (x[j] as f64);
        }
        y[i] = acc as f32;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Vector;

    fn assert_approx(a: f64, b: f64, tol: f64) {
        let diff = (a - b).abs();
        assert!(
            diff <= tol,
            "expected |{} - {}| <= {}, got {}",
            a,
            b,
            tol,
            diff
        );
    }

    fn assert_vec_approx(a: &[f32], b: &[f32], tol: f64) {
        assert_eq!(a.len(), b.len());
        for i in 0..a.len() {
            assert_approx(a[i] as f64, b[i] as f64, tol);
        }
    }

    #[test]
    fn rot_none_round_trip() {
        let rot = RandomOrthoTransformer::new(RotAlgorithm::None, 4, 42);

        let original = [1.0, -2.0, 3.5, 0.25];
        let mut randomized = [0.0; 4];
        rot.randomize_vector(&original, &mut randomized);
        assert_eq!(randomized, original);

        let mut recovered = [0.0; 4];
        rot.unrandomize_vector(&randomized, &mut recovered);
        assert_eq!(recovered, original);
    }

    #[test]
    fn rot_matrix_is_orthonormal_and_invertible() {
        let dims = 8;
        let rot = RandomOrthoTransformer::new(RotAlgorithm::Matrix, dims, 123);

        // Rows should form an orthonormal basis.
        for i in 0..dims {
            for j in 0..dims {
                let row_i = &rot.mat[i * dims..(i + 1) * dims];
                let row_j = &rot.mat[j * dims..(j + 1) * dims];
                let dot =
                    crate::vector::dot(VectorRef::from_f32(row_i), VectorRef::from_f32(row_j));
                if i == j {
                    assert_approx(dot, 1.0, 1e-3);
                } else {
                    assert_approx(dot, 0.0, 1e-3);
                }
            }
        }

        // Randomize -> unrandomize should recover the original.
        let a = vec![0.1, 1.2, -0.3, 2.4, 0.5, -0.6, 0.7, -0.8];
        let mut ra = vec![0.0; dims];
        rot.randomize_vector(&a, &mut ra);
        let mut recovered = vec![0.0; dims];
        rot.unrandomize_vector(&ra, &mut recovered);
        assert_vec_approx(&recovered, &a, 1e-3);
    }

    #[test]
    fn rot_givens_preserves_distances_and_is_invertible() {
        let dims = 16;
        let rot = RandomOrthoTransformer::new(RotAlgorithm::Givens, dims, 999);

        // NlogN rotations.
        assert_eq!(rot.rotations.len(), 64);

        let a: Vec<f32> = (0..dims).map(|i| i as f32 * 0.1 - 0.5).collect();
        let b: Vec<f32> = (0..dims).map(|i| (i as f32).sin()).collect();

        let mut ra = vec![0.0; dims];
        let mut rb = vec![0.0; dims];
        rot.randomize_vector(&a, &mut ra);
        rot.randomize_vector(&b, &mut rb);

        // Preserve dot products and L2 distances.
        assert_approx(
            crate::vector::dot(VectorRef::from_f32(&a), VectorRef::from_f32(&b)),
            crate::vector::dot(VectorRef::from_f32(&ra), VectorRef::from_f32(&rb)),
            1e-3,
        );
        assert_approx(
            measure_distance(
                DistanceMetric::L2Squared,
                VectorRef::from_f32(&a),
                VectorRef::from_f32(&b),
            ),
            measure_distance(
                DistanceMetric::L2Squared,
                VectorRef::from_f32(&ra),
                VectorRef::from_f32(&rb),
            ),
            1e-3,
        );

        // Invertible.
        let mut recovered = vec![0.0; dims];
        rot.unrandomize_vector(&ra, &mut recovered);
        assert_vec_approx(&recovered, &a, 1e-3);
    }

    #[test]
    fn query_vector_cosine_normalizes_transformed() {
        let dims = 4;
        let rot = RandomOrthoTransformer::new(RotAlgorithm::Givens, dims, 1);

        let original = Vector::copy_from_f32(&[3.0, 0.0, 4.0, 0.0]);
        let mut qv = QueryVector::default();
        qv.init_original(DistanceMetric::Cosine, original.as_ref(), &rot);

        let transformed = qv.transformed();
        assert_approx(norm(transformed), 1.0, 1e-4);
    }

    #[test]
    fn query_vector_compute_exact_distances_leaf_uses_original() {
        let dims = 3;
        let rot = RandomOrthoTransformer::new(RotAlgorithm::Givens, dims, 2);

        let original = Vector::copy_from_f32(&[1.0, 0.0, 0.0]);
        let mut qv = QueryVector::default();
        qv.init_original(DistanceMetric::L2Squared, original.as_ref(), &rot);

        let mut candidates = vec![
            SearchResult {
                query_distance: 0.0,
                error_bound: 123.0,
                centroid_distance: 0.0,
                parent_partition_key: 0,
                child_key: crate::childkey::ChildKey::PartitionKey(1),
                vector: Some(Vector::copy_from_f32(&[1.0, 0.0, 0.0])),
            },
            SearchResult {
                query_distance: 0.0,
                error_bound: 123.0,
                centroid_distance: 0.0,
                parent_partition_key: 0,
                child_key: crate::childkey::ChildKey::PartitionKey(2),
                vector: Some(Vector::copy_from_f32(&[2.0, 0.0, 0.0])),
            },
        ];

        qv.compute_exact_distances(DistanceMetric::L2Squared, LEAF_LEVEL, &mut candidates)
            .unwrap();

        assert_approx(candidates[0].query_distance, 0.0, 1e-6);
        assert_approx(candidates[1].query_distance, 1.0, 1e-6);
        assert_eq!(candidates[0].error_bound, 0.0);
        assert_eq!(candidates[1].error_bound, 0.0);
    }

    #[test]
    fn query_vector_compute_exact_distances_leaf_randomized_uses_transformed() {
        let dims = 3;
        let rot = RandomOrthoTransformer::new(RotAlgorithm::Givens, dims, 2);

        let original = Vector::copy_from_f32(&[1.0, 0.0, 0.0]);
        let mut qv = QueryVector::default();
        qv.init_original(DistanceMetric::L2Squared, original.as_ref(), &rot);
        qv.set_leaf_vectors_randomized(true);

        let candidate1_original = Vector::copy_from_f32(&[1.0, 0.0, 0.0]);
        let candidate2_original = Vector::copy_from_f32(&[2.0, 0.0, 0.0]);

        let mut candidate1_randomized = vec![0.0f32; dims];
        rot.randomize_vector(
            candidate1_original.as_ref().data(),
            &mut candidate1_randomized,
        );
        let mut candidate2_randomized = vec![0.0f32; dims];
        rot.randomize_vector(
            candidate2_original.as_ref().data(),
            &mut candidate2_randomized,
        );

        let mut candidates = vec![
            SearchResult {
                query_distance: 0.0,
                error_bound: 123.0,
                centroid_distance: 0.0,
                parent_partition_key: 0,
                child_key: crate::childkey::ChildKey::PartitionKey(1),
                vector: Some(Vector::from(candidate1_randomized)),
            },
            SearchResult {
                query_distance: 0.0,
                error_bound: 123.0,
                centroid_distance: 0.0,
                parent_partition_key: 0,
                child_key: crate::childkey::ChildKey::PartitionKey(2),
                vector: Some(Vector::from(candidate2_randomized)),
            },
        ];

        qv.compute_exact_distances(DistanceMetric::L2Squared, LEAF_LEVEL, &mut candidates)
            .unwrap();

        assert_approx(candidates[0].query_distance, 0.0, 1e-6);
        assert_approx(candidates[1].query_distance, 1.0, 1e-6);
        assert_eq!(candidates[0].error_bound, 0.0);
        assert_eq!(candidates[1].error_bound, 0.0);
    }

    #[test]
    fn query_vector_init_for_insert_matches_init_original_transformed() {
        let dims = 4;
        let original = Vector::copy_from_f32(&[3.0, 0.0, 4.0, 0.0]);

        for algo in [
            RotAlgorithm::None,
            RotAlgorithm::Matrix,
            RotAlgorithm::Givens,
        ] {
            let rot = RandomOrthoTransformer::new(algo, dims, 42);
            for metric in [
                DistanceMetric::Cosine,
                DistanceMetric::L2Squared,
                DistanceMetric::InnerProduct,
            ] {
                let mut init_original = QueryVector::default();
                init_original.init_original(metric, original.as_ref(), &rot);

                let mut init_for_insert = QueryVector::default();
                init_for_insert.init_for_insert(metric, original.as_ref(), &rot);

                assert_eq!(
                    init_original.transformed().data(),
                    init_for_insert.transformed().data(),
                );
            }
        }
    }

    #[test]
    fn query_vector_inner_product_non_leaf_normalizes_centroid_only() {
        let rot = RandomOrthoTransformer::new(RotAlgorithm::None, 2, 0);
        let query = Vector::copy_from_f32(&[2.0, 0.0]);
        let mut qv = QueryVector::default();
        qv.init_original(DistanceMetric::InnerProduct, query.as_ref(), &rot);

        let mut candidates = vec![SearchResult {
            query_distance: 0.0,
            error_bound: 123.0,
            centroid_distance: 0.0,
            parent_partition_key: 0,
            child_key: crate::childkey::ChildKey::PartitionKey(1),
            vector: Some(Vector::copy_from_f32(&[3.0, 4.0])),
        }];

        qv.compute_exact_distances(
            DistanceMetric::InnerProduct,
            LEAF_LEVEL + 1,
            &mut candidates,
        )
        .unwrap();

        assert_approx(candidates[0].query_distance, -6.0 / 5.0, 1e-6);
        assert_eq!(candidates[0].error_bound, 0.0);
    }
}
