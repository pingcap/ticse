// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::ops::{Deref, DerefMut, Index};

use bytes::Bytes;
use simsimd::SpatialSimilarity;

/// Common distance metrics used across the vector index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistanceMetric {
    /// Squared Euclidean distance (L2).
    L2Squared,
    /// Negative dot product (maximizing similarity).
    InnerProduct,
    /// Cosine distance (1 - cosine similarity).
    Cosine,
}

#[derive(Clone)]
enum VectorData {
    F32(Vec<f32>),
    /// f32 bytes backing store.
    ///
    /// # Invariants
    /// - Length is a multiple of `size_of::<f32>()`.
    /// - When non-empty, pointer is aligned to `align_of::<f32>()`.
    F32Bytes(Bytes),
}

/// Owned vector type used across the `spfresh` crate.
#[derive(Clone)]
pub struct Vector {
    data: VectorData,
}

impl Vector {
    #[inline]
    fn as_f32_slice(&self) -> &[f32] {
        match &self.data {
            VectorData::F32(data) => data,
            VectorData::F32Bytes(bytes) => {
                if bytes.is_empty() {
                    &[]
                } else {
                    // Safety: `F32Bytes` is only constructed via `from_aligned_f32_bytes`,
                    // which enforces size and alignment invariants.
                    let len = bytes.len() / std::mem::size_of::<f32>();
                    unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const f32, len) }
                }
            }
        }
    }

    #[inline]
    fn as_f32_vec_mut(&mut self) -> &mut Vec<f32> {
        if matches!(self.data, VectorData::F32Bytes(_)) {
            let bytes = match std::mem::replace(&mut self.data, VectorData::F32(Vec::new())) {
                VectorData::F32Bytes(bytes) => bytes,
                VectorData::F32(vec) => {
                    self.data = VectorData::F32(vec);
                    unreachable!("matches! checked above")
                }
            };
            let vec = if bytes.is_empty() {
                Vec::new()
            } else {
                bytemuck::cast_slice::<u8, f32>(bytes.as_ref()).to_vec()
            };
            self.data = VectorData::F32(vec);
        }

        match &mut self.data {
            VectorData::F32(vec) => vec,
            VectorData::F32Bytes(_) => unreachable!("F32Bytes converted to F32 above"),
        }
    }

    /// Creates a vector of length `len` filled with zeros.
    pub fn zeros(len: usize) -> Self {
        Self {
            data: VectorData::F32(vec![0.0; len]),
        }
    }

    /// Copies data from an `f32` slice into an owned [`Vector`].
    pub fn copy_from_f32(value: &[f32]) -> Self {
        Self {
            data: VectorData::F32(value.to_vec()),
        }
    }

    pub(crate) fn from_aligned_f32_bytes(bytes: Bytes) -> Self {
        let len = bytes.len();
        assert_eq!(
            len % std::mem::size_of::<f32>(),
            0,
            "vector value length {} not divisible by {}",
            len,
            std::mem::size_of::<f32>()
        );
        if len > 0 {
            assert_eq!(
                (bytes.as_ptr() as usize) % std::mem::align_of::<f32>(),
                0,
                "vector value not aligned to f32: ptr={:p}",
                bytes.as_ptr()
            );
        }

        Self {
            data: VectorData::F32Bytes(bytes),
        }
    }

    /// Borrows this vector as a [`VectorRef`].
    pub fn as_ref(&self) -> VectorRef<'_> {
        VectorRef {
            data: self.as_f32_slice(),
        }
    }

    /// Returns a mutable view of the underlying `f32` slice.
    pub fn as_mut_slice(&mut self) -> &mut [f32] {
        self.as_f32_vec_mut()
    }

    /// Replaces the vector contents with `data`.
    ///
    /// Returns the previous `Vec<f32>` backing store when available. For the
    /// bytes-backed variant, the old bytes are dropped (without materializing a
    /// `Vec<f32>`), and an empty `Vec<f32>` is returned with capacity reserved
    /// for the previous length.
    #[cfg(test)]
    pub(crate) fn replace_data(&mut self, data: Vec<f32>) -> Vec<f32> {
        match std::mem::replace(&mut self.data, VectorData::F32(data)) {
            VectorData::F32(vec) => vec,
            VectorData::F32Bytes(bytes) => {
                Vec::with_capacity(bytes.len() / std::mem::size_of::<f32>())
            }
        }
    }
}

impl From<Vec<f32>> for Vector {
    fn from(value: Vec<f32>) -> Self {
        Self {
            data: VectorData::F32(value),
        }
    }
}

impl Deref for Vector {
    type Target = [f32];

    fn deref(&self) -> &Self::Target {
        self.as_f32_slice()
    }
}

impl DerefMut for Vector {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl std::fmt::Debug for Vector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Vector").field(&self.as_f32_slice()).finish()
    }
}

impl PartialEq for Vector {
    fn eq(&self, other: &Self) -> bool {
        self.as_f32_slice() == other.as_f32_slice()
    }
}

#[cfg(test)]
impl Vector {
    pub(crate) fn is_bytes_backed_for_test(&self) -> bool {
        matches!(self.data, VectorData::F32Bytes(_))
    }

    pub(crate) fn bytes_ptr_for_test(&self) -> Option<*const u8> {
        match &self.data {
            VectorData::F32Bytes(bytes) => Some(bytes.as_ptr()),
            VectorData::F32(_) => None,
        }
    }
}

/// Borrowed view of a vector.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VectorRef<'a> {
    data: &'a [f32],
}

impl<'a> VectorRef<'a> {
    /// Creates a borrowed vector view over the given `f32` slice.
    pub fn from_f32(value: &'a [f32]) -> Self {
        Self { data: value }
    }

    /// Returns the underlying slice.
    pub fn data(&self) -> &'a [f32] {
        self.data
    }

    /// Returns the number of elements in this vector.
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns true if the vector contains no elements.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

impl Deref for VectorRef<'_> {
    type Target = [f32];

    fn deref(&self) -> &Self::Target {
        self.data
    }
}

impl Index<usize> for VectorRef<'_> {
    type Output = f32;

    fn index(&self, index: usize) -> &Self::Output {
        &self.data[index]
    }
}

#[inline]
/// Computes the dot product `a · b`.
pub fn dot(a: VectorRef<'_>, b: VectorRef<'_>) -> f64 {
    debug_assert_eq!(
        a.len(),
        b.len(),
        "vector length mismatch: a={}, b={}",
        a.len(),
        b.len()
    );
    SpatialSimilarity::dot(a.data(), b.data()).unwrap_or(0.0)
}

#[inline]
/// Computes the L2 norm (Euclidean length) of `a`.
pub fn norm(a: VectorRef<'_>) -> f64 {
    dot(a, a).sqrt()
}

/// Returns `1 / ||v||` with a safe fallback for the zero vector.
#[inline]
pub(crate) fn inv_norm_or_one(v: VectorRef<'_>) -> f64 {
    let n = norm(v);
    if n != 0.0 { 1.0 / n } else { 1.0 }
}

/// Computes the normalized negative dot product used for spherical routing.
///
/// This evaluates `-(vector · mean_centroid_unit)`, i.e.
/// `-(vector · mean_centroid) / ||mean_centroid||`.
///
/// For `DistanceMetric::Cosine`, this differs from Cosine distance by a `+1`
/// constant and is safe to use for ordering and comparisons.
#[inline]
pub(crate) fn normalized_negative_dot(
    vector: VectorRef<'_>,
    mean_centroid: VectorRef<'_>,
    inv_mean_centroid_norm: f64,
) -> f64 {
    -dot(vector, mean_centroid) * inv_mean_centroid_norm
}

#[inline]
/// Computes the squared Euclidean distance `||a - b||^2`.
pub fn l2_squared(a: VectorRef<'_>, b: VectorRef<'_>) -> f64 {
    debug_assert_eq!(
        a.len(),
        b.len(),
        "vector length mismatch: a={}, b={}",
        a.len(),
        b.len()
    );
    SpatialSimilarity::sqeuclidean(a.data(), b.data()).unwrap_or(0.0)
}

#[inline]
/// Measures the distance between vectors according to the selected metric.
pub fn measure_distance(metric: DistanceMetric, a: VectorRef<'_>, b: VectorRef<'_>) -> f64 {
    match metric {
        DistanceMetric::L2Squared => l2_squared(a, b),
        DistanceMetric::InnerProduct => -dot(a, b),
        DistanceMetric::Cosine => {
            debug_assert_eq!(
                a.len(),
                b.len(),
                "vector length mismatch: a={}, b={}",
                a.len(),
                b.len()
            );
            SpatialSimilarity::cosine(a.data(), b.data()).unwrap_or(1.0)
        }
    }
}

/// Computes Cosine distance under the unit-vector invariant.
///
/// This assumes both `a` and `b` are unit-normalized, so `cos_dist = 1 - dot`.
/// Use [`measure_distance`] for non-unit vectors (e.g. mean centroids like
/// [`crate::partition_meta::PartitionMetadata::centroid`]).
#[inline]
#[allow(dead_code)]
pub(crate) fn cosine_distance_unit(a: VectorRef<'_>, b: VectorRef<'_>) -> f64 {
    debug_assert_eq!(
        a.len(),
        b.len(),
        "vector length mismatch: a={}, b={}",
        a.len(),
        b.len()
    );

    let dist = 1.0 - dot(a, b);
    dist.clamp(0.0, 2.0)
}

/// Normalizes the vector in place to unit length (no-op for the zero vector).
pub fn normalize_in_place(v: &mut [f32]) {
    let n = norm(VectorRef::from_f32(v));
    if n != 0.0 {
        let inv = (1.0 / n) as f32;
        for x in v {
            *x *= inv;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replace_data_does_not_materialize_bytes_backing() {
        static DATA: [f32; 3] = [1.0, 2.0, 3.0];
        let bytes = Bytes::from_static(bytemuck::cast_slice(&DATA));
        let mut vec = Vector::from_aligned_f32_bytes(bytes);
        assert!(vec.is_bytes_backed_for_test());

        let scratch = vec.replace_data(vec![4.0, 5.0, 6.0]);
        assert!(!vec.is_bytes_backed_for_test());
        assert_eq!(vec.as_ref().data(), &[4.0, 5.0, 6.0]);

        assert_eq!(scratch.len(), 0);
        assert!(scratch.capacity() >= DATA.len());
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "vector length mismatch")]
    fn test_dot_debug_asserts_on_length_mismatch() {
        dot(
            VectorRef::from_f32(&[1.0, 2.0]),
            VectorRef::from_f32(&[1.0]),
        );
    }

    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "vector length mismatch")]
    fn test_measure_distance_debug_asserts_on_length_mismatch() {
        measure_distance(
            DistanceMetric::Cosine,
            VectorRef::from_f32(&[1.0, 2.0]),
            VectorRef::from_f32(&[1.0]),
        );
    }

    #[test]
    fn test_measure_distance_cosine_unit_vectors() {
        let a = VectorRef::from_f32(&[1.0, 0.0]);
        let b = VectorRef::from_f32(&[0.0, 1.0]);
        assert_eq!(measure_distance(DistanceMetric::Cosine, a, b), 1.0);

        let a = VectorRef::from_f32(&[1.0, 0.0]);
        let b = VectorRef::from_f32(&[1.0, 0.0]);
        assert_eq!(measure_distance(DistanceMetric::Cosine, a, b), 0.0);

        let a = VectorRef::from_f32(&[-1.0, 0.0]);
        let b = VectorRef::from_f32(&[1.0, 0.0]);
        assert_eq!(measure_distance(DistanceMetric::Cosine, a, b), 2.0);
    }

    #[test]
    fn test_cosine_distance_unit_vectors() {
        let a = VectorRef::from_f32(&[1.0, 0.0]);
        let b = VectorRef::from_f32(&[0.0, 1.0]);
        assert_eq!(cosine_distance_unit(a, b), 1.0);

        let a = VectorRef::from_f32(&[1.0, 0.0]);
        let b = VectorRef::from_f32(&[1.0, 0.0]);
        assert_eq!(cosine_distance_unit(a, b), 0.0);

        let a = VectorRef::from_f32(&[-1.0, 0.0]);
        let b = VectorRef::from_f32(&[1.0, 0.0]);
        assert_eq!(cosine_distance_unit(a, b), 2.0);
    }

    #[test]
    fn test_cosine_distance_unit_clamps_out_of_range_dot() {
        let a = VectorRef::from_f32(&[2.0, 0.0]);
        let b = VectorRef::from_f32(&[2.0, 0.0]);
        assert_eq!(cosine_distance_unit(a, b), 0.0);

        let a = VectorRef::from_f32(&[2.0, 0.0]);
        let b = VectorRef::from_f32(&[-2.0, 0.0]);
        assert_eq!(cosine_distance_unit(a, b), 2.0);
    }
}
