// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::ops::{Deref, DerefMut, Index};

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

/// Owned vector type used across the `spfresh` crate.
#[derive(Clone, Debug, PartialEq)]
pub struct Vector {
    data: Vec<f32>,
}

impl Vector {
    /// Creates a vector of length `len` filled with zeros.
    pub fn zeros(len: usize) -> Self {
        Self {
            data: vec![0.0; len],
        }
    }

    /// Copies data from an `f32` slice into an owned [`Vector`].
    pub fn copy_from_f32(value: &[f32]) -> Self {
        Self {
            data: value.to_vec(),
        }
    }

    /// Borrows this vector as a [`VectorRef`].
    pub fn as_ref(&self) -> VectorRef<'_> {
        VectorRef { data: &self.data }
    }

    /// Returns a mutable view of the underlying `f32` slice.
    pub fn as_mut_slice(&mut self) -> &mut [f32] {
        &mut self.data
    }

    pub(crate) fn replace_data(&mut self, data: Vec<f32>) -> Vec<f32> {
        std::mem::replace(&mut self.data, data)
    }
}

impl From<Vec<f32>> for Vector {
    fn from(value: Vec<f32>) -> Self {
        Self { data: value }
    }
}

impl Deref for Vector {
    type Target = [f32];

    fn deref(&self) -> &Self::Target {
        &self.data
    }
}

impl DerefMut for Vector {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.data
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
}
