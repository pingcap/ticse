// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::convert::TryInto;
#[cfg(target_arch = "x86_64")]
use std::sync::OnceLock;

use crate::{DistanceMetric, VectorRef, vector::norm};

const EX_BITS: usize = 6;
const EX_CODE_MAX: u8 = (1u8 << EX_BITS) - 1;
const LEAF_VALUE_HEADER_LEN: usize = 12; // `vl|rough_bias|rough_error` in little-endian f32.

#[inline]
pub(crate) fn binary_code_len(dims: usize) -> usize {
    dims.div_ceil(8)
}

#[inline]
pub(crate) fn ex_code_len(dims: usize) -> usize {
    (dims * EX_BITS).div_ceil(8)
}

#[inline]
fn encoded_leaf_value_len_checked(dims: usize) -> Option<usize> {
    LEAF_VALUE_HEADER_LEN
        .checked_add(binary_code_len(dims))
        .and_then(|v| v.checked_add(ex_code_len(dims)))
}

/// Returns the on-disk leaf payload length in bytes for a `dims`-dimensional
/// vector.
#[inline]
pub(crate) fn encoded_leaf_value_len(dims: usize) -> usize {
    encoded_leaf_value_len_checked(dims).expect("leaf payload length overflow")
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct LeafValueRabitqRef<'a> {
    /// Least-squares scale for the already-chosen sign/magnitude codes.
    pub(crate) vl: f32,
    /// Squared L2 norm of the reconstructed vector `x_hat` represented by this
    /// payload (`||x_hat||^2`).
    pub(crate) rough_bias: f32,
    /// L2 norm of the reconstruction error `e` (`||e||`), where `x_hat = x +
    /// e`.
    pub(crate) rough_error: f32,
    pub(crate) binary_code: &'a [u8],
    pub(crate) ex_code: &'a [u8],
}

/// Decoded RaBitQ leaf value view used on the `/vector_search` hot path.
///
/// Leaf partitions persist compact sign/magnitude bitstreams. To keep search
/// fast, the in-memory partition representation may decode those bitstreams
/// into per-dimension signed magnitudes once when the partition is loaded.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LeafValueRabitqDecodedRef<'a> {
    /// Least-squares scale for the already-chosen sign/magnitude codes.
    pub(crate) vl: f32,
    /// Squared L2 norm of the reconstructed vector `x_hat` represented by this
    /// payload (`||x_hat||^2`).
    pub(crate) rough_bias: f32,
    /// L2 norm of the reconstruction error `e` (`||e||`), where `x_hat = x +
    /// e`.
    pub(crate) rough_error: f32,
    pub(crate) signed_mags: &'a [i8],
}

pub(crate) fn encode_leaf_value_rabitq(vec: VectorRef<'_>) -> Vec<u8> {
    // Minimal absolute-vector "RaBitQ7" layout:
    // - 1-bit sign code
    // - 6-bit magnitude code
    //
    // The implementation here intentionally stays partition-agnostic so the
    // encoded bytes can be moved/copied across partitions during split/merge.
    let dims = vec.len();
    let bin_len = binary_code_len(dims);

    // Use a per-vector symmetric scale so each element is quantized into
    // [-63..63] steps (sign + 6-bit magnitude).
    let mut max_abs = 0.0f32;
    for &v in vec.data() {
        // The ingestion path rejects NaN/inf; keep the quantizer resilient.
        if v.is_finite() {
            max_abs = max_abs.max(v.abs());
        }
    }

    let scale = if max_abs == 0.0 {
        0.0f32
    } else {
        max_abs / (EX_CODE_MAX as f32)
    };

    let mut dot_vq = 0.0f64;
    let mut norm2_q = 0.0f64;
    let mut norm2_v = 0.0f64;

    // Encode into a single buffer to keep the write path allocation-light.
    // Layout (little-endian f32 header):
    // `vl|rough_bias|rough_error|binary_code|ex_code`.
    let total_len = encoded_leaf_value_len(dims);
    let mut out = vec![0u8; total_len];
    let (header, codes) = out.split_at_mut(LEAF_VALUE_HEADER_LEN);
    let (binary_code, ex_code) = codes.split_at_mut(bin_len);

    for (idx, &v) in vec.data().iter().enumerate() {
        let is_finite = v.is_finite();
        // Ingestion rejects non-finite values, but keep the quantizer resilient
        // (e.g. for defensive decoding tests) by treating them as zeros when
        // computing error statistics.
        let v_finite = if is_finite { v } else { 0.0 };

        let sign_positive = v_finite >= 0.0;
        write_binary_bit(binary_code, idx, sign_positive);

        let mag = if scale == 0.0 || !is_finite {
            0u8
        } else {
            let q = (v_finite.abs() / scale).round();
            let q = q.clamp(0.0, EX_CODE_MAX as f32);
            q as u8
        };
        write_ex_code(ex_code, idx, mag);

        let signed_mag = if sign_positive {
            mag as i32
        } else {
            -(mag as i32)
        };
        let v_finite = v_finite as f64;
        let signed_mag = signed_mag as f64;
        dot_vq += v_finite * signed_mag;
        norm2_q += signed_mag * signed_mag;
        norm2_v += v_finite * v_finite;
    }

    // The sign/magnitude codes are fixed at this point; store the least-
    // squares scale for those codes so `vl`, `rough_bias`, and `rough_error`
    // describe the best reconstruction representable by the payload.
    let vl = if norm2_q == 0.0 {
        0.0f32
    } else {
        (dot_vq / norm2_q) as f32
    };
    let vl = vl.max(0.0);
    let vl64 = vl as f64;
    let rough_bias64 = vl64 * dot_vq;
    let rough_error_sq = (norm2_v - 2.0 * vl64 * dot_vq + rough_bias64).max(0.0);
    let rough_bias = rough_bias64 as f32;
    let rough_error = rough_error_sq.sqrt() as f32;

    header[0..4].copy_from_slice(&vl.to_le_bytes());
    header[4..8].copy_from_slice(&rough_bias.to_le_bytes());
    header[8..12].copy_from_slice(&rough_error.to_le_bytes());
    out
}

pub(crate) fn decode_leaf_value_rabitq(
    data: &[u8],
    dims: usize,
) -> anyhow::Result<LeafValueRabitqRef<'_>> {
    let bin_len = binary_code_len(dims);
    let expected_len = encoded_leaf_value_len_checked(dims)
        .ok_or_else(|| anyhow::anyhow!("leaf value length overflow"))?;

    if data.len() != expected_len {
        anyhow::bail!(
            "leaf value length mismatch: got {}, want {}",
            data.len(),
            expected_len
        );
    }

    let vl = f32::from_le_bytes(data[0..4].try_into().expect("slice length checked"));
    let rough_bias = f32::from_le_bytes(data[4..8].try_into().expect("slice length checked"));
    let rough_error = f32::from_le_bytes(data[8..12].try_into().expect("slice length checked"));

    let binary_start = LEAF_VALUE_HEADER_LEN;
    let ex_start = binary_start + bin_len;
    let binary_code = &data[binary_start..ex_start];
    let ex_code = &data[ex_start..];

    Ok(LeafValueRabitqRef {
        vl,
        rough_bias,
        rough_error,
        binary_code,
        ex_code,
    })
}

pub(crate) struct RabitqQueryContext<'a> {
    metric: DistanceMetric,
    query: &'a [f32],
    query_norm: f64,
    query_norm2: f64,
}

impl<'a> RabitqQueryContext<'a> {
    pub(crate) fn new(metric: DistanceMetric, query: VectorRef<'a>) -> Self {
        let query_norm = norm(query);
        let query_norm2 = query_norm * query_norm;
        Self {
            metric,
            query: query.data(),
            query_norm,
            query_norm2,
        }
    }
}

pub(crate) fn extend_leaf_signed_mags(
    dst: &mut Vec<i8>,
    dims: usize,
    binary_code: &[u8],
    ex_code: &[u8],
) {
    debug_assert_eq!(binary_code.len(), binary_code_len(dims));
    debug_assert_eq!(ex_code.len(), ex_code_len(dims));

    let start_len = dst.len();
    dst.reserve(dims);
    let out = dst.spare_capacity_mut();
    let out = &mut out[..dims];

    // Layout:
    // - `binary_code`: 1 sign bit per dimension, LSB-first.
    // - `ex_code`: 6 magnitude bits per dimension, packed, LSB-first.
    let mut bin_idx = 0usize;
    let mut bin_byte = binary_code.first().copied().unwrap_or_default();
    let mut bin_mask = 1u8;

    let mut ex_idx = 0usize;
    let mut ex_buf = 0u32;
    let mut ex_bits = 0u32;
    let ex_mask = EX_CODE_MAX as u32;

    for slot in out.iter_mut() {
        let sign_positive = (bin_byte & bin_mask) != 0;
        bin_mask <<= 1;
        if bin_mask == 0 {
            bin_mask = 1;
            bin_idx += 1;
            if bin_idx < binary_code.len() {
                bin_byte = binary_code[bin_idx];
            }
        }

        while ex_bits < (EX_BITS as u32) {
            ex_buf |= (ex_code[ex_idx] as u32) << ex_bits;
            ex_bits += 8;
            ex_idx += 1;
        }
        let mag = (ex_buf & ex_mask) as i8;
        ex_buf >>= EX_BITS as u32;
        ex_bits -= EX_BITS as u32;

        let signed_mag = if sign_positive { mag } else { -mag };
        slot.write(signed_mag);
    }

    // Safety: we wrote `dims` initialized `i8`s into the spare capacity above.
    unsafe {
        dst.set_len(start_len + dims);
    }
}

#[inline]
pub(crate) fn estimate_distance_and_bound(
    ctx: &RabitqQueryContext<'_>,
    leaf: &LeafValueRabitqDecodedRef<'_>,
) -> (f64, f64) {
    debug_assert_eq!(leaf.signed_mags.len(), ctx.query.len());

    let dot_sum = dot_f32_i8(ctx.query, leaf.signed_mags);
    estimate_distance_and_bound_with_dot_sum(ctx, leaf, dot_sum)
}

#[inline]
pub(crate) fn estimate_distance_and_bound_with_dot_sum(
    ctx: &RabitqQueryContext<'_>,
    leaf: &LeafValueRabitqDecodedRef<'_>,
    dot_sum: f32,
) -> (f64, f64) {
    let dot_hat = (leaf.vl as f64) * (dot_sum as f64);

    let err_norm = (leaf.rough_error as f64).max(0.0);
    match ctx.metric {
        DistanceMetric::InnerProduct => {
            let dist = -dot_hat;
            let bound = ctx.query_norm * err_norm;
            (dist, bound)
        }
        DistanceMetric::Cosine => {
            // SPFresh keeps cosine vectors unit-normalized in storage space,
            // so cosine distance reduces to `1 - dot`.
            let dist = (1.0 - dot_hat).clamp(0.0, 2.0);
            let bound = ctx.query_norm * err_norm;
            (dist, bound)
        }
        DistanceMetric::L2Squared => {
            // Use `||q - x_hat||^2 = ||q||^2 + ||x_hat||^2 - 2(q·x_hat)`.
            let mut dist = ctx.query_norm2 + (leaf.rough_bias as f64) - 2.0 * dot_hat;
            if !dist.is_finite() {
                dist = f64::INFINITY;
            } else if dist < 0.0 {
                dist = 0.0;
            }

            // If `x_hat = x + e`, then:
            //   | ||q - x||^2 - ||q - x_hat||^2 | = |2(q-x_hat)·e + ||e||^2|
            //                                <= 2||q-x_hat||·||e|| + ||e||^2
            let a_norm = dist.sqrt();
            let bound = 2.0 * a_norm * err_norm + err_norm * err_norm;
            (dist, bound)
        }
    }
}

#[inline]
fn dot_f32_i8_scalar(query: &[f32], signed_mags: &[i8]) -> f32 {
    let mut dot_sum = 0.0f32;
    for (&q, &signed_mag) in query.iter().zip(signed_mags.iter()) {
        dot_sum += q * (signed_mag as f32);
    }
    dot_sum
}

#[inline]
fn dot_f32_i8_x2_scalar(query: &[f32], mags0: &[i8], mags1: &[i8]) -> (f32, f32) {
    debug_assert_eq!(query.len(), mags0.len());
    debug_assert_eq!(query.len(), mags1.len());

    let mut sum0 = 0.0f32;
    let mut sum1 = 0.0f32;
    for ((&q, &m0), &m1) in query.iter().zip(mags0.iter()).zip(mags1.iter()) {
        sum0 += q * (m0 as f32);
        sum1 += q * (m1 as f32);
    }
    (sum0, sum1)
}

#[inline]
pub(crate) fn dot_f32_i8_x2(query: &[f32], mags0: &[i8], mags1: &[i8]) -> (f32, f32) {
    debug_assert_eq!(query.len(), mags0.len());
    debug_assert_eq!(query.len(), mags1.len());

    #[cfg(target_arch = "x86_64")]
    {
        if dot_f32_i8_has_avx512() && query.len() >= 16 {
            // Safety: guarded by `is_x86_feature_detected!("avx512f")`,
            // `is_x86_feature_detected!("avx512bw")`, and
            // `is_x86_feature_detected!("avx512vl")`.
            unsafe { return dot_f32_i8_x2_avx512(query, mags0, mags1) };
        }
        if dot_f32_i8_has_avx2() && query.len() >= 8 {
            // Safety: guarded by `is_x86_feature_detected!("avx2")`.
            unsafe { return dot_f32_i8_x2_avx2(query, mags0, mags1) };
        }
    }

    #[cfg(target_arch = "aarch64")]
    {
        if query.len() >= 16 {
            // Safety: aarch64 targets have NEON available on all supported
            // TiKV platforms.
            unsafe { return dot_f32_i8_x2_neon(query, mags0, mags1) };
        }
    }

    dot_f32_i8_x2_scalar(query, mags0, mags1)
}

#[inline]
fn dot_f32_i8(query: &[f32], signed_mags: &[i8]) -> f32 {
    debug_assert_eq!(query.len(), signed_mags.len());

    #[cfg(target_arch = "x86_64")]
    {
        if dot_f32_i8_has_avx512() && query.len() >= 16 {
            // Safety: guarded by `is_x86_feature_detected!("avx512f")`,
            // `is_x86_feature_detected!("avx512bw")`, and
            // `is_x86_feature_detected!("avx512vl")`.
            unsafe { return dot_f32_i8_avx512(query, signed_mags) };
        }
        if dot_f32_i8_has_avx2() && query.len() >= 8 {
            // Safety: guarded by `is_x86_feature_detected!("avx2")`.
            unsafe { return dot_f32_i8_avx2(query, signed_mags) };
        }
    }

    #[cfg(target_arch = "aarch64")]
    {
        if query.len() >= 16 {
            // Safety: aarch64 targets have NEON available on all supported
            // TiKV platforms.
            unsafe { return dot_f32_i8_neon(query, signed_mags) };
        }
    }

    dot_f32_i8_scalar(query, signed_mags)
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn dot_f32_i8_neon(query: &[f32], signed_mags: &[i8]) -> f32 {
    use std::arch::aarch64::*;

    debug_assert_eq!(query.len(), signed_mags.len());

    let len = query.len();
    let query_ptr = query.as_ptr();
    let mags_ptr = signed_mags.as_ptr();

    let mut acc0 = vdupq_n_f32(0.0);
    let mut acc1 = vdupq_n_f32(0.0);
    let mut idx = 0usize;

    #[inline]
    unsafe fn accumulate_block_16(
        query_ptr: *const f32,
        mags_ptr: *const i8,
        base: usize,
        acc0: &mut float32x4_t,
        acc1: &mut float32x4_t,
    ) {
        let q0 = vld1q_f32(query_ptr.add(base));
        let q1 = vld1q_f32(query_ptr.add(base + 4));
        let q2 = vld1q_f32(query_ptr.add(base + 8));
        let q3 = vld1q_f32(query_ptr.add(base + 12));

        let m16 = vld1q_s8(mags_ptr.add(base));
        let m_lo = vmovl_s8(vget_low_s8(m16));
        let m_hi = vmovl_s8(vget_high_s8(m16));

        let m0 = vcvtq_f32_s32(vmovl_s16(vget_low_s16(m_lo)));
        let m1 = vcvtq_f32_s32(vmovl_s16(vget_high_s16(m_lo)));
        let m2 = vcvtq_f32_s32(vmovl_s16(vget_low_s16(m_hi)));
        let m3 = vcvtq_f32_s32(vmovl_s16(vget_high_s16(m_hi)));

        *acc0 = vmlaq_f32(*acc0, q0, m0);
        *acc0 = vmlaq_f32(*acc0, q1, m1);
        *acc1 = vmlaq_f32(*acc1, q2, m2);
        *acc1 = vmlaq_f32(*acc1, q3, m3);
    }

    while idx + 32 <= len {
        accumulate_block_16(query_ptr, mags_ptr, idx, &mut acc0, &mut acc1);
        accumulate_block_16(query_ptr, mags_ptr, idx + 16, &mut acc0, &mut acc1);
        idx += 32;
    }

    while idx + 16 <= len {
        accumulate_block_16(query_ptr, mags_ptr, idx, &mut acc0, &mut acc1);
        idx += 16;
    }

    let acc = vaddq_f32(acc0, acc1);
    let mut dot_sum = vaddvq_f32(acc);

    while idx < len {
        dot_sum += *query_ptr.add(idx) * (*mags_ptr.add(idx) as f32);
        idx += 1;
    }
    dot_sum
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn dot_f32_i8_x2_neon(query: &[f32], mags0: &[i8], mags1: &[i8]) -> (f32, f32) {
    use std::arch::aarch64::*;

    debug_assert_eq!(query.len(), mags0.len());
    debug_assert_eq!(query.len(), mags1.len());

    let len = query.len();
    let query_ptr = query.as_ptr();
    let mags0_ptr = mags0.as_ptr();
    let mags1_ptr = mags1.as_ptr();

    let mut acc0_0 = vdupq_n_f32(0.0);
    let mut acc0_1 = vdupq_n_f32(0.0);
    let mut acc1_0 = vdupq_n_f32(0.0);
    let mut acc1_1 = vdupq_n_f32(0.0);
    let mut idx = 0usize;
    while idx + 16 <= len {
        let q0 = vld1q_f32(query_ptr.add(idx));
        let q1 = vld1q_f32(query_ptr.add(idx + 4));
        let q2 = vld1q_f32(query_ptr.add(idx + 8));
        let q3 = vld1q_f32(query_ptr.add(idx + 12));

        let m0_16 = vld1q_s8(mags0_ptr.add(idx));
        let m0_lo = vmovl_s8(vget_low_s8(m0_16));
        let m0_hi = vmovl_s8(vget_high_s8(m0_16));

        let m0_0 = vcvtq_f32_s32(vmovl_s16(vget_low_s16(m0_lo)));
        let m0_1 = vcvtq_f32_s32(vmovl_s16(vget_high_s16(m0_lo)));
        let m0_2 = vcvtq_f32_s32(vmovl_s16(vget_low_s16(m0_hi)));
        let m0_3 = vcvtq_f32_s32(vmovl_s16(vget_high_s16(m0_hi)));

        acc0_0 = vmlaq_f32(acc0_0, q0, m0_0);
        acc0_0 = vmlaq_f32(acc0_0, q1, m0_1);
        acc0_1 = vmlaq_f32(acc0_1, q2, m0_2);
        acc0_1 = vmlaq_f32(acc0_1, q3, m0_3);

        let m1_16 = vld1q_s8(mags1_ptr.add(idx));
        let m1_lo = vmovl_s8(vget_low_s8(m1_16));
        let m1_hi = vmovl_s8(vget_high_s8(m1_16));

        let m1_0 = vcvtq_f32_s32(vmovl_s16(vget_low_s16(m1_lo)));
        let m1_1 = vcvtq_f32_s32(vmovl_s16(vget_high_s16(m1_lo)));
        let m1_2 = vcvtq_f32_s32(vmovl_s16(vget_low_s16(m1_hi)));
        let m1_3 = vcvtq_f32_s32(vmovl_s16(vget_high_s16(m1_hi)));

        acc1_0 = vmlaq_f32(acc1_0, q0, m1_0);
        acc1_0 = vmlaq_f32(acc1_0, q1, m1_1);
        acc1_1 = vmlaq_f32(acc1_1, q2, m1_2);
        acc1_1 = vmlaq_f32(acc1_1, q3, m1_3);

        idx += 16;
    }

    let mut dot_sum0 = vaddvq_f32(vaddq_f32(acc0_0, acc0_1));
    let mut dot_sum1 = vaddvq_f32(vaddq_f32(acc1_0, acc1_1));

    while idx < len {
        let q = *query_ptr.add(idx);
        dot_sum0 += q * (*mags0_ptr.add(idx) as f32);
        dot_sum1 += q * (*mags1_ptr.add(idx) as f32);
        idx += 1;
    }

    (dot_sum0, dot_sum1)
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn dot_f32_i8_has_avx2() -> bool {
    static HAS_AVX2: OnceLock<bool> = OnceLock::new();
    *HAS_AVX2.get_or_init(|| std::arch::is_x86_feature_detected!("avx2"))
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn dot_f32_i8_has_avx512() -> bool {
    static HAS_AVX512: OnceLock<bool> = OnceLock::new();
    *HAS_AVX512.get_or_init(|| {
        std::arch::is_x86_feature_detected!("avx512f")
            && std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("avx512vl")
    })
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vl")]
unsafe fn dot_f32_i8_avx512(query: &[f32], signed_mags: &[i8]) -> f32 {
    use std::arch::x86_64::*;

    debug_assert_eq!(query.len(), signed_mags.len());

    let len = query.len();
    let query_ptr = query.as_ptr();
    let mags_ptr = signed_mags.as_ptr();

    let mut acc = _mm512_setzero_ps();
    let mut idx = 0usize;
    while idx + 16 <= len {
        let q = _mm512_loadu_ps(query_ptr.add(idx));

        // Load 16 signed i8 values.
        let m16 = _mm_loadu_si128(mags_ptr.add(idx) as *const __m128i);
        let mi32 = _mm512_cvtepi8_epi32(m16);
        let mf = _mm512_cvtepi32_ps(mi32);

        acc = _mm512_fmadd_ps(q, mf, acc);
        idx += 16;
    }

    #[inline]
    unsafe fn hsum_ps_sse2(v: __m128) -> f32 {
        // Horizontal sum without requiring SSE3.
        let shuf = _mm_shuffle_ps(v, v, 0xB1);
        let sums = _mm_add_ps(v, shuf);
        let shuf2 = _mm_shuffle_ps(sums, sums, 0x4E);
        _mm_cvtss_f32(_mm_add_ss(sums, shuf2))
    }

    // Reduce 16 lanes -> 8 -> 4 -> 1 without spilling to memory.
    let hi = _mm512_extractf32x8_ps(acc, 1);
    let lo = _mm512_castps512_ps256(acc);
    let sum256 = _mm256_add_ps(lo, hi);
    let hi128 = _mm256_extractf128_ps(sum256, 1);
    let lo128 = _mm256_castps256_ps128(sum256);
    let mut dot_sum = hsum_ps_sse2(_mm_add_ps(lo128, hi128));

    while idx < len {
        dot_sum += *query_ptr.add(idx) * (*mags_ptr.add(idx) as f32);
        idx += 1;
    }
    dot_sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw,avx512vl")]
unsafe fn dot_f32_i8_x2_avx512(query: &[f32], mags0: &[i8], mags1: &[i8]) -> (f32, f32) {
    use std::arch::x86_64::*;

    debug_assert_eq!(query.len(), mags0.len());
    debug_assert_eq!(query.len(), mags1.len());

    let len = query.len();
    let query_ptr = query.as_ptr();
    let mags0_ptr = mags0.as_ptr();
    let mags1_ptr = mags1.as_ptr();

    let mut acc0 = _mm512_setzero_ps();
    let mut acc1 = _mm512_setzero_ps();
    let mut idx = 0usize;
    while idx + 16 <= len {
        let q = _mm512_loadu_ps(query_ptr.add(idx));

        let m0 = _mm_loadu_si128(mags0_ptr.add(idx) as *const __m128i);
        let mi0 = _mm512_cvtepi8_epi32(m0);
        let mf0 = _mm512_cvtepi32_ps(mi0);
        acc0 = _mm512_fmadd_ps(q, mf0, acc0);

        let m1 = _mm_loadu_si128(mags1_ptr.add(idx) as *const __m128i);
        let mi1 = _mm512_cvtepi8_epi32(m1);
        let mf1 = _mm512_cvtepi32_ps(mi1);
        acc1 = _mm512_fmadd_ps(q, mf1, acc1);

        idx += 16;
    }

    #[inline]
    unsafe fn hsum_ps_sse2(v: __m128) -> f32 {
        let shuf = _mm_shuffle_ps(v, v, 0xB1);
        let sums = _mm_add_ps(v, shuf);
        let shuf2 = _mm_shuffle_ps(sums, sums, 0x4E);
        _mm_cvtss_f32(_mm_add_ss(sums, shuf2))
    }

    let mut dot_sum0 = {
        let hi = _mm512_extractf32x8_ps(acc0, 1);
        let lo = _mm512_castps512_ps256(acc0);
        let sum256 = _mm256_add_ps(lo, hi);
        let hi128 = _mm256_extractf128_ps(sum256, 1);
        let lo128 = _mm256_castps256_ps128(sum256);
        hsum_ps_sse2(_mm_add_ps(lo128, hi128))
    };

    let mut dot_sum1 = {
        let hi = _mm512_extractf32x8_ps(acc1, 1);
        let lo = _mm512_castps512_ps256(acc1);
        let sum256 = _mm256_add_ps(lo, hi);
        let hi128 = _mm256_extractf128_ps(sum256, 1);
        let lo128 = _mm256_castps256_ps128(sum256);
        hsum_ps_sse2(_mm_add_ps(lo128, hi128))
    };

    while idx < len {
        let q = *query_ptr.add(idx);
        dot_sum0 += q * (*mags0_ptr.add(idx) as f32);
        dot_sum1 += q * (*mags1_ptr.add(idx) as f32);
        idx += 1;
    }

    (dot_sum0, dot_sum1)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn dot_f32_i8_avx2(query: &[f32], signed_mags: &[i8]) -> f32 {
    use std::arch::x86_64::*;

    debug_assert_eq!(query.len(), signed_mags.len());

    let len = query.len();
    let query_ptr = query.as_ptr();
    let mags_ptr = signed_mags.as_ptr();

    let mut acc = _mm256_setzero_ps();
    let mut idx = 0usize;
    while idx + 8 <= len {
        let q = _mm256_loadu_ps(query_ptr.add(idx));

        // Load 8 signed i8 values into the low 64 bits.
        let m8 = _mm_loadl_epi64(mags_ptr.add(idx) as *const __m128i);
        let mi32 = _mm256_cvtepi8_epi32(m8);
        let mf = _mm256_cvtepi32_ps(mi32);

        acc = _mm256_add_ps(acc, _mm256_mul_ps(q, mf));
        idx += 8;
    }

    #[inline]
    unsafe fn hsum_ps_sse2(v: __m128) -> f32 {
        // Horizontal sum without requiring SSE3.
        let shuf = _mm_shuffle_ps(v, v, 0xB1);
        let sums = _mm_add_ps(v, shuf);
        let shuf2 = _mm_shuffle_ps(sums, sums, 0x4E);
        _mm_cvtss_f32(_mm_add_ss(sums, shuf2))
    }

    let hi = _mm256_extractf128_ps(acc, 1);
    let lo = _mm256_castps256_ps128(acc);
    let mut dot_sum = hsum_ps_sse2(_mm_add_ps(lo, hi));

    while idx < len {
        dot_sum += *query_ptr.add(idx) * (*mags_ptr.add(idx) as f32);
        idx += 1;
    }
    dot_sum
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn dot_f32_i8_x2_avx2(query: &[f32], mags0: &[i8], mags1: &[i8]) -> (f32, f32) {
    use std::arch::x86_64::*;

    debug_assert_eq!(query.len(), mags0.len());
    debug_assert_eq!(query.len(), mags1.len());

    let len = query.len();
    let query_ptr = query.as_ptr();
    let mags0_ptr = mags0.as_ptr();
    let mags1_ptr = mags1.as_ptr();

    let mut acc0 = _mm256_setzero_ps();
    let mut acc1 = _mm256_setzero_ps();
    let mut idx = 0usize;
    while idx + 8 <= len {
        let q = _mm256_loadu_ps(query_ptr.add(idx));

        let m0 = _mm_loadl_epi64(mags0_ptr.add(idx) as *const __m128i);
        let mi0 = _mm256_cvtepi8_epi32(m0);
        let mf0 = _mm256_cvtepi32_ps(mi0);
        acc0 = _mm256_add_ps(acc0, _mm256_mul_ps(q, mf0));

        let m1 = _mm_loadl_epi64(mags1_ptr.add(idx) as *const __m128i);
        let mi1 = _mm256_cvtepi8_epi32(m1);
        let mf1 = _mm256_cvtepi32_ps(mi1);
        acc1 = _mm256_add_ps(acc1, _mm256_mul_ps(q, mf1));

        idx += 8;
    }

    #[inline]
    unsafe fn hsum_ps_sse2(v: __m128) -> f32 {
        let shuf = _mm_shuffle_ps(v, v, 0xB1);
        let sums = _mm_add_ps(v, shuf);
        let shuf2 = _mm_shuffle_ps(sums, sums, 0x4E);
        _mm_cvtss_f32(_mm_add_ss(sums, shuf2))
    }

    let mut dot_sum0 = {
        let hi = _mm256_extractf128_ps(acc0, 1);
        let lo = _mm256_castps256_ps128(acc0);
        hsum_ps_sse2(_mm_add_ps(lo, hi))
    };

    let mut dot_sum1 = {
        let hi = _mm256_extractf128_ps(acc1, 1);
        let lo = _mm256_castps256_ps128(acc1);
        hsum_ps_sse2(_mm_add_ps(lo, hi))
    };

    while idx < len {
        let q = *query_ptr.add(idx);
        dot_sum0 += q * (*mags0_ptr.add(idx) as f32);
        dot_sum1 += q * (*mags1_ptr.add(idx) as f32);
        idx += 1;
    }

    (dot_sum0, dot_sum1)
}

#[inline]
fn write_binary_bit(dst: &mut [u8], idx: usize, value: bool) {
    let byte = idx / 8;
    let shift = idx % 8;
    let mask = 1u8 << shift;
    if value {
        dst[byte] |= mask;
    } else {
        dst[byte] &= !mask;
    }
}

#[inline]
fn write_ex_code(dst: &mut [u8], idx: usize, value: u8) {
    debug_assert!(value <= EX_CODE_MAX);
    let bit_offset = idx * EX_BITS;
    let byte = bit_offset / 8;
    let shift = bit_offset % 8;

    let encoded = (value as u16) << shift;
    dst[byte] |= (encoded & 0xFF) as u8;
    if shift > 2 {
        if let Some(next) = dst.get_mut(byte + 1) {
            *next |= (encoded >> 8) as u8;
        }
    }
}

#[cfg(test)]
mod tests {
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use super::*;

    #[inline]
    fn read_binary_bit(src: &[u8], idx: usize) -> bool {
        let byte = idx / 8;
        let shift = idx % 8;
        ((src[byte] >> shift) & 1) == 1
    }

    #[inline]
    fn read_ex_code(src: &[u8], idx: usize) -> u8 {
        let bit_offset = idx * EX_BITS;
        let byte = bit_offset / 8;
        let shift = bit_offset % 8;

        let lo = src[byte] as u16;
        let hi = src.get(byte + 1).copied().unwrap_or(0) as u16;
        let combined = lo | (hi << 8);
        ((combined >> shift) & (EX_CODE_MAX as u16)) as u8
    }

    #[test]
    fn test_leaf_value_rabitq_signed_mags_decode_matches_reference() {
        let mut rng = StdRng::seed_from_u64(0x5eed);
        for dims in [1usize, 2, 3, 7, 8, 9, 63, 64, 65, 127, 128, 129, 768] {
            let data = (0..dims)
                .map(|_| rng.gen_range(-1.0f32..1.0))
                .collect::<Vec<_>>();
            let encoded = encode_leaf_value_rabitq(VectorRef::from_f32(&data));
            let leaf = decode_leaf_value_rabitq(&encoded, dims).unwrap();

            let mut decoded = Vec::with_capacity(dims);
            extend_leaf_signed_mags(&mut decoded, dims, leaf.binary_code, leaf.ex_code);
            for idx in 0..dims {
                let sign_ref = read_binary_bit(leaf.binary_code, idx);
                let mag_ref = read_ex_code(leaf.ex_code, idx);
                let signed_ref = if sign_ref {
                    mag_ref as i8
                } else {
                    -(mag_ref as i8)
                };
                assert_eq!(decoded[idx], signed_ref, "dims={dims}, idx={idx}");
            }
        }
    }

    #[test]
    fn test_leaf_value_rabitq_encode_decode_round_trip() {
        let data = vec![0.1f32, -0.3, 1.5, 0.0, -2.0, 3.25, -4.5, 5.75, -6.0];
        let encoded = encode_leaf_value_rabitq(VectorRef::from_f32(&data));
        let decoded = decode_leaf_value_rabitq(&encoded, data.len()).unwrap();

        assert_eq!(decoded.binary_code.len(), binary_code_len(data.len()));
        assert_eq!(decoded.ex_code.len(), ex_code_len(data.len()));
        assert!(decoded.rough_bias.is_finite());
        assert!(decoded.rough_error.is_finite());
        assert!(decoded.vl.is_finite());
    }

    #[test]
    fn test_dot_f32_i8_matches_scalar() {
        let dims = 768;
        let mut rng = StdRng::seed_from_u64(0x1ced_c0de);
        let query = (0..dims)
            .map(|_| rng.gen_range(-1.0f32..1.0))
            .collect::<Vec<_>>();
        let signed_mags = (0..dims)
            .map(|_| rng.gen_range(-63i8..=63i8))
            .collect::<Vec<_>>();

        let scalar = dot_f32_i8_scalar(&query, &signed_mags);
        let dot = dot_f32_i8(&query, &signed_mags);

        let tol = 1e-3f32 * scalar.abs().max(1.0);
        assert!(
            (scalar - dot).abs() <= tol,
            "scalar={}, dot={}, tol={}",
            scalar,
            dot,
            tol
        );

        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx512f")
            && std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("avx512vl")
        {
            // Safety: guarded by `is_x86_feature_detected!("avx512*")`.
            let avx512 = unsafe { dot_f32_i8_avx512(&query, &signed_mags) };
            assert!(
                (scalar - avx512).abs() <= tol,
                "scalar={}, avx512={}, tol={}",
                scalar,
                avx512,
                tol
            );
        }

        #[cfg(target_arch = "x86_64")]
        if std::arch::is_x86_feature_detected!("avx2") {
            // Safety: guarded by `is_x86_feature_detected!("avx2")`.
            let avx2 = unsafe { dot_f32_i8_avx2(&query, &signed_mags) };
            assert!(
                (scalar - avx2).abs() <= tol,
                "scalar={}, avx2={}, tol={}",
                scalar,
                avx2,
                tol
            );
        }
    }

    #[test]
    fn test_dot_f32_i8_x2_matches_scalar() {
        let dims = 768;
        let mut rng = StdRng::seed_from_u64(0x1ced_cafe);
        let query = (0..dims)
            .map(|_| rng.gen_range(-1.0f32..1.0))
            .collect::<Vec<_>>();
        let mags0 = (0..dims)
            .map(|_| rng.gen_range(-63i8..=63i8))
            .collect::<Vec<_>>();
        let mags1 = (0..dims)
            .map(|_| rng.gen_range(-63i8..=63i8))
            .collect::<Vec<_>>();

        let (dot0, dot1) = dot_f32_i8_x2(&query, &mags0, &mags1);
        let scalar0 = dot_f32_i8_scalar(&query, &mags0);
        let scalar1 = dot_f32_i8_scalar(&query, &mags1);

        let tol0 = 1e-3f32 * scalar0.abs().max(1.0);
        let tol1 = 1e-3f32 * scalar1.abs().max(1.0);
        assert!(
            (scalar0 - dot0).abs() <= tol0,
            "scalar0={}, dot0={}, tol0={}",
            scalar0,
            dot0,
            tol0
        );
        assert!(
            (scalar1 - dot1).abs() <= tol1,
            "scalar1={}, dot1={}, tol1={}",
            scalar1,
            dot1,
            tol1
        );
    }

    #[test]
    fn test_leaf_value_rabitq_bound_covers_exact_distance() {
        let dims = 64;
        let mut rng = StdRng::seed_from_u64(0xdecafbad);

        for metric in [
            DistanceMetric::L2Squared,
            DistanceMetric::InnerProduct,
            DistanceMetric::Cosine,
        ] {
            let mut query = (0..dims)
                .map(|_| rng.gen_range(-1.0f32..1.0))
                .collect::<Vec<_>>();
            let mut data = (0..dims)
                .map(|_| rng.gen_range(-1.0f32..1.0))
                .collect::<Vec<_>>();
            if metric == DistanceMetric::Cosine {
                crate::vector::normalize_in_place(&mut query);
                crate::vector::normalize_in_place(&mut data);
            }

            let encoded = encode_leaf_value_rabitq(VectorRef::from_f32(&data));
            let leaf = decode_leaf_value_rabitq(&encoded, dims).unwrap();
            let mut signed_mags = Vec::with_capacity(dims);
            extend_leaf_signed_mags(&mut signed_mags, dims, leaf.binary_code, leaf.ex_code);
            let decoded = LeafValueRabitqDecodedRef {
                vl: leaf.vl,
                rough_bias: leaf.rough_bias,
                rough_error: leaf.rough_error,
                signed_mags: &signed_mags,
            };
            let ctx = RabitqQueryContext::new(metric, VectorRef::from_f32(&query));
            let (dist_hat, bound) = estimate_distance_and_bound(&ctx, &decoded);

            let dist_exact = crate::vector::measure_distance(
                metric,
                VectorRef::from_f32(&query),
                VectorRef::from_f32(&data),
            );
            assert!(
                (dist_exact - dist_hat).abs() <= bound + 1e-6,
                "metric={:?}, exact={}, hat={}, bound={}",
                metric,
                dist_exact,
                dist_hat,
                bound
            );
        }
    }

    #[test]
    fn test_leaf_value_rabitq_metadata_matches_best_reconstruction_for_codes() {
        let data = [0.23f32, -0.51, 0.77, -0.12, 0.44];
        let encoded = encode_leaf_value_rabitq(VectorRef::from_f32(&data));
        let leaf = decode_leaf_value_rabitq(&encoded, data.len()).unwrap();

        let mut signed_mags = Vec::with_capacity(data.len());
        extend_leaf_signed_mags(&mut signed_mags, data.len(), leaf.binary_code, leaf.ex_code);

        let (dot_vq, norm2_q, norm2_v) = data.iter().zip(signed_mags.iter()).fold(
            (0.0f64, 0.0f64, 0.0f64),
            |(dot_vq, norm2_q, norm2_v), (&v, &q)| {
                let v = v as f64;
                let q = q as f64;
                (dot_vq + v * q, norm2_q + q * q, norm2_v + v * v)
            },
        );
        let expected_vl = (dot_vq / norm2_q) as f32;
        let expected_bias = (expected_vl as f64) * dot_vq;
        let expected_error_sq =
            (norm2_v - 2.0 * (expected_vl as f64) * dot_vq + expected_bias).max(0.0);
        let expected_error = expected_error_sq.sqrt() as f32;

        assert!(
            (leaf.vl - expected_vl).abs() <= 1e-7,
            "vl={}, expected_vl={expected_vl}",
            leaf.vl
        );
        assert!(
            (leaf.rough_bias - expected_bias as f32).abs() <= 1e-6,
            "rough_bias={}, expected_bias={expected_bias}",
            leaf.rough_bias
        );
        assert!(
            (leaf.rough_error - expected_error).abs() <= 1e-6,
            "rough_error={}, expected_error={expected_error}",
            leaf.rough_error
        );
    }

    #[test]
    fn test_leaf_value_rabitq_encode_handles_non_finite_values() {
        for data in [
            vec![f32::NAN, f32::INFINITY, -f32::INFINITY],
            vec![1.25, f32::NAN, -2.0, 3.0, f32::INFINITY, 0.0],
        ] {
            let encoded = encode_leaf_value_rabitq(VectorRef::from_f32(&data));
            let decoded = decode_leaf_value_rabitq(&encoded, data.len()).unwrap();

            assert!(decoded.rough_bias.is_finite());
            assert!(decoded.rough_error.is_finite());
            assert!(decoded.vl.is_finite());
            for metric in [
                DistanceMetric::InnerProduct,
                DistanceMetric::Cosine,
                DistanceMetric::L2Squared,
            ] {
                let query = vec![1.0f32; data.len()];
                let ctx = RabitqQueryContext::new(metric, VectorRef::from_f32(&query));
                let mut signed_mags = Vec::with_capacity(data.len());
                extend_leaf_signed_mags(
                    &mut signed_mags,
                    data.len(),
                    decoded.binary_code,
                    decoded.ex_code,
                );
                let decoded = LeafValueRabitqDecodedRef {
                    vl: decoded.vl,
                    rough_bias: decoded.rough_bias,
                    rough_error: decoded.rough_error,
                    signed_mags: &signed_mags,
                };
                let (dist_hat, bound) = estimate_distance_and_bound(&ctx, &decoded);
                assert!(
                    !dist_hat.is_nan(),
                    "metric={:?}, dist_hat={}",
                    metric,
                    dist_hat
                );
                assert!(!bound.is_nan(), "metric={:?}, bound={}", metric, bound);
                assert!(bound >= 0.0, "metric={:?}, bound={}", metric, bound);
            }
        }
    }
}
