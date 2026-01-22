// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Deterministic value generation for stress tests.
//!
//! Based on RocksDB's db_stress GenerateValue pattern. Values are generated
//! deterministically from a `value_base` (u32), allowing:
//! - Reproducible value generation from the same value_base
//! - Value integrity verification (detect corruption)
//! - Extraction of value_base from stored values
//!
//! ## Value Format
//!
//! ```text
//! +----------------+------------------+
//! | value_base (4B)| payload (N-4 B)  |
//! +----------------+------------------+
//!       ^                  ^
//!       |                  |
//!    little-endian    value_base ^ byte_index
//! ```
//!
//! The first 4 bytes store value_base (little-endian). Remaining bytes are
//! generated as `(value_base ^ byte_index) as u8`, making the entire value
//! deterministic and verifiable.

/// Minimum value size (must hold at least value_base).
pub const MIN_VALUE_SIZE: usize = 4;

/// Maximum factor for value size calculation (RocksDB uses 3).
const VALUE_SIZE_MAX_FACTOR: u32 = 3;

/// Generate a deterministic value from value_base.
///
/// Value size is determined by `value_base` and `value_size_mult`:
/// `size = ((value_base % VALUE_SIZE_MAX_FACTOR) + 1) * value_size_mult`
///
/// This follows RocksDB's GenerateValue formula.
///
/// # Arguments
/// * `value_base` - The seed for value generation (also embedded in value)
/// * `value_size_mult` - Multiplier for value size calculation
///
/// # Returns
/// A deterministic value that can be verified with `verify_value()`.
pub fn generate_value(value_base: u32, value_size_mult: usize) -> Vec<u8> {
    let size = calculate_value_size(value_base, value_size_mult);
    generate_value_with_size(value_base, size)
}

/// Generate a deterministic value with explicit size.
///
/// Use this when you need a specific size (e.g., within a min/max range).
/// The value_base is still embedded and can be verified.
///
/// # Panics
/// Panics if `size < MIN_VALUE_SIZE`.
pub fn generate_value_with_size(value_base: u32, size: usize) -> Vec<u8> {
    assert!(
        size >= MIN_VALUE_SIZE,
        "value size must be at least {} bytes",
        MIN_VALUE_SIZE
    );

    let mut value = vec![0u8; size];

    // Store value_base in first 4 bytes (little-endian)
    value[..4].copy_from_slice(&value_base.to_le_bytes());

    // Fill remaining bytes with deterministic pattern: value_base ^ index
    for i in 4..size {
        value[i] = (value_base ^ (i as u32)) as u8;
    }

    value
}

/// Calculate the value size for a given value_base.
///
/// Formula: `((value_base % VALUE_SIZE_MAX_FACTOR) + 1) * value_size_mult`
///
/// This ensures the size is deterministic and in range
/// `[value_size_mult, VALUE_SIZE_MAX_FACTOR * value_size_mult]`.
#[inline]
pub fn calculate_value_size(value_base: u32, value_size_mult: usize) -> usize {
    let factor = (value_base % VALUE_SIZE_MAX_FACTOR) + 1;
    let size = (factor as usize) * value_size_mult;
    size.max(MIN_VALUE_SIZE)
}

/// Extract value_base from a value.
///
/// Returns `None` if the value is too short (< 4 bytes).
pub fn get_value_base(value: &[u8]) -> Option<u32> {
    if value.len() < MIN_VALUE_SIZE {
        return None;
    }
    Some(u32::from_le_bytes([value[0], value[1], value[2], value[3]]))
}

/// Verify that a value matches its embedded value_base.
///
/// Checks that all bytes after the first 4 match the expected pattern
/// `(value_base ^ byte_index) as u8`.
///
/// Returns `false` if:
/// - Value is too short (< 4 bytes)
/// - Any byte doesn't match the expected pattern
pub fn verify_value(value: &[u8]) -> bool {
    let value_base = match get_value_base(value) {
        Some(vb) => vb,
        None => return false,
    };

    for i in 4..value.len() {
        let expected = (value_base ^ (i as u32)) as u8;
        if value[i] != expected {
            return false;
        }
    }

    true
}

/// Verify value and return details on failure.
///
/// Returns `Ok(value_base)` if verification passes, or `Err` with details
/// about the first mismatched byte.
pub fn verify_value_detailed(value: &[u8]) -> Result<u32, ValueVerifyError> {
    if value.len() < MIN_VALUE_SIZE {
        return Err(ValueVerifyError::TooShort {
            len: value.len(),
            min: MIN_VALUE_SIZE,
        });
    }

    let value_base = u32::from_le_bytes([value[0], value[1], value[2], value[3]]);

    for i in 4..value.len() {
        let expected = (value_base ^ (i as u32)) as u8;
        if value[i] != expected {
            return Err(ValueVerifyError::Mismatch {
                value_base,
                offset: i,
                expected,
                actual: value[i],
            });
        }
    }

    Ok(value_base)
}

/// Error details for value verification failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ValueVerifyError {
    /// Value is too short to contain value_base.
    TooShort { len: usize, min: usize },
    /// A byte doesn't match the expected pattern.
    Mismatch {
        value_base: u32,
        offset: usize,
        expected: u8,
        actual: u8,
    },
}

impl std::fmt::Display for ValueVerifyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooShort { len, min } => {
                write!(f, "value too short: {} bytes (min {})", len, min)
            }
            Self::Mismatch {
                value_base,
                offset,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "value mismatch at offset {}: expected 0x{:02x}, got 0x{:02x} (value_base={})",
                    offset, expected, actual, value_base
                )
            }
        }
    }
}

impl std::error::Error for ValueVerifyError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_and_verify() {
        for value_base in [0, 1, 100, 1000, u32::MAX] {
            let value = generate_value(value_base, 32);
            assert!(verify_value(&value), "value_base={}", value_base);
            assert_eq!(get_value_base(&value), Some(value_base));
        }
    }

    #[test]
    fn test_generate_with_size() {
        let value = generate_value_with_size(12345, 100);
        assert_eq!(value.len(), 100);
        assert!(verify_value(&value));
        assert_eq!(get_value_base(&value), Some(12345));
    }

    #[test]
    fn test_deterministic() {
        let v1 = generate_value(42, 64);
        let v2 = generate_value(42, 64);
        assert_eq!(v1, v2);

        let v3 = generate_value(43, 64);
        assert_ne!(v1, v3);
    }

    #[test]
    fn test_value_size_calculation() {
        // value_base % 3 + 1 = factor, factor * mult = size
        assert_eq!(calculate_value_size(0, 32), 32); // (0%3+1)*32 = 32
        assert_eq!(calculate_value_size(1, 32), 64); // (1%3+1)*32 = 64
        assert_eq!(calculate_value_size(2, 32), 96); // (2%3+1)*32 = 96
        assert_eq!(calculate_value_size(3, 32), 32); // (3%3+1)*32 = 32
    }

    #[test]
    fn test_verify_corrupted() {
        let mut value = generate_value(12345, 32);
        assert!(verify_value(&value));

        // Corrupt a byte
        value[10] ^= 0xff;
        assert!(!verify_value(&value));

        // Detailed error
        let err = verify_value_detailed(&value).unwrap_err();
        match err {
            ValueVerifyError::Mismatch { offset: 10, .. } => {}
            _ => panic!("unexpected error: {:?}", err),
        }
    }

    #[test]
    fn test_too_short() {
        assert!(!verify_value(&[]));
        assert!(!verify_value(&[1, 2, 3]));
        assert!(verify_value(&[0, 0, 0, 0])); // minimum valid
    }

    #[test]
    fn test_min_size_enforcement() {
        // Even with small mult, size is at least MIN_VALUE_SIZE
        let size = calculate_value_size(0, 1);
        assert!(size >= MIN_VALUE_SIZE);
    }
}
