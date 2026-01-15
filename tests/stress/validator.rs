// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! After crash recovery, verifies that all keys in RefStore exist in TiKV
//! with matching values. Keys found in pending files are skipped.

use std::path::Path;

use anyhow::{bail, Result};

use crate::{cluster::StressCluster, pending::load_pending_keys, refstore::RefStore};

/// Result of data verification.
pub struct ValidationResult {
    /// Number of keys checked.
    pub checked: usize,
    /// Number of keys skipped (in pending).
    pub skipped: usize,
    /// Key mismatches found.
    pub mismatches: Vec<KeyMismatch>,
}

/// A key mismatch between RefStore and TiKV.
pub struct KeyMismatch {
    pub key: Vec<u8>,
    pub expected: Option<Vec<u8>>,
    pub actual: Option<Vec<u8>>,
}

/// Verify RefStore state matches TiKV state.
///
/// For each key in RefStore (excluding pending keys):
/// - Key must exist in TiKV
/// - Value must match
pub fn verify_data(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
) -> Result<ValidationResult> {
    let pending_keys = load_pending_keys(pending_dir);

    let mut checked = 0;
    let mut skipped = 0;
    let mut mismatches = Vec::new();

    for (key, expected_value) in refstore.iter() {
        if pending_keys.contains(&key) {
            skipped += 1;
            continue;
        }

        let actual = cluster.get(&key)?;
        match actual {
            Some(actual_value) if actual_value == expected_value => {
                // Match
            }
            Some(actual_value) => {
                mismatches.push(KeyMismatch {
                    key: key.clone(),
                    expected: Some(expected_value.clone()),
                    actual: Some(actual_value),
                });
            }
            None => {
                mismatches.push(KeyMismatch {
                    key: key.clone(),
                    expected: Some(expected_value.clone()),
                    actual: None,
                });
            }
        }
        checked += 1;
    }

    if !mismatches.is_empty() {
        let first = &mismatches[0];
        error!(
            "VERIFICATION MISMATCH DETECTED";
            "key" => ?String::from_utf8_lossy(&first.key),
            "refstore_has_key" => first.expected.is_some(),
            "refstore_value_len" => ?first.expected.as_ref().map(|v| v.len()),
            "cluster_has_key" => first.actual.is_some(),
            "cluster_value_len" => ?first.actual.as_ref().map(|v| v.len()),
            "total_mismatches" => mismatches.len(),
            "interpretation" => "refstore expects key but cluster doesn't have it - looks like data loss"
        );
        bail!(
            "Verification failed: {} mismatches. First: key={:?}, expected_len={:?}, actual_len={:?}",
            mismatches.len(),
            String::from_utf8_lossy(&first.key),
            first.expected.as_ref().map(|v| v.len()),
            first.actual.as_ref().map(|v| v.len())
        );
    }

    Ok(ValidationResult {
        checked,
        skipped,
        mismatches,
    })
}
