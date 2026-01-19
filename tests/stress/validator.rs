// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! After crash recovery, verifies that all keys in RefStore exist in TiKV
//! with matching values. Keys found in pending files are skipped.

use std::path::Path;

use anyhow::{bail, Result};

use crate::{
    cluster::StressCluster, log_validator, pending::load_pending_keys, refstore::RefStore,
    state_validator,
};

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

/// Run all 3 kinds of validation after crash recovery.
///
/// 1. Test Oracle Verification - verify RefStore vs TiKV consistency
/// 2. State Validation - check internal state consistency (currently: LSM tree
///    invariants)
/// 3. Log Validation - scan ERROR/WARN logs with allowlist filtering
pub fn validate_all(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
    log_allowlist_path: Option<&Path>,
) -> Result<()> {
    // Kind 1: Test Oracle Verification
    info!("Running Test Oracle verification...");
    let oracle_result = verify_data(refstore, cluster, pending_dir)?;
    info!(
        "Test Oracle verification passed";
        "checked" => oracle_result.checked,
        "skipped" => oracle_result.skipped
    );

    // Kind 2: State Validation
    info!("Running State validation (LSM structure)...");
    let lsm_result = state_validator::validate_lsm_structure(cluster)?;
    info!(
        "State validation passed";
        "shards_checked" => lsm_result.shards_checked,
        "lsm_checks" => lsm_result.checks_passed,
        "sst_files_checked" => lsm_result.sst_files_checked,
        "metadata_checks" => lsm_result.metadata_checks_passed
    );

    // Kind 3: Log Validation
    info!("Running Log validation...");
    let log_result = log_validator::validate_logs(cluster, log_allowlist_path)?;
    info!(
        "Log validation passed";
        "total_lines" => log_result.total_lines,
        "errors_found" => log_result.errors_found,
        "warnings_found" => log_result.warnings_found,
        "allowlisted" => log_result.allowlisted
    );

    Ok(())
}
