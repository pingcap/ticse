// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! After crash recovery, verifies that all keys in RefStore exist in TiKV
//! with matching values. Keys found in pending files are skipped.

use std::{path::Path, thread, time::Duration};

use anyhow::{bail, Result};
use kvproto::kvrpcpb;
use test_cloud_server::{
    client::{ClusterClient, Error as ClientError},
    txn::lock_resolver::{LockResolver, ResolveLocksOptions},
};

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
    /// Number of keys skipped due to locks.
    pub locked_skipped: usize,
    /// Key mismatches found.
    pub mismatches: Vec<KeyMismatch>,
}

pub struct ValidationOptions {
    pub allow_locked_skips: bool,
}

/// A key mismatch between RefStore and TiKV.
pub struct KeyMismatch {
    pub key: Vec<u8>,
    pub expected: Option<Vec<u8>>,
    pub actual: Option<Vec<u8>>,
}

const LOCK_RESOLVE_RETRIES: usize = 3;
const LOCK_MAX_SLEEP: Duration = Duration::from_millis(500);
const LOCK_SKIP_LOG_LIMIT: usize = 5;

enum ReadOutcome {
    Value(Option<Vec<u8>>),
    SkippedLocked,
}

/// Resolves leftover locks from crash/whitebox runs before validation reads.
struct LockAwareReader {
    client: ClusterClient,
    resolver: LockResolver,
    allow_locked_skips: bool,
    locked_skipped: usize,
}

impl LockAwareReader {
    fn new(cluster: &StressCluster, allow_locked_skips: bool) -> Result<Self> {
        Ok(Self {
            client: cluster.new_client()?,
            resolver: cluster.new_lock_resolver()?,
            allow_locked_skips,
            locked_skipped: 0,
        })
    }

    fn read(&mut self, key: &[u8]) -> Result<ReadOutcome> {
        if !self.allow_locked_skips {
            // Keep strict modes fail-fast and avoid mutating cluster state.
            return self.read_strict(key);
        }
        self.read_with_lock_resolution(key)
    }

    fn read_strict(&mut self, key: &[u8]) -> Result<ReadOutcome> {
        let ts = self.client.get_ts().into_inner();
        match self.client.kv_get(key, ts) {
            Ok(value) => Ok(ReadOutcome::Value(value)),
            Err(ClientError::KeyError(mut key_err)) if key_err.has_locked() => {
                let lock = key_err.take_locked();
                self.fail_locked(key, lock)
            }
            Err(err) => Err(err.into()),
        }
    }

    fn read_with_lock_resolution(&mut self, key: &[u8]) -> Result<ReadOutcome> {
        for attempt in 0..=LOCK_RESOLVE_RETRIES {
            let ts = self.client.get_ts().into_inner();
            match self.client.kv_get(key, ts) {
                Ok(value) => return Ok(ReadOutcome::Value(value)),
                Err(ClientError::KeyError(mut key_err)) if key_err.has_locked() => {
                    let lock = key_err.take_locked();
                    if attempt >= LOCK_RESOLVE_RETRIES {
                        return self.skip_locked(key, lock);
                    }
                    self.resolve_lock(ts, lock)?;
                }
                Err(err) => return Err(err.into()),
            }
        }
        bail!("lock resolution retries exhausted");
    }

    fn resolve_lock(&mut self, caller_start_ts: u64, lock: kvrpcpb::LockInfo) -> Result<()> {
        let result = self.resolver.resolve_locks(ResolveLocksOptions {
            caller_start_ts,
            locks: vec![lock],
        })?;
        let wait_ms = result.until_expire_ms();
        if wait_ms > 0 {
            thread::sleep(Duration::from_millis(wait_ms).min(LOCK_MAX_SLEEP));
        }
        Ok(())
    }

    fn skip_locked(&mut self, key: &[u8], lock: kvrpcpb::LockInfo) -> Result<ReadOutcome> {
        self.locked_skipped += 1;
        if self.locked_skipped <= LOCK_SKIP_LOG_LIMIT {
            warn!(
                "Skipping locked key during validation";
                "key" => ?String::from_utf8_lossy(key),
                "lock_ts" => lock.lock_version,
                "lock_ttl" => lock.lock_ttl
            );
        }
        Ok(ReadOutcome::SkippedLocked)
    }

    fn fail_locked(&self, key: &[u8], lock: kvrpcpb::LockInfo) -> Result<ReadOutcome> {
        warn!(
            "Key locked during validation";
            "key" => ?String::from_utf8_lossy(key),
            "lock_ts" => lock.lock_version,
            "lock_ttl" => lock.lock_ttl
        );
        bail!("key locked during validation");
    }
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
    options: &ValidationOptions,
) -> Result<ValidationResult> {
    let pending_keys = load_pending_keys(pending_dir);
    let mut reader = LockAwareReader::new(cluster, options.allow_locked_skips)?;

    let mut checked = 0;
    let mut skipped = 0;
    let mut mismatches = Vec::new();

    for (key, expected_value) in refstore.iter() {
        if pending_keys.contains(&key) {
            skipped += 1;
            continue;
        }

        match reader.read(&key)? {
            ReadOutcome::Value(actual) => {
                match actual {
                    Some(actual_value) if actual_value == expected_value => {
                        // Match
                    }
                    Some(actual_value) => {
                        push_mismatch(&mut mismatches, &key, &expected_value, Some(actual_value))
                    }
                    None => push_mismatch(&mut mismatches, &key, &expected_value, None),
                }
                checked += 1;
            }
            ReadOutcome::SkippedLocked => {
                continue;
            }
        }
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
        locked_skipped: reader.locked_skipped,
        mismatches,
    })
}

fn push_mismatch(
    mismatches: &mut Vec<KeyMismatch>,
    key: &[u8],
    expected: &[u8],
    actual: Option<Vec<u8>>,
) {
    mismatches.push(KeyMismatch {
        key: key.to_vec(),
        expected: Some(expected.to_vec()),
        actual,
    });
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
    options: &ValidationOptions,
) -> Result<()> {
    // Kind 1: Test Oracle Verification
    info!("Running Test Oracle verification...");
    let oracle_result = verify_data(refstore, cluster, pending_dir, options)?;
    if oracle_result.locked_skipped > 0 {
        warn!(
            "Validation skipped locked keys";
            "locked_skipped" => oracle_result.locked_skipped,
            "allow_locked_skips" => options.allow_locked_skips
        );
    }
    info!(
        "Test Oracle verification passed";
        "checked" => oracle_result.checked,
        "skipped" => oracle_result.skipped,
        "locked_skipped" => oracle_result.locked_skipped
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
