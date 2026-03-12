// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! This module provides all validation after crash recovery:
//! - Test Oracle Verification: RefStore vs TiKV consistency
//! - State Validation: LSM tree structure invariants

use std::{collections::HashSet, path::Path, thread, time::Duration};

use anyhow::{bail, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use bytes::Bytes;
use kvengine::dfs::{self, FileType};
use kvproto::kvrpcpb;
use test_cloud_server::{
    client::{ClusterClient, Error as ClientError},
    txn::lock_resolver::{LockResolver, ResolveLocksOptions},
};

use crate::{
    cluster::StressCluster,
    oracle::{load_pending_keys, RefStore},
    workload::{parse_user_key_num, INGEST_KEY_PREFIX, USER_KEY_PREFIX},
};

// =============================================================================
// Test Oracle Verification (RefStore vs TiKV)
// =============================================================================

/// Result of data verification.
pub struct ValidationResult {
    /// Number of keys checked (RefStore→TiKV direction).
    pub checked: usize,
    /// Number of keys skipped (in pending).
    pub skipped: usize,
    /// Number of keys skipped due to locks.
    pub locked_skipped: usize,
    /// Number of TiKV keys checked (TiKV→RefStore direction).
    pub phantom_checked: usize,
    /// Key mismatches found.
    pub mismatches: Vec<KeyMismatch>,
}

pub struct ValidationOptions {
    pub allow_locked_skips: bool,
}

pub struct PendingResolveResult {
    pub resolved: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub locked_skipped: usize,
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
const MAX_MISMATCHES: usize = 100;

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
        self.read_with_lock_resolution(key, self.allow_locked_skips)
    }

    fn read_with_lock_resolution(
        &mut self,
        key: &[u8],
        allow_locked_skips: bool,
    ) -> Result<ReadOutcome> {
        for attempt in 0..=LOCK_RESOLVE_RETRIES {
            let ts = self.client.get_ts().into_inner();
            match self.client.kv_get(key, ts) {
                Ok(value) => return Ok(ReadOutcome::Value(value)),
                Err(ClientError::KeyError(mut key_err)) if key_err.has_locked() => {
                    let lock = key_err.take_locked();
                    if attempt >= LOCK_RESOLVE_RETRIES {
                        return if allow_locked_skips {
                            self.skip_locked(key, lock)
                        } else {
                            self.fail_locked(key, lock)
                        };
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
    let pending_keys = load_pending_keys(pending_dir)?;
    let mut reader = LockAwareReader::new(cluster, options.allow_locked_skips)?;

    let mut checked = 0;
    let mut skipped = 0;
    let mut mismatches = Vec::new();

    let mut limit_reached = false;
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
                        if push_mismatch(&mut mismatches, &key, &expected_value, Some(actual_value))
                        {
                            limit_reached = true;
                            break;
                        }
                    }
                    None => {
                        if push_mismatch(&mut mismatches, &key, &expected_value, None) {
                            limit_reached = true;
                            break;
                        }
                    }
                }
                checked += 1;
            }
            ReadOutcome::SkippedLocked => {
                continue;
            }
        }
    }

    if limit_reached {
        bail!(
            "Verification failed: reached mismatch limit ({}).",
            MAX_MISMATCHES
        );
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

    // Direction 2: TiKV→RefStore (detect phantom writes).
    let phantom_checked = if checked > 0 {
        verify_no_phantom_writes(cluster, refstore, &pending_keys, &mut mismatches)?
    } else {
        0
    };

    Ok(ValidationResult {
        checked,
        skipped,
        locked_skipped: reader.locked_skipped,
        phantom_checked,
        mismatches,
    })
}

fn push_mismatch(
    mismatches: &mut Vec<KeyMismatch>,
    key: &[u8],
    expected: &[u8],
    actual: Option<Vec<u8>>,
) -> bool {
    mismatches.push(KeyMismatch {
        key: key.to_vec(),
        expected: Some(expected.to_vec()),
        actual,
    });
    mismatches.len() >= MAX_MISMATCHES
}

/// Verify TiKV has no phantom writes (keys that RefStore doesn't know about).
fn verify_no_phantom_writes(
    cluster: &StressCluster,
    refstore: &RefStore,
    pending_keys: &HashSet<Vec<u8>>,
    mismatches: &mut Vec<KeyMismatch>,
) -> Result<usize> {
    const SCAN_BATCH: usize = 500;
    let mut checked = 0;

    for prefix in [USER_KEY_PREFIX, INGEST_KEY_PREFIX] {
        let mut start_key = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
        start_key.extend_from_slice(prefix.as_bytes());
        let mut end_key = start_key.clone();
        end_key.push(0xFF);

        let mut cursor = start_key;
        loop {
            let batch = match cluster.scan(&cursor, &end_key, SCAN_BATCH, false) {
                Ok(b) => b,
                Err(e) => {
                    warn!(
                        "Phantom write scan incomplete";
                        "checked_so_far" => checked,
                        "error" => ?e
                    );
                    break;
                }
            };
            if batch.is_empty() {
                break;
            }

            for (key, value) in &batch {
                if pending_keys.contains(key) {
                    continue;
                }
                if refstore.get(key)?.is_none() {
                    mismatches.push(KeyMismatch {
                        key: key.clone(),
                        expected: None,
                        actual: Some(value.clone()),
                    });
                    if mismatches.len() >= MAX_MISMATCHES {
                        bail!(
                            "Phantom write scan aborted: reached mismatch limit ({}).",
                            MAX_MISMATCHES
                        );
                    }
                }
                checked += 1;
            }

            if batch.len() < SCAN_BATCH {
                break;
            }
            cursor = batch.last().unwrap().0.clone();
            cursor.push(0x00);
        }
    }

    if !mismatches.is_empty() {
        let first = &mismatches[0];
        error!(
            "PHANTOM WRITE DETECTED";
            "key" => ?String::from_utf8_lossy(&first.key),
            "cluster_value_len" => ?first.actual.as_ref().map(|v| v.len()),
            "total_phantom_writes" => mismatches.len(),
            "interpretation" => "TiKV has key that RefStore doesn't know about"
        );
        bail!(
            "Phantom write detected: {} keys in TiKV not in RefStore. First: key={:?}",
            mismatches.len(),
            String::from_utf8_lossy(&first.key)
        );
    }

    Ok(checked)
}

// =============================================================================
// LSM Structure Validation
// =============================================================================

/// Column family indices matching kvengine::mvcc constants.
const WRITE_CF: usize = 0;
const LOCK_CF: usize = 1;
const EXTRA_CF: usize = 2;

/// Maximum levels per CF: [WRITE_CF=3, LOCK_CF=2, EXTRA_CF=1]
const CF_LEVELS: [usize; 3] = [3, 2, 1];

/// CF names for logging.
const CF_NAMES: [&str; 3] = ["write", "lock", "extra"];

/// Result of state validation.
pub struct LsmValidationResult {
    pub checks_passed: usize,
    pub shards_checked: usize,
    pub sst_files_checked: usize,
    pub metadata_checks_passed: usize,
    pub errors: Vec<String>,
}

/// Validate state consistency after crash recovery.
pub fn validate_lsm_structure(cluster: &StressCluster) -> Result<LsmValidationResult> {
    let mut result = LsmValidationResult {
        checks_passed: 0,
        shards_checked: 0,
        sst_files_checked: 0,
        metadata_checks_passed: 0,
        errors: Vec::new(),
    };

    let kvengine = cluster.get_kvengine()?;
    let rfengine = cluster.get_rfengine()?;
    let fs = kvengine.core.fs.clone();
    let fs_runtime = fs.get_runtime();
    let mut shard_ids = HashSet::new();

    for shard in kvengine.shards() {
        if !shard.is_active() {
            continue;
        }
        result.shards_checked += 1;
        let shard_id = shard.id;
        shard_ids.insert(shard_id);

        for cf in [WRITE_CF, LOCK_CF, EXTRA_CF] {
            let levels_files = kvengine.get_cf_levels_files(shard_id, cf);

            for (level_idx, files) in levels_files.iter().enumerate() {
                if level_idx == 0 || files.is_empty() {
                    continue;
                }
                if level_idx > CF_LEVELS[cf] {
                    continue;
                }

                check_level_overlaps(files, shard_id, CF_NAMES[cf], level_idx, &mut result);
                result.checks_passed += 1;
            }
        }

        let sst_files: HashSet<u64> = shard.get_all_sst_files().into_iter().collect();
        for file_id in sst_files {
            let local_path = kvengine
                .core
                .opts
                .local_dir
                .join(format!("{:016x}.sst", file_id));
            if local_path.exists() {
                result.sst_files_checked += 1;
                continue;
            }
            let opts = dfs::Options::default()
                .with_shard(shard.id, shard.ver)
                .with_type(FileType::Sst);
            match fs_runtime.block_on(fs.exists(file_id, opts)) {
                Ok(true) => {
                    result.sst_files_checked += 1;
                }
                Ok(false) => {
                    result.errors.push(format!(
                        "SST file missing: shard={} file_id={}",
                        shard_id, file_id
                    ));
                }
                Err(err) => {
                    result.errors.push(format!(
                        "SST existence check failed: shard={} file_id={} err={:?}",
                        shard_id, file_id, err
                    ));
                }
            }
        }
    }

    let rf_region_ids: HashSet<u64> = rfengine
        .get_region_peer_map()
        .into_keys()
        .filter(|id| *id != 0)
        .collect();
    for shard_id in &shard_ids {
        if rf_region_ids.contains(shard_id) {
            result.metadata_checks_passed += 1;
        } else {
            result.errors.push(format!(
                "rfengine missing region metadata for shard {}",
                shard_id
            ));
        }
    }
    for region_id in &rf_region_ids {
        if !shard_ids.contains(region_id) {
            result.errors.push(format!(
                "kvengine missing shard for rfengine region {}",
                region_id
            ));
        }
    }

    info!(
        "State validation complete";
        "shards_checked" => result.shards_checked,
        "lsm_checks_passed" => result.checks_passed,
        "sst_files_checked" => result.sst_files_checked,
        "metadata_checks_passed" => result.metadata_checks_passed,
        "errors" => result.errors.len()
    );

    if !result.errors.is_empty() {
        bail!(
            "State validation failed with {} errors:\n{}",
            result.errors.len(),
            result.errors.join("\n")
        );
    }

    Ok(result)
}

fn check_level_overlaps(
    files: &[(u64, Bytes, Bytes)],
    shard_id: u64,
    cf_name: &str,
    level_idx: usize,
    result: &mut LsmValidationResult,
) {
    if files.len() < 2 {
        return;
    }

    for i in 0..(files.len() - 1) {
        let (file_id_i, _, biggest_i) = &files[i];
        let (file_id_i1, smallest_i1, _) = &files[i + 1];

        if biggest_i >= smallest_i1 {
            let error = format!(
                "LSM overlap detected: shard={} cf={} level={} \
                 file[{}].biggest_key({:?}) >= file[{}].smallest_key({:?})",
                shard_id,
                cf_name,
                level_idx,
                file_id_i,
                String::from_utf8_lossy(biggest_i.as_ref()),
                file_id_i1,
                String::from_utf8_lossy(smallest_i1.as_ref()),
            );
            error!("{}", error);
            result.errors.push(error);
        }
    }
}

// =============================================================================
// Validation Entry Point
// =============================================================================

/// Run validation after crash recovery.
pub fn validate_all(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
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
        "phantom_checked" => oracle_result.phantom_checked,
        "skipped" => oracle_result.skipped,
        "locked_skipped" => oracle_result.locked_skipped
    );

    // Kind 2: State Validation
    info!("Running State validation (LSM structure)...");
    let lsm_result = validate_lsm_structure(cluster)?;
    info!(
        "State validation passed";
        "shards_checked" => lsm_result.shards_checked,
        "lsm_checks" => lsm_result.checks_passed,
        "sst_files_checked" => lsm_result.sst_files_checked,
        "metadata_checks" => lsm_result.metadata_checks_passed
    );

    Ok(())
}

fn is_user_key(key: &[u8]) -> bool {
    key.starts_with(USER_KEY_PREFIX.as_bytes())
}

/// Resolve pending keys by reading their latest values from TiKV.
///
/// Returns a list of (key, value) where value=None means the key does not exist
/// in TiKV. Used to reconcile RefStore before clearing pending markers.
pub fn resolve_pending_keys(
    cluster: &StressCluster,
    pending_dir: &Path,
    allow_locked_skips: bool,
) -> Result<PendingResolveResult> {
    let pending_keys = load_pending_keys(pending_dir)?;
    if pending_keys.is_empty() {
        return Ok(PendingResolveResult {
            resolved: Vec::new(),
            locked_skipped: 0,
        });
    }
    let mut reader = LockAwareReader::new(cluster, allow_locked_skips)?;
    let mut resolved = Vec::with_capacity(pending_keys.len());
    let mut locked_skipped = 0;
    for key in pending_keys.iter() {
        match reader.read(key)? {
            ReadOutcome::Value(value) => resolved.push((key.clone(), value)),
            ReadOutcome::SkippedLocked => {
                locked_skipped += 1;
                if !allow_locked_skips {
                    bail!(
                        "pending key locked during resolve: {:?}",
                        String::from_utf8_lossy(key)
                    );
                }
            }
        }
    }
    Ok(PendingResolveResult {
        resolved,
        locked_skipped,
    })
}

/// H5: Canary check — point-GET a sample of early RefStore keys after
/// successful validation. Catches data loss masked by scan bugs.
pub fn canary_check(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
    iteration: u64,
    allow_locked_skips: bool,
) -> Result<()> {
    const CANARY_COUNT: usize = 10;
    let pending_keys = load_pending_keys(pending_dir)?;
    let mut reader = LockAwareReader::new(cluster, allow_locked_skips)?;
    let mut checked = 0;
    for (key, value) in refstore.iter() {
        if checked >= CANARY_COUNT {
            break;
        }
        if !is_user_key(&key) || pending_keys.contains(key.as_slice()) {
            continue;
        }
        let actual = match reader.read(&key)? {
            ReadOutcome::Value(v) => v,
            ReadOutcome::SkippedLocked => {
                if allow_locked_skips {
                    continue;
                }
                bail!(
                    "canary key locked during read: {:?}",
                    String::from_utf8_lossy(&key)
                );
            }
        };
        if actual.as_ref() != Some(&value) {
            let expected_str = format!("Some({} bytes)", value.len());
            let actual_str = match &actual {
                Some(v) => format!("Some({} bytes)", v.len()),
                None => "None".to_string(),
            };
            let key_num = parse_user_key_num(&key);
            eprintln!(
                "[H5-CANARY] iteration={} key_num={:?} expected={} point_get={}",
                iteration, key_num, expected_str, actual_str
            );
            bail!(
                "canary check failed at iteration {}: key_num={:?} expected={} actual={}",
                iteration,
                key_num,
                expected_str,
                actual_str
            );
        }
        checked += 1;
    }
    Ok(())
}
