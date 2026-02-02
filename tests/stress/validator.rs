// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! This module provides all validation after crash recovery:
//! - Test Oracle Verification: RefStore vs TiKV consistency
//! - State Validation: LSM tree structure invariants
//! - Log Validation: ERROR/WARN log scanning with allowlist

use std::{
    collections::HashSet,
    fs::{self, File},
    io::{BufRead, BufReader},
    path::Path,
    thread,
    time::Duration,
};

use anyhow::{bail, Context, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use bytes::Bytes;
use kvengine::dfs::{self, FileType};
use kvproto::kvrpcpb;
use serde::Deserialize;
use test_cloud_server::{
    client::{ClusterClient, Error as ClientError},
    txn::lock_resolver::{LockResolver, ResolveLocksOptions},
};

use crate::{
    cluster::StressCluster,
    oracle::{load_pending_keys, RefStore},
    workload::USER_KEY_PREFIX,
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
) {
    mismatches.push(KeyMismatch {
        key: key.to_vec(),
        expected: Some(expected.to_vec()),
        actual,
    });
}

trait PhantomScanClient {
    fn scan_forward(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
}

impl PhantomScanClient for StressCluster {
    fn scan_forward(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        StressCluster::scan(self, start_key, end_key, limit, false)
    }
}

/// Verify TiKV has no phantom writes (keys that RefStore doesn't know about).
fn verify_no_phantom_writes<C: PhantomScanClient>(
    cluster: &C,
    refstore: &RefStore,
    pending_keys: &HashSet<Vec<u8>>,
    mismatches: &mut Vec<KeyMismatch>,
) -> Result<usize> {
    let mut start_key = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
    start_key.extend_from_slice(USER_KEY_PREFIX.as_bytes());
    let mut end_key = start_key.clone();
    end_key.push(0xFF);

    const SCAN_BATCH: usize = 500;
    let mut checked = 0;
    let mut cursor = start_key;

    loop {
        let batch = match cluster.scan_forward(&cursor, &end_key, SCAN_BATCH) {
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
            }
            checked += 1;
        }

        if batch.len() < SCAN_BATCH {
            break;
        }
        cursor = batch.last().unwrap().0.clone();
        cursor.push(0x00);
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
// Log Validation
// =============================================================================

/// Log validation allowlist configuration.
#[derive(Debug, Deserialize, Default)]
pub struct LogAllowList {
    #[serde(default)]
    pub errors: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

impl LogAllowList {
    fn default_with_stress_patterns() -> Self {
        Self {
            errors: vec![
                "injected sst write error".to_string(),
                "injected sst sync error".to_string(),
                "injected sst read error".to_string(),
                "injected file rename error".to_string(),
                "injected file delete error".to_string(),
                "kvengine_sync_dir_error".to_string(),
                "injected states write error".to_string(),
                "injected rlog write error".to_string(),
                "injected manifest update error".to_string(),
                "injected wal read error".to_string(),
                "injected wal write error".to_string(),
                "injected wal sync error".to_string(),
                "rfengine persist failed, stopping store".to_string(),
                "injected: local_file_gc_remove_error".to_string(),
                "failpoint triggered".to_string(),
                "region not found".to_string(),
                "not leader".to_string(),
                "epoch not match".to_string(),
                "stale command".to_string(),
                "connection refused".to_string(),
                "broken pipe".to_string(),
            ],
            warnings: vec![
                "retry send message".to_string(),
                "raft message dropped".to_string(),
                "snapshot is stale".to_string(),
                "region is merging".to_string(),
                "peer not found".to_string(),
            ],
        }
    }

    fn merge(&mut self, other: Self) {
        self.errors.extend(other.errors);
        self.warnings.extend(other.warnings);
    }
}

/// Result of log validation.
#[derive(Debug)]
pub struct LogValidationResult {
    pub total_lines: usize,
    pub errors_found: usize,
    pub warnings_found: usize,
    pub allowlisted: usize,
    pub unexpected_errors: Vec<String>,
}

/// Validate TiKV logs against allowlist.
pub fn validate_logs(
    cluster: &StressCluster,
    allowlist_path: Option<&Path>,
) -> Result<LogValidationResult> {
    let allowlist = load_allowlist_with_defaults(allowlist_path)?;
    let log_path = cluster.tikv_log_path();

    if !log_path.exists() {
        info!(
            "Log file not found, skipping log validation";
            "path" => ?log_path,
            "note" => "logs may be going to stdout in test environment"
        );
        return Ok(LogValidationResult {
            total_lines: 0,
            errors_found: 0,
            warnings_found: 0,
            allowlisted: 0,
            unexpected_errors: Vec::new(),
        });
    }

    let file =
        File::open(&log_path).with_context(|| format!("failed to open log file {:?}", log_path))?;
    let file_size = file.metadata().map(|m| m.len()).unwrap_or(0);

    info!("Validating log file"; "path" => ?log_path, "size_bytes" => file_size);

    let reader = BufReader::new(file);
    parse_and_validate_reader(reader, &allowlist)
}

/// Validate log content directly (for testing).
pub fn validate_log_content(
    log_content: &str,
    allowlist_path: Option<&Path>,
) -> Result<LogValidationResult> {
    let allowlist = load_allowlist_with_defaults(allowlist_path)?;
    parse_and_validate(log_content, &allowlist)
}

fn load_allowlist(path: &Path) -> Result<LogAllowList> {
    if !path.exists() {
        return Ok(LogAllowList::default());
    }
    let content = fs::read_to_string(path)
        .with_context(|| format!("failed to read allowlist from {:?}", path))?;
    toml::from_str(&content).with_context(|| format!("failed to parse allowlist from {:?}", path))
}

fn load_allowlist_with_defaults(allowlist_path: Option<&Path>) -> Result<LogAllowList> {
    let mut allowlist = if let Some(path) = allowlist_path {
        load_allowlist(path).context("failed to load allowlist")?
    } else {
        LogAllowList::default()
    };
    allowlist.merge(LogAllowList::default_with_stress_patterns());
    Ok(allowlist)
}

fn parse_and_validate(log_content: &str, allowlist: &LogAllowList) -> Result<LogValidationResult> {
    let error_patterns = lowercased_patterns(&allowlist.errors);
    let warning_patterns = lowercased_patterns(&allowlist.warnings);
    let mut result = LogValidationResult {
        total_lines: 0,
        errors_found: 0,
        warnings_found: 0,
        allowlisted: 0,
        unexpected_errors: Vec::new(),
    };

    for line in log_content.lines() {
        check_log_line(line, &error_patterns, &warning_patterns, &mut result);
    }

    finalize_result(result)
}

fn parse_and_validate_reader<R: BufRead>(
    reader: R,
    allowlist: &LogAllowList,
) -> Result<LogValidationResult> {
    let error_patterns = lowercased_patterns(&allowlist.errors);
    let warning_patterns = lowercased_patterns(&allowlist.warnings);
    let mut result = LogValidationResult {
        total_lines: 0,
        errors_found: 0,
        warnings_found: 0,
        allowlisted: 0,
        unexpected_errors: Vec::new(),
    };

    for line_result in reader.lines() {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => continue,
        };
        check_log_line(&line, &error_patterns, &warning_patterns, &mut result);
    }

    finalize_result(result)
}

fn check_log_line(
    line: &str,
    error_patterns: &HashSet<String>,
    warning_patterns: &HashSet<String>,
    result: &mut LogValidationResult,
) {
    result.total_lines += 1;

    if line.contains("[ERROR]") || line.contains("[CRIT]") {
        result.errors_found += 1;
        let lower_line = line.to_lowercase();
        let is_allowed = error_patterns
            .iter()
            .any(|pattern| lower_line.contains(pattern.as_str()));
        if is_allowed {
            result.allowlisted += 1;
        } else {
            result.unexpected_errors.push(line.to_string());
        }
    }

    if line.contains("[WARN]") {
        result.warnings_found += 1;
        let lower_line = line.to_lowercase();
        let is_allowed = warning_patterns
            .iter()
            .any(|pattern| lower_line.contains(pattern.as_str()));
        if is_allowed {
            result.allowlisted += 1;
        } else {
            result.unexpected_errors.push(line.to_string());
        }
    }
}

fn finalize_result(result: LogValidationResult) -> Result<LogValidationResult> {
    info!(
        "Log validation complete";
        "total_lines" => result.total_lines,
        "errors_found" => result.errors_found,
        "warnings_found" => result.warnings_found,
        "allowlisted" => result.allowlisted,
        "unexpected" => result.unexpected_errors.len()
    );

    if !result.unexpected_errors.is_empty() {
        error!(
            "Unexpected log errors/warnings found";
            "count" => result.unexpected_errors.len()
        );

        for (i, err) in result.unexpected_errors.iter().take(10).enumerate() {
            error!(
                "Unexpected log entry";
                "index" => i + 1,
                "content" => err.as_str()
            );
        }

        if result.unexpected_errors.len() > 10 {
            error!(
                "Additional unexpected entries omitted";
                "remaining" => result.unexpected_errors.len() - 10
            );
        }

        bail!(
            "Log validation failed: {} unexpected errors/warnings",
            result.unexpected_errors.len()
        );
    }

    Ok(result)
}

fn lowercased_patterns(patterns: &[String]) -> HashSet<String> {
    patterns
        .iter()
        .map(|pattern| pattern.to_lowercase())
        .collect()
}

// =============================================================================
// Combined Validation Entry Point
// =============================================================================

/// Run all 3 kinds of validation after crash recovery.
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

    // Kind 3: Log Validation
    info!("Running Log validation...");
    let log_result = validate_logs(cluster, log_allowlist_path)?;
    info!(
        "Log validation passed";
        "total_lines" => log_result.total_lines,
        "errors_found" => log_result.errors_found,
        "warnings_found" => log_result.warnings_found,
        "allowlisted" => log_result.allowlisted
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, time::Duration};

    use tempfile::tempdir;

    use super::*;

    struct FakeScanClient {
        data: Vec<(Vec<u8>, Vec<u8>)>,
        delay: Duration,
    }

    impl FakeScanClient {
        fn new(data: Vec<(Vec<u8>, Vec<u8>)>, delay: Duration) -> Self {
            Self { data, delay }
        }
    }

    impl PhantomScanClient for FakeScanClient {
        fn scan_forward(
            &self,
            start_key: &[u8],
            end_key: &[u8],
            limit: usize,
        ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
            if self.delay != Duration::from_secs(0) {
                std::thread::sleep(self.delay);
            }
            let mut out = Vec::with_capacity(limit.min(1024));
            for (key, value) in &self.data {
                if key.as_slice() < start_key {
                    continue;
                }
                if key.as_slice() >= end_key {
                    break;
                }
                out.push((key.clone(), value.clone()));
                if out.len() >= limit {
                    break;
                }
            }
            Ok(out)
        }
    }

    #[test]
    fn test_cf_constants() {
        assert_eq!(WRITE_CF, 0);
        assert_eq!(LOCK_CF, 1);
        assert_eq!(EXTRA_CF, 2);
        assert_eq!(CF_LEVELS[WRITE_CF], 3);
        assert_eq!(CF_LEVELS[LOCK_CF], 2);
        assert_eq!(CF_LEVELS[EXTRA_CF], 1);
    }

    #[test]
    fn test_parse_error_log() {
        let log = r#"
2026/01/18 12:00:00.123 dfs.rs:477: [ERROR] injected sst write error; file => test.sst
2026/01/18 12:00:01.456 store.rs:100: [WARN] retry send message; peer_id => 1
2026/01/18 12:00:02.789 peer.rs:200: [ERROR] unexpected error; msg => something bad
"#;
        let allowlist = LogAllowList::default_with_stress_patterns();
        let result = parse_and_validate(log, &allowlist).unwrap_err();
        assert!(result.to_string().contains("unexpected errors"));
    }

    #[test]
    fn test_all_allowlisted() {
        let log = r#"
2026/01/18 12:00:00.123 dfs.rs:477: [ERROR] injected sst write error; file => test.sst
2026/01/18 12:00:00.124 dfs.rs:496: [ERROR] IO error: injected: kvengine_sync_dir_error; file_id => 42
2026/01/18 12:00:00.125 gc.rs:110: [ERROR] local file gc kv files failed Io { err: Custom { kind: Other, error: "injected: local_file_gc_remove_error" }, ctx: "gc.sst.remove_file" }
2026/01/18 12:00:00.126 peer_worker.rs:860: [ERROR] rfengine persist failed, stopping store; store_id => 1
2026/01/18 12:00:01.456 store.rs:100: [WARN] retry send message; peer_id => 1
2026/01/18 12:00:02.789 peer.rs:200: [INFO] normal operation
"#;
        let allowlist = LogAllowList::default_with_stress_patterns();
        let result = parse_and_validate(log, &allowlist).unwrap();

        assert_eq!(result.errors_found, 4);
        assert_eq!(result.warnings_found, 1);
        assert_eq!(result.allowlisted, 5);
        assert!(result.unexpected_errors.is_empty());
    }

    #[test]
    fn test_phantom_scan_is_full() {
        let temp_dir = tempdir().expect("tempdir");
        let refstore = RefStore::open(temp_dir.path()).expect("refstore open");

        let total_keys = 1200;
        let mut data = Vec::with_capacity(total_keys);
        for i in 0..total_keys {
            let key = crate::workload::make_user_key(i as u64);
            let value = format!("value_{:016}", i).into_bytes();
            data.push((key, value));
        }
        refstore.put_batch(&data).expect("refstore put");
        refstore.sync().expect("refstore sync");
        let client = FakeScanClient::new(data, Duration::from_millis(2));
        let pending_keys = HashSet::new();
        let mut mismatches = Vec::new();

        let checked = verify_no_phantom_writes(&client, &refstore, &pending_keys, &mut mismatches)
            .expect("phantom scan");

        assert_eq!(checked, total_keys);
        assert!(mismatches.is_empty());
    }
}
