// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! This module provides validation after crash recovery:
//! - Test Oracle Verification: RefStore vs TiKV consistency
//! - Extra key verification: TiKV -> RefStore (unexpected key detection)
//! - State Validation: LSM tree structure invariants

use std::{
    cmp::Ordering,
    collections::{HashSet, VecDeque},
    path::Path,
    time::Duration,
};

use anyhow::{bail, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use bytes::Bytes;
use kvengine::dfs::{self, FileType};
use tikv_client::TransactionOptions;
use tokio::runtime::Runtime;

use crate::{
    cluster::StressCluster,
    oracle::{load_pending_keys, RefStore},
    workload::USER_KEY_PREFIX,
};

/// Result of data verification.
pub struct ValidationResult {
    /// Number of keys checked (RefStore -> TiKV direction).
    pub checked: usize,
    /// Number of keys skipped (pending).
    pub skipped: usize,
    /// Number of TiKV keys checked (TiKV -> RefStore direction).
    pub extra_keys_checked: usize,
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

const SCAN_BATCH: usize = 1024;
const SCAN_TIMEOUT: Duration = Duration::from_secs(30);
// Lock resolution after crash can be slow when TiKV is busy with recovery.
// Each timeout attempt partially resolves locks, so more retries help.
const RESOLVE_LOCK_TIMEOUT: Duration = Duration::from_secs(120);
const RESOLVE_LOCK_MAX_RETRIES: usize = 10;

struct TikvUserScanIter {
    ctx: ScanContext,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    buf: VecDeque<(Vec<u8>, Vec<u8>)>,
    done: bool,
    extra_keys_checked: usize,
    /// TiKV values for pending keys encountered during scan.
    pending_tikv_values: Vec<(Vec<u8>, Vec<u8>)>,
}

impl TikvUserScanIter {
    fn new(cluster: &StressCluster) -> Result<Self> {
        let (start_key, end_key) = ApiV2::get_txn_keyspace_range(DEFAULT_KEYSPACE_ID);
        Ok(Self {
            ctx: ScanContext::new(cluster)?,
            start_key,
            end_key,
            buf: VecDeque::new(),
            done: false,
            extra_keys_checked: 0,
            pending_tikv_values: Vec::new(),
        })
    }

    fn extra_keys_checked(&self) -> usize {
        self.extra_keys_checked
    }

    fn fill_buf(&mut self, pending_keys: &HashSet<Vec<u8>>) -> Result<()> {
        if self.done {
            return Ok(());
        }
        if !self.end_key.is_empty() && self.start_key >= self.end_key {
            self.done = true;
            return Ok(());
        }

        let kvs =
            self.ctx
                .scan_page(&mut self.start_key, &self.end_key, pending_keys, SCAN_BATCH)?;
        if kvs.is_empty() {
            self.done = true;
            return Ok(());
        }

        self.buf = kvs.into();
        Ok(())
    }

    fn next_non_pending_user_kv(
        &mut self,
        pending_keys: &HashSet<Vec<u8>>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        loop {
            if self.buf.is_empty() {
                self.fill_buf(pending_keys)?;
                if self.done {
                    return Ok(None);
                }
                continue;
            }

            let (key, value) = self.buf.pop_front().expect("buf is not empty");
            if !is_user_key(&key) {
                continue;
            }
            self.extra_keys_checked += 1;
            if pending_keys.contains(key.as_slice()) {
                self.pending_tikv_values.push((key, value));
                continue;
            }
            return Ok(Some((key, value)));
        }
    }
}

struct ScanContext {
    runtime: Runtime,
    txn_client: test_cloud_server::client::ClusterTxnClient,
}

impl ScanContext {
    fn new(cluster: &StressCluster) -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| anyhow::anyhow!("runtime error: {}", e))?;
        let txn_client = runtime.block_on(async { cluster.new_txn_client().await })?;
        Ok(Self {
            runtime,
            txn_client,
        })
    }

    fn scan_page(
        &mut self,
        start_key: &mut Vec<u8>,
        end_key: &[u8],
        pending_keys: &HashSet<Vec<u8>>,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        loop {
            if !end_key.is_empty() && start_key.as_slice() >= end_key {
                return Ok(Vec::new());
            }

            match self.scan_page_raw(start_key, end_key, limit) {
                Ok(kvs) => {
                    if kvs.is_empty() {
                        return Ok(Vec::new());
                    }
                    let last_key = &kvs[kvs.len() - 1].0;
                    *start_key = keys::next_key(last_key);
                    return Ok(kvs);
                }
                Err(err) => {
                    let locked_keys = extract_locked_keys_from_scan_error(&err);
                    if locked_keys.is_empty() {
                        return Err(anyhow::anyhow!("scan failed: {:?}", err));
                    }

                    if let Some(non_pending_lock) = locked_keys
                        .iter()
                        .find(|key| !key.is_empty() && !pending_keys.contains(key.as_slice()))
                    {
                        return Err(anyhow::anyhow!(
                            "validation scan hit lock not in pending_keys: lock_key={}, error={:?}",
                            log_wrappers::hex_encode_upper(non_pending_lock),
                            err
                        ));
                    }

                    let Some(lock_key) = locked_keys.iter().filter(|key| !key.is_empty()).min()
                    else {
                        return Err(anyhow::anyhow!(
                            "scan failed with empty lock keys: {:?}",
                            err
                        ));
                    };

                    if start_key.as_slice() < lock_key.as_slice() {
                        match self.scan_page_raw(start_key, lock_key, limit) {
                            Ok(kvs) if !kvs.is_empty() => {
                                let last_key = &kvs[kvs.len() - 1].0;
                                *start_key = keys::next_key(last_key);
                                return Ok(kvs);
                            }
                            Ok(_) => {
                                *start_key = keys::next_key(lock_key);
                            }
                            Err(inner_err) => {
                                let inner_locked_keys =
                                    extract_locked_keys_from_scan_error(&inner_err);
                                if inner_locked_keys.is_empty() {
                                    return Err(anyhow::anyhow!(
                                        "scan before pending lock failed: {:?}",
                                        inner_err
                                    ));
                                }
                                // Retry loop and re-handle locks.
                                continue;
                            }
                        }
                    } else {
                        *start_key = keys::next_key(lock_key);
                    }
                }
            }
        }
    }

    fn scan_page_raw(
        &mut self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> std::result::Result<Vec<(Vec<u8>, Vec<u8>)>, tikv_client::Error> {
        let kvs: Vec<tikv_client::KvPair> = self.runtime.block_on(async {
            let start_ts = self.txn_client.inner.current_timestamp().await?;
            let mut snapshot = self.txn_client.inner.snapshot(
                start_ts,
                TransactionOptions::new_pessimistic().no_resolve_locks(),
            );

            let range = start_key.to_vec()..end_key.to_vec();
            match tokio::time::timeout(SCAN_TIMEOUT, snapshot.scan(range, limit as u32)).await {
                Ok(Ok(kvs)) => {
                    Ok::<Vec<tikv_client::KvPair>, tikv_client::Error>(kvs.collect::<Vec<_>>())
                }
                Ok(Err(err)) => Err(err),
                Err(elapsed) => Err(tikv_client::Error::StringError(format!(
                    "scan timeout: {:?}",
                    elapsed
                ))),
            }
        })?;

        Ok(normalize_api_v2_txn_kvs(kvs))
    }

    /// Resolve committed-but-unresolved locks from previous iterations.
    ///
    /// After crash, committed 2PC transactions may leave stale locks.
    /// A normal scan (with lock resolution) triggers TiKV to resolve them.
    /// Each batch retries on timeout because prior attempts partially resolve
    /// locks, making subsequent attempts faster.
    fn resolve_stale_locks(&mut self) -> Result<()> {
        let (start_key, end_key) = ApiV2::get_txn_keyspace_range(DEFAULT_KEYSPACE_ID);
        let mut cursor = start_key;
        loop {
            if cursor >= end_key {
                break;
            }
            let mut last_err = None;
            for attempt in 0..RESOLVE_LOCK_MAX_RETRIES {
                let result = self.runtime.block_on(async {
                    let ts = self.txn_client.inner.current_timestamp().await?;
                    let mut snapshot = self
                        .txn_client
                        .inner
                        .snapshot(ts, TransactionOptions::new_pessimistic());
                    let range = cursor.clone()..end_key.clone();
                    let kvs: Vec<tikv_client::KvPair> = tokio::time::timeout(
                        RESOLVE_LOCK_TIMEOUT,
                        snapshot.scan(range, SCAN_BATCH as u32),
                    )
                    .await
                    .map_err(|e| {
                        tikv_client::Error::StringError(format!("resolve scan timeout: {e:?}"))
                    })??
                    .collect();
                    if kvs.is_empty() {
                        return Ok::<Option<Vec<u8>>, tikv_client::Error>(None);
                    }
                    let last_key = normalize_api_v2_txn_key(kvs.last().unwrap().0.clone().into());
                    Ok(Some(keys::next_key(&last_key)))
                });
                match result {
                    Ok(advanced) => {
                        last_err = None;
                        match advanced {
                            Some(next) => cursor = next,
                            None => return Ok(()),
                        }
                        break;
                    }
                    Err(e) => {
                        eprintln!(
                            "[resolve_stale_locks] batch timeout (attempt {}/{}): {:?}",
                            attempt + 1,
                            RESOLVE_LOCK_MAX_RETRIES,
                            e
                        );
                        last_err = Some(e);
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            }
            if let Some(e) = last_err {
                return Err(anyhow::anyhow!("resolve_stale_locks failed: {:?}", e));
            }
        }
        Ok(())
    }
}

fn next_refstore_non_pending_user_kv(
    iter: &mut impl Iterator<Item = (Vec<u8>, Vec<u8>)>,
    pending_keys: &HashSet<Vec<u8>>,
    skipped: &mut usize,
) -> Option<(Vec<u8>, Vec<u8>)> {
    for (key, value) in iter.by_ref() {
        if !is_user_key(&key) {
            continue;
        }
        if pending_keys.contains(key.as_slice()) {
            *skipped += 1;
            continue;
        }
        return Some((key, value));
    }
    None
}

fn validate_by_merge(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_keys: &HashSet<Vec<u8>>,
) -> Result<ValidationResult> {
    // Resolve committed-but-unresolved locks from previous iterations
    // before the strict no_resolve_locks validation scan.
    let mut resolve_ctx = ScanContext::new(cluster)?;
    resolve_ctx.resolve_stale_locks()?;
    drop(resolve_ctx);

    let mut skipped = 0usize;
    let mut checked = 0usize;

    let mut ref_iter = refstore.iter();
    let mut tikv_iter = TikvUserScanIter::new(cluster)?;

    let mut r = next_refstore_non_pending_user_kv(&mut ref_iter, pending_keys, &mut skipped);
    let mut t = tikv_iter.next_non_pending_user_kv(pending_keys)?;

    loop {
        match (r, t) {
            (None, None) => {
                return Ok(ValidationResult {
                    checked,
                    skipped,
                    extra_keys_checked: tikv_iter.extra_keys_checked(),
                    mismatches: Vec::new(),
                });
            }
            (Some((rk, rv)), None) => {
                checked += 1;
                return Ok(ValidationResult {
                    checked,
                    skipped,
                    extra_keys_checked: tikv_iter.extra_keys_checked(),
                    mismatches: vec![KeyMismatch {
                        key: rk,
                        expected: Some(rv),
                        actual: None,
                    }],
                });
            }
            (None, Some((tk, tv))) => {
                return Ok(ValidationResult {
                    checked,
                    skipped,
                    extra_keys_checked: tikv_iter.extra_keys_checked(),
                    mismatches: vec![KeyMismatch {
                        key: tk,
                        expected: None,
                        actual: Some(tv),
                    }],
                });
            }
            (Some((rk, rv)), Some((tk, tv))) => match rk.cmp(&tk) {
                Ordering::Equal => {
                    checked += 1;
                    if rv != tv {
                        return Ok(ValidationResult {
                            checked,
                            skipped,
                            extra_keys_checked: tikv_iter.extra_keys_checked(),
                            mismatches: vec![KeyMismatch {
                                key: rk,
                                expected: Some(rv),
                                actual: Some(tv),
                            }],
                        });
                    }
                    r = next_refstore_non_pending_user_kv(
                        &mut ref_iter,
                        pending_keys,
                        &mut skipped,
                    );
                    t = tikv_iter.next_non_pending_user_kv(pending_keys)?;
                }
                Ordering::Less => {
                    checked += 1;
                    return Ok(ValidationResult {
                        checked,
                        skipped,
                        extra_keys_checked: tikv_iter.extra_keys_checked(),
                        mismatches: vec![KeyMismatch {
                            key: rk,
                            expected: Some(rv),
                            actual: None,
                        }],
                    });
                }
                Ordering::Greater => {
                    return Ok(ValidationResult {
                        checked,
                        skipped,
                        extra_keys_checked: tikv_iter.extra_keys_checked(),
                        mismatches: vec![KeyMismatch {
                            key: tk,
                            expected: None,
                            actual: Some(tv),
                        }],
                    });
                }
            },
        }
    }
}

/// Resolve pending keys by reading their latest values from TiKV.
///
/// Returns a list of (key, value) where value=None means the key does not exist
/// in TiKV. Used to reconcile RefStore before clearing pending markers.
pub fn resolve_pending_keys(
    cluster: &StressCluster,
    pending_dir: &Path,
    _allow_locked_skips: bool,
) -> Result<PendingResolveResult> {
    let pending_keys = load_pending_keys(pending_dir)?;
    if pending_keys.is_empty() {
        return Ok(PendingResolveResult {
            resolved: Vec::new(),
            locked_skipped: 0,
        });
    }

    let mut tikv_iter = TikvUserScanIter::new(cluster)?;
    while tikv_iter.next_non_pending_user_kv(&pending_keys)?.is_some() {}

    let resolved = build_pending_resolved(&tikv_iter.pending_tikv_values, &pending_keys);
    Ok(PendingResolveResult {
        resolved,
        locked_skipped: 0,
    })
}

fn format_mismatch(validation: &ValidationResult) -> String {
    use crate::workload::parse_user_key_num;

    let mut lines = Vec::new();
    lines.push(format!(
        "validation failed: {} mismatch(es), checked={}, skipped={}, extra_keys_checked={}",
        validation.mismatches.len(),
        validation.checked,
        validation.skipped,
        validation.extra_keys_checked
    ));
    for (i, m) in validation.mismatches.iter().enumerate() {
        let key_display = parse_user_key_num(&m.key)
            .map(|n| format!("key_num={}", n))
            .unwrap_or_else(|| format!("raw={}", log_wrappers::hex_encode_upper(&m.key)));
        let expected = match &m.expected {
            Some(v) => format!("Some({} bytes)", v.len()),
            None => "None".to_string(),
        };
        let actual = match &m.actual {
            Some(v) => format!("Some({} bytes)", v.len()),
            None => "None".to_string(),
        };
        lines.push(format!(
            "  mismatch[{}]: {} expected={} actual={}",
            i, key_display, expected, actual
        ));
    }
    lines.join("\n")
}

fn fmt_opt_value(v: &Option<Vec<u8>>) -> String {
    match v {
        Some(data) => format!("Some({} bytes)", data.len()),
        None => "None".to_string(),
    }
}

fn point_get(ctx: &ScanContext, key: &[u8]) -> Result<Option<Vec<u8>>> {
    ctx.runtime.block_on(async {
        let ts = ctx
            .txn_client
            .inner
            .current_timestamp()
            .await
            .map_err(|e| anyhow::anyhow!("point_get timestamp: {:?}", e))?;
        let mut snapshot = ctx
            .txn_client
            .inner
            .snapshot(ts, TransactionOptions::new_pessimistic());
        let result = tokio::time::timeout(SCAN_TIMEOUT, snapshot.get(key.to_vec()))
            .await
            .map_err(|e| anyhow::anyhow!("point_get timeout: {:?}", e))?
            .map_err(|e| anyhow::anyhow!("point_get error: {:?}", e))?;
        Ok(result)
    })
}

pub fn canary_check(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
    iteration: u64,
    _allow_locked_skips: bool,
) -> Result<()> {
    const CANARY_COUNT: usize = 10;
    let pending_keys = load_pending_keys(pending_dir)?;
    let ctx = ScanContext::new(cluster)?;
    let mut checked = 0;
    for (key, value) in refstore.iter() {
        if checked >= CANARY_COUNT {
            break;
        }
        if !is_user_key(&key) || pending_keys.contains(key.as_slice()) {
            continue;
        }
        let tikv_value = point_get(&ctx, &key)?;
        let key_num = crate::workload::parse_user_key_num(&key);
        match tikv_value {
            Some(ref tv) if tv == &value => {
                // OK — matches
            }
            other => {
                let expected_str = fmt_opt_value(&Some(value));
                let actual_str = fmt_opt_value(&other);
                eprintln!(
                    "[H5-CANARY] iteration={} key_num={:?} expected={} point_get={}",
                    iteration, key_num, expected_str, actual_str
                );
                return Err(anyhow::anyhow!(
                    "canary check failed at iteration {}: key_num={:?} expected={} actual={}",
                    iteration,
                    key_num,
                    expected_str,
                    actual_str
                ));
            }
        }
        checked += 1;
    }
    eprintln!(
        "[H5-CANARY] iteration={} checked={} all OK",
        iteration, checked
    );
    Ok(())
}

fn build_pending_resolved(
    tikv_values: &[(Vec<u8>, Vec<u8>)],
    pending_keys: &HashSet<Vec<u8>>,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(tikv_values.len());
    let mut resolved = Vec::with_capacity(pending_keys.len());
    for (key, value) in tikv_values {
        seen.insert(key.as_slice());
        resolved.push((key.clone(), Some(value.clone())));
    }
    for key in pending_keys {
        if !seen.contains(key.as_slice()) {
            resolved.push((key.clone(), None));
        }
    }
    resolved
}

fn is_user_key(key: &[u8]) -> bool {
    if let Some(prefix) = ApiV2::get_keyspace_prefix(key) {
        let user_key = &key[prefix.len()..];
        user_key.starts_with(USER_KEY_PREFIX.as_bytes())
    } else {
        key.starts_with(USER_KEY_PREFIX.as_bytes())
    }
}

fn extract_locked_keys_from_scan_error(err: &tikv_client::Error) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    collect_locked_keys_from_scan_error(err, &mut keys);
    keys
}

fn collect_locked_keys_from_scan_error(err: &tikv_client::Error, keys: &mut Vec<Vec<u8>>) {
    match err {
        tikv_client::Error::KeyError(key_err) => {
            if let Some(lock) = &key_err.locked {
                keys.push(normalize_api_v2_txn_key(lock.key.clone()));
            }
        }
        tikv_client::Error::MultipleKeyErrors(key_errs) => {
            for err in key_errs {
                collect_locked_keys_from_scan_error(err, keys);
            }
        }
        tikv_client::Error::PessimisticLockError { inner, .. } => {
            collect_locked_keys_from_scan_error(inner, keys);
        }
        tikv_client::Error::ResolveLockError(lock_infos) => {
            keys.extend(
                lock_infos
                    .iter()
                    .map(|lock| normalize_api_v2_txn_key(lock.key.clone())),
            );
        }
        _ => {}
    }
}

fn normalize_api_v2_txn_key(mut key: Vec<u8>) -> Vec<u8> {
    if ApiV2::get_keyspace_prefix(&key).is_none() {
        let mut prefixed = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
        prefixed.extend_from_slice(&key);
        key = prefixed;
    }
    key
}

fn normalize_api_v2_txn_kvs(kvs: Vec<tikv_client::KvPair>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut normalized = Vec::with_capacity(kvs.len());
    for kv in kvs {
        let key = normalize_api_v2_txn_key(kv.0.into());
        normalized.push((key, kv.1));
    }
    normalized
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
    _options: &ValidationOptions,
) -> Result<()> {
    let pending_keys = load_pending_keys(pending_dir)?;
    let oracle_result = validate_by_merge(refstore, cluster, &pending_keys)?;
    if !oracle_result.mismatches.is_empty() {
        return Err(anyhow::anyhow!(format_mismatch(&oracle_result)));
    }

    info!(
        "Test Oracle verification passed";
        "checked" => oracle_result.checked,
        "skipped" => oracle_result.skipped,
        "extra_keys_checked" => oracle_result.extra_keys_checked
    );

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
