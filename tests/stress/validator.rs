// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! This module provides minimal validation after crash recovery:
//! - Test Oracle Verification: RefStore vs TiKV consistency
//! - Extra key verification: TiKV -> RefStore (unexpected key detection)

use std::{
    cmp::Ordering,
    collections::{HashSet, VecDeque},
    path::Path,
    time::Duration,
};

use anyhow::Result;
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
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
    /// TiKV actual values for pending keys, collected during the validation
    /// scan. Used to reconcile RefStore before clearing pending markers.
    /// None value means TiKV does not have the key (should delete from
    /// RefStore).
    pub pending_resolved: Vec<(Vec<u8>, Option<Vec<u8>>)>,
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
                    }
                }
            }
            if let Some(e) = last_err {
                return Err(anyhow::anyhow!("resolve_stale_locks scan failed: {:?}", e));
            }
        }
        Ok(())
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

        let mut normalized = Vec::with_capacity(kvs.len());
        for kv in kvs {
            let key = normalize_api_v2_txn_key(kv.0.into());
            normalized.push((key, kv.1));
        }
        Ok(normalized)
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
                let pending_resolved =
                    build_pending_resolved(&tikv_iter.pending_tikv_values, pending_keys);
                return Ok(ValidationResult {
                    checked,
                    skipped,
                    extra_keys_checked: tikv_iter.extra_keys_checked(),
                    mismatches: Vec::new(),
                    pending_resolved,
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
                    pending_resolved: Vec::new(),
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
                    pending_resolved: Vec::new(),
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
                            pending_resolved: Vec::new(),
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
                        pending_resolved: Vec::new(),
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
                        pending_resolved: Vec::new(),
                    });
                }
            },
        }
    }
}

pub fn validate_all(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
) -> Result<ValidationResult> {
    let pending_keys = load_pending_keys(pending_dir)?;
    validate_by_merge(refstore, cluster, &pending_keys)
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

/// H5: Canary check — point-GET a sample of early RefStore keys after
/// successful validation. Catches data loss masked by scan bugs.
pub fn canary_check(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
    iteration: u64,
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

/// Build the pending_resolved list from TiKV scan data.
///
/// For each pending key seen in TiKV scan, record (key, Some(value)).
/// For each pending key NOT seen in TiKV scan, record (key, None) — meaning
/// TiKV doesn't have it (Delete was committed or key never existed).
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
