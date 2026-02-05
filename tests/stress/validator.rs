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
}

/// A key mismatch between RefStore and TiKV.
pub struct KeyMismatch {
    pub key: Vec<u8>,
    pub expected: Option<Vec<u8>>,
    pub actual: Option<Vec<u8>>,
}

const SCAN_BATCH: usize = 1024;
const SCAN_TIMEOUT: Duration = Duration::from_secs(30);

struct TikvUserScanIter {
    ctx: ScanContext,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    buf: VecDeque<(Vec<u8>, Vec<u8>)>,
    done: bool,
    extra_keys_checked: usize,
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
    fn resolve_stale_locks(&mut self) -> Result<()> {
        let (start_key, end_key) = ApiV2::get_txn_keyspace_range(DEFAULT_KEYSPACE_ID);
        let mut cursor = start_key;
        loop {
            if cursor >= end_key {
                break;
            }
            let advanced = self.runtime.block_on(async {
                let ts = self.txn_client.inner.current_timestamp().await?;
                let mut snapshot = self
                    .txn_client
                    .inner
                    .snapshot(ts, TransactionOptions::new_pessimistic());
                let range = cursor.clone()..end_key.clone();
                let kvs: Vec<tikv_client::KvPair> =
                    tokio::time::timeout(SCAN_TIMEOUT, snapshot.scan(range, SCAN_BATCH as u32))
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
            match advanced {
                Ok(Some(next)) => cursor = next,
                Ok(None) => break,
                Err(e) => {
                    return Err(anyhow::anyhow!("resolve_stale_locks scan failed: {:?}", e));
                }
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
    while let Some((key, value)) = iter.next() {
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

pub fn validate_all(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
) -> Result<ValidationResult> {
    let pending_keys = load_pending_keys(pending_dir)?;
    validate_by_merge(refstore, cluster, &pending_keys)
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
