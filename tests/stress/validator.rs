// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Verification logic for stress test.
//!
//! This module provides minimal validation after crash recovery:
//! - Test Oracle Verification: RefStore vs TiKV consistency
//! - Phantom write scan: TiKV -> RefStore

use std::{collections::HashSet, path::Path, time::Duration};

use anyhow::{bail, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use kvproto::kvrpcpb;
use test_cloud_server::{
    client::{ClusterClient, Error as ClientError},
    txn::lock_resolver::{LockResolver, ResolveLocksOptions},
};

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
    pub phantom_checked: usize,
    /// Key mismatches found.
    pub mismatches: Vec<KeyMismatch>,
}

/// A key mismatch between RefStore and TiKV.
pub struct KeyMismatch {
    pub key: Vec<u8>,
    pub expected: Option<Vec<u8>>,
    pub actual: Option<Vec<u8>>,
}

const LOCK_RESOLVE_RETRIES: usize = 3;
const LOCK_MAX_SLEEP: Duration = Duration::from_millis(500);
const MAX_MISMATCHES: usize = 100;
const SCAN_BATCH: usize = 1024;

enum ReadOutcome {
    Value(Option<Vec<u8>>),
}

/// Resolves leftover locks from crash runs before validation reads.
struct LockAwareReader {
    client: ClusterClient,
    resolver: LockResolver,
}

impl LockAwareReader {
    fn new(cluster: &StressCluster) -> Result<Self> {
        Ok(Self {
            client: cluster.new_client()?,
            resolver: cluster.new_lock_resolver()?,
        })
    }

    fn read(&mut self, key: &[u8]) -> Result<ReadOutcome> {
        self.read_with_lock_resolution(key)
    }

    fn read_with_lock_resolution(&mut self, key: &[u8]) -> Result<ReadOutcome> {
        for attempt in 0..=LOCK_RESOLVE_RETRIES {
            let ts = self.client.get_ts().into_inner();
            match self.client.kv_get(key, ts) {
                Ok(value) => return Ok(ReadOutcome::Value(value)),
                Err(ClientError::KeyError(mut key_err)) if key_err.has_locked() => {
                    let lock = key_err.take_locked();
                    if attempt >= LOCK_RESOLVE_RETRIES {
                        return self.fail_locked(key, lock);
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
            std::thread::sleep(Duration::from_millis(wait_ms).min(LOCK_MAX_SLEEP));
        }
        Ok(())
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
fn verify_data(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_keys: &HashSet<Vec<u8>>,
) -> Result<ValidationResult> {
    let mut reader = LockAwareReader::new(cluster)?;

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
                    Some(actual_value) if actual_value == expected_value => {}
                    Some(actual_value) => {
                        if push_mismatch(
                            &mut mismatches,
                            &key,
                            Some(expected_value),
                            Some(actual_value),
                        ) {
                            break;
                        }
                    }
                    None => {
                        if push_mismatch(&mut mismatches, &key, Some(expected_value), None) {
                            break;
                        }
                    }
                }
                checked += 1;
            }
        }
    }

    Ok(ValidationResult {
        checked,
        skipped,
        phantom_checked: 0,
        mismatches,
    })
}

/// Scan TiKV for keys that are missing from RefStore (phantom writes).
fn scan_phantoms(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_keys: &HashSet<Vec<u8>>,
    max_mismatches: usize,
) -> Result<(usize, Vec<KeyMismatch>)> {
    let (mut start_key, end_key) = ApiV2::get_txn_keyspace_range(DEFAULT_KEYSPACE_ID);
    let mut phantom_checked = 0usize;
    let mut mismatches = Vec::new();

    loop {
        if !end_key.is_empty() && start_key >= end_key {
            break;
        }
        let kvs = cluster.scan(&start_key, &end_key, SCAN_BATCH)?;
        if kvs.is_empty() {
            break;
        }

        for (key, value) in &kvs {
            if !is_user_key(key) {
                continue;
            }
            phantom_checked += 1;
            if pending_keys.contains(key) {
                continue;
            }
            if refstore.get(key)?.is_none() {
                mismatches.push(KeyMismatch {
                    key: key.clone(),
                    expected: None,
                    actual: Some(value.to_vec()),
                });
                if mismatches.len() >= max_mismatches {
                    return Ok((phantom_checked, mismatches));
                }
            }
        }

        let last_key = &kvs[kvs.len() - 1].0;
        start_key = keys::next_key(last_key);
    }

    Ok((phantom_checked, mismatches))
}

pub fn validate_all(
    refstore: &RefStore,
    cluster: &StressCluster,
    pending_dir: &Path,
) -> Result<ValidationResult> {
    let pending_keys = load_pending_keys(pending_dir)?;
    let mut result = verify_data(refstore, cluster, &pending_keys)?;

    if result.mismatches.len() < MAX_MISMATCHES {
        let remaining = MAX_MISMATCHES - result.mismatches.len();
        let (phantom_checked, mut phantom_mismatches) =
            scan_phantoms(refstore, cluster, &pending_keys, remaining)?;
        result.phantom_checked = phantom_checked;
        result.mismatches.append(&mut phantom_mismatches);
    }

    Ok(result)
}

fn push_mismatch(
    mismatches: &mut Vec<KeyMismatch>,
    key: &[u8],
    expected: Option<Vec<u8>>,
    actual: Option<Vec<u8>>,
) -> bool {
    mismatches.push(KeyMismatch {
        key: key.to_vec(),
        expected,
        actual,
    });
    mismatches.len() >= MAX_MISMATCHES
}

fn is_user_key(key: &[u8]) -> bool {
    if let Some(prefix) = ApiV2::get_keyspace_prefix(key) {
        let user_key = &key[prefix.len()..];
        user_key.starts_with(USER_KEY_PREFIX.as_bytes())
    } else {
        key.starts_with(USER_KEY_PREFIX.as_bytes())
    }
}
