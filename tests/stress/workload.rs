// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Workload generator for stress testing.
//!
//! This module provides:
//! - Operation generation: Put, Get, Delete, Scan, Ingest, Flush, etc.
//! - Value generation: Deterministic values with embedded checksums
//! - SST ingest helpers: HTTP client for write_sst and ingest_sst

use std::{thread, time::Duration};

use anyhow::{Context, Result};
use api_version::{api_v2::DEFAULT_KEYSPACE_ID, ApiV2};
use bytes::{BufMut, BytesMut};
use cloud_server::status_server::SstMeta;
use http::{Method, Request, StatusCode};
use hyper::{Body, Client};
use kvproto::errorpb;
use pd_client::PdClient;
use protobuf::Message;
use rand::{distributions::Distribution, rngs::StdRng, Rng, SeedableRng};
use serde_json::{json, Value as JsonValue};
use test_cloud_server::ServerCluster;
use zipf::ZipfDistribution;

use crate::config::{KeyDistribution, StressConfig};

// =============================================================================
// Operation Types
// =============================================================================

/// Types of operations supported by the stress test.
#[derive(Debug, Clone)]
pub enum Operation {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        batch_size: usize,
    },
    Get {
        key: Vec<u8>,
    },
    BatchGet {
        keys: Vec<Vec<u8>>,
    },
    Delete {
        key: Vec<u8>,
        batch_size: usize,
    },
    Scan {
        start_key: Vec<u8>,
        limit: usize,
        reverse: bool,
    },
    Ingest {
        keys: Vec<Vec<u8>>,
        values: Vec<Vec<u8>>,
        range_start: Vec<u8>,
        range_end: Vec<u8>,
        retry_count: u8,
    },
    Flush {
        region_selector: u64,
    },
    Compaction {
        region_selector: u64,
    },
    Split {
        split_key: Vec<u8>,
    },
    BatchSplit {
        split_keys: Vec<Vec<u8>>,
    },
    Merge {
        source_key: Vec<u8>,
        target_key: Vec<u8>,
    },
}

pub const USER_KEY_PREFIX: &str = "stress_";
pub const INGEST_KEY_PREFIX: &str = "stress_ingest_";

pub fn make_user_key(key_num: u64) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
    key.extend_from_slice(format!("{}{:016}", USER_KEY_PREFIX, key_num).as_bytes());
    key
}

pub fn parse_user_key_num(key: &[u8]) -> Option<u64> {
    let prefix = ApiV2::get_keyspace_prefix(key)?;
    let user_key = &key[prefix.len()..];
    let user_str = std::str::from_utf8(user_key).ok()?;
    let num_str = user_str.strip_prefix(USER_KEY_PREFIX)?;
    num_str.parse().ok()
}

pub fn parse_ingest_key_num(key: &[u8]) -> Option<(u32, u64)> {
    let prefix = ApiV2::get_keyspace_prefix(key)?;
    let user_key = &key[prefix.len()..];
    let user_str = std::str::from_utf8(user_key).ok()?;
    let num_str = user_str.strip_prefix(INGEST_KEY_PREFIX)?;
    let (thread_str, key_str) = num_str.split_once('_')?;
    let thread_id = thread_str.parse::<u32>().ok()?;
    let key_num = key_str.parse::<u64>().ok()?;
    Some((thread_id, key_num))
}

pub fn make_ingest_key(thread_id: u32, key_num: u64) -> Vec<u8> {
    let mut key = ApiV2::get_txn_keyspace_prefix(DEFAULT_KEYSPACE_ID);
    key.extend_from_slice(
        format!("{}{:04}_{:016}", INGEST_KEY_PREFIX, thread_id, key_num).as_bytes(),
    );
    key
}

// =============================================================================
// Workload Generator
// =============================================================================

/// Generator for random workload operations.
pub struct WorkloadGenerator {
    rng: StdRng,
    thread_id: u32,
    key_base: u64,
    key_span: u64,
    key_distribution: KeyDistribution,
    hot_key_percent: u32,
    hot_op_percent: u32,
    zipf: Option<ZipfDistribution>,
    value_size_min: usize,
    value_size_max: usize,
    ops_count: u64,
    ingest_one_in: u64,
    flush_one_in: u64,
    compaction_one_in: u64,
    split_one_in: u64,
    merge_one_in: u64,
    scan_one_in: u64,
    scan_max_limit: usize,
    batch_get_one_in: u64,
    batch_get_size: usize,
    batch_split_one_in: u64,
    batch_split_size: usize,
    op_mix_put_pct: u32,
    op_mix_get_pct: u32,
    op_mix_delete_pct: u32,
    op_mix_scan_pct: u32,
    write_batch_min: usize,
    write_batch_max: usize,
    write_only: bool,
    disable_normal_ops: bool,
    ingest_next_key: u64,
    next_value_base: u32,
}

impl WorkloadGenerator {
    pub fn new(thread_id: u32, config: &StressConfig, seed: u64) -> Self {
        let thread_seed = seed.wrapping_add(1000).wrapping_add(thread_id as u64);
        let key_base = if config.shared_key_range {
            0
        } else {
            thread_id as u64 * config.key_range
        };
        let key_span = config.key_range;
        let zipf = if config.key_distribution == KeyDistribution::Zipf {
            Some(
                ZipfDistribution::new(key_span as usize, config.zipf_exponent)
                    .expect("zipf distribution"),
            )
        } else {
            None
        };

        Self {
            rng: StdRng::seed_from_u64(thread_seed),
            thread_id,
            key_base,
            key_span,
            key_distribution: config.key_distribution,
            hot_key_percent: config.hot_key_percent,
            hot_op_percent: config.hot_op_percent,
            zipf,
            value_size_min: config.value_size_min,
            value_size_max: config.value_size_max,
            ops_count: 0,
            ingest_one_in: config.ingest_one_in,
            flush_one_in: config.flush_one_in,
            compaction_one_in: config.compaction_one_in,
            split_one_in: config.split_one_in,
            merge_one_in: config.merge_one_in,
            scan_one_in: config.scan_one_in,
            scan_max_limit: config.scan_max_limit,
            batch_get_one_in: config.batch_get_one_in,
            batch_get_size: config.batch_get_size,
            batch_split_one_in: config.batch_split_one_in,
            batch_split_size: config.batch_split_size,
            op_mix_put_pct: config.op_mix_put_pct,
            op_mix_get_pct: config.op_mix_get_pct,
            op_mix_delete_pct: config.op_mix_delete_pct,
            op_mix_scan_pct: config.op_mix_scan_pct,
            write_batch_min: config.write_batch_min,
            write_batch_max: config.write_batch_max,
            write_only: config.write_only,
            disable_normal_ops: config.disable_normal_ops,
            ingest_next_key: 0,
            next_value_base: thread_seed as u32,
        }
    }

    fn make_key(&self, key_num: u64) -> Vec<u8> {
        make_user_key(key_num)
    }

    /// Generate the next operation.
    pub fn next_op(&mut self) -> Operation {
        self.ops_count += 1;

        if self.write_only {
            return self.next_write_op();
        }

        // Background operations (probabilistic triggers)
        if self.one_in(self.ingest_one_in) {
            return self.generate_ingest_op();
        }
        if self.one_in(self.flush_one_in) {
            return Operation::Flush {
                region_selector: self.next_region_selector(),
            };
        }
        if self.one_in(self.compaction_one_in) {
            return Operation::Compaction {
                region_selector: self.next_region_selector(),
            };
        }
        if self.one_in(self.split_one_in) {
            return self.generate_split_op();
        }
        if self.one_in(self.merge_one_in) {
            return self.generate_merge_op();
        }
        if self.one_in(self.batch_split_one_in) {
            return self.generate_batch_split_op();
        }
        if self.one_in(self.scan_one_in) {
            return self.generate_scan_op();
        }
        if self.one_in(self.batch_get_one_in) {
            return self.generate_batch_get_op();
        }

        if self.disable_normal_ops {
            return self.pick_ingest_or_compaction();
        }

        self.next_normal_op()
    }

    fn next_write_op(&mut self) -> Operation {
        let write_total = self.op_mix_put_pct + self.op_mix_delete_pct;
        let op_type = self.rng.gen_range(0..write_total);
        let batch_size = self.write_batch_size();
        if op_type < self.op_mix_put_pct {
            Operation::Put {
                key: self.generate_key(),
                value: self.generate_value(),
                batch_size,
            }
        } else {
            Operation::Delete {
                key: self.generate_key(),
                batch_size,
            }
        }
    }

    fn next_normal_op(&mut self) -> Operation {
        let op_type = self.rng.gen_range(0..100u32);
        let mut cutoff = self.op_mix_put_pct;
        if op_type < cutoff {
            let batch_size = self.write_batch_size();
            return Operation::Put {
                key: self.generate_key(),
                value: self.generate_value(),
                batch_size,
            };
        }
        cutoff += self.op_mix_get_pct;
        if op_type < cutoff {
            return Operation::Get {
                key: self.generate_key(),
            };
        }
        cutoff += self.op_mix_delete_pct;
        if op_type < cutoff {
            let batch_size = self.write_batch_size();
            return Operation::Delete {
                key: self.generate_key(),
                batch_size,
            };
        }
        cutoff += self.op_mix_scan_pct;
        if op_type < cutoff {
            return self.generate_scan_op();
        }

        self.generate_batch_get_op()
    }

    fn generate_key(&mut self) -> Vec<u8> {
        let offset = self.sample_key_offset(self.key_span);
        let key_num = self.key_base + offset;
        self.make_key(key_num)
    }

    fn sample_key_offset(&mut self, range: u64) -> u64 {
        if range <= 1 {
            return 0;
        }

        match self.key_distribution {
            KeyDistribution::Uniform => self.rng.gen_range(0..range),
            KeyDistribution::Hot => {
                let hot_keys = ((range * self.hot_key_percent as u64) / 100).max(1);
                let hot_roll = self.rng.gen_range(0..100u32);
                if hot_roll < self.hot_op_percent {
                    self.rng.gen_range(0..hot_keys)
                } else if hot_keys >= range {
                    self.rng.gen_range(0..range)
                } else {
                    let cold_span = range - hot_keys;
                    hot_keys + self.rng.gen_range(0..cold_span)
                }
            }
            KeyDistribution::Zipf => {
                let zipf = self.zipf.as_ref().expect("zipf distribution");
                loop {
                    let sample = zipf.sample(&mut self.rng) as u64;
                    if sample == 0 {
                        continue;
                    }
                    let offset = sample - 1;
                    if offset < range {
                        return offset;
                    }
                }
            }
        }
    }

    fn generate_value(&mut self) -> Vec<u8> {
        let value_base = self.next_value_base;
        self.next_value_base = self.next_value_base.wrapping_add(1);

        let size = if self.value_size_min == self.value_size_max {
            self.value_size_min
        } else {
            let range = self.value_size_max - self.value_size_min + 1;
            self.value_size_min + (value_base as usize % range)
        };

        let size = size.max(MIN_VALUE_SIZE);
        generate_value_with_size(value_base, size)
    }

    fn one_in(&mut self, n: u64) -> bool {
        n > 0 && self.rng.gen_range(0..n) == 0
    }

    fn write_batch_size(&mut self) -> usize {
        if self.write_batch_min == self.write_batch_max {
            return self.write_batch_min;
        }
        self.rng
            .gen_range(self.write_batch_min..=self.write_batch_max)
    }

    fn generate_ingest_op(&mut self) -> Operation {
        let batch_size = self.rng.gen_range(5..=10);
        let mut keys = Vec::with_capacity(batch_size);
        let mut values = Vec::with_capacity(batch_size);
        let span = batch_size as u64;
        let max_span = self.key_span.max(1);
        let mut start = self.ingest_next_key;
        if start.saturating_add(span) >= max_span {
            start = 0;
            self.ingest_next_key = span % max_span;
        } else {
            self.ingest_next_key = start + span;
        }

        for i in 0..batch_size {
            keys.push(make_ingest_key(self.thread_id, start + i as u64));
            values.push(self.generate_value());
        }

        let mut kvs: Vec<_> = keys.into_iter().zip(values).collect();
        kvs.sort_by(|a, b| a.0.cmp(&b.0));

        let (sorted_keys, sorted_values): (Vec<_>, Vec<_>) = kvs.into_iter().unzip();
        let range_start = make_ingest_key(self.thread_id, start);
        let range_end = make_ingest_key(self.thread_id, start + span);
        let retry_count = self.rng.gen_range(1..=5) as u8;

        Operation::Ingest {
            keys: sorted_keys,
            values: sorted_values,
            range_start,
            range_end,
            retry_count,
        }
    }

    fn pick_ingest_or_compaction(&mut self) -> Operation {
        let ingest_n = self.ingest_one_in;
        let compaction_n = self.compaction_one_in;
        if ingest_n == 0 && compaction_n == 0 {
            return self.generate_ingest_op();
        }
        if compaction_n == 0 {
            return self.generate_ingest_op();
        }
        if ingest_n == 0 {
            return Operation::Compaction {
                region_selector: self.next_region_selector(),
            };
        }
        let weight_base = ingest_n.saturating_mul(compaction_n).max(1);
        let ingest_weight = weight_base / ingest_n;
        let compaction_weight = weight_base / compaction_n;
        let total = ingest_weight + compaction_weight;
        let pick = self.rng.gen_range(0..total);
        if pick < ingest_weight {
            self.generate_ingest_op()
        } else {
            Operation::Compaction {
                region_selector: self.next_region_selector(),
            }
        }
    }

    fn generate_split_op(&mut self) -> Operation {
        let split_key = self.generate_key();
        Operation::Split { split_key }
    }

    fn generate_batch_split_op(&mut self) -> Operation {
        let target = self.batch_split_size.max(2);
        let mut split_keys = self.generate_key_list(target);

        split_keys.sort();
        split_keys.dedup();

        if split_keys.len() < 2 && self.key_span >= 2 {
            let existing_num = parse_user_key_num(&split_keys[0]).unwrap_or(self.key_base);
            let adjacent = if existing_num + 1 < self.key_base + self.key_span {
                existing_num + 1
            } else {
                existing_num.saturating_sub(1).max(self.key_base)
            };
            split_keys.push(self.make_key(adjacent));
            split_keys.sort();
            split_keys.dedup();
        }

        Operation::BatchSplit { split_keys }
    }

    fn generate_merge_op(&mut self) -> Operation {
        let source_key = self.generate_key();
        let target_key = self.generate_key();
        Operation::Merge {
            source_key,
            target_key,
        }
    }

    fn generate_scan_op(&mut self) -> Operation {
        let max_offset = self.key_span;
        let max_span = self.key_span.min(usize::MAX as u64) as usize;
        let max_limit = self.scan_max_limit.max(1).min(max_span);
        let limit = self.rng.gen_range(1..=max_limit);

        let range_limit = if max_offset <= limit as u64 {
            1
        } else {
            max_offset - limit as u64 + 1
        };
        let start_offset = self.sample_key_offset(range_limit);

        let start_key_num = self.key_base + start_offset;
        let start_key = self.make_key(start_key_num);
        let reverse = self.rng.gen_bool(0.5);

        Operation::Scan {
            start_key,
            limit,
            reverse,
        }
    }

    fn generate_batch_get_op(&mut self) -> Operation {
        let target = self.batch_get_size.max(2);
        let keys = self.generate_key_list(target);
        Operation::BatchGet { keys }
    }

    fn generate_key_list(&mut self, target: usize) -> Vec<Vec<u8>> {
        let mut keys = Vec::with_capacity(target);
        while keys.len() < target {
            keys.push(self.generate_key());
        }
        keys
    }

    fn next_region_selector(&mut self) -> u64 {
        self.rng.gen()
    }
}

// =============================================================================
// Deterministic Value Generation
// =============================================================================

/// Minimum value size (must hold at least value_base).
pub const MIN_VALUE_SIZE: usize = 4;

/// Maximum factor for value size calculation.
const VALUE_SIZE_MAX_FACTOR: u32 = 3;

/// Generate a deterministic value from value_base.
pub fn generate_value(value_base: u32, value_size_mult: usize) -> Vec<u8> {
    let size = calculate_value_size(value_base, value_size_mult);
    generate_value_with_size(value_base, size)
}

/// Generate a deterministic value with explicit size.
pub fn generate_value_with_size(value_base: u32, size: usize) -> Vec<u8> {
    assert!(
        size >= MIN_VALUE_SIZE,
        "value size must be at least {} bytes",
        MIN_VALUE_SIZE
    );

    let mut value = vec![0u8; size];
    value[..4].copy_from_slice(&value_base.to_le_bytes());

    for i in 4..size {
        value[i] = (value_base ^ (i as u32)) as u8;
    }

    value
}

/// Calculate the value size for a given value_base.
#[inline]
pub fn calculate_value_size(value_base: u32, value_size_mult: usize) -> usize {
    let factor = (value_base % VALUE_SIZE_MAX_FACTOR) + 1;
    let size = (factor as usize) * value_size_mult;
    size.max(MIN_VALUE_SIZE)
}

/// Extract value_base from a value.
pub fn get_value_base(value: &[u8]) -> Option<u32> {
    if value.len() < MIN_VALUE_SIZE {
        return None;
    }
    Some(u32::from_le_bytes([value[0], value[1], value[2], value[3]]))
}

/// Verify that a value matches its embedded value_base.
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
    TooShort {
        len: usize,
        min: usize,
    },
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

// =============================================================================
// SST Ingest Helpers
// =============================================================================

const INGEST_RETRY_LIMIT: usize = 3;
pub const INGEST_RETRY_BACKOFF: Duration = Duration::from_millis(100);

fn parse_error_body(body: &[u8]) -> (Option<errorpb::Error>, String) {
    if body.is_empty() {
        return (None, "<empty>".to_string());
    }
    let mut errpb = errorpb::Error::default();
    if errpb.merge_from_bytes(body).is_ok() {
        let message = if errpb.get_message().is_empty() {
            format!("{:?}", errpb)
        } else {
            errpb.get_message().to_string()
        };
        return (Some(errpb), message);
    }
    if let Ok(text) = std::str::from_utf8(body) {
        return (None, text.to_string());
    }
    (None, format!("{:?}", body))
}

fn ingest_should_retry(status: StatusCode, errpb: Option<&errorpb::Error>, message: &str) -> bool {
    if status == StatusCode::NOT_FOUND {
        return true;
    }
    if status != StatusCode::INTERNAL_SERVER_ERROR {
        return false;
    }
    if let Some(err) = errpb {
        return err.has_not_leader() || err.has_epoch_not_match() || err.has_region_not_found();
    }
    message.contains("not leader")
        || message.contains("epoch not match")
        || message.contains("region not found")
}

/// Write SST file via tikv_worker /write_sst endpoint.
pub fn write_sst(cluster: &ServerCluster, keys: &[Vec<u8>], values: &[Vec<u8>]) -> Result<SstMeta> {
    info!("write_sst: starting"; "key_count" => keys.len());
    let pd_client = cluster.get_pd_client();
    info!("write_sst: got pd_client");
    let dfs = cluster.get_dfs().ok_or_else(|| IngestError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        errpb: None,
        message: "DFS not available".to_string(),
    })?;
    info!("write_sst: got dfs");
    let runtime = dfs.get_runtime();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    info!("write_sst: got cluster_id"; "cluster_id" => cluster_id);

    info!("write_sst: calling get_tso");
    let commit_ts = runtime.block_on(pd_client.get_tso())?.into_inner();
    info!("write_sst: got commit_ts"; "commit_ts" => commit_ts);

    info!("write_sst: encoding data");
    let mut body_buf = BytesMut::new();
    for (key, val) in keys.iter().zip(values) {
        body_buf.put_u16_le(key.len() as u16);
        body_buf.put_slice(key);
        body_buf.put_u32_le(val.len() as u32);
        body_buf.put_slice(val);
    }
    let body_bytes = body_buf.freeze();
    info!("write_sst: data encoded"; "body_size" => body_bytes.len());

    info!("write_sst: getting tikv_worker_endpoints");
    let endpoints = cluster.tikv_worker_endpoints();
    info!("write_sst: got endpoints"; "endpoint_count" => endpoints.len());
    let write_url = format!(
        "http://{}/write_sst?cluster_id={}&commit_ts={}",
        endpoints[0], cluster_id, commit_ts
    );
    info!("write_sst: prepared URL"; "url" => &write_url);

    let http_client = Client::new();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(&write_url)
        .header("Content-Type", "application/octet-stream")
        .body(Body::from(body_bytes))
        .context("failed to build request")?;

    info!("write_sst: sending HTTP request");
    let resp = runtime
        .block_on(http_client.request(req))
        .context("write_sst request failed")?;
    info!("write_sst: got HTTP response"; "status" => resp.status().as_u16());

    if resp.status() != StatusCode::OK {
        return Err(anyhow::anyhow!(
            "write_sst failed: status {}",
            resp.status()
        ));
    }

    let bytes = runtime
        .block_on(hyper::body::to_bytes(resp.into_body()))
        .context("failed to read response body")?;
    let resp_body: JsonValue =
        serde_json::from_slice(&bytes).context("failed to parse response JSON")?;
    let sst_meta_json = resp_body
        .get("sst_meta")
        .context("missing sst_meta in response")?;
    let sst_meta: SstMeta =
        serde_json::from_value(sst_meta_json.clone()).context("failed to parse SstMeta")?;

    Ok(sst_meta)
}

#[derive(Debug, Clone)]
pub struct IngestError {
    pub status: StatusCode,
    pub errpb: Option<errorpb::Error>,
    pub message: String,
}

impl IngestError {
    pub fn should_retry(&self) -> bool {
        ingest_should_retry(self.status, self.errpb.as_ref(), &self.message)
    }
}

impl std::fmt::Display for IngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ingest_s3 failed: status {} error {}",
            self.status, self.message
        )
    }
}

impl std::error::Error for IngestError {}

/// Ingest SST file via tikv-server /ingest_s3 endpoint.
pub fn ingest_sst_once(
    cluster: &ServerCluster,
    sst_meta: &SstMeta,
    target_key: &[u8],
) -> std::result::Result<(), IngestError> {
    let pd_client = cluster.get_pd_client();
    let dfs = cluster.get_dfs().ok_or_else(|| IngestError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        errpb: None,
        message: "DFS not available".to_string(),
    })?;
    let runtime = dfs.get_runtime();
    let cluster_id = pd_client.get_cluster_id().unwrap();
    let http_client = Client::new();
    let req_body = json!(sst_meta).to_string();

    let region = pd_client.get_region(target_key).map_err(|e| IngestError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        errpb: None,
        message: format!("get_region failed: {:?}", e),
    })?;
    let region_id = region.get_id();
    let epoch = region.get_region_epoch().clone();

    let node_id = 1u16;
    let status_addr = cluster.status_addr(node_id);

    let ingest_url = format!(
        "http://{}/ingest_s3?cluster_id={}&region_id={}&epoch_version={}",
        status_addr,
        cluster_id,
        region_id,
        epoch.get_version()
    );

    let ingest_req = Request::builder()
        .method(Method::POST)
        .uri(&ingest_url)
        .header("Content-Type", "application/json")
        .body(Body::from(req_body))
        .map_err(|e| IngestError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            errpb: None,
            message: format!("failed to build ingest request: {}", e),
        })?;

    let ingest_resp = runtime
        .block_on(http_client.request(ingest_req))
        .map_err(|e| IngestError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            errpb: None,
            message: format!("ingest_s3 request failed: {}", e),
        })?;

    if ingest_resp.status() == StatusCode::OK {
        return Ok(());
    }

    let status = ingest_resp.status();
    let body = runtime
        .block_on(hyper::body::to_bytes(ingest_resp.into_body()))
        .map_err(|e| IngestError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            errpb: None,
            message: format!("failed to read ingest_s3 response body: {}", e),
        })?;
    let (errpb, message) = parse_error_body(&body);
    warn!(
        "ingest_s3 failed";
        "status" => status.as_u16(),
        "region_id" => region_id,
        "epoch_version" => epoch.get_version(),
        "error" => message.as_str()
    );

    Err(IngestError {
        status,
        errpb,
        message,
    })
}

pub fn ingest_sst(cluster: &ServerCluster, sst_meta: &SstMeta, target_key: &[u8]) -> Result<()> {
    for attempt in 1..=INGEST_RETRY_LIMIT {
        match ingest_sst_once(cluster, sst_meta, target_key) {
            Ok(()) => return Ok(()),
            Err(err) => {
                if attempt < INGEST_RETRY_LIMIT && err.should_retry() {
                    thread::sleep(INGEST_RETRY_BACKOFF);
                    continue;
                }
                return Err(anyhow::anyhow!("{}", err));
            }
        }
    }
    Err(anyhow::anyhow!("ingest_s3 failed: retry limit reached"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{KeyDistribution, StressConfig};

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
        assert_eq!(calculate_value_size(0, 32), 32);
        assert_eq!(calculate_value_size(1, 32), 64);
        assert_eq!(calculate_value_size(2, 32), 96);
        assert_eq!(calculate_value_size(3, 32), 32);
    }

    #[test]
    fn test_verify_corrupted() {
        let mut value = generate_value(12345, 32);
        assert!(verify_value(&value));

        value[10] ^= 0xff;
        assert!(!verify_value(&value));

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
        assert!(verify_value(&[0, 0, 0, 0]));
    }

    #[test]
    fn test_min_size_enforcement() {
        let size = calculate_value_size(0, 1);
        assert!(size >= MIN_VALUE_SIZE);
    }

    #[test]
    fn test_ingest_keys_sorted_and_aligned() {
        let mut config = StressConfig::default();
        config.key_range = 100;
        config.ingest_one_in = 1;
        let mut gen = WorkloadGenerator::new(0, &config, 42);

        let op = gen.generate_ingest_op();
        match op {
            Operation::Ingest {
                keys,
                values,
                range_start,
                range_end,
                retry_count,
            } => {
                assert!(!keys.is_empty(), "ingest keys should not be empty");
                assert_eq!(keys.len(), values.len(), "keys/values length mismatch");
                for window in keys.windows(2) {
                    assert!(window[0] < window[1], "ingest keys must be strictly sorted");
                }
                let (_, start_num) = parse_ingest_key_num(&range_start).expect("range start");
                let (_, end_num) = parse_ingest_key_num(&range_end).expect("range end");
                assert!(end_num > start_num, "ingest range must advance");
                assert!(
                    (1..=5).contains(&retry_count),
                    "retry_count out of range: {}",
                    retry_count
                );
            }
            _ => panic!("expected ingest op"),
        }
    }

    #[test]
    fn test_batch_split_has_two_keys_when_range_allows() {
        let mut config = StressConfig::default();
        config.key_range = 10;
        config.batch_split_size = 3;
        let mut gen = WorkloadGenerator::new(0, &config, 7);

        let op = gen.generate_batch_split_op();
        match op {
            Operation::BatchSplit { split_keys } => {
                assert!(split_keys.len() >= 2, "expected at least 2 split keys");
                for window in split_keys.windows(2) {
                    assert!(
                        window[0] < window[1],
                        "batch split keys must be sorted and unique"
                    );
                }
            }
            _ => panic!("expected batch split op"),
        }
    }

    #[test]
    fn test_batch_split_single_key_when_range_too_small() {
        let mut config = StressConfig::default();
        config.key_range = 1;
        config.batch_split_size = 3;
        let mut gen = WorkloadGenerator::new(0, &config, 9);

        let op = gen.generate_batch_split_op();
        match op {
            Operation::BatchSplit { split_keys } => {
                assert_eq!(split_keys.len(), 1, "expected single split key");
            }
            _ => panic!("expected batch split op"),
        }
    }

    #[test]
    fn test_hot_distribution_offsets_in_range() {
        let mut config = StressConfig::default();
        config.key_range = 10;
        config.key_distribution = KeyDistribution::Hot;
        config.hot_key_percent = 20;
        config.hot_op_percent = 80;
        let mut gen = WorkloadGenerator::new(0, &config, 123);

        for _ in 0..1000 {
            let offset = gen.sample_key_offset(config.key_range);
            assert!(offset < config.key_range, "hot offset out of range");
        }
    }

    #[test]
    fn test_zipf_distribution_offsets_in_range() {
        let mut config = StressConfig::default();
        config.key_range = 10;
        config.key_distribution = KeyDistribution::Zipf;
        config.zipf_exponent = 1.1;
        let mut gen = WorkloadGenerator::new(0, &config, 321);

        for _ in 0..1000 {
            let offset = gen.sample_key_offset(config.key_range);
            assert!(offset < config.key_range, "zipf offset out of range");
        }
    }
}
