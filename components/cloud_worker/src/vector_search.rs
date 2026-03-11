// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! SPFresh vector index search + table lookup endpoint.
//!
//! # Wire protocol
//! - HTTP: `POST /vector_search?cluster_id=<id>`
//! - Body: `application/x-protobuf` encoded [`spfreshpb::VectorSearchRequest`]
//! - Response: `application/x-protobuf` encoded
//!   [`spfreshpb::VectorSearchResponse`]
//!
//! # Safety contract
//! The SPFresh leaf key (`handle_bytes`) is **row key suffix bytes**. This is
//! enforced at `/vector_load` ingestion time (see [`crate::spfresh_row_key`]).
//! During lookup, this handler reconstructs the full row key under the
//! requested `(keyspace_id, table_id)` prefix, ensuring candidates cannot read
//! arbitrary KV keys.

use std::{collections::HashMap as StdHashMap, sync::Arc, time::Duration};

use api_version::api_v2::DEFAULT_KEYSPACE_ID;
use bytes::{Buf, Bytes};
use collections::{HashMap, HashMapExt, HashSet};
use http::{Method, StatusCode, header::CONTENT_TYPE, request::Parts};
use hyper::{Body, Response};
use protobuf::Message;
use serde::{Deserialize, Serialize};
use spfresh::{
    DistanceMetric, VectorRef,
    childkey::ChildKey,
    encode_index_key_prefix,
    index::{Context as SearchContext, SearchOptions},
    index_manager::{IndexInitConfig, IndexKey, IndexManager, IndexManagerError},
    kvstore::KvStore,
    partition_meta::LEAF_LEVEL,
    search_set::SearchSet,
};
use spfreshpb::{VectorSearchRequest, VectorSearchResponse, VectorSearchRow, VectorSearchStats};
use tikv_client::{KvPair, Timestamp, TimestampExt, TransactionOptions, Value};
use tikv_util::{config::ReadableDuration, time::Instant, warn};

use crate::{
    common::{get_param, make_response},
    metrics::{
        SPFRESH_SEARCH_MICROS, SPFRESH_SEARCH_PARTITIONS_SCANNED, SPFRESH_SEARCH_REQUESTS_TOTAL,
        SPFRESH_SEARCH_STAGE_MICROS, SPFRESH_SEARCH_TOPK, SPFRESH_SEARCH_VECTORS_SCANNED,
        SPFRESH_TABLE_LOOKUP_BATCH_GET_CALLS, SPFRESH_TABLE_LOOKUP_BYTES_TOTAL,
        SPFRESH_TABLE_LOOKUP_KEYS, SPFRESH_TIKV_CLIENT_RPC_DURATION_SECONDS,
        SPFRESH_TIKV_CLIENT_RPC_TOTAL,
    },
    spfresh_index_config::{
        PersistedIndexConfig, build_spfresh_index_options, parse_distance_metric,
        parse_persisted_config,
    },
    spfresh_row_key::encode_table_row_key_prefix,
    worker_limiter::WorkerLimiter,
};

const DEFAULT_VECTOR_SEARCH_TIMEOUT: Duration = Duration::from_secs(20);

// Defensive limits. These are intentionally conservative and can be tuned once
// we have production feedback.
const MAX_TOP_K: u32 = 1024;
const MAX_QUERY_DIMS: usize = 4096;
const MAX_REQUIRED_COLUMNS: usize = 256;
const MAX_OVERSAMPLE_FACTOR: u32 = 16;
const DEFAULT_VECTOR_SEARCH_OVERSAMPLE_FACTOR: u32 = 1;
const DEFAULT_VECTOR_SEARCH_BASE_BEAM_SIZE: u32 = 512;
const DEFAULT_VECTOR_SEARCH_MAX_KEYS_PER_BATCH: usize = 128;
const DEFAULT_VECTOR_SEARCH_SLOW_LOG_THRESHOLD: ReadableDuration = ReadableDuration::millis(200);

const TIKV_RPC_RESULT_OK: &str = "ok";
const TIKV_RPC_RESULT_ERR: &str = "err";

fn observe_tikv_client_rpc(op: &'static str, duration: Duration, result: &'static str) {
    SPFRESH_TIKV_CLIENT_RPC_TOTAL
        .with_label_values(&[op, result])
        .inc();
    SPFRESH_TIKV_CLIENT_RPC_DURATION_SECONDS
        .with_label_values(&[op])
        .observe(duration.as_secs_f64());
    spfresh::kv_txn_client::observe_tikv_client_rpc_for_stats(duration);
}

/// Configuration for the `/vector_search` API.
///
/// Requests may override `base_beam_size`; this config only provides the
/// fallback when the request leaves that field unset.
#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct VectorSearchConfig {
    /// Default oversample factor used when
    /// `VectorSearchRequest.oversample_factor` is 0.
    pub default_oversample_factor: u32,

    /// Default search beam used when `VectorSearchRequest.base_beam_size` is 0.
    pub default_base_beam_size: u32,

    /// Slow-search log threshold for `/vector_search`.
    pub slow_search_log_threshold: ReadableDuration,

    /// Max row keys fetched in each batch_get during table lookup.
    pub max_keys_per_batch: usize,
}

impl Default for VectorSearchConfig {
    fn default() -> Self {
        Self {
            default_oversample_factor: DEFAULT_VECTOR_SEARCH_OVERSAMPLE_FACTOR,
            default_base_beam_size: DEFAULT_VECTOR_SEARCH_BASE_BEAM_SIZE,
            slow_search_log_threshold: DEFAULT_VECTOR_SEARCH_SLOW_LOG_THRESHOLD,
            max_keys_per_batch: DEFAULT_VECTOR_SEARCH_MAX_KEYS_PER_BATCH,
        }
    }
}

impl VectorSearchConfig {
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.default_oversample_factor == 0 {
            return Err("vector_search.default_oversample_factor must be > 0".into());
        }
        if self.default_oversample_factor > MAX_OVERSAMPLE_FACTOR {
            return Err(format!(
                "vector_search.default_oversample_factor must be <= {MAX_OVERSAMPLE_FACTOR}"
            )
            .into());
        }
        if self.default_base_beam_size == 0 {
            return Err("vector_search.default_base_beam_size must be > 0".into());
        }
        if self.max_keys_per_batch == 0 {
            return Err("vector_search.max_keys_per_batch must be > 0".into());
        }
        Ok(())
    }
}

#[inline]
fn effective_base_beam_size(requested_base_beam_size: u32, default_base_beam_size: u32) -> u32 {
    non_zero_or(requested_base_beam_size, default_base_beam_size)
}

#[inline]
fn effective_oversample_factor(
    requested_oversample_factor: u32,
    default_oversample_factor: u32,
) -> u32 {
    non_zero_or(requested_oversample_factor, default_oversample_factor)
}

#[inline]
fn should_log_slow_search(total_micros: u64, slow_search_log_threshold: Duration) -> bool {
    total_micros >= duration_to_micros_u64(slow_search_log_threshold)
}

pub(crate) struct VectorSearchManager {
    cluster_id: u64,
    txn_client: tikv_client::TransactionClient,
    index_manager: IndexManager,
    worker_limiter: WorkerLimiter,
    default_oversample_factor: u32,
    default_base_beam_size: u32,
    slow_search_log_threshold: Duration,
    max_keys_per_batch: usize,
}

impl VectorSearchManager {
    pub(crate) fn new(
        cluster_id: u64,
        txn_client: tikv_client::TransactionClient,
        index_manager: IndexManager,
        worker_limiter: WorkerLimiter,
        default_oversample_factor: u32,
        default_base_beam_size: u32,
        slow_search_log_threshold: Duration,
        max_keys_per_batch: usize,
    ) -> Self {
        Self {
            cluster_id,
            txn_client,
            index_manager,
            worker_limiter,
            default_oversample_factor,
            default_base_beam_size,
            slow_search_log_threshold,
            max_keys_per_batch,
        }
    }

    async fn execute(
        &self,
        req: VectorSearchRequest,
        timeout: Duration,
    ) -> Result<VectorSearchResponse, (StatusCode, String)> {
        let (res, rpc_stats) = spfresh::kv_txn_client::with_tikv_client_rpc_stats(|| async {
            self.execute_inner(req, timeout).await
        })
        .await;

        match res {
            Ok(mut resp) => {
                let stats = resp.mut_stats();
                stats.set_tikv_client_rpc_count(rpc_stats.rpc_count);
                stats.set_tikv_client_rpc_micros(rpc_stats.rpc_micros);
                Ok(resp)
            }
            Err(err) => Err(err),
        }
    }

    async fn execute_inner(
        &self,
        req: VectorSearchRequest,
        timeout: Duration,
    ) -> Result<VectorSearchResponse, (StatusCode, String)> {
        let mut stats = VectorSearchStats::new();
        let mut req = req;
        let keyspace_id = req.get_keyspace_id();
        if keyspace_id == DEFAULT_KEYSPACE_ID {
            return Err((
                StatusCode::BAD_REQUEST,
                "default keyspace is not supported".to_string(),
            ));
        }
        if req.get_start_ts() == 0 {
            return Err((StatusCode::BAD_REQUEST, "start_ts must be > 0".to_string()));
        }

        let top_k = req.get_top_k();
        if top_k == 0 {
            return Err((StatusCode::BAD_REQUEST, "top_k must be > 0".to_string()));
        }
        if top_k > MAX_TOP_K {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("top_k too large: {top_k} > {MAX_TOP_K}"),
            ));
        }

        let oversample_factor = effective_oversample_factor(
            req.get_oversample_factor(),
            self.default_oversample_factor,
        );
        if oversample_factor > MAX_OVERSAMPLE_FACTOR {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "oversample_factor too large: {oversample_factor} > {MAX_OVERSAMPLE_FACTOR}"
                ),
            ));
        }

        let effective_beam =
            effective_base_beam_size(req.get_base_beam_size(), self.default_base_beam_size);

        if req.required_columns.len() > MAX_REQUIRED_COLUMNS {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "too many required columns: {} > {}",
                    req.required_columns.len(),
                    MAX_REQUIRED_COLUMNS
                ),
            ));
        }

        let query_vector_f32_le = req.take_query_vector_f32_le();
        let query_dims = parse_query_dims(&query_vector_f32_le)?;
        if query_dims > MAX_QUERY_DIMS {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("query dims too large: {query_dims} > {MAX_QUERY_DIMS}"),
            ));
        }

        let permit_start = Instant::now_coarse();
        let _permit =
            tokio::time::timeout(timeout, self.worker_limiter.acquire_permit(keyspace_id))
                .await
                .map_err(|_| {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "timeout acquiring permit".to_string(),
                    )
                })?
                .ok_or_else(|| {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "too many queued requests".to_string(),
                    )
                })?;
        let _vector_index_permit = self
            .worker_limiter
            .try_acquire_vector_index_permit()
            .map_err(|_| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "vector index concurrency limit reached".to_string(),
                )
            })?;
        let permit_micros = duration_to_micros_u64(permit_start.saturating_elapsed());
        stats.set_permit_micros(permit_micros);
        SPFRESH_SEARCH_STAGE_MICROS
            .with_label_values(&["permit"])
            .observe(permit_micros as f64);

        let index_key = IndexKey {
            keyspace_id: req.get_keyspace_id(),
            table_id: req.get_table_id(),
            index_id: req.get_index_id(),
        };

        // Hot path: if the index is already loaded in-process, avoid re-reading
        // and parsing the persisted JSON config on every request. This can be
        // a significant overhead under high concurrency.
        let loaded_start = Instant::now_coarse();
        let loaded = self.index_manager.get_loaded(index_key).await;

        let (active, metric, query_vector, read_only) = if let Some(active) = loaded {
            let index_open_micros = duration_to_micros_u64(loaded_start.saturating_elapsed());
            stats.set_index_open_micros(index_open_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["index_open_hit"])
                .observe(index_open_micros as f64);

            let config_start = Instant::now_coarse();
            validate_dims(active.index.dims(), query_dims)?;

            let query_vector = decode_f32_le_bytes(&query_vector_f32_le, query_dims)?;
            let read_only = req.get_read_only();
            let metric = active.index.distance_metric();

            let config_micros = duration_to_micros_u64(config_start.saturating_elapsed());
            stats.set_config_micros(config_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["config"])
                .observe(config_micros as f64);

            (active, metric, query_vector, read_only)
        } else {
            // Cold path: load persisted index config (must exist) and open the
            // index in read-only mode.
            let config_start = Instant::now_coarse();
            let (cfg_value, cfg) = self
                .load_persisted_index_config(
                    index_key.keyspace_id,
                    index_key.table_id,
                    index_key.index_id,
                )
                .await?;

            validate_dims(cfg.dims, query_dims)?;

            let query_vector = decode_f32_le_bytes(&query_vector_f32_le, query_dims)?;
            let read_only = req.get_read_only();

            let metric = parse_distance_metric(&cfg.distance_metric)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let options = build_spfresh_index_options(&cfg.index_options)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let config_micros = duration_to_micros_u64(config_start.saturating_elapsed());
            stats.set_config_micros(config_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["config"])
                .observe(config_micros as f64);

            let open_index_start = Instant::now_coarse();
            let active = self
                .open_index(
                    index_key,
                    IndexInitConfig {
                        dims: cfg.dims,
                        distance_metric: metric,
                        seed: cfg.seed,
                        options,
                        index_config_value: cfg_value,
                    },
                )
                .await?;
            let index_open_micros = duration_to_micros_u64(open_index_start.saturating_elapsed());
            stats.set_index_open_micros(index_open_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["index_open_miss"])
                .observe(index_open_micros as f64);

            (active, metric, query_vector, read_only)
        };

        let max_results = (top_k as usize)
            .checked_mul(oversample_factor as usize)
            .ok_or_else(|| (StatusCode::BAD_REQUEST, "top_k overflow".to_string()))?;

        let read_ts = Timestamp::from_version(req.get_start_ts());

        let search_start = Instant::now_coarse();
        let (candidates, search_stats) = search_candidates(
            active.kv_store.clone(),
            read_ts.clone(),
            active.index.clone(),
            metric,
            query_vector,
            max_results,
            effective_beam as usize,
            read_only,
        )
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let search_micros = duration_to_micros_u64(search_start.saturating_elapsed());
        stats.set_search_micros(search_micros);
        SPFRESH_SEARCH_STAGE_MICROS
            .with_label_values(&["search"])
            .observe(search_micros as f64);

        let projection = RowProjection::from_required_columns(&req.required_columns)?;
        if projection.is_none() {
            let mut rows = Vec::with_capacity(top_k as usize);
            for cand in candidates.iter().take(top_k as usize) {
                let mut row = VectorSearchRow::new();
                row.set_handle_bytes(cand.handle.to_vec());
                row.set_distance(cand.distance);
                rows.push(row);
            }

            let table_lookup_micros = 0;
            stats.set_table_lookup_micros(table_lookup_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["table_lookup"])
                .observe(table_lookup_micros as f64);

            stats.set_partitions_scanned(search_stats.partition_count as u64);
            stats.set_vectors_scanned(search_stats.vector_count as u64);
            stats.set_table_lookup_keys(0);
            stats.set_table_lookup_bytes(0);

            let mut resp = VectorSearchResponse::new();
            resp.set_rows(rows.into());
            resp.set_stats(stats);
            return Ok(resp);
        }

        // Table lookup (MVCC snapshot at start_ts).
        let table_lookup_start = Instant::now_coarse();
        let mut snapshot = self
            .txn_client
            .snapshot(read_ts, TransactionOptions::new_pessimistic());

        let row_prefix = encode_table_row_key_prefix(req.get_keyspace_id(), req.get_table_id());
        let mut rows = Vec::with_capacity(top_k as usize);
        let mut table_lookup_keys = 0u64;
        let mut table_lookup_bytes = 0u64;
        let mut table_lookup_batch_get_calls = 0u64;

        for batch in candidates.chunks(self.max_keys_per_batch) {
            if rows.len() >= top_k as usize {
                break;
            }

            // Construct row keys for this batch and map handle -> batch idx.
            let mut handle_to_idx = HashMap::with_capacity(batch.len());
            let mut keys = Vec::with_capacity(batch.len());
            for (i, cand) in batch.iter().enumerate() {
                handle_to_idx.insert(cand.handle.clone(), i);
                let mut k = Vec::with_capacity(row_prefix.len() + cand.handle.len());
                k.extend_from_slice(row_prefix.as_slice());
                k.extend_from_slice(cand.handle.as_ref());
                keys.push(k);
            }

            table_lookup_keys = table_lookup_keys.saturating_add(keys.len() as u64);
            table_lookup_batch_get_calls = table_lookup_batch_get_calls.saturating_add(1);

            let mut values_by_idx: Vec<Option<Value>> = vec![None; batch.len()];
            const OP_SNAPSHOT_BATCH_GET_TABLE_ROWS: &str = "snapshot_batch_get_table_rows";
            let batch_get_start = Instant::now_coarse();
            let pairs_res = snapshot.batch_get(keys).await;
            let batch_get_duration = batch_get_start.saturating_elapsed();
            let pairs = match pairs_res {
                Ok(pairs) => pairs,
                Err(e) => {
                    observe_tikv_client_rpc(
                        OP_SNAPSHOT_BATCH_GET_TABLE_ROWS,
                        batch_get_duration,
                        TIKV_RPC_RESULT_ERR,
                    );
                    return Err((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("batch_get: {e:?}"),
                    ));
                }
            };
            observe_tikv_client_rpc(
                OP_SNAPSHOT_BATCH_GET_TABLE_ROWS,
                batch_get_duration,
                TIKV_RPC_RESULT_OK,
            );
            for KvPair(k, v) in pairs {
                let value_len = v.len() as u64;
                table_lookup_bytes = table_lookup_bytes.saturating_add(value_len);
                let key_bytes: &[u8] = (&k).into();
                let Some(suffix) = key_bytes.strip_prefix(row_prefix.as_slice()) else {
                    continue;
                };
                if let Some(&idx) = handle_to_idx.get(suffix) {
                    values_by_idx[idx] = Some(v);
                }
            }

            for (cand, value) in batch.iter().zip(values_by_idx.into_iter()) {
                if rows.len() >= top_k as usize {
                    break;
                }
                let Some(row_value) = value else {
                    continue;
                };

                let column_values = project_row_values_or_empty(row_value, projection.as_ref())
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;

                let mut row = VectorSearchRow::new();
                row.set_handle_bytes(cand.handle.to_vec());
                row.set_distance(cand.distance);
                row.set_column_values(column_values.into());
                rows.push(row);
            }
        }
        let table_lookup_micros = duration_to_micros_u64(table_lookup_start.saturating_elapsed());
        stats.set_table_lookup_micros(table_lookup_micros);
        SPFRESH_SEARCH_STAGE_MICROS
            .with_label_values(&["table_lookup"])
            .observe(table_lookup_micros as f64);
        if table_lookup_batch_get_calls > 0 {
            SPFRESH_TABLE_LOOKUP_BATCH_GET_CALLS.observe(table_lookup_batch_get_calls as f64);
        }

        stats.set_partitions_scanned(search_stats.partition_count as u64);
        stats.set_vectors_scanned(search_stats.vector_count as u64);
        stats.set_table_lookup_keys(table_lookup_keys);
        stats.set_table_lookup_bytes(table_lookup_bytes);

        let mut resp = VectorSearchResponse::new();
        resp.set_rows(rows.into());
        resp.set_stats(stats);
        Ok(resp)
    }

    async fn load_persisted_index_config(
        &self,
        keyspace_id: u32,
        table_id: i64,
        index_id: i64,
    ) -> Result<(Vec<u8>, PersistedIndexConfig), (StatusCode, String)> {
        let key = IndexKey {
            keyspace_id,
            table_id,
            index_id,
        };
        if let Some(value) = self.index_manager.get_index_config_value(key).await {
            let cfg = parse_persisted_config(&value)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            return Ok((value, cfg));
        }

        let prefix = encode_index_key_prefix(keyspace_id, table_id, index_id);
        let config_key = KvStore::index_config_key(&prefix);

        // Index data is always read at the latest snapshot; keep config reads
        // consistent with that behavior.
        const OP_CURRENT_TIMESTAMP: &str = "current_timestamp";
        let read_ts_start = Instant::now_coarse();
        let read_ts_res = self.txn_client.current_timestamp().await;
        let read_ts_duration = read_ts_start.saturating_elapsed();
        let read_ts_result = if read_ts_res.is_ok() {
            TIKV_RPC_RESULT_OK
        } else {
            TIKV_RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP_CURRENT_TIMESTAMP, read_ts_duration, read_ts_result);
        let read_ts = read_ts_res.map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("current_timestamp: {e:?}"),
            )
        })?;
        let mut snapshot = self
            .txn_client
            .snapshot(read_ts, TransactionOptions::new_pessimistic());
        const OP_SNAPSHOT_GET_INDEX_CONFIG: &str = "snapshot_get_index_config";
        let get_start = Instant::now_coarse();
        let value_res = snapshot.get(config_key).await;
        let get_duration = get_start.saturating_elapsed();
        let get_result = if value_res.is_ok() {
            TIKV_RPC_RESULT_OK
        } else {
            TIKV_RPC_RESULT_ERR
        };
        observe_tikv_client_rpc(OP_SNAPSHOT_GET_INDEX_CONFIG, get_duration, get_result);
        let value = value_res.map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("get index config: {e:?}"),
            )
        })?;
        let value =
            value.ok_or_else(|| (StatusCode::NOT_FOUND, "index config not found".to_string()))?;

        let cfg =
            parse_persisted_config(&value).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok((value, cfg))
    }

    async fn open_index(
        &self,
        key: IndexKey,
        init: IndexInitConfig,
    ) -> Result<Arc<spfresh::index_manager::ActiveIndex>, (StatusCode, String)> {
        match self.index_manager.get_or_load(key, init).await {
            Ok(active) => Ok(active),
            Err(IndexManagerError::IndexNotFound) => {
                Err((StatusCode::NOT_FOUND, "index not found".to_string()))
            }
            Err(IndexManagerError::ConfigMismatch) => {
                Err((StatusCode::CONFLICT, "index config mismatch".to_string()))
            }
            Err(IndexManagerError::InvalidArgument(msg)) => Err((StatusCode::BAD_REQUEST, msg)),
            Err(IndexManagerError::Other(err)) => Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("open index: {err}"),
            )),
        }
    }
}

pub(crate) async fn handle_vector_search(
    manager: Arc<VectorSearchManager>,
    parts: Parts,
    body: Bytes,
) -> hyper::Result<Response<Body>> {
    if parts.method != Method::POST {
        return Ok(make_response(
            StatusCode::METHOD_NOT_ALLOWED,
            "method not allowed",
        ));
    }

    let query = parts.uri.query().unwrap_or("");
    let query_pairs: StdHashMap<_, _> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let cluster_id = get_param::<u64>(&query_pairs, "cluster_id").unwrap_or_default();
    if cluster_id != manager.cluster_id {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            format!(
                "cluster id mismatch, got {}, expected {}",
                cluster_id, manager.cluster_id
            ),
        ));
    }

    let timeout_ms = get_param::<u64>(&query_pairs, "timeout_ms");
    let timeout = timeout_ms
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_VECTOR_SEARCH_TIMEOUT);

    let start = Instant::now_coarse();
    let mut req = VectorSearchRequest::new();
    if let Err(err) = req.merge_from_bytes(body.chunk()) {
        return Ok(make_response(
            StatusCode::BAD_REQUEST,
            format!("decode request: {err:?}"),
        ));
    }
    let req_keyspace_id = req.get_keyspace_id();
    let req_table_id = req.get_table_id();
    let req_index_id = req.get_index_id();
    let req_start_ts = req.get_start_ts();
    let req_top_k = req.get_top_k();
    let req_cols = req.required_columns.len();
    let effective_beam =
        effective_base_beam_size(req.get_base_beam_size(), manager.default_base_beam_size);
    let req_query_bytes = req.get_query_vector_f32_le().len();
    let req_query_dims = if req_query_bytes % 4 == 0 {
        Some(req_query_bytes / 4)
    } else {
        None
    };

    if req_top_k > 0 {
        SPFRESH_SEARCH_TOPK.observe(req_top_k as f64);
    }

    let exec_res = tokio::time::timeout(timeout, manager.execute(req, timeout)).await;
    match exec_res {
        Ok(Ok(resp_pb)) => {
            let encode_start = Instant::now_coarse();
            match resp_pb.write_to_bytes() {
                Ok(resp_bytes) => {
                    let encode_micros = duration_to_micros_u64(encode_start.saturating_elapsed());
                    SPFRESH_SEARCH_STAGE_MICROS
                        .with_label_values(&["encode"])
                        .observe(encode_micros as f64);
                    let resp = Response::builder()
                        .status(StatusCode::OK)
                        .header(CONTENT_TYPE, "application/x-protobuf")
                        .body(Body::from(resp_bytes))
                        .unwrap();
                    SPFRESH_SEARCH_REQUESTS_TOTAL
                        .with_label_values(&["ok"])
                        .inc();
                    SPFRESH_SEARCH_MICROS.observe(start.saturating_elapsed().as_micros() as f64);
                    if resp_pb.has_stats() {
                        let s = resp_pb.get_stats();
                        SPFRESH_SEARCH_PARTITIONS_SCANNED
                            .observe(s.get_partitions_scanned() as f64);
                        SPFRESH_SEARCH_VECTORS_SCANNED.observe(s.get_vectors_scanned() as f64);
                        SPFRESH_TABLE_LOOKUP_KEYS.observe(s.get_table_lookup_keys() as f64);
                        SPFRESH_TABLE_LOOKUP_BYTES_TOTAL.inc_by(s.get_table_lookup_bytes());
                    }
                    let total_micros = duration_to_micros_u64(start.saturating_elapsed());
                    if should_log_slow_search(total_micros, manager.slow_search_log_threshold) {
                        let s = resp_pb.get_stats();
                        warn!(
                            "spfresh vector search slow";
                            "duration_micros" => total_micros,
                            "keyspace_id" => req_keyspace_id,
                            "table_id" => req_table_id,
                            "index_id" => req_index_id,
                            "start_ts" => req_start_ts,
                            "top_k" => req_top_k,
                            "dims" => req_query_dims.unwrap_or_default(),
                            "effective_beam" => effective_beam,
                            "required_columns" => req_cols,
                            "permit_micros" => s.get_permit_micros(),
                            "config_micros" => s.get_config_micros(),
                            "index_open_micros" => s.get_index_open_micros(),
                            "search_micros" => s.get_search_micros(),
                            "table_lookup_micros" => s.get_table_lookup_micros(),
                            "tikv_client_rpc_count" => s.get_tikv_client_rpc_count(),
                            "tikv_client_rpc_micros" => s.get_tikv_client_rpc_micros(),
                            "encode_micros" => encode_micros,
                        );
                    }
                    Ok(resp)
                }
                Err(err) => {
                    let encode_micros = duration_to_micros_u64(encode_start.saturating_elapsed());
                    SPFRESH_SEARCH_STAGE_MICROS
                        .with_label_values(&["encode"])
                        .observe(encode_micros as f64);
                    Ok(make_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("encode response: {err:?}"),
                    ))
                }
            }
        }
        Ok(Err((code, msg))) => {
            let status = if code == StatusCode::SERVICE_UNAVAILABLE {
                "throttled"
            } else {
                "err"
            };
            warn!(
                "spfresh vector search failed";
                "status" => code.as_u16(),
                "duration" => ?start.saturating_elapsed(),
                "keyspace_id" => req_keyspace_id,
                "table_id" => req_table_id,
                "index_id" => req_index_id,
                "start_ts" => req_start_ts,
                "top_k" => req_top_k,
                "dims" => req_query_dims.unwrap_or_default(),
                "effective_beam" => effective_beam,
                "required_columns" => req_cols,
                "error" => &msg,
            );
            SPFRESH_SEARCH_REQUESTS_TOTAL
                .with_label_values(&[status])
                .inc();
            SPFRESH_SEARCH_MICROS.observe(start.saturating_elapsed().as_micros() as f64);
            Ok(make_response(code, msg))
        }
        Err(_) => {
            warn!(
                "spfresh vector search timeout";
                "duration" => ?start.saturating_elapsed(),
                "keyspace_id" => req_keyspace_id,
                "table_id" => req_table_id,
                "index_id" => req_index_id,
                "start_ts" => req_start_ts,
                "top_k" => req_top_k,
                "dims" => req_query_dims.unwrap_or_default(),
                "effective_beam" => effective_beam,
                "required_columns" => req_cols,
            );
            SPFRESH_SEARCH_REQUESTS_TOTAL
                .with_label_values(&["timeout"])
                .inc();
            SPFRESH_SEARCH_MICROS.observe(start.saturating_elapsed().as_micros() as f64);
            Ok(make_response(
                StatusCode::SERVICE_UNAVAILABLE,
                "request timeout".to_string(),
            ))
        }
    }
}

fn non_zero_or(value: u32, default: u32) -> u32 {
    if value == 0 { default } else { value }
}

fn duration_to_micros_u64(duration: Duration) -> u64 {
    let micros = duration.as_micros();
    if micros >= u64::MAX as u128 {
        u64::MAX
    } else {
        micros as u64
    }
}

fn parse_query_dims(bytes: &[u8]) -> Result<usize, (StatusCode, String)> {
    if bytes.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "query_vector_f32_le is empty".to_string(),
        ));
    }
    if bytes.len() % 4 != 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "query_vector_f32_le length must be a multiple of 4".to_string(),
        ));
    }
    Ok(bytes.len() / 4)
}

fn validate_dims(expected_dims: usize, query_dims: usize) -> Result<(), (StatusCode, String)> {
    if expected_dims == 0 {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid index: dims must be > 0".to_string(),
        ));
    }
    if expected_dims != query_dims {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "query dims mismatch: expected {}, got {}",
                expected_dims, query_dims
            ),
        ));
    }
    Ok(())
}

fn decode_f32_le_bytes(bytes: &[u8], dims: usize) -> Result<Vec<f32>, (StatusCode, String)> {
    if dims == 0 {
        return Err((
            StatusCode::BAD_REQUEST,
            "query_vector_f32_le is empty".to_string(),
        ));
    }
    let expected_len = dims
        .checked_mul(4)
        .ok_or_else(|| (StatusCode::BAD_REQUEST, "query dims overflow".to_string()))?;
    if bytes.len() != expected_len {
        return Err((
            StatusCode::BAD_REQUEST,
            "query_vector_f32_le length must match dims".to_string(),
        ));
    }

    let mut out = Vec::with_capacity(dims);
    for chunk in bytes.chunks_exact(4) {
        let v = f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        if !v.is_finite() {
            return Err((
                StatusCode::BAD_REQUEST,
                "query vector contains non-finite values".to_string(),
            ));
        }
        out.push(v);
    }
    Ok(out)
}

struct Candidate {
    handle: Bytes,
    distance: f32,
}

async fn search_candidates(
    store: Arc<KvStore>,
    read_ts: Timestamp,
    index: Arc<spfresh::index::Index>,
    metric: DistanceMetric,
    query_vector: Vec<f32>,
    max_results: usize,
    beam_size: usize,
    read_only: bool,
) -> Result<(Vec<Candidate>, spfresh::search_set::SearchStats), String> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    store
        .run_snapshot_transaction_at(
            read_ts,
            Box::new(move |txn| {
                let tx = tx;
                let query_vector = query_vector;
                Box::pin(async move {
                    if read_only {
                        // Skipping `Hints` version validation avoids an extra TiKV `batch_get`
                        // on the hot path when read only.
                        txn.set_search_process_cache_validation(false);
                    }

                    let query_vec = VectorRef::from_f32(&query_vector);
                    let mut opts = SearchOptions::new(beam_size);
                    opts.allow_fixups = !read_only;
                    let mut ctx = SearchContext::new(txn, metric, LEAF_LEVEL);
                    let mut set = SearchSet::new();
                    set.max_results = max_results;
                    set.max_extra_results = 0;
                    set.include_vectors = false;
                    set.return_original_vectors = false;

                    index.search(&mut ctx, query_vec, &mut set, opts).await?;

                    let stats = set.stats.clone();
                    let mut out = Vec::with_capacity(max_results);
                    for res in set.pop_results() {
                        let ChildKey::VectorKey(handle) = res.child_key else {
                            continue;
                        };
                        out.push(Candidate {
                            handle,
                            distance: res.query_distance as f32,
                        });
                    }
                    // Ignore send errors (e.g. caller timed out).
                    let _ = tx.send((out, stats));
                    Ok(())
                })
            }),
        )
        .await
        .map_err(|e| format!("spfresh search snapshot txn: {e}"))?;

    rx.await
        .map_err(|_| "spfresh search result dropped".to_string())
}

fn to_tipb_columns(
    cols: &protobuf::RepeatedField<spfreshpb::ColumnInfo>,
) -> Result<Vec<tipb::ColumnInfo>, (StatusCode, String)> {
    let mut out = Vec::with_capacity(cols.len());
    for src in cols.iter() {
        let mut c = tipb::ColumnInfo::new();
        c.set_column_id(src.get_column_id());
        c.set_tp(src.get_tp());
        c.set_collation(src.get_collation());
        c.set_column_len(src.get_column_len());
        c.set_decimal(src.get_decimal());
        c.set_flag(src.get_flag());
        c.set_elems(src.get_elems().to_vec().into());
        c.set_default_val(src.get_default_val().to_vec());
        c.set_pk_handle(src.get_pk_handle());
        c.set_array(src.get_array());
        out.push(c);
    }
    Ok(out)
}

struct RowProjection {
    col_ids: HashSet<i64>,
    cols: Arc<[tipb::ColumnInfo]>,
}

impl RowProjection {
    fn from_required_columns(
        cols: &protobuf::RepeatedField<spfreshpb::ColumnInfo>,
    ) -> Result<Option<Self>, (StatusCode, String)> {
        if cols.is_empty() {
            return Ok(None);
        }

        let cols = to_tipb_columns(cols)?;
        let col_ids = cols
            .iter()
            .map(|c| c.get_column_id())
            .collect::<HashSet<_>>();
        let cols = Arc::<[tipb::ColumnInfo]>::from(cols);
        Ok(Some(Self { col_ids, cols }))
    }
}

#[inline]
fn project_row_values_or_empty(
    row_value: Value,
    projection: Option<&RowProjection>,
) -> Result<Vec<Vec<u8>>, String> {
    match projection {
        Some(projection) => {
            project_row_values(row_value, &projection.col_ids, projection.cols.clone())
        }
        None => Ok(Vec::new()),
    }
}

fn project_row_values(
    row_value: Value,
    col_ids: &HashSet<i64>,
    cols: Arc<[tipb::ColumnInfo]>,
) -> Result<Vec<Vec<u8>>, String> {
    use tidb_query_datatype::codec::table::cut_row;

    let dict = cut_row(row_value, col_ids, cols.clone()).map_err(|e| format!("cut_row: {e:?}"))?;
    let mut out = Vec::with_capacity(cols.len());
    // Keep the requested order by iterating `cols` rather than `col_ids`.
    for col in cols.iter() {
        let id = col.get_column_id();
        if let Some(v) = dict.get(id) {
            out.push(v.to_vec());
        } else {
            out.push(Vec::new());
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use tidb_query_datatype::codec::datum;

    use super::*;

    #[test]
    fn test_parse_query_dims_rejects_non_multiple_of_4() {
        let err = parse_query_dims(&[0, 1, 2]).err().unwrap();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_decode_f32_le_bytes_rejects_nan() {
        let b = f32::NAN.to_le_bytes();
        let err = decode_f32_le_bytes(&b, 1).err().unwrap();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
    }

    #[test]
    fn test_effective_base_beam_size_uses_worker_default_when_request_is_unset() {
        assert_eq!(effective_base_beam_size(0, 321), 321);
        assert_eq!(effective_base_beam_size(128, 321), 128);
    }

    #[test]
    fn test_effective_oversample_factor_uses_worker_default_when_request_is_unset() {
        assert_eq!(effective_oversample_factor(0, 3), 3);
        assert_eq!(effective_oversample_factor(2, 3), 2);
    }

    #[test]
    fn test_should_log_slow_search_uses_threshold() {
        assert!(should_log_slow_search(200_000, Duration::from_millis(200)));
        assert!(!should_log_slow_search(199_999, Duration::from_millis(200)));
    }

    #[test]
    fn test_vector_search_config_validate_rejects_zero_default_oversample_factor() {
        let cfg = VectorSearchConfig {
            default_oversample_factor: 0,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.default_oversample_factor must be > 0"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_too_large_default_oversample_factor() {
        let cfg = VectorSearchConfig {
            default_oversample_factor: MAX_OVERSAMPLE_FACTOR + 1,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            format!("vector_search.default_oversample_factor must be <= {MAX_OVERSAMPLE_FACTOR}")
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_zero_default_base_beam_size() {
        let cfg = VectorSearchConfig {
            default_base_beam_size: 0,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.default_base_beam_size must be > 0"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_zero_max_keys_per_batch() {
        let cfg = VectorSearchConfig {
            max_keys_per_batch: 0,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.max_keys_per_batch must be > 0"
        );
    }

    #[test]
    fn test_vector_search_config_default_preserves_legacy_defaults() {
        assert_eq!(
            VectorSearchConfig::default().default_oversample_factor,
            DEFAULT_VECTOR_SEARCH_OVERSAMPLE_FACTOR
        );
        assert_eq!(
            VectorSearchConfig::default().default_base_beam_size,
            DEFAULT_VECTOR_SEARCH_BASE_BEAM_SIZE
        );
        assert_eq!(
            VectorSearchConfig::default().slow_search_log_threshold,
            DEFAULT_VECTOR_SEARCH_SLOW_LOG_THRESHOLD
        );
        assert_eq!(
            VectorSearchConfig::default().max_keys_per_batch,
            DEFAULT_VECTOR_SEARCH_MAX_KEYS_PER_BATCH
        );
    }

    #[test]
    fn test_project_row_values_encodes_missing_vs_null() {
        use tidb_query_datatype::codec::datum_codec::{
            ColumnIdDatumEncoder, EvaluableDatumEncoder,
        };

        // Build a v1 row: col 1 = NULL, col 2 = INT(42). col 3 is missing.
        let mut row = Vec::new();
        row.write_column_id_datum(1).unwrap();
        row.write_evaluable_datum_null().unwrap();
        row.write_column_id_datum(2).unwrap();
        row.write_evaluable_datum_int(42, false).unwrap();

        let mut c1 = tipb::ColumnInfo::new();
        c1.set_column_id(1);
        let mut c2 = tipb::ColumnInfo::new();
        c2.set_column_id(2);
        let mut c3 = tipb::ColumnInfo::new();
        c3.set_column_id(3);

        let cols: Arc<[tipb::ColumnInfo]> = vec![c1, c2, c3].into();
        let col_ids = cols
            .iter()
            .map(|c| c.get_column_id())
            .collect::<HashSet<_>>();

        let values = project_row_values(row, &col_ids, cols).unwrap();
        assert_eq!(values.len(), 3);
        assert_eq!(values[0], vec![datum::NIL_FLAG]);
        assert!(!values[1].is_empty());
        assert_eq!(values[2], Vec::<u8>::new());
    }

    #[test]
    fn test_project_row_values_or_empty_skips_cut_row_for_empty_required_columns() {
        use tidb_query_datatype::codec::datum_codec::ColumnIdDatumEncoder;

        // Intentionally produce an invalid row encoding: a column id without a
        // following datum.
        let mut invalid_row = Vec::new();
        invalid_row.write_column_id_datum(1).unwrap();

        let mut c1 = tipb::ColumnInfo::new();
        c1.set_column_id(1);
        let cols: Arc<[tipb::ColumnInfo]> = vec![c1].into();
        let col_ids = cols
            .iter()
            .map(|c| c.get_column_id())
            .collect::<HashSet<_>>();
        let projection = RowProjection { col_ids, cols };

        project_row_values_or_empty(invalid_row.clone(), Some(&projection)).unwrap_err();
        let values = project_row_values_or_empty(invalid_row, None).unwrap();
        assert!(values.is_empty());
    }
}
