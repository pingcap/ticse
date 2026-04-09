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
//! enforced at `/vector_load` ingestion time (see
//! [`spfresh::tikv_row_vector`]). During lookup, this handler reconstructs the
//! full row key under the requested `(keyspace_id, table_id)` prefix, ensuring
//! candidates cannot read arbitrary KV keys.

use std::{
    cmp::Ordering,
    collections::{BinaryHeap, HashMap as StdHashMap},
    sync::Arc,
    time::Duration,
};

use api_version::api_v2::DEFAULT_KEYSPACE_ID;
use bytes::{Buf, Bytes};
use collections::{HashMap, HashMapExt, HashSet};
use dashmap::DashMap;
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
    kvstore::{IndexSearchMetadata, KvStore},
    partition_meta::LEAF_LEVEL,
    search_set::SearchSet,
    tikv_row_vector::encode_table_row_key_prefix,
    txn::{AppliedBaseTs, IndexState},
};
use spfreshpb::{VectorSearchRequest, VectorSearchResponse, VectorSearchRow, VectorSearchStats};
use tikv_client::{KvPair, Timestamp, TimestampExt, TransactionOptions, Value};
use tikv_util::{config::ReadableDuration, time::Instant, warn};
use txn_types::TimeStamp;

use crate::{
    common::{get_param, make_response},
    metrics::{
        SPFRESH_RERANK_CANDIDATES, SPFRESH_RERANK_DIMS_MISMATCH_TOTAL,
        SPFRESH_RERANK_ROWS_MISSING_TOTAL, SPFRESH_RERANK_VECTOR_DECODE_ERRORS_TOTAL,
        SPFRESH_RERANK_VECTOR_MISSING_TOTAL, SPFRESH_SEARCH_MICROS,
        SPFRESH_SEARCH_PARTITIONS_SCANNED, SPFRESH_SEARCH_REQUESTS_TOTAL,
        SPFRESH_SEARCH_STAGE_MICROS, SPFRESH_SEARCH_TOPK, SPFRESH_SEARCH_VECTORS_SCANNED,
        SPFRESH_TABLE_LOOKUP_BATCH_GET_CALLS, SPFRESH_TABLE_LOOKUP_BYTES_TOTAL,
        SPFRESH_TABLE_LOOKUP_KEYS, SPFRESH_TIKV_CLIENT_RPC_DURATION_SECONDS,
        SPFRESH_TIKV_CLIENT_RPC_TOTAL,
    },
    spfresh_index_config::{
        PersistedIndexConfig, build_spfresh_index_options, parse_distance_metric,
        parse_persisted_config,
    },
    worker_limiter::WorkerLimiter,
};

const DEFAULT_VECTOR_SEARCH_TIMEOUT: Duration = Duration::from_secs(20);

// Defensive limits. These are intentionally conservative and can be tuned once
// we have production feedback.
const MAX_TOP_K: u32 = 1024;
const MAX_QUERY_DIMS: usize = 4096;
const MAX_REQUIRED_COLUMNS: usize = 256;
const MAX_OVERSAMPLE_FACTOR: f64 = 16.0;
// Best-effort default tuned for `make search-1m-local` (1M / 768D / top_k=100 /
// beam=512) to preserve recall>=0.95 while reducing rerank key count.
const DEFAULT_VECTOR_SEARCH_OVERSAMPLE_FACTOR: f64 = 1.5;
const DEFAULT_VECTOR_SEARCH_BASE_BEAM_SIZE: u32 = 512;
const DEFAULT_VECTOR_SEARCH_MAX_RERANK_CANDIDATES: usize = 4096;
// Default to a larger batch size to avoid issuing multiple sequential
// `snapshot.batch_get` calls under common settings (e.g. top_k=100,
// oversample_factor=2 => 200 candidates).
const DEFAULT_VECTOR_SEARCH_MAX_KEYS_PER_BATCH: usize = 512;
const DEFAULT_VECTOR_SEARCH_SLOW_LOG_THRESHOLD: ReadableDuration = ReadableDuration::millis(200);
const DEFAULT_VECTOR_SEARCH_MAX_START_TS_AGE_MS: u64 = 60_000;

const TIKV_RPC_RESULT_OK: &str = "ok";
const TIKV_RPC_RESULT_ERR: &str = "err";
const ERR_HISTORICAL_START_TS: &str = "historical start_ts is not supported; use latest start_ts";
const ERR_INDEX_BUILDING: &str = "index building; finalize not completed";
const ERR_INDEX_NEEDS_REBUILD: &str = "index needs rebuild; run rebuild";
const ERR_INDEX_STATE_MISSING: &str = "index state missing; finalize not completed";
const ERR_APPLIED_BASE_TS_MISSING: &str = "applied base ts missing; index not initialized";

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
    pub default_oversample_factor: f64,

    /// Caps the number of rough candidates that will be reranked via table
    /// lookup per request.
    pub max_rerank_candidates: usize,

    /// Default search beam used when `VectorSearchRequest.base_beam_size` is 0.
    pub default_base_beam_size: u32,

    /// Slow-search log threshold for `/vector_search`.
    pub slow_search_log_threshold: ReadableDuration,

    /// Reject requests whose `start_ts` is older than this guardrail.
    pub max_start_ts_age_ms: u64,

    /// Max row keys fetched in each batch_get during table lookup.
    pub max_keys_per_batch: usize,
}

impl Default for VectorSearchConfig {
    fn default() -> Self {
        Self {
            default_oversample_factor: DEFAULT_VECTOR_SEARCH_OVERSAMPLE_FACTOR,
            max_rerank_candidates: DEFAULT_VECTOR_SEARCH_MAX_RERANK_CANDIDATES,
            default_base_beam_size: DEFAULT_VECTOR_SEARCH_BASE_BEAM_SIZE,
            slow_search_log_threshold: DEFAULT_VECTOR_SEARCH_SLOW_LOG_THRESHOLD,
            max_start_ts_age_ms: DEFAULT_VECTOR_SEARCH_MAX_START_TS_AGE_MS,
            max_keys_per_batch: DEFAULT_VECTOR_SEARCH_MAX_KEYS_PER_BATCH,
        }
    }
}

impl VectorSearchConfig {
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        if !self.default_oversample_factor.is_finite() {
            return Err("vector_search.default_oversample_factor must be finite".into());
        }
        if self.default_oversample_factor == 0.0 {
            return Err("vector_search.default_oversample_factor must be > 0".into());
        }
        if self.default_oversample_factor < 1.0 {
            return Err("vector_search.default_oversample_factor must be >= 1".into());
        }
        if self.default_oversample_factor > MAX_OVERSAMPLE_FACTOR {
            return Err(format!(
                "vector_search.default_oversample_factor must be <= {MAX_OVERSAMPLE_FACTOR}"
            )
            .into());
        }
        if self.max_rerank_candidates == 0 {
            return Err("vector_search.max_rerank_candidates must be > 0".into());
        }
        if self.max_rerank_candidates < MAX_TOP_K as usize {
            return Err(
                format!("vector_search.max_rerank_candidates must be >= {MAX_TOP_K}").into(),
            );
        }
        if self.default_base_beam_size == 0 {
            return Err("vector_search.default_base_beam_size must be > 0".into());
        }
        if self.max_start_ts_age_ms == 0 {
            return Err("vector_search.max_start_ts_age_ms must be > 0".into());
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
    requested_oversample_factor: f64,
    default_oversample_factor: f64,
) -> f64 {
    if requested_oversample_factor != 0.0 {
        return requested_oversample_factor;
    }

    default_oversample_factor
}

#[inline]
fn compute_rough_candidates(top_k: u32, oversample: f64) -> Option<usize> {
    if !oversample.is_finite() || oversample < 0.0 {
        return None;
    }
    let rough = ((top_k as f64) * oversample).ceil();
    if !rough.is_finite() || rough > (usize::MAX as f64) {
        return None;
    }
    Some(rough as usize)
}

#[inline]
fn should_log_slow_search(total_micros: u64, slow_search_log_threshold: Duration) -> bool {
    total_micros >= duration_to_micros_u64(slow_search_log_threshold)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SearchSnapshotPlan {
    index_search_ts: u64,
    table_lookup_ts: u64,
    applied_base_ts: u64,
}

fn validate_start_ts_freshness(
    start_ts: u64,
    now_ms: u64,
    max_start_ts_age_ms: u64,
) -> Result<(), (StatusCode, String)> {
    let start_ts_ms = TimeStamp::new(start_ts).physical();
    let age_ms = now_ms.saturating_sub(start_ts_ms);
    if age_ms > max_start_ts_age_ms {
        return Err((StatusCode::BAD_REQUEST, ERR_HISTORICAL_START_TS.to_string()));
    }
    Ok(())
}

fn select_search_snapshot_plan(
    index_search_ts: u64,
    meta: IndexSearchMetadata,
) -> Result<SearchSnapshotPlan, (StatusCode, String)> {
    match meta.index_state {
        Some(IndexState::Ready) => {}
        Some(IndexState::Building) => {
            return Err((StatusCode::CONFLICT, ERR_INDEX_BUILDING.to_string()));
        }
        Some(IndexState::NeedsRebuild) => {
            return Err((StatusCode::CONFLICT, ERR_INDEX_NEEDS_REBUILD.to_string()));
        }
        None => {
            return Err((StatusCode::CONFLICT, ERR_INDEX_STATE_MISSING.to_string()));
        }
    }

    let AppliedBaseTs(applied_base_ts) = meta.applied_base_ts.ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            ERR_APPLIED_BASE_TS_MISSING.to_string(),
        )
    })?;

    Ok(SearchSnapshotPlan {
        index_search_ts,
        table_lookup_ts: applied_base_ts,
        applied_base_ts,
    })
}

pub(crate) struct VectorSearchManager {
    cluster_id: u64,
    txn_client: tikv_client::TransactionClient,
    index_manager: IndexManager,
    worker_limiter: WorkerLimiter,
    default_oversample_factor: f64,
    max_rerank_candidates: usize,
    default_base_beam_size: u32,
    slow_search_log_threshold: Duration,
    max_start_ts_age_ms: u64,
    max_keys_per_batch: usize,

    /// Derived parsed config cache: `(keyspace_id, table_id, index_id) ->
    /// vector_column_id`.
    ///
    /// We avoid parsing the persisted JSON config for every `/vector_search`
    /// request by caching the value after the index is first opened or loaded.
    vector_column_id_cache: DashMap<IndexKey, i64>,
}

impl VectorSearchManager {
    pub(crate) fn new(
        cluster_id: u64,
        txn_client: tikv_client::TransactionClient,
        index_manager: IndexManager,
        worker_limiter: WorkerLimiter,
        default_oversample_factor: f64,
        max_rerank_candidates: usize,
        default_base_beam_size: u32,
        slow_search_log_threshold: Duration,
        max_start_ts_age_ms: u64,
        max_keys_per_batch: usize,
    ) -> Self {
        Self {
            cluster_id,
            txn_client,
            index_manager,
            worker_limiter,
            default_oversample_factor,
            max_rerank_candidates,
            default_base_beam_size,
            slow_search_log_threshold,
            max_start_ts_age_ms,
            max_keys_per_batch,
            vector_column_id_cache: DashMap::default(),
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

        let requested_oversample_factor = req.get_oversample_factor();
        if !requested_oversample_factor.is_finite() {
            return Err((
                StatusCode::BAD_REQUEST,
                "oversample_factor must be finite".to_string(),
            ));
        }
        if requested_oversample_factor < 0.0 {
            return Err((
                StatusCode::BAD_REQUEST,
                "oversample_factor must be >= 0".to_string(),
            ));
        }
        if requested_oversample_factor != 0.0 && requested_oversample_factor < 1.0 {
            return Err((
                StatusCode::BAD_REQUEST,
                "oversample_factor must be >= 1 when set".to_string(),
            ));
        }
        if requested_oversample_factor > MAX_OVERSAMPLE_FACTOR {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "oversample_factor too large: {requested_oversample_factor} > {MAX_OVERSAMPLE_FACTOR}"
                ),
            ));
        }
        let oversample = effective_oversample_factor(
            requested_oversample_factor,
            self.default_oversample_factor,
        );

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
        let index_search_ts = Timestamp::from_version(req.get_start_ts());
        validate_start_ts_freshness(
            req.get_start_ts(),
            TimeStamp::physical_now(),
            self.max_start_ts_age_ms,
        )?;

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

        let (active, metric, query_vector, read_only, vector_column_id) = if let Some(active) =
            loaded
        {
            let index_open_micros = duration_to_micros_u64(loaded_start.saturating_elapsed());
            stats.set_index_open_micros(index_open_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["index_open_hit"])
                .observe(index_open_micros as f64);

            let config_start = Instant::now_coarse();
            validate_dims(active.index.dims(), query_dims)?;

            let query_vector = Arc::new(decode_f32_le_bytes(&query_vector_f32_le, query_dims)?);
            let read_only = req.get_read_only();
            let metric = active.index.distance_metric();
            let vector_column_id = self
                .vector_column_id(index_key, index_search_ts.clone())
                .await?;

            let config_micros = duration_to_micros_u64(config_start.saturating_elapsed());
            stats.set_config_micros(config_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["config"])
                .observe(config_micros as f64);

            (active, metric, query_vector, read_only, vector_column_id)
        } else {
            // Cold path: load persisted index config (must exist) and open the
            // index in read-only mode.
            let config_start = Instant::now_coarse();
            let (cfg_value, cfg) = self
                .load_persisted_index_config(
                    index_search_ts.clone(),
                    index_key.keyspace_id,
                    index_key.table_id,
                    index_key.index_id,
                )
                .await?;

            validate_dims(cfg.dims, query_dims)?;

            let read_only = req.get_read_only();

            let metric = parse_distance_metric(&cfg.distance_metric)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let query_vector = Arc::new(decode_f32_le_bytes(&query_vector_f32_le, query_dims)?);
            let options = build_spfresh_index_options(&cfg.index_options)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let config_micros = duration_to_micros_u64(config_start.saturating_elapsed());
            stats.set_config_micros(config_micros);
            SPFRESH_SEARCH_STAGE_MICROS
                .with_label_values(&["config"])
                .observe(config_micros as f64);

            let vector_column_id = cfg.vector_column_id;

            let open_index_start = Instant::now_coarse();
            let active = self
                .open_index(
                    index_key,
                    IndexInitConfig {
                        dims: cfg.dims,
                        distance_metric: metric,
                        seed: cfg.seed,
                        vector_column_id,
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

            self.vector_column_id_cache
                .insert(index_key, vector_column_id);

            (active, metric, query_vector, read_only, vector_column_id)
        };

        let meta_get_start = Instant::now_coarse();
        let meta = active
            .kv_store
            .get_search_metadata_at(index_search_ts.clone())
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("get search metadata: {e}"),
                )
            })?;
        let meta_get_micros = duration_to_micros_u64(meta_get_start.saturating_elapsed());
        SPFRESH_SEARCH_STAGE_MICROS
            .with_label_values(&["meta_get"])
            .observe(meta_get_micros as f64);
        let search_plan = select_search_snapshot_plan(req.get_start_ts(), meta)?;

        let rough_candidates = compute_rough_candidates(top_k, oversample)
            .ok_or_else(|| (StatusCode::BAD_REQUEST, "top_k overflow".to_string()))?;
        let max_results = rough_candidates.min(self.max_rerank_candidates);

        let search_start = Instant::now_coarse();
        let (mut candidates, search_stats) = search_candidates(
            active.kv_store.clone(),
            index_search_ts.clone(),
            active.index.clone(),
            metric,
            query_vector.clone(),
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

        prune_rerank_candidates(&mut candidates, top_k as usize);
        SPFRESH_RERANK_CANDIDATES.observe(candidates.len() as f64);

        let projection = RowProjection::from_required_columns(&req.required_columns)?;

        // Table lookup uses the explicit base-table watermark persisted by the
        // incremental updater. We never silently fall back to `start_ts`
        // because the index may lag behind the request snapshot.
        let table_lookup_start = Instant::now_coarse();
        let mut snapshot = self.txn_client.snapshot(
            Timestamp::from_version(search_plan.table_lookup_ts),
            TransactionOptions::new_pessimistic(),
        );

        let mut reranker = ExactReranker::new(
            metric,
            query_vector.as_slice(),
            vector_column_id,
            top_k as usize,
            projection.as_ref(),
        );

        let row_prefix = encode_table_row_key_prefix(req.get_keyspace_id(), req.get_table_id());
        let mut table_lookup_keys = 0u64;
        let mut table_lookup_bytes = 0u64;
        let mut table_lookup_batch_get_calls = 0u64;

        let rerank_start = Instant::now_coarse();
        for batch in candidates.chunks(self.max_keys_per_batch) {
            // Construct row keys for this batch and map handle -> batch idx.
            let mut handle_to_idx: HashMap<&[u8], usize> = HashMap::with_capacity(batch.len());
            let mut keys = Vec::with_capacity(batch.len());
            for (i, cand) in batch.iter().enumerate() {
                handle_to_idx.insert(cand.handle.as_ref(), i);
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
                reranker.offer_candidate(cand.handle.clone(), value, cand.lower_bound());
            }
        }

        let rerank_micros = duration_to_micros_u64(rerank_start.saturating_elapsed());
        SPFRESH_SEARCH_STAGE_MICROS
            .with_label_values(&["rerank"])
            .observe(rerank_micros as f64);

        let (rows, rerank_counters) = reranker
            .finish()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;

        if rerank_counters.rows_missing > 0 {
            SPFRESH_RERANK_ROWS_MISSING_TOTAL.inc_by(rerank_counters.rows_missing);
        }
        if rerank_counters.vector_missing > 0 {
            SPFRESH_RERANK_VECTOR_MISSING_TOTAL.inc_by(rerank_counters.vector_missing);
        }
        if rerank_counters.vector_decode_errors > 0 {
            SPFRESH_RERANK_VECTOR_DECODE_ERRORS_TOTAL.inc_by(rerank_counters.vector_decode_errors);
        }
        if rerank_counters.dims_mismatch > 0 {
            SPFRESH_RERANK_DIMS_MISMATCH_TOTAL.inc_by(rerank_counters.dims_mismatch);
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

    async fn vector_column_id(
        &self,
        key: IndexKey,
        read_ts: Timestamp,
    ) -> Result<i64, (StatusCode, String)> {
        if let Some(entry) = self.vector_column_id_cache.get(&key) {
            return Ok(*entry.value());
        }

        // Prefer the in-process IndexManager cache (populated after the index is
        // loaded/opened) to avoid an extra TiKV read.
        if let Some(value) = self.index_manager.get_index_config_value(key).await {
            let cfg = parse_persisted_config(&value)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let vector_column_id = cfg.vector_column_id;
            self.vector_column_id_cache.insert(key, vector_column_id);
            return Ok(vector_column_id);
        }

        // Fall back to reading persisted config from TiKV (should be rare).
        let (_value, cfg) = self
            .load_persisted_index_config(read_ts, key.keyspace_id, key.table_id, key.index_id)
            .await?;
        let vector_column_id = cfg.vector_column_id;
        self.vector_column_id_cache.insert(key, vector_column_id);
        Ok(vector_column_id)
    }

    async fn load_persisted_index_config(
        &self,
        read_ts: Timestamp,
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

        // Use the request snapshot to avoid an extra `current_timestamp` RPC on
        // the cold path and keep config reads aligned with the search snapshot.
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

// RaBitQ bound checks are verified with a small floating-point tolerance, so
// every lower-bound consumer keeps the same slack to stay conservative.
const ROUGH_BOUND_NUMERIC_SLACK: f64 = 1e-6;

#[inline]
fn conservative_rough_lower_bound(query_distance: f64, error_bound: f64) -> Option<f64> {
    let lower = query_distance - error_bound - ROUGH_BOUND_NUMERIC_SLACK;
    lower.is_finite().then_some(lower)
}

#[derive(Clone, Debug)]
struct RoughCandidate {
    handle: Bytes,
    query_distance: f64,
    error_bound: f64,
}

impl RoughCandidate {
    #[inline]
    fn lower_bound(&self) -> Option<f64> {
        conservative_rough_lower_bound(self.query_distance, self.error_bound)
    }
}

#[derive(Default, Debug, Clone, Copy)]
struct ExactRerankCounters {
    rows_missing: u64,
    vector_missing: u64,
    vector_decode_errors: u64,
    dims_mismatch: u64,
}

#[derive(Debug)]
struct RerankHeapEntry {
    distance: f64,
    handle: Bytes,
    row_value: Option<Value>,
}

impl PartialEq for RerankHeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.distance == other.distance && self.handle.as_ref() == other.handle.as_ref()
    }
}

impl Eq for RerankHeapEntry {}

impl PartialOrd for RerankHeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RerankHeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // `BinaryHeap` keeps the greatest item at the top. We use exact
        // distance (smaller is better) so the heap head represents the current
        // worst match and can be replaced when a better candidate arrives.
        match self
            .distance
            .partial_cmp(&other.distance)
            .unwrap_or(Ordering::Equal)
        {
            Ordering::Equal => self.handle.as_ref().cmp(other.handle.as_ref()),
            ord => ord,
        }
    }
}

struct ExactReranker<'a> {
    metric: DistanceMetric,
    query: &'a [f32],
    vector_column_id: i64,
    top_k: usize,
    projection: Option<&'a RowProjection>,
    heap: BinaryHeap<RerankHeapEntry>,
    counters: ExactRerankCounters,
    /// Scratch buffer used to realign misaligned vector payloads so we can
    /// reuse the SIMD distance implementations in `spfresh::vector`.
    aligned_scratch: Vec<f32>,
}

impl<'a> ExactReranker<'a> {
    fn new(
        metric: DistanceMetric,
        query: &'a [f32],
        vector_column_id: i64,
        top_k: usize,
        projection: Option<&'a RowProjection>,
    ) -> Self {
        let aligned_scratch = vec![0.0f32; query.len()];
        Self {
            metric,
            query,
            vector_column_id,
            top_k,
            projection,
            heap: BinaryHeap::with_capacity(top_k),
            counters: ExactRerankCounters::default(),
            aligned_scratch,
        }
    }

    #[inline]
    fn measure_distance_misaligned(&mut self, data_bytes: &[u8]) -> Option<f64> {
        if data_bytes.len() != self.query.len().saturating_mul(4) {
            return None;
        }

        // Copy raw bytes into an aligned `Vec<f32>` so we can use the SIMD
        // distance implementations. This is usually faster than doing
        // per-element `read_unaligned()` in a scalar loop.
        debug_assert_eq!(self.aligned_scratch.len(), self.query.len());
        let dst = unsafe {
            std::slice::from_raw_parts_mut(
                self.aligned_scratch.as_mut_ptr() as *mut u8,
                data_bytes.len(),
            )
        };
        dst.copy_from_slice(data_bytes);

        Some(spfresh::vector::measure_distance(
            self.metric,
            VectorRef::from_f32(self.query),
            VectorRef::from_f32(&self.aligned_scratch),
        ))
    }

    #[inline]
    fn should_skip_candidate(&self, handle: &[u8], rough_lower_bound: Option<f64>) -> bool {
        if self.heap.len() < self.top_k {
            return false;
        }

        let Some(lower_bound) = rough_lower_bound else {
            return false;
        };
        let Some(worst) = self.heap.peek() else {
            return false;
        };

        // Exact rerank sorts by distance, then handle bytes. If the
        // conservative rough lower bound is already worse than the current
        // worst exact result (or ties it but loses the handle tie-break), this
        // row can never enter top-k.
        lower_bound > worst.distance
            || (lower_bound == worst.distance && handle >= worst.handle.as_ref())
    }

    fn offer_candidate(
        &mut self,
        handle: Bytes,
        row_value: Option<Value>,
        rough_lower_bound: Option<f64>,
    ) {
        let Some(row_value) = row_value else {
            self.counters.rows_missing = self.counters.rows_missing.saturating_add(1);
            return;
        };

        if self.should_skip_candidate(handle.as_ref(), rough_lower_bound) {
            return;
        }

        let vector_payload = match spfresh::tikv_row_vector::extract_vector_payload(
            &row_value,
            self.vector_column_id,
        ) {
            Ok(Some(payload)) => payload,
            Ok(None) => {
                self.counters.vector_missing = self.counters.vector_missing.saturating_add(1);
                return;
            }
            Err(_) => {
                self.counters.vector_decode_errors =
                    self.counters.vector_decode_errors.saturating_add(1);
                return;
            }
        };

        let decoded = match spfresh::tikv_row_vector::decode_vector_payload(vector_payload) {
            Ok(decoded) => decoded,
            Err(_) => {
                self.counters.vector_decode_errors =
                    self.counters.vector_decode_errors.saturating_add(1);
                return;
            }
        };

        if decoded.len != self.query.len() {
            self.counters.dims_mismatch = self.counters.dims_mismatch.saturating_add(1);
            return;
        }

        let distance = match decoded.aligned {
            Some(aligned) => spfresh::vector::measure_distance(
                self.metric,
                VectorRef::from_f32(self.query),
                VectorRef::from_f32(aligned),
            ),
            None => self
                .measure_distance_misaligned(decoded.data_bytes)
                .unwrap_or(f64::INFINITY),
        };

        if !distance.is_finite() {
            self.counters.vector_decode_errors =
                self.counters.vector_decode_errors.saturating_add(1);
            return;
        }

        if self.heap.len() < self.top_k {
            self.heap.push(RerankHeapEntry {
                distance,
                handle,
                row_value: self.projection.is_some().then_some(row_value),
            });
            return;
        }

        let Some(worst) = self.heap.peek() else {
            return;
        };
        if distance < worst.distance
            || (distance == worst.distance && handle.as_ref() < worst.handle.as_ref())
        {
            let _ = self.heap.pop();
            self.heap.push(RerankHeapEntry {
                distance,
                handle,
                row_value: self.projection.is_some().then_some(row_value),
            });
        }
    }

    fn finish(self) -> Result<(Vec<VectorSearchRow>, ExactRerankCounters), String> {
        let mut entries = self.heap.into_vec();
        entries.sort_by(|a, b| {
            a.distance
                .partial_cmp(&b.distance)
                .unwrap_or(Ordering::Equal)
                .then_with(|| a.handle.as_ref().cmp(b.handle.as_ref()))
        });

        let mut rows = Vec::with_capacity(entries.len());
        for entry in entries.into_iter() {
            let mut row = VectorSearchRow::new();
            row.set_handle_bytes(entry.handle.to_vec());
            row.set_distance(entry.distance as f32);

            let column_values = match self.projection {
                Some(projection) => {
                    let value = entry
                        .row_value
                        .expect("row_value must be present when projection is enabled");
                    project_row_values(value, &projection.col_ids, projection.cols.clone())?
                }
                None => Vec::new(),
            };
            row.set_column_values(column_values.into());
            rows.push(row);
        }
        Ok((rows, self.counters))
    }
}

/// Prunes rerank candidates using conservative distance bounds.
///
/// `candidates` must be sorted by increasing rough distance (as returned by
/// `SearchSet::pop_results`). We keep candidates whose conservative lower
/// bound (`dist - bound`) may overlap the conservative top-k upper bound.
///
/// This reduces table lookups while preserving correctness as long as bounds
/// are sound.
fn prune_rerank_candidates(candidates: &mut Vec<RoughCandidate>, top_k: usize) {
    if top_k == 0 {
        return;
    }

    let k = top_k.min(candidates.len());
    if candidates.len() <= k {
        return;
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    struct TotalF64(f64);

    impl Eq for TotalF64 {}

    impl PartialOrd for TotalF64 {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for TotalF64 {
        fn cmp(&self, other: &Self) -> Ordering {
            self.0.total_cmp(&other.0)
        }
    }

    // Let `threshold_upper` be the k-th smallest upper bound across all
    // candidates. If a candidate's lower bound is above this value, then at
    // least `k` other candidates are guaranteed to have exact distances below
    // it, so the candidate cannot be in the final exact top-k.
    let mut heap: BinaryHeap<TotalF64> = BinaryHeap::with_capacity(k);
    for cand in candidates.iter() {
        let mut upper = cand.query_distance + cand.error_bound;
        if upper.is_nan() {
            upper = f64::INFINITY;
        }

        if heap.len() < k {
            heap.push(TotalF64(upper));
            continue;
        }

        let threshold = heap.peek().map(|v| v.0).unwrap_or(f64::INFINITY);
        if upper < threshold {
            let _ = heap.pop();
            heap.push(TotalF64(upper));
        }
    }
    let mut threshold_upper = heap.peek().map(|v| v.0).unwrap_or(f64::INFINITY);
    if threshold_upper.is_nan() {
        threshold_upper = f64::INFINITY;
    }

    let mut write = 0;
    for idx in 0..candidates.len() {
        let lower = conservative_rough_lower_bound(
            candidates[idx].query_distance,
            candidates[idx].error_bound,
        )
        .unwrap_or(f64::NEG_INFINITY);
        if lower <= threshold_upper {
            if idx != write {
                candidates.swap(write, idx);
            }
            write += 1;
        }
    }
    // `threshold_upper` is computed from the k-th smallest upper bound, so at
    // least k candidates must survive the lower-bound filter under sound
    // bounds. Keep the fallback assertion implicit and simply avoid
    // panicking/underflowing in release builds.
    candidates.truncate(write.max(k));
}

async fn search_candidates(
    store: Arc<KvStore>,
    read_ts: Timestamp,
    index: Arc<spfresh::index::Index>,
    metric: DistanceMetric,
    query_vector: Arc<Vec<f32>>,
    max_results: usize,
    beam_size: usize,
    read_only: bool,
) -> Result<(Vec<RoughCandidate>, spfresh::search_set::SearchStats), String> {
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

                    let query_vec = VectorRef::from_f32(query_vector.as_slice());
                    let mut opts = SearchOptions::new(beam_size);
                    opts.allow_fixups = !read_only;
                    let mut ctx = SearchContext::new(txn, metric, LEAF_LEVEL);
                    let mut set = SearchSet::new();
                    // Ask SPFresh for the best `max_results` rough candidates.
                    set.include_vectors = false;
                    set.max_results = max_results;

                    index.search(&mut ctx, query_vec, &mut set, opts).await?;

                    let stats = set.stats.clone();
                    let mut out = Vec::with_capacity(max_results);
                    for res in set.pop_results() {
                        let ChildKey::VectorKey(handle) = res.child_key else {
                            continue;
                        };
                        out.push(RoughCandidate {
                            handle,
                            query_distance: res.query_distance,
                            error_bound: res.error_bound,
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

#[cfg(test)]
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

    fn rough(handle: &'static [u8], query_distance: f64, error_bound: f64) -> RoughCandidate {
        RoughCandidate {
            handle: Bytes::from_static(handle),
            query_distance,
            error_bound,
        }
    }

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
    fn test_prune_rerank_candidates_keeps_only_maybe_topk() {
        let mut candidates = vec![
            rough(b"a", 1.0, 0.1),
            rough(b"b", 1.05, 0.2),
            rough(b"c", 1.3, 0.0),
            rough(b"d", 1.4, 0.3),
            rough(b"e", 2.0, 1.0),
            rough(b"f", 2.1, 0.7),
        ];

        prune_rerank_candidates(&mut candidates, 2);

        let mut handles: Vec<Vec<u8>> = candidates.iter().map(|c| c.handle.to_vec()).collect();
        handles.sort();
        assert_eq!(
            handles,
            vec![b"a".to_vec(), b"b".to_vec(), b"d".to_vec(), b"e".to_vec()]
        );
    }

    #[test]
    fn test_prune_rerank_candidates_keeps_within_bound_slack() {
        let mut candidates = vec![
            rough(b"a", 1.0, 0.0),
            rough(b"b", 1.0 + 5e-7, 0.0),
            rough(b"c", 2.0, 0.0),
        ];

        prune_rerank_candidates(&mut candidates, 1);

        let mut handles: Vec<Vec<u8>> = candidates.iter().map(|c| c.handle.to_vec()).collect();
        handles.sort();
        assert_eq!(handles, vec![b"a".to_vec(), b"b".to_vec()]);
    }

    #[test]
    fn test_effective_base_beam_size_uses_worker_default_when_request_is_unset() {
        assert_eq!(effective_base_beam_size(0, 321), 321);
        assert_eq!(effective_base_beam_size(128, 321), 128);
    }

    #[test]
    fn test_effective_oversample_factor_uses_worker_default_when_request_is_unset() {
        assert_eq!(effective_oversample_factor(0.0, 1.5), 1.5);
        assert_eq!(effective_oversample_factor(2.0, 1.5), 2.0);
    }

    #[test]
    fn test_should_log_slow_search_uses_threshold() {
        assert!(should_log_slow_search(200_000, Duration::from_millis(200)));
        assert!(!should_log_slow_search(199_999, Duration::from_millis(200)));
    }

    #[test]
    fn test_validate_start_ts_freshness_rejects_stale_request() {
        let err = validate_start_ts_freshness(TimeStamp::compose(1_000, 7).into_inner(), 1_061, 60)
            .unwrap_err();
        assert_eq!(err.0, StatusCode::BAD_REQUEST);
        assert_eq!(err.1, ERR_HISTORICAL_START_TS);
    }

    #[test]
    fn test_select_search_snapshot_plan_rejects_building() {
        let err = select_search_snapshot_plan(
            123,
            IndexSearchMetadata {
                applied_base_ts: Some(AppliedBaseTs(100)),
                index_state: Some(IndexState::Building),
            },
        )
        .unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1, ERR_INDEX_BUILDING);
    }

    #[test]
    fn test_select_search_snapshot_plan_rejects_needs_rebuild() {
        let err = select_search_snapshot_plan(
            123,
            IndexSearchMetadata {
                applied_base_ts: Some(AppliedBaseTs(100)),
                index_state: Some(IndexState::NeedsRebuild),
            },
        )
        .unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1, ERR_INDEX_NEEDS_REBUILD);
    }

    #[test]
    fn test_select_search_snapshot_plan_rejects_missing_applied_base_ts() {
        let err = select_search_snapshot_plan(
            123,
            IndexSearchMetadata {
                applied_base_ts: None,
                index_state: Some(IndexState::Ready),
            },
        )
        .unwrap_err();
        assert_eq!(err.0, StatusCode::NOT_FOUND);
        assert_eq!(err.1, ERR_APPLIED_BASE_TS_MISSING);
    }

    #[test]
    fn test_select_search_snapshot_plan_rejects_missing_index_state() {
        let err = select_search_snapshot_plan(
            123,
            IndexSearchMetadata {
                applied_base_ts: Some(AppliedBaseTs(100)),
                index_state: None,
            },
        )
        .unwrap_err();
        assert_eq!(err.0, StatusCode::CONFLICT);
        assert_eq!(err.1, ERR_INDEX_STATE_MISSING);
    }

    #[test]
    fn test_select_search_snapshot_plan_uses_applied_base_ts_for_table_lookup() {
        let plan = select_search_snapshot_plan(
            123,
            IndexSearchMetadata {
                applied_base_ts: Some(AppliedBaseTs(88)),
                index_state: Some(IndexState::Ready),
            },
        )
        .unwrap();
        assert_eq!(
            plan,
            SearchSnapshotPlan {
                index_search_ts: 123,
                table_lookup_ts: 88,
                applied_base_ts: 88,
            }
        );
    }

    #[test]
    fn test_compute_rough_candidates_applies_ceil_factor() {
        assert_eq!(compute_rough_candidates(100, 1.5), Some(150));
        assert_eq!(compute_rough_candidates(101, 1.5), Some(152));
    }

    #[test]
    fn test_vector_search_config_validate_rejects_zero_default_oversample_factor() {
        let cfg = VectorSearchConfig {
            default_oversample_factor: 0.0,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.default_oversample_factor must be > 0"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_default_oversample_factor_below_1() {
        let cfg = VectorSearchConfig {
            default_oversample_factor: 0.5,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.default_oversample_factor must be >= 1"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_non_finite_default_oversample_factor() {
        let cfg = VectorSearchConfig {
            default_oversample_factor: f64::NAN,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.default_oversample_factor must be finite"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_too_large_default_oversample_factor() {
        let cfg = VectorSearchConfig {
            default_oversample_factor: MAX_OVERSAMPLE_FACTOR + 0.1,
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
    fn test_vector_search_config_validate_rejects_zero_max_start_ts_age_ms() {
        let cfg = VectorSearchConfig {
            max_start_ts_age_ms: 0,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.max_start_ts_age_ms must be > 0"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_zero_max_rerank_candidates() {
        let cfg = VectorSearchConfig {
            max_rerank_candidates: 0,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "vector_search.max_rerank_candidates must be > 0"
        );
    }

    #[test]
    fn test_vector_search_config_validate_rejects_small_max_rerank_candidates() {
        let cfg = VectorSearchConfig {
            max_rerank_candidates: (MAX_TOP_K as usize) - 1,
            ..VectorSearchConfig::default()
        };
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            format!("vector_search.max_rerank_candidates must be >= {MAX_TOP_K}")
        );
    }

    #[test]
    fn test_vector_search_config_default_matches_worker_defaults() {
        assert_eq!(
            VectorSearchConfig::default().default_oversample_factor,
            DEFAULT_VECTOR_SEARCH_OVERSAMPLE_FACTOR
        );
        assert_eq!(
            VectorSearchConfig::default().max_rerank_candidates,
            DEFAULT_VECTOR_SEARCH_MAX_RERANK_CANDIDATES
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
            VectorSearchConfig::default().max_start_ts_age_ms,
            DEFAULT_VECTOR_SEARCH_MAX_START_TS_AGE_MS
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

    #[test]
    fn test_extract_vector_payload_from_row_v2() {
        use tidb_query_datatype::{
            codec::{
                data_type::ScalarValue,
                mysql::VectorFloat32,
                row::v2::encoder_for_test::{Column, RowEncoder},
            },
            expr::EvalContext,
        };

        let vec = VectorFloat32::copy_from_f32(&[1.0, 2.0, 3.0]);
        let cols = vec![
            Column::new(1, 7),
            Column::new(2, ScalarValue::VectorFloat32(Some(vec))),
        ];

        let mut row = Vec::new();
        row.write_row(&mut EvalContext::default(), cols).unwrap();

        let payload = spfresh::tikv_row_vector::extract_vector_payload(&row, 2)
            .unwrap()
            .unwrap();
        let decoded = spfresh::tikv_row_vector::decode_vector_payload(payload).unwrap();
        assert_eq!(decoded.len, 3);

        let mut out = Vec::new();
        for chunk in decoded.data_bytes.chunks_exact(4) {
            out.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
        }
        assert_eq!(out, vec![1.0, 2.0, 3.0]);
    }

    #[test]
    fn test_extract_vector_payload_from_row_v1() {
        use tidb_query_datatype::codec::{
            datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
            mysql::VectorFloat32,
        };

        let vec = VectorFloat32::copy_from_f32(&[4.0, 5.0]);
        let mut row = Vec::new();
        row.write_column_id_datum(2).unwrap();
        row.write_evaluable_datum_vector_float32(vec.as_ref())
            .unwrap();
        row.write_column_id_datum(1).unwrap();
        row.write_evaluable_datum_int(42, false).unwrap();

        let payload = spfresh::tikv_row_vector::extract_vector_payload(&row, 2)
            .unwrap()
            .unwrap();
        let decoded = spfresh::tikv_row_vector::decode_vector_payload(payload).unwrap();
        assert_eq!(decoded.len, 2);

        let mut out = Vec::new();
        for chunk in decoded.data_bytes.chunks_exact(4) {
            out.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
        }
        assert_eq!(out, vec![4.0, 5.0]);
    }

    #[test]
    fn test_decode_vector_payload_alignment_fast_and_slow_paths() {
        // Build an aligned payload by storing u32 words (guaranteed 4-byte
        // alignment) and casting to bytes.
        let words = [2u32, 1.0f32.to_bits(), 2.0f32.to_bits()]; // length prefix + data
        let payload =
            unsafe { std::slice::from_raw_parts(words.as_ptr() as *const u8, words.len() * 4) };

        let decoded = spfresh::tikv_row_vector::decode_vector_payload(payload).unwrap();
        assert!(decoded.aligned.is_some());

        // Misalign by slicing with an odd offset.
        let mut buf = Vec::with_capacity(payload.len() + 1);
        buf.push(0);
        buf.extend_from_slice(payload);
        let decoded_misaligned =
            spfresh::tikv_row_vector::decode_vector_payload(&buf[1..]).unwrap();
        assert!(decoded_misaligned.aligned.is_none());
    }

    #[test]
    fn test_exact_distance_matches_spfresh_measure_distance() {
        use spfresh::vector::measure_distance as spfresh_measure_distance;

        let query = vec![1.0f32, 2.0, 3.0];
        let vec = vec![4.0f32, 5.0, 6.0];

        let mut words = vec![vec.len() as u32];
        words.extend(vec.iter().map(|v| v.to_bits()));
        let payload =
            unsafe { std::slice::from_raw_parts(words.as_ptr() as *const u8, words.len() * 4) };

        // Scalar path via misaligned payload slice.
        let mut buf = vec![0];
        buf.extend_from_slice(payload);
        let decoded = spfresh::tikv_row_vector::decode_vector_payload(&buf[1..]).unwrap();
        assert!(decoded.aligned.is_none());

        for metric in [
            DistanceMetric::L2Squared,
            DistanceMetric::InnerProduct,
            DistanceMetric::Cosine,
        ] {
            let expected = spfresh_measure_distance(
                metric,
                VectorRef::from_f32(&query),
                VectorRef::from_f32(&vec),
            );
            let mut reranker = ExactReranker::new(metric, &query, 0, 1, None);
            let got = reranker
                .measure_distance_misaligned(decoded.data_bytes)
                .expect("expected distance from misaligned payload");
            assert!(
                (expected - got).abs() <= 1e-6,
                "metric={:?} expected={} got={}",
                metric,
                expected,
                got
            );
        }
    }

    #[test]
    fn test_reranker_projects_only_final_topk_rows() {
        use tidb_query_datatype::codec::{
            datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
            mysql::VectorFloat32,
        };

        let query = vec![0.0f32, 0.0];
        let mut c1 = tipb::ColumnInfo::new();
        c1.set_column_id(1);
        let cols: Arc<[tipb::ColumnInfo]> = vec![c1].into();
        let col_ids = cols
            .iter()
            .map(|c| c.get_column_id())
            .collect::<HashSet<_>>();
        let projection = RowProjection { col_ids, cols };

        // Good row: col 1 = INT(7), col 2 = VECTOR([0,0]).
        let vec_good = VectorFloat32::copy_from_f32(&[0.0, 0.0]);
        let mut good_row = Vec::new();
        good_row.write_column_id_datum(1).unwrap();
        good_row.write_evaluable_datum_int(7, false).unwrap();
        good_row.write_column_id_datum(2).unwrap();
        good_row
            .write_evaluable_datum_vector_float32(vec_good.as_ref())
            .unwrap();

        // Bad row: starts with the vector column (so rerank can still decode),
        // but then contains an invalid tail that would make `cut_row` fail if
        // we projected it.
        let vec_bad = VectorFloat32::copy_from_f32(&[100.0, 100.0]);
        let mut bad_row = Vec::new();
        bad_row.write_column_id_datum(2).unwrap();
        bad_row
            .write_evaluable_datum_vector_float32(vec_bad.as_ref())
            .unwrap();
        bad_row.write_column_id_datum(1).unwrap();

        let mut reranker = ExactReranker::new(
            DistanceMetric::L2Squared,
            query.as_slice(),
            2,
            1,
            Some(&projection),
        );
        reranker.offer_candidate(Bytes::from_static(b"good"), Some(good_row), None);
        reranker.offer_candidate(Bytes::from_static(b"bad"), Some(bad_row), None);

        let (rows, counters) = reranker.finish().unwrap();
        assert_eq!(counters.rows_missing, 0);
        assert_eq!(counters.vector_missing, 0);
        assert_eq!(counters.vector_decode_errors, 0);
        assert_eq!(counters.dims_mismatch, 0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_handle_bytes(), b"good");
        assert_eq!(rows[0].get_column_values().len(), 1);
        assert!(!rows[0].get_column_values()[0].is_empty());
    }

    #[test]
    fn test_exact_reranker_skips_decode_for_bound_loser() {
        use tidb_query_datatype::codec::{
            datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
            mysql::VectorFloat32,
        };

        let query = vec![0.0f32, 0.0];
        let vec_good = VectorFloat32::copy_from_f32(&[0.0, 0.0]);
        let mut good_row = Vec::new();
        good_row.write_column_id_datum(2).unwrap();
        good_row
            .write_evaluable_datum_vector_float32(vec_good.as_ref())
            .unwrap();

        let mut reranker =
            ExactReranker::new(DistanceMetric::L2Squared, query.as_slice(), 2, 1, None);
        reranker.offer_candidate(Bytes::from_static(b"a"), Some(good_row), Some(0.0));
        reranker.offer_candidate(Bytes::from_static(b"z"), Some(vec![1, 2, 3]), Some(1.0));

        let (rows, counters) = reranker.finish().unwrap();
        assert_eq!(counters.vector_decode_errors, 0);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_handle_bytes(), b"a");
    }

    #[test]
    fn test_exact_reranker_does_not_skip_equal_distance_smaller_handle() {
        use tidb_query_datatype::codec::{
            datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
            mysql::VectorFloat32,
        };

        let query = vec![0.0f32, 0.0];
        let vec_good = VectorFloat32::copy_from_f32(&[0.0, 0.0]);
        let mut good_row = Vec::new();
        good_row.write_column_id_datum(2).unwrap();
        good_row
            .write_evaluable_datum_vector_float32(vec_good.as_ref())
            .unwrap();

        let mut reranker =
            ExactReranker::new(DistanceMetric::L2Squared, query.as_slice(), 2, 1, None);
        reranker.offer_candidate(Bytes::from_static(b"b"), Some(good_row), Some(0.0));
        reranker.offer_candidate(Bytes::from_static(b"a"), Some(vec![1, 2, 3]), Some(0.0));

        let (rows, counters) = reranker.finish().unwrap();
        assert_eq!(counters.vector_decode_errors, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_handle_bytes(), b"b");
    }

    #[test]
    fn test_exact_reranker_does_not_skip_within_bound_slack() {
        use tidb_query_datatype::codec::{
            datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
            mysql::VectorFloat32,
        };

        let query = vec![0.0f32, 0.0];
        let vec_good = VectorFloat32::copy_from_f32(&[0.0, 0.0]);
        let mut good_row = Vec::new();
        good_row.write_column_id_datum(2).unwrap();
        good_row
            .write_evaluable_datum_vector_float32(vec_good.as_ref())
            .unwrap();

        let mut reranker =
            ExactReranker::new(DistanceMetric::L2Squared, query.as_slice(), 2, 1, None);
        reranker.offer_candidate(Bytes::from_static(b"a"), Some(good_row), Some(0.0));
        reranker.offer_candidate(
            Bytes::from_static(b"z"),
            Some(vec![1, 2, 3]),
            rough(b"z", 5e-7, 0.0).lower_bound(),
        );

        let (rows, counters) = reranker.finish().unwrap();
        assert_eq!(counters.vector_decode_errors, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_handle_bytes(), b"a");
    }
}
