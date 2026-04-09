// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;

make_static_metric! {
    pub label_enum ServiceFailureType {
        queue_full,
        wait_timeout,
    }

    pub struct RemoteCompactFailedRequestsCounterVec: IntCounter {
        "type" => ServiceFailureType,
    }

    pub struct RemoteCopFailedRequestsCounterVec: IntCounter {
        "type" => ServiceFailureType,
    }
}

lazy_static! {
    pub static ref NATIVE_BR_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_worker_native_br_duration_seconds",
        "Bucketed histogram of native br duration",
        &["type"],
        exponential_buckets(1.0, 1.5, 20).unwrap() // 1s ~ 0.9h
    )
    .unwrap();

    pub static ref NATIVE_BR_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_native_br_counter",
        "The counter of native br operations",
        &["type"],
    )
    .unwrap();


    pub static ref REMOTE_COPR_PROCESSING_REQ_COUNTER: IntGauge = register_int_gauge!(
        "tikv_worker_remote_cop_processing_requests_counter",
        "Number of remote coprocessor requests under processing"
    ).unwrap();

    pub static ref REMOTE_COPR_FAILED_REQUESTS_COUNTER_VEC: RemoteCopFailedRequestsCounterVec = register_static_int_counter_vec!(
        RemoteCopFailedRequestsCounterVec,
        "tikv_worker_remote_cop_failed_requests_counter",
        "Number of remote coprocessor requests that failed to acquire permit, by failure reason",
        &["type"]
    )
    .unwrap();
    pub static ref REMOTE_COPR_DAG_REQ_COUNTER: IntCounter = register_int_counter!(
        "tikv_worker_remote_cop_dag_request_counter",
        "Total count of remote copr requests",
    )
    .unwrap();

    pub static ref REMOTE_COPR_DAG_RESP_SIZE: IntCounter = register_int_counter!(
        "tikv_worker_remote_cop_dag_response_size",
        "Total size of remote copr responses",
    )
    .unwrap();

    pub static ref REMOTE_ANALYZE_REQ_COUNTER: IntCounter = register_int_counter!(
        "tikv_worker_remote_analyze_request_counter",
        "Total count of remote analyze requests",
    )
    .unwrap();

    pub static ref REMOTE_ANALYZE_RESP_SIZE: IntCounter = register_int_counter!(
        "tikv_worker_remote_analyze_response_size",
        "Total size of remote analyze responses",
    )
    .unwrap();

    pub static ref REMOTE_CHECKSUM_REQ_COUNTER: IntCounter = register_int_counter!(
        "tikv_worker_remote_checksum_request_counter",
        "Total count of remote checksum requests",
    )
    .unwrap();

    pub static ref REMOTE_CHECKSUM_RESP_SIZE: IntCounter = register_int_counter!(
        "tikv_worker_remote_checksum_response_size",
        "Total size of remote checksum responses",
    )
    .unwrap();

    pub static ref REMOTE_COPR_SNAPSHOT_HISTOGRAM: Histogram = register_histogram!(
        "tikv_worker_remote_cop_snapshot_duration_seconds",
        "Bucketed histogram of remote copr snapshot duration",
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref REMOTE_COPR_PREFETCH_HISTOGRAM: Histogram = register_histogram!(
        "tikv_worker_remote_cop_prefetch_duration_seconds",
        "Bucketed histogram of remote copr prefetch segments duration",
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref REMOTE_COPR_PREFETCH_CACHE_HIT_PERCENT_HISTOGRAM: Histogram = register_histogram!(
        "tikv_worker_remote_cop_prefetch_cache_hit_percent",
        "Bucketed histogram of cache hit percent for remote copr prefetch segments",
        linear_buckets(50.0, 2.0, 25).unwrap()
    )
    .unwrap();

    pub static ref REMOTE_COPR_REQ_HANDLE_HISTOGRAM: Histogram = register_histogram!(
        "tikv_worker_remote_cop_request_duration_seconds",
        "Bucketed histogram of remote copr request duration",
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref REMOTE_COMPACT_REQ_HANDLE_HISTOGRAM: Histogram = register_histogram!(
        "tikv_worker_remote_compact_request_duration_seconds",
        "Bucketed histogram of remote compaction request duration",
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref REMOTE_COMPACT_PROCESSING_REQUESTS_COUNTER: IntGauge = register_int_gauge!(
        "tikv_worker_remote_compact_processing_requests_counter",
        "Number of remote compaction requests being processed"
    ).unwrap();

    pub static ref WORKER_LIMITER_REQUEST_WAIT_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_worker_limiter_request_wait_duration_seconds",
        "Bucketed histogram of worker limiter request wait duration",
        & ["type"],
        exponential_buckets(0.0005, 2.0, 20).unwrap()
    ).unwrap();

    pub static ref WORKER_LIMITER_WAITING_REQUESTS_COUNTER_VEC: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_limiter_waiting_requests_counter",
        "The number of requests waiting for permits",
        &["type"]
    )
    .unwrap();

    pub static ref REMOTE_COMPACT_FAILED_REQUESTS_COUNTER_VEC: RemoteCompactFailedRequestsCounterVec = register_static_int_counter_vec!(
        RemoteCompactFailedRequestsCounterVec,
        "tikv_worker_remote_compact_failed_requests_counter",
        "Number of remote compaction requests that failed to acquire permit, by failure reason",
        &["type"]
    )
    .unwrap();

    pub static ref WORKER_SCALER_QUERY_FAILURES_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_worker_scaler_query_failures_counter",
        "Total count of worker scaler failures in querying task state",
        &["task_id"],
    )
    .unwrap();

    pub static ref WORKER_MEMORY_LIMITER_CURRENT_USED: IntGauge = register_int_gauge!(
        "tikv_worker_memory_limiter_current_used",
        "Current used memory reported by worker memory limiter",
    ).unwrap();

    pub static ref SCHEMA_MANAGER_SYNC_LOOP_COUNT: IntCounter = register_int_counter!(
        "tikv_worker_schema_manager_sync_loop_count",
        "Total count of schema manager sync loop",
    ).unwrap();

    pub static ref SCHEMA_MANAGER_SYNC_LOOP_ERROR_COUNT: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_schema_manager_sync_loop_error_count",
        "Total count of schema manager sync loop errors",
        &["type"],
    ).unwrap();

    pub static ref NATIVE_BR_V1X_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_native_br_v1x_counter",
        "The counter of native br v1x operations",
        &["type", "result"]
    )
    .unwrap();

    pub static ref NATIVE_BR_V1X_BACKGROUND_TASKS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_native_running_tasks",
        "The running tasks of v1x API",
        &["type"]
    ).unwrap();

    pub static ref VECTOR_LOAD_TASK_TOTAL: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_vector_load_task_total",
        "Number of vector load tasks by state",
        &["state"],
    )
    .unwrap();

    pub static ref VECTOR_LOAD_INFLIGHT_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_vector_load_inflight_bytes",
        "Current inflight bytes for vector load (queued chunk bodies)",
        &["scope"],
    )
    .unwrap();

    pub static ref VECTOR_LOAD_BACKPRESSURE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_vector_load_backpressure_total",
        "Total count of vector load backpressure rejections",
        &["reason"],
    )
    .unwrap();

    pub static ref VECTOR_LOAD_CHUNK_RECEIVED_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_vector_load_chunk_received_total",
        "Total count of received vector load chunks",
    )
    .unwrap();

    pub static ref VECTOR_LOAD_CHUNK_INGESTED_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_vector_load_chunk_ingested_total",
        "Total count of ingested vector load chunks",
    )
    .unwrap();

    pub static ref VECTOR_LOAD_RECORDS_INSERTED_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_vector_load_records_inserted_total",
        "Total count of inserted vector records",
    )
    .unwrap();

    pub static ref VECTOR_LOAD_TXN_SECONDS: Histogram = register_histogram!(
        "tikv_worker_vector_load_txn_seconds",
        "Bucketed histogram of vector load transaction duration",
        exponential_buckets(0.001, 2.0, 20).unwrap() // 1ms ~ 524s
    )
    .unwrap();

    pub static ref VECTOR_LOAD_TXN_RECORDS: Histogram = register_histogram!(
        "tikv_worker_vector_load_txn_records",
        "Bucketed histogram of vector load transaction records",
        exponential_buckets(1.0, 2.0, 16).unwrap() // 1 ~ 32768
    )
    .unwrap();

    pub static ref VECTOR_LOAD_TXN_RETRIES_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_vector_load_txn_retries_total",
        "Total count of retried vector load transactions",
    )
    .unwrap();

    pub static ref VECTOR_LOAD_TXN_RETRY_REASON_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_vector_load_txn_retry_reason_total",
        "Total count of retried vector load transactions, by retry reason.",
        &["reason"],
    )
    .unwrap();

    pub static ref VECTOR_LOAD_CHECKPOINT_WRITE_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "tikv_worker_vector_load_checkpoint_write_total",
            "Total count of vector load checkpoint writes",
            &["result"],
        )
        .unwrap();

    pub static ref VECTOR_LOAD_CHUNK_PARSE_SECONDS: Histogram = register_histogram!(
        "tikv_worker_vector_load_chunk_parse_seconds",
        "Bucketed histogram of vector load chunk parse duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap() // 50us ~ 120s
    )
    .unwrap();

    pub static ref VECTOR_LOAD_ERRORS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_vector_load_errors_total",
        "Total count of vector load errors",
        &["reason"],
    )
    .unwrap();

    pub static ref SPFRESH_SEARCH_REQUESTS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_spfresh_search_requests_total",
        "Total count of SPFresh /vector_search requests",
        &["status"],
    )
    .unwrap();

    pub static ref SPFRESH_SEARCH_MICROS: Histogram = register_histogram!(
        "tikv_worker_spfresh_search_micros",
        "Bucketed histogram of SPFresh /vector_search end-to-end duration in microseconds",
        exponential_buckets(1_000.0, 2.0, 20).unwrap() // 1ms ~ 524288ms
    )
    .unwrap();

    pub static ref SPFRESH_SEARCH_STAGE_MICROS: HistogramVec = register_histogram_vec!(
        "tikv_worker_spfresh_search_stage_micros",
        "Bucketed histogram of SPFresh /vector_search per-stage duration in microseconds",
        &["stage"],
        exponential_buckets(50.0, 1.8, 26).unwrap() // 50us ~ 120687ms
    )
    .unwrap();

    pub static ref SPFRESH_SEARCH_TOPK: Histogram = register_histogram!(
        "tikv_worker_spfresh_search_topk",
        "Bucketed histogram of requested top_k for SPFresh /vector_search",
        exponential_buckets(1.0, 2.0, 16).unwrap() // 1 ~ 32768
    )
    .unwrap();

    pub static ref SPFRESH_SEARCH_PARTITIONS_SCANNED: Histogram = register_histogram!(
        "tikv_worker_spfresh_search_partitions_scanned",
        "Bucketed histogram of scanned partitions per SPFresh /vector_search",
        exponential_buckets(1.0, 2.0, 20).unwrap() // 1 ~ 524288
    )
    .unwrap();

    pub static ref SPFRESH_SEARCH_VECTORS_SCANNED: Histogram = register_histogram!(
        "tikv_worker_spfresh_search_vectors_scanned",
        "Bucketed histogram of scanned vectors per SPFresh /vector_search",
        exponential_buckets(1.0, 2.0, 20).unwrap() // 1 ~ 524288
    )
    .unwrap();

    pub static ref SPFRESH_RERANK_CANDIDATES: Histogram = register_histogram!(
        "tikv_worker_spfresh_rerank_candidates",
        "Bucketed histogram of rough candidates reranked per SPFresh /vector_search",
        exponential_buckets(1.0, 2.0, 16).unwrap() // 1 ~ 32768
    )
    .unwrap();

    pub static ref SPFRESH_RERANK_ROWS_MISSING_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_spfresh_rerank_rows_missing_total",
        "Total count of missing rows during exact rerank for SPFresh /vector_search",
    )
    .unwrap();

    pub static ref SPFRESH_RERANK_VECTOR_MISSING_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_spfresh_rerank_vector_missing_total",
        "Total count of missing or NULL vector columns during exact rerank for SPFresh /vector_search",
    )
    .unwrap();

    pub static ref SPFRESH_RERANK_VECTOR_DECODE_ERRORS_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_spfresh_rerank_vector_decode_errors_total",
        "Total count of vector payload decode errors during exact rerank for SPFresh /vector_search",
    )
    .unwrap();

    pub static ref SPFRESH_RERANK_DIMS_MISMATCH_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_spfresh_rerank_dims_mismatch_total",
        "Total count of vector dimension mismatches during exact rerank for SPFresh /vector_search",
    )
    .unwrap();

    pub static ref SPFRESH_TABLE_LOOKUP_KEYS: Histogram = register_histogram!(
        "tikv_worker_spfresh_table_lookup_keys",
        "Bucketed histogram of row keys looked up per SPFresh /vector_search",
        exponential_buckets(1.0, 2.0, 16).unwrap() // 1 ~ 32768
    )
    .unwrap();

    pub static ref SPFRESH_TABLE_LOOKUP_BYTES_TOTAL: IntCounter = register_int_counter!(
        "tikv_worker_spfresh_table_lookup_bytes_total",
        "Total bytes returned by table lookups in SPFresh /vector_search",
    )
    .unwrap();

    pub static ref SPFRESH_TIKV_CLIENT_RPC_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_spfresh_tikv_client_rpc_total",
        "Total count of tikv-client calls issued by SPFresh /vector_search, by operation and result.",
        &["op", "result"],
    )
    .unwrap();

    pub static ref SPFRESH_TIKV_CLIENT_RPC_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "tikv_worker_spfresh_tikv_client_rpc_duration_seconds",
        "Bucketed histogram of tikv-client call duration issued by SPFresh /vector_search, in seconds.",
        &["op"],
        exponential_buckets(0.00005, 1.8, 26).unwrap() // 50us ~ 120s
    )
    .unwrap();

    pub static ref SPFRESH_TABLE_LOOKUP_BATCH_GET_CALLS: Histogram = register_histogram!(
        "tikv_worker_spfresh_table_lookup_batch_get_calls",
        "Bucketed histogram of Snapshot::batch_get calls per SPFresh /vector_search request.",
        exponential_buckets(1.0, 2.0, 16).unwrap() // 1 ~ 32768
    )
    .unwrap();

    pub static ref SPFRESH_INCREMENTAL_APPLIED_BASE_TS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_spfresh_incremental_applied_base_ts",
        "Current applied base tso for SPFresh incremental lifecycle registrations.",
        &["keyspace_id", "table_id", "index_id"],
    )
    .unwrap();

    pub static ref SPFRESH_INCREMENTAL_GLOBAL_RESOLVED_TS: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_worker_spfresh_incremental_global_resolved_ts",
            "Current global resolved tso for SPFresh incremental lifecycle registrations.",
            &["keyspace_id", "table_id", "index_id"],
        )
        .unwrap();

    pub static ref SPFRESH_INCREMENTAL_LAG_SECONDS: GaugeVec = register_gauge_vec!(
        "tikv_worker_spfresh_incremental_lag_seconds",
        "Current lag to now in seconds for SPFresh incremental lifecycle registrations.",
        &["keyspace_id", "table_id", "index_id"],
    )
    .unwrap();

    pub static ref SPFRESH_INCREMENTAL_BUFFERED_EVENTS: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_worker_spfresh_incremental_buffered_events",
            "Current buffered event count for SPFresh incremental lifecycle registrations.",
            &["keyspace_id", "table_id", "index_id"],
        )
        .unwrap();

    pub static ref SPFRESH_INCREMENTAL_BUFFERED_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_spfresh_incremental_buffered_bytes",
        "Current buffered byte count for SPFresh incremental lifecycle registrations.",
        &["keyspace_id", "table_id", "index_id"],
    )
    .unwrap();

    pub static ref SPFRESH_INCREMENTAL_ACTIVE_REGIONS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_spfresh_incremental_active_regions",
        "Current active region count for SPFresh incremental lifecycle registrations.",
        &["keyspace_id", "table_id", "index_id"],
    )
    .unwrap();

    pub static ref SPFRESH_INCREMENTAL_LIFECYCLE_STATE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_spfresh_incremental_lifecycle_state",
        "One-hot lifecycle state for SPFresh incremental lifecycle registrations.",
        &["keyspace_id", "table_id", "index_id", "state"],
    )
    .unwrap();

    // Incremental fixup wait metrics for vector_load
    pub static ref VECTOR_LOAD_FIXUP_PENDING_BEFORE: IntGauge = register_int_gauge!(
        "tikv_worker_vector_load_fixup_pending_before",
        "Number of pending fixups before the most recent vector_load fixup wait",
    )
    .unwrap();

    pub static ref VECTOR_LOAD_FIXUP_PENDING_AFTER: IntGauge = register_int_gauge!(
        "tikv_worker_vector_load_fixup_pending_after",
        "Number of pending fixups after the most recent vector_load fixup wait",
    )
    .unwrap();
}
