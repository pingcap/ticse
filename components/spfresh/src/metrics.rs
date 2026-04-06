// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Prometheus metrics for `spfresh`.
//!
//! Note: `spfresh` can host multiple logical indexes per TiKV process. The
//! fixup queue is per-index, but these metrics are process-wide aggregates
//! (summed across all in-process indexes). This keeps gauges correct without
//! needing per-index labels in the `spfresh` public API.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    /// Number of outstanding fixups (queued or in-progress), aggregated across
    /// all `spfresh` indexes in the process.
    pub static ref SPFRESH_FIXUP_PENDING: IntGauge = register_int_gauge!(
        "tikv_spfresh_fixup_pending_count",
        "Outstanding SPFresh fixups (queued or in-progress) in this process."
    )
    .unwrap();

    /// Number of fixups currently queued in the in-memory channel, aggregated
    /// across all `spfresh` indexes in the process.
    pub static ref SPFRESH_FIXUP_QUEUE_QUEUED_FIXUPS: IntGauge = register_int_gauge!(
        "tikv_spfresh_fixup_queue_queued_fixups",
        "Number of SPFresh fixups currently queued in the in-memory channel, aggregated across indexes."
    )
    .unwrap();

    /// Number of background workers currently processing a fixup, aggregated
    /// across all `spfresh` indexes in the process.
    pub static ref SPFRESH_FIXUP_QUEUE_RUNNING_WORKERS: IntGauge = register_int_gauge!(
        "tikv_spfresh_fixup_queue_running_workers",
        "Number of SPFresh background workers currently processing a fixup, aggregated across indexes."
    )
    .unwrap();

    /// Total number of background workers spawned, aggregated across all
    /// `spfresh` indexes in the process.
    pub static ref SPFRESH_FIXUP_QUEUE_TOTAL_WORKERS: IntGauge = register_int_gauge!(
        "tikv_spfresh_fixup_queue_total_workers",
        "Total number of SPFresh background workers spawned, aggregated across indexes."
    )
    .unwrap();

    /// Total number of successful split fixups in this process.
    pub static ref SPFRESH_SPLIT_FIXUP_SUCCESS_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_fixup_success_total",
        "Total number of successful SPFresh split fixups in this process."
    )
    .unwrap();

    /// Total number of fixups rejected because the in-memory enqueue capacity
    /// is exceeded.
    pub static ref SPFRESH_FIXUP_ENQUEUE_OVERFLOW_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_fixup_enqueue_overflow_total",
        "Total number of SPFresh fixups rejected due to enqueue overflow."
    )
    .unwrap();

    /// Total number of dropped fixups by reason.
    pub static ref SPFRESH_FIXUP_DROPPED_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_fixup_dropped_total",
        "Total number of dropped SPFresh fixups by reason.",
        &["reason"],
    )
    .unwrap();

    /// Distribution of the source partition vector count observed at the start
    /// of a split fixup, by whether the partition is a leaf and by its state.
    pub static ref SPFRESH_SPLIT_FIXUP_START_VECTORS: HistogramVec = register_histogram_vec!(
        "tikv_spfresh_split_fixup_start_vectors",
        "Bucketed histogram of source partition vector count at the start of a split fixup, by leaf and state.",
        &["leaf", "state"],
        exponential_buckets(1.0, 2.0, 16).unwrap() // 1 ~ 32768
    )
    .unwrap();

    /// Duration of split fixup attempts that actually enter the split state
    /// machine, by terminal result.
    pub static ref SPFRESH_SPLIT_FIXUP_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "tikv_spfresh_split_fixup_duration_seconds",
        "Duration of SPFresh split fixup attempts that enter the split state machine, by terminal result.",
        &["result"],
        exponential_buckets(0.005, 2.0, 15).unwrap() // 5ms ~ 81.92s
    )
    .unwrap();

    /// Total number of aborted fixups by type and abort kind.
    pub static ref SPFRESH_FIXUP_ABORTED_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_fixup_aborted_total",
        "Total number of aborted SPFresh fixups by type and abort kind.",
        &["type", "kind"],
    )
    .unwrap();

    /// Total number of fixup retries by type.
    pub static ref SPFRESH_FIXUP_RETRY_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_fixup_retry_total",
        "Total number of retry rounds performed by SPFresh fixups, by type.",
        &["type"],
    )
    .unwrap();

    /// Total number of fixups that returned an unexpected error, by type and
    /// error class.
    pub static ref SPFRESH_FIXUP_ERROR_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_fixup_error_total",
        "Total number of SPFresh fixups that returned an unexpected error, by type and error class.",
        &["type", "class"],
    )
    .unwrap();

    /// Total number of process-local partition cache hits by partition type.
    pub static ref SPFRESH_PARTITION_CACHE_HIT_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_partition_cache_hit_total",
        "Total number of SPFresh partition cache hits by partition type.",
        &["leaf"],
    )
    .unwrap();

    /// Total number of process-local partition cache misses by partition type.
    pub static ref SPFRESH_PARTITION_CACHE_MISS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_partition_cache_miss_total",
        "Total number of SPFresh partition cache misses by partition type.",
        &["leaf"],
    )
    .unwrap();

    /// Total number of process-local partition cache evictions.
    pub static ref SPFRESH_PARTITION_CACHE_EVICT_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_partition_cache_evict_total",
        "Total number of SPFresh partition cache capacity evictions."
    )
    .unwrap();

    /// Total number of process-local partition cache invalidations by reason.
    pub static ref SPFRESH_PARTITION_CACHE_INVALIDATE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_partition_cache_invalidate_total",
        "Total number of SPFresh partition cache invalidations by reason.",
        &["reason"],
    )
    .unwrap();

    /// Total number of partition-hints batch gets issued for process-cache validation.
    pub static ref SPFRESH_PARTITION_CACHE_HINT_BATCH_GET_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_partition_cache_hint_batch_get_total",
        "Total number of partition-hints batch gets issued for SPFresh process-cache validation."
    )
    .unwrap();

    /// Total number of partition-hints keys requested for process-cache validation.
    pub static ref SPFRESH_PARTITION_CACHE_HINT_KEYS_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_partition_cache_hint_keys_total",
        "Total number of partition-hints keys requested for SPFresh process-cache validation."
    )
    .unwrap();

    /// Estimated total bytes held by the process-local partition caches.
    pub static ref SPFRESH_PARTITION_CACHE_BYTES: IntGauge = register_int_gauge!(
        "tikv_spfresh_partition_cache_bytes",
        "Estimated bytes held in the SPFresh process-local partition caches."
    )
    .unwrap();

    /// Total number of entries held by the process-local partition caches.
    pub static ref SPFRESH_PARTITION_CACHE_ENTRIES: IntGauge = register_int_gauge!(
        "tikv_spfresh_partition_cache_entries",
        "Number of entries held in the SPFresh process-local partition caches."
    )
    .unwrap();

    /// Bucketed histogram of encoded leaf bytes loaded for RaBitQ-compressed
    /// leaf partitions.
    ///
    /// This observes the total persisted leaf value bytes read per partition
    /// load, not including the vector-key bytes.
    pub static ref SPFRESH_LEAF_QUANTIZED_BYTES: Histogram = register_histogram!(
        "tikv_spfresh_leaf_quantized_bytes",
        "Bucketed histogram of RaBitQ leaf value bytes loaded per partition.",
        exponential_buckets(256.0, 2.0, 18).unwrap() // 256B ~ 32MB
    )
    .unwrap();

    /// Bucketed histogram of leaf RaBitQ scan duration (rough + reconstruct), in
    /// seconds.
    pub static ref SPFRESH_LEAF_SCAN_DURATION_SECONDS: Histogram = register_histogram!(
        "tikv_spfresh_leaf_scan_duration_seconds",
        "Bucketed histogram of leaf RaBitQ scan duration (rough + reconstruct), in seconds.",
        exponential_buckets(0.000001, 2.0, 22).unwrap() // 1us ~ 4s
    )
    .unwrap();

    /// Total number of leaf candidates scanned by RaBitQ rough searches.
    pub static ref SPFRESH_LEAF_SEARCH_CANDIDATES_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_leaf_search_candidates_total",
        "Total number of leaf candidates scanned by spfresh RaBitQ rough searches."
    )
    .unwrap();

    /// Total number of tikv-client calls issued by spfresh, by operation and
    /// result.
    pub static ref SPFRESH_TIKV_CLIENT_RPC_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_tikv_client_rpc_total",
        "Total count of tikv-client calls issued by spfresh, by operation and result.",
        &["op", "result"],
    )
    .unwrap();

    /// Bucketed histogram of tikv-client call duration, in seconds.
    pub static ref SPFRESH_TIKV_CLIENT_RPC_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "tikv_spfresh_tikv_client_rpc_duration_seconds",
        "Bucketed histogram of tikv-client call duration issued by spfresh, in seconds.",
        &["op"],
        exponential_buckets(0.00005, 1.8, 26).unwrap() // 50us ~ 120s
    )
    .unwrap();

    /// Total number of index manager calls, by operation and result.
    pub static ref SPFRESH_INDEX_MANAGER_CALLS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_index_manager_calls_total",
        "Total count of spfresh index manager operations, by operation and result.",
        &["op", "result"],
    )
    .unwrap();

    /// Bucketed histogram of index manager load duration, in seconds, by
    /// operation.
    pub static ref SPFRESH_INDEX_MANAGER_LOAD_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "tikv_spfresh_index_manager_load_duration_seconds",
        "Bucketed histogram of spfresh index manager load duration, in seconds, by operation.",
        &["op"],
        exponential_buckets(0.001, 2.0, 20).unwrap() // 1ms ~ 524s
    )
    .unwrap();

    /// Total number of high-level index operations, by operation and result.
    pub static ref SPFRESH_INDEX_OP_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_index_op_total",
        "Total count of spfresh index operations, by operation and result.",
        &["op", "result"],
    )
    .unwrap();

    /// Bucketed histogram of index operation duration, in seconds.
    pub static ref SPFRESH_INDEX_OP_DURATION_SECONDS: HistogramVec = register_histogram_vec!(
        "tikv_spfresh_index_op_duration_seconds",
        "Bucketed histogram of spfresh index operation duration, in seconds.",
        &["op"],
        exponential_buckets(0.00005, 1.8, 26).unwrap() // 50us ~ 120s
    )
    .unwrap();

    /// Bucketed histogram of `Index::batch_insert` routing-phase duration, in
    /// seconds.
    pub static ref SPFRESH_BATCH_INSERT_ROUTE_DURATION_SECONDS: Histogram = register_histogram!(
        "tikv_spfresh_batch_insert_route_duration_seconds",
        "Bucketed histogram of spfresh Index::batch_insert routing-phase duration, in seconds.",
        exponential_buckets(0.00005, 1.8, 26).unwrap() // 50us ~ 120s
    )
    .unwrap();

    /// Bucketed histogram of `Index::batch_insert` write-phase duration, in
    /// seconds.
    pub static ref SPFRESH_BATCH_INSERT_WRITE_DURATION_SECONDS: Histogram = register_histogram!(
        "tikv_spfresh_batch_insert_write_duration_seconds",
        "Bucketed histogram of spfresh Index::batch_insert write-phase duration, in seconds.",
        exponential_buckets(0.00005, 1.8, 26).unwrap() // 50us ~ 120s
    )
    .unwrap();

    /// Total number of records passed to `Index::batch_insert`, by result.
    pub static ref SPFRESH_BATCH_INSERT_RECORDS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_batch_insert_records_total",
        "Total number of records passed to spfresh Index::batch_insert, by result.",
        &["result"],
    )
    .unwrap();

    /// Total number of batch-insert reroute rounds.
    pub static ref SPFRESH_BATCH_INSERT_RETRY_TOTAL: IntCounter = register_int_counter!(
        "tikv_spfresh_batch_insert_retry_total",
        "Total number of reroute rounds performed by spfresh Index::batch_insert."
    )
    .unwrap();

    /// Total number of records rerouted by `Index::batch_insert`, by reroute
    /// path.
    pub static ref SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_spfresh_batch_insert_reroute_records_total",
        "Total number of records rerouted by spfresh Index::batch_insert, by reroute path.",
        &["path"],
    )
    .unwrap();
}

/// Ensures `spfresh` metrics are registered with the global Prometheus
/// registry.
///
/// This is cheap to call multiple times. It does not reset any metric values.
pub(crate) fn register() {
    let _ = SPFRESH_FIXUP_PENDING.get();
    let _ = SPFRESH_FIXUP_QUEUE_QUEUED_FIXUPS.get();
    let _ = SPFRESH_FIXUP_QUEUE_RUNNING_WORKERS.get();
    let _ = SPFRESH_FIXUP_QUEUE_TOTAL_WORKERS.get();
    let _ = SPFRESH_SPLIT_FIXUP_SUCCESS_TOTAL.get();
    let _ = SPFRESH_FIXUP_ENQUEUE_OVERFLOW_TOTAL.get();
    let _ = SPFRESH_FIXUP_DROPPED_TOTAL
        .with_label_values(&["pending_limit"])
        .get();
    let _ = SPFRESH_FIXUP_DROPPED_TOTAL
        .with_label_values(&["channel_full"])
        .get();
    let _ = SPFRESH_FIXUP_DROPPED_TOTAL
        .with_label_values(&["channel_closed"])
        .get();
    let _ = SPFRESH_FIXUP_ABORTED_TOTAL
        .with_label_values(&["split", "aborted"])
        .get();
    let _ = SPFRESH_FIXUP_ABORTED_TOTAL
        .with_label_values(&["split", "retryable_aborted"])
        .get();
    let _ = SPFRESH_FIXUP_RETRY_TOTAL
        .with_label_values(&["split"])
        .get();

    let _ = SPFRESH_SPLIT_FIXUP_START_VECTORS
        .with_label_values(&["true", "ready"])
        .get_sample_count();
    let _ = SPFRESH_SPLIT_FIXUP_START_VECTORS
        .with_label_values(&["false", "ready"])
        .get_sample_count();
    let _ = SPFRESH_SPLIT_FIXUP_DURATION_SECONDS
        .with_label_values(&["success"])
        .get_sample_count();
    let _ = SPFRESH_SPLIT_FIXUP_DURATION_SECONDS
        .with_label_values(&["aborted"])
        .get_sample_count();
    let _ = SPFRESH_SPLIT_FIXUP_DURATION_SECONDS
        .with_label_values(&["retryable_aborted"])
        .get_sample_count();
    let _ = SPFRESH_SPLIT_FIXUP_DURATION_SECONDS
        .with_label_values(&["error"])
        .get_sample_count();

    for (typ, class) in [
        ("split", "store_error"),
        ("split", "aborted"),
        ("split", "retryable_aborted"),
        ("split", "not_implemented"),
        ("merge", "store_error"),
        ("merge", "aborted"),
        ("merge", "retryable_aborted"),
        ("merge", "not_implemented"),
    ] {
        let _ = SPFRESH_FIXUP_ERROR_TOTAL
            .with_label_values(&[typ, class])
            .get();
    }

    let _ = SPFRESH_PARTITION_CACHE_HIT_TOTAL
        .with_label_values(&["true"])
        .get();
    let _ = SPFRESH_PARTITION_CACHE_HIT_TOTAL
        .with_label_values(&["false"])
        .get();
    let _ = SPFRESH_PARTITION_CACHE_MISS_TOTAL
        .with_label_values(&["true"])
        .get();
    let _ = SPFRESH_PARTITION_CACHE_MISS_TOTAL
        .with_label_values(&["false"])
        .get();
    let _ = SPFRESH_PARTITION_CACHE_EVICT_TOTAL.get();
    let _ = SPFRESH_PARTITION_CACHE_INVALIDATE_TOTAL
        .with_label_values(&["stale_version"])
        .get();
    let _ = SPFRESH_PARTITION_CACHE_HINT_BATCH_GET_TOTAL.get();
    let _ = SPFRESH_PARTITION_CACHE_HINT_KEYS_TOTAL.get();
    let _ = SPFRESH_PARTITION_CACHE_BYTES.get();
    let _ = SPFRESH_PARTITION_CACHE_ENTRIES.get();
    let _ = SPFRESH_LEAF_QUANTIZED_BYTES.get_sample_count();
    let _ = SPFRESH_LEAF_SCAN_DURATION_SECONDS.get_sample_count();
    let _ = SPFRESH_LEAF_SEARCH_CANDIDATES_TOTAL.get();

    for (op, result) in [
        ("insert", "ok"),
        ("insert", "err"),
        ("batch_insert", "ok"),
        ("batch_insert", "err"),
        ("delete", "ok"),
        ("delete", "not_found"),
        ("delete", "err"),
        ("search", "ok"),
        ("search", "err"),
        ("search_for_insert", "ok"),
        ("search_for_insert", "err"),
        ("search_for_delete", "ok"),
        ("search_for_delete", "not_found"),
        ("search_for_delete", "err"),
    ] {
        let _ = SPFRESH_INDEX_OP_TOTAL
            .with_label_values(&[op, result])
            .get();
    }
    for op in [
        "insert",
        "batch_insert",
        "delete",
        "search",
        "search_for_insert",
        "search_for_delete",
    ] {
        let _ = SPFRESH_INDEX_OP_DURATION_SECONDS.with_label_values(&[op]);
    }
    let _ = SPFRESH_BATCH_INSERT_ROUTE_DURATION_SECONDS.get_sample_count();
    let _ = SPFRESH_BATCH_INSERT_WRITE_DURATION_SECONDS.get_sample_count();
    let _ = SPFRESH_BATCH_INSERT_RECORDS_TOTAL
        .with_label_values(&["ok"])
        .get();
    let _ = SPFRESH_BATCH_INSERT_RECORDS_TOTAL
        .with_label_values(&["err"])
        .get();
    let _ = SPFRESH_BATCH_INSERT_RETRY_TOTAL.get();
    let _ = SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
        .with_label_values(&["split_targets"])
        .get();
    let _ = SPFRESH_BATCH_INSERT_REROUTE_RECORDS_TOTAL
        .with_label_values(&["search"])
        .get();
}

#[inline]
pub(crate) fn op_result_label<T>(res: &crate::store_error::Result<T>) -> &'static str {
    match res {
        Ok(_) => "ok",
        Err(_) => "err",
    }
}

#[inline]
pub(crate) fn delete_result_label(res: &crate::store_error::Result<bool>) -> &'static str {
    match res {
        Ok(true) => "ok",
        Ok(false) => "not_found",
        Err(_) => "err",
    }
}

#[inline]
pub(crate) fn option_result_label<T>(res: &crate::store_error::Result<Option<T>>) -> &'static str {
    match res {
        Ok(Some(_)) => "ok",
        Ok(None) => "not_found",
        Err(_) => "err",
    }
}

#[inline]
pub(crate) fn partition_state_label(state: crate::partition_meta::PartitionState) -> &'static str {
    use crate::partition_meta::PartitionState;

    match state {
        PartitionState::Missing => "missing",
        PartitionState::Ready => "ready",
        PartitionState::Splitting => "splitting",
        PartitionState::Merging => "merging",
        PartitionState::Updating => "updating",
        PartitionState::DrainingForSplit => "draining_for_split",
        PartitionState::AddingLevel => "adding_level",
        PartitionState::DeletingForSplit => "deleting_for_split",
    }
}
