// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use prometheus::*;
use prometheus_static_metric::*;
use tracker::with_tls_tracker;

make_auto_flush_static_metric! {
    pub label_enum ExecutorName {
        batch_table_scan,
        batch_index_scan,
        batch_selection,
        batch_simple_aggr,
        batch_fast_hash_aggr,
        batch_slow_hash_aggr,
        batch_stream_aggr,
        batch_limit,
        batch_top_n,
        batch_projection,
        table_scan,
        index_scan,
        selection,
        hash_aggr,
        stream_aggr,
        top_n,
        limit,
        batch_index_lookup,
        batch_index_lookup_table_scan,
    }

    pub struct LocalCoprExecutorCount: LocalIntCounter {
        "type" => ExecutorName,
    }

    pub struct LocalCoprExecutorOutputRows: LocalIntCounter {
        "type" => ExecutorName,
    }

    pub struct LocalCoprExecutorInputRows: LocalIntCounter {
        "type" => ExecutorName,
    }

    pub struct LocalCoprExecutorIterations: LocalIntCounter {
        "type" => ExecutorName,
    }

    pub struct LocalCoprExecutorScanKvBytes: LocalIntCounter {
        "type" => ExecutorName,
    }

    pub struct LocalCoprExecutorWork: LocalIntCounter {
        "type" => ExecutorName,
    }
}

lazy_static::lazy_static! {
    static ref COPR_EXECUTOR_COUNT: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_count",
        "Total number of each executor",
        &["type"]
    )
    .unwrap();

    static ref COPR_EXECUTOR_OUTPUT_ROWS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_output_rows_total",
        "Total output rows produced by each executor type",
        &["type"]
    )
    .unwrap();

    static ref COPR_EXECUTOR_INPUT_ROWS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_input_rows_total",
        "Total input rows consumed by each executor type",
        &["type"]
    )
    .unwrap();

    static ref COPR_EXECUTOR_ITERATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_iterations_total",
        "Total number of next_batch() iterations by each executor type",
        &["type"]
    )
    .unwrap();

    static ref COPR_EXECUTOR_SCAN_KV_BYTES: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_scan_kv_bytes_total",
        "Total input bytes scanned from KV storage by each executor type (key_len + value_len)",
        &["type"]
    )
    .unwrap();

    static ref COPR_EXECUTOR_WORK: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_work_total",
        "Approx compute work units by executor type (unit depends on executor; used for CPU regression/billing)",
        &["type"]
    )
    .unwrap();
}

lazy_static::lazy_static! {
    pub static ref EXECUTOR_COUNT_METRICS: LocalCoprExecutorCount =
        auto_flush_from!(COPR_EXECUTOR_COUNT, LocalCoprExecutorCount);

    pub static ref EXECUTOR_OUTPUT_ROWS_METRICS: LocalCoprExecutorOutputRows =
        auto_flush_from!(COPR_EXECUTOR_OUTPUT_ROWS, LocalCoprExecutorOutputRows);

    pub static ref EXECUTOR_INPUT_ROWS_METRICS: LocalCoprExecutorInputRows =
        auto_flush_from!(COPR_EXECUTOR_INPUT_ROWS, LocalCoprExecutorInputRows);

    pub static ref EXECUTOR_ITERATIONS_METRICS: LocalCoprExecutorIterations =
        auto_flush_from!(COPR_EXECUTOR_ITERATIONS, LocalCoprExecutorIterations);

    pub static ref EXECUTOR_SCAN_KV_BYTES_METRICS: LocalCoprExecutorScanKvBytes =
        auto_flush_from!(COPR_EXECUTOR_SCAN_KV_BYTES, LocalCoprExecutorScanKvBytes);

    pub static ref EXECUTOR_WORK_METRICS: LocalCoprExecutorWork =
        auto_flush_from!(COPR_EXECUTOR_WORK, LocalCoprExecutorWork);
}

lazy_static::lazy_static! {
    pub static ref COPR_STREAM_AGGR_INPUT_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_input_rows_total",
        "Total input rows processed by batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_AGGR_FN_OPS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_aggr_fn_ops_total",
        "Total aggregate function operations in stream aggregation (approx, rows*aggr_fn_len + new_groups*aggr_fn_len)"
    )
    .unwrap();

    pub static ref COPR_RPN_ROW_EXPR_WORK: IntCounter = register_int_counter!(
        "tikv_coprocessor_rpn_row_expr_total",
        "Total row*expr work in RPN (approx, decode + eval, counted as rows * exprs_len)"
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_PROBE_OPS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_probe_total",
        "Total hash table probe operations (approx, per input row) in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_GROUP_KEY_BYTES: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_group_key_bytes_total",
        "Total encoded group key bytes processed (approx) in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_AGGR_FN_OPS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_aggr_fn_ops_total",
        "Total aggregate function operations in hash aggregation (approx, rows*aggr_fn_len + new_groups*aggr_fn_len)",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_TOPN_INPUT_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_topn_input_rows_total",
        "Total input rows processed by top-n executors"
    )
    .unwrap();
}

#[inline]
pub fn record_executor_output_rows(tp: ExecutorName, rows: u64) {
    match tp {
        ExecutorName::batch_table_scan => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_table_scan.inc_by(rows)
        }
        ExecutorName::batch_index_scan => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_index_scan.inc_by(rows)
        }
        ExecutorName::batch_selection => EXECUTOR_OUTPUT_ROWS_METRICS.batch_selection.inc_by(rows),
        ExecutorName::batch_simple_aggr => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_simple_aggr.inc_by(rows)
        }
        ExecutorName::batch_fast_hash_aggr => EXECUTOR_OUTPUT_ROWS_METRICS
            .batch_fast_hash_aggr
            .inc_by(rows),
        ExecutorName::batch_slow_hash_aggr => EXECUTOR_OUTPUT_ROWS_METRICS
            .batch_slow_hash_aggr
            .inc_by(rows),
        ExecutorName::batch_stream_aggr => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_stream_aggr.inc_by(rows)
        }
        ExecutorName::batch_limit => EXECUTOR_OUTPUT_ROWS_METRICS.batch_limit.inc_by(rows),
        ExecutorName::batch_top_n => EXECUTOR_OUTPUT_ROWS_METRICS.batch_top_n.inc_by(rows),
        ExecutorName::batch_projection => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_projection.inc_by(rows)
        }
        ExecutorName::table_scan => EXECUTOR_OUTPUT_ROWS_METRICS.table_scan.inc_by(rows),
        ExecutorName::index_scan => EXECUTOR_OUTPUT_ROWS_METRICS.index_scan.inc_by(rows),
        ExecutorName::selection => EXECUTOR_OUTPUT_ROWS_METRICS.selection.inc_by(rows),
        ExecutorName::hash_aggr => EXECUTOR_OUTPUT_ROWS_METRICS.hash_aggr.inc_by(rows),
        ExecutorName::stream_aggr => EXECUTOR_OUTPUT_ROWS_METRICS.stream_aggr.inc_by(rows),
        ExecutorName::top_n => EXECUTOR_OUTPUT_ROWS_METRICS.top_n.inc_by(rows),
        ExecutorName::limit => EXECUTOR_OUTPUT_ROWS_METRICS.limit.inc_by(rows),
        ExecutorName::batch_index_lookup => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_index_lookup.inc_by(rows)
        }
        ExecutorName::batch_index_lookup_table_scan => EXECUTOR_OUTPUT_ROWS_METRICS
            .batch_index_lookup_table_scan
            .inc_by(rows),
    }
}

#[inline]
pub fn record_executor_input_rows(tp: ExecutorName, rows: u64) {
    match tp {
        ExecutorName::batch_table_scan => EXECUTOR_INPUT_ROWS_METRICS.batch_table_scan.inc_by(rows),
        ExecutorName::batch_index_scan => EXECUTOR_INPUT_ROWS_METRICS.batch_index_scan.inc_by(rows),
        ExecutorName::batch_selection => EXECUTOR_INPUT_ROWS_METRICS.batch_selection.inc_by(rows),
        ExecutorName::batch_simple_aggr => {
            EXECUTOR_INPUT_ROWS_METRICS.batch_simple_aggr.inc_by(rows)
        }
        ExecutorName::batch_fast_hash_aggr => EXECUTOR_INPUT_ROWS_METRICS
            .batch_fast_hash_aggr
            .inc_by(rows),
        ExecutorName::batch_slow_hash_aggr => EXECUTOR_INPUT_ROWS_METRICS
            .batch_slow_hash_aggr
            .inc_by(rows),
        ExecutorName::batch_stream_aggr => {
            EXECUTOR_INPUT_ROWS_METRICS.batch_stream_aggr.inc_by(rows)
        }
        ExecutorName::batch_limit => EXECUTOR_INPUT_ROWS_METRICS.batch_limit.inc_by(rows),
        ExecutorName::batch_top_n => EXECUTOR_INPUT_ROWS_METRICS.batch_top_n.inc_by(rows),
        ExecutorName::batch_projection => EXECUTOR_INPUT_ROWS_METRICS.batch_projection.inc_by(rows),
        ExecutorName::table_scan => EXECUTOR_INPUT_ROWS_METRICS.table_scan.inc_by(rows),
        ExecutorName::index_scan => EXECUTOR_INPUT_ROWS_METRICS.index_scan.inc_by(rows),
        ExecutorName::selection => EXECUTOR_INPUT_ROWS_METRICS.selection.inc_by(rows),
        ExecutorName::hash_aggr => EXECUTOR_INPUT_ROWS_METRICS.hash_aggr.inc_by(rows),
        ExecutorName::stream_aggr => EXECUTOR_INPUT_ROWS_METRICS.stream_aggr.inc_by(rows),
        ExecutorName::top_n => EXECUTOR_INPUT_ROWS_METRICS.top_n.inc_by(rows),
        ExecutorName::limit => EXECUTOR_INPUT_ROWS_METRICS.limit.inc_by(rows),
        ExecutorName::batch_index_lookup => {
            EXECUTOR_INPUT_ROWS_METRICS.batch_index_lookup.inc_by(rows)
        }
        ExecutorName::batch_index_lookup_table_scan => EXECUTOR_INPUT_ROWS_METRICS
            .batch_index_lookup_table_scan
            .inc_by(rows),
    }
}

#[inline]
pub fn record_executor_iterations(tp: ExecutorName, iters: u64) {
    if iters == 0 {
        return;
    }
    match tp {
        ExecutorName::batch_table_scan => {
            EXECUTOR_ITERATIONS_METRICS.batch_table_scan.inc_by(iters)
        }
        ExecutorName::batch_index_scan => {
            EXECUTOR_ITERATIONS_METRICS.batch_index_scan.inc_by(iters)
        }
        ExecutorName::batch_selection => EXECUTOR_ITERATIONS_METRICS.batch_selection.inc_by(iters),
        ExecutorName::batch_simple_aggr => {
            EXECUTOR_ITERATIONS_METRICS.batch_simple_aggr.inc_by(iters)
        }
        ExecutorName::batch_fast_hash_aggr => EXECUTOR_ITERATIONS_METRICS
            .batch_fast_hash_aggr
            .inc_by(iters),
        ExecutorName::batch_slow_hash_aggr => EXECUTOR_ITERATIONS_METRICS
            .batch_slow_hash_aggr
            .inc_by(iters),
        ExecutorName::batch_stream_aggr => {
            EXECUTOR_ITERATIONS_METRICS.batch_stream_aggr.inc_by(iters)
        }
        ExecutorName::batch_limit => EXECUTOR_ITERATIONS_METRICS.batch_limit.inc_by(iters),
        ExecutorName::batch_top_n => EXECUTOR_ITERATIONS_METRICS.batch_top_n.inc_by(iters),
        ExecutorName::batch_projection => {
            EXECUTOR_ITERATIONS_METRICS.batch_projection.inc_by(iters)
        }
        ExecutorName::table_scan => EXECUTOR_ITERATIONS_METRICS.table_scan.inc_by(iters),
        ExecutorName::index_scan => EXECUTOR_ITERATIONS_METRICS.index_scan.inc_by(iters),
        ExecutorName::selection => EXECUTOR_ITERATIONS_METRICS.selection.inc_by(iters),
        ExecutorName::hash_aggr => EXECUTOR_ITERATIONS_METRICS.hash_aggr.inc_by(iters),
        ExecutorName::stream_aggr => EXECUTOR_ITERATIONS_METRICS.stream_aggr.inc_by(iters),
        ExecutorName::top_n => EXECUTOR_ITERATIONS_METRICS.top_n.inc_by(iters),
        ExecutorName::limit => EXECUTOR_ITERATIONS_METRICS.limit.inc_by(iters),
        ExecutorName::batch_index_lookup => {
            EXECUTOR_ITERATIONS_METRICS.batch_index_lookup.inc_by(iters)
        }
        ExecutorName::batch_index_lookup_table_scan => EXECUTOR_ITERATIONS_METRICS
            .batch_index_lookup_table_scan
            .inc_by(iters),
    }
    with_tls_tracker(|tracker| {
        tracker.metrics.coprocessor_executor_iterations = tracker
            .metrics
            .coprocessor_executor_iterations
            .saturating_add(iters);
    });
}

#[inline]
pub fn record_executor_scan_kv_bytes(tp: ExecutorName, bytes: u64) {
    match tp {
        ExecutorName::batch_table_scan => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_table_scan
            .inc_by(bytes),
        ExecutorName::batch_index_scan => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_index_scan
            .inc_by(bytes),
        ExecutorName::batch_selection => {
            EXECUTOR_SCAN_KV_BYTES_METRICS.batch_selection.inc_by(bytes)
        }
        ExecutorName::batch_simple_aggr => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_simple_aggr
            .inc_by(bytes),
        ExecutorName::batch_fast_hash_aggr => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_fast_hash_aggr
            .inc_by(bytes),
        ExecutorName::batch_slow_hash_aggr => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_slow_hash_aggr
            .inc_by(bytes),
        ExecutorName::batch_stream_aggr => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_stream_aggr
            .inc_by(bytes),
        ExecutorName::batch_limit => EXECUTOR_SCAN_KV_BYTES_METRICS.batch_limit.inc_by(bytes),
        ExecutorName::batch_top_n => EXECUTOR_SCAN_KV_BYTES_METRICS.batch_top_n.inc_by(bytes),
        ExecutorName::batch_projection => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_projection
            .inc_by(bytes),
        ExecutorName::table_scan => EXECUTOR_SCAN_KV_BYTES_METRICS.table_scan.inc_by(bytes),
        ExecutorName::index_scan => EXECUTOR_SCAN_KV_BYTES_METRICS.index_scan.inc_by(bytes),
        ExecutorName::selection => EXECUTOR_SCAN_KV_BYTES_METRICS.selection.inc_by(bytes),
        ExecutorName::hash_aggr => EXECUTOR_SCAN_KV_BYTES_METRICS.hash_aggr.inc_by(bytes),
        ExecutorName::stream_aggr => EXECUTOR_SCAN_KV_BYTES_METRICS.stream_aggr.inc_by(bytes),
        ExecutorName::top_n => EXECUTOR_SCAN_KV_BYTES_METRICS.top_n.inc_by(bytes),
        ExecutorName::limit => EXECUTOR_SCAN_KV_BYTES_METRICS.limit.inc_by(bytes),
        ExecutorName::batch_index_lookup => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_index_lookup
            .inc_by(bytes),
        ExecutorName::batch_index_lookup_table_scan => EXECUTOR_SCAN_KV_BYTES_METRICS
            .batch_index_lookup_table_scan
            .inc_by(bytes),
    }
}

#[inline]
pub fn record_executor_work(tp: ExecutorName, work: u64) {
    if work == 0 {
        return;
    }
    match tp {
        ExecutorName::batch_table_scan => EXECUTOR_WORK_METRICS.batch_table_scan.inc_by(work),
        ExecutorName::batch_index_scan => EXECUTOR_WORK_METRICS.batch_index_scan.inc_by(work),
        ExecutorName::batch_selection => EXECUTOR_WORK_METRICS.batch_selection.inc_by(work),
        ExecutorName::batch_simple_aggr => EXECUTOR_WORK_METRICS.batch_simple_aggr.inc_by(work),
        ExecutorName::batch_fast_hash_aggr => {
            EXECUTOR_WORK_METRICS.batch_fast_hash_aggr.inc_by(work)
        }
        ExecutorName::batch_slow_hash_aggr => {
            EXECUTOR_WORK_METRICS.batch_slow_hash_aggr.inc_by(work)
        }
        ExecutorName::batch_stream_aggr => EXECUTOR_WORK_METRICS.batch_stream_aggr.inc_by(work),
        ExecutorName::batch_limit => EXECUTOR_WORK_METRICS.batch_limit.inc_by(work),
        ExecutorName::batch_top_n => EXECUTOR_WORK_METRICS.batch_top_n.inc_by(work),
        ExecutorName::batch_projection => EXECUTOR_WORK_METRICS.batch_projection.inc_by(work),
        ExecutorName::table_scan => EXECUTOR_WORK_METRICS.table_scan.inc_by(work),
        ExecutorName::index_scan => EXECUTOR_WORK_METRICS.index_scan.inc_by(work),
        ExecutorName::selection => EXECUTOR_WORK_METRICS.selection.inc_by(work),
        ExecutorName::hash_aggr => EXECUTOR_WORK_METRICS.hash_aggr.inc_by(work),
        ExecutorName::stream_aggr => EXECUTOR_WORK_METRICS.stream_aggr.inc_by(work),
        ExecutorName::top_n => EXECUTOR_WORK_METRICS.top_n.inc_by(work),
        ExecutorName::limit => EXECUTOR_WORK_METRICS.limit.inc_by(work),
        ExecutorName::batch_index_lookup => EXECUTOR_WORK_METRICS.batch_index_lookup.inc_by(work),
        ExecutorName::batch_index_lookup_table_scan => EXECUTOR_WORK_METRICS
            .batch_index_lookup_table_scan
            .inc_by(work),
    }
    with_tls_tracker(|tracker| match tp {
        ExecutorName::batch_index_scan => {
            tracker.metrics.executor_work_batch_index_scan = tracker
                .metrics
                .executor_work_batch_index_scan
                .saturating_add(work);
        }
        ExecutorName::batch_table_scan => {
            tracker.metrics.executor_work_batch_table_scan = tracker
                .metrics
                .executor_work_batch_table_scan
                .saturating_add(work);
        }
        ExecutorName::batch_selection => {
            tracker.metrics.executor_work_batch_selection = tracker
                .metrics
                .executor_work_batch_selection
                .saturating_add(work);
        }
        ExecutorName::batch_top_n => {
            tracker.metrics.executor_work_batch_top_n = tracker
                .metrics
                .executor_work_batch_top_n
                .saturating_add(work);
        }
        ExecutorName::batch_limit => {
            tracker.metrics.executor_work_batch_limit = tracker
                .metrics
                .executor_work_batch_limit
                .saturating_add(work);
        }
        ExecutorName::batch_simple_aggr => {
            tracker.metrics.executor_work_batch_simple_aggr = tracker
                .metrics
                .executor_work_batch_simple_aggr
                .saturating_add(work);
        }
        ExecutorName::batch_fast_hash_aggr => {
            tracker.metrics.executor_work_batch_fast_hash_aggr = tracker
                .metrics
                .executor_work_batch_fast_hash_aggr
                .saturating_add(work);
        }
        _ => {}
    });
}
