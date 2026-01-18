// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use prometheus::*;
use prometheus_static_metric::*;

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

    pub struct LocalCoprExecutorIterations: LocalIntCounter {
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

    static ref COPR_EXECUTOR_ITERATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_executor_iterations_total",
        "Total number of next_batch() iterations by each executor type",
        &["type"]
    )
    .unwrap();
}

lazy_static::lazy_static! {
    pub static ref EXECUTOR_COUNT_METRICS: LocalCoprExecutorCount =
        auto_flush_from!(COPR_EXECUTOR_COUNT, LocalCoprExecutorCount);

    pub static ref EXECUTOR_OUTPUT_ROWS_METRICS: LocalCoprExecutorOutputRows =
        auto_flush_from!(COPR_EXECUTOR_OUTPUT_ROWS, LocalCoprExecutorOutputRows);

    pub static ref EXECUTOR_ITERATIONS_METRICS: LocalCoprExecutorIterations =
        auto_flush_from!(COPR_EXECUTOR_ITERATIONS, LocalCoprExecutorIterations);
}

lazy_static::lazy_static! {
    pub static ref COPR_STREAM_AGGR_INPUT_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_input_rows_total",
        "Total input rows processed by batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_KEY_COMPARE_OPS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_key_compare_total",
        "Total group key compare operations (approx) in batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_UPDATE_OPS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_update_total",
        "Total aggregate state update operations (approx) in batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_NEW_GROUPS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_new_groups_total",
        "Total number of newly created groups in batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_STATE_CREATE_OPS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_state_create_total",
        "Total aggregate state creations (approx) in batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_GROUP_BY_EVAL_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_group_by_eval_rows_total",
        "Total rows evaluated for group-by expressions (approx) in batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_STREAM_AGGR_AGGR_ARG_EVAL_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_stream_aggr_aggr_arg_eval_rows_total",
        "Total rows evaluated for aggregate argument expressions (approx) in batch stream aggregation"
    )
    .unwrap();

    pub static ref COPR_RPN_DECODE_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_rpn_decode_rows_total",
        "Total decoded row*expr work in RPN (approx, counted as rows * exprs_len)"
    )
    .unwrap();

    pub static ref COPR_RPN_EVAL_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_rpn_eval_rows_total",
        "Total evaluated row*expr work in RPN (approx, counted as rows * exprs_len)"
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_INPUT_ROWS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_input_rows_total",
        "Total input rows processed by hash aggregation executors",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_PROBE_OPS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_probe_total",
        "Total hash table probe operations (approx, per input row) in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_NEW_GROUPS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_new_groups_total",
        "Total newly created groups in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_STATE_CREATE_OPS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_state_create_total",
        "Total aggregate state creations (approx) in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_UPDATE_OPS: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_update_total",
        "Total aggregate state update operations (approx) in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_GROUP_KEY_BYTES: IntCounterVec = register_int_counter_vec!(
        "tikv_coprocessor_hash_aggr_group_key_bytes_total",
        "Total encoded group key bytes processed (approx) in hash aggregation",
        &["type"]
    )
    .unwrap();

    pub static ref COPR_HASH_AGGR_AGGR_ARG_EVAL_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_hash_aggr_aggr_arg_eval_rows_total",
        "Total rows evaluated for aggregate argument expressions in hash aggregation (approx, rows * aggr_fn_len)"
    )
    .unwrap();

    pub static ref COPR_TOPN_INPUT_ROWS: IntCounter = register_int_counter!(
        "tikv_coprocessor_topn_input_rows_total",
        "Total input rows processed by top-n executors"
    )
    .unwrap();

    pub static ref COPR_TOPN_ADD_ROW: IntCounter = register_int_counter!(
        "tikv_coprocessor_topn_add_row_total",
        "Total rows fed into TopN heap (calls to add_row)"
    )
    .unwrap();

    pub static ref COPR_TOPN_SORT_KEY_COMPARE_OPS: IntCounter = register_int_counter!(
        "tikv_coprocessor_topn_sort_key_compare_total",
        "Total sort key compare operations (approx) in TopN (rows * log2(n) * order_by_len)"
    )
    .unwrap();
}

#[inline]
pub fn record_executor_output_rows(tp: ExecutorName, rows: u64) {
    match tp {
        ExecutorName::batch_table_scan => EXECUTOR_OUTPUT_ROWS_METRICS.batch_table_scan.inc_by(rows),
        ExecutorName::batch_index_scan => EXECUTOR_OUTPUT_ROWS_METRICS.batch_index_scan.inc_by(rows),
        ExecutorName::batch_selection => EXECUTOR_OUTPUT_ROWS_METRICS.batch_selection.inc_by(rows),
        ExecutorName::batch_simple_aggr => EXECUTOR_OUTPUT_ROWS_METRICS.batch_simple_aggr.inc_by(rows),
        ExecutorName::batch_fast_hash_aggr => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_fast_hash_aggr.inc_by(rows)
        }
        ExecutorName::batch_slow_hash_aggr => {
            EXECUTOR_OUTPUT_ROWS_METRICS.batch_slow_hash_aggr.inc_by(rows)
        }
        ExecutorName::batch_stream_aggr => EXECUTOR_OUTPUT_ROWS_METRICS.batch_stream_aggr.inc_by(rows),
        ExecutorName::batch_limit => EXECUTOR_OUTPUT_ROWS_METRICS.batch_limit.inc_by(rows),
        ExecutorName::batch_top_n => EXECUTOR_OUTPUT_ROWS_METRICS.batch_top_n.inc_by(rows),
        ExecutorName::batch_projection => EXECUTOR_OUTPUT_ROWS_METRICS.batch_projection.inc_by(rows),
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
        ExecutorName::batch_index_lookup_table_scan => {
            EXECUTOR_OUTPUT_ROWS_METRICS
                .batch_index_lookup_table_scan
                .inc_by(rows)
        }
    }
}

#[inline]
pub fn record_executor_iterations(tp: ExecutorName, iters: u64) {
    match tp {
        ExecutorName::batch_table_scan => EXECUTOR_ITERATIONS_METRICS.batch_table_scan.inc_by(iters),
        ExecutorName::batch_index_scan => EXECUTOR_ITERATIONS_METRICS.batch_index_scan.inc_by(iters),
        ExecutorName::batch_selection => EXECUTOR_ITERATIONS_METRICS.batch_selection.inc_by(iters),
        ExecutorName::batch_simple_aggr => EXECUTOR_ITERATIONS_METRICS.batch_simple_aggr.inc_by(iters),
        ExecutorName::batch_fast_hash_aggr => {
            EXECUTOR_ITERATIONS_METRICS.batch_fast_hash_aggr.inc_by(iters)
        }
        ExecutorName::batch_slow_hash_aggr => {
            EXECUTOR_ITERATIONS_METRICS.batch_slow_hash_aggr.inc_by(iters)
        }
        ExecutorName::batch_stream_aggr => EXECUTOR_ITERATIONS_METRICS.batch_stream_aggr.inc_by(iters),
        ExecutorName::batch_limit => EXECUTOR_ITERATIONS_METRICS.batch_limit.inc_by(iters),
        ExecutorName::batch_top_n => EXECUTOR_ITERATIONS_METRICS.batch_top_n.inc_by(iters),
        ExecutorName::batch_projection => EXECUTOR_ITERATIONS_METRICS.batch_projection.inc_by(iters),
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
        ExecutorName::batch_index_lookup_table_scan => {
            EXECUTOR_ITERATIONS_METRICS
                .batch_index_lookup_table_scan
                .inc_by(iters)
        }
    }
}
