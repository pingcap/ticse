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
