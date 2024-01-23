// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref LOAD_DATA_HANDLE_ADD_CHUNK_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_worker_load_data_handle_add_chunk_duration_seconds",
        "Bucketed histogram of load data handle add chunk duration",
        &["task_id"],
        // Start from 10ms.
        exponential_buckets(0.05, 4.0, 5).unwrap()
    )
    .unwrap();
    pub static ref LOAD_DATA_BUILD_SST_DURATION_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_worker_load_data_build_sst_duration_seconds",
        "Bucketed histogram of load data build sst duration",
        &["task_id"],
        // Start from 10ms.
        exponential_buckets(1.0, 8.0, 5).unwrap()
    )
    .unwrap();

        pub static ref LOAD_DATA_BUILD_SST_COUNTER: IntCounter = register_int_counter!(
        "tikv_worker_load_data_build_sst_counter",
        "Total count of build sst files",
        &["task_id"],
        // Start from 10ms.
        exponential_buckets(1.0, 8.0, 5).unwrap()
    )
    .unwrap();
    pub static ref LOAD_DATA_TASK_STATE: GaugeVec = register_gauge_vec!(
        "tikv_worker_load_data_task_state",
        "load data task state changes and corresponding times",
        &["task_id", "state"],
    )
    .unwrap();
}
