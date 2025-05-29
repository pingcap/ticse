// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref KVENGINE_DFS_THROUGHPUT_VEC: IntCounterVec = register_int_counter_vec!(
        "kv_engine_dfs_throughput_bytes",
        "Throughput of kvengine dfs by dfs_type, S3 API type and file type",
        &["dfs_type", "type", "file_type"]
    )
    .unwrap();
    // TODO(hhwyt): The following metrics may also need to be grouped by dfs_type.
    pub static ref KVENGINE_DFS_LATENCY_VEC: HistogramVec = register_histogram_vec!(
        "kv_engine_dfs_latency_ms",
        "Latency of kvengine dfs in ms by S3 API type and file type",
        &["type", "file_type"],
        exponential_buckets(1.0, 2.0, 21).unwrap()
    )
    .unwrap();
    pub static ref KVENGINE_DFS_LATENCY_WITH_RETRY_VEC: HistogramVec = register_histogram_vec!(
        "kv_engine_dfs_latency_with_retry_ms",
        "Latency of kvengine dfs including retry time in ms by S3 API type and file type",
        &["type", "file_type"],
        exponential_buckets(1.0, 2.0, 21).unwrap()
    )
    .unwrap();
    pub static ref KVENGINE_DFS_REQUEST_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "kv_engine_dfs_request_counter",
        "Count of kvengine dfs requests by S3 API type and file type",
        &["type", "file_type"]
    )
    .unwrap();
    pub static ref KVENGINE_DFS_RETRY_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "kv_engine_dfs_retry_counter",
        "Retries counter of kvengine dfs by S3 API type and file type",
        &["type", "file_type"]
    )
    .unwrap();
    pub static ref KVENGINE_CACHEFS_REQ_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "kv_engine_cachefs_req_count",
        "Count of kvengine cachefs requests hit/miss",
        &["type"]
    )
    .unwrap();
}
