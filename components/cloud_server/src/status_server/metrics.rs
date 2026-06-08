// Copyright 2023 PingCAP, Inc.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref STATUS_REQUEST_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_status_server_request_duration_seconds",
        "Bucketed histogram of TiKV status server request duration",
        &["method", "path"],
        exponential_buckets(0.0001, 2.0, 24).unwrap() // 0.1ms ~ 1677.7s
    )
    .unwrap();
    pub static ref SNAPSHOT_CACHE_VALIDATION_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_status_server_kvengine_snapshot_cache_validation_total",
        "Total number of kvengine snapshot cache validation outcomes",
        &["result"],
    )
    .unwrap();
    pub static ref SNAPSHOT_LOCK_CHECK_DURATION: HistogramVec = register_histogram_vec!(
        "tikv_status_server_kvengine_snapshot_lock_check_duration_seconds",
        "Duration of kvengine snapshot lock checking",
        &["result"],
        exponential_buckets(1e-6, 4.0, 12).unwrap() // 1us ~ 4.2s
    )
    .unwrap();
    pub static ref SNAPSHOT_BUILD_DURATION: Histogram = register_histogram!(
        "tikv_status_server_kvengine_snapshot_build_duration_seconds",
        "Duration of kvengine snapshot payload building",
        exponential_buckets(1e-6, 4.0, 12).unwrap() // 1us ~ 4.2s
    )
    .unwrap();
    pub static ref SNAPSHOT_PAYLOAD_BYTES: HistogramVec = register_histogram_vec!(
        "tikv_status_server_kvengine_snapshot_payload_bytes",
        "Payload bytes of kvengine snapshot responses",
        &["part"],
        exponential_buckets(256.0, 2.0, 22).unwrap() // 256B ~ 512MiB
    )
    .unwrap();
    pub static ref DFS_FILE_READ_SEMAPHORE_REJECTED_TOTAL: IntCounter = register_int_counter!(
        "tikv_status_server_dfs_file_read_semaphore_rejected_total",
        "Total number of /dfs/<file_id> requests rejected with 503 due to the concurrency semaphore being exhausted"
    )
    .unwrap();
}
