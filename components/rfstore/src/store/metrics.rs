// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref STORE_PROPOSE_SWITCH_MEM_TABLE_COUNTER: IntCounter = register_int_counter!(
        "rfstore_propose_switch_mem_table_counter",
        "Counter of rfstore propose switch mem table",
    )
    .unwrap();
    pub static ref IDLE_PEER_COUNT: IntGauge =
        register_int_gauge!("rfstore_idle_peers_count", "The number of idle peers").unwrap();
    pub static ref LOCK_CACHE_LEN: IntGauge =
        register_int_gauge!("rfstore_lock_cache_len", "The length of lock cache").unwrap();
    pub static ref LOCK_CACHE_CAPCITY: IntGauge =
        register_int_gauge!("rfstore_lock_cache_capacity", "The capacity of lock cache").unwrap();
    pub static ref STORE_INGEST_CONVERT_TASK_STATUS: GaugeVec = register_gauge_vec!(
        "rfstore_ingest_convert_sst_task_status_counter",
        "Counter of rfstore ingest convert sst task status",
        &["status"]
    )
    .unwrap();
    pub static ref RFSTORE_PROPOSE_LOG_SIZE_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_propose_log_size",
        "Bucketed histogram of rfstore proposing log size.",
        exponential_buckets(8.0, 2.0, 22).unwrap()
    )
    .unwrap();

    // LocalReader workload metrics (used for CPU billing / profiling correlation)
    pub static ref RFSTORE_LOCAL_READER_EXECUTED_REQUESTS: IntCounter = register_int_counter!(
        "rfstore_local_reader_executed_requests_total",
        "Total number of raft commands executed directly by rfstore LocalReader"
    )
    .unwrap();

    pub static ref RFSTORE_LOCAL_READER_REDIRECT_REQUESTS: IntCounter = register_int_counter!(
        "rfstore_local_reader_redirect_requests_total",
        "Total number of raft commands redirected by rfstore LocalReader to raftstore"
    )
    .unwrap();

    pub static ref RFSTORE_LOCAL_READER_EXECUTED_CMD_COUNTER_VEC: IntCounterVec =
        register_int_counter_vec!(
            "rfstore_local_reader_executed_cmd_total",
            "Total number of executed sub-requests by rfstore LocalReader, by cmd type",
            &["cmd"]
        )
        .unwrap();
}
