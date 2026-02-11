// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;

make_auto_flush_static_metric! {
    pub label_enum RaftEntryFetchKind {
        async_fetch,
        sync_fetch,
        fallback_fetch,
        fetch_invalid,
        fetch_unused,
    }

    pub struct RaftEntryFetches : LocalIntCounter {
        "type" => RaftEntryFetchKind,
    }
}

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

    pub static ref STORE_SYNC_AUX_WORKER_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_sync_aux_worker_duration_seconds",
        "Bucketed histogram of syncing aux workers",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();

    // Raft entry fetches categorized by kind: async, sync, fallback, invalid, unused
    pub static ref RAFT_ENTRY_FETCHES_VEC: IntCounterVec = register_int_counter_vec!(
        "rfstore_raft_entry_fetches_total",
        "Number of raft entry fetches by type",
        &["type"]
    )
    .unwrap();
    pub static ref RAFT_ENTRY_FETCHES: RaftEntryFetches =
        auto_flush_from!(RAFT_ENTRY_FETCHES_VEC, RaftEntryFetches);

    pub static ref RAFT_ENTRY_FETCHES_TASK_DURATION_HISTOGRAM: Histogram =
        register_histogram!(
            "rfstore_raft_entry_fetches_task_duration_seconds",
            "Bucketed histogram of raft entry fetches task duration.",
            exponential_buckets(0.0005, 2.0, 21).unwrap()  // 500us ~ 8.7m
        ).unwrap();
}
