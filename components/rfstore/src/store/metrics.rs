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
        "kind" => RaftEntryFetchKind,
    }
}

lazy_static! {
    pub static ref STORE_PROPOSE_SWITCH_MEM_TABLE_COUNTER: IntCounter = register_int_counter!(
        "rfstore_propose_switch_mem_table_counter",
        "Counter of rfstore propose switch mem table",
    )
    .unwrap();
    pub static ref STORE_INGEST_CONVERT_TASK_STATUS: GaugeVec = register_gauge_vec!(
        "rfstore_ingest_convert_sst_task_status_counter",
        "Counter of rfstore ingest convert sst task status",
        &["status"]
    )
    .unwrap();

    pub static ref STORE_STORE_MSG_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_store_msg_duration_seconds",
        "Bucketed histogram of store message handling duration",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();

    pub static ref STORE_RECV_MSGS_INTERVAL_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_msgs_interval_duration_seconds",
        "Bucketed histogram of receive messages interval duration",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();

    pub static ref STORE_RECV_MSGS_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_msgs_duration_seconds",
        "Bucketed histogram of receive messages duration",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();

    pub static ref STORE_RECV_MSGS_COUNT_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_msgs_count",
        "Bucketed histogram of receive messages count",
        exponential_buckets(16.0, 2.0, 20).unwrap()
    )
    .unwrap();

    pub static ref STORE_RECV_MSGS_SIZE_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_msgs_size_bytes",
        "Bucketed histogram of receive messages size",
        exponential_buckets(16.0, 2.0, 20).unwrap()
    )
    .unwrap();

    pub static ref STORE_SEND_AUX_TASK_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_send_aux_task_duration_seconds",
        "Bucketed histogram of send aux task duration",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();

    pub static ref STORE_PROC_MSGS_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_process_msgs_duration_seconds",
        "Bucketed histogram of process messages duration",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();

    pub static ref STORE_PROC_MSGS_AUX_WORKER_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_process_msgs_aux_worker_duration_seconds",
        "Bucketed histogram of process messages duration in aux workers",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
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
        &["kind"]
    )
    .unwrap();
    pub static ref RAFT_ENTRY_FETCHES: RaftEntryFetches =
        auto_flush_from!(RAFT_ENTRY_FETCHES_VEC, RaftEntryFetches);

    // Duration of async raft entry fetch tasks from schedule to result consumption
    pub static ref RAFT_ENTRY_FETCH_TASK_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_raft_entry_fetch_task_duration_seconds",
        "Duration of async raft entry fetch tasks",
        vec![
            0.001, 0.005, 0.01, 0.025, 0.05,
            0.1, 0.25, 0.5, 1.0, 2.5,
            5.0, 10.0
        ]
    )
    .unwrap();

    pub static ref RAFT_ENTRY_FETCHES_TASK_DURATION_HISTOGRAM: Histogram =
        register_histogram!(
            "tikv_rfstore_entry_fetches_task_duration_seconds",
            "Bucketed histogram of raft entry fetches task duration.",
            exponential_buckets(0.0005, 2.0, 21).unwrap()  // 500us ~ 8.7m
        ).unwrap();
}
