// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;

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

    pub static ref STORE_ACTIVE_AUX_WORKER_COUNT_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_active_aux_worker_count",
        "Histogram of rfstore active aux worker count",
        vec![0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0],
    )
    .unwrap();

    pub static ref STORE_RECEIVE_INBOX_COUNT_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_inbox_count",
        "Histogram of rfstore receive inbox count",
        exponential_buckets(1.0, 2.0, 10).unwrap(),
    )
    .unwrap();

    pub static ref STORE_RECEIVE_MESSAGE_COUNT_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_message_count",
        "Histogram of rfstore receive message count",
        exponential_buckets(1.0, 2.0, 10).unwrap(),
    )
    .unwrap();

    pub static ref STORE_RECEIVE_TICK_COUNT_HISTOGRAM: Histogram = register_histogram!(
        "rfstore_receive_tick_count",
        "Histogram of rfstore receive tick count",
        exponential_buckets(1.0, 2.0, 10).unwrap(),
    )
    .unwrap();
}
