// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;

make_auto_flush_static_metric! {
    pub label_enum CheckSplitStatus {
        all,
        start,
        success,
        abort,
        fail,
        delay,
        ignore,
        ingest_delay,
    }

    pub struct CheckSplitCounter: LocalIntCounter {
        "type" => CheckSplitStatus,
    }
}

lazy_static! {
    pub static ref LOCAL_FILES: IntGauge = register_int_gauge!(
        "rfstore_local_file_on_disk",
        "Number of rfstore local files on disk.",
    )
    .unwrap();
    pub static ref LOCAL_ALIVE_FILES: IntGaugeVec = register_int_gauge_vec!(
        "rfstore_local_file_alive",
        "Number of rfstore local files used by kvengine.",
        &["type"]
    )
    .unwrap();
    pub static ref LOCAL_SKIP_GC_FILES: IntGauge = register_int_gauge!(
        "rfstore_local_file_skip_gc",
        "Number of rfstore local files skipped by gc.",
    )
    .unwrap();
    pub static ref LOCAL_FILE_GC: IntCounterVec = register_int_counter_vec!(
        "rfstore_local_file_gc_total",
        "Total number of rfstore garbage collected of local files.",
        &["type"]
    )
    .unwrap();
    pub static ref LOCAL_PENDING_GC_FILES: IntGauge = register_int_gauge!(
        "rfstore_local_file_pending_gc",
        "Number of rfstore local files pending for gc.",
    )
    .unwrap();
    pub static ref LOCAL_FILE_GC_ERRORS: IntCounterVec = register_int_counter_vec!(
        "rfstore_local_file_error_total",
        "Total number of rfstore local file gc errors.",
        &["type"]
    )
    .unwrap();
    pub static ref CHECK_SPLIT_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_raftstore_check_split_total",
        "Total number of raftstore split check.",
        &["type"]
    )
    .unwrap();
    pub static ref CHECK_SPLIT_COUNTER: CheckSplitCounter =
        auto_flush_from!(CHECK_SPLIT_COUNTER_VEC, CheckSplitCounter);
    pub static ref CHECK_SPLIT_HISTOGRAM: Histogram = register_histogram!(
        "tikv_raftstore_check_split_duration_seconds",
        "Bucketed histogram of raftstore split check duration",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref HALF_SPLIT_BUCKET_COUNT: Histogram = register_histogram!(
        "rfstore_half_split_bucket_count",
        "Bucketed histogram of half split checker internal bucket count",
        exponential_buckets(1.0, 2.0, 17).unwrap()
    )
    .unwrap();
}
