// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;
// Reuse raftstore's split-check counters to avoid double-registration when
// both crates are linked into the same process.
pub use raftstore::store::worker::metrics::{
    CHECK_SPILT_COUNTER as CHECK_SPLIT_COUNTER, CHECK_SPILT_HISTOGRAM as CHECK_SPLIT_HISTOGRAM,
};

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
    pub static ref HALF_SPLIT_BUCKET_COUNT: Histogram = register_histogram!(
        "rfstore_half_split_bucket_count",
        "Bucketed histogram of half split checker internal bucket count",
        exponential_buckets(1.0, 2.0, 17).unwrap()
    )
    .unwrap();
}
