// Copyright 2026 PingCAP, Inc.

use lazy_static::lazy_static;
use prometheus::*;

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
    pub static ref KEYSPACE_LOCAL_ROW_FILE_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_keyspace_local_row_file_bytes",
        "Allocated local DFS file bytes by keyspace.",
        &["keyspace_id", "component", "state"]
    )
    .unwrap();
    pub static ref KEYSPACE_LOCAL_ROW_FILE_COMPLETE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_keyspace_local_row_file_complete",
        "Whether local DFS file accounting is complete.",
        &["keyspace_id"]
    )
    .unwrap();
    pub static ref STORE_LOCAL_SHARED_BYTES: IntGauge = register_int_gauge!(
        "tikv_store_local_shared_bytes",
        "Allocated local bytes without a unique keyspace owner.",
    )
    .unwrap();
}
