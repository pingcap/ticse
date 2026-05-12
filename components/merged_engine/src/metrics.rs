// Copyright 2026 PingCAP, Inc.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref SYNC_REGIONS_COUNTER: IntCounter = register_int_counter!(
        "tikv_cdc_merged_engine_sync_regions_counter",
        "Counter for sync regions"
    )
    .unwrap();
}
