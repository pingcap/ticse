// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref LOAD_DATA_ADD_CHUNK: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_load_data_add_chunk",
        "Bucketed histogram of native br duration",
        &["task_id"],
    )
    .unwrap();
    pub static ref LOAD_DATA_TASK_STATE: GaugeVec = register_gauge_vec!(
        "tikv_worker_load_data_task_state",
        "Total CPU cores quota for TiKV worker",
        &["task_id", "state"],
    )
    .unwrap();
}
