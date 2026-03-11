// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::lazy_static;
use prometheus::{register_int_gauge, IntGauge};

lazy_static! {
    pub static ref ENCRYPTION_CONF_CHANGE_RUNNING_JOBS_GAUGE: IntGauge = register_int_gauge!(
        "tikv_encryption_conf_change_running_jobs",
        "Number of running encryption conf-change rollout jobs"
    )
    .unwrap();
}
