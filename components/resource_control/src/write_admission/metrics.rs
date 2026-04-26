// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::*;
use prometheus::*;

use super::pressure::{HottestResource, PressureSnapshot};

lazy_static! {
    pub(super) static ref WRITE_ADMISSION_PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_write_admission_pressure",
        "Smoothed write admission pressure by resource",
        &["resource"]
    )
    .unwrap();
    pub(super) static ref WRITE_ADMISSION_HOTTEST_RESOURCE: IntGauge = register_int_gauge!(
        "tikv_write_admission_hottest_resource",
        "Current hottest write admission resource encoded as unavailable=-1, scheduler_cpu=0, raft_worker_cpu=1, wal=2, apply_worker_cpu=3, memtable=4"
    )
    .unwrap();
}

pub(super) fn record_pressure_snapshot(snapshot: &PressureSnapshot) {
    for resource in HottestResource::all() {
        WRITE_ADMISSION_PRESSURE
            .with_label_values(&[resource.as_str()])
            .set(snapshot.smoothed_signals.get(resource));
    }
    let hottest_resource = snapshot
        .hottest()
        .map(|resource| resource.as_index() as i64)
        .unwrap_or(-1);
    WRITE_ADMISSION_HOTTEST_RESOURCE.set(hottest_resource);
}
