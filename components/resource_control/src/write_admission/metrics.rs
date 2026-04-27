// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use lazy_static::*;
use prometheus::*;

use super::pressure::{HottestResource, PressureSnapshot};

lazy_static! {
    pub(super) static ref WRITE_ADMISSION_SMOOTHED_PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_write_admission_smoothed_pressure",
        "Smoothed write admission pressure by resource",
        &["resource"]
    )
    .unwrap();
    pub(super) static ref WRITE_ADMISSION_RAW_PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_write_admission_raw_pressure",
        "Raw write admission pressure by resource; unavailable resources are exported as 0 and should be interpreted with tikv_write_admission_pressure_available",
        &["resource"]
    )
    .unwrap();
    pub(super) static ref WRITE_ADMISSION_PRESSURE_AVAILABLE: IntGaugeVec =
        register_int_gauge_vec!(
        "tikv_write_admission_pressure_available",
        "Whether the write admission pressure sample is available by resource, encoded as available=1 and unavailable=0",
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
        let resource_label = resource.as_str();
        let smoothed_pressure = snapshot.smoothed_signals.get(resource);
        let raw_pressure = if snapshot.available_signals.get(resource) {
            snapshot.raw_signals.get(resource).clamp(0.0, 1.0)
        } else {
            0.0
        };
        let available = i64::from(snapshot.available_signals.get(resource));
        WRITE_ADMISSION_SMOOTHED_PRESSURE
            .with_label_values(&[resource_label])
            .set(smoothed_pressure);
        WRITE_ADMISSION_RAW_PRESSURE
            .with_label_values(&[resource_label])
            .set(raw_pressure);
        WRITE_ADMISSION_PRESSURE_AVAILABLE
            .with_label_values(&[resource_label])
            .set(available);
    }
    let hottest_resource = snapshot
        .hottest()
        .map(|resource| resource.as_index() as i64)
        .unwrap_or(-1);
    WRITE_ADMISSION_HOTTEST_RESOURCE.set(hottest_resource);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write_admission::{PressureMonitor, PressureSignals};

    fn assert_f64_eq(left: f64, right: f64) {
        assert!((left - right).abs() < 0.000_001, "{left} != {right}");
    }

    #[test]
    fn pressure_snapshot_metrics_export_raw_smoothed_and_available() {
        let monitor = PressureMonitor::new(1);
        monitor.observe(PressureSignals::new(0.25, f64::NAN, 2.0, -0.1, 0.5));

        assert_f64_eq(
            WRITE_ADMISSION_SMOOTHED_PRESSURE
                .with_label_values(&["scheduler_cpu"])
                .get(),
            0.25,
        );
        assert_f64_eq(
            WRITE_ADMISSION_RAW_PRESSURE
                .with_label_values(&["scheduler_cpu"])
                .get(),
            0.25,
        );
        assert_eq!(
            WRITE_ADMISSION_PRESSURE_AVAILABLE
                .with_label_values(&["scheduler_cpu"])
                .get(),
            1,
        );

        assert_f64_eq(
            WRITE_ADMISSION_RAW_PRESSURE
                .with_label_values(&["raft_worker_cpu"])
                .get(),
            0.0,
        );
        assert_eq!(
            WRITE_ADMISSION_PRESSURE_AVAILABLE
                .with_label_values(&["raft_worker_cpu"])
                .get(),
            0,
        );
        assert_f64_eq(
            WRITE_ADMISSION_RAW_PRESSURE
                .with_label_values(&["wal"])
                .get(),
            1.0,
        );
        assert_f64_eq(
            WRITE_ADMISSION_RAW_PRESSURE
                .with_label_values(&["apply_worker_cpu"])
                .get(),
            0.0,
        );
    }
}
