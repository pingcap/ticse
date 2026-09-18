// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use lazy_static::*;
use prometheus::*;

lazy_static! {
    pub static ref CLOUD_REQUEST_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_cloud_request_duration_seconds",
        "Bucketed histogram of cloud requests duration",
        &["cloud", "req"]
    )
    .unwrap();
    pub static ref CLOUD_ERROR_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_cloud_error_count",
        "Total number of credentail errors from EKS env",
        &["cloud", "error"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_BYTES_PER_SECOND: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_bytes_per_second",
        "Cloud-reported volume I/O bandwidth capacity",
        &["provider", "resource", "tier", "direction"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_IOPS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_iops",
        "Cloud-reported volume IOPS capacity",
        &["provider", "resource", "tier", "direction"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_PROBE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_io_capacity_probe_total",
        "I/O capacity discovery attempts",
        &["provider", "result", "stage"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_LAST_OBSERVED_TIMESTAMP_SECONDS: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_io_capacity_last_observed_timestamp_seconds",
            "Unix timestamp of the last successful I/O capacity snapshot",
            &["provider"]
        )
        .unwrap();
    pub static ref IO_CAPACITY_LAST_ATTEMPT_TIMESTAMP_SECONDS: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_io_capacity_last_attempt_timestamp_seconds",
            "Unix timestamp of the last I/O capacity probe attempt",
            &["provider"]
        )
        .unwrap();
    pub static ref IO_CAPACITY_SNAPSHOT_COMPLETE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_snapshot_complete",
        "Whether the latest I/O capacity snapshot is complete",
        &["provider"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_OBSERVE_ENABLED: IntGauge = register_int_gauge!(
        "tikv_io_capacity_observe_enabled",
        "Whether cloud I/O capacity discovery is enabled"
    )
    .unwrap();
    pub static ref IO_CAPACITY_DEVICE_INFO: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_device_info",
        "Resolved local device to cloud resource mapping",
        &["provider", "resource", "device", "role", "storage_kind"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_MODIFICATION_INFO: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_modification_info",
        "Cloud-reported volume specification modification state and available detail",
        &["provider", "resource", "state", "detail"]
    )
    .unwrap();
}
