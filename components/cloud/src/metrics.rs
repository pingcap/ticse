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
        "Cloud-reported I/O bandwidth capacity",
        &["provider", "resource", "tier", "direction"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_IOPS: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_iops",
        "Cloud-reported IOPS capacity",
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
    pub static ref IO_CAPACITY_OBSERVE_ENABLED: IntGauge = register_int_gauge!(
        "tikv_io_capacity_observe_enabled",
        "Whether automatic cloud I/O capacity discovery is enabled on this OS; this does not indicate provider availability or sampler activity"
    )
    .unwrap();
    pub static ref IO_CAPACITY_CONTROLLER_STATE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_controller_state",
        "Active source of per-device Low I/O admission",
        &["state"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_DEVICE_INFO: IntGaugeVec = register_int_gauge_vec!(
        "tikv_io_capacity_device_info",
        "Resolved local device to cloud resource mapping",
        &["provider", "resource", "device", "role", "storage_kind"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_EXCEEDED_SIGNAL_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_io_capacity_exceeded_signal_total",
        "AWS EBS detailed-performance samples whose counter increased",
        &["dimension"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_EXCEEDED_PROBE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_io_capacity_exceeded_probe_total",
        "Attempts to read node-local AWS EBS detailed-performance metrics",
        &["result"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_ALIYUN_EXCEEDED_SIGNAL_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_io_capacity_aliyun_exceeded_signal_total",
        "Aliyun CloudLens volume samples with a new IOPS or throughput exceed notification",
        &["dimension"]
    )
    .unwrap();
    pub static ref IO_CAPACITY_ALIYUN_EXCEEDED_PROBE_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_io_capacity_aliyun_exceeded_probe_total",
        "Attempts to query Aliyun CloudLens exceed notifications for active DATA volumes",
        &["result"]
    )
    .unwrap();
}
