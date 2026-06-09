// Copyright 2025 PingCAP, Inc.

use std::sync::Arc;

use dashmap::DashMap;
use lazy_static::*;
use prometheus::*;

lazy_static! {
    static ref KEYSPACE_LABEL_CACHE: DashMap<u32, Arc<str>> = DashMap::new();

    pub static ref ACTIVE_KEYSPACE_READ_BYTES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_active_keyspace_read_bytes",
        "Total bytes read by active keyspace",
        &["keyspace_id"]
    )
    .unwrap();
    pub static ref REQUEST_WAIT_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_request_wait_duration_seconds",
        "Bucketed histogram of request wait duration",
        &["type"],
        exponential_buckets(0.0001, 2.0, 15).unwrap()  // 100us ~ 3s
    )
    .unwrap();

    // CPU Throttle Metrics
    pub static ref CPU_THROTTLE_ALLOCATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_allocations_total",
        "Total CPU throttle token allocations (success or failure)",
        &["result"]  // result: success, global_exhausted, keyspace_exhausted, fair_share_exceeded
    )
    .unwrap();

    pub static ref CPU_THROTTLE_KEYSPACE_ALLOCATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_keyspace_allocations_total",
        "Total CPU throttle token allocations by keyspace (success or failure)",
        &["keyspace_id", "result"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_REFILL_RATE_ADJUSTMENTS: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_refill_rate_adjustments_total",
        "Total refill rate adjustments due to dynamic adjustment",
        &["level", "direction"]  // level: global/keyspace, direction: increase/decrease
    )
    .unwrap();

    pub static ref CPU_THROTTLE_GLOBAL_BUCKET_AVAILABLE: IntGauge = register_int_gauge!(
        "tikv_cpu_throttle_global_bucket_available_us",
        "Available CPU tokens in global bucket (microseconds)"
    )
    .unwrap();

    pub static ref CPU_THROTTLE_GLOBAL_BUCKET_CAPACITY: IntGauge = register_int_gauge!(
        "tikv_cpu_throttle_global_bucket_capacity_us",
        "Capacity of global CPU token bucket (microseconds)"
    )
    .unwrap();

    pub static ref CPU_THROTTLE_GLOBAL_REFILL_RATE: IntGauge = register_int_gauge!(
        "tikv_cpu_throttle_global_refill_rate_us_per_interval",
        "Current global CPU token refill rate (microseconds per interval)"
    )
    .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_BUCKET_AVAILABLE: IntGauge =
        register_int_gauge!(
            "tikv_cpu_throttle_low_priority_dag_bucket_available_us",
            "Available CPU tokens in the low-priority DAG global bucket (microseconds)"
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_BUCKET_CAPACITY: IntGauge =
        register_int_gauge!(
            "tikv_cpu_throttle_low_priority_dag_bucket_capacity_us",
            "Capacity of the low-priority DAG global bucket (microseconds)"
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_REFILL_RATE: IntGauge =
        register_int_gauge!(
            "tikv_cpu_throttle_low_priority_dag_refill_rate_us_per_interval",
            "Current low-priority DAG bucket refill rate (microseconds per interval)"
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_ALLOCATIONS: IntCounterVec =
        register_int_counter_vec!(
            "tikv_cpu_throttle_low_priority_dag_allocations_total",
            "Total low-priority DAG CPU throttle allocation attempts",
            &["result"]
        )
        .unwrap();

    pub static ref CPU_THROTTLE_KEYSPACE_BUCKET_AVAILABLE: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_cpu_throttle_keyspace_bucket_available_us",
            "Available CPU tokens in keyspace bucket (microseconds)",
            &["keyspace_id"]
        )
        .unwrap();

    pub static ref CPU_THROTTLE_KEYSPACE_BUCKET_CAPACITY: IntGaugeVec = register_int_gauge_vec!(
        "tikv_cpu_throttle_keyspace_bucket_capacity_us",
        "Capacity of keyspace CPU token bucket (microseconds)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_KEYSPACE_REFILL_RATE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_cpu_throttle_keyspace_refill_rate_us_per_interval",
        "Current keyspace CPU token refill rate (microseconds per interval)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_KEYSPACE_INFLIGHT_US: IntGaugeVec = register_int_gauge_vec!(
        "tikv_cpu_throttle_keyspace_inflight_us",
        "Inflight CPU tokens allocated per keyspace (microseconds)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_KEYSPACE_DEBT_US: IntGaugeVec = register_int_gauge_vec!(
        "tikv_cpu_throttle_keyspace_debt_us",
        "Keyspace CPU token debt when inflight exceeds quota (microseconds)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_FAIR_ALLOCATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_fair_allocations_total",
        "Total fair allocation triggers when global CPU > threshold",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_BURST_COUNT: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_burst_total",
        "Total burst allocations when keyspace quota exhausted but global available",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_BURST_TOKENS_USED: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_burst_tokens_used_total",
        "Total CPU tokens used in burst mode (in microseconds)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_TOKEN_WAIT_DURATION_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "tikv_cpu_token_wait_duration_seconds",
        "Histogram of CPU token allocation wait duration",
        &["keyspace_id", "result"]  // result: success, timeout
    )
    .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_CPU_TOKEN_WAIT_DURATION_HISTOGRAM:
        HistogramVec = register_histogram_vec!(
            "tikv_cpu_throttle_low_priority_dag_cpu_token_wait_duration_seconds",
            "Histogram of low-priority DAG CPU token allocation wait duration",
            &["result"]
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_WAIT_DURATION_HISTOGRAM: HistogramVec =
        register_histogram_vec!(
            "tikv_cpu_throttle_low_priority_dag_wait_duration_seconds",
            "Histogram of total low-priority DAG wait duration inside the read pool",
            &["result"]
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_KEYSPACE_WAIT_DURATION_HISTOGRAM: Histogram =
        register_histogram!(
            "tikv_cpu_throttle_low_priority_dag_keyspace_wait_duration_seconds",
            "Histogram of low-priority DAG keyspace wait duration"
        )
        .unwrap();

    pub static ref CPU_TOKEN_RUNTIME_WAIT_DURATION_HISTOGRAM: HistogramVec =
        register_histogram_vec!(
            "tikv_cpu_token_runtime_wait_duration_seconds",
            "Histogram of runtime CPU token allocation wait duration",
            &["keyspace_id", "result"]  // result: success, timeout
        )
        .unwrap();

    pub static ref CPU_TOKEN_RUNTIME_ALLOCATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_token_runtime_allocations_total",
        "Total runtime CPU token allocations",
        &["result"]  // result: success, timeout
    )
    .unwrap();

    pub static ref CPU_TOKEN_RETRY_COUNT: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_token_allocation_retries_total",
        "Total number of retries during CPU token allocation",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_USAGE_MONITOR_GLOBAL: prometheus::Gauge = register_gauge!(
        "tikv_cpu_usage_monitor_global_ratio",
        "Global CPU usage ratio (0.0 - 1.0)"
    )
    .unwrap();

    pub static ref CPU_USAGE_MONITOR_KEYSPACE: prometheus::GaugeVec = register_gauge_vec!(
        "tikv_cpu_usage_monitor_keyspace_ratio",
        "Per-keyspace CPU usage ratio (0.0 - 1.0)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref CPU_THROTTLE_REQUEST_CPU_TIME_HISTOGRAM: HistogramVec =
        register_histogram_vec!(
            "tikv_cpu_throttle_request_cpu_time_seconds",
            "Histogram of CPU time per throttled request",
            &["keyspace_id"]
        )
        .unwrap();

    pub static ref CPU_THROTTLE_REQUEST_ACTUAL_TO_ESTIMATED_RATIO_HISTOGRAM: HistogramVec =
        register_histogram_vec!(
            "tikv_cpu_throttle_request_actual_to_estimated_ratio",
            "Histogram of actual CPU time to estimated ratio per request",
            &["keyspace_id"]
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_REQUEST_CPU_TIME_HISTOGRAM: Histogram =
        register_histogram!(
            "tikv_cpu_throttle_low_priority_dag_request_cpu_time_seconds",
            "Histogram of CPU time per low-priority DAG request"
        )
        .unwrap();

    pub static ref CPU_THROTTLE_LOW_PRIORITY_DAG_REQUEST_ACTUAL_TO_ESTIMATED_RATIO_HISTOGRAM:
        Histogram = register_histogram!(
            "tikv_cpu_throttle_low_priority_dag_actual_to_estimated_ratio",
            "Histogram of actual CPU time to estimated ratio for low-priority DAG requests"
        )
        .unwrap();

    // PD service_limit fetcher metrics
    pub static ref SERVICE_LIMIT_FETCH_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_service_limit_fetch_total",
        "Total PD service_limit fetch attempts",
        &["result"] // result: success, error
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_FETCH_DURATION: Histogram = register_histogram!(
        "tikv_service_limit_fetch_duration_seconds",
        "Histogram of PD service_limit fetch duration"
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_LAST_SUCCESS_TIMESTAMP: Gauge = register_gauge!(
        "tikv_service_limit_last_success_timestamp",
        "Unix timestamp of last successful service_limit fetch"
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_KEYSPACE_VALUE: GaugeVec = register_gauge_vec!(
        "tikv_service_limit_keyspace_value",
        "Current keyspace service_limit value (RU/s)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_KEYSPACE_QUOTA_US: IntGaugeVec = register_int_gauge_vec!(
        "tikv_service_limit_keyspace_quota_us",
        "CPU quota derived from PD service_limit (microseconds per interval)",
        &["keyspace_id"]
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_KEYSPACE_FETCH_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_service_limit_keyspace_fetch_total",
        "Total PD service_limit fetch attempts by keyspace and HTTP status",
        &["keyspace_id", "status"]
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_KEYSPACE_FETCH_ERROR_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_service_limit_keyspace_fetch_error_total",
        "Total PD service_limit fetch errors by keyspace and reason",
        &["keyspace_id", "reason"]
    )
    .unwrap();

    pub static ref SERVICE_LIMIT_KNOWN_KEYSPACES: IntGaugeVec = register_int_gauge_vec!(
        "tikv_service_limit_known_keyspaces",
        "Known keyspaces tracked by the PD service_limit fetcher",
        &["keyspace_id", "source"]
    )
    .unwrap();
}

pub(crate) fn keyspace_label(keyspace_id: u32) -> Arc<str> {
    if let Some(entry) = KEYSPACE_LABEL_CACHE.get(&keyspace_id) {
        return Arc::clone(entry.value());
    }
    let label: Arc<str> = Arc::from(keyspace_id.to_string());
    let entry = KEYSPACE_LABEL_CACHE
        .entry(keyspace_id)
        .or_insert_with(|| Arc::clone(&label));
    Arc::clone(entry.value())
}

pub(crate) fn remove_keyspace_label(keyspace_id: u32) {
    KEYSPACE_LABEL_CACHE.remove(&keyspace_id);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_keyspace_service_limit_and_cpu_allocation_metrics() {
        let keyspace_id = 91_001;
        let keyspace_label = keyspace_label(keyspace_id);
        let keyspace_label = keyspace_label.as_ref();
        let _ = SERVICE_LIMIT_KEYSPACE_FETCH_TOTAL.remove_label_values(&[keyspace_label, "200"]);
        let _ = SERVICE_LIMIT_KEYSPACE_FETCH_ERROR_TOTAL
            .remove_label_values(&[keyspace_label, "empty_body"]);
        let _ = SERVICE_LIMIT_KNOWN_KEYSPACES.remove_label_values(&[keyspace_label, "runtime"]);
        let _ = CPU_THROTTLE_KEYSPACE_ALLOCATIONS
            .remove_label_values(&[keyspace_label, "keyspace_exhausted"]);

        SERVICE_LIMIT_KEYSPACE_FETCH_TOTAL
            .with_label_values(&[keyspace_label, "200"])
            .inc();
        SERVICE_LIMIT_KEYSPACE_FETCH_ERROR_TOTAL
            .with_label_values(&[keyspace_label, "empty_body"])
            .inc();
        SERVICE_LIMIT_KNOWN_KEYSPACES
            .with_label_values(&[keyspace_label, "runtime"])
            .set(1);
        CPU_THROTTLE_KEYSPACE_ALLOCATIONS
            .with_label_values(&[keyspace_label, "keyspace_exhausted"])
            .inc();

        assert_eq!(
            SERVICE_LIMIT_KEYSPACE_FETCH_TOTAL
                .with_label_values(&[keyspace_label, "200"])
                .get(),
            1
        );
        assert_eq!(
            SERVICE_LIMIT_KEYSPACE_FETCH_ERROR_TOTAL
                .with_label_values(&[keyspace_label, "empty_body"])
                .get(),
            1
        );
        assert_eq!(
            SERVICE_LIMIT_KNOWN_KEYSPACES
                .with_label_values(&[keyspace_label, "runtime"])
                .get(),
            1
        );
        assert_eq!(
            CPU_THROTTLE_KEYSPACE_ALLOCATIONS
                .with_label_values(&[keyspace_label, "keyspace_exhausted"])
                .get(),
            1
        );

        let _ = SERVICE_LIMIT_KEYSPACE_FETCH_TOTAL.remove_label_values(&[keyspace_label, "200"]);
        let _ = SERVICE_LIMIT_KEYSPACE_FETCH_ERROR_TOTAL
            .remove_label_values(&[keyspace_label, "empty_body"]);
        let _ = SERVICE_LIMIT_KNOWN_KEYSPACES.remove_label_values(&[keyspace_label, "runtime"]);
        let _ = CPU_THROTTLE_KEYSPACE_ALLOCATIONS
            .remove_label_values(&[keyspace_label, "keyspace_exhausted"]);
        remove_keyspace_label(keyspace_id);
    }
}
