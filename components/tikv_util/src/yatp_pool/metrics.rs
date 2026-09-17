// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::Arc;

use lazy_static::lazy_static;
use prometheus::*;

use super::{KeyspaceInnerMetrics, KeyspaceMetrics, KeyspacePollMetrics};

lazy_static! {
    pub static ref FUTUREPOOL_RUNNING_TASK_VEC: IntGaugeVec = register_int_gauge_vec!(
        "tikv_futurepool_pending_task_total",
        "Current future_pool pending + running tasks.",
        &["name"]
    )
    .unwrap();
    pub static ref FUTUREPOOL_HANDLED_TASK_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_futurepool_handled_task_total",
        "Total number of future_pool handled tasks.",
        &["name"]
    )
    .unwrap();
    pub static ref YATP_POOL_SCHEDULE_WAIT_DURATION_VEC: HistogramVec = register_histogram_vec!(
        "tikv_yatp_pool_schedule_wait_duration",
        "Histogram of yatp pool schedule wait duration.",
        &["name"],
        exponential_buckets(1e-5, 4.0, 12).unwrap() // 10us ~ 41s
    )
    .unwrap();
}

/// Bucket boundaries shared by production and simulator per-keyspace YATP
/// task-slice timing histograms.
pub const YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS: &[f64] = &[
    0.0001, 0.00025, 0.0005, 0.001, 0.002, 0.004, 0.008, 0.012, 0.016, 0.020, 0.050, 0.500, 5.0,
    15.0,
];

lazy_static! {
    pub static ref YATP_POOL_KEYSPACE_FAIR_QUEUE_LENGTH_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_yatp_pool_keyspace_fair_queue_length",
            "Histogram of per-keyspace queued task slices in the YATP keyspace fair pool before a task slice is pushed.",
            &["name", "keyspace_id"],
            exponential_buckets(1.0, 2.0, 12).unwrap()
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAITS_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_waits",
            "Histogram of successful task-slice pops after a task slice is pushed and before it is popped from the YATP keyspace fair pool.",
            &["name", "keyspace_id"],
            exponential_buckets(1.0, 2.0, 12).unwrap()
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAIT_DURATION_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_wait_duration_seconds",
            "Histogram of per-keyspace task-slice wait duration from push to pop in the YATP keyspace fair pool.",
            &["name", "keyspace_id"],
            YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_SCHEDULE_INTERVAL_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_yatp_pool_keyspace_fair_queue_task_slice_schedule_interval_seconds",
            "Histogram of per-keyspace task-slice scheduling intervals since the later of the previous pop and current enqueue; the first slice uses its enqueue time.",
            &["name", "keyspace_id"],
            YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_FAIR_GROUP_COUNT_GAUGE_VEC: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_yatp_pool_keyspace_fair_queue_group_count",
            "Current number of keyspace groups in the YATP keyspace fair pool.",
            &["name"]
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_yatp_pool_keyspace_task_slice_cpu_duration_seconds",
            "Histogram of CPU time spent in one YATP pool task slice for each keyspace.",
            &["name", "keyspace_id"],
            YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC: CounterVec =
        register_counter_vec!(
            "tikv_yatp_pool_keyspace_task_wall_seconds_total",
            "Total wall time consumed by YATP pool task polls for each keyspace.",
            &["name", "keyspace_id"]
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_TASK_SLICE_WALL_DURATION_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_yatp_pool_keyspace_task_slice_wall_duration_seconds",
        "Wall time spent inside one task poll, excluding suspended time.",
        &["name", "keyspace_id"],
        YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
    ).unwrap();
    pub static ref YATP_POOL_KEYSPACE_TASK_SCHEDULE_WAIT_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_yatp_pool_keyspace_task_schedule_wait_duration_seconds",
        "Task submission to first poll, or subsequent enqueue to dispatch, observed once per dispatch.",
        &["name", "keyspace_id", "phase"],
        YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
    ).unwrap();
}

/// Creates cached Prometheus handles shared by read and write YATP pools.
/// The caller must periodically clean inactive handles independently of queue
/// maintenance, including when fairness is disabled.
pub fn create_keyspace_metrics(pool_name: &str) -> Arc<KeyspaceMetrics> {
    let create_pool_name = pool_name.to_owned();
    let remove_pool_name = pool_name.to_owned();
    KeyspaceMetrics::new(
        YATP_POOL_KEYSPACE_FAIR_GROUP_COUNT_GAUGE_VEC.with_label_values(&[pool_name]),
        move |keyspace_id| {
            let keyspace_id = keyspace_id.to_string();
            let labels = [create_pool_name.as_str(), keyspace_id.as_str()];
            let mut metrics = KeyspaceInnerMetrics::new(
                YATP_POOL_KEYSPACE_FAIR_QUEUE_LENGTH_HISTOGRAM_VEC.with_label_values(&labels),
                YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAITS_HISTOGRAM_VEC
                    .with_label_values(&labels),
                YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAIT_DURATION_HISTOGRAM_VEC
                    .with_label_values(&labels),
                YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_SCHEDULE_INTERVAL_HISTOGRAM_VEC
                    .with_label_values(&labels),
                YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC.with_label_values(&labels),
                YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC.with_label_values(&labels),
            );
            metrics.poll_metrics = Some(KeyspacePollMetrics {
                wall_duration: YATP_POOL_KEYSPACE_TASK_SLICE_WALL_DURATION_HISTOGRAM_VEC
                    .with_label_values(&labels),
                first_poll_wait: YATP_POOL_KEYSPACE_TASK_SCHEDULE_WAIT_HISTOGRAM_VEC
                    .with_label_values(&[&create_pool_name, &keyspace_id, "first_poll"]),
                resume_wait: YATP_POOL_KEYSPACE_TASK_SCHEDULE_WAIT_HISTOGRAM_VEC
                    .with_label_values(&[&create_pool_name, &keyspace_id, "resume"]),
            });
            metrics
        },
        move |keyspace_id| {
            let keyspace_id = keyspace_id.to_string();
            let _ = YATP_POOL_KEYSPACE_TASK_SLICE_WALL_DURATION_HISTOGRAM_VEC
                .remove_label_values(&[&remove_pool_name, &keyspace_id]);
            for phase in ["first_poll", "resume"] {
                let _ = YATP_POOL_KEYSPACE_TASK_SCHEDULE_WAIT_HISTOGRAM_VEC.remove_label_values(&[
                    &remove_pool_name,
                    &keyspace_id,
                    phase,
                ]);
            }
            let labels = [remove_pool_name.as_str(), keyspace_id.as_str()];
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_LENGTH_HISTOGRAM_VEC.remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAITS_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAIT_DURATION_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_SCHEDULE_INTERVAL_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC.remove_label_values(&labels);
        },
    )
}
