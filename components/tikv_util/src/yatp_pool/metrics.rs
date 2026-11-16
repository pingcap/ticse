// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::sync::Arc;

use lazy_static::lazy_static;
use prometheus::*;

use super::{KeyspaceInnerMetrics, KeyspaceMetrics, RpcWorkerCodecMetrics};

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
    0.0001, 0.0005, 0.001, 0.002, 0.004, 0.008, 0.016, 0.05, 0.1, 0.2, 0.5, 1.0, 5.0, 10.0,
];

/// The metric kind of an RPC worker task.
///
/// The numeric value indexes the per-keyspace RPC poll CPU histogram. Keep
/// existing variants stable and append new ones at the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RpcTaskMetricType {
    /// Receives requests from an RPC stream, including any inline decoding.
    StreamRecv = 0,
    /// Sends responses to an RPC stream, including any inline encoding.
    StreamSend = 1,
    /// Decodes a request body in a separate task selected by `heavy-codec`.
    ServerDecode = 2,
    /// Encodes a response body in a separate task selected by `heavy-codec`.
    ServerEncode = 3,
}

impl RpcTaskMetricType {
    /// Number of RPC task metric types.
    pub const COUNT: usize = 4;

    /// All RPC task metric types, in numeric order.
    pub const ALL: [RpcTaskMetricType; Self::COUNT] = [
        RpcTaskMetricType::StreamRecv,
        RpcTaskMetricType::StreamSend,
        RpcTaskMetricType::ServerDecode,
        RpcTaskMetricType::ServerEncode,
    ];

    /// The `type` label value of this metric type.
    pub fn label(self) -> &'static str {
        match self {
            RpcTaskMetricType::StreamRecv => "stream_recv",
            RpcTaskMetricType::StreamSend => "stream_send",
            RpcTaskMetricType::ServerDecode => "server_decode",
            RpcTaskMetricType::ServerEncode => "server_encode",
        }
    }
}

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
    pub static ref YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_yatp_pool_keyspace_task_active_wall_duration_seconds",
        "Total wall time inside all polls of a completed task, excluding queued and suspended time.",
        &["name", "keyspace_id"],
        YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
    ).unwrap();
    pub static ref YATP_POOL_KEYSPACE_TASK_DISPATCH_WAIT_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_yatp_pool_keyspace_task_dispatch_wait_duration_seconds",
        "Queue enqueue to worker dispatch, including the first dispatch and excluding suspended time.",
        &["name", "keyspace_id"],
        YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
    ).unwrap();
    pub static ref RPC_WORKER_POLL_CPU_DURATION_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_rpc_worker_poll_cpu_duration_seconds",
            "CPU time consumed by each RPC worker task poll, per keyspace and task type.",
            &["name", "keyspace_id", "type"],
            YATP_POOL_KEYSPACE_TASK_SLICE_TIMING_BUCKETS.to_vec()
        )
        .unwrap();
    pub static ref RPC_WORKER_HEAVY_CODEC_PERMIT_WAIT_DURATION_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_rpc_worker_heavy_codec_permit_wait_duration_seconds",
            "Time spent acquiring global execution permits for offloaded RPC codecs.",
            &["name", "keyspace_id"],
            exponential_buckets(5e-4, 2.0, 16).unwrap() // 500us ~ 16.384s
        )
        .unwrap();
    pub static ref RPC_WORKER_HEAVY_CODEC_SPAWN_WAIT_DURATION_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_rpc_worker_heavy_codec_spawn_wait_duration_seconds",
            "Time spent acquiring keyspace backlog permits before spawning RPC codec tasks.",
            &["name", "keyspace_id"],
            exponential_buckets(5e-4, 2.0, 16).unwrap() // 500us ~ 16.384s
        )
        .unwrap();
    pub static ref RPC_WORKER_HEAVY_CODEC_BACKLOG_AT_ENTRY_COUNTER_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_rpc_worker_heavy_codec_backlog_at_entry_total",
            "Sum of per-keyspace codec backlogs observed when heavy codec offload attempts begin, excluding the entering attempt.",
            &["name", "keyspace_id"]
        )
        .unwrap();
    pub static ref RPC_WORKER_HEAVY_CODEC_COUNTER_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_rpc_worker_heavy_codec_total",
            "Heavy codec offload attempts entering admission, including attempts later cancelled or failing to spawn.",
            &["name", "keyspace_id"]
        )
        .unwrap();
    pub static ref RPC_WORKER_HEAVY_CODEC_BYTES_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_rpc_worker_heavy_codec_bytes",
            "Actual bytes processed by offloaded RPC codecs, per keyspace and codec type.",
            &["name", "keyspace_id", "type"],
            exponential_buckets(2.0 * 1024.0 * 1024.0, 2.0, 10).unwrap() // 2MiB ~ 1GiB
        )
        .unwrap();
}

lazy_static! {
    pub static ref YATP_POOL_FAIR_QUEUE_ACTIVE_KEYSPACE_COUNT_GAUGE_VEC: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_yatp_pool_fair_queue_active_keyspace_count",
            "Current number of keyspaces with dedicated groups in the YATP keyspace fair pool's active set.",
            &["name"]
        )
        .unwrap();
    pub static ref YATP_POOL_FAIR_QUEUE_KEYSPACE_PROMOTIONS_COUNTER_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_yatp_pool_fair_queue_keyspace_promotions_total",
            "Total number of keyspaces promoted from shared lanes to dedicated groups.",
            &["name"]
        )
        .unwrap();
    pub static ref YATP_POOL_FAIR_QUEUE_KEYSPACE_REPLACEMENTS_COUNTER_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_yatp_pool_fair_queue_keyspace_replacements_total",
            "Total number of active keyspaces replaced by heavier keyspaces from shared lanes.",
            &["name"]
        )
        .unwrap();
    pub static ref YATP_POOL_FAIR_QUEUE_LANE_TASK_MIGRATIONS_COUNTER_VEC: IntCounterVec =
        register_int_counter_vec!(
            "tikv_yatp_pool_fair_queue_lane_task_migrations_total",
            "Total number of queued task slices moved from a shared lane to the dedicated group of their promoted keyspace.",
            &["name"]
        )
        .unwrap();
}

/// Creates cached Prometheus handles shared by read and write YATP pools.
/// The caller must periodically clean inactive handles independently of queue
/// maintenance, including when fairness is disabled.
pub fn create_keyspace_metrics(pool_name: &str) -> Arc<KeyspaceMetrics> {
    let create_pool_name = pool_name.to_owned();
    let remove_pool_name = pool_name.to_owned();
    KeyspaceMetrics::new(
        YATP_POOL_KEYSPACE_FAIR_GROUP_COUNT_GAUGE_VEC.with_label_values(&[pool_name]),
        move |keyspace_label| {
            let labels = [create_pool_name.as_str(), keyspace_label];
            let rpc_worker_poll_cpu_durations: [Histogram; RpcTaskMetricType::COUNT] =
                RpcTaskMetricType::ALL.map(|task_type| {
                    RPC_WORKER_POLL_CPU_DURATION_HISTOGRAM_VEC.with_label_values(&[
                        create_pool_name.as_str(),
                        keyspace_label,
                        task_type.label(),
                    ])
                });
            KeyspaceInnerMetrics::new(
                YATP_POOL_KEYSPACE_FAIR_QUEUE_LENGTH_HISTOGRAM_VEC.with_label_values(&labels),
                YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAITS_HISTOGRAM_VEC
                    .with_label_values(&labels),
                YATP_POOL_KEYSPACE_TASK_DISPATCH_WAIT_HISTOGRAM_VEC.with_label_values(&labels),
                YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_SCHEDULE_INTERVAL_HISTOGRAM_VEC
                    .with_label_values(&labels),
                YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC.with_label_values(&labels),
                YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC.with_label_values(&labels),
                YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
                    .with_label_values(&labels),
                rpc_worker_poll_cpu_durations,
                RpcWorkerCodecMetrics {
                    pool_name: create_pool_name.clone(),
                    keyspace_label: keyspace_label.to_owned(),
                    heavy_codec_permit_wait_duration:
                        RPC_WORKER_HEAVY_CODEC_PERMIT_WAIT_DURATION_HISTOGRAM_VEC.clone(),
                    heavy_codec_spawn_wait_duration:
                        RPC_WORKER_HEAVY_CODEC_SPAWN_WAIT_DURATION_HISTOGRAM_VEC.clone(),
                    heavy_codec_backlog_at_entry:
                        RPC_WORKER_HEAVY_CODEC_BACKLOG_AT_ENTRY_COUNTER_VEC.clone(),
                    heavy_codec: RPC_WORKER_HEAVY_CODEC_COUNTER_VEC.clone(),
                    heavy_codec_bytes: RPC_WORKER_HEAVY_CODEC_BYTES_HISTOGRAM_VEC.clone(),
                },
            )
        },
        move |keyspace_label| {
            let labels = [remove_pool_name.as_str(), keyspace_label];
            let _ = YATP_POOL_KEYSPACE_TASK_ACTIVE_WALL_DURATION_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_LENGTH_HISTOGRAM_VEC.remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_WAITS_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ =
                YATP_POOL_KEYSPACE_TASK_DISPATCH_WAIT_HISTOGRAM_VEC.remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_FAIR_QUEUE_TASK_SLICE_SCHEDULE_INTERVAL_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_TASK_SLICE_CPU_DURATION_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = YATP_POOL_KEYSPACE_TASK_WALL_TIME_COUNTER_VEC.remove_label_values(&labels);
            let _ = RPC_WORKER_HEAVY_CODEC_PERMIT_WAIT_DURATION_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ = RPC_WORKER_HEAVY_CODEC_SPAWN_WAIT_DURATION_HISTOGRAM_VEC
                .remove_label_values(&labels);
            let _ =
                RPC_WORKER_HEAVY_CODEC_BACKLOG_AT_ENTRY_COUNTER_VEC.remove_label_values(&labels);
            let _ = RPC_WORKER_HEAVY_CODEC_COUNTER_VEC.remove_label_values(&labels);
            for task_type in [
                RpcTaskMetricType::ServerDecode,
                RpcTaskMetricType::ServerEncode,
            ] {
                let _ = RPC_WORKER_HEAVY_CODEC_BYTES_HISTOGRAM_VEC.remove_label_values(&[
                    remove_pool_name.as_str(),
                    keyspace_label,
                    task_type.label(),
                ]);
            }
            for task_type in RpcTaskMetricType::ALL {
                let _ = RPC_WORKER_POLL_CPU_DURATION_HISTOGRAM_VEC.remove_label_values(&[
                    remove_pool_name.as_str(),
                    keyspace_label,
                    task_type.label(),
                ]);
            }
        },
    )
}
