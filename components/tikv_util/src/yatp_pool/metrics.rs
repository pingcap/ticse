// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcTaskMetricType {
    /// Receives requests from an RPC stream, including any inline decoding.
    StreamRecv,
    /// Sends responses to an RPC stream, including any inline encoding.
    StreamSend,
    /// Decodes a request body in a separate task selected by `heavy-codec`.
    ServerDecode,
    /// Encodes a response body in a separate task selected by `heavy-codec`.
    ServerEncode,
    /// Decodes a response from a remote coprocessor worker.
    RemoteCopDecode,
}

impl RpcTaskMetricType {
    /// All RPC task metric types.
    pub const ALL: [Self; 5] = [
        Self::StreamRecv,
        Self::StreamSend,
        Self::ServerDecode,
        Self::ServerEncode,
        Self::RemoteCopDecode,
    ];

    /// Returns whether this task is an offloaded codec.
    pub fn is_codec(self) -> bool {
        match self {
            Self::StreamRecv | Self::StreamSend => false,
            Self::ServerDecode | Self::ServerEncode | Self::RemoteCopDecode => true,
        }
    }

    /// The `type` label value of this metric type.
    pub fn label(self) -> &'static str {
        match self {
            RpcTaskMetricType::StreamRecv => "stream_recv",
            RpcTaskMetricType::StreamSend => "stream_send",
            RpcTaskMetricType::ServerDecode => "server_decode",
            RpcTaskMetricType::ServerEncode => "server_encode",
            RpcTaskMetricType::RemoteCopDecode => "client_decode",
        }
    }
}

lazy_static! {
    pub static ref YATP_POOL_KEYSPACE_LAST_MAINTAIN_TS: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_yatp_pool_keyspace_last_maintain_ts",
            "Unix timestamp in seconds of the last completed keyspace metrics maintenance pass.",
            &["name"]
        )
        .unwrap();
    pub static ref YATP_POOL_KEYSPACE_LAST_ACTIVE_TS: IntGaugeVec =
        register_int_gauge_vec!(
            "tikv_yatp_pool_keyspace_last_active_ts",
            "Unix timestamp in seconds of the last activity of a keyspace's YATP metrics.",
            &["name", "keyspace_id", "keyspace_name"]
        )
        .unwrap();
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
            "Combined async wait for keyspace backlog and global execution permits before RPC codec execution; excludes uncontended acquisitions and worker queueing.",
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
/// The caller must periodically maintain keyspace metrics independently of
/// queue maintenance, including when fairness is disabled.
pub fn create_keyspace_metrics(
    pool_name: &str,
    keyspace_name_resolver: impl Fn(u32) -> Option<Arc<String>> + Send + Sync + 'static,
) -> Arc<KeyspaceMetrics> {
    let create_pool_name = pool_name.to_owned();
    let remove_pool_name = pool_name.to_owned();
    KeyspaceMetrics::new(
        YATP_POOL_KEYSPACE_FAIR_GROUP_COUNT_GAUGE_VEC.with_label_values(&[pool_name]),
        YATP_POOL_KEYSPACE_LAST_MAINTAIN_TS.with_label_values(&[pool_name]),
        move |keyspace_label| {
            let labels = [create_pool_name.as_str(), keyspace_label];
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
                RpcWorkerCodecMetrics {
                    pool_name: create_pool_name.clone(),
                    keyspace_label: keyspace_label.to_owned(),
                    poll_cpu_duration: RPC_WORKER_POLL_CPU_DURATION_HISTOGRAM_VEC.clone(),
                    heavy_codec_permit_wait_duration:
                        RPC_WORKER_HEAVY_CODEC_PERMIT_WAIT_DURATION_HISTOGRAM_VEC.clone(),
                    heavy_codec_backlog_at_entry:
                        RPC_WORKER_HEAVY_CODEC_BACKLOG_AT_ENTRY_COUNTER_VEC.clone(),
                    heavy_codec: RPC_WORKER_HEAVY_CODEC_COUNTER_VEC.clone(),
                    heavy_codec_bytes: RPC_WORKER_HEAVY_CODEC_BYTES_HISTOGRAM_VEC.clone(),
                },
            )
        },
        move |keyspace_label, keyspace_name| {
            if let Some(name) = keyspace_name {
                let _ = YATP_POOL_KEYSPACE_LAST_ACTIVE_TS.remove_label_values(&[
                    &remove_pool_name,
                    keyspace_label,
                    name,
                ]);
            }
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
            let _ =
                RPC_WORKER_HEAVY_CODEC_BACKLOG_AT_ENTRY_COUNTER_VEC.remove_label_values(&labels);
            let _ = RPC_WORKER_HEAVY_CODEC_COUNTER_VEC.remove_label_values(&labels);
            for task_type in RpcTaskMetricType::ALL {
                let labels = [remove_pool_name.as_str(), keyspace_label, task_type.label()];
                let _ = RPC_WORKER_POLL_CPU_DURATION_HISTOGRAM_VEC.remove_label_values(&labels);
                if task_type.is_codec() {
                    let _ = RPC_WORKER_HEAVY_CODEC_BYTES_HISTOGRAM_VEC.remove_label_values(&labels);
                }
            }
        },
        keyspace_name_resolver,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use prometheus::core::Collector;

    use super::*;
    use crate::{
        time::UnixSecs,
        yatp_pool::{KeyspaceMetricsKey, set_now_coarse_secs_for_test},
    };

    #[test]
    fn test_pool_maintenance_timestamp_updates_after_an_empty_pass() {
        const POOL: &str = "pool-maintenance-timestamp-test";
        const INTERVAL: u64 = KeyspaceMetrics::KEYSPACE_METRICS_MAINTENANCE_INTERVAL.as_secs();

        set_now_coarse_secs_for_test(Some(0));
        defer!(set_now_coarse_secs_for_test(None));
        let metrics = create_keyspace_metrics(POOL, |_| None);
        let timestamp = YATP_POOL_KEYSPACE_LAST_MAINTAIN_TS.with_label_values(&[POOL]);
        assert_eq!(timestamp.get(), 0);

        set_now_coarse_secs_for_test(Some(INTERVAL - 1));
        metrics.maintain_keyspace_metrics_if_needed();
        assert_eq!(timestamp.get(), 0);

        set_now_coarse_secs_for_test(Some(INTERVAL));
        let before_maintenance = UnixSecs::now().into_inner();
        metrics.maintain_keyspace_metrics_if_needed();
        assert!(
            (before_maintenance..=UnixSecs::now().into_inner()).contains(&(timestamp.get() as u64))
        );
    }

    #[test]
    fn test_last_activity_timestamp_is_published_only_during_maintenance() {
        const ID: u32 = 71;
        const NAME: &str = "maintenance-timestamp-test-keyspace";
        const READ_POOL: &str = "maintenance-timestamp-test-read";
        const WRITE_POOL: &str = "maintenance-timestamp-test-scheduler";
        const INTERVAL: u64 = KeyspaceMetrics::KEYSPACE_METRICS_MAINTENANCE_INTERVAL.as_secs();
        let id_label = ID.to_string();
        let samples = |pool: &str, keyspace_id: &str, keyspace_name: &str| {
            YATP_POOL_KEYSPACE_LAST_ACTIVE_TS
                .collect()
                .iter()
                .filter(|family| family.get_name() == "tikv_yatp_pool_keyspace_last_active_ts")
                .flat_map(|family| family.get_metric())
                .filter(|metric| {
                    let labels = metric.get_label();
                    labels
                        .iter()
                        .any(|label| label.get_name() == "name" && label.get_value() == pool)
                        && labels.iter().any(|label| {
                            label.get_name() == "keyspace_id" && label.get_value() == keyspace_id
                        })
                })
                .map(|metric| {
                    assert_eq!(metric.get_label().len(), 3);
                    assert!(metric.get_label().iter().any(|label| {
                        label.get_name() == "keyspace_name" && label.get_value() == keyspace_name
                    }));
                    metric.get_gauge().get_value()
                })
                .collect::<Vec<_>>()
        };

        let named_samples = |pool: &str| samples(pool, &id_label, NAME);
        let tail_samples = || samples(READ_POOL, "tail", "");
        let assert_sample_age = |samples: &[f64], unix_before: f64, age: u64| {
            assert_eq!(samples.len(), 1);
            let age = age as f64;
            assert!(
                (unix_before - age..=UnixSecs::now().into_inner() as f64 - age)
                    .contains(&samples[0])
            );
        };

        set_now_coarse_secs_for_test(Some(0));
        defer!(set_now_coarse_secs_for_test(None));
        let read_name_available = Arc::new(AtomicBool::new(false));
        let read = create_keyspace_metrics(READ_POOL, {
            let available = read_name_available.clone();
            move |id| {
                assert_eq!(id, ID);
                available
                    .load(Ordering::Relaxed)
                    .then(|| Arc::new(NAME.to_owned()))
            }
        });
        let write = create_keyspace_metrics(WRITE_POOL, |id| {
            assert_eq!(id, ID);
            Some(Arc::new(NAME.to_owned()))
        });
        let key = KeyspaceMetricsKey::Keyspace(ID);
        let tail = read.get_keyspace_metrics(KeyspaceMetricsKey::Tail);
        let read_handle = read.get_keyspace_metrics(key);
        set_now_coarse_secs_for_test(Some(INTERVAL));
        let before_maintenance = UnixSecs::now().into_inner() as f64;
        read.maintain_keyspace_metrics_if_needed();
        assert!(named_samples(READ_POOL).is_empty());
        assert_sample_age(&tail_samples(), before_maintenance, INTERVAL);

        // Each pool publishes its timestamp once the name is known.
        let write_handle = write.get_keyspace_metrics(key);
        assert!(named_samples(WRITE_POOL).is_empty());
        set_now_coarse_secs_for_test(Some(2 * INTERVAL));
        read_name_available.store(true, Ordering::Relaxed);
        let before_maintenance = UnixSecs::now().into_inner() as f64;
        read.maintain_keyspace_metrics_if_needed();
        write.maintain_keyspace_metrics_if_needed();
        let read_samples = named_samples(READ_POOL);
        let write_samples = named_samples(WRITE_POOL);
        assert_sample_age(&read_samples, before_maintenance, 2 * INTERVAL);
        assert_sample_age(&write_samples, before_maintenance, INTERVAL);
        let tail_before_activity = tail_samples();

        // A task updates its activity immediately. The exported gauge changes
        // only after maintenance and reports the earlier task time.
        set_now_coarse_secs_for_test(Some(3 * INTERVAL - 10));
        read_handle.renew_active();
        read.maintain_keyspace_metrics_if_needed();
        assert_eq!(named_samples(READ_POOL), read_samples);
        assert_eq!(tail_samples(), tail_before_activity);
        set_now_coarse_secs_for_test(Some(3 * INTERVAL));
        let before_maintenance = UnixSecs::now().into_inner() as f64;
        read_name_available.store(false, Ordering::Relaxed);
        read.maintain_keyspace_metrics_if_needed();
        assert_sample_age(&named_samples(READ_POOL), before_maintenance, 10);
        assert_sample_age(&tail_samples(), before_maintenance, 3 * INTERVAL);
        assert_eq!(named_samples(WRITE_POOL), write_samples);

        let inactive_at = 3 * INTERVAL + KeyspaceMetrics::MAX_KEYSPACE_METRICS_INACTIVE_SECS + 1;
        set_now_coarse_secs_for_test(Some(inactive_at));
        drop(read_handle);
        drop(tail);
        read.maintain_keyspace_metrics_if_needed();
        assert!(named_samples(READ_POOL).is_empty());
        assert!(tail_samples().is_empty());
        assert_eq!(named_samples(WRITE_POOL), write_samples);
        drop(write_handle);
        write.maintain_keyspace_metrics_if_needed();
        assert!(named_samples(WRITE_POOL).is_empty());

        let recreated = read.get_keyspace_metrics(key);
        assert!(named_samples(READ_POOL).is_empty());
        set_now_coarse_secs_for_test(Some(inactive_at + INTERVAL));
        read_name_available.store(true, Ordering::Relaxed);
        let before_maintenance = UnixSecs::now().into_inner() as f64;
        read.maintain_keyspace_metrics_if_needed();
        assert_sample_age(&named_samples(READ_POOL), before_maintenance, INTERVAL);
        drop(recreated);
        set_now_coarse_secs_for_test(Some(
            inactive_at + INTERVAL + KeyspaceMetrics::MAX_KEYSPACE_METRICS_INACTIVE_SECS + 1,
        ));
        read.maintain_keyspace_metrics_if_needed();
        assert!(named_samples(READ_POOL).is_empty());
    }
}
