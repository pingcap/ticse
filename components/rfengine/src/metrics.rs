// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use lazy_static::lazy_static;
use prometheus::*;
use prometheus_static_metric::*;

const WAL_LATENCY_NORMALIZED_BYTES: f64 = 64.0 * 1024.0;
const MAX_WAL_LATENCY_SAMPLES: usize = 8192;

#[derive(Clone, Copy, Debug)]
struct WalWriteLatencySample {
    sequence: u64,
    written_bytes: u64,
    latency_64k_secs: f64,
}

static WAL_LATENCY_SAMPLE_SEQUENCE: AtomicU64 = AtomicU64::new(0);
static WAL_LATENCY_SAMPLE_RECORDING_ENABLED: AtomicBool = AtomicBool::new(true);

lazy_static! {
    static ref WAL_LATENCY_SAMPLES: Mutex<VecDeque<WalWriteLatencySample>> =
        Mutex::new(VecDeque::with_capacity(MAX_WAL_LATENCY_SAMPLES));
}

make_static_metric! {
    pub struct ResourceUsageIntGaugeVec: IntGauge {
        "type" => {
            memory,
            disk,
        },
    }

    pub struct EntriesCountIntGaugeVec: IntGauge {
         "type" => {
             memory,
             offloaded,
         },
     }
}

lazy_static! {
    pub static ref ENGINE_RESOUCE_USAGE: ResourceUsageIntGaugeVec = register_static_int_gauge_vec!(
        ResourceUsageIntGaugeVec,
        "raft_engine_resouce_usage_bytes",
        "Total number of resource usage",
        &["type"],
    )
    .unwrap();
    pub static ref ENGINE_ENTRIES_COUNT: EntriesCountIntGaugeVec = register_static_int_gauge_vec!(
         EntriesCountIntGaugeVec,
         "raft_engine_total_entries_count",
         "Total number of raft entries",
         &["type"],
     )
    .unwrap();
    pub static ref ENGINE_PERSIST_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_persist_duration_seconds",
        "Bucketed histogram of Raft Engine persist duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_ROTATE_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_rotate_duration_seconds",
        "Bucketed histogram of Raft Engine rotate duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_WAL_WRITE_THROTTLE_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_wal_write_throttle_duration_seconds",
        "Bucketed histogram of Raft Engine wal write throttle duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_WAL_WRITE_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_wal_write_duration_seconds",
        "Bucketed histogram of Raft Engine wal write duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_APPLY_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_apply_duration_seconds",
        "Bucketed histogram of Raft Engine apply duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_TRUNCATE_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_truncate_duration_seconds",
        "Bucketed histogram of Raft Engine truncate duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_FETCH_ENTRIES_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_fetch_entries_duration_seconds",
        "Bucketed histogram of Raft Engine fetch entries duration",
        exponential_buckets(0.00005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_COMPACT_WAL_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_compact_wal_duration_seconds",
        "Bucketed histogram of Raft Engine compact WAL duration",
        exponential_buckets(0.0005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_TOTAL_WALS_GAUGE: IntGauge = register_int_gauge!(
        "raft_engine_total_wals_count",
        "Total number of raft WAL logs"
    )
    .unwrap();
    pub static ref ENGINE_PENDING_COMPACTION_WALS_GAUGE: IntGauge = register_int_gauge!(
        "raft_engine_pending_compaction_wals",
        "Total number of pending compaction wals"
    )
    .unwrap();
    pub static ref ENGINE_TAKE_SNAPSHOT_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_take_snapshot_duration_seconds",
        "Bucketed histogram of Raft Engine take snapshot duration",
        exponential_buckets(0.0005, 1.8, 26).unwrap()
    )
    .unwrap();
    pub static ref ENGINE_REGION_WRITE_BATCH_SIZE_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_region_write_batch_size",
        "Bucketed histogram of Raft Engine region write batch size",
        exponential_buckets(16.0, 2.0, 20).unwrap()
    )
    .unwrap();
    pub static ref RFENGINE_RLOG_GC_SIZE: HistogramVec = register_histogram_vec!(
        "raft_engine_log_file_gc_size",
        "Bucketed histogram of raft log gc file size",
        &["status"],
        exponential_buckets(16.0, 2.0, 20).unwrap()
    )
    .unwrap();
    pub static ref RFENGINE_BACKUP_DURATION_HISTOGRAM: HistogramVec = register_histogram_vec!(
        "raft_engine_backup_duration_seconds",
        "Bucketed histogram of rfengine backup duration",
        &["type"], // full or incremental
        exponential_buckets(0.1, 2.0, 20).unwrap() // start from 0.1s
    )
    .unwrap();
    pub static ref RFENGINE_BACKUP_COUNTER: IntCounterVec = register_int_counter_vec!(
        "raft_engine_backup_counter",
        "Counter of rfengine backup",
        &["status"], // success or fail
    )
    .unwrap();
    pub static ref RFENGINE_DFS_WORKER_HEALTHY_GAUGE: IntGauge = register_int_gauge!(
        "raft_engine_dfs_worker_healthy",
        "Status of healthy dfs worker",
    ).unwrap();
    pub static ref RFENGINE_DOUBLE_WRITE_HEALTHY_GAUGE: IntGauge = register_int_gauge!(
        "raft_engine_double_write_healthy",
        "Status of healthy wal double write",
    )
    .unwrap();
    pub static ref RFENGINE_WRITE_THROTTLE_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "raft_engine_write_throttle_duration_seconds",
        "Bucketed histogram of rfengine write throttle duration",
        exponential_buckets(0.01, 2.0, 15).unwrap() // start from 0.01s
    )
    .unwrap();
    pub static ref RFENGINE_DFS_RUNNING_UPLOADS: IntGauge = register_int_gauge!(
        "raft_engine_dfs_running_uploads",
        "Number of running uploads to DFS",
    )
    .unwrap();
    pub static ref RFENGINE_DFS_UPLOAD_BYTES: IntCounter = register_int_counter!(
        "raft_engine_dfs_uploaded_bytes_total",
        "Total number of bytes uploaded to DFS",
    ).unwrap();
    pub static ref RFENGINE_DFS_REQUESTS: IntCounter = register_int_counter!(
        "raft_engine_dfs_requests_total",
        "Total number of requests to DFS",
    ).unwrap();
    pub static ref RFENGINE_DFS_UPLOAD_BYTES_ACKED: IntCounter = register_int_counter!(
        "raft_engine_dfs_uploaded_bytes_acked",
        "Total number of bytes uploaded to DFS",
    ).unwrap();
    pub static ref RFENGINE_DFS_REQUESTS_ACKED: IntCounter = register_int_counter!(
        "raft_engine_dfs_requests_acked",
        "Total number of requests to DFS",
    ).unwrap();
}

/// Append one normalized WAL write latency sample for pressure monitoring.
///
/// Only the request-critical **foreground sync** WAL path should call this
/// (see [`WalWriteLatencySamplePolicy`](crate::writer::WalWriteLatencySamplePolicy)
/// on [`WalWriter`](crate::writer::WalWriter)). Async WAL, secondary
/// double-write, and CLI writers must not feed this stream so admission
/// pressure stays meaningful.
pub fn record_wal_write_latency_sample(write_duration: Duration, written_bytes: usize) {
    if !WAL_LATENCY_SAMPLE_RECORDING_ENABLED.load(Relaxed) {
        return;
    }
    if written_bytes == 0 {
        return;
    }
    let duration_secs = write_duration.as_secs_f64();
    if duration_secs <= 0.0 || !duration_secs.is_finite() {
        return;
    }
    let latency_64k_secs = duration_secs * WAL_LATENCY_NORMALIZED_BYTES / written_bytes as f64;
    let mut samples = WAL_LATENCY_SAMPLES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // The monitor may be disabled after the fast-path check but before this
    // producer reaches the ring. Re-check while holding the ring mutex so
    // disable + clear cannot be followed by a stale push.
    if !WAL_LATENCY_SAMPLE_RECORDING_ENABLED.load(Relaxed) {
        return;
    }
    let sequence = WAL_LATENCY_SAMPLE_SEQUENCE.fetch_add(1, Relaxed) + 1;
    let sample = WalWriteLatencySample {
        sequence,
        written_bytes: written_bytes as u64,
        latency_64k_secs,
    };
    samples.push_back(sample);
    while samples.len() > MAX_WAL_LATENCY_SAMPLES {
        samples.pop_front();
    }
}

pub fn set_wal_write_latency_sample_recording_enabled(enabled: bool) {
    WAL_LATENCY_SAMPLE_RECORDING_ENABLED.store(enabled, Relaxed);
    if !enabled {
        // Drop queued samples at the same producer boundary controlled by the
        // mutex. StorageWritePressureSource advances its local consumer
        // sequence when it disables the monitor, so re-enable observes only
        // fresh foreground WAL samples.
        WAL_LATENCY_SAMPLES
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }
}

pub fn wal_write_latency_sample_sequence() -> u64 {
    WAL_LATENCY_SAMPLE_SEQUENCE.load(Relaxed)
}

/// Returns `(latest_sequence, latency_64k_samples)` recorded since
/// `last_sequence`.
///
/// Samples originate only from WAL flushes that opted into
/// [`record_wal_write_latency_sample`](record_wal_write_latency_sample).
pub fn wal_write_latency_64k_samples_since(
    last_sequence: u64,
    min_written_bytes: u64,
) -> (u64, Vec<f64>) {
    if WAL_LATENCY_SAMPLE_SEQUENCE.load(Relaxed) <= last_sequence {
        return (last_sequence, Vec::new());
    }
    let samples = WAL_LATENCY_SAMPLES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let latest_sequence = samples
        .back()
        .map(|sample| sample.sequence)
        .unwrap_or(last_sequence);
    let latency_samples =
        collect_wal_write_latency_64k_samples_since(&samples, last_sequence, min_written_bytes);
    (latest_sequence, latency_samples)
}

fn collect_wal_write_latency_64k_samples_since(
    samples: &VecDeque<WalWriteLatencySample>,
    last_sequence: u64,
    min_written_bytes: u64,
) -> Vec<f64> {
    let mut latency_samples = samples
        .iter()
        .rev()
        .take_while(|sample| sample.sequence > last_sequence)
        .filter(|sample| sample.written_bytes >= min_written_bytes)
        .map(|sample| sample.latency_64k_secs)
        .collect::<Vec<_>>();
    latency_samples.reverse();
    latency_samples
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wal_write_latency_samples_since_collects_only_new_suffix() {
        let samples = (1..=5)
            .map(|sequence| WalWriteLatencySample {
                sequence,
                written_bytes: 64 * 1024,
                latency_64k_secs: sequence as f64,
            })
            .collect::<VecDeque<_>>();

        let latency_samples = collect_wal_write_latency_64k_samples_since(&samples, 3, 16 * 1024);

        assert_eq!(latency_samples, vec![4.0, 5.0]);
    }

    #[test]
    fn wal_write_latency_samples_since_filters_new_small_writes() {
        let mut samples = VecDeque::new();
        samples.push_back(WalWriteLatencySample {
            sequence: 1,
            written_bytes: 64 * 1024,
            latency_64k_secs: 1.0,
        });
        samples.push_back(WalWriteLatencySample {
            sequence: 2,
            written_bytes: 4 * 1024,
            latency_64k_secs: 2.0,
        });
        samples.push_back(WalWriteLatencySample {
            sequence: 3,
            written_bytes: 64 * 1024,
            latency_64k_secs: 3.0,
        });

        let latency_samples = collect_wal_write_latency_64k_samples_since(&samples, 0, 16 * 1024);

        assert_eq!(latency_samples, vec![1.0, 3.0]);
    }

    #[test]
    fn wal_write_latency_recording_can_be_disabled() {
        let baseline = WAL_LATENCY_SAMPLE_SEQUENCE.load(Relaxed);
        set_wal_write_latency_sample_recording_enabled(false);
        record_wal_write_latency_sample(Duration::from_millis(1), 64 * 1024);
        assert_eq!(WAL_LATENCY_SAMPLE_SEQUENCE.load(Relaxed), baseline);

        set_wal_write_latency_sample_recording_enabled(true);
        record_wal_write_latency_sample(Duration::from_millis(1), 64 * 1024);
        assert_eq!(WAL_LATENCY_SAMPLE_SEQUENCE.load(Relaxed), baseline + 1);

        let (latest_sequence, samples) = wal_write_latency_64k_samples_since(baseline, 16 * 1024);
        assert_eq!(latest_sequence, baseline + 1);
        assert_eq!(samples.len(), 1);
    }
}

#[cfg(feature = "testexport")]
lazy_static! {
    pub static ref RFENGINE_DFS_WORKER_BECOME_UNHEALTHY_COUNTER: IntCounter =
        register_int_counter!(
            "raft_engine_dfs_worker_become_unhealthy_counter",
            "Counter of rfengine DFS worker become unhealthy",
        )
        .unwrap();
}
