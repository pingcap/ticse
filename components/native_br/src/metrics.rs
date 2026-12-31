// Copyright 2024 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use lazy_static::lazy_static;
use prometheus::*;

lazy_static! {
    pub static ref RAFT_LOG_BACKUP_KEYSPACE_DURATION_SECONDS: HistogramVec =
        register_histogram_vec!(
            "native_br_raft_log_backup_keyspace_duration_seconds",
            "Duration of one scheduled keyspace backup attempt or manifest GC scan, excluding scheduling and retry delays",
            &["operation", "result"],
            exponential_buckets(0.001, 2.0, 22).unwrap()
        )
        .unwrap();
    pub static ref RAFT_LOG_BACKUP_INCREMENTAL_INTERVAL_EXCEEDED: IntCounter =
        register_int_counter!(
            "native_br_raft_log_backup_incremental_interval_exceeded_total",
            "Scheduled backup attempts reaching the maximum interval since the last retained Raft-log backup",
        )
        .unwrap();
    pub static ref RAFT_LOG_BACKUP_MANIFESTS: IntGauge = register_int_gauge!(
        "native_br_raft_log_backup_manifests",
        "Known retained Raft-log manifests across active keyspace runners",
    )
    .unwrap();
    pub static ref RAFT_LOG_BACKUP_MANIFEST_CHANGES: IntCounterVec = register_int_counter_vec!(
        "native_br_raft_log_backup_manifest_changes_total",
        "Raft-log manifests published or expired in object storage",
        &["operation"],
    )
    .unwrap();
    pub static ref RAFT_LOG_BACKUP_MANIFEST_GC: IntCounterVec = register_int_counter_vec!(
        "native_br_raft_log_backup_manifest_gc_total",
        "Raft-log manifest scans by outcome, including scans without expiration",
        &["result"],
    )
    .unwrap();
    pub static ref NATIVE_BR_BACKUP_SUCCESS: IntCounter =
        register_int_counter!("native_br_backup_success", "Number of success backup").unwrap();
    pub static ref NATIVE_BR_BACKUP_ERROR: IntCounter =
        register_int_counter!("native_br_backup_error", "Number of errors during backup").unwrap();
    pub static ref NATIVE_BR_ARCHIVE_CANDIDATE_SKIPPED_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "native_br_archive_candidate_skipped_total",
            "Number of backup candidates skipped during archive reconstruction",
            &["reason"],
        )
        .unwrap();
    pub static ref NATIVE_BR_BACKUP_MISSING_COMMIT_RECORD: IntCounter = register_int_counter!(
        "native_br_backup_missing_commit_record",
        "Number of backup missing commit record"
    )
    .unwrap();
    pub static ref NATIVE_BR_RESTORE_ERROR: IntCounterVec = register_int_counter_vec!(
        "native_br_restore_error",
        "Number of errors during restoration",
        &["type"],
    )
    .unwrap();
    pub static ref NATIVE_BR_RFENGINE_WAL_EPOCH_OVERWRITTEN_ERROR: IntCounter =
        register_int_counter!(
            "native_br_restore_rfengine_wal_epoch_overwritten_error",
            "Number of errors that epoch of rfengine WAL is overwritten"
        )
        .unwrap();
    pub static ref NATIVE_BR_BACKUP_BATCH_SIZE: Histogram = register_histogram!(
        "native_br_backup_batch_size",
        "Histogram of backup batch size",
        exponential_buckets(1.0, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref NATIVE_BR_RESTORE_PENDING_DATA_SIZE: IntGauge = register_int_gauge!(
        "native_br_restore_pending_data_size",
        "Restore pending data size",
    )
    .unwrap();
    pub static ref NATIVE_BR_RESTORED_DATA_SIZE: IntCounter =
        register_int_counter!("native_br_restored_data_size", "Restored data size",).unwrap();
    pub static ref NATIVE_BR_RESTORED_KV_SIZE: IntCounter =
        register_int_counter!("native_br_restored_kv_size", "Restored kv size",).unwrap();
    pub static ref NATIVE_BR_RESTORED_SNAPSHOT_KV_BYTES: IntCounter = register_int_counter!(
        "native_br_restored_snapshot_bytes",
        "Total bytes of restored snapshot"
    )
    .unwrap();
    pub static ref NATIVE_BR_RESTORE_SNAPSHOT_REQUEST_SECS: Histogram = register_histogram!(
        "native_br_restore_snapshot_request_secs",
        "Duration of snapshot restore requests in seconds",
        exponential_buckets(0.01, 2.0, 16).unwrap()
    )
    .unwrap();
    pub static ref NATIVE_BR_RATE_LIMITER_WAIT_DURATION_SECS: HistogramVec =
        register_histogram_vec!(
            "native_br_rate_limiter_wait_duration_secs",
            "Duration of rate limiter wait in seconds",
            &["source"],
            exponential_buckets(0.001, 2.0, 20).unwrap()
        )
        .unwrap();
    pub static ref NATIVE_BR_RATE_LIMITER_BYTES_TOTAL: IntCounterVec = register_int_counter_vec!(
        "native_br_rate_limiter_bytes_total",
        "Total bytes consumed through rate limiter",
        &["source"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_CACHE_STATE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_worker_native_br_pd_meta_cache_state",
        "Current state of the native BR PD metadata watch cache",
        &["state"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_CACHE_KVS: IntGauge = register_int_gauge!(
        "tikv_worker_native_br_pd_meta_cache_kvs",
        "Number of key-value pairs in the native BR PD metadata watch cache",
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_CACHE_REVISION: IntGauge = register_int_gauge!(
        "tikv_worker_native_br_pd_meta_cache_revision",
        "Applied etcd revision of the native BR PD metadata watch cache",
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_WATCH_EVENTS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_native_br_pd_meta_watch_events_total",
        "Number of PD metadata watch events handled by native BR",
        &["type"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_WATCH_KEYS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_native_br_pd_meta_watch_keys_total",
        "Number of PD metadata watch keys seen by native BR",
        &["result"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_WATCH_RESYNC_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_native_br_pd_meta_watch_resync_total",
        "Number of native BR PD metadata watch cache resyncs",
        &["reason"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PD_META_BACKUP_SNAPSHOT_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "tikv_worker_native_br_pd_meta_backup_snapshot_total",
            "Number of PD metadata snapshots used by native BR backup",
            &["source"],
        )
        .unwrap();
    pub static ref NATIVE_BR_PD_META_FALLBACK_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_worker_native_br_pd_meta_fallback_total",
        "Number of native BR PD metadata backup fallbacks",
        &["reason"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_SCANNED_SHARDS_TOTAL: IntCounter =
        register_int_counter!(
            "native_br_packed_reader_scanned_shards_total",
            "Total number of shards scanned by packed backup readers"
        )
        .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_EMITTED_KV_TOTAL: IntCounter = register_int_counter!(
        "native_br_packed_reader_emitted_kv_total",
        "Total number of key-value pairs emitted by packed backup readers"
    )
    .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_EMITTED_KV_BYTES_TOTAL: IntCounter =
        register_int_counter!(
            "native_br_packed_reader_emitted_kv_bytes_total",
            "Total key and value bytes emitted by packed backup readers"
        )
        .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_SSTS_TOTAL: IntCounterVec = register_int_counter_vec!(
        "native_br_packed_reader_ssts_total",
        "Total SST observations made by packed backup readers",
        &["state"],
    )
    .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_SST_BYTES_TOTAL: IntCounterVec =
        register_int_counter_vec!(
            "native_br_packed_reader_sst_bytes_total",
            "Total SST byte hints observed by packed backup readers",
            &["state"],
        )
        .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_OBJECT_READS_TOTAL: IntCounter = register_int_counter!(
        "native_br_packed_reader_object_reads_total",
        "Total number of object reads attempted by packed backup readers"
    )
    .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_OBJECT_READ_BYTES_TOTAL: IntCounter =
        register_int_counter!(
            "native_br_packed_reader_object_read_bytes_total",
            "Total bytes returned by successful packed backup reader object reads"
        )
        .unwrap();
    pub static ref NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS: HistogramVec =
        register_histogram_vec!(
            "native_br_packed_reader_phase_duration_seconds",
            "Duration of packed backup reader operations in seconds",
            &["phase"],
            exponential_buckets(0.001, 2.0, 20).unwrap()
        )
        .unwrap();
}
