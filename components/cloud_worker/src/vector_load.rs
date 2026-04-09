// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Vector index bulk ingestion API (`/vector_load`).
//!
//! The API is task-based: a `task_id` is bound to a specific vector index
//! `(keyspace_id, table_id, index_id)` and a persisted index configuration
//! (dims/metric/options). Clients upload ordered chunks per writer
//! (`writer_id`) and use `flush`/`finalize` as a durability barrier.
//!
//! Chunk body format (little-endian):
//! - Repeated records:
//!   - `u16 handle_len`
//!   - `handle_len` bytes: record handle (TiDB row-key suffix bytes)
//!   - `dims * f32`: vector values (`NaN`/`Inf` rejected)
//!
//! Durability / recovery:
//! - Chunk bodies are not persisted. The checkpoint only records per-writer
//!   `ingested_chunk_id` and `inserted_records`.
//! - A successful `PUT` only means the chunk is accepted and queued; clients
//!   must call `flush` (or `finalize`) to ensure the chunk is ingested.
//! - After restart, tasks are recovered from checkpoints but require calling
//!   `init` again to attach the in-memory index handle. Any received-but-not-
//!   ingested chunks must be resent starting from `ingested_chunk_id + 1`.

use std::{
    borrow::Cow,
    collections::HashMap,
    fs,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicU64, Ordering},
    },
    time::Duration,
};

use api_version::api_v2::DEFAULT_KEYSPACE_ID;
use bytes::{Buf, Bytes};
use dashmap::{DashMap, mapref::entry::Entry};
use http::{Method, Response, StatusCode, request::Parts};
use hyper::Body;
use load_data::{
    backpressure::{InflightBytesGuard, InflightBytesLimiter},
    checkpoint::{
        CANCELLED_TASK_EXPIRE_SEC, CLEANUP_INTERVAL_SEC, CheckpointDir, FINISHED_TASK_EXPIRE_SEC,
        IDLE_TASK_EXPIRE_SEC,
    },
    task::default_inflight_bytes_limits_from_sys_quota,
};
use pd_client::PdClient;
use security::SecurityConfig;
use spfresh::{
    Vector,
    index_manager::{ActiveIndex, IndexInitConfig, IndexKey, IndexManager, IndexManagerError},
    store::Store,
    tikv_row_vector::{encode_table_row_key_prefix, validate_handle_bytes},
    txn::{AppliedBaseTs, IndexState},
};
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableSize},
    error, info,
};
use tokio::sync::{Mutex as TokioMutex, Notify, mpsc};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{get_param, make_json_response, make_response},
    metrics::{
        VECTOR_LOAD_BACKPRESSURE_TOTAL, VECTOR_LOAD_CHECKPOINT_WRITE_TOTAL,
        VECTOR_LOAD_CHUNK_INGESTED_TOTAL, VECTOR_LOAD_CHUNK_PARSE_SECONDS,
        VECTOR_LOAD_CHUNK_RECEIVED_TOTAL, VECTOR_LOAD_ERRORS_TOTAL,
        VECTOR_LOAD_FIXUP_PENDING_AFTER, VECTOR_LOAD_FIXUP_PENDING_BEFORE,
        VECTOR_LOAD_INFLIGHT_BYTES, VECTOR_LOAD_RECORDS_INSERTED_TOTAL, VECTOR_LOAD_TASK_TOTAL,
        VECTOR_LOAD_TXN_RECORDS, VECTOR_LOAD_TXN_RETRIES_TOTAL, VECTOR_LOAD_TXN_RETRY_REASON_TOTAL,
        VECTOR_LOAD_TXN_SECONDS,
    },
    spfresh_incremental_lifecycle::{LifecycleRegistration, SpfreshIncrementalLifecycleManager},
    spfresh_index_config::{
        IndexOptionsConfig, PersistedIndexConfig, build_spfresh_index_options,
        parse_distance_metric, parse_rot_algorithm,
    },
    worker_limiter::WorkerLimiter,
};

/// Configuration for the `/vector_load` API.
///
/// This is an infra-facing endpoint and must provide explicit memory
/// backpressure for production stability.
#[derive(Clone, Serialize, Deserialize, PartialEq, Debug)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct VectorLoadConfig {
    /// Max total inflight bytes (queued chunk bodies) across all vector load
    /// tasks.
    pub global_max_inflight_bytes: ReadableSize,

    /// Max inflight bytes (queued chunk bodies) per task.
    pub task_max_inflight_bytes: ReadableSize,

    /// Per-writer bounded queue capacity for queued chunks.
    pub writer_queue_capacity: usize,

    /// Maximum number of ingest transactions in-flight per writer.
    ///
    /// Each chunk is split into record batches of size `max_partition_size` and
    /// inserted via multiple TiKV transactions. This setting bounds how many of
    /// those transactions can run concurrently for a single writer, increasing
    /// worker-side throughput without requiring TiDB to increase writer count.
    pub writer_ingest_txn_concurrency: usize,
}

impl Default for VectorLoadConfig {
    fn default() -> Self {
        let (global_max_inflight_bytes, task_max_inflight_bytes) =
            default_inflight_bytes_limits_from_sys_quota();
        let global = ReadableSize(global_max_inflight_bytes);
        let task = ReadableSize(task_max_inflight_bytes);
        Self {
            global_max_inflight_bytes: global,
            task_max_inflight_bytes: task,
            writer_queue_capacity: 8,
            writer_ingest_txn_concurrency: 2,
        }
    }
}

impl VectorLoadConfig {
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        if self.global_max_inflight_bytes.0 == 0 {
            return Err("vector_load.global_max_inflight_bytes must be > 0".into());
        }
        if self.task_max_inflight_bytes.0 == 0 {
            return Err("vector_load.task_max_inflight_bytes must be > 0".into());
        }
        if self.task_max_inflight_bytes.0 > self.global_max_inflight_bytes.0 {
            return Err(
                "vector_load.task_max_inflight_bytes must be <= global_max_inflight_bytes".into(),
            );
        }
        if self.writer_queue_capacity == 0 {
            return Err("vector_load.writer_queue_capacity must be > 0".into());
        }
        if self.writer_ingest_txn_concurrency == 0 {
            return Err("vector_load.writer_ingest_txn_concurrency must be > 0".into());
        }
        Ok(())
    }
}

pub(crate) fn build_process_partition_cache_config(
    capacity: AbsoluteOrPercentSize,
) -> spfresh::PartitionCacheConfig {
    let max_bytes = capacity.as_memory_size().min(usize::MAX as u64) as usize;
    spfresh::PartitionCacheConfig {
        enabled: !capacity.is_zero() && max_bytes > 0,
        max_bytes,
    }
}

const VECTOR_LOAD_CHECKPOINT_DIR: &str = "vector_load";
const CHECKPOINT_PREFIX: &str = "VECTOR_LOAD_CHECK_POINT_";
const CHECKPOINT_FILE_SUFFIX: &str = ".json";
const CHECKPOINT_TMP_FILE_SUFFIX: &str = ".tmp";

const MAX_HANDLE_LEN: usize = 8 * 1024; // 8KiB
const MAX_CHUNK_BYTES: usize = 16 * 1024 * 1024; // 16MiB
// SPFresh partition scans can easily exceed the tikv-client default (4MiB) when
// partitions are large; bump the client-side gRPC decoding cap.
const DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024; // 128MiB

const MAX_INGEST_TXN_RETRIES: usize = 16;
const PROGRESS_LOG_INTERVAL_MS: i64 = 10_000;
const CHECKPOINT_WRITE_INTERVAL_MS: i64 = 10_000;
const BACKPRESSURE_REASON_QUEUE_FULL: &str = "queue_full";

/// Vector-load-specific inflight-bytes guard wrapper.
///
/// The shared limiter lives in `load_data` and is intentionally metrics-free.
/// This wrapper updates the vector-load gauge after releasing the reservation.
struct VectorLoadInflightBytesGuard {
    guard: InflightBytesGuard,
}

impl Drop for VectorLoadInflightBytesGuard {
    fn drop(&mut self) {
        // Ensure the counters are decremented before updating the gauge.
        self.guard.release();
        let current = self.guard.current_global_inflight_bytes();
        VECTOR_LOAD_INFLIGHT_BYTES
            .with_label_values(&["global"])
            .set(current as i64);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckpointWriteMode {
    /// Write at most once per `CHECKPOINT_WRITE_INTERVAL_MS`.
    Throttled,
    /// Always write a checkpoint immediately.
    Force,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CheckpointWriteRequirement {
    /// If checkpoint storage is disabled, skip the write and return `Ok(())`.
    BestEffort,
    /// If checkpoint storage is disabled, return an error.
    Required,
}

/// A single entry point for all vector-load checkpoint writes.
///
/// This component is responsible for:
/// - surface errors to callers (especially for `flush` durability barrier),
/// - serialize concurrent writes (per-task lock),
/// - avoid excessive writes on the ingest path (throttled mode).
#[derive(Clone)]
struct CheckpointWriter {
    storage: Option<Arc<CheckpointDir>>,
}

impl CheckpointWriter {
    fn new(storage: Option<Arc<CheckpointDir>>) -> Self {
        Self { storage }
    }

    async fn write(
        &self,
        task: Arc<VectorTask>,
        mode: CheckpointWriteMode,
        requirement: CheckpointWriteRequirement,
    ) -> Result<(), String> {
        let Some(storage) = self.storage.clone() else {
            return match requirement {
                CheckpointWriteRequirement::BestEffort => Ok(()),
                CheckpointWriteRequirement::Required => {
                    Err("checkpoint storage is disabled".to_string())
                }
            };
        };

        match mode {
            CheckpointWriteMode::Throttled => {
                let now_ms = now_millis();
                let prev_ms = task.last_checkpoint_at_ms.load(Ordering::Acquire);
                if prev_ms != 0 && now_ms.saturating_sub(prev_ms) < CHECKPOINT_WRITE_INTERVAL_MS {
                    return Ok(());
                }
                // Avoid a thundering herd of concurrent writers for the same task.
                if task
                    .last_checkpoint_at_ms
                    .compare_exchange(prev_ms, now_ms, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
                {
                    return Ok(());
                }
            }
            CheckpointWriteMode::Force => {
                task.last_checkpoint_at_ms
                    .store(now_millis(), Ordering::Release);
            }
        }

        let _guard = task.checkpoint_write_lock.lock().await;
        let checkpoint = task.checkpoint_snapshot();
        let json =
            serde_json::to_vec(&checkpoint).map_err(|e| format!("encode checkpoint: {:?}", e))?;
        let path = storage.file_path(&task.task_id);
        let tmp_path = storage.tmp_file_path(&task.task_id);
        let res = tokio::task::spawn_blocking(move || {
            load_data::checkpoint::write_atomic_file(&path, &tmp_path, &json)
        })
        .await
        .map_err(|e| format!("checkpoint write task join failed: {:?}", e))?;

        match res {
            Ok(()) => {
                VECTOR_LOAD_CHECKPOINT_WRITE_TOTAL
                    .with_label_values(&["ok"])
                    .inc();
                Ok(())
            }
            Err(e) => {
                VECTOR_LOAD_CHECKPOINT_WRITE_TOTAL
                    .with_label_values(&["err"])
                    .inc();
                Err(format!("write checkpoint file: {:?}", e))
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum TaskStatus {
    Running,
    Finalizing,
    Finished,
    Canceled,
    Error,
}

impl TaskStatus {
    fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Running => "running",
            TaskStatus::Finalizing => "finalizing",
            TaskStatus::Finished => "finished",
            TaskStatus::Canceled => "canceled",
            TaskStatus::Error => "error",
        }
    }
}

#[derive(Clone, Debug)]
struct TaskRuntimeState {
    status: TaskStatus,
    error: String,
    canceled_at_ms: Option<i64>,
}

#[derive(Clone, Debug)]
struct WriterProgress {
    received_chunk_id: u64,
    ingested_chunk_id: u64,
    inserted_records: u64,
    last_log_at_ms: i64,
}

struct WriterState {
    progress: Mutex<WriterProgress>,
    notify: Notify,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct InitTaskRequest {
    keyspace_id: u32,
    table_id: i64,
    index_id: i64,

    dims: usize,
    distance_metric: String,
    seed: u64,
    vector_column_id: i64,
    base_snapshot_ts: u64,

    #[serde(default)]
    index_options: IndexOptionsConfig,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct IndexId {
    keyspace_id: u32,
    table_id: i64,
    index_id: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(default)]
struct PutChunkResponse {
    handled_chunk_id: u64,
    received_records: u64,
    duplicate: bool,
    canceled: bool,
    finished: bool,
    error: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, Default)]
#[serde(default)]
struct FlushResponse {
    writer_id: u64,
    received_chunk_id: u64,
    ingested_chunk_id: u64,
    inserted_records: u64,
    canceled: bool,
    finished: bool,
    error: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct InitTaskResponse {
    task_id: String,
    status: String,
    index: IndexId,
    dims: usize,
    distance_metric: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TaskStatesResponse {
    task_id: String,
    status: String,
    index: IndexId,
    dims: usize,
    distance_metric: String,
    canceled: bool,
    finished: bool,
    error: String,
    writers: Vec<FlushResponse>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TaskCheckpoint {
    task_id: String,
    status: TaskStatus,
    index: IndexId,
    config: PersistedIndexConfig,
    #[serde(default)]
    base_snapshot_ts: u64,
    writers: Vec<WriterCheckpoint>,
    updated_at_ms: i64,
    canceled_at_ms: Option<i64>,
    error: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WriterCheckpoint {
    writer_id: u64,
    ingested_chunk_id: u64,
    inserted_records: u64,
}

struct VectorTask {
    task_id: String,
    index: IndexId,
    config: PersistedIndexConfig,
    base_snapshot_ts: u64,
    state: Mutex<TaskRuntimeState>,
    writers: DashMap<u64, Arc<WriterState>>,
    ingest_senders: DashMap<u64, mpsc::Sender<IngestChunk>>,
    total_inserted_records: AtomicU64,
    index_entry: Mutex<Option<Arc<ActiveIndex>>>,
    cancel: CancellationToken,
    inflight_bytes: Arc<AtomicU64>,
    updated_at_ms: AtomicI64,
    last_checkpoint_at_ms: AtomicI64,
    checkpoint_write_lock: TokioMutex<()>,
}

impl VectorTask {
    fn new(
        task_id: String,
        index: IndexId,
        config: PersistedIndexConfig,
        base_snapshot_ts: u64,
    ) -> Self {
        Self {
            task_id,
            index,
            config,
            base_snapshot_ts,
            state: Mutex::new(TaskRuntimeState {
                status: TaskStatus::Running,
                error: String::new(),
                canceled_at_ms: None,
            }),
            writers: DashMap::new(),
            ingest_senders: DashMap::new(),
            total_inserted_records: AtomicU64::new(0),
            index_entry: Mutex::new(None),
            cancel: CancellationToken::new(),
            inflight_bytes: Arc::new(AtomicU64::new(0)),
            updated_at_ms: AtomicI64::new(now_millis()),
            last_checkpoint_at_ms: AtomicI64::new(0),
            checkpoint_write_lock: TokioMutex::new(()),
        }
    }

    fn status(&self) -> TaskStatus {
        self.state.lock().unwrap().status.clone()
    }

    fn index_key(&self) -> IndexKey {
        IndexKey {
            keyspace_id: self.index.keyspace_id,
            table_id: self.index.table_id,
            index_id: self.index.index_id,
        }
    }

    fn set_error(&self, err: String) {
        let mut guard = self.state.lock().unwrap();
        let old = guard.status.clone();
        guard.status = TaskStatus::Error;
        guard.error = err;
        let now = now_millis();
        guard.canceled_at_ms = Some(now);
        self.updated_at_ms.store(now, Ordering::Release);
        self.ingest_senders.clear();
        self.cancel.cancel();
        drop(guard);
        transition_task_state_metric(old, TaskStatus::Error);
    }

    fn set_canceled(&self, reason: String) {
        let mut guard = self.state.lock().unwrap();
        let old = guard.status.clone();
        guard.status = TaskStatus::Canceled;
        guard.error = reason;
        let now = now_millis();
        guard.canceled_at_ms = Some(now);
        self.updated_at_ms.store(now, Ordering::Release);
        self.ingest_senders.clear();
        self.cancel.cancel();
        drop(guard);
        transition_task_state_metric(old, TaskStatus::Canceled);
    }

    fn set_finalizing(&self) -> Result<(), String> {
        let mut guard = self.state.lock().unwrap();
        match guard.status {
            TaskStatus::Running => {
                let old = guard.status.clone();
                guard.status = TaskStatus::Finalizing;
                self.updated_at_ms.store(now_millis(), Ordering::Release);
                drop(guard);
                transition_task_state_metric(old, TaskStatus::Finalizing);
                Ok(())
            }
            TaskStatus::Finalizing => Ok(()),
            TaskStatus::Finished => Err("task already finished".to_string()),
            TaskStatus::Canceled => Err("task already canceled".to_string()),
            TaskStatus::Error => Err("task already failed".to_string()),
        }
    }

    fn set_finished(&self) {
        let mut guard = self.state.lock().unwrap();
        let old = guard.status.clone();
        guard.status = TaskStatus::Finished;
        let now = now_millis();
        guard.canceled_at_ms = Some(now);
        self.updated_at_ms.store(now, Ordering::Release);
        self.ingest_senders.clear();
        self.cancel.cancel();
        drop(guard);
        transition_task_state_metric(old, TaskStatus::Finished);
    }

    fn ensure_writer(&self, writer_id: u64) -> Arc<WriterState> {
        self.writers
            .entry(writer_id)
            .or_insert_with(|| {
                Arc::new(WriterState {
                    progress: Mutex::new(WriterProgress {
                        received_chunk_id: 0,
                        ingested_chunk_id: 0,
                        inserted_records: 0,
                        last_log_at_ms: 0,
                    }),
                    notify: Notify::new(),
                })
            })
            .clone()
    }

    fn collect_writer_progresses(&self) -> Vec<(u64, WriterProgress)> {
        let mut writer_progresses = Vec::with_capacity(self.writers.len());
        for entry in self.writers.iter() {
            writer_progresses.push((*entry.key(), entry.value().progress.lock().unwrap().clone()));
        }
        writer_progresses.sort_by_key(|(writer_id, _)| *writer_id);
        writer_progresses
    }

    fn snapshot_states(&self) -> TaskStatesResponse {
        let guard = self.state.lock().unwrap().clone();
        let mut writers = Vec::with_capacity(self.writers.len());
        for (writer_id, progress) in self.collect_writer_progresses() {
            writers.push(FlushResponse {
                writer_id,
                received_chunk_id: progress.received_chunk_id,
                ingested_chunk_id: progress.ingested_chunk_id,
                inserted_records: progress.inserted_records,
                canceled: guard.status == TaskStatus::Canceled,
                finished: guard.status == TaskStatus::Finished,
                error: guard.error.clone(),
            });
        }
        TaskStatesResponse {
            task_id: self.task_id.clone(),
            status: guard.status.as_str().to_string(),
            index: self.index.clone(),
            dims: self.config.dims,
            distance_metric: self.config.distance_metric.clone(),
            canceled: guard.status == TaskStatus::Canceled,
            finished: guard.status == TaskStatus::Finished,
            error: guard.error,
            writers,
        }
    }

    fn checkpoint_snapshot(&self) -> TaskCheckpoint {
        let guard = self.state.lock().unwrap().clone();
        let mut writers = Vec::with_capacity(self.writers.len());
        for (writer_id, progress) in self.collect_writer_progresses() {
            writers.push(WriterCheckpoint {
                writer_id,
                ingested_chunk_id: progress.ingested_chunk_id,
                inserted_records: progress.inserted_records,
            });
        }
        TaskCheckpoint {
            task_id: self.task_id.clone(),
            status: guard.status,
            index: self.index.clone(),
            config: self.config.clone(),
            base_snapshot_ts: self.base_snapshot_ts,
            writers,
            updated_at_ms: self.updated_at_ms.load(Ordering::Acquire),
            canceled_at_ms: guard.canceled_at_ms,
            error: guard.error,
        }
    }

    fn attach_index_entry(&self, entry: Arc<ActiveIndex>) {
        let mut guard = self.index_entry.lock().unwrap();
        *guard = Some(entry);
    }

    fn get_index_entry(&self) -> Option<Arc<ActiveIndex>> {
        self.index_entry.lock().unwrap().clone()
    }
}

async fn persist_vector_load_index_state(
    index_entry: &ActiveIndex,
    index_state: IndexState,
) -> Result<(), String> {
    Store::run_transaction(
        &*index_entry.kv_store,
        Box::new(move |txn| {
            Box::pin(async move {
                txn.put_index_state(index_state).await?;
                Ok(())
            })
        }),
    )
    .await
    .map_err(|e| format!("persist index state: {e}"))
}

async fn attach_index_entry_for_task(
    task: &Arc<VectorTask>,
    entry: Arc<ActiveIndex>,
    checkpoint_writer: &CheckpointWriter,
) -> Result<(), String> {
    persist_vector_load_index_state(&entry, IndexState::Building).await?;
    task.attach_index_entry(entry);
    checkpoint_writer
        .write(
            task.clone(),
            CheckpointWriteMode::Force,
            CheckpointWriteRequirement::Required,
        )
        .await
}

async fn persist_vector_load_finalize_metadata(
    index_entry: &ActiveIndex,
    base_snapshot_ts: u64,
) -> Result<(), String> {
    Store::run_transaction(
        &*index_entry.kv_store,
        Box::new(move |txn| {
            Box::pin(async move {
                // The watermark and READY state must become visible atomically.
                txn.put_applied_base_ts(AppliedBaseTs(base_snapshot_ts))
                    .await?;
                txn.put_index_state(IndexState::Ready).await?;
                Ok(())
            })
        }),
    )
    .await
    .map_err(|e| format!("persist finalize metadata: {e}"))
}

async fn finish_finalize_after_barrier(
    task: &Arc<VectorTask>,
    checkpoint_writer: &CheckpointWriter,
) -> Result<Response<Body>, (StatusCode, String)> {
    let Some(index_entry) = task.get_index_entry() else {
        return Err((
            StatusCode::CONFLICT,
            "task not initialized, call init first".to_string(),
        ));
    };
    persist_vector_load_finalize_metadata(&index_entry, task.base_snapshot_ts)
        .await
        .map_err(|e| {
            error!(
                "vector load finalize metadata write failed: {}",
                e;
                "task_id" => &task.task_id,
                "keyspace_id" => task.index.keyspace_id,
                "table_id" => task.index.table_id,
                "index_id" => task.index.index_id,
                "base_snapshot_ts" => task.base_snapshot_ts,
            );
            (StatusCode::INTERNAL_SERVER_ERROR, e)
        })?;

    task.set_finished();
    checkpoint_writer
        .write(
            task.clone(),
            CheckpointWriteMode::Force,
            CheckpointWriteRequirement::Required,
        )
        .await
        .map_err(|e| {
            task.set_error(e.clone());
            (StatusCode::INTERNAL_SERVER_ERROR, e)
        })?;

    let writer_progresses = task.collect_writer_progresses();
    let total_inserted_records = writer_progresses
        .iter()
        .map(|(_, progress)| progress.inserted_records)
        .sum::<u64>();
    let max_received_chunk_id = writer_progresses
        .iter()
        .map(|(_, progress)| progress.received_chunk_id)
        .max()
        .unwrap_or(0);
    let max_ingested_chunk_id = writer_progresses
        .iter()
        .map(|(_, progress)| progress.ingested_chunk_id)
        .max()
        .unwrap_or(0);
    let pending_fixups = task
        .get_index_entry()
        .map(|entry| entry.index.pending_fixup_count())
        .unwrap_or(0);
    info!(
        "vector load finished";
        "task_id" => &task.task_id,
        "keyspace_id" => task.index.keyspace_id,
        "table_id" => task.index.table_id,
        "index_id" => task.index.index_id,
        "writers" => writer_progresses.len(),
        "total_inserted_records" => total_inserted_records,
        "max_received_chunk_id" => max_received_chunk_id,
        "max_ingested_chunk_id" => max_ingested_chunk_id,
        "pending_fixups" => pending_fixups,
        "base_snapshot_ts" => task.base_snapshot_ts,
    );

    let resp = task.snapshot_states();
    Ok(make_json_response(StatusCode::OK, &resp))
}

fn finished_task_lifecycle_registration(task: &VectorTask) -> LifecycleRegistration {
    LifecycleRegistration {
        key: task.index_key(),
        base_snapshot_ts: task.base_snapshot_ts,
    }
}

fn collect_finished_task_lifecycle_registrations(
    tasks: &DashMap<String, Arc<VectorTask>>,
) -> Vec<LifecycleRegistration> {
    let mut registrations = Vec::new();
    for entry in tasks.iter() {
        let task = entry.value();
        if task.status() == TaskStatus::Finished {
            registrations.push(finished_task_lifecycle_registration(task));
        }
    }
    registrations.sort_by(|left, right| {
        (left.key.keyspace_id, left.key.table_id, left.key.index_id).cmp(&(
            right.key.keyspace_id,
            right.key.table_id,
            right.key.index_id,
        ))
    });
    registrations
}

fn register_finished_task_with_lifecycle(
    lifecycle_manager: &SpfreshIncrementalLifecycleManager,
    task: &VectorTask,
) -> Result<(), String> {
    if task.status() != TaskStatus::Finished {
        return Err("task must be finished before lifecycle registration".to_string());
    }
    lifecycle_manager
        .register_ready_index(task.index_key(), task.base_snapshot_ts)
        .map(|_| ())
}

async fn finish_finalize_with_lifecycle_registration(
    task: &Arc<VectorTask>,
    checkpoint_writer: &CheckpointWriter,
    lifecycle_manager: &SpfreshIncrementalLifecycleManager,
) -> Result<Response<Body>, (StatusCode, String)> {
    let response = finish_finalize_after_barrier(task, checkpoint_writer).await?;
    register_finished_task_with_lifecycle(lifecycle_manager, task).map_err(|err| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("register lifecycle after finalize: {err}"),
        )
    })?;
    Ok(response)
}

#[derive(Clone)]
pub(crate) struct VectorLoadManager {
    pd: Arc<dyn PdClient>,
    runtime: Arc<tokio::runtime::Runtime>,
    txn_client: tikv_client::TransactionClient,
    index_manager: IndexManager,
    lifecycle_manager: Arc<SpfreshIncrementalLifecycleManager>,
    tasks: Arc<DashMap<String, Arc<VectorTask>>>,
    checkpoint_storage: Option<Arc<CheckpointDir>>,
    checkpoint_writer: CheckpointWriter,
    inflight_limiter: InflightBytesLimiter,
    worker_limiter: WorkerLimiter,
    writer_queue_capacity: usize,
    writer_ingest_txn_concurrency: usize,
}

impl VectorLoadManager {
    pub(crate) fn build_txn_client(
        endpoints: Vec<String>,
        security_config: SecurityConfig,
        runtime: &Arc<tokio::runtime::Runtime>,
    ) -> Result<tikv_client::TransactionClient, String> {
        let mut client_config = tikv_client::Config::default()
            .with_grpc_max_decoding_message_size(DEFAULT_GRPC_MAX_DECODING_MESSAGE_SIZE);
        if !security_config.ca_path.is_empty()
            || !security_config.cert_path.is_empty()
            || !security_config.key_path.is_empty()
        {
            let SecurityConfig {
                ca_path,
                cert_path,
                key_path,
                ..
            } = security_config;
            client_config = client_config.with_security(ca_path, cert_path, key_path);
        }

        runtime
            .block_on(
                tikv_client::TransactionClient::new_with_config_api_v2_no_prefix(
                    endpoints,
                    client_config,
                ),
            )
            .map_err(|e| format!("create txn client failed: {:?}", e))
    }

    #[allow(dead_code)]
    pub(crate) fn new(
        pd: Arc<dyn PdClient>,
        endpoints: Vec<String>,
        security_config: SecurityConfig,
        runtime: Arc<tokio::runtime::Runtime>,
        lifecycle_manager: Arc<SpfreshIncrementalLifecycleManager>,
        data_dir: &str,
        worker_limiter: WorkerLimiter,
        partition_cache_capacity: AbsoluteOrPercentSize,
        cfg: VectorLoadConfig,
    ) -> Result<Self, String> {
        let txn_client = Self::build_txn_client(endpoints, security_config, &runtime)?;
        let index_manager = IndexManager::new_tikv(
            txn_client.clone(),
            build_process_partition_cache_config(partition_cache_capacity),
        );
        Self::new_with_shared_clients(
            pd,
            runtime,
            txn_client,
            index_manager,
            lifecycle_manager,
            data_dir,
            worker_limiter,
            cfg,
        )
    }

    pub(crate) fn new_with_shared_clients(
        pd: Arc<dyn PdClient>,
        runtime: Arc<tokio::runtime::Runtime>,
        txn_client: tikv_client::TransactionClient,
        index_manager: IndexManager,
        lifecycle_manager: Arc<SpfreshIncrementalLifecycleManager>,
        data_dir: &str,
        worker_limiter: WorkerLimiter,
        cfg: VectorLoadConfig,
    ) -> Result<Self, String> {
        cfg.validate().map_err(|e| e.to_string())?;
        let writer_queue_capacity = cfg.writer_queue_capacity;
        let writer_ingest_txn_concurrency = cfg.writer_ingest_txn_concurrency;
        let inflight_limiter = InflightBytesLimiter::new(
            cfg.global_max_inflight_bytes.0,
            cfg.task_max_inflight_bytes.0,
        );

        let checkpoint_storage = if data_dir.is_empty() {
            None
        } else {
            let dir = PathBuf::from(data_dir).join(VECTOR_LOAD_CHECKPOINT_DIR);
            if let Err(e) = fs::create_dir_all(&dir) {
                // Avoid hard-failing on disk-full.
                error!("create vector load checkpoint dir failed: {:?}", e; "path" => dir.display());
                None
            } else {
                Some(Arc::new(CheckpointDir::new(
                    dir,
                    CHECKPOINT_PREFIX,
                    CHECKPOINT_FILE_SUFFIX,
                    CHECKPOINT_TMP_FILE_SUFFIX,
                )))
            }
        };
        let checkpoint_writer = CheckpointWriter::new(checkpoint_storage.clone());

        Ok(Self {
            pd,
            runtime,
            txn_client,
            index_manager,
            lifecycle_manager,
            tasks: Arc::new(DashMap::default()),
            checkpoint_storage,
            checkpoint_writer,
            inflight_limiter,
            worker_limiter,
            writer_queue_capacity,
            writer_ingest_txn_concurrency,
        })
    }

    pub(crate) fn txn_client(&self) -> tikv_client::TransactionClient {
        self.txn_client.clone()
    }

    pub(crate) fn index_manager(&self) -> IndexManager {
        self.index_manager.clone()
    }

    pub(crate) fn lifecycle_recovery_registrations(&self) -> Vec<LifecycleRegistration> {
        // Step 8 foundation uses recovered finished vector-load checkpoints as
        // the bounded restart source until a stronger durable registry exists.
        collect_finished_task_lifecycle_registrations(self.tasks.as_ref())
    }

    pub(crate) fn try_recover_or_clean_tasks_by_checkpoint(&self) {
        let Some(storage) = self.checkpoint_storage.clone() else {
            return;
        };

        let tasks = self.tasks.clone();
        let storage_clone = storage.clone();
        self.runtime
            .spawn(cleanup_worker_loop(tasks, storage_clone));

        load_tasks_from_checkpoints(self.tasks.as_ref(), storage.as_ref());
        recompute_task_state_metrics(self.tasks.as_ref());
    }

    fn list_tasks(&self) -> Vec<TaskStatesResponse> {
        self.tasks
            .iter()
            .map(|e| e.value().snapshot_states())
            .collect()
    }

    fn get_task_states(&self, task_id: &str) -> Option<TaskStatesResponse> {
        self.tasks.get(task_id).map(|t| t.value().snapshot_states())
    }

    async fn init_task(
        &self,
        task_id: &str,
        req: InitTaskRequest,
    ) -> Result<TaskStatus, (StatusCode, String)> {
        if req.keyspace_id == DEFAULT_KEYSPACE_ID {
            return Err((
                StatusCode::BAD_REQUEST,
                "default keyspace is not supported".to_string(),
            ));
        }
        validate_base_snapshot_ts(req.base_snapshot_ts)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
        let index = IndexId {
            keyspace_id: req.keyspace_id,
            table_id: req.table_id,
            index_id: req.index_id,
        };
        let config = normalize_persisted_config(&req).map_err(|e| (StatusCode::BAD_REQUEST, e))?;

        let mut created = false;
        let task = match self.tasks.entry(task_id.to_string()) {
            Entry::Occupied(entry) => {
                let task = entry.get().clone();
                if task.index.keyspace_id != index.keyspace_id
                    || task.index.table_id != index.table_id
                    || task.index.index_id != index.index_id
                {
                    return Err((
                        StatusCode::CONFLICT,
                        "task_id already exists with different index".to_string(),
                    ));
                }
                if task.config != config {
                    return Err((
                        StatusCode::CONFLICT,
                        "task_id already exists with different index config".to_string(),
                    ));
                }
                if task.base_snapshot_ts != req.base_snapshot_ts {
                    return Err((
                        StatusCode::CONFLICT,
                        "task_id already exists with different base_snapshot_ts".to_string(),
                    ));
                }
                match task.status() {
                    TaskStatus::Running | TaskStatus::Finalizing => task.clone(),
                    TaskStatus::Finished => {
                        return Err((StatusCode::CONFLICT, "task already finished".to_string()));
                    }
                    TaskStatus::Canceled => {
                        return Err((StatusCode::CONFLICT, "task already canceled".to_string()));
                    }
                    TaskStatus::Error => {
                        return Err((StatusCode::CONFLICT, "task already failed".to_string()));
                    }
                }
            }
            Entry::Vacant(entry) => {
                let task = Arc::new(VectorTask::new(
                    task_id.to_string(),
                    index,
                    config,
                    req.base_snapshot_ts,
                ));
                entry.insert(task.clone());
                VECTOR_LOAD_TASK_TOTAL
                    .with_label_values(&[TaskStatus::Running.as_str()])
                    .inc();
                created = true;
                task
            }
        };

        if task.get_index_entry().is_some() {
            return Ok(task.status());
        }

        let entry = match self.get_or_init_index_entry(&task).await {
            Ok(entry) => entry,
            Err((code, msg)) => {
                if created {
                    self.tasks.remove(task_id);
                    VECTOR_LOAD_TASK_TOTAL
                        .with_label_values(&[TaskStatus::Running.as_str()])
                        .dec();
                }
                return Err((code, msg));
            }
        };
        if let Err(err) = attach_index_entry_for_task(&task, entry, &self.checkpoint_writer).await {
            if created {
                self.tasks.remove(task_id);
                VECTOR_LOAD_TASK_TOTAL
                    .with_label_values(&[TaskStatus::Running.as_str()])
                    .dec();
            }
            return Err((StatusCode::INTERNAL_SERVER_ERROR, err));
        }
        Ok(TaskStatus::Running)
    }

    async fn get_or_init_index_entry(
        &self,
        task: &Arc<VectorTask>,
    ) -> Result<Arc<ActiveIndex>, (StatusCode, String)> {
        let key = IndexKey {
            keyspace_id: task.index.keyspace_id,
            table_id: task.index.table_id,
            index_id: task.index.index_id,
        };

        let metric = parse_distance_metric(&task.config.distance_metric)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
        let options = build_spfresh_index_options(&task.config.index_options)
            .map_err(|e| (StatusCode::BAD_REQUEST, e))?;

        let index_config_value = serde_json::to_vec(&task.config).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("encode config: {:?}", e),
            )
        })?;

        let active = self
            .index_manager
            .get_or_init(
                key,
                IndexInitConfig {
                    dims: task.config.dims,
                    distance_metric: metric,
                    seed: task.config.seed,
                    vector_column_id: task.config.vector_column_id,
                    options,
                    index_config_value,
                },
            )
            .await
            .map_err(map_index_manager_error)?;
        active.index.start_fixup_workers().await;
        Ok(active)
    }

    async fn put_chunk(
        &self,
        task_id: &str,
        writer_id: u64,
        chunk_id: u64,
        body: Bytes,
    ) -> Result<PutChunkResponse, (StatusCode, String)> {
        if body.len() > MAX_CHUNK_BYTES {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("chunk too large: {} bytes", body.len()),
            ));
        }
        let task = match self.tasks.get(task_id) {
            Some(t) => t.value().clone(),
            None => return Err((StatusCode::NOT_FOUND, "task not found".to_string())),
        };
        let Some(index_entry) = task.get_index_entry() else {
            return Err((
                StatusCode::CONFLICT,
                "task not initialized, call init first".to_string(),
            ));
        };

        let writer = task.ensure_writer(writer_id);

        let state = task.state.lock().unwrap().clone();
        if matches!(
            state.status,
            TaskStatus::Canceled | TaskStatus::Error | TaskStatus::Finished
        ) {
            return Ok(PutChunkResponse {
                handled_chunk_id: chunk_id,
                received_records: 0,
                duplicate: true,
                canceled: state.status == TaskStatus::Canceled,
                finished: state.status == TaskStatus::Finished,
                error: state.error,
            });
        }

        if state.status == TaskStatus::Finalizing {
            return Err((
                StatusCode::CONFLICT,
                "task is finalizing, reject new chunk".to_string(),
            ));
        }

        let mut progress = writer.progress.lock().unwrap();
        if chunk_id <= progress.received_chunk_id {
            return Ok(PutChunkResponse {
                handled_chunk_id: chunk_id,
                received_records: 0,
                duplicate: true,
                canceled: false,
                finished: false,
                error: String::new(),
            });
        }
        if chunk_id != progress.received_chunk_id + 1 {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "out-of-order chunk, got {}, expected {}",
                    chunk_id,
                    progress.received_chunk_id + 1
                ),
            ));
        }

        let inflight_guard = match self
            .inflight_limiter
            .try_reserve(task.inflight_bytes.clone(), body.len() as u64)
        {
            Ok(guard) => {
                // Avoid task_id labels to keep metric cardinality bounded.
                let current = self.inflight_limiter.global_inflight_bytes();
                VECTOR_LOAD_INFLIGHT_BYTES
                    .with_label_values(&["global"])
                    .set(current as i64);
                VectorLoadInflightBytesGuard { guard }
            }
            Err(reason) => {
                let reason = reason.as_str();
                VECTOR_LOAD_BACKPRESSURE_TOTAL
                    .with_label_values(&[reason])
                    .inc();
                info!(
                    "vector load backpressure";
                    "task_id" => &task.task_id,
                    "reason" => reason,
                    "chunk_bytes" => body.len(),
                    "global_inflight_bytes" => self.inflight_limiter.global_inflight_bytes(),
                    "global_max_inflight_bytes" => self.inflight_limiter.global_max_inflight_bytes(),
                    "task_inflight_bytes" => task.inflight_bytes.load(Ordering::Acquire),
                    "task_max_inflight_bytes" => self.inflight_limiter.task_max_inflight_bytes(),
                );
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("server busy: {reason}"),
                ));
            }
        };

        // Parse + validate once before enqueueing, then reuse parsed records in
        // the ingest worker to avoid a second full chunk traversal.
        let row_prefix = encode_table_row_key_prefix(task.index.keyspace_id, task.index.table_id);
        let parse_start = std::time::Instant::now();
        let parsed_records = match parse_chunk_body(&body, task.config.dims, row_prefix.as_slice())
        {
            Ok(records) => records,
            Err(e) => {
                VECTOR_LOAD_ERRORS_TOTAL
                    .with_label_values(&["invalid_chunk"])
                    .inc();
                return Err((StatusCode::BAD_REQUEST, e));
            }
        };
        VECTOR_LOAD_CHUNK_PARSE_SECONDS.observe(parse_start.elapsed().as_secs_f64());
        let received_records = parsed_records.len() as u64;

        let tx = match task.ingest_senders.entry(writer_id) {
            Entry::Occupied(e) => e.get().clone(),
            Entry::Vacant(e) => {
                let (tx, rx) = mpsc::channel(self.writer_queue_capacity);
                self.runtime.spawn(run_writer_ingest_loop(
                    writer_id,
                    rx,
                    self.worker_limiter.clone(),
                    self.checkpoint_writer.clone(),
                    self.writer_ingest_txn_concurrency,
                ));
                e.insert(tx.clone());
                tx
            }
        };
        let chunk = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id,
            chunk_id,
            parsed_records,
            received_records,
            inflight_guard,
        };
        if tx.try_send(chunk).is_err() {
            VECTOR_LOAD_BACKPRESSURE_TOTAL
                .with_label_values(&[BACKPRESSURE_REASON_QUEUE_FULL])
                .inc();
            return Err((StatusCode::SERVICE_UNAVAILABLE, "server busy".to_string()));
        }

        progress.received_chunk_id = chunk_id;
        drop(progress);

        VECTOR_LOAD_CHUNK_RECEIVED_TOTAL.inc();
        task.updated_at_ms.store(now_millis(), Ordering::Release);
        Ok(PutChunkResponse {
            handled_chunk_id: chunk_id,
            received_records,
            duplicate: false,
            canceled: false,
            finished: false,
            error: String::new(),
        })
    }

    async fn flush(
        &self,
        task_id: &str,
        writer_id: u64,
        target_chunk_id: Option<u64>,
        timeout_ms: Option<u64>,
    ) -> Result<Response<Body>, (StatusCode, String)> {
        let task = match self.tasks.get(task_id) {
            Some(t) => t.value().clone(),
            None => return Err((StatusCode::NOT_FOUND, "task not found".to_string())),
        };
        let writer = match task.writers.get(&writer_id) {
            Some(w) => w.value().clone(),
            None => {
                return Ok(make_json_response(
                    StatusCode::OK,
                    &FlushResponse {
                        writer_id,
                        ..Default::default()
                    },
                ));
            }
        };

        let state = task.state.lock().unwrap().clone();
        if matches!(
            state.status,
            TaskStatus::Canceled | TaskStatus::Error | TaskStatus::Finished
        ) {
            let progress = writer.progress.lock().unwrap().clone();
            return Ok(make_json_response(
                StatusCode::OK,
                &FlushResponse {
                    writer_id,
                    received_chunk_id: progress.received_chunk_id,
                    ingested_chunk_id: progress.ingested_chunk_id,
                    inserted_records: progress.inserted_records,
                    canceled: state.status == TaskStatus::Canceled,
                    finished: state.status == TaskStatus::Finished,
                    error: state.error,
                },
            ));
        }

        let target = {
            let progress = writer.progress.lock().unwrap().clone();
            target_chunk_id.unwrap_or(progress.received_chunk_id)
        };

        let (code, mut resp) =
            wait_for_writer_ingested(&task, writer_id, &writer, target, timeout_ms).await;

        if code == StatusCode::OK && !resp.canceled && !resp.finished && resp.error.is_empty() {
            if let Err(err) = self
                .checkpoint_writer
                .write(
                    task.clone(),
                    CheckpointWriteMode::Force,
                    CheckpointWriteRequirement::Required,
                )
                .await
            {
                task.set_error(err.clone());
                resp.error = err;
                return Ok(make_json_response(StatusCode::INTERNAL_SERVER_ERROR, &resp));
            }
        }

        Ok(make_json_response(code, &resp))
    }

    async fn finalize(
        &self,
        task_id: &str,
        timeout_ms: Option<u64>,
    ) -> Result<Response<Body>, (StatusCode, String)> {
        let task = match self.tasks.get(task_id) {
            Some(t) => t.value().clone(),
            None => return Err((StatusCode::NOT_FOUND, "task not found".to_string())),
        };
        task.set_finalizing()
            .map_err(|e| (StatusCode::CONFLICT, e))?;
        self.checkpoint_writer
            .write(
                task.clone(),
                CheckpointWriteMode::Force,
                CheckpointWriteRequirement::Required,
            )
            .await
            .map_err(|e| {
                task.set_error(e.clone());
                (StatusCode::INTERNAL_SERVER_ERROR, e)
            })?;

        let writers: Vec<(u64, Arc<WriterState>, u64)> = task
            .writers
            .iter()
            .map(|e| {
                let writer_id = *e.key();
                let writer = e.value().clone();
                let target = writer.progress.lock().unwrap().received_chunk_id;
                (writer_id, writer, target)
            })
            .collect();

        let results =
            futures::future::join_all(writers.iter().map(|(writer_id, writer, target)| {
                wait_for_writer_ingested(&task, *writer_id, writer, *target, timeout_ms)
            }))
            .await;

        for (code, resp) in results {
            if code != StatusCode::OK {
                return Ok(make_json_response(code, &resp));
            }
        }

        let fixups_wait_timed_out = wait_for_task_fixups(&task, timeout_ms)
            .await
            .map_err(|e| (StatusCode::CONFLICT, e))?;
        if fixups_wait_timed_out {
            info!(
                "vector load finalize waiting for fixups timed out";
                "task_id" => &task.task_id,
                "keyspace_id" => task.index.keyspace_id,
                "table_id" => task.index.table_id,
                "index_id" => task.index.index_id,
                "base_snapshot_ts" => task.base_snapshot_ts,
                "pending_fixups" => task
                    .get_index_entry()
                    .map(|entry| entry.index.pending_fixup_count())
                    .unwrap_or(0),
            );
            return Ok(make_json_response(
                StatusCode::ACCEPTED,
                &task.snapshot_states(),
            ));
        }
        finish_finalize_with_lifecycle_registration(
            &task,
            &self.checkpoint_writer,
            self.lifecycle_manager.as_ref(),
        )
        .await
    }

    async fn delete(&self, task_id: &str) -> Result<bool, (StatusCode, String)> {
        let Some(task) = self.tasks.get(task_id).map(|t| t.value().clone()) else {
            return Ok(false);
        };
        task.set_canceled("deleted".to_string());
        self.checkpoint_writer
            .write(
                task.clone(),
                CheckpointWriteMode::Force,
                CheckpointWriteRequirement::Required,
            )
            .await
            .map_err(|e| {
                task.set_error(e.clone());
                (StatusCode::INTERNAL_SERVER_ERROR, e)
            })?;
        Ok(true)
    }

    async fn delete_by_task_id_prefix(&self, prefix: &str) {
        let task_ids: Vec<String> = self
            .tasks
            .iter()
            .filter(|e| e.key().starts_with(prefix))
            .map(|e| e.key().clone())
            .collect();
        for task_id in task_ids {
            let _ = self.delete(&task_id).await;
        }
    }
}

fn load_tasks_from_checkpoints(tasks: &DashMap<String, Arc<VectorTask>>, storage: &CheckpointDir) {
    let Ok(entries) = fs::read_dir(storage.dir()) else {
        return;
    };
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let file_name = file_name.to_string_lossy();
        if !file_name.starts_with(CHECKPOINT_PREFIX) {
            continue;
        }
        let path = entry.path();
        if file_name.ends_with(CHECKPOINT_TMP_FILE_SUFFIX) {
            let _ = fs::remove_file(path);
            continue;
        }
        let data = match fs::read_to_string(&path) {
            Ok(s) => s,
            Err(e) => {
                error!("read vector load checkpoint failed: {:?}", e; "path" => path.display());
                continue;
            }
        };
        let mut checkpoint: TaskCheckpoint = match serde_json::from_str(&data) {
            Ok(c) => c,
            Err(e) => {
                error!("decode vector load checkpoint failed: {:?}", e; "path" => path.display());
                continue;
            }
        };

        // Finalizing is not durable (chunk bodies are not persisted). Allow resuming.
        if checkpoint.status == TaskStatus::Finalizing {
            checkpoint.status = TaskStatus::Running;
        }

        let task = Arc::new(VectorTask::new(
            checkpoint.task_id.clone(),
            checkpoint.index.clone(),
            checkpoint.config.clone(),
            checkpoint.base_snapshot_ts,
        ));
        {
            let mut state = task.state.lock().unwrap();
            state.status = checkpoint.status.clone();
            state.error = checkpoint.error.clone();
            state.canceled_at_ms = checkpoint.canceled_at_ms;
        }
        let mut total_inserted_records: u64 = 0;
        for w in checkpoint.writers {
            let writer = task.ensure_writer(w.writer_id);
            let mut progress = writer.progress.lock().unwrap();
            progress.ingested_chunk_id = w.ingested_chunk_id;
            progress.received_chunk_id = w.ingested_chunk_id;
            progress.inserted_records = w.inserted_records;
            total_inserted_records = total_inserted_records.saturating_add(w.inserted_records);
        }
        task.total_inserted_records
            .store(total_inserted_records, Ordering::Release);
        task.updated_at_ms
            .store(checkpoint.updated_at_ms, Ordering::Release);
        tasks.insert(checkpoint.task_id, task);
    }

    // Clean up old tmp files from previous runs.
    storage.cleanup_tmp_files();
}

fn build_flush_response(
    writer_id: u64,
    progress: &WriterProgress,
    canceled: bool,
    finished: bool,
    error: String,
) -> FlushResponse {
    FlushResponse {
        writer_id,
        received_chunk_id: progress.received_chunk_id,
        ingested_chunk_id: progress.ingested_chunk_id,
        inserted_records: progress.inserted_records,
        canceled,
        finished,
        error,
    }
}

async fn wait_for_writer_ingested(
    task: &Arc<VectorTask>,
    writer_id: u64,
    writer: &Arc<WriterState>,
    target: u64,
    timeout_ms: Option<u64>,
) -> (StatusCode, FlushResponse) {
    let deadline = timeout_ms.map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
    loop {
        if task.cancel.is_cancelled() {
            let state = task.state.lock().unwrap().clone();
            let progress = writer.progress.lock().unwrap().clone();
            return (
                StatusCode::OK,
                build_flush_response(
                    writer_id,
                    &progress,
                    state.status == TaskStatus::Canceled,
                    state.status == TaskStatus::Finished,
                    state.error,
                ),
            );
        }

        // Avoid missed wakeups: create the waiter before checking the condition.
        let notified = writer.notify.notified();
        let progress = writer.progress.lock().unwrap().clone();
        if progress.ingested_chunk_id >= target {
            return (
                StatusCode::OK,
                build_flush_response(writer_id, &progress, false, false, String::new()),
            );
        }

        if let Some(deadline) = deadline {
            if tokio::time::Instant::now() >= deadline {
                return (
                    StatusCode::REQUEST_TIMEOUT,
                    build_flush_response(writer_id, &progress, false, false, String::new()),
                );
            }
        }

        match deadline {
            Some(deadline) => {
                tokio::select! {
                    _ = notified => {}
                    _ = task.cancel.cancelled() => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            None => {
                tokio::select! {
                    _ = notified => {}
                    _ = task.cancel.cancelled() => {}
                }
            }
        }
    }
}

async fn wait_for_task_fixups(
    task: &Arc<VectorTask>,
    timeout_ms: Option<u64>,
) -> Result<bool, String> {
    let Some(index_entry) = task.get_index_entry() else {
        return Err("task not initialized, call init first".to_string());
    };

    let mut timed_out = false;
    if let Some(timeout_ms) = timeout_ms {
        if tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            index_entry.index.process_fixups(),
        )
        .await
        .is_err()
        {
            timed_out = true;
        }
    } else {
        index_entry.index.process_fixups().await;
    }

    Ok(timed_out)
}

async fn cleanup_worker_loop(
    tasks: Arc<DashMap<String, Arc<VectorTask>>>,
    storage: Arc<CheckpointDir>,
) {
    let interval = Duration::from_secs(CLEANUP_INTERVAL_SEC);
    loop {
        tokio::time::sleep(interval).await;
        let now_sec = chrono::Utc::now().timestamp();
        let task_ids: Vec<String> = tasks.iter().map(|e| e.key().clone()).collect();
        for task_id in task_ids {
            let Some(task) = tasks.get(&task_id).map(|t| t.value().clone()) else {
                continue;
            };
            let state = task.state.lock().unwrap().clone();
            let updated_ms = task.updated_at_ms.load(Ordering::Acquire);
            let updated_sec = updated_ms / 1000;

            if let Some(canceled_at_ms) = state.canceled_at_ms {
                let canceled_sec = canceled_at_ms / 1000;
                let duration = now_sec - canceled_sec;
                let expire = if state.status == TaskStatus::Finished {
                    FINISHED_TASK_EXPIRE_SEC
                } else {
                    CANCELLED_TASK_EXPIRE_SEC
                };
                if duration > expire {
                    info!("clean up vector load task {}", task_id);
                    VECTOR_LOAD_TASK_TOTAL
                        .with_label_values(&[state.status.as_str()])
                        .dec();
                    tasks.remove(&task_id);
                    if let Err(e) = storage.delete_checkpoint_file(&task_id) {
                        error!(
                            "delete vector load checkpoint failed: {:?}",
                            e;
                            "task_id" => &task_id,
                        );
                    }
                }
                continue;
            }

            if now_sec - updated_sec > IDLE_TASK_EXPIRE_SEC {
                info!("clean up idle vector load task {}", task_id);
                task.set_canceled("gc by cleanup worker".to_string());
                tasks.remove(&task_id);
                if let Err(e) = storage.delete_checkpoint_file(&task_id) {
                    error!(
                        "delete vector load checkpoint failed: {:?}",
                        e;
                        "task_id" => &task_id,
                    );
                }
            }
        }
    }
}

struct IngestChunk {
    task: Arc<VectorTask>,
    index: Arc<ActiveIndex>,
    writer_id: u64,
    chunk_id: u64,
    parsed_records: Vec<ParsedRecord>,
    received_records: u64,
    inflight_guard: VectorLoadInflightBytesGuard,
}

struct ParsedRecord {
    handle: Bytes,
    vector_bytes: Bytes,
}

async fn run_writer_ingest_loop(
    writer_id: u64,
    mut rx: mpsc::Receiver<IngestChunk>,
    worker_limiter: WorkerLimiter,
    checkpoint_writer: CheckpointWriter,
    writer_ingest_txn_concurrency: usize,
) {
    while let Some(chunk) = rx.recv().await {
        debug_assert_eq!(chunk.writer_id, writer_id);
        if chunk.task.cancel.is_cancelled() {
            continue;
        }

        if let Err(err) =
            ingest_one_chunk(&chunk, &worker_limiter, writer_ingest_txn_concurrency).await
        {
            VECTOR_LOAD_ERRORS_TOTAL
                .with_label_values(&["ingest_chunk"])
                .inc();
            error!(
                "vector load ingest chunk failed: {}",
                err;
                "task_id" => &chunk.task.task_id,
                "keyspace_id" => chunk.task.index.keyspace_id,
                "table_id" => chunk.task.index.table_id,
                "index_id" => chunk.task.index.index_id,
                "writer_id" => chunk.writer_id,
                "chunk_id" => chunk.chunk_id,
                "queue_writer_id" => writer_id,
            );
            chunk.task.set_error(err);
            if let Err(checkpoint_err) = checkpoint_writer
                .write(
                    chunk.task.clone(),
                    CheckpointWriteMode::Force,
                    CheckpointWriteRequirement::BestEffort,
                )
                .await
            {
                error!(
                    "vector load checkpoint write failed after ingest error: {}",
                    checkpoint_err;
                    "task_id" => &chunk.task.task_id,
                    "keyspace_id" => chunk.task.index.keyspace_id,
                    "table_id" => chunk.task.index.table_id,
                    "index_id" => chunk.task.index.index_id,
                );
            }
        } else if let Err(checkpoint_err) = checkpoint_writer
            .write(
                chunk.task.clone(),
                CheckpointWriteMode::Throttled,
                CheckpointWriteRequirement::BestEffort,
            )
            .await
        {
            error!(
                "vector load checkpoint write failed: {}",
                checkpoint_err;
                "task_id" => &chunk.task.task_id,
                "keyspace_id" => chunk.task.index.keyspace_id,
                "table_id" => chunk.task.index.table_id,
                "index_id" => chunk.task.index.index_id,
            );
            chunk.task.set_error(checkpoint_err);
        }
    }
}

// Fixup wait configuration: pause ingestion when pending fixups exceed this
// threshold, preventing partition over-expansion.
const MIN_FIXUP_WAIT_THRESHOLD: usize = 32;
const INGEST_RAMP_PHASE1_PARTITIONS: u64 = 512;
const INGEST_RAMP_PHASE2_PARTITIONS: u64 = 2048;

#[inline]
fn estimate_index_partitions(total_inserted_records: u64, max_partition_size: usize) -> u64 {
    total_inserted_records / max_partition_size.max(1) as u64
}

fn fixup_wait_threshold(
    total_inserted_records: u64,
    max_partition_size: usize,
    max_fixups: usize,
) -> usize {
    // Approximate index size by the number of inserted records.
    //
    // When the index is still small, keep the threshold conservative so split
    // fixups can keep up and partitions do not grow too large. Once the index
    // has accumulated many partitions, allow a larger backlog to avoid
    // over-throttling ingestion.
    let est_partitions = estimate_index_partitions(total_inserted_records, max_partition_size);

    let mut threshold = if est_partitions < INGEST_RAMP_PHASE1_PARTITIONS {
        MIN_FIXUP_WAIT_THRESHOLD
    } else if est_partitions < INGEST_RAMP_PHASE2_PARTITIONS {
        64
    } else {
        128
    };

    // Never exceed the fixup queue bound to avoid enqueue drops. Keep one slot
    // free so producers are less likely to hit the hard cap.
    if max_fixups > 0 {
        threshold = threshold.min(max_fixups.saturating_sub(1));
    }
    threshold
}

fn ingest_txn_batch_size(total_inserted_records: u64, max_partition_size: usize) -> usize {
    let max_partition_size = max_partition_size.max(1);

    // When the index is still small, keep the batch size conservative to
    // reduce the chance of overfilling a single partition (which can result in
    // repeated splits). Once the index has accumulated enough partitions,
    // increase the batch size gradually to reduce txn count / commit overhead
    // without pushing early waves too aggressively.
    let est_partitions = estimate_index_partitions(total_inserted_records, max_partition_size);
    if est_partitions < INGEST_RAMP_PHASE1_PARTITIONS {
        max_partition_size
    } else if est_partitions < INGEST_RAMP_PHASE2_PARTITIONS {
        max_partition_size.saturating_add(max_partition_size / 4)
    } else {
        max_partition_size.saturating_add(max_partition_size / 2)
    }
}

async fn maybe_pause_ingestion_for_fixups(
    cancel: &CancellationToken,
    index: &spfresh::index::Index,
    threshold: usize,
) {
    let before_pending = index.pending_fixup_count();
    if before_pending <= threshold {
        return;
    }

    VECTOR_LOAD_FIXUP_PENDING_BEFORE.set(before_pending as i64);

    // Wait until the fixup backlog drops below the threshold, but never block
    // indefinitely (fixup workers continue running in the background).
    tokio::select! {
        _ = cancel.cancelled() => {}
        _ = tokio::time::timeout(
            index.options.stalled_op_timeout,
            index.wait_pending_fixups_at_most(threshold),
        ) => {}
    }

    let after_pending = index.pending_fixup_count();
    VECTOR_LOAD_FIXUP_PENDING_AFTER.set(after_pending as i64);
}

async fn maybe_pause_ingestion_for_current_fixups(
    task: &VectorTask,
    index: &spfresh::index::Index,
) {
    let threshold = fixup_wait_threshold(
        task.total_inserted_records.load(Ordering::Relaxed),
        index.options.max_partition_size,
        index.options.max_fixups,
    );
    maybe_pause_ingestion_for_fixups(&task.cancel, index, threshold).await;
}

async fn ingest_one_chunk(
    chunk: &IngestChunk,
    worker_limiter: &WorkerLimiter,
    writer_ingest_txn_concurrency: usize,
) -> Result<(), String> {
    // Keep the inflight reservation alive for the whole ingestion.
    let _inflight_guard = &chunk.inflight_guard;

    let writer = chunk.task.ensure_writer(chunk.writer_id);
    let chunk_start = std::time::Instant::now();
    let dims = chunk.task.config.dims;
    debug_assert!(dims > 0);
    let index = chunk.index.index.clone();
    let store = chunk.index.kv_store.clone();
    let writer_ingest_txn_concurrency = writer_ingest_txn_concurrency.max(1);

    let vector_bytes_len = dims
        .checked_mul(4)
        .ok_or_else(|| "dims overflow".to_string())?;
    let max_partition_size = chunk.index.index.options.max_partition_size.max(1);
    let mut committed_records: u64 = 0;
    debug_assert_eq!(
        chunk.received_records as usize,
        chunk.parsed_records.len(),
        "received_records should match parsed_records length",
    );

    let mut offset: usize = 0;
    while offset < chunk.parsed_records.len() {
        if chunk.task.cancel.is_cancelled() {
            return Ok(());
        }

        // Pause ingestion if fixups are falling behind to prevent partition
        // over-expansion. Gate at the wave boundary so we do not keep pushing
        // the backlog higher while the current wave is still settling splits.
        let total_inserted_records = chunk.task.total_inserted_records.load(Ordering::Relaxed);
        maybe_pause_ingestion_for_current_fixups(chunk.task.as_ref(), index.as_ref()).await;

        let ingest_batch_size = ingest_txn_batch_size(total_inserted_records, max_partition_size);

        // Ingest a wave of batches concurrently. Keeping a wave boundary avoids
        // starting the next batch against a layout that has not yet absorbed the
        // current wave's splits.
        let mut wave_end = offset;
        let mut futs = Vec::with_capacity(writer_ingest_txn_concurrency);
        for _ in 0..writer_ingest_txn_concurrency {
            if wave_end >= chunk.parsed_records.len() {
                break;
            }

            let end = wave_end
                .saturating_add(ingest_batch_size)
                .min(chunk.parsed_records.len());
            let records = &chunk.parsed_records[wave_end..end];

            // `parse_chunk_body` already validated handle/vector lengths.
            for record in records {
                debug_assert_eq!(record.vector_bytes.len(), vector_bytes_len);
                debug_assert!(!record.handle.is_empty() && record.handle.len() <= MAX_HANDLE_LEN);
            }

            futs.push(ingest_one_batch_with_retries(
                chunk,
                worker_limiter,
                store.clone(),
                index.clone(),
                records,
                &writer,
            ));
            wave_end = end;
        }

        let batches = futures::future::try_join_all(futs).await?;
        for batch in batches {
            if batch == 0 && chunk.task.cancel.is_cancelled() {
                return Ok(());
            }
            committed_records = committed_records.saturating_add(batch);
        }
        offset = wave_end;

        maybe_log_ingest_progress(
            chunk,
            &writer,
            committed_records,
            chunk_start.elapsed().as_secs_f64(),
            false,
        );
    }

    if committed_records != chunk.received_records {
        return Err(format!(
            "committed record count mismatch: committed={}, expected={}",
            committed_records, chunk.received_records
        ));
    }

    // All batches committed successfully: now advance the chunk checkpoint.
    {
        let mut progress = writer.progress.lock().unwrap();
        progress.ingested_chunk_id = chunk.chunk_id;
    }
    chunk
        .task
        .updated_at_ms
        .store(now_millis(), Ordering::Release);
    writer.notify.notify_waiters();
    VECTOR_LOAD_CHUNK_INGESTED_TOTAL.inc();
    VECTOR_LOAD_RECORDS_INSERTED_TOTAL.inc_by(chunk.received_records);
    maybe_log_ingest_progress(
        chunk,
        &writer,
        committed_records,
        chunk_start.elapsed().as_secs_f64(),
        true,
    );

    Ok(())
}

fn maybe_log_ingest_progress(
    chunk: &IngestChunk,
    writer: &Arc<WriterState>,
    committed_records: u64,
    elapsed_secs: f64,
    force: bool,
) {
    let now_ms = now_millis();
    let progress = {
        let mut progress = writer.progress.lock().unwrap();
        if !force
            && progress.last_log_at_ms != 0
            && now_ms.saturating_sub(progress.last_log_at_ms) < PROGRESS_LOG_INTERVAL_MS
        {
            return;
        }
        progress.last_log_at_ms = now_ms;
        progress.clone()
    };

    let records_per_sec = if elapsed_secs > 0.0 {
        committed_records as f64 / elapsed_secs
    } else {
        0.0
    };

    info!(
        "vector load progress";
        "task_id" => &chunk.task.task_id,
        "keyspace_id" => chunk.task.index.keyspace_id,
        "table_id" => chunk.task.index.table_id,
        "index_id" => chunk.task.index.index_id,
        "writer_id" => chunk.writer_id,
        "received_chunk_id" => progress.received_chunk_id,
        "ingested_chunk_id" => progress.ingested_chunk_id,
        "processing_chunk_id" => chunk.chunk_id,
        "chunk_records" => chunk.received_records,
        "chunk_committed_records" => committed_records,
        "inserted_records" => progress.inserted_records,
        "elapsed_secs" => elapsed_secs,
        "records_per_sec" => records_per_sec,
    );
}

fn build_vectors_from_parsed_records(
    dims: usize,
    records: &[ParsedRecord],
) -> Vec<(Vector, Bytes)> {
    let mut out = Vec::with_capacity(records.len());
    for record in records {
        let vec = vector_from_le_bytes(dims, record.vector_bytes.as_ref());
        out.push((vec, record.handle.clone()));
    }
    out
}

#[cfg(target_endian = "little")]
fn vector_from_le_bytes(dims: usize, bytes: &[u8]) -> Vector {
    use std::mem::MaybeUninit;

    let byte_len = dims * std::mem::size_of::<f32>();
    debug_assert_eq!(bytes.len(), byte_len);

    // Use `MaybeUninit` to avoid zero-initializing a large `Vec<f32>` that will
    // be immediately overwritten.
    let mut data: Vec<MaybeUninit<f32>> = Vec::with_capacity(dims);
    unsafe {
        data.set_len(dims);
    }
    let dst = unsafe { std::slice::from_raw_parts_mut(data.as_mut_ptr() as *mut u8, byte_len) };
    dst.copy_from_slice(bytes);

    // Safety: `MaybeUninit<f32>` has the same layout as `f32`, and we just
    // fully initialized the buffer via `copy_from_slice`.
    let (ptr, len, cap) = (data.as_mut_ptr(), data.len(), data.capacity());
    std::mem::forget(data);
    let data = unsafe { Vec::from_raw_parts(ptr as *mut f32, len, cap) };
    Vector::from(data)
}

#[cfg(target_endian = "big")]
fn vector_from_le_bytes(dims: usize, bytes: &[u8]) -> Vector {
    let byte_len = dims * std::mem::size_of::<f32>();
    debug_assert_eq!(bytes.len(), byte_len);

    let mut data = Vec::with_capacity(dims);
    for chunk in bytes.chunks_exact(std::mem::size_of::<f32>()) {
        let bits = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        data.push(f32::from_bits(bits));
    }
    Vector::from(data)
}

async fn ingest_one_batch_with_retries(
    chunk: &IngestChunk,
    worker_limiter: &WorkerLimiter,
    store: Arc<spfresh::kvstore::KvStore>,
    index: Arc<spfresh::index::Index>,
    records: &[ParsedRecord],
    writer: &Arc<WriterState>,
) -> Result<u64, String> {
    let dims = chunk.task.config.dims;
    let metric = parse_distance_metric(&chunk.task.config.distance_metric)?;
    let mut attempts = 0;
    let records_count = records.len() as u64;
    let mut vectors_for_first_attempt = Some(build_vectors_from_parsed_records(dims, records));
    loop {
        if chunk.task.cancel.is_cancelled() {
            return Ok(0);
        }
        attempts += 1;
        let index_for_txn = index.clone();
        let txn_start = std::time::Instant::now();
        let vectors = vectors_for_first_attempt
            .take()
            .unwrap_or_else(|| build_vectors_from_parsed_records(dims, records));
        VECTOR_LOAD_TXN_RECORDS.observe(records_count as f64);
        let res: spfresh::store_error::Result<()> = {
            let _permit = worker_limiter.acquire_vector_index_permit().await;
            store
                .run_transaction(Box::new(move |txn| {
                    Box::pin(async move {
                        let mut ctx = spfresh::index::Context::new(
                            txn,
                            metric,
                            spfresh::partition_meta::LEAF_LEVEL,
                        );
                        index_for_txn.batch_insert(&mut ctx, vectors).await?;
                        Ok(())
                    })
                }))
                .await
        };
        let txn_secs = txn_start.elapsed().as_secs_f64();
        VECTOR_LOAD_TXN_SECONDS.observe(txn_secs);

        match res {
            Ok(()) => {
                {
                    let mut progress = writer.progress.lock().unwrap();
                    progress.inserted_records =
                        progress.inserted_records.saturating_add(records_count);
                }
                chunk
                    .task
                    .total_inserted_records
                    .fetch_add(records_count, Ordering::Relaxed);
                chunk
                    .task
                    .updated_at_ms
                    .store(now_millis(), Ordering::Release);
                return Ok(records_count);
            }
            Err(e) => {
                let should_retry = should_retry_ingest_txn_error(&e);
                if should_retry && attempts < MAX_INGEST_TXN_RETRIES {
                    VECTOR_LOAD_TXN_RETRIES_TOTAL.inc();
                    let is_insert_routing = spfresh::store_error::is_insert_routing_error(&e);
                    let reason = if is_insert_routing {
                        "insert_routing"
                    } else if spfresh::store_error::is_resolve_lock_error(&e) {
                        "resolve_lock"
                    } else if spfresh::store_error::is_pessimistic_retry_error(&e) {
                        "pessimistic_retry"
                    } else {
                        "other"
                    };
                    VECTOR_LOAD_TXN_RETRY_REASON_TOTAL
                        .with_label_values(&[reason])
                        .inc();

                    if is_insert_routing {
                        // The index is temporarily unable to accept inserts (e.g. all candidate
                        // partitions are draining/deleting during split storms). Pause briefly
                        // to let fixup workers make progress before retrying.
                        maybe_pause_ingestion_for_current_fixups(
                            chunk.task.as_ref(),
                            index.as_ref(),
                        )
                        .await;
                    }
                    tokio::time::sleep(Duration::from_millis((attempts * 10) as u64)).await;
                    continue;
                }
                return Err(format!(
                    "ingest txn failed after {attempts} attempt(s) (last_txn={txn_secs:.3}s): {e:?}"
                ));
            }
        }
    }
}

/// Returns true if a vector-load ingest transaction should be retried.
///
/// Bulk inserts can race with background split/merge fixups and transient TiKV
/// pessimistic-lock errors. Retrying the whole txn is safe because the failed
/// txn is rolled back.
fn should_retry_ingest_txn_error(err: &spfresh::store_error::Error) -> bool {
    spfresh::store_error::is_pessimistic_retry_error(err)
        || spfresh::store_error::is_resolve_lock_error(err)
        || spfresh::store_error::is_insert_routing_error(err)
        || matches!(
            err,
            spfresh::store_error::Error::ConditionFailed(_)
                | spfresh::store_error::Error::PartitionNotFound(_)
        )
}

fn validate_base_snapshot_ts(base_snapshot_ts: u64) -> Result<(), String> {
    if base_snapshot_ts == 0 {
        return Err("base_snapshot_ts must be > 0".to_string());
    }
    Ok(())
}

fn normalize_persisted_config(req: &InitTaskRequest) -> Result<PersistedIndexConfig, String> {
    if req.dims == 0 {
        return Err("dims must be > 0".to_string());
    }
    if req.index_options.stalled_op_timeout_ms == 0 {
        return Err("stalled_op_timeout_ms must be > 0".to_string());
    }

    parse_distance_metric(&req.distance_metric)?;
    parse_rot_algorithm(&req.index_options.rot_algorithm)?;

    let mut options = req.index_options.clone();
    if options.min_partition_size == 0 {
        options.min_partition_size = spfresh::index::IndexOptions::DEFAULT_MIN_PARTITION_SIZE;
    }
    if options.max_partition_size == 0 {
        options.max_partition_size = spfresh::index::IndexOptions::DEFAULT_MAX_PARTITION_SIZE;
    }
    if options.base_beam_size == 0 {
        options.base_beam_size = spfresh::index::IndexOptions::DEFAULT_BASE_BEAM_SIZE;
    }
    if options.max_insert_attempts == 0 {
        options.max_insert_attempts = spfresh::index::IndexOptions::DEFAULT_MAX_INSERT_ATTEMPTS;
    }
    if options.max_fixups == 0 {
        options.max_fixups = spfresh::fixup::processor::DEFAULT_MAX_FIXUPS;
    }
    if options.max_partition_size < 2 {
        return Err("max_partition_size must be >= 2".to_string());
    }

    if req.vector_column_id <= 0 {
        return Err("vector_column_id must be > 0".to_string());
    }

    Ok(PersistedIndexConfig {
        dims: req.dims,
        distance_metric: req.distance_metric.clone(),
        seed: req.seed,
        vector_column_id: req.vector_column_id,
        index_options: options,
    })
}

fn map_index_manager_error(err: IndexManagerError) -> (StatusCode, String) {
    match err {
        IndexManagerError::InvalidArgument(msg) => (StatusCode::BAD_REQUEST, msg),
        IndexManagerError::IndexNotFound => {
            (StatusCode::NOT_FOUND, "index config not found".to_string())
        }
        IndexManagerError::ConfigMismatch => {
            (StatusCode::CONFLICT, "index config mismatch".to_string())
        }
        IndexManagerError::Other(err) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    }
}

fn parse_chunk_body(
    body: &Bytes,
    dims: usize,
    row_prefix: &[u8],
) -> Result<Vec<ParsedRecord>, String> {
    if dims == 0 {
        return Err("dims must be > 0".to_string());
    }
    let vector_bytes = dims
        .checked_mul(4)
        .ok_or_else(|| "dims overflow".to_string())?;

    let mut buf = body.clone();
    let mut records = Vec::new();
    while !buf.is_empty() {
        if buf.remaining() < 2 {
            return Err("chunk truncated".to_string());
        }
        let handle_len = buf.get_u16_le() as usize;
        if handle_len == 0 || handle_len > MAX_HANDLE_LEN {
            return Err(format!("invalid handle_len: {}", handle_len));
        }
        if buf.remaining() < handle_len + vector_bytes {
            return Err("chunk truncated".to_string());
        }
        let handle_bytes = buf.split_to(handle_len);
        validate_handle_bytes(row_prefix, handle_bytes.as_ref())?;
        let handle = handle_bytes;
        let vector_bytes = buf.split_to(vector_bytes);
        for val in vector_bytes.chunks_exact(4) {
            // IEEE754 f32: reject NaN/Inf by checking exponent bits are all ones.
            // Little-endian: exponent bit 23 is `val[2] & 0x80`, bits 24..30 are `val[3] &
            // 0x7f`.
            if (val[3] & 0x7f) == 0x7f && (val[2] & 0x80) == 0x80 {
                return Err("vector contains non-finite values".to_string());
            }
        }
        records.push(ParsedRecord {
            handle,
            vector_bytes,
        });
    }

    Ok(records)
}

fn now_millis() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

fn transition_task_state_metric(from: TaskStatus, to: TaskStatus) {
    if from == to {
        return;
    }
    VECTOR_LOAD_TASK_TOTAL
        .with_label_values(&[from.as_str()])
        .dec();
    VECTOR_LOAD_TASK_TOTAL
        .with_label_values(&[to.as_str()])
        .inc();
}

fn recompute_task_state_metrics(tasks: &DashMap<String, Arc<VectorTask>>) {
    let mut counts: HashMap<&'static str, i64> = HashMap::new();
    for entry in tasks.iter() {
        let status = entry.value().status();
        *counts.entry(status.as_str()).or_insert(0) += 1;
    }
    for state in ["running", "finalizing", "finished", "canceled", "error"] {
        let v = *counts.get(state).unwrap_or(&0);
        VECTOR_LOAD_TASK_TOTAL.with_label_values(&[state]).set(v);
    }
}

type QueryPairs<'a> = HashMap<Cow<'a, str>, Cow<'a, str>>;

struct VectorLoadResponseLogger<'a> {
    method: &'a str,
    uri: &'a str,
    task_id: &'a str,
}

impl VectorLoadResponseLogger<'_> {
    fn make_error_response(
        &self,
        op: &'static str,
        status: StatusCode,
        message: impl Into<String>,
    ) -> Response<Body> {
        let message = message.into();
        if status.is_server_error() {
            error!(
                "vector load response";
                "op" => op,
                "method" => self.method,
                "uri" => self.uri,
                "task_id" => self.task_id,
                "status" => status.as_u16(),
                "message" => message.as_str(),
            );
        }
        make_response(status, message)
    }

    fn require_param<T: std::str::FromStr>(
        &self,
        query_pairs: &QueryPairs<'_>,
        op: &'static str,
        name: &'static str,
    ) -> Result<T, Response<Body>> {
        get_param::<T>(query_pairs, name).ok_or_else(|| {
            self.make_error_response(op, StatusCode::BAD_REQUEST, format!("{name} is missing"))
        })
    }

    fn handle_manager_response(
        &self,
        op: &'static str,
        result: Result<Response<Body>, (StatusCode, String)>,
    ) -> Response<Body> {
        match result {
            Ok(resp) => resp,
            Err((code, msg)) => self.make_error_response(op, code, msg),
        }
    }
}

fn query_flag_is_true(query_pairs: &QueryPairs<'_>, name: &str) -> bool {
    query_pairs.get(name).map(|value| value.as_ref()) == Some("true")
}

fn handle_vector_load_get(manager: &VectorLoadManager, task_id: &str) -> Response<Body> {
    if let Some(states) = manager.get_task_states(task_id) {
        make_json_response(StatusCode::OK, &states)
    } else {
        make_response(StatusCode::NOT_FOUND, "")
    }
}

async fn handle_vector_load_post_flush(
    manager: &VectorLoadManager,
    logger: &VectorLoadResponseLogger<'_>,
    task_id: &str,
    query_pairs: &QueryPairs<'_>,
) -> Response<Body> {
    let writer_id = match logger.require_param::<u64>(query_pairs, "flush", "writer_id") {
        Ok(writer_id) => writer_id,
        Err(resp) => return resp,
    };
    let target_chunk_id = get_param::<u64>(query_pairs, "target_chunk_id");
    let timeout_ms = get_param::<u64>(query_pairs, "timeout_ms");
    logger.handle_manager_response(
        "flush",
        manager
            .flush(task_id, writer_id, target_chunk_id, timeout_ms)
            .await,
    )
}

async fn handle_vector_load_post_finalize(
    manager: &VectorLoadManager,
    logger: &VectorLoadResponseLogger<'_>,
    task_id: &str,
    query_pairs: &QueryPairs<'_>,
) -> Response<Body> {
    let timeout_ms = get_param::<u64>(query_pairs, "timeout_ms");

    logger.handle_manager_response("finalize", manager.finalize(task_id, timeout_ms).await)
}

async fn handle_vector_load_post_init(
    manager: &VectorLoadManager,
    logger: &VectorLoadResponseLogger<'_>,
    task_id: &str,
    body: Bytes,
) -> Response<Body> {
    if body.is_empty() {
        return logger.make_error_response(
            "init_task",
            StatusCode::BAD_REQUEST,
            "init body is missing",
        );
    }

    let req: InitTaskRequest = match serde_json::from_slice(&body) {
        Ok(req) => req,
        Err(err) => {
            return logger.make_error_response(
                "init_task",
                StatusCode::BAD_REQUEST,
                format!("invalid json: {:?}", err),
            );
        }
    };

    match manager.init_task(task_id, req.clone()).await {
        Ok(status) => make_json_response(
            StatusCode::OK,
            &InitTaskResponse {
                task_id: task_id.to_string(),
                status: status.as_str().to_string(),
                index: IndexId {
                    keyspace_id: req.keyspace_id,
                    table_id: req.table_id,
                    index_id: req.index_id,
                },
                dims: req.dims,
                distance_metric: req.distance_metric,
            },
        ),
        Err((code, msg)) => logger.make_error_response("init_task", code, msg),
    }
}

async fn handle_vector_load_post(
    manager: &VectorLoadManager,
    logger: &VectorLoadResponseLogger<'_>,
    task_id: &str,
    query_pairs: &QueryPairs<'_>,
    body: Bytes,
) -> Response<Body> {
    if query_flag_is_true(query_pairs, "flush") {
        handle_vector_load_post_flush(manager, logger, task_id, query_pairs).await
    } else if query_flag_is_true(query_pairs, "finalize") {
        handle_vector_load_post_finalize(manager, logger, task_id, query_pairs).await
    } else {
        handle_vector_load_post_init(manager, logger, task_id, body).await
    }
}

async fn handle_vector_load_put(
    manager: &VectorLoadManager,
    logger: &VectorLoadResponseLogger<'_>,
    task_id: &str,
    query_pairs: &QueryPairs<'_>,
    body: Bytes,
) -> Response<Body> {
    let writer_id = match logger.require_param::<u64>(query_pairs, "put_chunk", "writer_id") {
        Ok(writer_id) => writer_id,
        Err(resp) => return resp,
    };
    let chunk_id = match logger.require_param::<u64>(query_pairs, "put_chunk", "chunk_id") {
        Ok(chunk_id) => chunk_id,
        Err(resp) => return resp,
    };

    match manager.put_chunk(task_id, writer_id, chunk_id, body).await {
        Ok(resp) => {
            if resp.duplicate || resp.canceled || resp.finished || !resp.error.is_empty() {
                info!(
                    "vector load response";
                    "op" => "put_chunk",
                    "method" => logger.method,
                    "uri" => logger.uri,
                    "task_id" => logger.task_id,
                    "writer_id" => writer_id,
                    "chunk_id" => chunk_id,
                    "handled_chunk_id" => resp.handled_chunk_id,
                    "received_records" => resp.received_records,
                    "duplicate" => resp.duplicate,
                    "canceled" => resp.canceled,
                    "finished" => resp.finished,
                    "error" => resp.error.as_str(),
                );
            }
            make_json_response(StatusCode::OK, &resp)
        }
        Err((code, msg)) => logger.make_error_response("put_chunk", code, msg),
    }
}

async fn handle_vector_load_delete(
    manager: &VectorLoadManager,
    logger: &VectorLoadResponseLogger<'_>,
    task_id: &str,
    query_pairs: &QueryPairs<'_>,
) -> Response<Body> {
    let task_id_prefix = get_param::<String>(query_pairs, "task_id_prefix").unwrap_or_default();
    if !task_id_prefix.is_empty() {
        manager
            .delete_by_task_id_prefix(task_id_prefix.as_str())
            .await;
        return make_response(StatusCode::OK, "");
    }

    if task_id.is_empty() {
        return logger.make_error_response(
            "delete",
            StatusCode::BAD_REQUEST,
            "task_id is required",
        );
    }

    match manager.delete(task_id).await {
        Ok(true) => make_response(StatusCode::OK, ""),
        Ok(false) => make_response(StatusCode::NOT_FOUND, ""),
        Err((code, msg)) => logger.make_error_response("delete", code, msg),
    }
}

/// HTTP API for bulk-ingesting vectors into a SPFresh index.
///
/// Workflow (typical):
///
/// 1. Create/validate task (idempotent): `POST
///    /vector_load?cluster_id=%d&task_id=%s` Body (JSON): [`InitTaskRequest`]
///
/// 2. Upload ordered chunks for a writer: `PUT
///    /vector_load?cluster_id=%d&task_id=%s&writer_id=%d&chunk_id=%d` Body:
///    binary chunk (see module docs for the format)
///
/// 3. Wait until ingestion catches up (durability barrier): `POST
///    /vector_load?cluster_id=%d&task_id=%s&flush=true&writer_id=%d&
///    target_chunk_id=%d&timeout_ms=%d`
///
/// 4. Finalize task (flush all writers, wait for fixups, and mark finished):
///    `POST /vector_load?cluster_id=%d&task_id=%s&finalize=true&timeout_ms=%d`
///    Finalize waits for fixup queue convergence (`pending=0`) before
///    returning. On timeout, finalize returns a non-converged state and leaves
///    the task in `finalizing` so clients can retry the barrier later.
///
/// 5. Query task state: `GET /vector_load?cluster_id=%d&task_id=%s`
///
/// 6. Cancel / clean up task: `DELETE /vector_load?cluster_id=%d&task_id=%s`
///
/// Ordering / idempotency:
/// - `chunk_id` is per `writer_id` and must be strictly increasing starting
///   from 1. Duplicate chunks (`chunk_id <= received_chunk_id`) are treated as
///   already handled.
/// - `PUT` only enqueues work; use `flush`/`finalize` to ensure ingestion is
///   complete and checkpointed.
pub(crate) async fn handle_vector_load(
    manager: Arc<VectorLoadManager>,
    parts: Parts,
    body: Bytes,
) -> hyper::Result<Response<Body>> {
    let Parts { method, uri, .. } = parts;
    let uri_str = uri.to_string();
    let query = uri.query().unwrap_or("");
    let query_pairs: QueryPairs<'_> = url::form_urlencoded::parse(query.as_bytes()).collect();
    let task_id = query_pairs
        .get("task_id")
        .map(|value| value.to_string())
        .unwrap_or_default();
    let logger = VectorLoadResponseLogger {
        method: method.as_str(),
        uri: uri_str.as_str(),
        task_id: task_id.as_str(),
    };

    let cluster_id = get_param::<u64>(&query_pairs, "cluster_id").unwrap_or_default();
    let pd_cluster_id = manager.pd.get_cluster_id().unwrap_or_default();
    if cluster_id != pd_cluster_id {
        let msg = format!(
            "cluster id mismatch, got {}, expected {}",
            cluster_id, pd_cluster_id
        );
        return Ok(logger.make_error_response("validate_cluster_id", StatusCode::BAD_REQUEST, msg));
    }

    if task_id.is_empty() {
        if method == Method::GET {
            let tasks = manager.list_tasks();
            return Ok(make_json_response(StatusCode::OK, &tasks));
        }
        if method != Method::DELETE {
            return Ok(logger.make_error_response(
                "validate_task_id",
                StatusCode::BAD_REQUEST,
                "task_id is missing",
            ));
        }
    }

    let response = match method.as_str() {
        "GET" => handle_vector_load_get(manager.as_ref(), task_id.as_str()),
        "POST" => {
            handle_vector_load_post(
                manager.as_ref(),
                &logger,
                task_id.as_str(),
                &query_pairs,
                body,
            )
            .await
        }
        "PUT" => {
            handle_vector_load_put(
                manager.as_ref(),
                &logger,
                task_id.as_str(),
                &query_pairs,
                body,
            )
            .await
        }
        "DELETE" => {
            handle_vector_load_delete(manager.as_ref(), &logger, task_id.as_str(), &query_pairs)
                .await
        }
        _ => {
            logger.make_error_response("invalid_method", StatusCode::BAD_REQUEST, "invalid method")
        }
    };
    Ok(response)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    use tikv_client::TimestampExt;
    use tokio::sync::{Notify, Semaphore};

    use super::*;

    fn validate_chunk_body(body: &Bytes, dims: usize, row_prefix: &[u8]) -> Result<u64, String> {
        let records = parse_chunk_body(body, dims, row_prefix)?;
        Ok(records.len() as u64)
    }

    #[test]
    fn test_should_retry_ingest_txn_error_classification() {
        assert!(should_retry_ingest_txn_error(
            &spfresh::store_error::Error::ConditionFailed(
                spfresh::store_error::ConditionFailedReason::Other("test"),
            )
        ));
        assert!(should_retry_ingest_txn_error(
            &spfresh::store_error::Error::PartitionNotFound(42)
        ));
        let mut key_err = tikv_client::ProtoKeyError::default();
        let _ = key_err.deadlock.get_or_insert(Default::default());
        let err = spfresh::store_error::Error::TikvError {
            source: tikv_client::Error::MultipleKeyErrors(vec![tikv_client::Error::KeyError(
                Box::new(key_err),
            )]),
            context: None,
        };

        assert!(should_retry_ingest_txn_error(&err));
        let err = spfresh::store_error::Error::Other(Box::new(
            spfresh::store_error::InsertRoutingError { level: 2 },
        ));
        assert!(should_retry_ingest_txn_error(&err));
        let err = spfresh::store_error::Error::Other(Box::new(std::io::Error::new(
            std::io::ErrorKind::Other,
            "boom",
        )));
        assert!(!should_retry_ingest_txn_error(&err));
    }

    #[test]
    fn test_fixup_wait_threshold_bounds_by_max_fixups() {
        // When max_fixups is small, the wait threshold must not exceed the
        // queue bound (max_fixups - 1).
        assert_eq!(fixup_wait_threshold(0, 128, 1), 0);
        assert_eq!(fixup_wait_threshold(0, 128, 2), 1);
        assert_eq!(fixup_wait_threshold(0, 128, 10), 9);

        // When max_fixups is not set, keep the conservative default.
        assert_eq!(fixup_wait_threshold(0, 128, 0), MIN_FIXUP_WAIT_THRESHOLD);

        // With a large fixup queue, the threshold scales with index size.
        assert_eq!(fixup_wait_threshold(0, 128, 200), MIN_FIXUP_WAIT_THRESHOLD);
        assert_eq!(fixup_wait_threshold(1_000_000, 128, 200), 128);
        assert_eq!(fixup_wait_threshold(1_000_000, 128, 64), 63);
    }

    #[test]
    fn test_ingest_txn_batch_size_scales_with_index_size() {
        assert_eq!(ingest_txn_batch_size(0, 128), 128);
        assert_eq!(ingest_txn_batch_size(65_535, 128), 128); // 511 partitions.
        assert_eq!(ingest_txn_batch_size(65_536, 128), 160); // 512 partitions.
        assert_eq!(ingest_txn_batch_size(262_143, 128), 160); // 2047 partitions.
        assert_eq!(ingest_txn_batch_size(262_144, 128), 192); // 2048 partitions.
        assert_eq!(ingest_txn_batch_size(1_000_000, 128), 192);
    }

    fn build_chunk_body(dims: usize, records: usize) -> Bytes {
        let mut data = Vec::new();
        for i in 0..records {
            let handle = format!("h{i}").into_bytes();
            data.extend_from_slice(&(handle.len() as u16).to_le_bytes());
            data.extend_from_slice(&handle);
            for d in 0..dims {
                let v = (i * 100 + d) as f32;
                data.extend_from_slice(&v.to_le_bytes());
            }
        }
        Bytes::from(data)
    }

    fn new_task_config(dims: usize) -> PersistedIndexConfig {
        let index_options = IndexOptionsConfig {
            max_workers: 0,
            ..IndexOptionsConfig::default()
        };
        PersistedIndexConfig {
            dims,
            distance_metric: "l2".to_string(),
            seed: 42,
            vector_column_id: 2,
            index_options,
        }
    }

    fn new_test_index_options(max_workers: usize) -> spfresh::index::IndexOptions {
        spfresh::index::IndexOptions {
            rot_algorithm: spfresh::rot::RotAlgorithm::None,
            min_partition_size: spfresh::index::IndexOptions::DEFAULT_MIN_PARTITION_SIZE,
            max_partition_size: spfresh::index::IndexOptions::DEFAULT_MAX_PARTITION_SIZE,
            base_beam_size: spfresh::index::IndexOptions::DEFAULT_BASE_BEAM_SIZE,
            is_deterministic: true,
            max_workers,
            max_fixups: spfresh::fixup::processor::DEFAULT_MAX_FIXUPS,
            stalled_op_timeout: Duration::from_millis(1_000),
            max_insert_attempts: spfresh::index::IndexOptions::DEFAULT_MAX_INSERT_ATTEMPTS,
            max_delete_attempts: spfresh::index::IndexOptions::DEFAULT_MAX_DELETE_ATTEMPTS,
        }
    }

    struct WaveBoundaryControl {
        track_calls: AtomicBool,
        begin_txn_calls: AtomicUsize,
        second_txn_started: Notify,
        third_txn_started: Notify,
        release_second_txn: Semaphore,
    }

    impl WaveBoundaryControl {
        fn new() -> Self {
            Self {
                track_calls: AtomicBool::new(false),
                begin_txn_calls: AtomicUsize::new(0),
                second_txn_started: Notify::new(),
                third_txn_started: Notify::new(),
                release_second_txn: Semaphore::new(0),
            }
        }
    }

    #[derive(Clone)]
    struct WaveBoundaryKvTxnClient {
        inner: spfresh::kv_client_mock::MockKvTxnClient,
        control: Arc<WaveBoundaryControl>,
    }

    #[async_trait::async_trait]
    impl spfresh::kv_txn_client::KvTxnClientTrait for WaveBoundaryKvTxnClient {
        async fn current_timestamp(&self) -> spfresh::store_error::Result<tikv_client::Timestamp> {
            self.inner.current_timestamp().await
        }

        async fn begin_txn(
            &self,
        ) -> spfresh::store_error::Result<Box<dyn spfresh::kv_txn_client::KvClientTxnTrait + Send>>
        {
            if !self.control.track_calls.load(Ordering::SeqCst) {
                return self.inner.begin_txn().await;
            }

            let call = self.control.begin_txn_calls.fetch_add(1, Ordering::SeqCst) + 1;
            match call {
                2 => {
                    self.control.second_txn_started.notify_one();
                    let _permit = self.control.release_second_txn.acquire().await.unwrap();
                }
                3 => {
                    self.control.third_txn_started.notify_one();
                }
                _ => {}
            }
            self.inner.begin_txn().await
        }

        async fn begin_snapshot(
            &self,
            timestamp: tikv_client::Timestamp,
        ) -> spfresh::store_error::Result<Box<dyn spfresh::kv_txn_client::KvClientTxnTrait + Send>>
        {
            self.inner.begin_snapshot(timestamp).await
        }

        async fn unsafe_destroy_range(
            &self,
            start_key: tikv_client::Key,
            end_key: tikv_client::Key,
        ) -> spfresh::store_error::Result<()> {
            self.inner.unsafe_destroy_range(start_key, end_key).await
        }
    }

    async fn wait_for_total_inserted_records(task: &Arc<VectorTask>, expected: u64) {
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if task.total_inserted_records.load(Ordering::Relaxed) >= expected {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    #[test]
    fn test_validate_chunk_body_ok() {
        let dims = 2;
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let mut data = Vec::new();
        data.extend_from_slice(&(2u16).to_le_bytes());
        data.extend_from_slice(b"ab");
        data.extend_from_slice(&1.0f32.to_le_bytes());
        data.extend_from_slice(&2.0f32.to_le_bytes());
        let body = Bytes::from(data);
        assert_eq!(
            validate_chunk_body(&body, dims, row_prefix.as_slice()).unwrap(),
            1
        );
    }

    #[test]
    fn test_validate_chunk_body_rejects_non_finite() {
        let dims = 1;
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let mut data = Vec::new();
        data.extend_from_slice(&(1u16).to_le_bytes());
        data.extend_from_slice(b"x");
        data.extend_from_slice(&f32::NAN.to_le_bytes());
        let body = Bytes::from(data);
        validate_chunk_body(&body, dims, row_prefix.as_slice()).unwrap_err();
    }

    #[test]
    fn test_validate_chunk_body_rejects_truncated() {
        let dims = 2;
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let mut data = Vec::new();
        data.extend_from_slice(&(2u16).to_le_bytes());
        data.extend_from_slice(b"ab");
        data.extend_from_slice(&1.0f32.to_le_bytes());
        // Missing second f32.
        let body = Bytes::from(data);
        validate_chunk_body(&body, dims, row_prefix.as_slice()).unwrap_err();
    }

    fn base_init_task_request() -> InitTaskRequest {
        InitTaskRequest {
            keyspace_id: 1,
            table_id: 10,
            index_id: 3,
            base_snapshot_ts: 123,
            dims: 4,
            distance_metric: "cosine".to_string(),
            seed: 42,
            vector_column_id: 2,
            index_options: IndexOptionsConfig {
                rot_algorithm: "none".to_string(),
                min_partition_size: 0,
                max_partition_size: 0,
                base_beam_size: 0,
                max_workers: 0,
                max_fixups: 0,
                stalled_op_timeout_ms: 1,
                max_insert_attempts: 0,
            },
        }
    }

    #[test]
    fn test_normalize_persisted_config_applies_defaults() {
        let req = base_init_task_request();
        let cfg = normalize_persisted_config(&req).unwrap();
        assert_eq!(
            cfg.index_options.min_partition_size,
            spfresh::index::IndexOptions::DEFAULT_MIN_PARTITION_SIZE
        );
        assert_eq!(
            cfg.index_options.max_partition_size,
            spfresh::index::IndexOptions::DEFAULT_MAX_PARTITION_SIZE
        );
        assert_eq!(
            cfg.index_options.base_beam_size,
            spfresh::index::IndexOptions::DEFAULT_BASE_BEAM_SIZE
        );
        assert_eq!(
            cfg.index_options.max_insert_attempts,
            spfresh::index::IndexOptions::DEFAULT_MAX_INSERT_ATTEMPTS
        );
        assert_eq!(
            cfg.index_options.max_fixups,
            spfresh::fixup::processor::DEFAULT_MAX_FIXUPS
        );
    }

    #[test]
    fn test_normalize_persisted_config_rejects_non_positive_vector_column_id() {
        let mut req = base_init_task_request();
        req.vector_column_id = 0;
        let err = normalize_persisted_config(&req).unwrap_err();
        assert_eq!(err, "vector_column_id must be > 0");
    }

    #[test]
    fn test_validate_base_snapshot_ts_rejects_zero() {
        let err = validate_base_snapshot_ts(0).unwrap_err();
        assert_eq!(err, "base_snapshot_ts must be > 0");
    }

    #[tokio::test]
    async fn test_checkpoint_writer_writes_checkpoint() {
        test_util::init_log_for_test();

        let dir = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(CheckpointDir::new(
            dir.path().to_owned(),
            CHECKPOINT_PREFIX,
            CHECKPOINT_FILE_SUFFIX,
            CHECKPOINT_TMP_FILE_SUFFIX,
        ));
        let checkpoint_writer = CheckpointWriter::new(Some(storage.clone()));

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 2,
                table_id: 3,
                index_id: 4,
            },
            new_task_config(2),
            123,
        ));

        let writer = task.ensure_writer(7);
        {
            let mut progress = writer.progress.lock().unwrap();
            progress.ingested_chunk_id = 11;
            progress.inserted_records = 22;
        }

        checkpoint_writer
            .write(
                task.clone(),
                CheckpointWriteMode::Force,
                CheckpointWriteRequirement::Required,
            )
            .await
            .unwrap();

        let checkpoint_path = storage.file_path("t1");
        let data = std::fs::read_to_string(checkpoint_path).unwrap();
        let checkpoint: TaskCheckpoint = serde_json::from_str(&data).unwrap();
        assert_eq!(checkpoint.task_id, "t1");
        assert_eq!(checkpoint.status, TaskStatus::Running);
        assert_eq!(checkpoint.base_snapshot_ts, 123);
        assert_eq!(checkpoint.writers.len(), 1);
        assert_eq!(checkpoint.writers[0].writer_id, 7);
        assert_eq!(checkpoint.writers[0].ingested_chunk_id, 11);
        assert_eq!(checkpoint.writers[0].inserted_records, 22);
    }

    #[tokio::test]
    async fn test_checkpoint_writer_surfaces_io_errors() {
        test_util::init_log_for_test();

        let dir = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(CheckpointDir::new(
            dir.path().to_owned(),
            CHECKPOINT_PREFIX,
            CHECKPOINT_FILE_SUFFIX,
            CHECKPOINT_TMP_FILE_SUFFIX,
        ));
        let checkpoint_writer = CheckpointWriter::new(Some(storage.clone()));

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 2,
                table_id: 3,
                index_id: 4,
            },
            new_task_config(2),
            456,
        ));

        let tmp_path = storage.tmp_file_path("t1");
        std::fs::create_dir_all(&tmp_path).unwrap();

        checkpoint_writer
            .write(
                task,
                CheckpointWriteMode::Force,
                CheckpointWriteRequirement::Required,
            )
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn test_ingest_one_chunk_advances_writer_progress() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );

        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();
        let index_entry = Arc::new(ActiveIndex { kv_store, index });

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        let writer_id = 7;
        let writer = task.ensure_writer(writer_id);
        let notified = writer.notify.notified();

        let body = build_chunk_body(dims, 10);
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let parsed_records = parse_chunk_body(&body, dims, row_prefix.as_slice()).unwrap();
        let received_records = parsed_records.len() as u64;
        let inflight_guard = VectorLoadInflightBytesGuard {
            guard: InflightBytesLimiter::new(1, 1)
                .try_reserve(task.inflight_bytes.clone(), 0)
                .unwrap(),
        };
        let chunk = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id,
            chunk_id: 1,
            parsed_records,
            received_records,
            inflight_guard,
        };
        let worker_limiter = WorkerLimiter::new(
            1.0,
            1.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            crate::worker_limiter::WorkerType::Coprocessor,
        );
        ingest_one_chunk(&chunk, &worker_limiter, 4).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .unwrap();

        let progress = writer.progress.lock().unwrap().clone();
        assert_eq!(progress.ingested_chunk_id, 1);
        assert_eq!(progress.inserted_records, received_records);
        assert_eq!(
            task.total_inserted_records.load(Ordering::Relaxed),
            received_records
        );
    }

    #[tokio::test]
    async fn test_ingest_one_chunk_parallel_batches_advances_writer_progress() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );

        // Keep max_workers=0: this test focuses on chunk ingestion and does not
        // require draining split fixups.
        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();
        let index_entry = Arc::new(ActiveIndex { kv_store, index });

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        let writer_id = 7;
        let writer = task.ensure_writer(writer_id);
        let notified = writer.notify.notified();

        // 129 records => 2 batches when `max_partition_size=128`.
        let body = build_chunk_body(dims, 129);
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let parsed_records = parse_chunk_body(&body, dims, row_prefix.as_slice()).unwrap();
        let received_records = parsed_records.len() as u64;
        let inflight_guard = VectorLoadInflightBytesGuard {
            guard: InflightBytesLimiter::new(1, 1)
                .try_reserve(task.inflight_bytes.clone(), 0)
                .unwrap(),
        };
        let chunk = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id,
            chunk_id: 1,
            parsed_records,
            received_records,
            inflight_guard,
        };
        let worker_limiter = WorkerLimiter::new(
            1.0,
            1.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            crate::worker_limiter::WorkerType::Coprocessor,
        );

        ingest_one_chunk(&chunk, &worker_limiter, 4).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .unwrap();

        let progress = writer.progress.lock().unwrap().clone();
        assert_eq!(progress.ingested_chunk_id, 1);
        assert_eq!(progress.inserted_records, received_records);
        assert_eq!(
            task.total_inserted_records.load(Ordering::Relaxed),
            received_records
        );
    }

    #[tokio::test]
    async fn test_ingest_one_chunk_multiple_waves_advances_writer_progress() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );

        // Keep max_workers=0: this test focuses on chunk ingestion and does not
        // require draining split fixups.
        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();
        let index_entry = Arc::new(ActiveIndex { kv_store, index });

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        let writer_id = 7;
        let writer = task.ensure_writer(writer_id);
        let notified = writer.notify.notified();

        // 300 records => 3 batches when `max_partition_size=128`, so ingestion
        // spans multiple waves.
        let body = build_chunk_body(dims, 300);
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let parsed_records = parse_chunk_body(&body, dims, row_prefix.as_slice()).unwrap();
        let received_records = parsed_records.len() as u64;
        let inflight_guard = VectorLoadInflightBytesGuard {
            guard: InflightBytesLimiter::new(1, 1)
                .try_reserve(task.inflight_bytes.clone(), 0)
                .unwrap(),
        };
        let chunk = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id,
            chunk_id: 1,
            parsed_records,
            received_records,
            inflight_guard,
        };
        let worker_limiter = WorkerLimiter::new(
            1.0,
            1.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            crate::worker_limiter::WorkerType::Coprocessor,
        );

        ingest_one_chunk(&chunk, &worker_limiter, 2).await.unwrap();

        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .unwrap();

        let progress = writer.progress.lock().unwrap().clone();
        assert_eq!(progress.ingested_chunk_id, 1);
        assert_eq!(progress.inserted_records, received_records);
        assert_eq!(
            task.total_inserted_records.load(Ordering::Relaxed),
            received_records
        );
    }

    #[tokio::test]
    async fn test_ingest_one_chunk_waits_for_wave_to_finish_before_next_batch() {
        test_util::init_log_for_test();

        let dims = 2;
        let control = Arc::new(WaveBoundaryControl::new());
        let client = WaveBoundaryKvTxnClient {
            inner: spfresh::kv_client_mock::MockKvTxnClient::new(),
            control: control.clone(),
        };
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );

        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();
        control.track_calls.store(true, Ordering::SeqCst);
        let index_entry = Arc::new(ActiveIndex { kv_store, index });

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        let writer_id = 7;

        // 300 records => 3 batches when `max_partition_size=128`, so the third
        // batch should stay in the next wave until the slow second batch drains.
        let body = build_chunk_body(dims, 300);
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let parsed_records = parse_chunk_body(&body, dims, row_prefix.as_slice()).unwrap();
        let received_records = parsed_records.len() as u64;
        let inflight_guard = VectorLoadInflightBytesGuard {
            guard: InflightBytesLimiter::new(1, 1)
                .try_reserve(task.inflight_bytes.clone(), 0)
                .unwrap(),
        };
        let chunk = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id,
            chunk_id: 1,
            parsed_records,
            received_records,
            inflight_guard,
        };
        let worker_limiter = WorkerLimiter::new(
            1.0,
            1.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            crate::worker_limiter::WorkerType::Coprocessor,
        );

        let ingest_task =
            tokio::spawn(async move { ingest_one_chunk(&chunk, &worker_limiter, 2).await });

        tokio::time::timeout(
            Duration::from_secs(1),
            control.second_txn_started.notified(),
        )
        .await
        .unwrap();
        wait_for_total_inserted_records(&task, 128).await;
        assert!(
            tokio::time::timeout(
                Duration::from_millis(100),
                control.third_txn_started.notified()
            )
            .await
            .is_err(),
            "third batch started before the first wave finished"
        );

        control.release_second_txn.add_permits(1);
        ingest_task.await.unwrap().unwrap();
        assert_eq!(
            task.total_inserted_records.load(Ordering::Relaxed),
            received_records
        );
    }

    #[tokio::test]
    async fn test_ingest_one_chunk_returns_ok_on_cancel_without_advancing_progress() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );

        // Keep max_workers=0: this test validates cancel behavior and does not
        // require draining split fixups.
        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();
        let index_entry = Arc::new(ActiveIndex { kv_store, index });

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        task.set_canceled("test cancel".to_string());

        let writer_id = 7;
        let writer = task.ensure_writer(writer_id);

        let body = build_chunk_body(dims, 129);
        let row_prefix = encode_table_row_key_prefix(1, 1);
        let parsed_records = parse_chunk_body(&body, dims, row_prefix.as_slice()).unwrap();
        let received_records = parsed_records.len() as u64;
        let inflight_guard = VectorLoadInflightBytesGuard {
            guard: InflightBytesLimiter::new(1, 1)
                .try_reserve(task.inflight_bytes.clone(), 0)
                .unwrap(),
        };
        let chunk = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id,
            chunk_id: 1,
            parsed_records,
            received_records,
            inflight_guard,
        };

        let worker_limiter = WorkerLimiter::new(
            1.0,
            1.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            crate::worker_limiter::WorkerType::Coprocessor,
        );

        ingest_one_chunk(&chunk, &worker_limiter, 4).await.unwrap();

        let progress = writer.progress.lock().unwrap().clone();
        assert_eq!(progress.ingested_chunk_id, 0);
        assert_eq!(progress.inserted_records, 0);
        assert_eq!(task.total_inserted_records.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn test_parallel_ingest_updates_each_writer_progress() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );
        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();
        let index_entry = Arc::new(ActiveIndex { kv_store, index });

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        let inflight = InflightBytesLimiter::new(1, 1);
        let row_prefix = encode_table_row_key_prefix(1, 1);

        let body1 = build_chunk_body(dims, 10);
        let parsed_records1 = parse_chunk_body(&body1, dims, row_prefix.as_slice()).unwrap();
        let received1 = parsed_records1.len() as u64;
        let chunk1 = IngestChunk {
            task: task.clone(),
            index: index_entry.clone(),
            writer_id: 1,
            chunk_id: 1,
            parsed_records: parsed_records1,
            received_records: received1,
            inflight_guard: VectorLoadInflightBytesGuard {
                guard: inflight
                    .try_reserve(task.inflight_bytes.clone(), 0)
                    .unwrap(),
            },
        };

        let body2 = build_chunk_body(dims, 7);
        let parsed_records2 = parse_chunk_body(&body2, dims, row_prefix.as_slice()).unwrap();
        let received2 = parsed_records2.len() as u64;
        let chunk2 = IngestChunk {
            task: task.clone(),
            index: index_entry,
            writer_id: 2,
            chunk_id: 1,
            parsed_records: parsed_records2,
            received_records: received2,
            inflight_guard: VectorLoadInflightBytesGuard {
                guard: inflight
                    .try_reserve(task.inflight_bytes.clone(), 0)
                    .unwrap(),
            },
        };

        let worker_limiter = WorkerLimiter::new(
            1.0,
            1.0,
            1.0,
            Duration::from_secs(u64::MAX),
            i64::MAX as u64,
            crate::worker_limiter::WorkerType::Coprocessor,
        );

        let (r1, r2) = tokio::join!(
            ingest_one_chunk(&chunk1, &worker_limiter, 4),
            ingest_one_chunk(&chunk2, &worker_limiter, 4),
        );
        r1.unwrap();
        r2.unwrap();

        let w1 = task.ensure_writer(1);
        let p1 = w1.progress.lock().unwrap().clone();
        assert_eq!(p1.ingested_chunk_id, 1);
        assert_eq!(p1.inserted_records, received1);

        let w2 = task.ensure_writer(2);
        let p2 = w2.progress.lock().unwrap().clone();
        assert_eq!(p2.ingested_chunk_id, 1);
        assert_eq!(p2.inserted_records, received2);
    }

    #[tokio::test]
    async fn test_flush_wait_returns_on_cancel() {
        test_util::init_log_for_test();

        let dims = 2;
        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        let writer_id = 42;
        let writer = task.ensure_writer(writer_id);
        {
            let mut progress = writer.progress.lock().unwrap();
            progress.received_chunk_id = 10;
            progress.ingested_chunk_id = 0;
        }

        let cancel_task = task.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancel_task.set_canceled("test cancel".to_string());
        });

        let (status, resp) = tokio::time::timeout(
            Duration::from_secs(1),
            wait_for_writer_ingested(&task, writer_id, &writer, 10, None),
        )
        .await
        .unwrap();
        assert_eq!(status, StatusCode::OK);
        assert!(resp.canceled);
        assert_eq!(resp.error, "test cancel");
    }

    #[tokio::test]
    async fn test_wait_for_task_fixups_returns_converged_when_no_pending_fixups() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );
        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        task.attach_index_entry(Arc::new(ActiveIndex {
            kv_store,
            index: index.clone(),
        }));

        let timed_out = wait_for_task_fixups(&task, Some(20)).await.unwrap();
        assert!(!timed_out);
    }

    #[tokio::test]
    async fn test_wait_for_task_fixups_timeout_reports_not_converged() {
        test_util::init_log_for_test();

        let dims = 2;
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );
        // Keep zero workers so queued fixups cannot be drained during this test.
        let options = new_test_index_options(0);
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            options,
            1,
        )
        .await
        .unwrap();

        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            123,
        ));
        task.attach_index_entry(Arc::new(ActiveIndex {
            kv_store,
            index: index.clone(),
        }));

        index.add_split(1, 2, false).await;

        let timed_out = wait_for_task_fixups(&task, Some(1)).await.unwrap();
        assert!(timed_out);
    }

    struct BeginTxnErrorClient;

    #[async_trait::async_trait]
    impl spfresh::kv_txn_client::KvTxnClientTrait for BeginTxnErrorClient {
        async fn current_timestamp(&self) -> spfresh::store_error::Result<tikv_client::Timestamp> {
            Ok(tikv_client::Timestamp::from_version(1))
        }

        async fn begin_txn(
            &self,
        ) -> spfresh::store_error::Result<Box<dyn spfresh::kv_txn_client::KvClientTxnTrait + Send>>
        {
            Err(spfresh::store_error::Error::Other(Box::new(
                std::io::Error::other("begin_txn failed for test"),
            )))
        }

        async fn begin_snapshot(
            &self,
            _timestamp: tikv_client::Timestamp,
        ) -> spfresh::store_error::Result<Box<dyn spfresh::kv_txn_client::KvClientTxnTrait + Send>>
        {
            Err(spfresh::store_error::Error::Other(Box::new(
                std::io::Error::other("begin_snapshot failed for test"),
            )))
        }

        async fn unsafe_destroy_range(
            &self,
            _start_key: tikv_client::Key,
            _end_key: tikv_client::Key,
        ) -> spfresh::store_error::Result<()> {
            Err(spfresh::store_error::Error::Other(Box::new(
                std::io::Error::other("unsafe_destroy_range failed for test"),
            )))
        }
    }

    async fn new_test_active_index(
        dims: usize,
        base_snapshot_ts: u64,
    ) -> (Arc<ActiveIndex>, Arc<VectorTask>) {
        let client = spfresh::kv_client_mock::MockKvTxnClient::new();
        let kv_store = Arc::new(
            spfresh::kvstore::KvStore::new(Box::new(client), 1, 1, 1, dims)
                .await
                .unwrap(),
        );
        let index = spfresh::index::Index::new(
            kv_store.clone(),
            dims,
            spfresh::DistanceMetric::L2Squared,
            42,
            new_test_index_options(0),
            1,
        )
        .await
        .unwrap();
        let index_entry = Arc::new(ActiveIndex { kv_store, index });
        let task = Arc::new(VectorTask::new(
            "t1".to_string(),
            IndexId {
                keyspace_id: 1,
                table_id: 1,
                index_id: 1,
            },
            new_task_config(dims),
            base_snapshot_ts,
        ));
        (index_entry, task)
    }

    fn new_test_task(
        task_id: &str,
        index: IndexId,
        dims: usize,
        base_snapshot_ts: u64,
    ) -> Arc<VectorTask> {
        Arc::new(VectorTask::new(
            task_id.to_string(),
            index,
            new_task_config(dims),
            base_snapshot_ts,
        ))
    }

    #[tokio::test]
    async fn test_attach_index_entry_for_task_persists_building_state() {
        let (index_entry, task) = new_test_active_index(2, 123).await;
        let dir = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(CheckpointDir::new(
            dir.path().to_owned(),
            CHECKPOINT_PREFIX,
            CHECKPOINT_FILE_SUFFIX,
            CHECKPOINT_TMP_FILE_SUFFIX,
        ));
        let checkpoint_writer = CheckpointWriter::new(Some(storage));

        attach_index_entry_for_task(&task, index_entry.clone(), &checkpoint_writer)
            .await
            .unwrap();

        let read_ts = tikv_client::Timestamp::from_version(10_000);
        assert!(task.get_index_entry().is_some());
        assert_eq!(
            index_entry
                .kv_store
                .get_index_state_at(read_ts.clone())
                .await
                .unwrap(),
            Some(spfresh::txn::IndexState::Building)
        );
        assert_eq!(
            index_entry
                .kv_store
                .get_applied_base_ts_at(read_ts)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn test_finalize_after_barrier_writes_ready_state_and_applied_base_ts() {
        let (index_entry, task) = new_test_active_index(2, 123).await;
        let dir = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(CheckpointDir::new(
            dir.path().to_owned(),
            CHECKPOINT_PREFIX,
            CHECKPOINT_FILE_SUFFIX,
            CHECKPOINT_TMP_FILE_SUFFIX,
        ));
        let checkpoint_writer = CheckpointWriter::new(Some(storage));
        task.attach_index_entry(index_entry.clone());
        task.set_finalizing().unwrap();

        finish_finalize_after_barrier(&task, &checkpoint_writer)
            .await
            .unwrap();

        let read_ts = tikv_client::Timestamp::from_version(10_000);
        assert_eq!(
            index_entry
                .kv_store
                .get_applied_base_ts_at(read_ts.clone())
                .await
                .unwrap(),
            Some(spfresh::txn::AppliedBaseTs(123))
        );
        assert_eq!(
            index_entry
                .kv_store
                .get_index_state_at(read_ts.clone())
                .await
                .unwrap(),
            Some(spfresh::txn::IndexState::Ready)
        );
        assert_eq!(task.status(), TaskStatus::Finished);
    }

    #[test]
    fn test_lifecycle_recovery_entries_only_include_finished_tasks() {
        let tasks = DashMap::default();
        let finished = new_test_task(
            "finished",
            IndexId {
                keyspace_id: 1,
                table_id: 2,
                index_id: 3,
            },
            2,
            123,
        );
        finished.set_finished();
        tasks.insert("finished".to_string(), finished);

        let running = new_test_task(
            "running",
            IndexId {
                keyspace_id: 1,
                table_id: 2,
                index_id: 4,
            },
            2,
            124,
        );
        tasks.insert("running".to_string(), running);

        let errored = new_test_task(
            "errored",
            IndexId {
                keyspace_id: 1,
                table_id: 2,
                index_id: 5,
            },
            2,
            125,
        );
        errored.set_error("boom".to_string());
        tasks.insert("errored".to_string(), errored);

        assert_eq!(
            collect_finished_task_lifecycle_registrations(&tasks),
            vec![LifecycleRegistration {
                key: IndexKey {
                    keyspace_id: 1,
                    table_id: 2,
                    index_id: 3,
                },
                base_snapshot_ts: 123,
            }]
        );
    }

    #[tokio::test]
    async fn test_finalize_lifecycle_registration_after_barrier_success() {
        let (index_entry, task) = new_test_active_index(2, 123).await;
        let dir = tempfile::TempDir::new().unwrap();
        let storage = Arc::new(CheckpointDir::new(
            dir.path().to_owned(),
            CHECKPOINT_PREFIX,
            CHECKPOINT_FILE_SUFFIX,
            CHECKPOINT_TMP_FILE_SUFFIX,
        ));
        let checkpoint_writer = CheckpointWriter::new(Some(storage));
        let lifecycle_manager = SpfreshIncrementalLifecycleManager::new();
        task.attach_index_entry(index_entry);
        task.set_finalizing().unwrap();

        finish_finalize_with_lifecycle_registration(&task, &checkpoint_writer, &lifecycle_manager)
            .await
            .unwrap();

        assert_eq!(
            lifecycle_manager.registrations_snapshot(),
            vec![LifecycleRegistration {
                key: IndexKey {
                    keyspace_id: 1,
                    table_id: 1,
                    index_id: 1,
                },
                base_snapshot_ts: 123,
            }]
        );
    }

    #[tokio::test]
    async fn test_finalize_after_barrier_failure_does_not_mark_task_finished() {
        let (index_entry, task) = new_test_active_index(2, 123).await;
        let checkpoint_writer = CheckpointWriter::new(None);

        let failing_store = Arc::new(
            spfresh::kvstore::KvStore::open_existing(Box::new(BeginTxnErrorClient), 1, 1, 1, 2)
                .unwrap(),
        );
        let failing_index_entry = Arc::new(ActiveIndex {
            kv_store: failing_store,
            index: index_entry.index.clone(),
        });
        task.attach_index_entry(failing_index_entry);
        task.set_finalizing().unwrap();

        let err = finish_finalize_after_barrier(&task, &checkpoint_writer)
            .await
            .unwrap_err();
        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(task.status(), TaskStatus::Finalizing);
    }

    #[test]
    fn test_recover_checkpoint_resets_finalizing_to_running() {
        let dir = tempfile::TempDir::new().unwrap();
        let storage = CheckpointDir::new(
            dir.path().to_owned(),
            CHECKPOINT_PREFIX,
            CHECKPOINT_FILE_SUFFIX,
            CHECKPOINT_TMP_FILE_SUFFIX,
        );
        let checkpoint = TaskCheckpoint {
            task_id: "t1".to_string(),
            status: TaskStatus::Finalizing,
            index: IndexId {
                keyspace_id: 2,
                table_id: 3,
                index_id: 4,
            },
            config: new_task_config(2),
            writers: vec![WriterCheckpoint {
                writer_id: 7,
                ingested_chunk_id: 11,
                inserted_records: 22,
            }],
            updated_at_ms: 12345,
            canceled_at_ms: None,
            error: String::new(),
            base_snapshot_ts: 789,
        };
        let path = storage.file_path(&checkpoint.task_id);
        fs::write(path, serde_json::to_string(&checkpoint).unwrap()).unwrap();

        let tasks = DashMap::default();
        load_tasks_from_checkpoints(&tasks, &storage);

        let task = tasks.get("t1").unwrap().value().clone();
        assert_eq!(task.status(), TaskStatus::Running);
        assert_eq!(task.updated_at_ms.load(Ordering::Acquire), 12345);
        assert_eq!(task.base_snapshot_ts, 789);
        let writer = task.writers.get(&7).unwrap().value().clone();
        let progress = writer.progress.lock().unwrap().clone();
        assert_eq!(progress.ingested_chunk_id, 11);
        assert_eq!(progress.received_chunk_id, 11);
        assert_eq!(progress.inserted_records, 22);
    }
}
