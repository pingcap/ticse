// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;

use crate::{
    dfs::FileType,
    metrics::{
        ENGINE_STARTUP_IO_INFLIGHT, ENGINE_STARTUP_LAST_IO_TIMESTAMP, ENGINE_STARTUP_READ_BYTES,
        ENGINE_STARTUP_READ_DURATION, ENGINE_STARTUP_READ_OPERATIONS, ENGINE_STARTUP_STAGE_ACTIVE,
        ENGINE_STARTUP_STAGE_DURATION,
    },
    table::{self, file::File},
};

const RESULT_SUCCESS: &str = "success";
const RESULT_ERROR: &str = "error";
const RESULT_CANCELLED: &str = "cancelled";
const OUTCOME_CANCELLED: u8 = 0;
const OUTCOME_SUCCESS: u8 = 1;
const OUTCOME_ERROR: u8 = 2;

#[cfg(test)]
static STARTUP_METRICS_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) fn lock_startup_metrics_for_test() -> std::sync::MutexGuard<'static, ()> {
    STARTUP_METRICS_TEST_LOCK
        .lock()
        .unwrap_or_else(|err| err.into_inner())
}

/// Fixed startup activities exported by kvengine.
pub(crate) mod activity {
    pub const TABLE_OPEN: &str = "table_open";
    pub const FILE_DOWNLOAD: &str = "file_download";
    pub const TXN_CHUNK_OPEN: &str = "txn_chunk_open";
    pub const TXN_CHUNK_DOWNLOAD: &str = "txn_chunk_download";
}

/// Fixed startup I/O sources exported by kvengine.
pub(crate) mod source {
    pub const LOCAL: &str = "local";
    pub const DFS: &str = "dfs";
}

/// Fixed startup stages exported by kvengine.
pub(crate) mod stage {
    pub const TXN_CHUNK_SCAN: &str = "txn_chunk_scan";
    pub const METADATA_REPLAY: &str = "metadata_replay";
    pub const SHARD_RECOVERY: &str = "shard_recovery";
    pub const RAFT_LOG_REPLAY: &str = "raft_log_replay";
}

fn unix_timestamp_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

fn file_type_label(file_type: FileType) -> &'static str {
    match file_type {
        FileType::Sst => "sst",
        FileType::TxnChunk => "txn_chunk",
        FileType::Schema => "schema",
        FileType::Columnar => "columnar",
        FileType::Blob => "blob",
        FileType::VectorIndex => "vector_index",
        FileType::FtsPackedFile => "fts_packed",
        FileType::FtsDedicatedFile => "fts_dedicated",
        FileType::EncryptionDict => "encryption_dict",
    }
}

/// Records one logical startup read operation.
///
/// A local operation aggregates all preads made while opening one table file.
/// A DFS operation aggregates the object reads needed to materialize/open one
/// file. Bytes are the actual payload returned to kvengine; duration is the sum
/// of storage service time and excludes parsing, local writes, and table
/// installation.
pub(crate) struct StartupReadOperation {
    activity: &'static str,
    source: &'static str,
    file_type: &'static str,
    started: AtomicBool,
    outcome: AtomicU8,
    published: AtomicBool,
    bytes: AtomicU64,
    service_time_nanos: AtomicU64,
}

impl StartupReadOperation {
    pub(crate) fn new(activity: &'static str, source: &'static str, file_type: FileType) -> Self {
        Self {
            activity,
            source,
            file_type: file_type_label(file_type),
            started: AtomicBool::new(false),
            outcome: AtomicU8::new(OUTCOME_CANCELLED),
            published: AtomicBool::new(false),
            bytes: AtomicU64::new(0),
            service_time_nanos: AtomicU64::new(0),
        }
    }

    pub(crate) fn begin(&self) {
        if !self.started.swap(true, Ordering::Relaxed) {
            ENGINE_STARTUP_IO_INFLIGHT
                .with_label_values(&[self.activity, self.source, self.file_type])
                .inc();
        }
    }

    fn add_service_time(&self, duration: Duration) {
        let nanos = duration.as_nanos().min(u64::MAX as u128) as u64;
        let _ =
            self.service_time_nanos
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                    Some(current.saturating_add(nanos))
                });
    }

    fn add_bytes(&self, bytes: u64) {
        let _ = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(bytes))
            });
    }

    fn record<T>(&self, started_at: Instant, result: &table::Result<T>, bytes: u64) {
        self.add_service_time(started_at.elapsed());
        if result.is_ok() {
            self.add_bytes(bytes);
        } else {
            self.outcome.store(OUTCOME_ERROR, Ordering::Relaxed);
        }
    }

    pub(crate) fn read(&self, file: &dyn File, offset: u64, length: usize) -> table::Result<Bytes> {
        self.begin();
        let started_at = Instant::now();
        let result = file.read(offset, length);
        let bytes = result.as_ref().map_or(0, |data| data.len() as u64);
        self.record(started_at, &result, bytes);
        result
    }

    pub(crate) fn read_table_meta(
        &self,
        file: &dyn File,
        offset: u64,
        length: usize,
    ) -> table::Result<Bytes> {
        self.begin();
        let started_at = Instant::now();
        let result = file.read_table_meta(offset, length);
        let bytes = result.as_ref().map_or(0, |data| data.len() as u64);
        self.record(started_at, &result, bytes);
        result
    }

    pub(crate) fn read_footer(&self, file: &dyn File, length: usize) -> table::Result<Bytes> {
        self.begin();
        let started_at = Instant::now();
        let result = file.read_footer(length);
        let bytes = result.as_ref().map_or(0, |data| data.len() as u64);
        self.record(started_at, &result, bytes);
        result
    }

    pub(crate) fn record_download<T, E>(
        &self,
        started_at: Instant,
        result: &Result<T, E>,
        bytes: u64,
    ) {
        self.begin();
        self.add_service_time(started_at.elapsed());
        if result.is_ok() {
            self.add_bytes(bytes);
        } else {
            self.outcome.store(OUTCOME_ERROR, Ordering::Relaxed);
        }
    }

    pub(crate) fn finish<T, E>(&self, result: &Result<T, E>) {
        if result.is_err() {
            self.outcome.store(OUTCOME_ERROR, Ordering::Relaxed);
        } else {
            let _ = self.outcome.compare_exchange(
                OUTCOME_CANCELLED,
                OUTCOME_SUCCESS,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
    }

    fn complete(&self) {
        if !self.started.load(Ordering::Relaxed) || self.published.swap(true, Ordering::Relaxed) {
            return;
        }
        let result = match self.outcome.load(Ordering::Relaxed) {
            OUTCOME_SUCCESS => RESULT_SUCCESS,
            OUTCOME_ERROR => RESULT_ERROR,
            _ => RESULT_CANCELLED,
        };
        let labels = [self.activity, self.source, self.file_type, result];
        ENGINE_STARTUP_READ_OPERATIONS
            .with_label_values(&labels)
            .inc();
        ENGINE_STARTUP_READ_BYTES
            .with_label_values(&labels)
            .inc_by(self.bytes.load(Ordering::Relaxed));
        ENGINE_STARTUP_READ_DURATION
            .with_label_values(&labels)
            .inc_by(
                Duration::from_nanos(self.service_time_nanos.load(Ordering::Relaxed)).as_secs_f64(),
            );
        ENGINE_STARTUP_IO_INFLIGHT
            .with_label_values(&[self.activity, self.source, self.file_type])
            .dec();
        ENGINE_STARTUP_LAST_IO_TIMESTAMP.set(unix_timestamp_secs());
    }
}

impl Drop for StartupReadOperation {
    fn drop(&mut self) {
        self.complete();
    }
}

/// RAII observation for a fixed, low-cardinality startup stage.
pub(crate) struct StartupStageGuard {
    stage: &'static str,
    started_at: Instant,
    result: Option<&'static str>,
}

impl StartupStageGuard {
    pub(crate) fn new(stage: &'static str) -> Self {
        ENGINE_STARTUP_STAGE_ACTIVE
            .with_label_values(&[stage])
            .inc();
        Self {
            stage,
            started_at: Instant::now(),
            result: None,
        }
    }

    pub(crate) fn finish<T, E>(&mut self, result: &Result<T, E>) {
        self.result = Some(if result.is_ok() {
            RESULT_SUCCESS
        } else {
            RESULT_ERROR
        });
    }
}

impl Drop for StartupStageGuard {
    fn drop(&mut self) {
        ENGINE_STARTUP_STAGE_DURATION
            .with_label_values(&[self.stage, self.result.unwrap_or(RESULT_CANCELLED)])
            .observe(self.started_at.elapsed().as_secs_f64());
        ENGINE_STARTUP_STAGE_ACTIVE
            .with_label_values(&[self.stage])
            .dec();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::file::InMemFile;

    #[test]
    fn test_startup_read_operation_counts_actual_bytes() {
        let _guard = lock_startup_metrics_for_test();
        let file = InMemFile::new(1, Bytes::from_static(b"0123456789"));
        let operations_before = ENGINE_STARTUP_READ_OPERATIONS
            .with_label_values(&[activity::TABLE_OPEN, source::LOCAL, "sst", RESULT_SUCCESS])
            .get();
        let before = ENGINE_STARTUP_READ_BYTES
            .with_label_values(&[activity::TABLE_OPEN, source::LOCAL, "sst", RESULT_SUCCESS])
            .get();
        {
            let operation =
                StartupReadOperation::new(activity::TABLE_OPEN, source::LOCAL, FileType::Sst);
            let result = operation.read(&file, 2, 4);
            operation.finish(&result);
            assert_eq!(&result.unwrap()[..], b"2345");
        }
        let after = ENGINE_STARTUP_READ_BYTES
            .with_label_values(&[activity::TABLE_OPEN, source::LOCAL, "sst", RESULT_SUCCESS])
            .get();
        assert_eq!(after - before, 4);
        assert_eq!(
            ENGINE_STARTUP_READ_OPERATIONS
                .with_label_values(&[activity::TABLE_OPEN, source::LOCAL, "sst", RESULT_SUCCESS,])
                .get()
                - operations_before,
            1
        );
    }

    #[test]
    fn test_startup_read_operation_records_download_error_and_releases_inflight() {
        let _guard = lock_startup_metrics_for_test();
        let labels = [activity::FILE_DOWNLOAD, source::DFS, "blob", RESULT_ERROR];
        let operations_before = ENGINE_STARTUP_READ_OPERATIONS
            .with_label_values(&labels)
            .get();
        let bytes_before = ENGINE_STARTUP_READ_BYTES.with_label_values(&labels).get();
        let inflight = ENGINE_STARTUP_IO_INFLIGHT.with_label_values(&[
            activity::FILE_DOWNLOAD,
            source::DFS,
            "blob",
        ]);
        {
            let operation =
                StartupReadOperation::new(activity::FILE_DOWNLOAD, source::DFS, FileType::Blob);
            let result: Result<(), ()> = Err(());
            operation.record_download(Instant::now(), &result, 0);
            operation.finish(&result);
            assert_eq!(inflight.get(), 1);
        }
        assert_eq!(inflight.get(), 0);
        assert_eq!(
            ENGINE_STARTUP_READ_OPERATIONS
                .with_label_values(&labels)
                .get()
                - operations_before,
            1
        );
        assert_eq!(
            ENGINE_STARTUP_READ_BYTES.with_label_values(&labels).get() - bytes_before,
            0
        );
        assert!(ENGINE_STARTUP_LAST_IO_TIMESTAMP.get() > 0.0);
    }

    #[test]
    fn test_startup_read_operation_records_cancellation_on_drop() {
        let _guard = lock_startup_metrics_for_test();
        let labels = [
            activity::TXN_CHUNK_DOWNLOAD,
            source::DFS,
            "txn_chunk",
            RESULT_CANCELLED,
        ];
        let operations_before = ENGINE_STARTUP_READ_OPERATIONS
            .with_label_values(&labels)
            .get();
        {
            let operation = StartupReadOperation::new(
                activity::TXN_CHUNK_DOWNLOAD,
                source::DFS,
                FileType::TxnChunk,
            );
            operation.begin();
        }
        assert_eq!(
            ENGINE_STARTUP_READ_OPERATIONS
                .with_label_values(&labels)
                .get()
                - operations_before,
            1
        );
        assert_eq!(
            ENGINE_STARTUP_IO_INFLIGHT
                .with_label_values(&[activity::TXN_CHUNK_DOWNLOAD, source::DFS, "txn_chunk",])
                .get(),
            0
        );
    }
}
