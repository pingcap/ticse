// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};

use rfenginepb::{RaftEntryRecord, RaftEntrySegmentDataFile};
use slog_global::info;
use tikv_util::time::Instant;

/// Decoded entries and exclusive ownership of their data-file trace.
pub(super) struct ReplayBatch {
    pub entries: Vec<RaftEntryRecord>,
    pub trace: SegmentObjectTrace,
}

/// Traces an object's lifetime through dispatch. Each data file retains its
/// segment; dropping a completed segment advances the progress counter.
pub(super) struct SegmentObjectTrace {
    span_id: u64,
    segment_id: u64,
    file_id: Option<u64>,
    parent: Option<Arc<SegmentObjectTrace>>,
    start: Instant,
    dispatch_start: OnceLock<Instant>,
    completed: bool,
    remaining_files: AtomicUsize,
    progress: Option<Arc<AtomicU64>>,
}

impl SegmentObjectTrace {
    /// Starts the metadata download for a new segment attempt.
    pub fn segment(
        cluster_id: u64,
        keyspace_id: u32,
        segment_id: u64,
        key: &str,
        progress: Arc<AtomicU64>,
    ) -> Self {
        let span_id = rand::random::<u64>();
        info!("committed-log segment download started";
            "span_id" => format_args!("s{span_id:016x}"),
            "cluster_id" => cluster_id,
            "keyspace_id" => keyspace_id,
            "segment_id" => segment_id,
            "object_key" => key);
        Self {
            span_id,
            segment_id,
            file_id: None,
            parent: None,
            start: Instant::now(),
            dispatch_start: OnceLock::new(),
            completed: false,
            // Metadata must be validated before an empty segment can complete.
            remaining_files: AtomicUsize::new(usize::MAX),
            progress: Some(progress),
        }
    }

    /// Shares the segment across its selected files, including pending reads.
    pub fn track_files(self, count: usize) -> Arc<Self> {
        self.remaining_files.store(count, Ordering::Relaxed);
        if count == 0 {
            self.start_dispatch();
        }
        Arc::new(self)
    }

    /// Starts a data-file download in the segment's span namespace.
    pub fn data_file(parent: Arc<Self>, file: &RaftEntrySegmentDataFile, key: &str) -> Self {
        info!("committed-log data file download started";
            "span_id" => format_args!("s{:016x}", parent.span_id),
            "segment_id" => parent.segment_id,
            "data_file_id" => file.id,
            "data_file" => ?file,
            "object_key" => key);
        Self {
            span_id: parent.span_id,
            segment_id: parent.segment_id,
            file_id: Some(file.id),
            parent: Some(parent),
            start: Instant::now(),
            dispatch_start: OnceLock::new(),
            completed: false,
            remaining_files: AtomicUsize::new(0),
            progress: None,
        }
    }

    /// Records download completion before decoding or replay.
    pub fn download_finished(&self, bytes: usize) {
        info!("committed-log object download finished";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_id" => self.segment_id,
            "data_file_id" => self.file_id,
            "bytes" => bytes,
            "duration_seconds" => self.start.saturating_elapsed_secs());
    }

    /// Records the beginning of dispatch exactly once.
    pub fn start_dispatch(&self) {
        if let Some(parent) = &self.parent {
            parent.start_dispatch();
        }
        self.dispatch_start.get_or_init(|| {
            info!("committed-log dispatch started";
                "span_id" => format_args!("s{:016x}", self.span_id),
                "segment_id" => self.segment_id,
                "data_file_id" => self.file_id);
            Instant::now()
        });
    }

    /// Marks the data file as dispatched before releasing its trace.
    pub fn finish_dispatch(mut self) {
        self.completed = true;
    }
}

impl Drop for SegmentObjectTrace {
    fn drop(&mut self) {
        let completed = match &self.parent {
            Some(parent) => {
                if self.completed {
                    parent.remaining_files.fetch_sub(1, Ordering::Relaxed);
                }
                self.completed
            }
            None => self.remaining_files.load(Ordering::Relaxed) == 0,
        };
        info!("committed-log dispatch finished";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_id" => self.segment_id,
            "data_file_id" => self.file_id,
            "status" => if completed { "completed" } else { "aborted" },
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "dispatch_duration_seconds" => self.dispatch_start.get().map(Instant::saturating_elapsed_secs));
        if !completed {
            return;
        }
        if let Some(progress) = &self.progress {
            progress.fetch_add(1, Ordering::Relaxed);
        }
    }
}
