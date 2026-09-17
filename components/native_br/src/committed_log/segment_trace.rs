// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use rfenginepb::{RaftEntryRecord, RaftEntrySegmentDataFile};
use slog_global::info;
use tikv_util::time::Instant;

/// Archive-order replay input with explicit segment boundaries.
pub(super) enum ReplayInput {
    SegmentStart(SegmentObjectTrace),
    Entries(ReplayBatch),
    SegmentEnd,
}

/// Decoded entries and exclusive ownership of their data-file trace.
pub(super) struct ReplayBatch {
    pub entries: Vec<RaftEntryRecord>,
    pub trace: SegmentObjectTrace,
}

/// Immutable identity copied into data-file downloads, never state.
#[derive(Clone, Copy)]
pub(super) struct SegmentIdentity {
    span_id: u64,
    segment_id: u64,
}

/// An exclusively owned trace for an archive segment or one of its data files.
/// Ownership moves linearly from download through replay completion.
pub(super) struct SegmentObjectTrace {
    pub segment: SegmentIdentity,
    file_id: Option<u64>,
    start: Instant,
    replay_start: Option<Instant>,
    completed: bool,
}

impl SegmentObjectTrace {
    /// Starts the metadata download for a new segment attempt.
    pub fn segment(cluster_id: u64, keyspace_id: u32, segment_id: u64, key: &str) -> Self {
        let span_id = rand::random::<u64>();
        info!("committed-log segment download started";
            "span_id" => format_args!("s{span_id:016x}"),
            "cluster_id" => cluster_id,
            "keyspace_id" => keyspace_id,
            "segment_id" => segment_id,
            "object_key" => key);
        Self {
            segment: SegmentIdentity {
                span_id,
                segment_id,
            },
            file_id: None,
            start: Instant::now(),
            replay_start: None,
            completed: false,
        }
    }

    /// Starts a data-file download in the segment's span namespace.
    pub fn data_file(segment: SegmentIdentity, file: &RaftEntrySegmentDataFile, key: &str) -> Self {
        info!("committed-log data file download started";
            "span_id" => format_args!("s{:016x}", segment.span_id),
            "segment_id" => segment.segment_id,
            "data_file_id" => file.id,
            "data_file" => ?file,
            "object_key" => key);
        Self {
            segment,
            file_id: Some(file.id),
            start: Instant::now(),
            replay_start: None,
            completed: false,
        }
    }

    /// Records download completion before decoding or replay.
    pub fn download_finished(&self, bytes: usize) {
        info!("committed-log object download finished";
            "span_id" => format_args!("s{:016x}", self.segment.span_id),
            "segment_id" => self.segment.segment_id,
            "data_file_id" => self.file_id,
            "bytes" => bytes,
            "duration_seconds" => self.start.saturating_elapsed_secs());
    }

    /// Records the beginning of replay exactly once.
    pub fn start_replay(&mut self) {
        if self.replay_start.is_some() {
            return;
        }
        self.replay_start = Some(Instant::now());
        info!("committed-log replay started";
            "span_id" => format_args!("s{:016x}", self.segment.span_id),
            "segment_id" => self.segment.segment_id,
            "data_file_id" => self.file_id);
    }

    /// Completes this object's replay lifecycle.
    pub fn finish(mut self) {
        // Empty or entirely filtered objects have a completed no-op replay.
        self.start_replay();
        self.completed = true;
    }
}

impl Drop for SegmentObjectTrace {
    fn drop(&mut self) {
        info!("committed-log replay finished";
            "span_id" => format_args!("s{:016x}", self.segment.span_id),
            "segment_id" => self.segment.segment_id,
            "data_file_id" => self.file_id,
            "status" => if self.completed { "completed" } else { "aborted" },
            "duration_seconds" => self.start.saturating_elapsed_secs(),
            "replay_duration_seconds" => self.replay_start.as_ref().map(Instant::saturating_elapsed_secs));
    }
}
