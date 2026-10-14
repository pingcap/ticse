// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use rfenginepb::RaftEntrySegmentDataFile;
use rfstore::store::raft_group_backup::format::RaftEntrySegmentBlock;
use slog_global::info;
use tikv_util::time::Instant;

use crate::restore_keyspace::ReportRestoreStepTrait;

/// Compressed blocks from one downloaded data file.
pub(super) struct ReplayBatch {
    pub blocks: Vec<RaftEntrySegmentBlock>,
    pub trace: SegmentObjectTrace,
    pub segment_trace: Arc<SegmentObjectTrace>,
}

/// Traces an object's lifetime. Releasing a segment's last reference advances
/// the reporter's progress; replay errors are handled by the caller.
pub(super) struct SegmentObjectTrace {
    span_id: u64,
    segment_id: u64,
    file_id: Option<u64>,
    start: Instant,
    reporter: Option<Arc<dyn ReportRestoreStepTrait>>,
}

impl SegmentObjectTrace {
    /// Starts the metadata download for a new segment attempt.
    pub fn segment(
        cluster_id: u64,
        keyspace_id: u32,
        segment_id: u64,
        key: &str,
        reporter: Arc<dyn ReportRestoreStepTrait>,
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
            start: Instant::now(),
            reporter: Some(reporter),
        }
    }

    /// Starts a data-file download in the segment's span namespace.
    pub fn data_file(segment: &Self, file: &RaftEntrySegmentDataFile, key: &str) -> Self {
        info!("committed-log data file download started";
            "span_id" => format_args!("s{:016x}", segment.span_id),
            "segment_id" => segment.segment_id,
            "data_file_id" => file.id,
            "data_file" => ?file,
            "object_key" => key);
        Self {
            span_id: segment.span_id,
            segment_id: segment.segment_id,
            file_id: Some(file.id),
            start: Instant::now(),
            reporter: None,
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
}

impl Drop for SegmentObjectTrace {
    fn drop(&mut self) {
        info!("committed-log object released";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_id" => self.segment_id,
            "data_file_id" => self.file_id,
            "duration_seconds" => self.start.saturating_elapsed_secs());
        if let Some(reporter) = &self.reporter {
            reporter.finish_replay_segment();
        }
    }
}
