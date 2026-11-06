// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use rfenginepb::RaftEntrySegmentRegionBlock;
use slog_global::info;
use tikv_util::time::Instant;

use crate::{
    metrics::NATIVE_BR_RAFT_GROUP_BACKUP_READ_BYTES, restore_keyspace::ReportRestoreStepTrait,
};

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
        segment_id: u64,
        reporter: Arc<dyn ReportRestoreStepTrait>,
    ) -> Self {
        let span_id = rand::random::<u64>();
        info!("raft-group backup segment download started";
            "span_id" => format_args!("s{span_id:016x}"),
            "cluster_id" => cluster_id,
            "segment_id" => segment_id);
        Self {
            span_id,
            segment_id,
            file_id: None,
            start: Instant::now(),
            reporter: Some(reporter),
        }
    }

    /// Starts a data-file download in the segment's span namespace.
    pub fn data_file(segment: &Self, file_id: u64, block: &RaftEntrySegmentRegionBlock) -> Self {
        info!("raft-group backup data file download started";
            "span_id" => format_args!("s{:016x}", segment.span_id),
            "segment_id" => segment.segment_id,
            "data_file_id" => file_id,
            "block" => ?block);
        Self {
            span_id: segment.span_id,
            segment_id: segment.segment_id,
            file_id: Some(file_id),
            start: Instant::now(),
            reporter: None,
        }
    }

    /// Records a metadata-object read or a compressed data-block range read.
    pub fn download_finished(&self, bytes: usize) {
        let kind = if self.file_id.is_some() {
            "data_block"
        } else {
            "metadata"
        };
        NATIVE_BR_RAFT_GROUP_BACKUP_READ_BYTES
            .with_label_values(&[kind])
            .observe(bytes as f64);
        info!("raft-group backup object download finished";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_id" => self.segment_id,
            "data_file_id" => self.file_id,
            "bytes" => bytes,
            "duration_seconds" => self.start.saturating_elapsed_secs());
    }
}

impl Drop for SegmentObjectTrace {
    fn drop(&mut self) {
        info!("raft-group backup object released";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_id" => self.segment_id,
            "data_file_id" => self.file_id,
            "duration_seconds" => self.start.saturating_elapsed_secs());
        if let Some(reporter) = &self.reporter {
            reporter.finish_replay_segment();
        }
    }
}
