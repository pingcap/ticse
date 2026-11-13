// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use rfenginepb::RaftLogSegmentBlockRef;
use slog_global::info;
use tikv_util::time::Instant;

use crate::{
    metrics::NATIVE_BR_RAFT_LOG_BACKUP_READ_BYTES, restore_keyspace::ReportRestoreStepTrait,
};

/// Traces an object's lifetime. Releasing a segment's last reference advances
/// the reporter's progress; replay errors are handled by the caller.
pub(super) struct SegmentObjectTrace {
    span_id: u64,
    segment_meta_id: u64,
    segment_id: Option<u64>,
    start: Instant,
    reporter: Option<Arc<dyn ReportRestoreStepTrait>>,
}

impl SegmentObjectTrace {
    /// Starts the metadata download for a new segment attempt.
    pub fn segment_meta(
        cluster_id: u64,
        segment_meta_id: u64,
        reporter: Arc<dyn ReportRestoreStepTrait>,
    ) -> Self {
        let span_id = rand::random::<u64>();
        info!("raft-log backup segment download started";
            "span_id" => format_args!("s{span_id:016x}"),
            "cluster_id" => cluster_id,
            "segment_meta_id" => segment_meta_id);
        Self {
            span_id,
            segment_meta_id,
            segment_id: None,
            start: Instant::now(),
            reporter: Some(reporter),
        }
    }

    /// Starts a data-file download in the segment's span namespace.
    pub fn segment_block(segment: &Self, segment_id: u64, block: &RaftLogSegmentBlockRef) -> Self {
        info!("raft-log backup segment block download started";
            "span_id" => format_args!("s{:016x}", segment.span_id),
            "segment_meta_id" => segment.segment_meta_id,
            "segment_id" => segment_id,
            "block" => ?block);
        Self {
            span_id: segment.span_id,
            segment_meta_id: segment.segment_meta_id,
            segment_id: Some(segment_id),
            start: Instant::now(),
            reporter: None,
        }
    }

    /// Records a metadata-object read or a compressed data-block range read.
    pub fn download_finished(&self, bytes: usize) {
        let kind = if self.segment_id.is_some() {
            "data_block"
        } else {
            "metadata"
        };
        NATIVE_BR_RAFT_LOG_BACKUP_READ_BYTES
            .with_label_values(&[kind])
            .observe(bytes as f64);
        info!("raft-log backup object download finished";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_meta_id" => self.segment_meta_id,
            "segment_id" => self.segment_id,
            "bytes" => bytes,
            "duration_seconds" => self.start.saturating_elapsed_secs());
    }
}

impl Drop for SegmentObjectTrace {
    fn drop(&mut self) {
        info!("raft-log backup object released";
            "span_id" => format_args!("s{:016x}", self.span_id),
            "segment_meta_id" => self.segment_meta_id,
            "segment_id" => self.segment_id,
            "duration_seconds" => self.start.saturating_elapsed_secs());
        if let Some(reporter) = &self.reporter {
            reporter.finish_replay_segment_meta();
        }
    }
}
