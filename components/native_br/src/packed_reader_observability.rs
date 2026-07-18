// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fmt::Debug,
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use bytes::Bytes;
use kvengine::{
    ENCRYPTION_KEY, ENCRYPTION_META_KEY, ShardMeta,
    dfs::{self, FileType},
};
use kvenginepb::ChangeSet;
use tikv_util::{info, time::Instant, warn};

pub(super) const SLOW_PACKED_SHARD_THRESHOLD: Duration = Duration::from_secs(10);
pub(super) const SLOW_PACKED_CONTENT_READ_THRESHOLD: Duration = Duration::from_secs(10);
pub(super) const MAX_SLOW_SHARD_LOGS: usize = 3;
pub(super) const MAX_SLOW_CONTENT_READ_LOGS: u64 = 3;
const MAX_LOG_TEXT_BYTES: usize = 2 << 10;

/// Aggregate work performed by one serial packed-backup range scan.
#[derive(Clone, Copy, Debug, Default)]
pub struct PackedScanStats {
    pub shards_scanned: usize,
    pub slow_shards: usize,
    pub rows: u64,
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub l0_candidates: usize,
    pub l0_retained: usize,
    pub ln_candidates: usize,
    pub ln_retained: usize,
    pub missing_sst_bounds: usize,
    pub sst_candidate_bytes_hint: u64,
    pub sst_retained_bytes_hint: u64,
    pub content_read_attempts: u64,
    pub content_reads: u64,
    pub content_read_failures: u64,
    pub slow_content_reads: u64,
    pub content_bytes: u64,
    pub content_read_duration: Duration,
    pub max_content_read_duration: Duration,
    pub first_row_latency: Option<Duration>,
    pub range_filter_duration: Duration,
    pub max_range_filter_duration: Duration,
    pub snapshot_load_duration: Duration,
    pub max_snapshot_load_duration: Duration,
    pub iterator_init_duration: Duration,
    pub max_iterator_init_duration: Duration,
    pub iterate_emit_duration: Duration,
    pub max_iterate_emit_duration: Duration,
    pub plaintext_shards: usize,
    pub legacy_shards: usize,
    pub cmek_shards: usize,
    pub mixed_encryption_shards: usize,
    pub plaintext_snapshot_load_duration: Duration,
    pub legacy_snapshot_load_duration: Duration,
    pub cmek_snapshot_load_duration: Duration,
    pub mixed_encryption_snapshot_load_duration: Duration,
}

/// Current operation inside one packed-backup shard scan.
///
/// Offline callers can use this to expose a bounded live stage without
/// logging every shard or object read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PackedScanStage {
    RangeFilter,
    LoadSnapshot,
    InitIterator,
    IterateEmit,
}

impl PackedScanStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RangeFilter => "range_filter",
            Self::LoadSnapshot => "load_snapshot",
            Self::InitIterator => "init_iterator",
            Self::IterateEmit => "iterate_emit",
        }
    }
}

/// Packed-export statistics derived from the existing unfiltered and
/// range-filtered change sets without adding generic kvengine observation
/// hooks, counters, or logs.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct PackedSstRangeHintStats {
    pub(super) l0_candidates: usize,
    pub(super) l0_retained: usize,
    pub(super) ln_candidates: usize,
    pub(super) ln_retained: usize,
    pub(super) missing_bounds: usize,
    pub(super) candidate_bytes_hint: u64,
    pub(super) retained_bytes_hint: u64,
}

impl PackedSstRangeHintStats {
    pub(super) fn from_change_sets(candidates: &ChangeSet, retained: &ChangeSet) -> Self {
        let mut stats = Self::default();
        stats.record_candidates(candidates);
        stats.record_retained(retained);
        stats
    }

    fn record_candidates(&mut self, change_set: &ChangeSet) {
        if change_set.has_snapshot() {
            let snapshot = change_set.get_snapshot();
            for file in snapshot.get_l0_creates() {
                self.l0_candidates += 1;
                self.missing_bounds +=
                    usize::from(file.get_smallest().is_empty() || file.get_biggest().is_empty());
                self.candidate_bytes_hint += u64::from(file.size);
            }
            for file in snapshot.get_table_creates() {
                self.ln_candidates += 1;
                self.missing_bounds +=
                    usize::from(file.get_smallest().is_empty() || file.get_biggest().is_empty());
                self.candidate_bytes_hint += u64::from(file.meta_offset);
            }
        }
        if change_set.has_parent() {
            self.record_candidates(change_set.get_parent());
        }
    }

    fn record_retained(&mut self, change_set: &ChangeSet) {
        if change_set.has_snapshot() {
            let snapshot = change_set.get_snapshot();
            self.l0_retained += snapshot.get_l0_creates().len();
            self.retained_bytes_hint += snapshot
                .get_l0_creates()
                .iter()
                .map(|file| u64::from(file.size))
                .sum::<u64>();
            self.ln_retained += snapshot.get_table_creates().len();
            self.retained_bytes_hint += snapshot
                .get_table_creates()
                .iter()
                .map(|file| u64::from(file.meta_offset))
                .sum::<u64>();
        }
        if change_set.has_parent() {
            self.record_retained(change_set.get_parent());
        }
    }

    pub(super) fn retained(self) -> usize {
        self.l0_retained + self.ln_retained
    }
}

impl PackedScanStats {
    pub(super) fn record_content_reads(
        &mut self,
        before: PackedContentReadStats,
        after: PackedContentReadStats,
    ) {
        let reads = after.since(before);
        self.content_read_attempts = reads.attempts;
        self.content_reads = reads.reads;
        self.content_read_failures = reads.failures;
        self.slow_content_reads = reads.slow_reads;
        self.content_bytes = reads.bytes;
        self.content_read_duration = reads.duration();
        self.max_content_read_duration = Duration::from_nanos(reads.max_duration_nanos);
    }

    fn add_range_hint_stats(&mut self, stats: PackedSstRangeHintStats) {
        self.l0_candidates += stats.l0_candidates;
        self.l0_retained += stats.l0_retained;
        self.ln_candidates += stats.ln_candidates;
        self.ln_retained += stats.ln_retained;
        self.missing_sst_bounds += stats.missing_bounds;
        self.sst_candidate_bytes_hint += stats.candidate_bytes_hint;
        self.sst_retained_bytes_hint += stats.retained_bytes_hint;
    }

    pub fn sst_candidates(self) -> usize {
        self.l0_candidates + self.ln_candidates
    }

    pub fn sst_retained(self) -> usize {
        self.l0_retained + self.ln_retained
    }

    pub fn sst_pruned(self) -> usize {
        self.sst_candidates() - self.sst_retained()
    }

    pub fn raw_kv_bytes(self) -> u64 {
        self.key_bytes + self.value_bytes
    }

    fn record_encryption_snapshot(&mut self, mode: PackedShardEncryptionMode, duration: Duration) {
        match mode {
            PackedShardEncryptionMode::Plaintext => {
                self.plaintext_shards += 1;
                self.plaintext_snapshot_load_duration += duration;
            }
            PackedShardEncryptionMode::Legacy => {
                self.legacy_shards += 1;
                self.legacy_snapshot_load_duration += duration;
            }
            PackedShardEncryptionMode::Cmek => {
                self.cmek_shards += 1;
                self.cmek_snapshot_load_duration += duration;
            }
            PackedShardEncryptionMode::Mixed => {
                self.mixed_encryption_shards += 1;
                self.mixed_encryption_snapshot_load_duration += duration;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record_shard_attempt(
        &mut self,
        range_hint_stats: PackedSstRangeHintStats,
        range_filter_duration: Duration,
        snapshot_load_duration: Duration,
        iterator_init_duration: Duration,
        iterate_emit_duration: Duration,
        shard_duration: Duration,
        rows: u64,
        key_bytes: u64,
        value_bytes: u64,
        encryption_mode: PackedShardEncryptionMode,
        completed: bool,
    ) {
        self.rows += rows;
        self.key_bytes += key_bytes;
        self.value_bytes += value_bytes;
        self.add_range_hint_stats(range_hint_stats);
        self.range_filter_duration += range_filter_duration;
        self.max_range_filter_duration = self.max_range_filter_duration.max(range_filter_duration);
        self.snapshot_load_duration += snapshot_load_duration;
        self.max_snapshot_load_duration =
            self.max_snapshot_load_duration.max(snapshot_load_duration);
        self.iterator_init_duration += iterator_init_duration;
        self.max_iterator_init_duration =
            self.max_iterator_init_duration.max(iterator_init_duration);
        self.iterate_emit_duration += iterate_emit_duration;
        self.max_iterate_emit_duration = self.max_iterate_emit_duration.max(iterate_emit_duration);
        if shard_duration >= SLOW_PACKED_SHARD_THRESHOLD {
            self.slow_shards += 1;
        }
        if completed {
            self.shards_scanned += 1;
            self.record_encryption_snapshot(encryption_mode, snapshot_load_duration);
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct PackedContentReadStats {
    pub(super) attempts: u64,
    pub(super) reads: u64,
    pub(super) failures: u64,
    pub(super) slow_reads: u64,
    pub(super) bytes: u64,
    pub(super) duration_nanos: u64,
    pub(super) max_duration_nanos: u64,
}

impl PackedContentReadStats {
    pub(super) fn since(self, earlier: Self) -> Self {
        Self {
            attempts: self.attempts.saturating_sub(earlier.attempts),
            reads: self.reads.saturating_sub(earlier.reads),
            failures: self.failures.saturating_sub(earlier.failures),
            slow_reads: self.slow_reads.saturating_sub(earlier.slow_reads),
            bytes: self.bytes.saturating_sub(earlier.bytes),
            duration_nanos: self.duration_nanos.saturating_sub(earlier.duration_nanos),
            max_duration_nanos: if self.max_duration_nanos > earlier.max_duration_nanos {
                self.max_duration_nanos
            } else {
                0
            },
        }
    }

    pub(super) fn duration(self) -> Duration {
        Duration::from_nanos(self.duration_nanos)
    }
}

#[derive(Clone, Copy)]
pub(super) enum PackedShardEncryptionMode {
    Plaintext,
    Legacy,
    Cmek,
    Mixed,
}

impl PackedShardEncryptionMode {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "plaintext",
            Self::Legacy => "legacy",
            Self::Cmek => "cmek",
            Self::Mixed => "mixed",
        }
    }
}

pub(super) fn packed_shard_encryption_mode(meta: &ShardMeta) -> PackedShardEncryptionMode {
    match (
        meta.get_property(ENCRYPTION_KEY).is_some(),
        meta.get_property(ENCRYPTION_META_KEY).is_some(),
    ) {
        (false, false) => PackedShardEncryptionMode::Plaintext,
        (true, false) => PackedShardEncryptionMode::Legacy,
        (false, true) => PackedShardEncryptionMode::Cmek,
        (true, true) => PackedShardEncryptionMode::Mixed,
    }
}

pub(super) struct PackedShardObservation {
    shard_id: u64,
    shard_ver: u64,
    encryption_mode: PackedShardEncryptionMode,
    started: Instant,
    stage_started: Instant,
    range_hint: PackedSstRangeHintStats,
    content_reads_before: PackedContentReadStats,
    range_filter_duration: Duration,
    snapshot_load_duration: Duration,
    iterator_init_duration: Duration,
    iterate_emit_duration: Duration,
    rows: u64,
    key_bytes: u64,
    value_bytes: u64,
}

impl PackedShardObservation {
    pub(super) fn new(meta: &ShardMeta, content_reads_before: PackedContentReadStats) -> Self {
        let now = Instant::now();
        Self {
            shard_id: meta.id,
            shard_ver: meta.ver,
            encryption_mode: packed_shard_encryption_mode(meta),
            started: now,
            stage_started: now,
            range_hint: PackedSstRangeHintStats::default(),
            content_reads_before,
            range_filter_duration: Duration::ZERO,
            snapshot_load_duration: Duration::ZERO,
            iterator_init_duration: Duration::ZERO,
            iterate_emit_duration: Duration::ZERO,
            rows: 0,
            key_bytes: 0,
            value_bytes: 0,
        }
    }

    pub(super) fn start_stage(&mut self) {
        self.stage_started = Instant::now();
    }

    pub(super) fn finish_range_filter(&mut self, candidates: &ChangeSet, retained: &ChangeSet) {
        self.range_filter_duration = self.stage_started.saturating_elapsed();
        self.range_hint = PackedSstRangeHintStats::from_change_sets(candidates, retained);
    }

    pub(super) fn finish_snapshot_load(&mut self) {
        self.snapshot_load_duration = self.stage_started.saturating_elapsed();
    }

    pub(super) fn finish_iterator_init(&mut self) {
        self.iterator_init_duration = self.stage_started.saturating_elapsed();
    }

    pub(super) fn finish_iterate_emit(&mut self) {
        self.iterate_emit_duration = self.stage_started.saturating_elapsed();
    }

    pub(super) fn record_row(
        &mut self,
        stats: &mut PackedScanStats,
        scan_started: &Instant,
        key_bytes: usize,
        value_bytes: usize,
    ) {
        if stats.first_row_latency.is_none() {
            stats.first_row_latency = Some(scan_started.saturating_elapsed());
        }
        self.rows += 1;
        self.key_bytes += key_bytes as u64;
        self.value_bytes += value_bytes as u64;
    }

    pub(super) fn fail<E: Debug>(
        &self,
        stats: &mut PackedScanStats,
        stage: &'static str,
        content_reads_after: PackedContentReadStats,
        error: &E,
    ) {
        let content_reads = content_reads_after.since(self.content_reads_before);
        let duration = self.started.saturating_elapsed();
        stats.record_shard_attempt(
            self.range_hint,
            self.range_filter_duration,
            self.snapshot_load_duration,
            self.iterator_init_duration,
            self.iterate_emit_duration,
            duration,
            self.rows,
            self.key_bytes,
            self.value_bytes,
            self.encryption_mode,
            false,
        );
        warn!(
            "packed backup shard scan failed";
            "stage" => stage,
            "shard_id" => self.shard_id,
            "shard_ver" => self.shard_ver,
            "encryption_mode" => self.encryption_mode.as_str(),
            "rows" => self.rows,
            "raw_kv_bytes" => self.key_bytes + self.value_bytes,
            "content_reads" => content_reads.reads,
            "content_read_failures" => content_reads.failures,
            "content_bytes" => content_reads.bytes,
            "duration" => ?duration,
            "error" => bounded_debug(error),
        );
        self.log_details(content_reads);
    }

    pub(super) fn finish(
        &self,
        stats: &mut PackedScanStats,
        content_reads_after: PackedContentReadStats,
    ) {
        let content_reads = content_reads_after.since(self.content_reads_before);
        let duration = self.started.saturating_elapsed();
        let slow_index = if duration >= SLOW_PACKED_SHARD_THRESHOLD {
            stats.slow_shards + 1
        } else {
            0
        };
        if slow_index > 0 && slow_index <= MAX_SLOW_SHARD_LOGS {
            info!(
                "slow packed backup shard scan finished";
                "shard_id" => self.shard_id,
                "shard_ver" => self.shard_ver,
                "encryption_mode" => self.encryption_mode.as_str(),
                "sst_retained" => self.range_hint.retained(),
                "content_reads" => content_reads.reads,
                "content_bytes" => content_reads.bytes,
                "rows" => self.rows,
                "raw_kv_bytes" => self.key_bytes + self.value_bytes,
                "duration" => ?duration,
                "slow_shard_index" => slow_index,
            );
        } else {
            tikv_util::debug!(
                "packed backup shard scan finished";
                "shard_id" => self.shard_id,
                "shard_ver" => self.shard_ver,
                "encryption_mode" => self.encryption_mode.as_str(),
                "rows" => self.rows,
                "raw_kv_bytes" => self.key_bytes + self.value_bytes,
                "duration" => ?duration,
                "slow_shard_index" => slow_index,
            );
        }
        self.log_details(content_reads);
        stats.record_shard_attempt(
            self.range_hint,
            self.range_filter_duration,
            self.snapshot_load_duration,
            self.iterator_init_duration,
            self.iterate_emit_duration,
            duration,
            self.rows,
            self.key_bytes,
            self.value_bytes,
            self.encryption_mode,
            true,
        );
    }

    fn log_details(&self, content_reads: PackedContentReadStats) {
        tikv_util::debug!(
            "packed backup shard SST selection summary";
            "shard_id" => self.shard_id,
            "shard_ver" => self.shard_ver,
            "l0_candidates" => self.range_hint.l0_candidates,
            "l0_retained" => self.range_hint.l0_retained,
            "ln_candidates" => self.range_hint.ln_candidates,
            "ln_retained" => self.range_hint.ln_retained,
            "missing_sst_bounds" => self.range_hint.missing_bounds,
            "sst_candidate_bytes_hint" => self.range_hint.candidate_bytes_hint,
            "sst_retained_bytes_hint" => self.range_hint.retained_bytes_hint,
        );
        tikv_util::debug!(
            "packed backup shard timing summary";
            "shard_id" => self.shard_id,
            "shard_ver" => self.shard_ver,
            "content_read_attempts" => content_reads.attempts,
            "content_reads" => content_reads.reads,
            "content_read_failures" => content_reads.failures,
            "slow_content_reads" => content_reads.slow_reads,
            "content_bytes" => content_reads.bytes,
            "content_read_duration" => ?content_reads.duration(),
            "range_filter_duration" => ?self.range_filter_duration,
            "snapshot_load_duration" => ?self.snapshot_load_duration,
            "iterator_init_duration" => ?self.iterator_init_duration,
            "iterate_emit_duration" => ?self.iterate_emit_duration,
        );
    }
}

pub(super) struct PackedContentReadObservation {
    attempts: AtomicU64,
    reads: AtomicU64,
    failures: AtomicU64,
    slow_reads: AtomicU64,
    slow_log_slots: AtomicU64,
    bytes: AtomicU64,
    duration_nanos: AtomicU64,
    max_duration_nanos: AtomicU64,
}

impl PackedContentReadObservation {
    pub(super) fn new() -> Self {
        Self {
            attempts: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            slow_reads: AtomicU64::new(0),
            slow_log_slots: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            duration_nanos: AtomicU64::new(0),
            max_duration_nanos: AtomicU64::new(0),
        }
    }

    pub(super) fn snapshot(&self) -> PackedContentReadStats {
        PackedContentReadStats {
            attempts: self.attempts.load(Ordering::Relaxed),
            reads: self.reads.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            slow_reads: self.slow_reads.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            duration_nanos: self.duration_nanos.load(Ordering::Relaxed),
            max_duration_nanos: self.max_duration_nanos.load(Ordering::Relaxed),
        }
    }

    pub(super) async fn read<F>(
        &self,
        file_id: u64,
        file_type: FileType,
        read: F,
    ) -> dfs::Result<Bytes>
    where
        F: Future<Output = dfs::Result<Bytes>>,
    {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        tokio::pin!(read);
        let slow_timer = tokio::time::sleep(SLOW_PACKED_CONTENT_READ_THRESHOLD);
        tokio::pin!(slow_timer);
        let mut slow_log_index = None;
        let result = tokio::select! {
            result = &mut read => result,
            _ = &mut slow_timer => {
                let index = self.slow_log_slots.fetch_add(1, Ordering::Relaxed) + 1;
                slow_log_index = Some(index);
                if index <= MAX_SLOW_CONTENT_READ_LOGS {
                    info!(
                        "slow packed backup content read still running";
                        "file_id" => file_id,
                        "file_type" => file_type as u32,
                        "elapsed" => ?started.saturating_elapsed(),
                        "slow_log_index" => index,
                    );
                }
                read.await
            }
        };
        let elapsed = started.saturating_elapsed();
        let elapsed_nanos = elapsed.as_nanos().min(u64::MAX as u128) as u64;
        self.duration_nanos
            .fetch_add(elapsed_nanos, Ordering::Relaxed);
        self.max_duration_nanos
            .fetch_max(elapsed_nanos, Ordering::Relaxed);
        if elapsed >= SLOW_PACKED_CONTENT_READ_THRESHOLD {
            self.slow_reads.fetch_add(1, Ordering::Relaxed);
            if slow_log_index.is_none() {
                slow_log_index = Some(self.slow_log_slots.fetch_add(1, Ordering::Relaxed) + 1);
            }
            if let Some(index) = slow_log_index.filter(|index| *index <= MAX_SLOW_CONTENT_READ_LOGS)
            {
                match &result {
                    Ok(data) => info!(
                        "slow packed backup content read finished";
                        "file_id" => file_id,
                        "file_type" => file_type as u32,
                        "bytes" => data.len(),
                        "duration" => ?elapsed,
                        "result" => "success",
                        "slow_log_index" => index,
                    ),
                    Err(err) => info!(
                        "slow packed backup content read finished";
                        "file_id" => file_id,
                        "file_type" => file_type as u32,
                        "duration" => ?elapsed,
                        "result" => "failed",
                        "error" => bounded_debug(err),
                        "slow_log_index" => index,
                    ),
                }
            }
        }
        match result {
            Ok(data) => {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
                Ok(data)
            }
            Err(err) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                warn!(
                    "packed backup content read failed";
                    "file_id" => file_id,
                    "file_type" => file_type as u32,
                    "duration" => ?elapsed,
                    "error" => bounded_debug(&err),
                );
                Err(err)
            }
        }
    }
}

fn bounded_debug(value: &impl Debug) -> String {
    let text = format!("{value:?}");
    if text.len() <= MAX_LOG_TEXT_BYTES {
        return text;
    }
    let mut end = MAX_LOG_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...(truncated)", &text[..end])
}
