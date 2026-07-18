// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::HashMap,
    future::Future,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use bytes::Bytes;
use kvengine::{ShardMeta, dfs};
use kvenginepb::{ChangeSet, PackedBackup};
use tikv_util::time::Instant;

/// Work and I/O performed by one serial packed-backup range scan.
#[derive(Clone, Copy, Debug, Default)]
pub struct PackedScanStats {
    pub shards: usize,
    pub kv: u64,
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub sst_candidates: usize,
    pub sst_retained: usize,
    pub missing_sst_bounds: usize,
    pub sst_candidate_bytes: u64,
    pub sst_retained_bytes: u64,
    pub object_reads: u64,
    pub object_bytes: u64,
    pub filter_duration: Duration,
    pub snapshot_duration: Duration,
    pub iterator_init_duration: Duration,
    pub object_read_duration: Duration,
    pub iterate_duration: Duration,
}

impl PackedScanStats {
    pub fn kv_bytes(self) -> u64 {
        self.key_bytes + self.value_bytes
    }

    pub(super) fn record_object_reads(
        &mut self,
        before: PackedContentReadStats,
        after: PackedContentReadStats,
    ) {
        let reads = after.since(before);
        self.object_reads = reads.reads;
        self.object_bytes = reads.bytes;
        self.object_read_duration = reads.duration();
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct PackedSstStats {
    candidates: usize,
    retained: usize,
    missing_bounds: usize,
    candidate_bytes: u64,
    retained_bytes: u64,
}

impl PackedSstStats {
    fn from_candidates(candidates: &ChangeSet) -> Self {
        let mut stats = Self::default();
        stats.record_candidates(candidates);
        stats
    }

    fn record_candidates(&mut self, change_set: &ChangeSet) {
        if change_set.has_snapshot() {
            let snapshot = change_set.get_snapshot();
            for file in snapshot.get_l0_creates() {
                self.candidates += 1;
                self.missing_bounds +=
                    usize::from(file.get_smallest().is_empty() || file.get_biggest().is_empty());
                self.candidate_bytes += u64::from(file.size);
            }
            for file in snapshot.get_table_creates() {
                self.candidates += 1;
                self.missing_bounds +=
                    usize::from(file.get_smallest().is_empty() || file.get_biggest().is_empty());
                self.candidate_bytes += u64::from(file.meta_offset);
            }
        }
        if change_set.has_parent() {
            self.record_candidates(change_set.get_parent());
        }
    }

    fn record_retained(&mut self, change_set: &ChangeSet) {
        if change_set.has_snapshot() {
            let snapshot = change_set.get_snapshot();
            self.retained += snapshot.get_l0_creates().len();
            self.retained_bytes += snapshot
                .get_l0_creates()
                .iter()
                .map(|file| u64::from(file.size))
                .sum::<u64>();
            self.retained += snapshot.get_table_creates().len();
            self.retained_bytes += snapshot
                .get_table_creates()
                .iter()
                .map(|file| u64::from(file.meta_offset))
                .sum::<u64>();
        }
        if change_set.has_parent() {
            self.record_retained(change_set.get_parent());
        }
    }
}

#[derive(Clone)]
pub(super) struct PackedReaderObservation {
    sst_by_shard: HashMap<(u64, u64, u64), PackedSstStats>,
}

impl PackedReaderObservation {
    pub(super) fn new(packed: &PackedBackup) -> Self {
        let sst_by_shard = packed
            .shards
            .iter()
            .map(|shard| {
                (
                    (shard.shard_id, shard.shard_ver, shard.sequence),
                    PackedSstStats::from_candidates(shard),
                )
            })
            .collect();
        Self { sst_by_shard }
    }

    pub(super) fn start_shard(&self, meta: &ShardMeta) -> PackedShardObservation {
        let candidates = self
            .sst_by_shard
            .get(&(meta.id, meta.ver, meta.seq))
            .copied()
            .unwrap_or_default();
        PackedShardObservation::new(candidates)
    }
}

pub(super) struct PackedShardObservation {
    phase_started: Instant,
    sst: PackedSstStats,
    filter_duration: Duration,
    snapshot_duration: Duration,
    iterator_init_duration: Duration,
    iterate_duration: Duration,
    kv: u64,
    key_bytes: u64,
    value_bytes: u64,
}

impl PackedShardObservation {
    fn new(sst: PackedSstStats) -> Self {
        Self {
            phase_started: Instant::now(),
            sst,
            filter_duration: Duration::ZERO,
            snapshot_duration: Duration::ZERO,
            iterator_init_duration: Duration::ZERO,
            iterate_duration: Duration::ZERO,
            kv: 0,
            key_bytes: 0,
            value_bytes: 0,
        }
    }

    pub(super) fn start_phase(&mut self) {
        self.phase_started = Instant::now();
    }

    pub(super) fn finish_filter(&mut self, retained: &ChangeSet) {
        self.filter_duration = self.phase_started.saturating_elapsed();
        self.sst.record_retained(retained);
    }

    pub(super) fn finish_snapshot(&mut self) {
        self.snapshot_duration = self.phase_started.saturating_elapsed();
    }

    pub(super) fn finish_iterator_init(&mut self) {
        self.iterator_init_duration = self.phase_started.saturating_elapsed();
    }

    pub(super) fn finish_iterate(&mut self) {
        self.iterate_duration = self.phase_started.saturating_elapsed();
    }

    pub(super) fn record_kv(&mut self, key_bytes: usize, value_bytes: usize) {
        self.kv += 1;
        self.key_bytes += key_bytes as u64;
        self.value_bytes += value_bytes as u64;
    }

    pub(super) fn record(self, stats: &mut PackedScanStats) {
        stats.shards += 1;
        stats.kv += self.kv;
        stats.key_bytes += self.key_bytes;
        stats.value_bytes += self.value_bytes;
        stats.sst_candidates += self.sst.candidates;
        stats.sst_retained += self.sst.retained;
        stats.missing_sst_bounds += self.sst.missing_bounds;
        stats.sst_candidate_bytes += self.sst.candidate_bytes;
        stats.sst_retained_bytes += self.sst.retained_bytes;
        stats.filter_duration += self.filter_duration;
        stats.snapshot_duration += self.snapshot_duration;
        stats.iterator_init_duration += self.iterator_init_duration;
        stats.iterate_duration += self.iterate_duration;
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct PackedContentReadStats {
    reads: u64,
    bytes: u64,
    duration_nanos: u64,
}

impl PackedContentReadStats {
    fn since(self, earlier: Self) -> Self {
        Self {
            reads: self.reads.saturating_sub(earlier.reads),
            bytes: self.bytes.saturating_sub(earlier.bytes),
            duration_nanos: self.duration_nanos.saturating_sub(earlier.duration_nanos),
        }
    }

    fn duration(self) -> Duration {
        Duration::from_nanos(self.duration_nanos)
    }
}

pub(super) struct PackedContentReadObservation {
    reads: AtomicU64,
    bytes: AtomicU64,
    duration_nanos: AtomicU64,
}

impl PackedContentReadObservation {
    pub(super) fn new() -> Self {
        Self {
            reads: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            duration_nanos: AtomicU64::new(0),
        }
    }

    pub(super) fn snapshot(&self) -> PackedContentReadStats {
        PackedContentReadStats {
            reads: self.reads.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            duration_nanos: self.duration_nanos.load(Ordering::Relaxed),
        }
    }

    pub(super) async fn read<F>(&self, read: F) -> dfs::Result<Bytes>
    where
        F: Future<Output = dfs::Result<Bytes>>,
    {
        let started = Instant::now();
        let result = read.await;
        let nanos = started
            .saturating_elapsed()
            .as_nanos()
            .min(u64::MAX as u128) as u64;
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.duration_nanos.fetch_add(nanos, Ordering::Relaxed);
        if let Ok(data) = &result {
            self.bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
        }
        result
    }
}
