// Copyright 2026 PingCAP, Inc.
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

use std::{collections::HashMap, future::Future};

use bytes::Bytes;
use kvengine::{ShardMeta, dfs};
use kvenginepb::{ChangeSet, PackedBackup};
use tikv_util::time::Instant;

use crate::metrics::{
    NATIVE_BR_PACKED_READER_EMITTED_KV_BYTES_TOTAL, NATIVE_BR_PACKED_READER_EMITTED_KV_TOTAL,
    NATIVE_BR_PACKED_READER_OBJECT_READ_BYTES_TOTAL, NATIVE_BR_PACKED_READER_OBJECT_READS_TOTAL,
    NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS, NATIVE_BR_PACKED_READER_SCANNED_SHARDS_TOTAL,
    NATIVE_BR_PACKED_READER_SST_BYTES_TOTAL, NATIVE_BR_PACKED_READER_SSTS_TOTAL,
};

const SST_CANDIDATE: &str = "candidate";
const SST_RETAINED: &str = "retained";
const SST_MISSING_BOUNDS: &str = "missing_bounds";
const PHASE_SNAPSHOT: &str = "snapshot";
const PHASE_OBJECT_READ: &str = "object_read";
const PHASE_ITERATE: &str = "iterate";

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
    kv: u64,
    kv_bytes: u64,
}

impl PackedShardObservation {
    fn new(sst: PackedSstStats) -> Self {
        Self {
            phase_started: Instant::now(),
            sst,
            kv: 0,
            kv_bytes: 0,
        }
    }

    pub(super) fn start_phase(&mut self) {
        self.phase_started = Instant::now();
    }

    pub(super) fn record_retained_ssts(&mut self, retained: &ChangeSet) {
        self.sst.record_retained(retained);
    }

    pub(super) fn finish_snapshot(&mut self) {
        NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS
            .with_label_values(&[PHASE_SNAPSHOT])
            .observe(self.phase_started.saturating_elapsed().as_secs_f64());
    }

    pub(super) fn finish_iterate(&mut self) {
        NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS
            .with_label_values(&[PHASE_ITERATE])
            .observe(self.phase_started.saturating_elapsed().as_secs_f64());
    }

    pub(super) fn record_kv(&mut self, key_bytes: usize, value_bytes: usize) {
        self.kv += 1;
        self.kv_bytes += key_bytes as u64 + value_bytes as u64;
    }

    pub(super) fn record(self) {
        NATIVE_BR_PACKED_READER_SCANNED_SHARDS_TOTAL.inc();
        NATIVE_BR_PACKED_READER_EMITTED_KV_TOTAL.inc_by(self.kv);
        NATIVE_BR_PACKED_READER_EMITTED_KV_BYTES_TOTAL.inc_by(self.kv_bytes);
        NATIVE_BR_PACKED_READER_SSTS_TOTAL
            .with_label_values(&[SST_CANDIDATE])
            .inc_by(self.sst.candidates as u64);
        NATIVE_BR_PACKED_READER_SSTS_TOTAL
            .with_label_values(&[SST_RETAINED])
            .inc_by(self.sst.retained as u64);
        NATIVE_BR_PACKED_READER_SSTS_TOTAL
            .with_label_values(&[SST_MISSING_BOUNDS])
            .inc_by(self.sst.missing_bounds as u64);
        NATIVE_BR_PACKED_READER_SST_BYTES_TOTAL
            .with_label_values(&[SST_CANDIDATE])
            .inc_by(self.sst.candidate_bytes);
        NATIVE_BR_PACKED_READER_SST_BYTES_TOTAL
            .with_label_values(&[SST_RETAINED])
            .inc_by(self.sst.retained_bytes);
    }
}

pub(super) async fn record_content_read<F>(read: F) -> dfs::Result<Bytes>
where
    F: Future<Output = dfs::Result<Bytes>>,
{
    let started = Instant::now();
    let result = read.await;
    NATIVE_BR_PACKED_READER_OBJECT_READS_TOTAL.inc();
    NATIVE_BR_PACKED_READER_PHASE_DURATION_SECONDS
        .with_label_values(&[PHASE_OBJECT_READ])
        .observe(started.saturating_elapsed().as_secs_f64());
    if let Ok(data) = &result {
        NATIVE_BR_PACKED_READER_OBJECT_READ_BYTES_TOTAL.inc_by(data.len() as u64);
    }
    result
}
