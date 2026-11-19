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

use std::time::{Duration, Instant};

use collections::HashMap;
use lazy_static::lazy_static;
use prometheus::{
    Histogram, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec, exponential_buckets,
    local::LocalHistogram, register_histogram_vec, register_int_counter_vec,
    register_int_gauge_vec,
};
use raft_proto::eraftpb::EntryType;

use super::{BarrierReason, IO_FAIR_LEDGER_TTL, PersistUnit, ProposalContext};

const MAX_KEYSPACES: usize = 64;
const METRIC_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

lazy_static! {
    static ref KEYSPACE_PENDING_UNITS: IntGaugeVec = register_int_gauge_vec!(
        "rfstore_io_fair_keyspace_pending_units",
        "Keyspace persistence units remaining after batch selection, excluding channel and in-flight work.",
        &["keyspace_id"]
    )
    .unwrap();
    static ref KEYSPACE_CHARGED_BYTES: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_keyspace_charged_bytes_total",
        "Scheduling bytes charged for independently schedulable units, including the minimum charge; excludes barriers.",
        &["keyspace_id"]
    )
    .unwrap();
    static ref BARRIERS_BY_REASON: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_barriers_by_reason_total",
        "The number of selected ordering barriers by primary reason.",
        &["reason"]
    )
    .unwrap();
    static ref UNPERMITTED_BARRIERS_BY_OPERATION: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_unpermitted_barriers_by_operation_total",
        "Selected unpermitted-entry barriers by operation in the original envelope.",
        &["operation"]
    )
    .unwrap();
    static ref ENGINE_META_INDEPENDENT_APPENDS: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_independent_engine_meta_appends_total",
        "Appended ordinary engine metadata logs carrying the append-only permission.",
        &["operation"]
    )
    .unwrap();
    static ref BARRIER_MVCC_BYTES: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_barrier_mvcc_bytes_total",
        "Retained marked MVCC log payload bytes carried in selected ordering barriers.",
        &["reason"]
    )
    .unwrap();
    static ref INDEPENDENT_MEMTABLE_SWITCH_APPENDS: IntCounter = prometheus::register_int_counter!(
        "rfstore_io_independent_memtable_switch_appends_total",
        "Raft log appends carrying independent persistence permission for an ordinary memtable switch."
    )
    .unwrap();
    static ref KEYSPACE_MVCC_ENTRIES: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_keyspace_mvcc_entries_total",
        "Selected independently schedulable MVCC entries by observed fence blocking.",
        &["keyspace_id", "blocked"]
    )
    .unwrap();
    static ref BARRIER_WAIT_SLICE: HistogramVec = register_histogram_vec!(
        "rfstore_io_fair_keyspace_barrier_slice_seconds",
        "Non-overlapping blocked-head time through each preceding barrier, including its predecessors or its physical batch.",
        &["keyspace_id", "reason", "operation", "stage"],
        exponential_buckets(0.000025, 2.0, 20).unwrap()
    )
    .unwrap();
    static ref KEYSPACE_BARRIER_WAIT: HistogramVec = register_histogram_vec!(
        "rfstore_io_fair_keyspace_barrier_wait_seconds",
        "Time from a missed fair selection to completion of the last preceding fence, per blocked MVCC unit.",
        &["keyspace_id"],
        exponential_buckets(0.000025, 2.0, 19).unwrap()
    )
    .unwrap();
    static ref UNIT_ESTIMATED_BYTES: HistogramVec = register_histogram_vec!(
        "rfstore_io_persist_unit_estimated_bytes",
        "Estimated write-batch bytes per selected persistence unit, before the fairness minimum charge.",
        &["kind"],
        exponential_buckets(256.0, 2.0, 21).unwrap()
    )
    .unwrap();
    static ref BATCH_ESTIMATED_BYTES: HistogramVec = register_histogram_vec!(
        "rfstore_io_persist_batch_estimated_bytes",
        "Estimated bytes per physical persist, at selection or after merging.",
        &["kind", "stage"],
        exponential_buckets(256.0, 2.0, 21).unwrap()
    )
    .unwrap();
    pub(super) static ref NONFITTING_BATCH_BYTES: HistogramVec = register_histogram_vec!(
        "rfstore_io_fair_nonfitting_batch_bytes",
        "Selected prefix bytes when the winning fair unit exceeds the remaining batch capacity.",
        &["action"],
        exponential_buckets(256.0, 2.0, 21).unwrap()
    )
    .unwrap();
    static ref KEYSPACE_IO_STAGE: HistogramVec = register_histogram_vec!(
        "rfstore_io_keyspace_persist_stage_seconds",
        "Queue-to-merge and engine persist duration for marked-write Readies in sampled batches.",
        &["keyspace_id", "stage"],
        exponential_buckets(0.000025, 2.0, 19).unwrap()
    )
    .unwrap();
}

#[derive(Clone, Copy)]
pub(super) enum PersistKind {
    Fifo,
    Fair,
    Barrier,
}

struct SizeSeries {
    unit: LocalHistogram,
    selected: LocalHistogram,
    merged: LocalHistogram,
}

pub(super) struct PersistSizeMetrics([SizeSeries; 3]);

impl Default for PersistSizeMetrics {
    fn default() -> Self {
        Self(["fifo", "fair", "barrier"].map(|kind| {
            SizeSeries {
                unit: UNIT_ESTIMATED_BYTES.with_label_values(&[kind]).local(),
                selected: BATCH_ESTIMATED_BYTES
                    .with_label_values(&[kind, "selected"])
                    .local(),
                merged: BATCH_ESTIMATED_BYTES
                    .with_label_values(&[kind, "merged"])
                    .local(),
            }
        }))
    }
}

impl PersistSizeMetrics {
    pub(super) fn observe_unit(&self, kind: PersistKind, bytes: usize) {
        self.0[kind as usize].unit.observe(bytes as f64);
    }

    pub(super) fn observe_batch(&self, kind: PersistKind, selected: usize, merged: usize) {
        let series = &self.0[kind as usize];
        series.selected.observe(selected as f64);
        series.merged.observe(merged as f64);
    }

    pub(super) fn flush(&mut self) {
        for series in &mut self.0 {
            series.unit.flush();
            series.selected.flush();
            series.merged.flush();
        }
    }
}

pub(super) fn observe_independent_engine_meta_append(operation: &'static str) {
    ENGINE_META_INDEPENDENT_APPENDS
        .with_label_values(&[operation])
        .inc();
}

pub(super) fn observe_independent_memtable_switch_append() {
    INDEPENDENT_MEMTABLE_SWITCH_APPENDS.inc();
}

pub(super) fn observe_barrier(unit: &PersistUnit) -> BarrierReason {
    let reason = unit.barrier_reason.unwrap_or(BarrierReason::KeyspaceChange);
    BARRIERS_BY_REASON
        .with_label_values(&[reason.as_str()])
        .inc();
    if let BarrierReason::UnpermittedEntry(operation) = reason {
        UNPERMITTED_BARRIERS_BY_OPERATION
            .with_label_values(&[operation])
            .inc();
    }
    BARRIER_MVCC_BYTES
        .with_label_values(&[reason.as_str()])
        .inc_by(marked_mvcc_bytes(unit));
    reason
}

fn marked_mvcc_bytes(unit: &PersistUnit) -> u64 {
    unit.raft_wb
        .raft_logs()
        .filter(|log| {
            log.e_type == EntryType::EntryNormal as u8
                && ProposalContext::allows_independent_peer_persist(&[log.context])
        })
        .map(|log| log.data.len() as u64)
        .sum()
}

struct FairSeries {
    pending: IntGauge,
    charged: IntCounter,
    snapshot: usize,
}

struct KeyspaceSeries {
    label: String,
    fair: Option<FairSeries>,
    barrier: Option<(IntCounter, IntCounter, Histogram)>,
    slices: HashMap<(&'static str, &'static str), (Histogram, Histogram)>,
    io_stage: Option<(Histogram, Histogram)>,
    last_active: Instant,
}

impl KeyspaceSeries {
    fn new(label: String, now: Instant) -> Self {
        Self {
            fair: None,
            barrier: None,
            slices: HashMap::default(),
            io_stage: None,
            label,
            last_active: now,
        }
    }

    fn fair(&mut self) -> &mut FairSeries {
        let label = &self.label;
        self.fair.get_or_insert_with(|| FairSeries {
            pending: KEYSPACE_PENDING_UNITS.with_label_values(&[label]),
            charged: KEYSPACE_CHARGED_BYTES.with_label_values(&[label]),
            snapshot: 0,
        })
    }

    fn remove(&self) {
        if self.fair.is_some() {
            let _ = KEYSPACE_PENDING_UNITS.remove_label_values(&[&self.label]);
            let _ = KEYSPACE_CHARGED_BYTES.remove_label_values(&[&self.label]);
        }
        if self.barrier.is_some() {
            let _ = KEYSPACE_MVCC_ENTRIES.remove_label_values(&[&self.label, "false"]);
            let _ = KEYSPACE_MVCC_ENTRIES.remove_label_values(&[&self.label, "true"]);
            let _ = KEYSPACE_BARRIER_WAIT.remove_label_values(&[&self.label]);
        }
        for (reason, operation) in self.slices.keys() {
            for stage in ["predecessors", "batch"] {
                let _ = BARRIER_WAIT_SLICE.remove_label_values(&[
                    &self.label,
                    reason,
                    operation,
                    stage,
                ]);
            }
        }
        if self.io_stage.is_some() {
            let _ = KEYSPACE_IO_STAGE.remove_label_values(&[&self.label, "queue"]);
            let _ = KEYSPACE_IO_STAGE.remove_label_values(&[&self.label, "persist"]);
        }
    }
}

pub(super) struct KeyspaceWriteMetrics {
    series: HashMap<u32, KeyspaceSeries>,
    overflow: Option<KeyspaceSeries>,
    last_sweep: Instant,
}

impl Default for KeyspaceWriteMetrics {
    fn default() -> Self {
        Self {
            series: HashMap::default(),
            overflow: None,
            last_sweep: Instant::now(),
        }
    }
}

impl KeyspaceWriteMetrics {
    pub(super) fn observe_charge(&mut self, keyspace_id: u32, cost: u64) {
        self.get_series(keyspace_id, Instant::now())
            .fair()
            .charged
            .inc_by(cost);
    }

    /// Publish one snapshot per selected batch. Reset drained queues to zero
    /// without keeping their idle metric ledgers alive, and sum overflow
    /// queues.
    pub(super) fn observe_pending(&mut self, queues: impl Iterator<Item = (u32, usize)>) {
        for series in self.series.values_mut().chain(self.overflow.iter_mut()) {
            if let Some(fair) = &mut series.fair {
                fair.snapshot = 0;
            }
        }
        let now = Instant::now();
        for (keyspace_id, count) in queues.filter(|(_, count)| *count > 0) {
            self.get_series(keyspace_id, now).fair().snapshot += count;
        }
        for series in self.series.values().chain(self.overflow.iter()) {
            if let Some(fair) = &series.fair {
                fair.pending.set(fair.snapshot as i64);
            }
        }
    }

    /// Charge each missed MVCC head once per intervening physical fence.
    pub(super) fn observe_slice(
        &mut self,
        unit: &PersistUnit,
        reason: BarrierReason,
        predecessors: Duration,
        batch: Duration,
    ) {
        let (Some(id), Some(peer)) = (unit.keyspace_id, unit.peer_id) else {
            return;
        };
        let mut has_entries = false;
        unit.raft_wb.read_peer_logs(peer, |logs| {
            has_entries = logs
                .iter()
                .any(|log| ProposalContext::allows_independent_peer_persist(&[log.context]));
        });
        if !has_entries {
            return;
        }
        let series = self.get_series(id, Instant::now());
        let label = &series.label;
        let (reason, operation) = (reason.as_str(), reason.operation());
        let (prefix, physical) = series.slices.entry((reason, operation)).or_insert_with(|| {
            (
                BARRIER_WAIT_SLICE.with_label_values(&[label, reason, operation, "predecessors"]),
                BARRIER_WAIT_SLICE.with_label_values(&[label, reason, operation, "batch"]),
            )
        });
        prefix.observe(predecessors.as_secs_f64());
        physical.observe(batch.as_secs_f64());
    }

    pub(super) fn observe(&mut self, unit: &PersistUnit, wait: Option<Duration>) {
        let (Some(keyspace_id), Some(peer_id)) = (unit.keyspace_id, unit.peer_id) else {
            return;
        };
        let mut entries = 0;
        unit.raft_wb.read_peer_logs(peer_id, |logs| {
            entries = logs
                .iter()
                .filter(|log| ProposalContext::allows_independent_peer_persist(&[log.context]))
                .count() as u64;
        });
        if entries == 0 {
            return;
        }
        let series = self.get_series(keyspace_id, Instant::now());
        let label = &series.label;
        let (unblocked, blocked, wait_histogram) = series.barrier.get_or_insert_with(|| {
            (
                KEYSPACE_MVCC_ENTRIES.with_label_values(&[label, "false"]),
                KEYSPACE_MVCC_ENTRIES.with_label_values(&[label, "true"]),
                KEYSPACE_BARRIER_WAIT.with_label_values(&[label]),
            )
        });
        if let Some(wait) = wait {
            blocked.inc_by(entries);
            wait_histogram.observe(wait.as_secs_f64());
        } else {
            unblocked.inc_by(entries);
        }
    }

    pub(super) fn observe_io(
        &mut self,
        keyspace_id: u32,
        now: Instant,
        queued: f64,
        persisted: f64,
    ) {
        let series = self.get_series(keyspace_id, now);
        let label = &series.label;
        let (queue, persist) = series.io_stage.get_or_insert_with(|| {
            (
                KEYSPACE_IO_STAGE.with_label_values(&[label, "queue"]),
                KEYSPACE_IO_STAGE.with_label_values(&[label, "persist"]),
            )
        });
        queue.observe(queued);
        persist.observe(persisted);
    }

    fn get_series(&mut self, keyspace_id: u32, now: Instant) -> &mut KeyspaceSeries {
        if now.duration_since(self.last_sweep) >= METRIC_SWEEP_INTERVAL {
            self.series.retain(|_, series| {
                let active = now.duration_since(series.last_active) < IO_FAIR_LEDGER_TTL;
                if !active {
                    series.remove();
                }
                active
            });
            if self
                .overflow
                .as_ref()
                .is_some_and(|series| now.duration_since(series.last_active) >= IO_FAIR_LEDGER_TTL)
            {
                self.overflow.take().unwrap().remove();
            }
            self.last_sweep = now;
        }
        let at_capacity = self.series.len() >= MAX_KEYSPACES;
        let series = match self.series.entry(keyspace_id) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) if !at_capacity => {
                entry.insert(KeyspaceSeries::new(keyspace_id.to_string(), now))
            }
            std::collections::hash_map::Entry::Vacant(_) => self
                .overflow
                .get_or_insert_with(|| KeyspaceSeries::new("other".to_owned(), now)),
        };
        series.last_active = now;
        series
    }
}

/// Each Ready in this unit gets at most one observation, and only if this unit
/// carries an ordinary marked log for the Ready's peer.
pub(super) fn marked_ready_keyspaces(unit: &PersistUnit) -> impl Iterator<Item = u32> + '_ {
    unit.readies.iter().filter_map(move |ready| {
        let mut marked = false;
        unit.raft_wb.read_peer_logs(ready.peer_id, |logs| {
            marked = logs.iter().any(|log| {
                log.e_type == EntryType::EntryNormal as u8
                    && ProposalContext::allows_independent_peer_persist(&[log.context])
            });
        });
        marked.then_some(ready.keyspace_id)
    })
}

#[cfg(test)]
mod tests {
    use prometheus::core::Collector;
    use raft_proto::eraftpb::Entry;
    use tikv_util::time::Instant as TikvInstant;

    use super::*;
    use crate::store::PersistReady;

    #[test]
    fn test_fair_queue_snapshots_clear_drained_queues_and_sum_overflow() {
        const FIRST_KEYSPACE: u32 = 2_000_000_000;
        let mut metrics = KeyspaceWriteMetrics::default();
        for id in FIRST_KEYSPACE..FIRST_KEYSPACE + MAX_KEYSPACES as u32 {
            metrics.observe_charge(id, 4096);
        }
        let overflow_a = FIRST_KEYSPACE + MAX_KEYSPACES as u32;
        let overflow_b = overflow_a + 1;
        metrics.observe_charge(overflow_a, 8192);
        metrics.observe_charge(overflow_b, 4096);
        let idle_at = metrics.series[&FIRST_KEYSPACE].last_active;
        metrics.observe_pending(
            [(FIRST_KEYSPACE + 1, 2), (overflow_a, 3), (overflow_b, 5)]
                .iter()
                .copied(),
        );
        assert_eq!(metrics.series.len(), MAX_KEYSPACES);
        assert_eq!(metrics.series[&FIRST_KEYSPACE].last_active, idle_at);
        assert_eq!(
            metrics.series[&FIRST_KEYSPACE]
                .fair
                .as_ref()
                .unwrap()
                .pending
                .get(),
            0
        );
        assert_eq!(
            metrics.series[&(FIRST_KEYSPACE + 1)]
                .fair
                .as_ref()
                .unwrap()
                .pending
                .get(),
            2
        );
        let overflow = metrics.overflow.as_ref().unwrap().fair.as_ref().unwrap();
        assert_eq!(overflow.pending.get(), 8);
        assert_eq!(overflow.charged.get(), 12288);
        metrics.observe_pending(std::iter::empty());
        assert_eq!(
            metrics
                .overflow
                .as_ref()
                .unwrap()
                .fair
                .as_ref()
                .unwrap()
                .pending
                .get(),
            0
        );
        assert_eq!(
            metrics.series[&(FIRST_KEYSPACE + 1)]
                .fair
                .as_ref()
                .unwrap()
                .pending
                .get(),
            0
        );

        // Expired ledgers release their label series and capacity. A new
        // keyspace gets an explicit label instead of being stuck in overflow.
        let now = Instant::now() + IO_FAIR_LEDGER_TTL + METRIC_SWEEP_INTERVAL;
        let fresh = metrics.get_series(overflow_b + 1, now);
        assert_eq!(fresh.label, (overflow_b + 1).to_string());
        assert_eq!(metrics.series.len(), 1);
        assert!(metrics.overflow.is_none());
        let exported = KEYSPACE_PENDING_UNITS.collect();
        assert!(exported[0].get_metric().iter().all(|metric| {
            metric.get_label().iter().all(|label| {
                label.get_value() != "other" && label.get_value() != FIRST_KEYSPACE.to_string()
            })
        }));
    }

    #[test]
    fn test_sampled_mixed_unit_attributes_only_readies_with_marked_writes() {
        let mut unit = PersistUnit {
            barrier_reason: Some(BarrierReason::Flush),
            keyspace_id: None,
            peer_id: None,
            readies: (1..=3)
                .map(|peer| PersistReady {
                    region_id: peer + 10,
                    peer_id: peer,
                    keyspace_id: peer as u32 + 20,
                    ready_number: 1,
                    _commit_idx: 1,
                    raft_messages: vec![],
                })
                .collect(),
            raft_wb: Default::default(),
            remove_dependents: vec![],
            raft_wb_entry_trackers: vec![],
            send_time: TikvInstant::now(),
        };
        for (peer, context) in [
            (1, ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec()),
            (2, vec![]),
        ] {
            unit.raft_wb.append_raft_log(
                peer,
                peer + 10,
                peer as u32 + 20,
                &Entry {
                    index: 1,
                    term: 1,
                    context: context.into(),
                    data: vec![1].into(),
                    ..Default::default()
                },
            );
        }
        assert_eq!(marked_ready_keyspaces(&unit).collect::<Vec<_>>(), [21]);
        unit.barrier_reason = None;
        assert_eq!(marked_ready_keyspaces(&unit).collect::<Vec<_>>(), [21]);
    }

    #[test]
    fn test_barrier_mvcc_bytes_count_only_retained_marked_payloads() {
        let mut unit = PersistUnit {
            barrier_reason: Some(BarrierReason::Flush),
            keyspace_id: None,
            peer_id: None,
            readies: vec![],
            raft_wb: Default::default(),
            remove_dependents: vec![],
            raft_wb_entry_trackers: vec![],
            send_time: TikvInstant::now(),
        };
        let marked = ProposalContext::INDEPENDENT_PEER_PERSIST.to_vec();
        for (index, term, context, data) in [
            (1, 1, marked.clone(), vec![1; 3]),
            (2, 1, marked, vec![2; 5]),
            (2, 2, vec![], vec![3; 11]),
        ] {
            unit.raft_wb.append_raft_log(
                10,
                10,
                1,
                &Entry {
                    index,
                    term,
                    context: context.into(),
                    data: data.into(),
                    ..Default::default()
                },
            );
        }
        assert_eq!(marked_mvcc_bytes(&unit), 3);
    }
}
