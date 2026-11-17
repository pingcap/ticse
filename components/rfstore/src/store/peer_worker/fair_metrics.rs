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
    local::LocalHistogram, register_histogram_vec, register_int_counter_vec, register_int_gauge,
    register_int_gauge_vec,
};
use raft_proto::eraftpb::EntryType;

use super::{BarrierReason, IO_FAIR_LEDGER_TTL, PersistUnit, ProposalContext, SelectionSample};

const MAX_KEYSPACES: usize = 64;
const OVERFLOW_KEYSPACE_LABEL: &str = "other";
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
    static ref BARRIER_MVCC_BYTES: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_barrier_mvcc_bytes_total",
        "Retained marked MVCC log payload bytes carried in selected ordering barriers.",
        &["reason"]
    )
    .unwrap();
    static ref KEYSPACE_MVCC_ENTRIES: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_keyspace_mvcc_entries_total",
        "Selected independently schedulable MVCC entries by observed fence blocking.",
        &["keyspace_id", "blocked"]
    )
    .unwrap();
    static ref KEYSPACE_BARRIER_WAIT: HistogramVec = register_histogram_vec!(
        "rfstore_io_fair_keyspace_barrier_wait_seconds",
        "Time from a missed fair selection to completion of the last preceding fence, per blocked MVCC unit.",
        &["keyspace_id"],
        exponential_buckets(0.000025, 2.0, 19).unwrap()
    )
    .unwrap();
    static ref KEYSPACE_SELECTIONS: IntCounterVec = register_int_counter_vec!(
        "rfstore_io_fair_keyspace_selections_total",
        "Sampled fair-queue selection outcomes by keyspace: present, blocked by a fence, or selected.",
        &["keyspace_id", "outcome"]
    )
    .unwrap();
    static ref KEYSPACE_HEAD_COST: HistogramVec = register_histogram_vec!(
        "rfstore_io_fair_keyspace_head_cost_bytes",
        "Sampled charged cost of a keyspace queue head when the selection started.",
        &["keyspace_id"],
        exponential_buckets(1024.0, 2.0, 18).unwrap()
    )
    .unwrap();
    static ref KEYSPACE_THROUGHPUT: IntGaugeVec = register_int_gauge_vec!(
        "rfstore_io_fair_keyspace_throughput_bytes",
        "Cumulative charged bytes, the fair queue virtual time, per explicitly tracked keyspace at the last sample.",
        &["keyspace_id"]
    )
    .unwrap();
    static ref MAX_THROUGHPUT: IntGauge = register_int_gauge!(
        "rfstore_io_fair_max_throughput_bytes",
        "Largest cumulative charged virtual time among keyspaces at the last sample."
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
        "Selected bytes in a nonempty fair batch when the winning unit exceeds its remaining capacity, before acting on that unit.",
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

pub(super) fn observe_barrier(unit: &PersistUnit) {
    let reason = unit
        .barrier_reason
        .unwrap_or(BarrierReason::KeyspaceChange)
        .as_str();
    BARRIERS_BY_REASON.with_label_values(&[reason]).inc();
    BARRIER_MVCC_BYTES
        .with_label_values(&[reason])
        .inc_by(marked_mvcc_bytes(unit));
}

fn marked_mvcc_bytes(unit: &PersistUnit) -> u64 {
    unit.raft_wb
        .raft_logs()
        .filter(|log| {
            log.e_type == EntryType::EntryNormal as u8
                && ProposalContext::is_independent_mvcc(&[log.context])
        })
        .map(|log| log.data.len() as u64)
        .sum()
}

struct FairSeries {
    pending: IntGauge,
    charged: IntCounter,
    snapshot: usize,
}

struct SelectionSeries {
    present: IntCounter,
    fenced: IntCounter,
    selected: IntCounter,
    head_cost: Histogram,
    virtual_time: Option<IntGauge>,
}

struct KeyspaceSeries {
    label: String,
    fair: Option<FairSeries>,
    barrier: Option<(IntCounter, IntCounter, Histogram)>,
    io_stage: Option<(Histogram, Histogram)>,
    selection: Option<SelectionSeries>,
    last_active: Instant,
}

impl KeyspaceSeries {
    fn new(label: String, now: Instant) -> Self {
        Self {
            fair: None,
            barrier: None,
            io_stage: None,
            selection: None,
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
        if self.io_stage.is_some() {
            let _ = KEYSPACE_IO_STAGE.remove_label_values(&[&self.label, "queue"]);
            let _ = KEYSPACE_IO_STAGE.remove_label_values(&[&self.label, "persist"]);
        }
        if let Some(selection) = &self.selection {
            for outcome in ["present", "blocked", "selected"] {
                let _ = KEYSPACE_SELECTIONS.remove_label_values(&[&self.label, outcome]);
            }
            let _ = KEYSPACE_HEAD_COST.remove_label_values(&[&self.label]);
            if selection.virtual_time.is_some() {
                let _ = KEYSPACE_THROUGHPUT.remove_label_values(&[&self.label]);
            }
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

    pub(super) fn observe(&mut self, unit: &PersistUnit, wait: Option<Duration>) {
        let (Some(keyspace_id), Some(peer_id)) = (unit.keyspace_id, unit.peer_id) else {
            return;
        };
        let mut entries = 0;
        unit.raft_wb.read_peer_logs(peer_id, |logs| {
            entries = logs
                .iter()
                .filter(|log| ProposalContext::is_independent_mvcc(&[log.context]))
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

    /// Records one sampled selection round: every candidate head, the winner,
    /// and the resulting virtual times. Candidates and the winner come from the
    /// same pop, so their counts are comparable.
    pub(super) fn observe_selection_sample(&mut self, sample: &SelectionSample) {
        let now = Instant::now();
        for &(keyspace_id, head_cost, throughput, blocked) in &sample.candidates {
            let series = self.get_series(keyspace_id, now);
            let label = &series.label;
            let selection = series.selection.get_or_insert_with(|| SelectionSeries {
                present: KEYSPACE_SELECTIONS.with_label_values(&[label, "present"]),
                fenced: KEYSPACE_SELECTIONS.with_label_values(&[label, "blocked"]),
                selected: KEYSPACE_SELECTIONS.with_label_values(&[label, "selected"]),
                head_cost: KEYSPACE_HEAD_COST.with_label_values(&[label]),
                // Virtual time belongs to one queue and has no overflow aggregate.
                virtual_time: (label.as_str() != OVERFLOW_KEYSPACE_LABEL)
                    .then(|| KEYSPACE_THROUGHPUT.with_label_values(&[label])),
            });
            selection.present.inc();
            selection.head_cost.observe(head_cost as f64);
            if blocked {
                selection.fenced.inc();
            }
            let won = sample.winner == Some(keyspace_id);
            if won {
                selection.selected.inc();
            }
            if let Some(virtual_time) = &selection.virtual_time {
                virtual_time.set(if won {
                    sample.winner_throughput as i64
                } else {
                    throughput as i64
                });
            }
        }
        MAX_THROUGHPUT.set(sample.max_throughput as i64);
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
            std::collections::hash_map::Entry::Vacant(_) => {
                self.overflow.get_or_insert_with(|| {
                    KeyspaceSeries::new(OVERFLOW_KEYSPACE_LABEL.to_owned(), now)
                })
            }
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
                    && ProposalContext::is_independent_mvcc(&[log.context])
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

    use super::{super::DeliveryTiming, *};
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
    fn test_sampled_selection_omits_overflow_virtual_time() {
        const FIRST_KEYSPACE: u32 = 2_100_000_000;
        let overflow_a = FIRST_KEYSPACE + MAX_KEYSPACES as u32;
        let overflow_b = overflow_a + 1;
        let mut metrics = KeyspaceWriteMetrics::default();
        let now = Instant::now();
        for id in FIRST_KEYSPACE..overflow_a {
            metrics.get_series(id, now);
        }
        metrics.observe_selection_sample(&SelectionSample {
            candidates: vec![
                (FIRST_KEYSPACE, 4096, 16_384, false),
                (overflow_a, 4096, 4096, false),
                (overflow_b, 8192, 8192, true),
            ],
            winner: Some(overflow_a),
            winner_throughput: 8192,
            max_throughput: 16_384,
        });

        let tracked = metrics.series[&FIRST_KEYSPACE].selection.as_ref().unwrap();
        assert_eq!(tracked.virtual_time.as_ref().unwrap().get(), 16_384);
        let overflow = metrics
            .overflow
            .as_ref()
            .unwrap()
            .selection
            .as_ref()
            .unwrap();
        assert_eq!(overflow.present.get(), 2);
        assert_eq!(overflow.fenced.get(), 1);
        assert_eq!(overflow.selected.get(), 1);
        assert_eq!(overflow.head_cost.get_sample_count(), 2);
        assert!(overflow.virtual_time.is_none());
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
                    io_metrics_role: None,
                })
                .collect(),
            raft_wb: Default::default(),
            remove_dependents: vec![],
            raft_wb_entry_trackers: vec![],
            send_time: TikvInstant::now(),
            delivery: DeliveryTiming::default(),
            metric_keyspace: None,
            io_sample: None,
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
            delivery: DeliveryTiming::default(),
            metric_keyspace: None,
            io_sample: None,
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
