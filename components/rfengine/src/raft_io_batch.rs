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

//! Bounded observations published by the local Raft IO worker.

use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

const KEEP_WINDOWS: usize = 2;
const SMALL_BATCH_BYTES: usize = 64 * 1024;
const SECOND_NS: u64 = 1_000_000_000;
const BOUNDS_US: [u64; 26] = [
    20, 50, 100, 200, 300, 500, 750, 1000, 1250, 1500, 2000, 2500, 3000, 4000, 5000, 6000, 8000,
    10_000, 12_500, 16_000, 20_000, 32_000, 64_000, 128_000, 256_000, 1_000_000,
];

#[derive(Clone, Copy, Default)]
struct BatchHistogram {
    bins: [u64; BOUNDS_US.len() + 1],
    count: u64,
    max_us: u64,
}

impl BatchHistogram {
    fn observe(&mut self, duration: Duration) {
        let us = duration.as_micros().min(u64::MAX as u128) as u64;
        self.bins[BOUNDS_US.partition_point(|upper| *upper < us)] += 1;
        self.count += 1;
        self.max_us = self.max_us.max(us);
    }

    fn merge(&mut self, other: Self) {
        for (dst, count) in self.bins.iter_mut().zip(other.bins) {
            *dst += count;
        }
        self.count += other.count;
        self.max_us = self.max_us.max(other.max_us);
    }

    fn p95(&self) -> Option<Duration> {
        if self.count == 0 {
            return None;
        }
        let rank = self.count as f64 * 0.95;
        let (mut seen, mut lower) = (0, 0);
        for (i, count) in self.bins.iter().enumerate() {
            let upper = BOUNDS_US.get(i).copied().unwrap_or(self.max_us);
            if (seen + count) as f64 >= rank {
                let fraction = (rank - seen as f64) / *count as f64;
                let estimate = lower as f64 + fraction * (upper - lower) as f64;
                return Some(Duration::from_micros(estimate.ceil() as u64));
            }
            seen += count;
            lower = upper;
        }
        unreachable!("histogram count must equal the sum of its bins")
    }
}

/// Statistics for one completed second, or a sum of adjacent seconds.
#[derive(Clone, Copy, Default)]
pub struct RaftIoBatchWindow {
    ordinary: BatchHistogram,
    small: BatchHistogram,
    busy_ns: u64,
    /// A barrier may share the same physical batch with ordinary writes.
    pub special_batches: u64,
    /// Ordinary batches with queued work at the end of selection or persist.
    pub backlogged_batches: u64,
    /// Ordinary batches that left work behind when selection ended.
    pub selection_backlogged_batches: u64,
    /// Longest wait from enqueue to selection among units in ordinary batches.
    pub selected_queue_age: Duration,
    /// Nanoseconds of this second covered by an active WAL compaction.
    compaction_overlap_ns: u64,
}

#[cfg(feature = "testexport")]
impl RaftIoBatchWindow {
    /// Builds a deterministic window for cross-crate tests.
    ///
    /// This is compiled only with the `testexport` feature. Production code
    /// must keep constructing windows through the local observer.
    #[allow(clippy::too_many_arguments)]
    pub fn test_window(
        ordinary: &[Duration],
        small: &[Duration],
        special_batches: u64,
        backlogged_batches: u64,
        selection_backlogged_batches: u64,
        busy: Duration,
        compaction_overlap: Duration,
    ) -> Self {
        let mut window = Self::default();
        for duration in ordinary {
            window.ordinary.observe(*duration);
        }
        for duration in small {
            window.small.observe(*duration);
        }
        window.special_batches = special_batches;
        window.backlogged_batches = backlogged_batches;
        window.selection_backlogged_batches = selection_backlogged_batches;
        window.busy_ns = busy.as_nanos().min(u64::MAX as u128) as u64;
        window.compaction_overlap_ns = compaction_overlap.as_nanos().min(u64::MAX as u128) as u64;
        window
    }
}

impl RaftIoBatchWindow {
    /// Merges consecutive windows without averaging percentiles.
    pub fn merge(&mut self, other: Self) {
        self.ordinary.merge(other.ordinary);
        self.small.merge(other.small);
        self.busy_ns += other.busy_ns;
        self.special_batches += other.special_batches;
        self.backlogged_batches += other.backlogged_batches;
        self.selection_backlogged_batches += other.selection_backlogged_batches;
        self.selected_queue_age = self.selected_queue_age.max(other.selected_queue_age);
        self.compaction_overlap_ns += other.compaction_overlap_ns;
    }

    /// Number of completed ordinary physical batches.
    pub fn batches(&self) -> u64 {
        self.ordinary.count
    }

    /// Number of ordinary batches with at most 64 KiB of estimated data.
    pub fn small_batches(&self) -> u64 {
        self.small.count
    }

    /// P95 of ordinary physical batches, across all sizes.
    pub fn p95(&self) -> Option<Duration> {
        self.ordinary.p95()
    }

    /// P95 for the small-batch reference population.
    pub fn small_p95(&self) -> Option<Duration> {
        self.small.p95()
    }

    /// Time the worker spent in physical batches during the window.
    pub fn busy_seconds(&self) -> f64 {
        self.busy_ns as f64 / SECOND_NS as f64
    }

    /// Portion of this second covered by an active WAL compaction.
    ///
    /// This is observation only: it records whether the window overlapped
    /// background compaction, including its read, encode, write and sync work.
    pub fn compaction_overlap_seconds(&self) -> f64 {
        self.compaction_overlap_ns as f64 / SECOND_NS as f64
    }
}

#[derive(Clone, Copy)]
struct InFlight {
    sequence: u64,
    started: Instant,
    ordinary: bool,
}

/// Age of the current batch and its Store-local identity.
#[derive(Clone, Copy)]
pub struct RaftIoInFlightBatch {
    /// Monotonic sequence used to avoid repeatedly reacting to one stalled
    /// write.
    pub sequence: u64,
    /// Time since selection of the first write-bearing unit.
    pub age: Duration,
    /// Whether the batch currently contains only ordinary units.
    pub ordinary: bool,
}

/// A bounded snapshot. The in-flight age keeps advancing while persist is
/// blocked. The sequence is local state for deduplication, never a label.
#[derive(Clone, Copy)]
pub struct RaftIoBatchSnapshot {
    /// Changes when worker configuration invalidates the observation history.
    pub generation: u64,
    /// ID of the second currently in progress.
    pub second: u64,
    /// The immediately preceding second, once a full second has passed.
    pub closed: Option<RaftIoBatchWindow>,
    /// Sequence and current age of the batch selected by this worker.
    pub inflight: Option<RaftIoInFlightBatch>,
}

#[derive(Default)]
struct BatchObservations {
    generation: u64,
    sequence: u64,
    inflight: Option<InFlight>,
    windows: [(u64, RaftIoBatchWindow); KEEP_WINDOWS],
    compacting: bool,
    /// Origin-relative time already attributed to compaction activity.
    compaction_accounted_ns: u64,
}

impl BatchObservations {
    fn window(&self, second: u64) -> RaftIoBatchWindow {
        let (id, window) = self.windows[second as usize % KEEP_WINDOWS];
        if id == second {
            window
        } else {
            RaftIoBatchWindow::default()
        }
    }

    fn window_mut(&mut self, second: u64) -> &mut RaftIoBatchWindow {
        let (id, window) = &mut self.windows[second as usize % KEEP_WINDOWS];
        if *id != second {
            *id = second;
            *window = RaftIoBatchWindow::default();
        }
        window
    }
}

/// Shared by the worker and StoreLimiter. Locks cover only bounded bookkeeping
/// and are released before merge, persistence, or controller work.
pub struct RaftIoBatchObserver {
    origin: Instant,
    observations: Mutex<BatchObservations>,
    #[cfg(feature = "testexport")]
    test_snapshot: Mutex<Option<RaftIoBatchSnapshot>>,
}

impl Default for RaftIoBatchObserver {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            observations: Mutex::default(),
            #[cfg(feature = "testexport")]
            test_snapshot: Mutex::default(),
        }
    }
}

impl RaftIoBatchObserver {
    fn elapsed_ns(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.origin).as_nanos() as u64
    }

    /// Marks the beginning or end of background WAL compaction.
    ///
    /// The observer only records overlap; it never gates learning or pressure
    /// decisions. Time between calls is attributed to the seconds it covers.
    pub fn set_compacting(&self, compacting: bool) {
        let mut state = self.observations.lock().unwrap();
        let now_ns = self.elapsed_ns(Instant::now());
        self.account_compaction(&mut state, now_ns);
        state.compacting = compacting;
        state.compaction_accounted_ns = state.compaction_accounted_ns.max(now_ns);
    }

    #[cfg(test)]
    fn set_compacting_at(&self, at: Instant, compacting: bool) {
        let mut state = self.observations.lock().unwrap();
        let now_ns = self.elapsed_ns(at);
        self.account_compaction(&mut state, now_ns);
        state.compacting = compacting;
        state.compaction_accounted_ns = state.compaction_accounted_ns.max(now_ns);
    }

    #[cfg(test)]
    fn account_compaction_at(&self, at: Instant) {
        let mut state = self.observations.lock().unwrap();
        let now_ns = self.elapsed_ns(at);
        self.account_compaction(&mut state, now_ns);
    }

    #[cfg(test)]
    fn window_overlap_seconds(&self, second: u64) -> f64 {
        let state = self.observations.lock().unwrap();
        state.window(second).compaction_overlap_seconds()
    }

    fn account_compaction(&self, state: &mut BatchObservations, now_ns: u64) {
        // `persisted` carries the batch completion instant, which may predate a
        // snapshot that already accounted this observer. Never move the cursor
        // backwards: the already covered interval would be counted twice.
        if now_ns <= state.compaction_accounted_ns {
            return;
        }
        let start = state.compaction_accounted_ns;
        if state.compacting {
            let last = now_ns / SECOND_NS;
            let first = (start / SECOND_NS).max(last.saturating_sub(KEEP_WINDOWS as u64 - 1));
            for second in first..=last {
                state.window_mut(second).compaction_overlap_ns += overlap_ns(start, now_ns, second);
            }
        }
        state.compaction_accounted_ns = now_ns;
    }

    /// Publishes the selection time of the first write-bearing unit.
    pub fn begin(&self, started: Instant) {
        let mut state = self.observations.lock().unwrap();
        debug_assert!(state.inflight.is_none());
        state.sequence += 1;
        state.inflight = Some(InFlight {
            sequence: state.sequence,
            started,
            ordinary: true,
        });
    }

    /// Excludes the batch from ordinary pressure evidence when it takes a
    /// barrier.
    pub fn mark_special(&self) {
        if let Some(batch) = &mut self.observations.lock().unwrap().inflight {
            batch.ordinary = false;
        }
    }

    /// Records a successful physical persist once and clears the active batch.
    pub fn persisted(
        &self,
        finished: Instant,
        estimated_bytes: usize,
        special: bool,
        queued_after_selection: bool,
        queued_at_return: bool,
        selected_queue_age: Duration,
    ) -> Duration {
        let mut state = self.observations.lock().unwrap();
        let inflight = state.inflight.take().expect("persisted batch was selected");
        let start_ns = self.elapsed_ns(inflight.started);
        let end_ns = self.elapsed_ns(finished);
        let duration = finished.saturating_duration_since(inflight.started);
        self.account_compaction(&mut state, end_ns);
        // Assign the completion while holding the observation lock so it
        // cannot be added to a closed window after that window was sampled.
        let second = self.origin.elapsed().as_secs();
        for slot in (start_ns / SECOND_NS).max(second.saturating_sub(KEEP_WINDOWS as u64 - 1))
            ..=end_ns / SECOND_NS
        {
            state.window_mut(slot).busy_ns += overlap_ns(start_ns, end_ns, slot);
        }
        let window = state.window_mut(second);
        if special {
            window.special_batches += 1;
        } else {
            window.ordinary.observe(duration);
            if estimated_bytes <= SMALL_BATCH_BYTES {
                window.small.observe(duration);
            }
            window.backlogged_batches += u64::from(queued_after_selection || queued_at_return);
            window.selection_backlogged_batches += u64::from(queued_after_selection);
            window.selected_queue_age = window.selected_queue_age.max(selected_queue_age);
        }
        duration
    }

    /// Reads the ordinary batch evidence produced by a test IO worker.
    #[cfg(feature = "testexport")]
    pub fn test_observed_window(&self) -> RaftIoBatchWindow {
        let state = self.observations.lock().unwrap();
        let mut observed = RaftIoBatchWindow::default();
        for (_, window) in state.windows {
            observed.merge(window);
        }
        observed
    }

    /// Replays a closed window at the test's sampling cadence.
    #[cfg(feature = "testexport")]
    pub fn test_replay_window(&self, second: u64, closed: RaftIoBatchWindow) {
        let generation = self.observations.lock().unwrap().generation;
        *self.test_snapshot.lock().unwrap() = Some(RaftIoBatchSnapshot {
            generation,
            second,
            closed: Some(closed),
            inflight: None,
        });
    }

    /// Samples the last closed second and the current in-flight batch.
    pub fn snapshot(&self) -> RaftIoBatchSnapshot {
        #[cfg(feature = "testexport")]
        if let Some(snapshot) = *self.test_snapshot.lock().unwrap() {
            return snapshot;
        }
        let mut state = self.observations.lock().unwrap();
        let now = Instant::now();
        let now_ns = self.elapsed_ns(now);
        self.account_compaction(&mut state, now_ns);
        let second = now_ns / SECOND_NS;
        let closed = second.checked_sub(1).map(|slot| {
            let mut window = state.window(slot);
            if let Some(batch) = state.inflight {
                window.busy_ns += overlap_ns(self.elapsed_ns(batch.started), now_ns, slot);
            }
            window
        });
        RaftIoBatchSnapshot {
            generation: state.generation,
            second,
            closed,
            inflight: state.inflight.map(|batch| RaftIoInFlightBatch {
                sequence: batch.sequence,
                age: now.saturating_duration_since(batch.started),
                ordinary: batch.ordinary,
            }),
        }
    }

    /// Invalidates windows after a change in the worker's batch settings.
    pub fn reset(&self) {
        let mut state = self.observations.lock().unwrap();
        state.generation += 1;
        state.inflight = None;
        state.windows = Default::default();
        state.compaction_accounted_ns = self.elapsed_ns(Instant::now());
    }
}

fn overlap_ns(start: u64, end: u64, second: u64) -> u64 {
    let window_start = second * SECOND_NS;
    end.min(window_start + SECOND_NS)
        .saturating_sub(start.max(window_start))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compaction_overlap_cursor_never_rewinds() {
        let observer = RaftIoBatchObserver::default();
        let origin = observer.origin;
        observer.set_compacting_at(origin, true);
        observer.account_compaction_at(origin + Duration::from_millis(800));
        // A persisted() call may carry a completion instant already covered.
        observer.account_compaction_at(origin + Duration::from_millis(700));
        observer.account_compaction_at(origin + Duration::from_millis(1000));
        observer.set_compacting_at(origin + Duration::from_millis(1000), false);
        let overlap = observer.window_overlap_seconds(0);
        assert!((0.95..=1.01).contains(&overlap), "overlap {}", overlap);
    }

    #[test]
    fn test_compaction_overlap_is_attributed_to_the_closed_window() {
        let observer = RaftIoBatchObserver::default();
        observer.set_compacting(true);
        std::thread::sleep(Duration::from_millis(120));
        observer.set_compacting(false);
        std::thread::sleep(Duration::from_millis(950));
        let closed = observer.snapshot().closed.expect("a full first second");
        let overlap = closed.compaction_overlap_seconds();
        assert!((0.10..=0.35).contains(&overlap), "overlap {}", overlap);
    }

    #[test]
    fn test_compaction_overlap_stays_zero_without_compaction() {
        let observer = RaftIoBatchObserver::default();
        observer.set_compacting(false);
        std::thread::sleep(Duration::from_millis(1050));
        let closed = observer.snapshot().closed.expect("a full first second");
        assert_eq!(closed.compaction_overlap_seconds(), 0.0);
    }

    #[test]
    fn test_raft_io_batch_observer_counts_nonempty_batches_and_resets() {
        let observer = RaftIoBatchObserver::default();
        let now = Instant::now();
        observer.begin(now);
        assert!(observer.snapshot().inflight.is_some());
        let end = now + Duration::from_micros(200);
        assert_eq!(
            observer.persisted(
                end,
                SMALL_BATCH_BYTES,
                false,
                false,
                true,
                Duration::from_millis(35),
            ),
            Duration::from_micros(200)
        );
        let start = end + Duration::from_micros(100);
        observer.begin(start);
        observer.mark_special();
        observer.persisted(
            start + Duration::from_micros(400),
            1024,
            true,
            true,
            true,
            Duration::from_secs(1),
        );
        assert!(observer.snapshot().inflight.is_none());
        let window = observer.observations.lock().unwrap().window(0);
        assert_eq!(window.batches(), 1);
        assert_eq!(window.small_batches(), 1);
        assert_eq!(window.special_batches, 1);
        assert_eq!(window.backlogged_batches, 1);
        assert_eq!(window.selection_backlogged_batches, 0);
        assert_eq!(window.selected_queue_age, Duration::from_millis(35));
        assert!(window.busy_seconds() > 0.0);
        observer.reset();
        assert_eq!(observer.snapshot().generation, 1);
        assert_eq!(observer.observations.lock().unwrap().window(0).batches(), 0);
    }
}
