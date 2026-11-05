// Copyright 2026 PingCAP, Inc.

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
}

#[derive(Clone, Copy)]
struct InFlight {
    sequence: u64,
    started: Instant,
    ordinary: bool,
}

/// Age of the current batch and its Store-local identity.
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
}

impl Default for RaftIoBatchObserver {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            observations: Mutex::default(),
        }
    }
}

impl RaftIoBatchObserver {
    fn elapsed_ns(&self, at: Instant) -> u64 {
        at.saturating_duration_since(self.origin).as_nanos() as u64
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
    ) -> Duration {
        let mut state = self.observations.lock().unwrap();
        let inflight = state.inflight.take().expect("persisted batch was selected");
        let start_ns = self.elapsed_ns(inflight.started);
        let end_ns = self.elapsed_ns(finished);
        let duration = finished.saturating_duration_since(inflight.started);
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
        }
        duration
    }

    /// Samples the last closed second and the current in-flight batch.
    pub fn snapshot(&self) -> RaftIoBatchSnapshot {
        let state = self.observations.lock().unwrap();
        let now = Instant::now();
        let now_ns = self.elapsed_ns(now);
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
    fn test_raft_io_batch_observer_counts_nonempty_batches_and_resets() {
        let observer = RaftIoBatchObserver::default();
        let now = Instant::now();
        observer.begin(now);
        assert!(observer.snapshot().inflight.is_some());
        let end = now + Duration::from_micros(200);
        assert_eq!(
            observer.persisted(end, SMALL_BATCH_BYTES, false, false, true),
            Duration::from_micros(200)
        );
        let start = end + Duration::from_micros(100);
        observer.begin(start);
        observer.mark_special();
        observer.persisted(start + Duration::from_micros(400), 1024, true, true, true);
        assert!(observer.snapshot().inflight.is_none());
        let window = observer.observations.lock().unwrap().window(0);
        assert_eq!(window.batches(), 1);
        assert_eq!(window.small_batches(), 1);
        assert_eq!(window.special_batches, 1);
        assert_eq!(window.backlogged_batches, 1);
        assert_eq!(window.selection_backlogged_batches, 0);
        assert!(window.busy_seconds() > 0.0);
        observer.reset();
        assert_eq!(observer.snapshot().generation, 1);
        assert_eq!(observer.observations.lock().unwrap().window(0).batches(), 0);
    }
}
