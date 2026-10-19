// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store-local observations for foreground write admission. These observers do
//! not throttle engine work: committed work must always be allowed to finish.

#[path = "write_pressure/raft_io.rs"]
mod raft_io;

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

pub use raft_io::{IoHistogram, RaftIoFeedback, RaftIoSample, RaftIoTicket};

/// Tracks a batch from enqueue through completion, including pauses. Cloning a
/// ticket when a batch is split retains the original start until both parts
/// end.
#[derive(Clone, Default, Debug)]
pub struct WorkTracker(Arc<Mutex<WorkState>>);

#[derive(Debug)]
struct WorkState {
    next_id: u64,
    pending: BTreeMap<u64, Instant>,
    completed_peak: Duration,
    completed_pressure_peak: Duration,
    last_batching_pause: Option<(Instant, Instant)>,
    sample_start: Instant,
    last_update: Instant,
    busy: Duration,
}

impl Default for WorkState {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            next_id: 0,
            pending: BTreeMap::new(),
            completed_peak: Duration::ZERO,
            completed_pressure_peak: Duration::ZERO,
            last_batching_pause: None,
            sample_start: now,
            last_update: now,
            busy: Duration::ZERO,
        }
    }
}

/// One sampling window. Busy time is the union of batch lifetimes, not their
/// sum and not disk utilization. Completed peaks remain visible even when the
/// queue happens to be empty at the sampling instant.
#[derive(Clone, Copy, Debug)]
pub struct WorkSample {
    pub pending: usize,
    pub peak: Duration,
    /// Peak age after excluding overlap with at most the most recent batching
    /// pause. Earlier pauses and time beyond its deadline still count as debt.
    pub pressure_peak: Duration,
    pub elapsed: Duration,
    pub busy: Duration,
}

impl WorkSample {
    /// Fraction of this window with at least one outstanding batch. An empty
    /// time window has no usable observation, rather than zero activity.
    pub fn busy_ratio(self) -> Option<f64> {
        (!self.elapsed.is_zero())
            .then(|| self.busy.as_nanos() as f64 / self.elapsed.as_nanos() as f64)
    }
}

impl WorkState {
    fn start(&mut self, now: Instant) -> u64 {
        let now = self.account_until(now);
        self.next_id = self
            .next_id
            .checked_add(1)
            .expect("write pressure id exhausted");
        self.pending.insert(self.next_id, now);
        self.next_id
    }

    // Producers take their timestamp under the lock. A sampler may have taken
    // its timestamp before waiting for that lock; never count an interval twice.
    fn account_until(&mut self, now: Instant) -> Instant {
        let now = now.max(self.last_update);
        if !self.pending.is_empty() {
            self.busy += now.duration_since(self.last_update);
        }
        self.last_update = now;
        now
    }

    fn finish(&mut self, id: u64, now: Instant) {
        let now = self.account_until(now);
        if let Some(start) = self.pending.remove(&id) {
            self.completed_peak = self.completed_peak.max(now.duration_since(start));
            self.completed_pressure_peak = self
                .completed_pressure_peak
                .max(self.pressure_age(start, now));
        }
    }

    fn record_batching_pause(&mut self, now: Instant, duration: Duration) {
        if !duration.is_zero() {
            let now = self.account_until(now);
            self.last_batching_pause = Some((now, now + duration));
        }
    }

    fn pressure_age(&self, start: Instant, now: Instant) -> Duration {
        let overlap = self
            .last_batching_pause
            .map_or(Duration::ZERO, |(from, to)| {
                now.min(to).saturating_duration_since(start.max(from))
            });
        now.duration_since(start).saturating_sub(overlap)
    }

    fn sample(&mut self, now: Instant) -> WorkSample {
        let now = self.account_until(now);
        // Subtracting overlap with one fixed interval preserves age order, so
        // the oldest ticket also has the largest pressure age. No queue scan.
        let oldest = self.pending.first_key_value().map(|(_, start)| *start);
        let pressure_peak = oldest.map_or(Duration::ZERO, |start| self.pressure_age(start, now));
        let sample = WorkSample {
            pending: self.pending.len(),
            peak: std::mem::take(&mut self.completed_peak)
                .max(oldest.map_or(Duration::ZERO, |start| now.duration_since(start))),
            pressure_peak: std::mem::take(&mut self.completed_pressure_peak).max(pressure_peak),
            elapsed: now.duration_since(self.sample_start),
            busy: std::mem::take(&mut self.busy),
        };
        self.sample_start = now;
        sample
    }
}

/// Lifetime of one observed batch. Its last owner records completion.
#[derive(Clone, Debug)]
pub struct WorkTicket {
    _inner: Arc<TicketInner>,
}

#[derive(Debug)]
struct TicketInner {
    tracker: WorkTracker,
    id: u64,
}

impl WorkTracker {
    /// Starts observing a batch before it is submitted to another queue.
    pub fn start(&self) -> WorkTicket {
        let mut state = self.0.lock().unwrap();
        let id = state.start(Instant::now());
        WorkTicket {
            _inner: Arc::new(TicketInner {
                tracker: self.clone(),
                id,
            }),
        }
    }

    /// Takes one window, including completed peaks and busy time. Live stalled
    /// work remains visible without completions. Use one sampler per tracker.
    pub fn sample(&self, now: Instant) -> WorkSample {
        self.0.lock().unwrap().sample(now)
    }

    /// Announces the single consumer's intentional batching sleep, immediately
    /// before sleeping. Only this bounded interval is excluded from pressure
    /// age; oversleep and backlog spanning earlier sleeps remain observable.
    /// Call only for actual, nonoverlapping sleeps, never from the sampler or
    /// merely on a configuration change. Raw ages and busy time are unchanged.
    pub fn record_batching_pause(&self, duration: Duration) {
        let mut state = self.0.lock().unwrap();
        state.record_batching_pause(Instant::now(), duration);
    }
}

impl Drop for TicketInner {
    fn drop(&mut self) {
        let mut state = self.tracker.0.lock().unwrap();
        state.finish(self.id, Instant::now());
    }
}

/// A fresh observation of LSM occupancy relative to configured soft limits.
/// A missing ratio means the engine has no usable threshold, not low pressure.
#[derive(Clone, Copy, Debug)]
pub struct LsmPressure {
    pub generation: u64,
    pub observed_at: Instant,
    pub ratio: Option<f64>,
    /// Store memtable pressure only; Region pressure remains scoped to its
    /// limiter.
    pub store_ratio: Option<f64>,
}

/// Shared by rfstore producers and the scheduler of one engine instance.
#[derive(Default, Debug)]
pub struct WritePressure {
    pub wal: WorkTracker,
    pub raft_io: RaftIoFeedback,
    pub apply: WorkTracker,
    pub follower: tikv_util::write_pressure::FollowerPressureFeedback,
    supported: AtomicBool,
    lsm: Mutex<Option<LsmPressure>>,
}

impl WritePressure {
    /// Called when rfstore installs both WAL and apply lifetime observers.
    pub fn attach_raftstore(&self) {
        self.supported.store(true, Ordering::Release);
    }

    /// Whether live WAL and apply observations are available on this engine.
    pub fn is_supported(&self) -> bool {
        self.supported.load(Ordering::Acquire)
    }

    /// Publishes one completed engine-usage collection without rescanning
    /// shards.
    pub fn record_lsm(&self, ratio: Option<f64>) {
        self.record_lsm_with_store(ratio, ratio);
    }

    /// Publish independent Store and Region pressure from the same collector
    /// pass.
    pub fn record_lsm_with_store(&self, ratio: Option<f64>, store_ratio: Option<f64>) {
        let mut sample = self.lsm.lock().unwrap();
        let generation = sample
            .as_ref()
            .map_or(1, |s| s.generation.saturating_add(1));
        *sample = Some(LsmPressure {
            generation,
            observed_at: Instant::now(),
            ratio,
            store_ratio,
        });
    }

    /// Reads the latest LSM sample without refreshing its age or generation.
    pub fn lsm(&self) -> Option<LsmPressure> {
        *self.lsm.lock().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_busy_time_counts_union_and_preserves_completed_peak() {
        let mut state = WorkState::default();
        let at = state.sample_start;
        let a = state.start(at + Duration::from_millis(10));
        let b = state.start(at + Duration::from_millis(20));
        state.finish(a, at + Duration::from_millis(40));
        state.finish(b, at + Duration::from_millis(60));
        let sample = state.sample(at + Duration::from_millis(100));
        assert_eq!(sample.pending, 0);
        assert_eq!(sample.peak, Duration::from_millis(40));
        assert_eq!(sample.pressure_peak, sample.peak);
        assert_eq!(sample.busy, Duration::from_millis(50));
        assert_eq!(sample.busy_ratio(), Some(0.5));
        let idle = state.sample(at + Duration::from_millis(200));
        assert_eq!(idle.peak, Duration::ZERO);
        assert_eq!(idle.pressure_peak, Duration::ZERO);
        assert_eq!(idle.busy_ratio(), Some(0.0));
    }

    #[test]
    fn test_stalled_work_is_busy_across_windows_without_completions() {
        let mut state = WorkState::default();
        let at = state.sample_start;
        let id = state.start(at);
        for i in 1..=10 {
            let elapsed = Duration::from_millis(100 * i);
            let sample = state.sample(at + elapsed);
            assert_eq!(sample.pending, 1);
            assert_eq!(sample.peak, elapsed);
            assert_eq!(sample.pressure_peak, elapsed);
            assert_eq!(sample.busy_ratio(), Some(1.0));
        }
        state.finish(id, at + Duration::from_millis(1050));
        let sample = state.sample(at + Duration::from_millis(1100));
        assert_eq!(sample.pending, 0);
        assert_eq!(sample.peak, Duration::from_millis(1050));
        assert_eq!(sample.busy_ratio(), Some(0.5));
    }

    #[test]
    fn test_multiple_completed_bursts_remain_visible_with_empty_sample_queue() {
        let mut state = WorkState::default();
        let at = state.sample_start;
        for i in 0..4 {
            let start = at + Duration::from_millis(25 * i);
            let id = state.start(start);
            state.finish(id, start + Duration::from_millis(20));
        }
        let sample = state.sample(at + Duration::from_millis(100));
        assert_eq!(sample.pending, 0);
        assert_eq!(sample.peak, Duration::from_millis(20));
        assert_eq!(sample.busy_ratio(), Some(0.8));
    }

    #[test]
    fn test_delayed_sampler_timestamp_cannot_double_count_busy_time() {
        let mut state = WorkState::default();
        let at = state.sample_start;
        assert_eq!(state.sample(at).busy_ratio(), None);
        let id = state.start(at);
        state.finish(id, at + Duration::from_millis(80));
        let sample = state.sample(at + Duration::from_millis(50));
        assert_eq!(sample.elapsed, Duration::from_millis(80));
        assert_eq!(sample.busy_ratio(), Some(1.0));
        assert_eq!(
            state.sample(at + Duration::from_millis(100)).busy_ratio(),
            Some(0.0)
        );
    }

    #[test]
    fn test_batching_pause_excludes_only_overlap_and_preserves_raw_work() {
        let mut state = WorkState::default();
        let base = state.sample_start;
        let at = |ms| base + Duration::from_millis(ms);
        let id = state.start(at(0));
        state.record_batching_pause(at(5), Duration::from_millis(50));
        for raw in [40, 55] {
            let sample = state.sample(at(raw));
            assert_eq!(sample.pending, 1);
            assert_eq!(sample.peak, Duration::from_millis(raw));
            assert_eq!(sample.pressure_peak, Duration::from_millis(5));
            assert_eq!(sample.busy_ratio(), Some(1.0));
        }
        state.finish(id, at(65));
        let completed = state.sample(at(100));
        assert_eq!(completed.pending, 0);
        assert_eq!(completed.peak, Duration::from_millis(65));
        assert_eq!(completed.pressure_peak, Duration::from_millis(15));
        assert_eq!(completed.busy, Duration::from_millis(10));
        assert_eq!(state.sample(at(200)).pressure_peak, Duration::ZERO);
    }

    #[test]
    fn test_batching_pause_does_not_discount_work_outside_its_interval() {
        let mut state = WorkState::default();
        let base = state.sample_start;
        let at = |ms| base + Duration::from_millis(ms);
        state.record_batching_pause(at(0), Duration::from_millis(50));
        let during = state.start(at(20));
        state.finish(during, at(60));
        let after = state.start(at(60));
        state.finish(after, at(90));
        let sample = state.sample(at(100));
        // Raw and pressure maxima may come from different completed batches.
        assert_eq!(sample.peak, Duration::from_millis(40));
        assert_eq!(sample.pressure_peak, Duration::from_millis(30));
        assert_eq!(sample.busy, Duration::from_millis(70));
    }

    #[test]
    fn test_expired_batching_pause_cannot_hide_stall_without_completions() {
        let mut state = WorkState::default();
        let base = state.sample_start;
        state.start(base);
        state.record_batching_pause(base, Duration::from_millis(50));
        for i in 1..=10 {
            let elapsed = Duration::from_millis(100 * i);
            let sample = state.sample(base + elapsed);
            assert_eq!(sample.pending, 1);
            assert_eq!(sample.peak, elapsed);
            assert_eq!(sample.pressure_peak, elapsed - Duration::from_millis(50));
            assert_eq!(sample.busy_ratio(), Some(1.0));
        }
    }

    #[test]
    fn test_backlog_spanning_batch_cycles_receives_only_one_pause_credit() {
        let mut state = WorkState::default();
        let base = state.sample_start;
        state.start(base);
        let pause = Duration::from_millis(50);
        for i in 0..10 {
            state.record_batching_pause(base + pause * i, pause);
            let sample = state.sample(base + pause * (i + 1));
            assert_eq!(sample.peak, pause * (i + 1));
            assert_eq!(sample.pressure_peak, pause * i);
            assert_eq!(sample.busy_ratio(), Some(1.0));
        }
    }

    #[test]
    fn test_later_batching_pause_cannot_erase_completed_pressure() {
        let mut state = WorkState::default();
        let base = state.sample_start;
        let at = |ms| base + Duration::from_millis(ms);
        let slow = state.start(at(0));
        state.finish(slow, at(40));
        state.record_batching_pause(at(50), Duration::from_millis(50));
        let queued = state.start(at(50));
        let sample = state.sample(at(100));
        assert_eq!(sample.peak, Duration::from_millis(50));
        assert_eq!(sample.pressure_peak, Duration::from_millis(40));
        state.finish(queued, at(100));
        let sample = state.sample(at(150));
        assert_eq!(sample.peak, Duration::from_millis(50));
        assert_eq!(sample.pressure_peak, Duration::ZERO);
    }

    #[test]
    fn test_changed_batching_duration_does_not_reprice_completed_work() {
        for (first, second) in [(50, 1), (1, 50)] {
            let mut state = WorkState::default();
            let base = state.sample_start;
            let at = |ms| base + Duration::from_millis(ms);
            state.record_batching_pause(at(0), Duration::from_millis(first));
            let a = state.start(at(0));
            state.finish(a, at(first + 1));
            state.record_batching_pause(at(first + 1), Duration::from_millis(second));
            let b = state.start(at(first + 1));
            state.finish(b, at(first + second + 2));
            let sample = state.sample(at(first + second + 2));
            assert_eq!(sample.peak, Duration::from_millis(first.max(second) + 1));
            assert_eq!(sample.pressure_peak, Duration::from_millis(1));
        }
    }

    #[test]
    fn test_pause_keeps_monotonic_sampling_and_zero_duration_is_noop() {
        let mut state = WorkState::default();
        let base = state.sample_start;
        let at = |ms| base + Duration::from_millis(ms);
        state.start(at(0));
        state.record_batching_pause(at(10), Duration::from_millis(50));
        let delayed = state.sample(at(5));
        assert_eq!(delayed.elapsed, Duration::from_millis(10));
        assert_eq!(delayed.pressure_peak, Duration::from_millis(10));
        assert_eq!(delayed.busy_ratio(), Some(1.0));
        state.record_batching_pause(at(60), Duration::ZERO);
        let sample = state.sample(at(65));
        assert_eq!(sample.pressure_peak, Duration::from_millis(15));
        assert_eq!(sample.busy, Duration::from_millis(55));
    }

    #[test]
    fn test_split_batch_remains_pending_until_all_parts_finish() {
        let tracker = WorkTracker::default();
        let ticket = tracker.start();
        let suffix = ticket.clone();
        drop(ticket);
        let sample = tracker.sample(Instant::now() + Duration::from_secs(1));
        assert_eq!(sample.pending, 1);
        assert!(sample.peak >= Duration::from_secs(1));
        drop(suffix);
        assert_eq!(tracker.sample(Instant::now()).pending, 0);
    }

    #[test]
    fn test_lsm_read_does_not_freshen_old_evidence() {
        let pressure = WritePressure::default();
        assert!(!pressure.is_supported());
        assert!(pressure.lsm().is_none());
        pressure.record_lsm(Some(1.5));
        let first = pressure.lsm().unwrap();
        let second = pressure.lsm().unwrap();
        assert_eq!(first.observed_at, second.observed_at);
        assert_eq!(first.generation, second.generation);
        pressure.record_lsm(None);
        assert_eq!(pressure.lsm().unwrap().generation, first.generation + 1);
        assert!(pressure.lsm().unwrap().ratio.is_none());
    }
}
