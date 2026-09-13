// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store-local observations for foreground write admission. These observers do
//! not throttle engine work: committed work must always be allowed to finish.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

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
        }
    }

    fn sample(&mut self, now: Instant) -> WorkSample {
        let now = self.account_until(now);
        let oldest = self
            .pending
            .first_key_value()
            .map_or(Duration::ZERO, |(_, start)| now.duration_since(*start));
        let sample = WorkSample {
            pending: self.pending.len(),
            peak: std::mem::take(&mut self.completed_peak).max(oldest),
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
}

/// Shared by rfstore producers and the scheduler of one engine instance.
#[derive(Default, Debug)]
pub struct WritePressure {
    pub wal: WorkTracker,
    pub apply: WorkTracker,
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
        let mut sample = self.lsm.lock().unwrap();
        let generation = sample
            .as_ref()
            .map_or(1, |s| s.generation.saturating_add(1));
        *sample = Some(LsmPressure {
            generation,
            observed_at: Instant::now(),
            ratio,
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
        assert_eq!(sample.busy, Duration::from_millis(50));
        assert_eq!(sample.busy_ratio(), Some(0.5));
        let idle = state.sample(at + Duration::from_millis(200));
        assert_eq!(idle.peak, Duration::ZERO);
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
