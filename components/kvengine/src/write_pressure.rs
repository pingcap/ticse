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

#[derive(Default, Debug)]
struct WorkState {
    next_id: u64,
    pending: BTreeMap<u64, Instant>,
    completed_peak: Duration,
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
        state.next_id = state
            .next_id
            .checked_add(1)
            .expect("write pressure id exhausted");
        let id = state.next_id;
        state.pending.insert(id, Instant::now());
        WorkTicket {
            _inner: Arc::new(TicketInner {
                tracker: self.clone(),
                id,
            }),
        }
    }

    /// Returns the outstanding batch count and the largest age observed since
    /// the last sample. Live stalled work remains visible without completions.
    pub fn sample(&self, now: Instant) -> (usize, Duration) {
        let mut state = self.0.lock().unwrap();
        let oldest = state
            .pending
            .first_key_value()
            .map_or(Duration::ZERO, |(_, start)| {
                now.saturating_duration_since(*start)
            });
        let peak = std::mem::take(&mut state.completed_peak).max(oldest);
        (state.pending.len(), peak)
    }
}

impl Drop for TicketInner {
    fn drop(&mut self) {
        let mut state = self.tracker.0.lock().unwrap();
        if let Some(start) = state.pending.remove(&self.id) {
            state.completed_peak = state.completed_peak.max(start.elapsed());
        }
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
    fn test_split_batch_remains_pending_until_all_parts_finish() {
        let tracker = WorkTracker::default();
        let ticket = tracker.start();
        let suffix = ticket.clone();
        drop(ticket);
        let (pending, age) = tracker.sample(Instant::now() + Duration::from_secs(1));
        assert_eq!(pending, 1);
        assert!(age >= Duration::from_secs(1));
        drop(suffix);
        assert_eq!(tracker.sample(Instant::now()).0, 0);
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
