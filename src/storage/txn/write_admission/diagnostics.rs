// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Opt-in timing around admission work, never part of admission decisions.
//! Publish lock measurements only after releasing the measured mutex.

use std::{
    ops::{Deref, DerefMut},
    time::Instant,
};

use lazy_static::lazy_static;
use parking_lot::{Mutex, MutexGuard};
use prometheus::{Histogram, exponential_buckets, register_histogram_vec};

/// Fixed controller call sites; tenant IDs are deliberately not lock labels.
#[derive(Clone, Copy)]
pub enum Operation {
    Observe,
    Submit,
    Poll,
    Pressure,
    Complete,
    Config,
    Wakeup,
    Memory,
    Close,
}
const OPERATIONS: [&str; 9] = [
    "observe", "submit", "poll", "pressure", "complete", "config", "wakeup", "memory", "close",
];

/// Fixed background-loop boundaries. Notify duration is coalesced event
/// latency, not a per-request runnable-time measurement.
#[derive(Clone, Copy)]
pub enum Phase {
    Sample,
    Feedback,
    Metrics,
    Dispatch,
    Drain,
    Notify,
}
const PHASES: [&str; 6] = [
    "sample",
    "feedback",
    "metrics",
    "dispatch",
    "drain",
    "notify_to_resume",
];

lazy_static! {
    static ref LOCK_TIMES: [[Histogram; 2]; 9] = {
        let family = register_histogram_vec!(
            "tikv_storage_write_admission_controller_lock_seconds",
            "Opt-in controller mutex wait and hold; observations published after unlock",
            &["operation", "phase"],
            exponential_buckets(0.000001, 2.0, 22).unwrap()
        )
        .unwrap();
        OPERATIONS.map(|op| ["wait", "hold"].map(|phase| family.with_label_values(&[op, phase])))
    };
    static ref LOOP_TIMES: [Histogram; 6] = {
        let family = register_histogram_vec!(
            "tikv_storage_write_admission_loop_duration_seconds",
            "Opt-in admission loop phases; notify measures earliest coalesced notification to notify-branch resumption",
            &["phase"], exponential_buckets(0.000001, 2.0, 22).unwrap()
        ).unwrap();
        PHASES.map(|phase| family.with_label_values(&[phase]))
    };
}

/// Optional phase timer; disabled diagnostics performs no clock reads.
pub struct Timer {
    phase: Phase,
    started: Option<Instant>,
}
impl Timer {
    /// Start a phase timer only when detailed diagnostics are enabled.
    pub fn new(phase: Phase, enabled: bool) -> Self {
        Self {
            phase,
            started: enabled.then(Instant::now),
        }
    }
}
impl Drop for Timer {
    fn drop(&mut self) {
        if let Some(started) = self.started {
            record(self.phase, started.elapsed().as_secs_f64());
        }
    }
}
/// Record a completed phase in seconds; callers gate detailed diagnostics.
pub fn record(phase: Phase, seconds: f64) {
    LOOP_TIMES[phase as usize].observe(seconds);
}

/// A guard that releases its mutex before publishing the diagnostic samples.
pub struct Guard<'a, T> {
    guard: Option<MutexGuard<'a, T>>,
    timing: Option<(Operation, Instant, Instant)>,
}
/// Acquire the controller mutex, publishing enabled wait/hold timing after
/// unlock.
pub fn lock<T>(mutex: &Mutex<T>, operation: Operation, enabled: bool) -> Guard<'_, T> {
    let before = enabled.then(Instant::now);
    let guard = mutex.lock();
    let timing = before.map(|before| (operation, before, Instant::now()));
    Guard {
        guard: Some(guard),
        timing,
    }
}
impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.guard.as_ref().unwrap()
    }
}
impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        self.guard.as_mut().unwrap()
    }
}
impl<T> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        let hold = self.timing.map(|(_, _, acquired)| acquired.elapsed());
        drop(self.guard.take());
        if let Some((operation, before, acquired)) = self.timing {
            let histograms = &LOCK_TIMES[operation as usize];
            histograms[0].observe(acquired.duration_since(before).as_secs_f64());
            histograms[1].observe(hold.unwrap().as_secs_f64());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_timed_guard_releases_lock_and_records_each_phase_once() {
        let mutex = Mutex::new(0);
        let histograms = &LOCK_TIMES[Operation::Config as usize];
        let before = histograms[0].get_sample_count();
        {
            let mut guard = lock(&mutex, Operation::Config, true);
            *guard += 1;
            assert!(mutex.try_lock().is_none());
        }
        assert_eq!(*mutex.try_lock().unwrap(), 1);
        assert!(histograms[0].get_sample_count() > before);
        let guard = lock(&mutex, Operation::Config, false);
        assert!(guard.timing.is_none());
    }
}
