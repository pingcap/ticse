// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::VecDeque,
    sync::{Mutex, MutexGuard},
};

use super::metrics;

const DEFAULT_PRESSURE_WINDOW: usize = 5;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum HottestResource {
    SchedulerCpu,
    RaftWorkerCpu,
    Wal,
    ApplyWorkerCpu,
    Memtable,
}

impl HottestResource {
    pub const fn all() -> [HottestResource; 5] {
        [
            HottestResource::SchedulerCpu,
            HottestResource::RaftWorkerCpu,
            HottestResource::Wal,
            HottestResource::ApplyWorkerCpu,
            HottestResource::Memtable,
        ]
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            HottestResource::SchedulerCpu => "scheduler_cpu",
            HottestResource::RaftWorkerCpu => "raft_worker_cpu",
            HottestResource::Wal => "wal",
            HottestResource::ApplyWorkerCpu => "apply_worker_cpu",
            HottestResource::Memtable => "memtable",
        }
    }

    pub const fn as_index(self) -> usize {
        match self {
            HottestResource::SchedulerCpu => 0,
            HottestResource::RaftWorkerCpu => 1,
            HottestResource::Wal => 2,
            HottestResource::ApplyWorkerCpu => 3,
            HottestResource::Memtable => 4,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PressureSignals {
    pub scheduler_cpu: f64,
    pub raft_worker_cpu: f64,
    pub wal_pressure: f64,
    pub apply_worker_cpu: f64,
    pub memtable_pressure: f64,
}

impl Default for PressureSignals {
    fn default() -> Self {
        PressureSignals {
            scheduler_cpu: 0.0,
            raft_worker_cpu: 0.0,
            wal_pressure: 0.0,
            apply_worker_cpu: 0.0,
            memtable_pressure: 0.0,
        }
    }
}

impl PressureSignals {
    pub fn unavailable() -> Self {
        PressureSignals {
            scheduler_cpu: f64::NAN,
            raft_worker_cpu: f64::NAN,
            wal_pressure: f64::NAN,
            apply_worker_cpu: f64::NAN,
            memtable_pressure: f64::NAN,
        }
    }

    pub fn new(
        scheduler_cpu: f64,
        raft_worker_cpu: f64,
        wal_pressure: f64,
        apply_worker_cpu: f64,
        memtable_pressure: f64,
    ) -> Self {
        PressureSignals {
            scheduler_cpu,
            raft_worker_cpu,
            wal_pressure,
            apply_worker_cpu,
            memtable_pressure,
        }
    }

    pub fn get(&self, resource: HottestResource) -> f64 {
        match resource {
            HottestResource::SchedulerCpu => self.scheduler_cpu,
            HottestResource::RaftWorkerCpu => self.raft_worker_cpu,
            HottestResource::Wal => self.wal_pressure,
            HottestResource::ApplyWorkerCpu => self.apply_worker_cpu,
            HottestResource::Memtable => self.memtable_pressure,
        }
    }

    fn set(&mut self, resource: HottestResource, value: f64) {
        match resource {
            HottestResource::SchedulerCpu => self.scheduler_cpu = value,
            HottestResource::RaftWorkerCpu => self.raft_worker_cpu = value,
            HottestResource::Wal => self.wal_pressure = value,
            HottestResource::ApplyWorkerCpu => self.apply_worker_cpu = value,
            HottestResource::Memtable => self.memtable_pressure = value,
        }
    }

    pub fn set_unavailable(&mut self, resource: HottestResource) {
        self.set(resource, f64::NAN);
    }

    pub fn is_available(&self, resource: HottestResource) -> bool {
        !self.get(resource).is_nan()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct PressureSignalAvailability {
    pub scheduler_cpu: bool,
    pub raft_worker_cpu: bool,
    pub wal_pressure: bool,
    pub apply_worker_cpu: bool,
    pub memtable_pressure: bool,
}

impl PressureSignalAvailability {
    fn set(&mut self, resource: HottestResource, available: bool) {
        match resource {
            HottestResource::SchedulerCpu => self.scheduler_cpu = available,
            HottestResource::RaftWorkerCpu => self.raft_worker_cpu = available,
            HottestResource::Wal => self.wal_pressure = available,
            HottestResource::ApplyWorkerCpu => self.apply_worker_cpu = available,
            HottestResource::Memtable => self.memtable_pressure = available,
        }
    }

    pub fn get(&self, resource: HottestResource) -> bool {
        match resource {
            HottestResource::SchedulerCpu => self.scheduler_cpu,
            HottestResource::RaftWorkerCpu => self.raft_worker_cpu,
            HottestResource::Wal => self.wal_pressure,
            HottestResource::ApplyWorkerCpu => self.apply_worker_cpu,
            HottestResource::Memtable => self.memtable_pressure,
        }
    }

    pub fn any(&self) -> bool {
        HottestResource::all()
            .into_iter()
            .any(|resource| self.get(resource))
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PressureSnapshot {
    pub raw_signals: PressureSignals,
    pub smoothed_signals: PressureSignals,
    pub available_signals: PressureSignalAvailability,
    pub has_available_signal: bool,
    pub smoothed_pressure: f64,
    pub hottest_resource: HottestResource,
}

impl Default for PressureSnapshot {
    fn default() -> Self {
        PressureSnapshot {
            raw_signals: PressureSignals::default(),
            smoothed_signals: PressureSignals::default(),
            available_signals: PressureSignalAvailability::default(),
            has_available_signal: false,
            smoothed_pressure: 0.0,
            hottest_resource: HottestResource::SchedulerCpu,
        }
    }
}

impl PressureSnapshot {
    pub fn hottest(&self) -> Option<HottestResource> {
        if self.has_available_signal {
            Some(self.hottest_resource)
        } else {
            None
        }
    }
}

#[derive(Debug)]
pub struct PressureMonitor {
    state: Mutex<PressureMonitorState>,
}

impl PressureMonitor {
    pub fn new(window_size: usize) -> Self {
        PressureMonitor {
            state: Mutex::new(PressureMonitorState::new(window_size)),
        }
    }

    pub fn observe(&self, signals: PressureSignals) -> PressureSnapshot {
        let mut state = self.lock_state();
        let snapshot = state.observe(signals);
        drop(state);
        metrics::record_pressure_snapshot(&snapshot);
        snapshot
    }

    pub fn reset(&self) -> PressureSnapshot {
        let mut state = self.lock_state();
        let snapshot = state.reset();
        drop(state);
        metrics::record_pressure_snapshot(&snapshot);
        snapshot
    }

    pub fn snapshot(&self) -> PressureSnapshot {
        self.lock_state().snapshot
    }

    pub fn smoothed_pressure(&self) -> f64 {
        self.snapshot().smoothed_pressure
    }

    pub fn hottest_resource(&self) -> HottestResource {
        self.snapshot().hottest_resource
    }

    pub fn has_available_signal(&self) -> bool {
        self.snapshot().has_available_signal
    }

    pub fn smoothed_resource_pressure(&self, resource: HottestResource) -> f64 {
        self.snapshot().smoothed_signals.get(resource)
    }

    pub fn window_size(&self) -> usize {
        self.lock_state().window_size
    }

    pub fn update_window_size(&self, window_size: usize) -> PressureSnapshot {
        let mut state = self.lock_state();
        let snapshot = state.update_window_size(window_size);
        drop(state);
        metrics::record_pressure_snapshot(&snapshot);
        snapshot
    }

    fn lock_state(&self) -> MutexGuard<'_, PressureMonitorState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl Default for PressureMonitor {
    fn default() -> Self {
        Self::new(DEFAULT_PRESSURE_WINDOW)
    }
}

#[derive(Debug)]
struct PressureMonitorState {
    window_size: usize,
    histories: ResourceHistories,
    snapshot: PressureSnapshot,
}

impl PressureMonitorState {
    fn new(window_size: usize) -> Self {
        PressureMonitorState {
            window_size: normalize_window_size(window_size),
            histories: ResourceHistories::default(),
            snapshot: PressureSnapshot::default(),
        }
    }

    fn observe(&mut self, signals: PressureSignals) -> PressureSnapshot {
        let raw_signals = signals;
        let mut smoothed = PressureSignals::default();
        let mut availability = PressureSignalAvailability::default();
        for resource in HottestResource::all() {
            let pressure = sanitize_pressure(raw_signals.get(resource));
            if let Some(pressure) = pressure {
                let history = self.histories.get_mut(resource);
                history.push(pressure, self.window_size);
                smoothed.set(resource, history.average());
                availability.set(resource, true);
            }
        }
        self.snapshot = make_snapshot(raw_signals, smoothed, availability);
        self.snapshot
    }

    fn reset(&mut self) -> PressureSnapshot {
        self.histories = ResourceHistories::default();
        self.snapshot = PressureSnapshot::default();
        self.snapshot
    }

    fn update_window_size(&mut self, window_size: usize) -> PressureSnapshot {
        self.window_size = normalize_window_size(window_size);
        for resource in HottestResource::all() {
            self.histories.get_mut(resource).resize(self.window_size);
        }
        let mut smoothed = PressureSignals::default();
        let mut availability = PressureSignalAvailability::default();
        for resource in HottestResource::all() {
            if self.snapshot.available_signals.get(resource) {
                smoothed.set(resource, self.histories.get_mut(resource).average());
                availability.set(resource, true);
            }
        }
        self.snapshot = make_snapshot(self.snapshot.raw_signals, smoothed, availability);
        self.snapshot
    }
}

#[derive(Debug, Default)]
struct ResourceHistories {
    scheduler_cpu: ResourceHistory,
    raft_worker_cpu: ResourceHistory,
    wal_pressure: ResourceHistory,
    apply_worker_cpu: ResourceHistory,
    memtable_pressure: ResourceHistory,
}

impl ResourceHistories {
    fn get_mut(&mut self, resource: HottestResource) -> &mut ResourceHistory {
        match resource {
            HottestResource::SchedulerCpu => &mut self.scheduler_cpu,
            HottestResource::RaftWorkerCpu => &mut self.raft_worker_cpu,
            HottestResource::Wal => &mut self.wal_pressure,
            HottestResource::ApplyWorkerCpu => &mut self.apply_worker_cpu,
            HottestResource::Memtable => &mut self.memtable_pressure,
        }
    }
}

#[derive(Debug, Default)]
struct ResourceHistory {
    samples: VecDeque<f64>,
    sum: f64,
}

impl ResourceHistory {
    fn push(&mut self, value: f64, window_size: usize) {
        self.samples.push_back(value);
        self.sum += value;
        self.resize(window_size);
    }

    fn resize(&mut self, window_size: usize) {
        while self.samples.len() > window_size {
            if let Some(old) = self.samples.pop_front() {
                self.sum -= old;
            }
        }
        if self.samples.is_empty() {
            self.sum = 0.0;
        }
    }

    fn average(&self) -> f64 {
        if self.samples.is_empty() {
            0.0
        } else {
            (self.sum / self.samples.len() as f64).clamp(0.0, 1.0)
        }
    }
}

fn make_snapshot(
    raw_signals: PressureSignals,
    smoothed_signals: PressureSignals,
    availability: PressureSignalAvailability,
) -> PressureSnapshot {
    let (hottest_resource, smoothed_pressure, has_available_signal) =
        hottest_available_signal(smoothed_signals, availability);
    PressureSnapshot {
        raw_signals,
        smoothed_signals,
        available_signals: availability,
        has_available_signal,
        smoothed_pressure,
        hottest_resource,
    }
}

fn hottest_available_signal(
    smoothed_signals: PressureSignals,
    availability: PressureSignalAvailability,
) -> (HottestResource, f64, bool) {
    let mut hottest = HottestResource::SchedulerCpu;
    let mut max_pressure = 0.0;
    let mut has_available_signal = false;
    for resource in HottestResource::all() {
        if !availability.get(resource) {
            continue;
        }
        let pressure = smoothed_signals.get(resource);
        if !has_available_signal || pressure > max_pressure {
            hottest = resource;
            max_pressure = pressure;
            has_available_signal = true;
        }
    }
    (hottest, max_pressure, has_available_signal)
}

fn normalize_window_size(window_size: usize) -> usize {
    window_size.max(1)
}

fn sanitize_pressure(value: f64) -> Option<f64> {
    if value.is_nan() {
        None
    } else if value <= 0.0 {
        Some(0.0)
    } else if !value.is_finite() || value >= 1.0 {
        Some(1.0)
    } else {
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_f64_eq(left: f64, right: f64) {
        assert!((left - right).abs() < 0.000_001, "{left} != {right}");
    }

    #[test]
    fn observe_keeps_independent_moving_average_per_resource() {
        let monitor = PressureMonitor::new(3);

        monitor.observe(PressureSignals::new(0.3, 0.0, 0.1, 0.0, 0.0));
        monitor.observe(PressureSignals::new(0.6, 0.0, 0.2, 0.0, 0.0));
        let snapshot = monitor.observe(PressureSignals::new(0.9, 0.0, 0.3, 0.0, 0.0));

        assert_f64_eq(
            snapshot.smoothed_signals.get(HottestResource::SchedulerCpu),
            0.6,
        );
        assert_f64_eq(snapshot.smoothed_signals.get(HottestResource::Wal), 0.2);
        assert_eq!(snapshot.hottest_resource, HottestResource::SchedulerCpu);
        assert_f64_eq(snapshot.smoothed_pressure, 0.6);
    }

    #[test]
    fn observe_uses_resource_with_highest_smoothed_pressure() {
        let monitor = PressureMonitor::new(3);

        monitor.observe(PressureSignals::new(0.9, 0.0, 0.0, 0.0, 0.0));
        monitor.observe(PressureSignals::new(0.1, 0.0, 0.0, 0.0, 0.8));
        let snapshot = monitor.observe(PressureSignals::new(0.1, 0.0, 0.0, 0.0, 0.8));

        assert_eq!(snapshot.hottest_resource, HottestResource::Memtable);
        assert_f64_eq(snapshot.smoothed_pressure, 0.533_333_333);
        assert_f64_eq(
            snapshot.smoothed_signals.get(HottestResource::SchedulerCpu),
            0.366_666_666,
        );
        assert_f64_eq(
            snapshot.smoothed_signals.get(HottestResource::Memtable),
            0.533_333_333,
        );
    }

    #[test]
    fn update_window_size_recomputes_from_retained_samples() {
        let monitor = PressureMonitor::new(4);

        monitor.observe(PressureSignals::new(0.2, 0.0, 0.0, 0.0, 0.0));
        monitor.observe(PressureSignals::new(0.4, 0.0, 0.0, 0.0, 0.0));
        monitor.observe(PressureSignals::new(0.6, 0.0, 0.0, 0.0, 0.0));
        monitor.observe(PressureSignals::new(0.8, 0.0, 0.0, 0.0, 0.0));

        let snapshot = monitor.update_window_size(2);

        assert_eq!(monitor.window_size(), 2);
        assert_f64_eq(snapshot.smoothed_pressure, 0.7);
        assert_f64_eq(
            monitor.smoothed_resource_pressure(HottestResource::SchedulerCpu),
            0.7,
        );
    }

    #[test]
    fn pressures_are_sanitized_to_normalized_range() {
        let monitor = PressureMonitor::new(1);

        let snapshot = monitor.observe(PressureSignals::new(
            f64::NAN,
            f64::INFINITY,
            -0.1,
            1.2,
            0.5,
        ));

        assert_f64_eq(
            snapshot.smoothed_signals.get(HottestResource::SchedulerCpu),
            0.0,
        );
        assert!(
            !snapshot
                .available_signals
                .get(HottestResource::SchedulerCpu)
        );
        assert_f64_eq(
            snapshot
                .smoothed_signals
                .get(HottestResource::RaftWorkerCpu),
            1.0,
        );
        assert!(
            snapshot
                .available_signals
                .get(HottestResource::RaftWorkerCpu)
        );
        assert_f64_eq(snapshot.smoothed_signals.get(HottestResource::Wal), 0.0);
        assert_f64_eq(
            snapshot
                .smoothed_signals
                .get(HottestResource::ApplyWorkerCpu),
            1.0,
        );
        assert_f64_eq(
            snapshot.smoothed_signals.get(HottestResource::Memtable),
            0.5,
        );
    }

    #[test]
    fn unavailable_signals_do_not_participate_in_hottest_selection() {
        let monitor = PressureMonitor::new(3);

        monitor.observe(PressureSignals::new(1.0, f64::NAN, f64::NAN, f64::NAN, 0.1));
        let snapshot = monitor.observe(PressureSignals::new(
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            0.2,
        ));

        assert!(snapshot.has_available_signal);
        assert!(
            !snapshot
                .available_signals
                .get(HottestResource::SchedulerCpu)
        );
        assert_eq!(snapshot.hottest_resource, HottestResource::Memtable);
        assert_f64_eq(snapshot.smoothed_pressure, 0.15);
    }

    #[test]
    fn all_unavailable_signals_are_reported_explicitly() {
        let monitor = PressureMonitor::new(3);

        let snapshot = monitor.observe(PressureSignals::unavailable());

        assert!(!snapshot.has_available_signal);
        assert!(!monitor.has_available_signal());
        assert_f64_eq(snapshot.smoothed_pressure, 0.0);
        assert_eq!(snapshot.hottest_resource, HottestResource::SchedulerCpu);
    }

    #[test]
    fn reset_clears_pressure_histories_and_snapshot() {
        let monitor = PressureMonitor::new(3);

        monitor.observe(PressureSignals::new(
            1.0,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
        ));
        let reset_snapshot = monitor.reset();

        assert!(!reset_snapshot.has_available_signal);
        assert!(!monitor.has_available_signal());
        assert_f64_eq(reset_snapshot.smoothed_pressure, 0.0);

        let snapshot = monitor.observe(PressureSignals::new(
            0.1,
            f64::NAN,
            f64::NAN,
            f64::NAN,
            f64::NAN,
        ));
        assert_f64_eq(snapshot.smoothed_pressure, 0.1);
        assert_f64_eq(
            snapshot.smoothed_signals.get(HottestResource::SchedulerCpu),
            0.1,
        );
    }

    #[test]
    fn zero_window_is_normalized_to_one_sample() {
        let monitor = PressureMonitor::new(0);

        monitor.observe(PressureSignals::new(0.1, 0.0, 0.0, 0.0, 0.0));
        let snapshot = monitor.observe(PressureSignals::new(0.9, 0.0, 0.0, 0.0, 0.0));

        assert_eq!(monitor.window_size(), 1);
        assert_f64_eq(snapshot.smoothed_pressure, 0.9);
    }
}
