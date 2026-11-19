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

use std::{
    collections::VecDeque,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{AtomicDuration, AtomicTime, TimeUnit};

const SECOND: Duration = Duration::from_secs(1);
const SAMPLE_JITTER: Duration = Duration::from_millis(250);
const MAX_SAMPLE_GAP: Duration = SECOND.saturating_add(SAMPLE_JITTER);
const SHORT_WINDOW: Duration = Duration::from_secs(5);
const LONG_WINDOW: Duration = Duration::from_secs(60);
// One anchor per second, plus room for the sample before the long window.
const MAX_ANCHORS: usize = 62;

/// One cumulative reading and the effective CPU capacity at collection time.
#[derive(Debug, Clone, Copy)]
pub struct ProcessCpuSample {
    pub at: Instant,
    pub cpu_seconds: f64,
    pub cores: f64,
}

/// Fresh wall-time-normalized CPU evidence, independent of the legacy ratio.
#[derive(Debug, Default, Clone, Copy)]
pub struct TotalCpuPressure {
    pub sample_age: Option<Duration>,
    pub ratio_5s: Option<f64>,
    pub ratio_60s: Option<f64>,
    /// Continuous time with fresh 5-second pressure strictly above 50%.
    pub busy_for: Option<Duration>,
}

struct PressureHistory {
    stats_interval: Duration,
    anchors: VecDeque<ProcessCpuSample>,
    latest: Option<ProcessCpuSample>,
    busy_since: Option<Instant>,
}

impl Default for PressureHistory {
    fn default() -> Self {
        Self {
            stats_interval: SECOND,
            anchors: VecDeque::with_capacity(MAX_ANCHORS),
            latest: None,
            busy_since: None,
        }
    }
}

impl PressureHistory {
    fn reset(&mut self) {
        self.anchors.clear();
        self.busy_since = None;
    }

    fn record(&mut self, sample: ProcessCpuSample) {
        if !sample.cores.is_finite()
            || sample.cores <= 0.0
            || !sample.cpu_seconds.is_finite()
            || sample.cpu_seconds < 0.0
        {
            self.reset();
            self.latest = None;
            return;
        }
        if let Some(previous) = self.latest {
            if sample.at <= previous.at {
                self.reset();
                // A replay must not become the first sample of a new window or
                // refresh the age of the latest observation.
                return;
            }
            if sample.at.duration_since(previous.at) > MAX_SAMPLE_GAP
                || sample.cpu_seconds <= previous.cpu_seconds
                || sample.cores != previous.cores
            {
                self.reset();
            }
        }
        self.latest = Some(sample);
        if self.stats_interval > SECOND {
            return;
        }
        if self
            .anchors
            .back()
            .is_none_or(|previous| sample.at.duration_since(previous.at) >= SECOND)
        {
            if self.anchors.len() == MAX_ANCHORS {
                self.anchors.pop_front();
            }
            self.anchors.push_back(sample);
        }
        if self
            .ratio(sample, SHORT_WINDOW)
            .is_some_and(|ratio| ratio > 0.5)
        {
            self.busy_since.get_or_insert(sample.at);
        } else {
            self.busy_since = None;
        }
    }

    fn ratio(&self, latest: ProcessCpuSample, window: Duration) -> Option<f64> {
        let cutoff = latest.at.checked_sub(window)?;
        // Use exactly the requested wall-time window despite collection jitter.
        // All retained anchors belong to the same uninterrupted capacity epoch.
        let mut newer = latest;
        for &older in self.anchors.iter().rev() {
            if older.at <= cutoff {
                let fraction = cutoff.duration_since(older.at).as_secs_f64()
                    / newer.at.duration_since(older.at).as_secs_f64();
                let cpu_delta = (latest.cpu_seconds - older.cpu_seconds)
                    - fraction * (newer.cpu_seconds - older.cpu_seconds);
                return Some(cpu_delta / (window.as_secs_f64() * latest.cores));
            }
            newer = older;
        }
        None
    }

    fn pressure(&self, now: Instant) -> TotalCpuPressure {
        let Some(latest) = self.latest else {
            return TotalCpuPressure::default();
        };
        let sample_age = now.checked_duration_since(latest.at);
        if self.stats_interval > SECOND || sample_age.is_none_or(|age| age > MAX_SAMPLE_GAP) {
            return TotalCpuPressure {
                sample_age,
                ..TotalCpuPressure::default()
            };
        }
        TotalCpuPressure {
            sample_age,
            ratio_5s: self.ratio(latest, SHORT_WINDOW),
            ratio_60s: self.ratio(latest, LONG_WINDOW),
            busy_for: self.busy_since.map(|start| latest.at.duration_since(start)),
        }
    }
}

pub struct TotalCpuMonitor {
    ratio_bits: AtomicU64,
    available: AtomicBool,
    last_update: AtomicTime,
    max_staleness: AtomicDuration,
    pressure: OnceLock<Mutex<PressureHistory>>,
}

impl Default for TotalCpuMonitor {
    fn default() -> Self {
        Self {
            ratio_bits: AtomicU64::new(0.0f64.to_bits()),
            available: AtomicBool::new(false),
            last_update: AtomicTime::new(Instant::now(), TimeUnit::Millisecond),
            max_staleness: AtomicDuration::new(Duration::from_secs(1), TimeUnit::Millisecond),
            pressure: OnceLock::new(),
        }
    }
}

impl TotalCpuMonitor {
    /// Opt into collecting live capacity and keeping CPU history before
    /// starting the resource controller.
    pub fn enable_pressure_history(&self) {
        self.pressure.get_or_init(Default::default);
    }

    pub(crate) fn pressure_history_enabled(&self) -> bool {
        self.pressure.get().is_some()
    }

    pub(crate) fn record_pressure_sample(&self, sample: ProcessCpuSample) {
        if let Some(pressure) = self.pressure.get() {
            pressure.lock().unwrap().record(sample);
        }
    }

    pub(crate) fn set_pressure_interval(&self, interval: Duration) {
        if let Some(pressure) = self.pressure.get() {
            let mut history = pressure.lock().unwrap();
            if history.stats_interval != interval {
                history.stats_interval = interval;
                history.reset();
            }
        }
    }

    /// Return the newest validated CPU windows and the age of their sample.
    pub fn pressure(&self, now: Instant) -> TotalCpuPressure {
        self.pressure
            .get()
            .map_or_else(TotalCpuPressure::default, |p| {
                p.lock().unwrap().pressure(now)
            })
    }

    pub fn set_ratio(&self, ratio: f64) {
        self.ratio_bits.store(ratio.to_bits(), Ordering::Release);
        self.last_update.store(Instant::now());
        self.available.store(true, Ordering::Release);
    }

    pub fn clear(&self) {
        self.available.store(false, Ordering::Release);
    }

    pub(crate) fn set_max_staleness(&self, max_staleness: Duration) {
        self.max_staleness.store(max_staleness);
    }

    pub fn ratio(&self) -> Option<f64> {
        if !self.available.load(Ordering::Acquire) {
            return None;
        }
        if Instant::now().saturating_duration_since(self.last_update.load())
            > self.max_staleness.load()
        {
            return None;
        }
        Some(f64::from_bits(self.ratio_bits.load(Ordering::Acquire)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Config, CpuType, EventHub, ResourceEvent, ResourceHub, ResourceType, TotalCpuSubscriber,
        usage::ResourceUsage,
    };

    fn sample(start: Instant, second: u64, cpu_seconds: f64, cores: f64) -> ProcessCpuSample {
        ProcessCpuSample {
            at: start + Duration::from_secs(second),
            cpu_seconds,
            cores,
        }
    }

    #[test]
    fn test_pressure_delivered_with_resource_control_disabled() {
        let config = Config {
            enabled: false,
            ..Config::default()
        };
        let monitor = std::sync::Arc::new(TotalCpuMonitor::default());
        monitor.enable_pressure_history();
        let hub = EventHub::new(config.clone(), ResourceUsage::new(config.clone()));
        hub.register_subscriber(
            ResourceType::Cpu {
                cpu_type: CpuType::Total,
            },
            Box::new(TotalCpuSubscriber::new(monitor.clone(), config)),
        );
        let start = Instant::now();
        for second in 0..=60 {
            hub.on_events(&[
                ResourceEvent::CollectProcessCpu(sample(start, second, second as f64 * 0.125, 0.5)),
                ResourceEvent::Tick,
            ]);
        }
        let pressure = monitor.pressure(start + LONG_WINDOW);
        assert_eq!(pressure.ratio_5s, Some(0.25));
        assert_eq!(pressure.ratio_60s, Some(0.25));
        assert_eq!(pressure.sample_age, Some(Duration::ZERO));
    }

    #[test]
    fn test_pressure_restarts_on_capacity_change_counter_reset_and_duplicate() {
        let mut history = PressureHistory::default();
        let start = Instant::now();
        for second in 0..=60 {
            history.record(sample(start, second, second as f64, 4.0));
        }
        assert_eq!(history.pressure(start + LONG_WINDOW).ratio_60s, Some(0.25));
        // The new cpuset changes effective cores. Do not recompute old work
        // using the new capacity.
        let changed = sample(start, 61, 61.0, 2.0);
        history.record(changed);
        assert!(history.pressure(changed.at).ratio_5s.is_none());
        for second in 62..=66 {
            history.record(sample(start, second, second as f64, 2.0));
        }
        let last = sample(start, 66, 66.0, 2.0);
        assert_eq!(history.pressure(last.at).ratio_5s, Some(0.5));
        history.record(last);
        assert!(history.pressure(last.at).ratio_5s.is_none());
        for second in 67..=72 {
            history.record(sample(start, second, second as f64, 2.0));
        }
        let repeated_counter = sample(start, 73, 72.0, 2.0);
        assert!(history.pressure(repeated_counter.at).ratio_5s.is_some());
        history.record(repeated_counter);
        assert!(history.pressure(repeated_counter.at).ratio_5s.is_none());
        let reset = sample(start, 74, 0.0, 2.0);
        history.record(reset);
        assert!(history.pressure(reset.at).ratio_5s.is_none());
        assert!(
            history
                .pressure(reset.at + MAX_SAMPLE_GAP + Duration::from_nanos(1))
                .ratio_5s
                .is_none()
        );
    }

    #[test]
    fn test_pressure_busy_confirmation_restarts_on_gap_or_equal_threshold() {
        let mut history = PressureHistory::default();
        let start = Instant::now();
        for second in 0..=9 {
            history.record(sample(start, second, second as f64 * 0.75, 1.0));
        }
        assert_eq!(
            history.pressure(start + Duration::from_secs(9)).busy_for,
            Some(Duration::from_secs(4))
        );
        // A missed sample breaks continuity even when the new cumulative
        // value by itself suggests that the process remained busy.
        for second in 12..=22 {
            history.record(sample(start, second, second as f64 * 0.75, 1.0));
        }
        assert_eq!(
            history.pressure(start + Duration::from_secs(22)).busy_for,
            Some(SHORT_WINDOW)
        );
        history.record(sample(start, 24, 18.0, 1.0));
        assert_eq!(
            history.pressure(start + Duration::from_secs(24)).busy_for,
            None
        );

        let mut history = PressureHistory::default();
        for second in 0..=9 {
            history.record(sample(start, second, second as f64 * 0.5625, 1.0));
        }
        // Keep the counter increasing while the 5s window lands at exactly
        // 50%, independently of the repeated-counter check.
        history.record(sample(start, 10, 5.3125, 1.0));
        let pressure = history.pressure(start + Duration::from_secs(10));
        assert_eq!(pressure.ratio_5s, Some(0.5));
        assert_eq!(pressure.busy_for, None);
    }

    #[test]
    fn test_pressure_unavailable_at_slow_cadence_even_with_fresh_samples() {
        let monitor = TotalCpuMonitor::default();
        monitor.enable_pressure_history();
        monitor.set_pressure_interval(Duration::from_millis(1100));
        let start = Instant::now();
        for second in 0..=70 {
            monitor.record_pressure_sample(sample(start, second, second as f64, 1.0));
        }
        let pressure = monitor.pressure(start + Duration::from_secs(70));
        assert_eq!(pressure.sample_age, Some(Duration::ZERO));
        assert!(pressure.ratio_5s.is_none() && pressure.ratio_60s.is_none());
    }

    #[test]
    fn test_pressure_interpolates_jitter_and_bounds_fast_sample_history() {
        let start = Instant::now();
        let mut history = PressureHistory::default();
        for n in 0..=700 {
            let elapsed = Duration::from_millis(n * 97);
            history.record(ProcessCpuSample {
                at: start + elapsed,
                cpu_seconds: 0.25 * elapsed.as_secs_f64(),
                cores: 0.5,
            });
        }
        let latest = history.latest.unwrap();
        let pressure = history.pressure(latest.at);
        assert!((pressure.ratio_5s.unwrap() - 0.5).abs() < 1e-12);
        assert!((pressure.ratio_60s.unwrap() - 0.5).abs() < 1e-12);
        assert!(history.anchors.len() <= MAX_ANCHORS);
        assert!(
            history
                .pressure(latest.at + Duration::from_secs(2))
                .ratio_60s
                .is_none()
        );
    }
}
