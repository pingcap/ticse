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

use tikv_util::sys::SysQuota;

use crate::{AtomicDuration, AtomicTime, SeverityThreshold, TimeUnit};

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

    /// Cache the CPU quota and enable pressure history before starting the
    /// resource controller.
    pub fn enable_pressure_history(&self) {
        self.pressure
            .get_or_init(|| Mutex::new(PressureHistory::new(SysQuota::cpu_cores_quota())));
    }

    pub(crate) fn record_pressure_sample(&self, at: Instant, cpu_time: f64) {
        if let Some(pressure) = self.pressure.get() {
            pressure
                .lock()
                .unwrap()
                .record(ProcessCpuSample { at, cpu_time });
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

    pub(crate) fn set_pressure_severity_threshold(&self, threshold: SeverityThreshold) {
        if let Some(pressure) = self.pressure.get() {
            let mut history = pressure.lock().unwrap();
            if history.severity_threshold.critical != threshold.critical {
                // Ratios remain valid, but a new critical threshold needs
                // fresh confirmation.
                history.critical_since = None;
            }
            history.severity_threshold = threshold;
        }
    }

    /// Return the newest validated CPU windows and the most recent confirmed
    /// critical episode.
    pub fn pressure(&self, now: Instant) -> TotalCpuPressure {
        self.pressure
            .get()
            .map_or_else(TotalCpuPressure::default, |p| {
                p.lock().unwrap().pressure(now)
            })
    }
}

const SECOND: Duration = Duration::from_secs(1);
const MAX_SAMPLE_AGE_INTERVALS: u32 = 2;
const MAX_HISTORY_GAP_INTERVALS: u32 = 5;
const SHORT_WINDOW: Duration = Duration::from_secs(5);
const LONG_WINDOW: Duration = Duration::from_secs(60);
const CRITICAL_CONFIRMATION: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
struct ProcessCpuSample {
    at: Instant,
    /// Cumulative process CPU time in seconds.
    cpu_time: f64,
}

/// Wall-time-normalized CPU evidence, independent of the legacy ratio.
#[derive(Debug, Default, Clone, Copy)]
pub struct TotalCpuPressure {
    pub sample_age: Option<Duration>,
    /// Average quota usage over a 5- to 10-second lookback.
    pub ratio_5s: Option<f64>,
    /// Average quota usage over a 60- to 120-second lookback.
    pub ratio_60s: Option<f64>,
    /// Configured severity thresholds as of this snapshot.
    pub severity_threshold: SeverityThreshold,
    /// Continuous time with fresh `ratio_5s` strictly above the critical
    /// threshold.
    pub critical_for: Option<Duration>,
    /// When the most recent critical episode was confirmed, even after
    /// recovery or a sampling gap.
    pub last_critical_confirmation_at: Option<Instant>,
}

impl TotalCpuPressure {
    /// Whether fresh pressure is still above the critical threshold after
    /// confirmation.
    pub fn is_critical(&self) -> bool {
        self.critical_for
            .is_some_and(|duration| duration >= CRITICAL_CONFIRMATION)
    }
}

struct PressureHistory {
    cpu_cores: f64,
    stats_interval: Duration,
    samples: VecDeque<ProcessCpuSample>,
    latest: Option<ProcessCpuSample>,
    severity_threshold: SeverityThreshold,
    critical_since: Option<Instant>,
    last_critical_confirmation_at: Option<Instant>,
}

impl PressureHistory {
    fn new(cpu_cores: f64) -> Self {
        Self {
            cpu_cores,
            stats_interval: SECOND,
            samples: VecDeque::new(),
            latest: None,
            severity_threshold: SeverityThreshold::default(),
            critical_since: None,
            last_critical_confirmation_at: None,
        }
    }

    fn reset(&mut self) {
        self.samples.clear();
        self.critical_since = None;
    }

    fn max_sample_age(&self) -> Duration {
        self.stats_interval.saturating_mul(MAX_SAMPLE_AGE_INTERVALS)
    }

    fn max_history_gap(&self) -> Duration {
        self.stats_interval
            .saturating_mul(MAX_HISTORY_GAP_INTERVALS)
    }

    fn record(&mut self, sample: ProcessCpuSample) {
        if !self.cpu_cores.is_finite() || self.cpu_cores <= 0.0 {
            return;
        }
        if !sample.cpu_time.is_finite() || sample.cpu_time < 0.0 {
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
            let gap = sample.at.duration_since(previous.at);
            if gap > self.max_history_gap() || sample.cpu_time < previous.cpu_time {
                self.reset();
            } else if gap > self.max_sample_age() {
                // The windows are still usable, but pressure was not
                // continuously fresh between observations.
                self.critical_since = None;
            }
        }
        self.latest = Some(sample);
        self.samples.push_back(sample);
        if let Some(cutoff) = sample.at.checked_sub(LONG_WINDOW) {
            // Retain the newest sample at or before the cutoff as the baseline
            // for the long window, plus every newer sample.
            while self.samples.get(1).is_some_and(|older| older.at <= cutoff) {
                self.samples.pop_front();
            }
        }
        if self
            .ratio(sample, SHORT_WINDOW)
            .is_some_and(|ratio| ratio > self.severity_threshold.critical)
        {
            let since = *self.critical_since.get_or_insert(sample.at);
            if sample.at.duration_since(since) >= CRITICAL_CONFIRMATION
                && self
                    .last_critical_confirmation_at
                    .is_none_or(|confirmed| confirmed < since)
            {
                self.last_critical_confirmation_at = Some(sample.at);
            }
        } else {
            self.critical_since = None;
        }
    }

    fn ratio(&self, latest: ProcessCpuSample, window: Duration) -> Option<f64> {
        let cutoff = latest.at.checked_sub(window)?;
        let end = self.samples.partition_point(|sample| sample.at <= cutoff);
        let older = self.samples.get(end.checked_sub(1)?)?;
        let elapsed = latest.at.duration_since(older.at);
        // Allow sampling jitter without letting old CPU usage dominate the window.
        if elapsed > window.saturating_mul(2) {
            return None;
        }
        let cpu_delta = latest.cpu_time - older.cpu_time;
        Some(cpu_delta / (elapsed.as_secs_f64() * self.cpu_cores))
    }

    fn pressure(&self, now: Instant) -> TotalCpuPressure {
        let mut pressure = TotalCpuPressure {
            severity_threshold: self.severity_threshold,
            last_critical_confirmation_at: self.last_critical_confirmation_at,
            ..TotalCpuPressure::default()
        };
        let Some(latest) = self.latest else {
            return pressure;
        };
        pressure.sample_age = now.checked_duration_since(latest.at);
        if pressure
            .sample_age
            .is_some_and(|age| age <= self.max_sample_age())
        {
            pressure.ratio_5s = self.ratio(latest, SHORT_WINDOW);
            pressure.ratio_60s = self.ratio(latest, LONG_WINDOW);
            pressure.critical_for = self
                .critical_since
                .map(|start| latest.at.duration_since(start));
        }
        pressure
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Config, CpuType, EventHub, ResourceEvent, ResourceHub, ResourceType, TotalCpuSubscriber,
        usage::ResourceUsage,
    };

    fn sample(start: Instant, second: u64, cpu_time: f64) -> ProcessCpuSample {
        ProcessCpuSample {
            at: start + Duration::from_secs(second),
            cpu_time,
        }
    }

    #[test]
    fn test_pressure_delivered_with_resource_control_disabled() {
        let config = Config {
            enabled: false,
            severity_threshold_critical: 0.5625,
            ..Config::default()
        };
        let monitor = std::sync::Arc::new(TotalCpuMonitor {
            pressure: OnceLock::from(Mutex::new(PressureHistory::new(0.5))),
            ..Default::default()
        });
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
                ResourceEvent::CollectProcessCpu {
                    at: start + Duration::from_secs(second),
                    cpu_time: second as f64 * 0.3125,
                },
                ResourceEvent::Tick,
            ]);
        }
        let pressure = monitor.pressure(start + LONG_WINDOW);
        assert_eq!(pressure.ratio_5s, Some(0.625));
        assert_eq!(pressure.ratio_60s, Some(0.625));
        assert_eq!(pressure.sample_age, Some(Duration::ZERO));
        assert_eq!(pressure.severity_threshold.critical, 0.5625);
        assert_eq!(pressure.critical_for, Some(LONG_WINDOW - SHORT_WINDOW));

        // Updating the stressed threshold alone preserves critical confirmation.
        let updated_config = Config {
            severity_threshold_stressed: 0.5,
            severity_threshold_critical: 0.5625,
            ..Config::default()
        };
        hub.on_events(&[ResourceEvent::UpdateConfig(updated_config.clone())]);
        let pressure = monitor.pressure(start + LONG_WINDOW);
        assert_eq!(pressure.severity_threshold.stressed, 0.5);
        assert_eq!(pressure.critical_for, Some(LONG_WINDOW - SHORT_WINDOW));

        // Updating the critical threshold clears confirmation but keeps both windows.
        hub.on_events(&[ResourceEvent::UpdateConfig(Config {
            severity_threshold_critical: SeverityThreshold::default().critical,
            ..updated_config
        })]);
        let pressure = monitor.pressure(start + LONG_WINDOW);
        assert_eq!(pressure.critical_for, None);
        assert_eq!(pressure.ratio_5s, Some(0.625));
        assert_eq!(pressure.ratio_60s, Some(0.625));

        let at = start + LONG_WINDOW + SECOND;
        hub.on_events(&[ResourceEvent::CollectProcessCpu {
            at,
            cpu_time: 61.0 * 0.3125,
        }]);
        let pressure = monitor.pressure(at);
        assert_eq!(
            pressure.severity_threshold.critical,
            SeverityThreshold::default().critical
        );
        assert_eq!(pressure.critical_for, None);
    }

    #[test]
    fn test_process_cpu_aggregated_once_without_pressure_history() {
        let config = Config {
            enabled: false,
            ..Config::default()
        };
        let monitor = std::sync::Arc::new(TotalCpuMonitor::default());
        let hub = EventHub::new(config.clone(), ResourceUsage::new(config.clone()));
        let resource_type = ResourceType::Cpu {
            cpu_type: CpuType::Total,
        };
        hub.register_subscriber(
            resource_type,
            Box::new(TotalCpuSubscriber::new(monitor.clone(), config)),
        );
        let at = Instant::now();
        hub.on_events(&[
            ResourceEvent::CollectProcessCpu { at, cpu_time: 1.0 },
            ResourceEvent::Tick,
        ]);

        let (global_usages, _) = hub.data.read().unwrap().usage.usage();
        assert_eq!(global_usages.len(), 1);
        assert_eq!(global_usages[0].resource_type, resource_type);
        assert_eq!(global_usages[0].total(), 1);
        assert_eq!(monitor.pressure(at).sample_age, None);
    }

    #[test]
    fn test_pressure_restarts_on_counter_reset_and_duplicates() {
        let mut history = PressureHistory::new(4.0);
        let start = Instant::now();
        for second in 0..5 {
            history.record(sample(start, second, second as f64));
        }
        let last = sample(start, 5, 5.0);
        history.record(last);
        assert_eq!(history.pressure(last.at).ratio_5s, Some(0.25));
        history.record(last);
        assert!(history.pressure(last.at).ratio_5s.is_none());
        for second in 6..=11 {
            history.record(sample(start, second, second as f64));
        }
        let repeated_counter = sample(start, 12, 11.0);
        history.record(repeated_counter);
        assert_eq!(history.pressure(repeated_counter.at).ratio_5s, Some(0.2));
        let reset = sample(start, 13, 0.0);
        history.record(reset);
        assert!(history.pressure(reset.at).ratio_5s.is_none());
    }

    #[test]
    fn test_pressure_freshness_and_history_follow_sampling_interval() {
        let mut history = PressureHistory::new(1.0);
        history.stats_interval = Duration::from_secs(2);
        let start = Instant::now();
        for second in (0..=60).step_by(2) {
            history.record(sample(start, second, second as f64 * 0.75));
        }
        let last = start + LONG_WINDOW;
        let fresh = history.pressure(last + Duration::from_secs(4));
        assert_eq!(fresh.ratio_5s, Some(0.75));
        assert_eq!(fresh.ratio_60s, Some(0.75));
        assert_eq!(fresh.critical_for, Some(Duration::from_secs(54)));

        let stale = history.pressure(last + Duration::from_secs(4) + Duration::from_nanos(1));
        assert_eq!(stale.ratio_5s, None);
        assert_eq!(stale.ratio_60s, None);
        assert_eq!(stale.critical_for, None);

        let late = sample(start, 65, 65.0 * 0.75);
        history.record(late);
        let pressure = history.pressure(late.at);
        assert_eq!(pressure.ratio_5s, Some(0.75));
        assert_eq!(pressure.ratio_60s, Some(0.75));
        assert_eq!(pressure.critical_for, Some(Duration::ZERO));

        // The short lookback can extend to ten seconds, but this gap still
        // breaks critical confirmation.
        let late = sample(start, 75, 75.0 * 0.75);
        history.record(late);
        let pressure = history.pressure(late.at);
        assert_eq!(pressure.ratio_5s, Some(0.75));
        assert_eq!(pressure.ratio_60s, Some(0.75));
        assert_eq!(pressure.critical_for, Some(Duration::ZERO));

        let mut after_gap = sample(start, 85, 85.0 * 0.75);
        after_gap.at += Duration::from_nanos(1);
        history.record(after_gap);
        let pressure = history.pressure(after_gap.at);
        assert_eq!(pressure.ratio_5s, None);
        assert_eq!(pressure.ratio_60s, None);
        assert_eq!(pressure.critical_for, None);
    }

    #[test]
    fn test_pressure_critical_confirmation_restarts_on_gap_or_equal_threshold() {
        let mut history = PressureHistory::new(1.0);
        let start = Instant::now();
        for second in 0..=9 {
            history.record(sample(start, second, second as f64 * 0.75));
        }
        assert_eq!(
            history
                .pressure(start + Duration::from_secs(9))
                .critical_for,
            Some(Duration::from_secs(4))
        );
        // A gap beyond the freshness limit breaks continuity even when
        // the cumulative counter suggests that pressure remained critical.
        for second in 12..=22 {
            history.record(sample(start, second, second as f64 * 0.75));
        }
        assert_eq!(
            history
                .pressure(start + Duration::from_secs(22))
                .critical_for,
            Some(Duration::from_secs(10))
        );
        history.record(sample(start, 24, 18.0));
        assert_eq!(
            history
                .pressure(start + Duration::from_secs(24))
                .critical_for,
            Some(Duration::from_secs(12))
        );

        let mut history = PressureHistory::new(1.0);
        for second in 0..=9 {
            history.record(sample(start, second, second as f64 * 0.75));
        }
        // Keep the counter increasing while the 5s window lands at the threshold.
        history.record(sample(start, 10, 7.25));
        let pressure = history.pressure(start + Duration::from_secs(10));
        assert_eq!(
            pressure.ratio_5s,
            Some(pressure.severity_threshold.critical)
        );
        assert_eq!(pressure.critical_for, None);
        assert_eq!(pressure.last_critical_confirmation_at, None);
    }

    #[test]
    fn test_pressure_retains_confirmation_after_recovery_between_polls() {
        let mut history = PressureHistory::new(1.0);
        history.stats_interval = Duration::from_millis(100);
        let start = Instant::now();
        let at = |tenths| start + Duration::from_millis(tenths * 100);

        // Simulate a burst from 60.6s to 68.3s, with the controller polling
        // at 69s and 70s.
        for tick in 0u64..=700 {
            history.record(ProcessCpuSample {
                at: at(tick),
                cpu_time: tick.min(683).saturating_sub(606) as f64 / 10.0,
            });
            if tick == 690 {
                let pressure = history.pressure(at(tick));
                assert!(pressure.critical_for.is_some());
                assert!(!pressure.is_critical());
                assert_eq!(pressure.last_critical_confirmation_at, None);
            }
        }

        let recovered = history.pressure(at(700));
        assert_eq!(recovered.critical_for, None);
        let confirmed_at = recovered.last_critical_confirmation_at.unwrap();
        assert!(confirmed_at > at(690) && confirmed_at < at(700));
        let stale = history.pressure(at(703));
        assert_eq!(stale.ratio_5s, None);
        assert_eq!(stale.last_critical_confirmation_at, Some(confirmed_at));

        // A new sustained episode replaces the previous confirmation.
        for tick in 701..=810 {
            history.record(ProcessCpuSample {
                at: at(tick),
                cpu_time: (77 + tick - 700) as f64 / 10.0,
            });
        }
        let critical = history.pressure(at(810));
        assert!(critical.is_critical());
        assert!(critical.last_critical_confirmation_at.unwrap() > at(700));
    }

    #[test]
    fn test_pressure_rebuilds_only_resolvable_windows_after_interval_change() {
        let monitor = TotalCpuMonitor {
            pressure: OnceLock::from(Mutex::new(PressureHistory::new(1.0))),
            ..Default::default()
        };
        let start = Instant::now();
        for second in 0..=60 {
            let sample = sample(start, second, second as f64 * 0.75);
            monitor.record_pressure_sample(sample.at, sample.cpu_time);
        }
        let last = start + LONG_WINDOW;
        assert_eq!(monitor.pressure(last).ratio_5s, Some(0.75));
        assert_eq!(monitor.pressure(last).ratio_60s, Some(0.75));

        monitor.set_pressure_interval(Duration::from_secs(10));
        let pressure = monitor.pressure(last);
        assert_eq!(pressure.ratio_5s, None);
        assert_eq!(pressure.ratio_60s, None);
        assert_eq!(pressure.critical_for, None);

        for second in (70..=130).step_by(10) {
            let sample = sample(start, second, second as f64 * 0.75);
            monitor.record_pressure_sample(sample.at, sample.cpu_time);
        }
        let pressure = monitor.pressure(start + Duration::from_secs(130));
        assert_eq!(pressure.ratio_5s, Some(0.75));
        assert_eq!(pressure.ratio_60s, Some(0.75));

        let late = sample(start, 141, 141.0 * 0.75);
        monitor.record_pressure_sample(late.at, late.cpu_time);
        let pressure = monitor.pressure(late.at);
        assert_eq!(pressure.ratio_5s, None);
        assert_eq!(pressure.ratio_60s, Some(0.75));
        assert_eq!(pressure.critical_for, None);
    }

    #[test]
    fn test_pressure_uses_actual_elapsed_time_to_sample_before_cutoff() {
        let start = Instant::now();
        let mut history = PressureHistory::new(2.0);
        for (second, cpu_time) in [(0, 0.0), (4, 8.0), (6, 10.0), (10, 15.0)] {
            history.record(sample(start, second, cpu_time));
        }

        // The cutoff is t=5s, so the ratio uses the six seconds from t=4s.
        let pressure = history.pressure(start + Duration::from_secs(10));
        assert_eq!(pressure.ratio_5s, Some(7.0 / 12.0));
    }

    #[test]
    fn test_pressure_retains_all_samples_within_the_lookback() {
        let start = Instant::now();
        let mut history = PressureHistory::new(0.5);
        history.stats_interval = Duration::from_millis(97);
        let elapsed_at = |n: u64| Duration::from_millis(n * 97);
        for n in 0..=700 {
            let elapsed = elapsed_at(n);
            history.record(ProcessCpuSample {
                at: start + elapsed,
                cpu_time: elapsed.as_secs_f64().powi(2) / 1000.0,
            });
        }
        let latest = history.latest.unwrap();
        let pressure = history.pressure(latest.at);
        // The 5s and 60s cutoffs are 52 and 619 samples behind the latest.
        let expected_ratio =
            |baseline| (elapsed_at(700) + elapsed_at(baseline)).as_secs_f64() / 500.0;
        assert!((pressure.ratio_5s.unwrap() - expected_ratio(648)).abs() < 1e-12);
        assert!((pressure.ratio_60s.unwrap() - expected_ratio(81)).abs() < 1e-12);
        assert_eq!(history.samples.len(), 620);
        assert_eq!(history.samples[0].at, start + elapsed_at(81));
        assert!(
            history
                .pressure(latest.at + Duration::from_millis(195))
                .ratio_60s
                .is_none()
        );
    }
}
