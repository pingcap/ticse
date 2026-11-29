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
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::{
    FutureExt,
    future::{Either, select},
    pin_mut,
};
use kvengine::{CompactionObservation, Engine, config::LocalCompactionAdmissionConfig};
use prometheus::{
    GaugeVec, Histogram, HistogramOpts, IntGaugeVec, core::Metric,
    proto::Histogram as HistogramSnapshot, register_gauge_vec, register_int_gauge_vec,
};
use resource_control::{TotalCpuMonitor, TotalCpuPressure};
use tikv::server::metrics::grpc_msg_duration_buckets;
use tikv_util::{retry::sleep_async, sys::sample_memory_high_water, worker::Worker};

const TICK: Duration = Duration::from_secs(1);
const CRITICAL_CONFIRMATION: Duration = Duration::from_secs(5);
const OBSERVATION: Duration = Duration::from_secs(120);
const MAX_BACKOFF: Duration = Duration::from_secs(960);
const READ_WINDOW: Duration = Duration::from_secs(10);
const MAX_READ_SAMPLE_GAP: Duration = Duration::from_millis(1500);

lazy_static::lazy_static! {
    static ref PROPOSED_LIMIT: IntGaugeVec = register_int_gauge_vec!(
        "tikv_server_local_compaction_proposed_limit",
        "Shadow local compaction concurrency limit; not enforced",
        &["store_id"],
    ).unwrap();
    static ref CPU_PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_server_local_compaction_cpu_pressure_ratio",
        "Process CPU pressure normalized by effective cores; NaN when unavailable",
        &["store_id", "window"],
    ).unwrap();
    static ref CPU_SAMPLE_AGE: GaugeVec = register_gauge_vec!(
        "tikv_server_local_compaction_cpu_sample_age_seconds",
        "Age of the latest process CPU sample; NaN before the first sample",
        &["store_id"],
    ).unwrap();
    static ref READ_P999: GaugeVec = register_gauge_vec!(
        "tikv_server_local_compaction_foreground_read_p999_seconds",
        "Upper bucket bound of the recent foreground read P999; zero if no reads, NaN if unavailable",
        &["store_id"],
    ).unwrap();
    static ref DECISION: IntGaugeVec = register_int_gauge_vec!(
        "tikv_server_local_compaction_decision",
        "Latest shadow decision reason (1 for the current reason)",
        &["store_id", "reason"],
    ).unwrap();
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reason {
    MissingCpu,
    MissingWork,
    MissingSafety,
    CriticalConfirming,
    Critical,
    Stressed,
    NoExcessWork,
    Memory,
    Disk,
    ReadLatency,
    Stalled,
    Cooldown,
    AwaitingStart,
    ObservingProbe,
    Increased,
    AtLimit,
    IdleReset,
}

impl Reason {
    fn label(self) -> &'static str {
        match self {
            Self::MissingCpu => "missing_cpu",
            Self::MissingWork => "missing_work",
            Self::MissingSafety => "missing_safety",
            Self::CriticalConfirming => "critical_confirming",
            Self::Critical => "critical",
            Self::Stressed => "stressed",
            Self::NoExcessWork => "no_excess_work",
            Self::Memory => "memory_high_water",
            Self::Disk => "disk_low_space",
            Self::ReadLatency => "read_latency",
            Self::Stalled => "stalled",
            Self::Cooldown => "cooldown",
            Self::AwaitingStart => "awaiting_start",
            Self::ObservingProbe => "observing_probe",
            Self::Increased => "increased",
            Self::AtLimit => "at_limit",
            Self::IdleReset => "idle_reset",
        }
    }
}

#[derive(Clone, Copy)]
enum ReadLatency {
    NoReads,
    P999(f64),
}

impl ReadLatency {
    fn seconds(self) -> f64 {
        match self {
            Self::NoReads => 0.0,
            Self::P999(seconds) => seconds,
        }
    }
}

struct Safety {
    memory_high: Option<bool>,
    disk_low: Option<bool>,
    reads: Option<ReadLatency>,
}

/// CPU headroom for growth, or `None` until both windows are available.
fn has_cpu_headroom(cpu: &TotalCpuPressure) -> Option<bool> {
    let (short, long) = cpu.ratio_5s.zip(cpu.ratio_60s)?;
    Some(short < cpu.severity_threshold.critical && long < cpu.severity_threshold.stressed)
}

struct Policy {
    limit: usize,
    max: usize,
    read_budget: f64,
    stall_timeout: Duration,
    idle_since: Option<Instant>,
    waiting_since: Option<Instant>,
    cooldown_until: Option<Instant>,
    next_cooldown: Duration,
}

impl Policy {
    fn new(max: usize, read_budget: Duration, stall_timeout: Duration) -> Self {
        Self {
            limit: 0,
            max,
            read_budget: read_budget.as_secs_f64(),
            stall_timeout,
            idle_since: None,
            waiting_since: None,
            cooldown_until: None,
            next_cooldown: OBSERVATION,
        }
    }

    fn evaluate(
        &mut self,
        now: Instant,
        cpu: TotalCpuPressure,
        work: Option<CompactionObservation>,
        safety: Safety,
    ) -> Reason {
        let known_idle = work.is_some_and(|work| {
            work.eligible_waiting == 0 && !work.eligible_active && !work.unclassified_waiters
        });
        if !known_idle {
            self.idle_since = None;
        }
        if let Some(work) = work {
            if work.eligible_waiting > 0 {
                self.waiting_since.get_or_insert(now);
            } else if !work.unclassified_waiters {
                self.waiting_since = None;
            }
        }

        if cpu
            .critical_for
            .is_some_and(|duration| duration >= CRITICAL_CONFIRMATION)
        {
            if self.limit > 0 {
                self.limit = 0;
                self.cooldown_until = Some(now + self.next_cooldown);
                self.next_cooldown = (self.next_cooldown * 2).min(MAX_BACKOFF);
            }
            return Reason::Critical;
        }
        if known_idle
            && now.duration_since(*self.idle_since.get_or_insert(now)) >= OBSERVATION
            && self.limit > 0
        {
            self.limit = 0;
            return Reason::IdleReset;
        }
        if cpu.critical_for.is_some() {
            return Reason::CriticalConfirming;
        }
        let Some(has_headroom) = has_cpu_headroom(&cpu) else {
            return Reason::MissingCpu;
        };
        if !has_headroom {
            return Reason::Stressed;
        }
        if self.cooldown_until.is_some_and(|until| now < until) {
            return Reason::Cooldown;
        }
        let Some(work) = work else {
            return Reason::MissingWork;
        };
        let (Some(memory_high), Some(disk_low), Some(reads)) =
            (safety.memory_high, safety.disk_low, safety.reads)
        else {
            return Reason::MissingSafety;
        };
        if memory_high {
            return Reason::Memory;
        }
        if disk_low {
            return Reason::Disk;
        }
        if reads.seconds() > self.read_budget {
            return Reason::ReadLatency;
        }
        if work.eligible_waiting > 0
            && self.waiting_since.is_some_and(|since| {
                let progress = work
                    .last_success_at
                    .map_or(since, |success| success.max(since));
                now.saturating_duration_since(progress) >= self.stall_timeout
            })
        {
            return Reason::Stalled;
        }
        if self.limit > 0 {
            let Some(started) = work.probe_started_at else {
                return Reason::AwaitingStart;
            };
            if now.saturating_duration_since(started) < OBSERVATION {
                return Reason::ObservingProbe;
            }
            self.next_cooldown = OBSERVATION;
        }
        if self.limit == self.max {
            return Reason::AtLimit;
        }
        let unused = self.limit.saturating_sub(work.local_running);
        if work.eligible_waiting <= unused {
            return if work.unclassified_waiters {
                Reason::MissingWork
            } else {
                Reason::NoExcessWork
            };
        }
        self.limit += 1;
        Reason::Increased
    }
}

/// Use the existing RPC bucket boundaries, but a fresh per-store histogram:
/// thread-local auto-flush can strand the last observations of an idle thread.
pub(super) fn read_histogram() -> Histogram {
    Histogram::with_opts(
        HistogramOpts::new(
            "local_compaction_foreground_reads",
            "Foreground read latency",
        )
        .buckets(grpc_msg_duration_buckets()),
    )
    .unwrap()
}

#[derive(Default)]
struct ReadWindow(VecDeque<(Instant, HistogramSnapshot)>);

impl ReadWindow {
    fn record(&mut self, now: Instant, latest: HistogramSnapshot) -> Option<ReadLatency> {
        if let Some((at, previous)) = self.0.back() {
            let elapsed = now.saturating_duration_since(*at);
            if elapsed < TICK / 2 {
                // Do not interpret timer catch-up as independent observations.
                return None;
            }
            if elapsed > MAX_READ_SAMPLE_GAP || histogram_delta(previous, &latest).is_none() {
                self.0.clear();
            }
        }
        while self
            .0
            .get(1)
            .is_some_and(|(at, _)| now.duration_since(*at) >= READ_WINDOW)
        {
            self.0.pop_front();
        }
        let reads = self.0.front().and_then(|(at, previous)| {
            (now.duration_since(*at) >= READ_WINDOW)
                .then(|| histogram_delta(previous, &latest))
                .flatten()
        });
        self.0.push_back((now, latest));
        reads
    }
}

fn histogram_delta(
    previous: &HistogramSnapshot,
    latest: &HistogramSnapshot,
) -> Option<ReadLatency> {
    let count = latest
        .get_sample_count()
        .checked_sub(previous.get_sample_count())?;
    let rank = count - count / 1000; // ceil(0.999 * count), with no integer overflow
    let mut p999 = f64::INFINITY;
    let mut last_delta = 0;
    let buckets = latest.get_bucket();
    let previous_buckets = previous.get_bucket();
    if buckets.len() != previous_buckets.len() || buckets.is_empty() {
        return None;
    }
    for (bucket, old) in buckets.iter().zip(previous_buckets) {
        if bucket.get_upper_bound() != old.get_upper_bound() {
            return None;
        }
        let delta = bucket
            .get_cumulative_count()
            .checked_sub(old.get_cumulative_count())?;
        if !(last_delta..=count).contains(&delta) {
            return None;
        }
        if delta >= rank && p999.is_infinite() {
            p999 = bucket.get_upper_bound();
        }
        last_delta = delta;
    }
    Some(if count == 0 {
        ReadLatency::NoReads
    } else {
        ReadLatency::P999(p999)
    })
}

struct Observer {
    policy: Policy,
    reads: ReadWindow,
    last_reason: Option<Reason>,
    store_id: String,
}

impl Observer {
    fn tick(
        &mut self,
        engine: &Engine,
        cpu: &TotalCpuMonitor,
        read_histogram: &Histogram,
        work: Option<CompactionObservation>,
    ) {
        let now = Instant::now();
        let cpu = cpu.pressure(now);
        let reads = self
            .reads
            .record(now, read_histogram.metric().take_histogram());
        let safety = if cpu.critical_for.is_none() && has_cpu_headroom(&cpu) == Some(true) {
            Safety {
                memory_high: sample_memory_high_water(),
                disk_low: engine.sample_critical_low_space(),
                reads,
            }
        } else {
            Safety {
                memory_high: None,
                disk_low: None,
                reads,
            }
        };
        let old_limit = self.policy.limit;
        let reason = self.policy.evaluate(now, cpu, work, safety);
        if old_limit != self.policy.limit {
            engine.observe_compaction_limit(self.policy.limit);
        }
        let store = &self.store_id;
        PROPOSED_LIMIT
            .with_label_values(&[store])
            .set(self.policy.limit as i64);
        CPU_PRESSURE
            .with_label_values(&[store, "5s"])
            .set(cpu.ratio_5s.unwrap_or(f64::NAN));
        CPU_PRESSURE
            .with_label_values(&[store, "60s"])
            .set(cpu.ratio_60s.unwrap_or(f64::NAN));
        CPU_SAMPLE_AGE
            .with_label_values(&[store])
            .set(cpu.sample_age.map_or(f64::NAN, |age| age.as_secs_f64()));
        READ_P999
            .with_label_values(&[store])
            .set(reads.map_or(f64::NAN, ReadLatency::seconds));
        if self.last_reason != Some(reason) {
            if let Some(previous) = self.last_reason.replace(reason) {
                DECISION
                    .with_label_values(&[store, previous.label()])
                    .set(0);
            }
            DECISION.with_label_values(&[store, reason.label()]).set(1);
        }
    }
}

pub(super) fn spawn(
    worker: &Worker,
    engine: Engine,
    cpu: Arc<TotalCpuMonitor>,
    read_histogram: Histogram,
    config: &LocalCompactionAdmissionConfig,
) {
    let observer = Arc::new(Mutex::new(Observer {
        policy: Policy::new(
            engine.opts.num_compactors,
            config.read_p999_budget.0,
            config.stall_timeout.0,
        ),
        reads: ReadWindow::default(),
        last_reason: None,
        store_id: engine.get_engine_id().to_string(),
    }));
    worker.spawn_interval_async_task(TICK, move || {
        let (engine, cpu, reads, observer) = (
            engine.clone(),
            cpu.clone(),
            read_histogram.clone(),
            observer.clone(),
        );
        async move {
            // A backed-up compaction runner must not stop CPU retreat checks.
            let timeout = sleep_async(TICK / 4).fuse();
            let sample = engine.observe_compaction();
            pin_mut!(timeout, sample);
            let work = match select(sample, timeout).await {
                Either::Left((work, _)) => work,
                Either::Right(_) => None,
            };
            observer.lock().unwrap().tick(&engine, &cpu, &reads, work);
        }
    });
}

#[cfg(test)]
mod tests {
    use resource_control::SeverityThreshold;

    use super::*;

    fn cpu(ratio: f64) -> TotalCpuPressure {
        TotalCpuPressure {
            ratio_5s: Some(ratio),
            ratio_60s: Some(ratio),
            ..Default::default()
        }
    }

    fn work() -> CompactionObservation {
        CompactionObservation {
            eligible_waiting: 4,
            unclassified_waiters: false,
            eligible_active: false,
            local_running: 0,
            probe_started_at: None,
            last_success_at: None,
        }
    }

    fn safe() -> Safety {
        Safety {
            memory_high: Some(false),
            disk_low: Some(false),
            reads: Some(ReadLatency::NoReads),
        }
    }

    fn policy() -> Policy {
        Policy::new(4, Duration::from_millis(25), Duration::from_secs(300))
    }

    #[test]
    fn test_local_compaction_admission_waits_for_real_probe_start() {
        let base = Instant::now();
        let at = |s| base + Duration::from_secs(s);
        for start_delay in [0, 75] {
            let mut policy = policy();
            let mut work = work();
            assert_eq!(
                policy.evaluate(base, TotalCpuPressure::default(), Some(work), safe()),
                Reason::MissingCpu
            );
            assert_eq!(
                policy.evaluate(at(60), cpu(0.25), Some(work), safe()),
                Reason::Increased
            );
            assert_eq!(policy.limit, 1);

            let started = at(60 + start_delay);
            if start_delay != 0 {
                assert_eq!(
                    policy.evaluate(started, cpu(0.25), Some(work), safe()),
                    Reason::AwaitingStart
                );
            }
            work.probe_started_at = Some(started);
            work.local_running = 1;
            assert_eq!(
                policy.evaluate(started + OBSERVATION / 2, cpu(0.25), Some(work), safe()),
                Reason::ObservingProbe
            );
            assert_eq!(policy.limit, 1);
            assert_eq!(
                policy.evaluate(started + OBSERVATION, cpu(0.25), Some(work), safe()),
                Reason::Increased
            );
            assert_eq!(policy.limit, 2);
            assert_eq!(
                policy.evaluate(started + OBSERVATION + TICK, cpu(0.45), Some(work), safe()),
                Reason::Stressed
            );
            assert_eq!(policy.limit, 2);
        }
    }

    #[test]
    fn test_local_compaction_admission_retreats_during_probe_and_backs_off() {
        let mut policy = policy();
        let now = Instant::now();
        let mut work = work();
        let mut at = now;
        for expected_delay in [120, 240, 480, 960, 960] {
            // Known progress keeps a persistent queue from testing the stall veto.
            work.last_success_at = Some(at);
            assert_eq!(
                policy.evaluate(at, cpu(0.25), Some(work), safe()),
                Reason::Increased
            );
            work.probe_started_at = Some(at);
            work.local_running = 1;
            let mut critical = TotalCpuPressure {
                ratio_5s: Some(0.75),
                ratio_60s: Some(0.25),
                critical_for: Some(Duration::from_secs(4)),
                ..Default::default()
            };
            assert_eq!(
                policy.evaluate(at + Duration::from_secs(4), critical, Some(work), safe()),
                Reason::CriticalConfirming
            );
            at += CRITICAL_CONFIRMATION;
            critical.critical_for = Some(CRITICAL_CONFIRMATION);
            assert_eq!(
                policy.evaluate(at, critical, None, safe()),
                Reason::Critical
            );
            assert_eq!(policy.limit, 0);
            // Outstanding work isn't modified by the retreat.
            assert_eq!(work.local_running, 1);
            work.probe_started_at = None;
            work.local_running = 0;
            at += Duration::from_secs(expected_delay);
            assert_eq!(
                policy.evaluate(at - TICK, cpu(0.25), Some(work), safe()),
                Reason::Cooldown
            );
        }
    }

    #[test]
    fn test_local_compaction_admission_requires_each_safety_signal_and_progress() {
        let start = Instant::now();
        let mut work = work();
        for (safety, reason) in [
            (
                Safety {
                    memory_high: Some(true),
                    ..safe()
                },
                Reason::Memory,
            ),
            (
                Safety {
                    disk_low: Some(true),
                    ..safe()
                },
                Reason::Disk,
            ),
            (
                Safety {
                    reads: Some(ReadLatency::P999(0.026)),
                    ..safe()
                },
                Reason::ReadLatency,
            ),
            (
                Safety {
                    reads: None,
                    ..safe()
                },
                Reason::MissingSafety,
            ),
            (
                Safety {
                    memory_high: None,
                    ..safe()
                },
                Reason::MissingSafety,
            ),
            (
                Safety {
                    disk_low: None,
                    ..safe()
                },
                Reason::MissingSafety,
            ),
        ] {
            let mut policy = policy();
            assert_eq!(
                policy.evaluate(start, cpu(0.25), Some(work), safety),
                reason
            );
            assert_eq!(policy.limit, 0);
        }
        let mut policy = policy();
        assert_eq!(
            policy.evaluate(start, cpu(0.25), None, safe()),
            Reason::MissingWork
        );
        let at_stressed_threshold = TotalCpuPressure {
            severity_threshold: SeverityThreshold {
                stressed: 0.25,
                ..Default::default()
            },
            ..cpu(0.25)
        };
        assert_eq!(
            policy.evaluate(start, at_stressed_threshold, Some(work), safe()),
            Reason::Stressed
        );
        let at_critical_threshold = TotalCpuPressure {
            ratio_5s: Some(0.625),
            severity_threshold: SeverityThreshold {
                critical: 0.625,
                ..Default::default()
            },
            ..cpu(0.25)
        };
        assert_eq!(
            policy.evaluate(start, at_critical_threshold, Some(work), safe()),
            Reason::Stressed
        );
        let stalled_at = start + policy.stall_timeout;
        assert_eq!(
            policy.evaluate(stalled_at, cpu(0.25), Some(work), safe()),
            Reason::Stalled
        );
        work.last_success_at = Some(stalled_at);
        let below_default_thresholds = TotalCpuPressure {
            ratio_5s: at_critical_threshold.ratio_5s,
            ratio_60s: Some(0.35),
            ..Default::default()
        };
        assert_eq!(
            policy.evaluate(stalled_at, below_default_thresholds, Some(work), safe()),
            Reason::Increased
        );
    }

    #[test]
    fn test_local_compaction_admission_discards_unused_limit_after_known_idle() {
        let start = Instant::now();
        let mut policy = policy();
        let mut work = work();
        assert_eq!(
            policy.evaluate(start, cpu(0.25), Some(work), safe()),
            Reason::Increased
        );
        work.eligible_waiting = 0;
        work.unclassified_waiters = true;
        policy.evaluate(start + TICK, cpu(0.25), Some(work), safe());
        policy.evaluate(start + OBSERVATION, cpu(0.25), Some(work), safe());
        assert_eq!(policy.limit, 1);
        work.unclassified_waiters = false;
        let idle = start + OBSERVATION + TICK;
        policy.evaluate(idle, TotalCpuPressure::default(), Some(work), safe());
        assert_eq!(
            policy.evaluate(
                idle + OBSERVATION,
                TotalCpuPressure::default(),
                Some(work),
                safe()
            ),
            Reason::IdleReset
        );
        assert_eq!(policy.limit, 0);
        work.eligible_waiting = 1;
        assert_eq!(
            policy.evaluate(idle + OBSERVATION + TICK, cpu(0.25), Some(work), safe()),
            Reason::Increased
        );
        assert_eq!(policy.limit, 1);
    }

    #[test]
    fn test_local_compaction_admission_read_buckets_distinguish_idle_and_missing() {
        let histogram = read_histogram();
        let start = Instant::now();
        let mut window = ReadWindow::default();
        for tick in 0..10 {
            assert!(
                window
                    .record(start + TICK * tick, histogram.metric().take_histogram())
                    .is_none()
            );
        }
        assert!(matches!(
            window.record(start + READ_WINDOW, histogram.metric().take_histogram()),
            Some(ReadLatency::NoReads)
        ));
        for _ in 0..999 {
            histogram.observe(0.001);
        }
        histogram.observe(1.0);
        let p999 = window
            .record(
                start + READ_WINDOW + TICK,
                histogram.metric().take_histogram(),
            )
            .unwrap();
        assert_eq!(p999.seconds(), 0.0016);
        histogram.observe(1.0);
        let p999 = window
            .record(
                start + READ_WINDOW + TICK * 2,
                histogram.metric().take_histogram(),
            )
            .unwrap();
        assert_eq!(p999.seconds(), 1.6384);
        assert!(
            window
                .record(
                    start + READ_WINDOW + TICK * 4,
                    histogram.metric().take_histogram()
                )
                .is_none()
        );
    }
}
