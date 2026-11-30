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
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use futures::{
    FutureExt,
    future::{Either, select},
    pin_mut,
};
use kvengine::{CompactionObservation, Engine, config::LocalCompactionAdmissionConfig};
use prometheus::{GaugeVec, IntGaugeVec, register_gauge_vec, register_int_gauge_vec};
use resource_control::{TotalCpuMonitor, TotalCpuPressure};
use tikv_util::{retry::sleep_async, worker::Worker};

const TICK: Duration = Duration::from_secs(1);
const CRITICAL_CONFIRMATION: Duration = Duration::from_secs(5);
const OBSERVATION: Duration = Duration::from_secs(120);
const MAX_BACKOFF: Duration = Duration::from_secs(960);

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
    CriticalConfirming,
    Critical,
    Stressed,
    NoExcessWork,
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
            Self::CriticalConfirming => "critical_confirming",
            Self::Critical => "critical",
            Self::Stressed => "stressed",
            Self::NoExcessWork => "no_excess_work",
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

/// CPU headroom for growth, or `None` until both windows are available.
fn has_cpu_headroom(cpu: &TotalCpuPressure) -> Option<bool> {
    let (short, long) = cpu.ratio_5s.zip(cpu.ratio_60s)?;
    Some(short < cpu.severity_threshold.critical && long < cpu.severity_threshold.stressed)
}

struct Policy {
    limit: usize,
    max: usize,
    stall_timeout: Duration,
    idle_since: Option<Instant>,
    waiting_since: Option<Instant>,
    cooldown_until: Option<Instant>,
    next_cooldown: Duration,
}

impl Policy {
    fn new(max: usize, stall_timeout: Duration) -> Self {
        Self {
            limit: 0,
            max,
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
    ) -> Reason {
        let known_idle = work.is_some_and(|work| {
            work.eligible_waiting == 0 && work.eligible_active == 0 && !work.unclassified_waiters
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
        // TODO: Consider memory pressure, disk space, and foreground read latency
        // before increasing the proposed limit.
        self.limit += 1;
        Reason::Increased
    }
}

struct AdmissionController {
    policy: Policy,
    last_reason: Option<Reason>,
    store_id: String,
}

impl AdmissionController {
    fn tick(
        &mut self,
        engine: &Engine,
        cpu: &TotalCpuMonitor,
        work: Option<CompactionObservation>,
    ) {
        let now = Instant::now();
        let cpu = cpu.pressure(now);
        let old_limit = self.policy.limit;
        let reason = self.policy.evaluate(now, cpu, work);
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
    config: &LocalCompactionAdmissionConfig,
) {
    let controller = Arc::new(Mutex::new(AdmissionController {
        policy: Policy::new(engine.opts.num_compactors, config.stall_timeout.0),
        last_reason: None,
        store_id: engine.get_engine_id().to_string(),
    }));
    worker.spawn_interval_async_task(TICK, move || {
        let (engine, cpu, controller) = (engine.clone(), cpu.clone(), controller.clone());
        async move {
            // A backed-up compaction runner must not stop CPU retreat checks.
            let timeout = sleep_async(TICK / 4).fuse();
            let sample = engine.observe_compaction();
            pin_mut!(timeout, sample);
            let work = match select(sample, timeout).await {
                Either::Left((work, _)) => work,
                Either::Right(_) => None,
            };
            controller.lock().unwrap().tick(&engine, &cpu, work);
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
            eligible_active: 0,
            local_running: 0,
            probe_started_at: None,
            last_success_at: None,
        }
    }

    fn policy() -> Policy {
        Policy::new(4, Duration::from_secs(300))
    }

    #[test]
    fn test_local_compaction_admission_waits_for_real_probe_start() {
        let base = Instant::now();
        let at = |s| base + Duration::from_secs(s);
        for start_delay in [0, 75] {
            let mut policy = policy();
            let mut work = work();
            assert_eq!(
                policy.evaluate(base, TotalCpuPressure::default(), Some(work)),
                Reason::MissingCpu
            );
            assert_eq!(
                policy.evaluate(at(60), cpu(0.25), Some(work)),
                Reason::Increased
            );
            assert_eq!(policy.limit, 1);

            let started = at(60 + start_delay);
            if start_delay != 0 {
                assert_eq!(
                    policy.evaluate(started, cpu(0.25), Some(work)),
                    Reason::AwaitingStart
                );
            }
            work.probe_started_at = Some(started);
            work.eligible_active = 1;
            work.local_running = 1;
            assert_eq!(
                policy.evaluate(started + OBSERVATION / 2, cpu(0.25), Some(work)),
                Reason::ObservingProbe
            );
            assert_eq!(policy.limit, 1);
            assert_eq!(
                policy.evaluate(started + OBSERVATION, cpu(0.25), Some(work)),
                Reason::Increased
            );
            assert_eq!(policy.limit, 2);
            assert_eq!(
                policy.evaluate(started + OBSERVATION + TICK, cpu(0.45), Some(work)),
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
                policy.evaluate(at, cpu(0.25), Some(work)),
                Reason::Increased
            );
            work.probe_started_at = Some(at);
            work.eligible_active = 1;
            work.local_running = 1;
            let mut critical = TotalCpuPressure {
                ratio_5s: Some(0.75),
                ratio_60s: Some(0.25),
                critical_for: Some(Duration::from_secs(4)),
                ..Default::default()
            };
            assert_eq!(
                policy.evaluate(at + Duration::from_secs(4), critical, Some(work)),
                Reason::CriticalConfirming
            );
            at += CRITICAL_CONFIRMATION;
            critical.critical_for = Some(CRITICAL_CONFIRMATION);
            assert_eq!(policy.evaluate(at, critical, None), Reason::Critical);
            assert_eq!(policy.limit, 0);
            // Outstanding work isn't modified by the retreat.
            assert_eq!(work.local_running, 1);
            work.probe_started_at = None;
            work.eligible_active = 0;
            work.local_running = 0;
            at += Duration::from_secs(expected_delay);
            assert_eq!(
                policy.evaluate(at - TICK, cpu(0.25), Some(work)),
                Reason::Cooldown
            );
        }
    }

    #[test]
    fn test_local_compaction_admission_requires_work_cpu_headroom_and_progress() {
        let start = Instant::now();
        let mut work = work();
        let mut policy = policy();
        assert_eq!(policy.evaluate(start, cpu(0.25), None), Reason::MissingWork);
        let at_stressed_threshold = TotalCpuPressure {
            severity_threshold: SeverityThreshold {
                stressed: 0.25,
                ..Default::default()
            },
            ..cpu(0.25)
        };
        assert_eq!(
            policy.evaluate(start, at_stressed_threshold, Some(work)),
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
            policy.evaluate(start, at_critical_threshold, Some(work)),
            Reason::Stressed
        );
        let stalled_at = start + policy.stall_timeout;
        assert_eq!(
            policy.evaluate(stalled_at, cpu(0.25), Some(work)),
            Reason::Stalled
        );
        work.last_success_at = Some(stalled_at);
        let below_default_thresholds = TotalCpuPressure {
            ratio_5s: at_critical_threshold.ratio_5s,
            ratio_60s: Some(0.35),
            ..Default::default()
        };
        assert_eq!(
            policy.evaluate(stalled_at, below_default_thresholds, Some(work)),
            Reason::Increased
        );
    }

    #[test]
    fn test_local_compaction_admission_discards_unused_limit_after_known_idle() {
        let start = Instant::now();
        let mut policy = policy();
        let mut work = work();
        assert_eq!(
            policy.evaluate(start, cpu(0.25), Some(work)),
            Reason::Increased
        );
        work.eligible_waiting = 0;
        work.unclassified_waiters = true;
        policy.evaluate(start + TICK, cpu(0.25), Some(work));
        policy.evaluate(start + OBSERVATION, cpu(0.25), Some(work));
        assert_eq!(policy.limit, 1);
        work.unclassified_waiters = false;
        let idle = start + OBSERVATION + TICK;
        policy.evaluate(idle, TotalCpuPressure::default(), Some(work));
        assert_eq!(
            policy.evaluate(idle + OBSERVATION, TotalCpuPressure::default(), Some(work)),
            Reason::IdleReset
        );
        assert_eq!(policy.limit, 0);
        work.eligible_waiting = 1;
        assert_eq!(
            policy.evaluate(idle + OBSERVATION + TICK, cpu(0.25), Some(work)),
            Reason::Increased
        );
        assert_eq!(policy.limit, 1);
    }
}
