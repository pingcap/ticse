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
use prometheus::{
    Gauge, GaugeVec, IntGauge, register_gauge, register_gauge_vec, register_int_gauge,
    register_int_gauge_vec,
};
use prometheus_static_metric::{make_static_metric, register_static_int_gauge_vec};
use resource_control::{TotalCpuMonitor, TotalCpuPressure};
use tikv_util::{retry::sleep_async, worker::Worker};

const TICK: Duration = Duration::from_secs(1);
const OBSERVATION: Duration = Duration::from_secs(120);
const MAX_BACKOFF: Duration = Duration::from_secs(960);

make_static_metric! {
    label_enum Reason {
        missing_cpu,
        missing_work,
        critical_confirming,
        critical,
        stressed,
        no_excess_work,
        stalled,
        cooldown,
        awaiting_start,
        observing_probe,
        increased,
        at_limit,
        idle_reset,
    }

    struct DecisionGaugeVec: IntGauge {
        "reason" => Reason,
    }
}

lazy_static::lazy_static! {
    static ref PROPOSED_LIMIT: IntGauge = register_int_gauge!(
        "tikv_server_local_compaction_proposed_limit",
        "Shadow local compaction concurrency limit; not enforced",
    ).unwrap();
    static ref CPU_PRESSURE: GaugeVec = register_gauge_vec!(
        "tikv_server_local_compaction_cpu_pressure_ratio",
        "Process CPU pressure normalized by effective cores; NaN when unavailable",
        &["window"],
    ).unwrap();
    static ref CPU_SAMPLE_AGE: Gauge = register_gauge!(
        "tikv_server_local_compaction_cpu_sample_age_seconds",
        "Age of the latest process CPU sample; NaN before the first sample",
    ).unwrap();
    static ref DECISION: DecisionGaugeVec = register_static_int_gauge_vec!(
        DecisionGaugeVec,
        "tikv_server_local_compaction_decision",
        "Latest shadow decision reason (1 for the current reason)",
        &["reason"],
    ).unwrap();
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
    last_handled_critical_at: Option<Instant>,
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
            last_handled_critical_at: None,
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
        if let Some(idle) =
            work.filter(|work| work.waiting == 0 && work.active == 0 && !work.unclassified_waiters)
        {
            let idle_since = self.idle_since.get_or_insert(now);
            if let Some(ended) = idle.last_activity_end_at {
                *idle_since = (*idle_since).max(ended);
            }
        } else {
            self.idle_since = None;
        }
        if let Some(work) = work {
            if work.waiting > 0 {
                self.waiting_since.get_or_insert(now);
            } else if !work.unclassified_waiters {
                self.waiting_since = None;
            }
        }

        if let Some(confirmed_at) = cpu.last_critical_confirmation_at.filter(|&confirmed_at| {
            self.last_handled_critical_at
                .is_none_or(|handled| confirmed_at > handled)
        }) {
            self.last_handled_critical_at = Some(confirmed_at);
            if self.limit > 0 {
                self.limit = 0;
                self.cooldown_until = Some(now + self.next_cooldown);
                self.next_cooldown = (self.next_cooldown * 2).min(MAX_BACKOFF);
            }
            return Reason::critical;
        }
        if cpu.is_critical() {
            return Reason::critical;
        }
        if self.limit > 0
            && self
                .idle_since
                .is_some_and(|since| now.saturating_duration_since(since) >= OBSERVATION)
        {
            self.limit = 0;
            return Reason::idle_reset;
        }
        if cpu.critical_for.is_some() {
            return Reason::critical_confirming;
        }
        let Some(has_headroom) = has_cpu_headroom(&cpu) else {
            return Reason::missing_cpu;
        };
        if !has_headroom {
            return Reason::stressed;
        }
        if self.cooldown_until.is_some_and(|until| now < until) {
            return Reason::cooldown;
        }
        let Some(work) = work else {
            return Reason::missing_work;
        };
        if work.waiting > 0
            && self.waiting_since.is_some_and(|since| {
                let progress = work
                    .last_success_at
                    .map_or(since, |success| success.max(since));
                now.saturating_duration_since(progress) >= self.stall_timeout
            })
        {
            return Reason::stalled;
        }
        if self.limit > 0 {
            let Some(started) = work.probe_started_at else {
                return Reason::awaiting_start;
            };
            if now.saturating_duration_since(started) < OBSERVATION {
                return Reason::observing_probe;
            }
            self.next_cooldown = OBSERVATION;
        }
        if self.limit == self.max {
            return Reason::at_limit;
        }
        let unused = self.limit.saturating_sub(work.local_running);
        if work.waiting <= unused {
            return if work.unclassified_waiters {
                Reason::missing_work
            } else {
                Reason::no_excess_work
            };
        }
        // TODO: Consider memory pressure, disk space, and foreground read latency
        // before increasing the proposed limit.
        self.limit += 1;
        Reason::increased
    }
}

struct AdmissionController {
    policy: Policy,
    last_reason: Option<Reason>,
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
        PROPOSED_LIMIT.set(self.policy.limit as i64);
        CPU_PRESSURE
            .with_label_values(&["5s"])
            .set(cpu.ratio_5s.unwrap_or(f64::NAN));
        CPU_PRESSURE
            .with_label_values(&["60s"])
            .set(cpu.ratio_60s.unwrap_or(f64::NAN));
        CPU_SAMPLE_AGE.set(cpu.sample_age.map_or(f64::NAN, |age| age.as_secs_f64()));
        if self.last_reason != Some(reason) {
            if let Some(previous) = self.last_reason.replace(reason) {
                DECISION.get(previous).set(0);
            }
            DECISION.get(reason).set(1);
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
            waiting: 4,
            unclassified_waiters: false,
            active: 0,
            local_running: 0,
            probe_started_at: None,
            last_activity_end_at: None,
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
                Reason::missing_cpu
            );
            assert_eq!(
                policy.evaluate(at(60), cpu(0.25), Some(work)),
                Reason::increased
            );
            assert_eq!(policy.limit, 1);

            let started = at(60 + start_delay);
            if start_delay != 0 {
                assert_eq!(
                    policy.evaluate(started, cpu(0.25), Some(work)),
                    Reason::awaiting_start
                );
            }
            work.probe_started_at = Some(started);
            work.active = 1;
            work.local_running = 1;
            assert_eq!(
                policy.evaluate(started + OBSERVATION / 2, cpu(0.25), Some(work)),
                Reason::observing_probe
            );
            assert_eq!(policy.limit, 1);
            assert_eq!(
                policy.evaluate(started + OBSERVATION, cpu(0.25), Some(work)),
                Reason::increased
            );
            assert_eq!(policy.limit, 2);
            assert_eq!(
                policy.evaluate(started + OBSERVATION + TICK, cpu(0.45), Some(work)),
                Reason::stressed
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
                Reason::increased
            );
            work.probe_started_at = Some(at);
            work.active = 1;
            work.local_running = 1;
            let mut critical = TotalCpuPressure {
                ratio_5s: Some(0.75),
                ratio_60s: Some(0.25),
                critical_for: Some(Duration::from_secs(4)),
                ..Default::default()
            };
            assert_eq!(
                policy.evaluate(at + Duration::from_secs(4), critical, Some(work)),
                Reason::critical_confirming
            );
            at += Duration::from_secs(5);
            critical.critical_for = Some(Duration::from_secs(5));
            critical.last_critical_confirmation_at = Some(at);
            assert_eq!(policy.evaluate(at, critical, None), Reason::critical);
            assert_eq!(policy.limit, 0);
            // Outstanding work isn't modified by the retreat.
            assert_eq!(work.local_running, 1);
            work.probe_started_at = None;
            work.active = 0;
            work.local_running = 0;
            at += Duration::from_secs(expected_delay);
            assert_eq!(
                policy.evaluate(at - TICK, cpu(0.25), Some(work)),
                Reason::cooldown
            );
        }
    }

    #[test]
    fn test_local_compaction_admission_retreats_once_after_cpu_recovers_between_ticks() {
        let mut policy = policy();
        let start = Instant::now();
        let work = Some(work());
        assert_eq!(policy.evaluate(start, cpu(0.25), work), Reason::increased);

        let recovered = TotalCpuPressure {
            last_critical_confirmation_at: Some(start + TICK / 2),
            ..cpu(0.25)
        };
        let retreated = start + TICK;
        assert_eq!(
            policy.evaluate(retreated, recovered, work),
            Reason::critical
        );
        assert_eq!(policy.limit, 0);
        assert_eq!(
            policy.evaluate(retreated + TICK, recovered, work),
            Reason::cooldown
        );
        let cooled_down = retreated + OBSERVATION;
        assert_eq!(
            policy.evaluate(cooled_down, recovered, work),
            Reason::increased
        );
        assert_eq!(
            policy.evaluate(cooled_down + TICK, recovered, work),
            Reason::awaiting_start
        );
        assert_eq!(policy.limit, 1);
        assert_eq!(policy.next_cooldown, OBSERVATION * 2);
    }

    #[test]
    fn test_local_compaction_admission_requires_work_cpu_headroom_and_progress() {
        let start = Instant::now();
        let mut work = work();
        let mut policy = policy();
        assert_eq!(
            policy.evaluate(start, cpu(0.25), None),
            Reason::missing_work
        );
        let at_stressed_threshold = TotalCpuPressure {
            severity_threshold: SeverityThreshold {
                stressed: 0.25,
                ..Default::default()
            },
            ..cpu(0.25)
        };
        assert_eq!(
            policy.evaluate(start, at_stressed_threshold, Some(work)),
            Reason::stressed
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
            Reason::stressed
        );
        let stalled_at = start + policy.stall_timeout;
        assert_eq!(
            policy.evaluate(stalled_at, cpu(0.25), Some(work)),
            Reason::stalled
        );
        work.last_success_at = Some(stalled_at);
        let below_default_thresholds = TotalCpuPressure {
            ratio_5s: at_critical_threshold.ratio_5s,
            ratio_60s: Some(0.35),
            ..Default::default()
        };
        assert_eq!(
            policy.evaluate(stalled_at, below_default_thresholds, Some(work)),
            Reason::increased
        );
    }

    #[test]
    fn test_local_compaction_admission_discards_unused_limit_after_known_idle() {
        let start = Instant::now();
        let mut policy = policy();
        let mut work = work();
        assert_eq!(
            policy.evaluate(start, cpu(0.25), Some(work)),
            Reason::increased
        );
        work.waiting = 0;
        policy.evaluate(start + TICK, cpu(0.25), Some(work));
        work.unclassified_waiters = true;
        policy.evaluate(start + OBSERVATION / 2, cpu(0.25), Some(work));
        policy.evaluate(start + OBSERVATION, cpu(0.25), Some(work));
        assert_eq!(policy.limit, 1);
        work.unclassified_waiters = false;
        let idle = start + OBSERVATION + TICK;
        policy.evaluate(idle, TotalCpuPressure::default(), Some(work));
        assert_eq!(policy.limit, 1);
        assert_eq!(
            policy.evaluate(idle + OBSERVATION, TotalCpuPressure::default(), Some(work)),
            Reason::idle_reset
        );
        assert_eq!(policy.limit, 0);
        work.waiting = 1;
        assert_eq!(
            policy.evaluate(idle + OBSERVATION + TICK, cpu(0.25), Some(work)),
            Reason::increased
        );
        assert_eq!(policy.limit, 1);
    }

    #[test]
    fn test_local_compaction_admission_restarts_idle_timer_after_work_between_ticks() {
        let start = Instant::now();
        let mut policy = policy();
        let mut work = work();
        assert_eq!(
            policy.evaluate(start, cpu(0.25), Some(work)),
            Reason::increased
        );
        work.waiting = 0;
        let first_idle = start + TICK;
        policy.evaluate(first_idle, cpu(0.25), Some(work));

        // An attempt starts and ends between polls without any success.
        let original_deadline = first_idle + OBSERVATION;
        policy.evaluate(original_deadline - TICK, cpu(0.25), Some(work));
        let ended = original_deadline - Duration::from_millis(100);
        work.last_activity_end_at = Some(ended);
        policy.evaluate(original_deadline, cpu(0.25), Some(work));
        policy.evaluate(ended + OBSERVATION - TICK, cpu(0.25), Some(work));
        assert_eq!(policy.limit, 1);
        assert_eq!(
            policy.evaluate(ended + OBSERVATION, cpu(0.25), Some(work)),
            Reason::idle_reset
        );
        assert_eq!(policy.limit, 0);
    }
}
