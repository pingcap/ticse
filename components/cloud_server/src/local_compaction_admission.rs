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
use kvengine::{CompactionObservation, Engine, config::LocalCompactionAdmissionMode};
use prometheus::{
    Gauge, GaugeVec, IntGauge, register_gauge, register_gauge_vec, register_int_gauge,
    register_int_gauge_vec,
};
use prometheus_static_metric::{make_static_metric, register_static_int_gauge_vec};
use resource_control::{TotalCpuMonitor, TotalCpuPressure};
use tikv_util::{
    retry::sleep_async,
    sys::{disk, memory_usage_reaches_high_water},
    worker::Worker,
};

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
        resource_pressure,
        no_excess_work,
        cooldown,
        awaiting_start,
        observing_probe,
        observing_proposal,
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
        "Local compaction concurrency limit proposed by the policy",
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
    static ref OVERDUE_JOBS: Gauge = register_gauge!(
        "tikv_server_local_compaction_overdue_jobs",
        "Compaction runner jobs at or beyond the running timeout; NaN when the runner snapshot is unavailable",
    ).unwrap();
    static ref DECISION: DecisionGaugeVec = register_static_int_gauge_vec!(
        DecisionGaugeVec,
        "tikv_server_local_compaction_decision",
        "Latest local compaction policy decision (1 for the current reason)",
        &["reason"],
    ).unwrap();
}

enum GrowthObservation {
    Proposal { last_increase_at: Option<Instant> },
    LocalStart,
}

struct Policy {
    limit: usize,
    max: usize,
    growth_observation: GrowthObservation,
    idle_since: Option<Instant>,
    last_handled_critical_at: Option<Instant>,
    cooldown_until: Option<Instant>,
    next_cooldown: Duration,
    resources_available: bool,
}

impl Policy {
    fn new(max: usize, growth_observation: GrowthObservation) -> Self {
        Self {
            limit: 0,
            max,
            growth_observation,
            idle_since: None,
            last_handled_critical_at: None,
            cooldown_until: None,
            next_cooldown: OBSERVATION,
            resources_available: true,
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
            // Work that starts and ends between ticks restarts the idle timer.
            if let Some(ended) = idle.last_activity_end_at {
                *idle_since = (*idle_since).max(ended);
            }
        } else {
            self.idle_since = None;
        }

        // Handle each confirmation once, even if CPU recovered between ticks.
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
        // The confirmation above already reset the limit if needed. Keep
        // growth blocked while CPU remains critical, even after cooldown.
        if cpu.is_critical() {
            return Reason::critical;
        }

        // Expire unused capacity even without fresh CPU data. The next slot
        // must qualify with new demand and CPU headroom.
        if self.limit > 0
            && self
                .idle_since
                .is_some_and(|since| now.saturating_duration_since(since) >= OBSERVATION)
        {
            self.limit = 0;
            return Reason::idle_reset;
        }

        // Hold while the 5s CPU average is above the critical threshold
        // but has not stayed there for five continuous seconds.
        if cpu.critical_for.is_some() {
            return Reason::critical_confirming;
        }
        // A short spike can block growth even when the long window has headroom.
        match cpu.ratio_5s.zip(cpu.ratio_60s) {
            Some((short, long))
                if short < cpu.severity_threshold.critical
                    && long < cpu.severity_threshold.stressed =>
            {
                self.consider_growth(now, work)
            }
            Some(_) => Reason::stressed,
            None => Reason::missing_cpu,
        }
    }

    fn consider_growth(&mut self, now: Instant, work: Option<CompactionObservation>) -> Reason {
        if !self.resources_available {
            return Reason::resource_pressure;
        }
        if self.cooldown_until.is_some_and(|until| now < until) {
            return Reason::cooldown;
        }
        let Some(work) = work else {
            return Reason::missing_work;
        };
        // Excess work in dry-run means running local tasks plus waiters exceed
        // the proposed limit. In enforce mode, waiters must exceed free local
        // slots, so being over the limit with no waiters does not count.
        let (observation_time, observing, has_excess_work) = match self.growth_observation {
            GrowthObservation::Proposal { last_increase_at } => (
                last_increase_at.map(|started| now.saturating_duration_since(started)),
                Reason::observing_proposal,
                work.waiting.saturating_add(work.local_running) > self.limit,
            ),
            GrowthObservation::LocalStart => (
                work.probe_started_at.map(|_| work.probe_active_for),
                Reason::observing_probe,
                work.waiting > self.limit.saturating_sub(work.local_running),
            ),
        };
        if self.limit > 0 {
            let Some(observed) = observation_time else {
                return Reason::awaiting_start;
            };
            if observed < OBSERVATION {
                return observing;
            }
            self.next_cooldown = OBSERVATION;
        }
        if self.limit == self.max {
            return Reason::at_limit;
        }
        if !has_excess_work {
            return if work.unclassified_waiters {
                Reason::missing_work
            } else {
                Reason::no_excess_work
            };
        }
        self.limit += 1;
        if let GrowthObservation::Proposal { last_increase_at } = &mut self.growth_observation {
            *last_increase_at = Some(now);
        }
        Reason::increased
    }
}

struct AdmissionController {
    policy: Policy,
    last_reason: Option<Reason>,
    published_limit: Option<(usize, bool)>,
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
        // Keep using the Store's existing pressure signals for the live path.
        let mut memory_usage = 0;
        self.policy.resources_available = matches!(
            self.policy.growth_observation,
            GrowthObservation::Proposal { .. }
        ) || (!memory_usage_reaches_high_water(
            &mut memory_usage,
        ) && memory_usage != 0
            && disk::get_disk_capacity() != 0
            && engine.available_space() != u64::MAX
            && !engine.is_critical_low_space());
        let reason = self.policy.evaluate(now, cpu, work);
        let limit = (self.policy.limit, self.policy.resources_available);
        if self.published_limit != Some(limit) {
            engine.observe_compaction_limit(limit.0, limit.1);
            self.published_limit = Some(limit);
        }
        PROPOSED_LIMIT.set(self.policy.limit as i64);
        CPU_PRESSURE
            .with_label_values(&["5s"])
            .set(cpu.ratio_5s.unwrap_or(f64::NAN));
        CPU_PRESSURE
            .with_label_values(&["60s"])
            .set(cpu.ratio_60s.unwrap_or(f64::NAN));
        CPU_SAMPLE_AGE.set(cpu.sample_age.map_or(f64::NAN, |age| age.as_secs_f64()));
        OVERDUE_JOBS.set(work.map_or(f64::NAN, |work| work.overdue_jobs as f64));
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
    mode: LocalCompactionAdmissionMode,
) {
    let growth_observation = match mode {
        LocalCompactionAdmissionMode::Off => return,
        LocalCompactionAdmissionMode::DryRun => GrowthObservation::Proposal {
            last_increase_at: None,
        },
        LocalCompactionAdmissionMode::Enforce => GrowthObservation::LocalStart,
    };
    let controller = Arc::new(Mutex::new(AdmissionController {
        policy: Policy::new(engine.opts.num_compactors, growth_observation),
        last_reason: None,
        published_limit: None,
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
            overdue_jobs: 0,
            active: 0,
            local_running: 0,
            probe_started_at: None,
            probe_active_for: Duration::ZERO,
            last_activity_end_at: None,
        }
    }

    fn policy() -> Policy {
        Policy::new(4, GrowthObservation::LocalStart)
    }

    #[test]
    fn test_local_compaction_admission_dry_run_paces_growth_and_requires_excess_demand() {
        let start = Instant::now();
        let mut policy = Policy::new(
            3,
            GrowthObservation::Proposal {
                last_increase_at: None,
            },
        );
        let mut work = work();
        work.waiting = 1;
        assert_eq!(
            policy.evaluate(start, cpu(0.25), Some(work)),
            Reason::increased
        );
        assert_eq!(policy.limit, 1);

        work.waiting = 2;
        let second = start + OBSERVATION;
        assert_eq!(
            policy.evaluate(second - TICK, cpu(0.25), Some(work)),
            Reason::observing_proposal
        );
        assert_eq!(policy.limit, 1);
        assert_eq!(
            policy.evaluate(second, cpu(0.25), Some(work)),
            Reason::increased
        );
        assert_eq!(policy.limit, 2);

        let third = second + OBSERVATION;
        assert_eq!(
            policy.evaluate(third - TICK, cpu(0.25), Some(work)),
            Reason::observing_proposal
        );
        // One local task and one waiter fit within the two proposed slots.
        work.waiting = 1;
        work.active = 1;
        work.local_running = 1;
        work.probe_started_at = Some(third - TICK);
        assert_eq!(
            policy.evaluate(third, cpu(0.25), Some(work)),
            Reason::no_excess_work
        );
        // A second waiter justifies another slot without waiting for the probe.
        work.waiting = 2;
        assert_eq!(
            policy.evaluate(third + TICK, cpu(0.25), Some(work)),
            Reason::increased
        );
        assert_eq!(policy.limit, 3);
        assert_eq!(
            policy.evaluate(third + TICK + OBSERVATION, cpu(0.25), Some(work)),
            Reason::at_limit
        );
    }

    #[test]
    fn test_local_compaction_admission_dry_run_grows_with_only_running_local_work() {
        let start = Instant::now();
        let mut policy = Policy::new(
            4,
            GrowthObservation::Proposal {
                last_increase_at: None,
            },
        );
        let work = Some(CompactionObservation {
            waiting: 0,
            active: 2,
            local_running: 2,
            ..work()
        });
        assert_eq!(policy.evaluate(start, cpu(0.25), work), Reason::increased);
        assert_eq!(policy.limit, 1);
        assert_eq!(
            policy.evaluate(start + OBSERVATION, cpu(0.25), work),
            Reason::increased
        );
        assert_eq!(policy.limit, 2);
        assert_eq!(
            policy.evaluate(start + OBSERVATION * 2, cpu(0.25), work),
            Reason::no_excess_work
        );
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
            work.probe_active_for = OBSERVATION / 2;
            assert_eq!(
                policy.evaluate(started + OBSERVATION / 2, cpu(0.25), Some(work)),
                Reason::observing_probe
            );
            assert_eq!(policy.limit, 1);
            work.probe_active_for = OBSERVATION;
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
    fn test_local_compaction_admission_requires_work_and_cpu_headroom() {
        let start = Instant::now();
        let work = Some(work());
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
            policy.evaluate(start, at_stressed_threshold, work),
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
            policy.evaluate(start, at_critical_threshold, work),
            Reason::stressed
        );
        let below_default_thresholds = TotalCpuPressure {
            ratio_5s: at_critical_threshold.ratio_5s,
            ratio_60s: Some(0.35),
            ..Default::default()
        };
        assert_eq!(
            policy.evaluate(start, below_default_thresholds, work),
            Reason::increased
        );
    }

    #[test]
    fn test_local_compaction_admission_grows_with_an_overdue_job() {
        let start = Instant::now();
        let mut policy = policy();
        let mut work = work();
        work.active = 1;
        work.overdue_jobs = 1;
        assert_eq!(
            policy.evaluate(start, cpu(0.25), Some(work)),
            Reason::increased
        );

        let probe_started = start + TICK;
        work.probe_started_at = Some(probe_started);
        work.active = 2;
        work.local_running = 1;
        work.probe_active_for = OBSERVATION;
        assert_eq!(
            policy.evaluate(probe_started + OBSERVATION, cpu(0.25), Some(work)),
            Reason::increased
        );
        assert_eq!(policy.limit, 2);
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
