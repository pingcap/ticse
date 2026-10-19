// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Destination-scoped memory feedback for new foreground admission. The policy
//! owns a source-local rate cap, never tokens or cross-Store quota. Committed
//! Raft work and memory reclamation must remain free to drain.

use std::time::{Duration, Instant};

use tikv_util::write_pressure::RemoteMemoryPressure;

const MIN_WINDOW: Duration = Duration::from_secs(1);
const MAX_SAMPLE_AGE: Duration = Duration::from_secs(3);
const MIN_SAMPLES: u32 = 3;
const EARLY_RATIO: f64 = 0.9;
const RECOVERY_RATIO: f64 = 0.8;
const DECREASE: f64 = 0.9;
const INCREASE: f64 = 1.05;
const INITIAL_BACKOFF_WINDOWS: u32 = 3;
const MAX_BACKOFF_WINDOWS: u32 = 24;

/// Whether a current destination report leaves the shared recovery headroom.
/// This is request-route eligibility evidence, not proof of spare cost rate.
pub(super) fn report_has_recovery_headroom(report: &RemoteMemoryPressure) -> bool {
    report.store_id != 0
        && report.boot_generation != 0
        && report.epoch != 0
        && report.age <= MAX_SAMPLE_AGE
        && report.sample.is_some_and(|sample| {
            sample.soft_limit_bytes > 0
                && sample.hard_limit_bytes > sample.soft_limit_bytes
                && !sample.process_memory_pressure
                && sample.memtable_bytes as f64 / sample.soft_limit_bytes as f64 <= RECOVERY_RATIO
        })
}

/// Current source-local accounting for requests routed to one destination.
/// `nominal_guarantee` is the aggregate N*G, not one tenant's G. Cost rates
/// must never be inferred from physical memtable growth.
#[derive(Clone, Copy, Debug)]
pub(super) struct Input {
    /// Local ceiling after this feedback pass; recovery must not exceed it.
    pub local_rate: f64,
    /// Local rate before this pass. Independent pressure candidates use this
    /// common base, then their final constraints are combined by minimum.
    pub candidate_base_rate: f64,
    pub nominal_guarantee: f64,
    /// Executable demand that is blocked by admission credit, including the
    /// guarantee-only case where no ordinary elastic grant can complete.
    pub demand: bool,
    pub local_safe: bool,
    pub admitted_cost_rate: Option<f64>,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Decision {
    /// None means this destination has not established a rate restriction.
    pub rate: Option<f64>,
    /// A retained safety state, not a request to block apply or reclamation.
    pub stop: bool,
    /// Fresh, confirmed recovery headroom; Unknown never grants permission.
    pub fresh_safe: bool,
    pub action: &'static str,
}

#[derive(Clone, Copy, Debug)]
struct Window {
    since: Instant,
    first_bytes: u64,
    samples: u32,
    growing_samples: u32,
    largest_interval: Duration,
    largest_age: Duration,
}

impl Window {
    fn new(now: Instant, bytes: u64, age: Duration) -> Self {
        Self {
            since: now,
            first_bytes: bytes,
            samples: 1,
            growing_samples: 0,
            largest_interval: Duration::ZERO,
            largest_age: age,
        }
    }

    fn duration(self) -> Duration {
        MIN_WINDOW.max(
            self.largest_interval
                .saturating_mul(MIN_SAMPLES)
                .saturating_add(self.largest_age.saturating_mul(2)),
        )
    }
}

#[derive(Clone, Copy, Debug)]
struct ReliefBaseline {
    since: Instant,
    bytes: u64,
    admitted: f64,
}

#[derive(Clone, Copy, Debug)]
struct RecoveryProbe {
    since: Instant,
    previous_rate: f64,
    attempted_rate: f64,
}

/// Deterministic controller for one active destination Store. Keep this state
/// across Off/Auto and replica-report refreshes; mode/permit accounting belongs
/// to the caller. A producer restart invalidates evidence, not existing caps.
#[derive(Debug)]
pub(super) struct Policy {
    store_id: Option<u64>,
    boot: u64,
    epoch: u64,
    last_received: Option<Instant>,
    last_bytes: u64,
    window: Option<Window>,
    observation_window: Duration,
    rate: Option<f64>,
    known: bool,
    fresh_safe: bool,
    high_since: Option<Instant>,
    restricted_since: Option<Instant>,
    restricted_high_windows: u32,
    healthy_since: Option<Instant>,
    last_action: Instant,
    backoff_windows: u32,
    recovery_phase_fraction: f64,
    probe: Option<RecoveryProbe>,
    failed_rate: Option<f64>,
    relief: Option<ReliefBaseline>,
    ineffective_relief: bool,
    stopped_since: Option<Instant>,
    paused_at: Option<Instant>,
    stopped_seconds: f64,
    max_stopped_seconds: f64,
    cuts: u64,
    recoveries: u64,
    failures: u64,
    stops: u64,
    boot_changes: u64,
    phase: u8,
}

impl Policy {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            store_id: None,
            boot: 0,
            epoch: 0,
            last_received: None,
            last_bytes: 0,
            window: None,
            observation_window: MIN_WINDOW,
            rate: None,
            known: false,
            fresh_safe: false,
            high_since: None,
            restricted_since: None,
            restricted_high_windows: 0,
            healthy_since: None,
            last_action: now,
            backoff_windows: INITIAL_BACKOFF_WINDOWS,
            recovery_phase_fraction: 0.0,
            probe: None,
            failed_rate: None,
            relief: None,
            ineffective_relief: false,
            stopped_since: None,
            paused_at: None,
            stopped_seconds: 0.0,
            max_stopped_seconds: 0.0,
            cuts: 0,
            recoveries: 0,
            failures: 0,
            stops: 0,
            boot_changes: 0,
            phase: 0,
        }
    }

    /// Adds a process-stable recovery phase without synchronized clocks. The
    /// caller combines its producer boot identity with the destination Store.
    /// Only upward rate probes wait longer; safety reopening keeps its 3T gate.
    pub(super) fn with_recovery_phase(now: Instant, seed: u64) -> Self {
        let mut policy = Self::new(now);
        // SplitMix64 spreads adjacent Store/boot identities across the full
        // phase range. The resulting [0,1) fraction remains fixed across pauses
        // and failed probes; it grants no credit or remote capacity.
        let mut mixed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^= mixed >> 31;
        policy.recovery_phase_fraction = (mixed >> 11) as f64 / (1u64 << 53) as f64;
        policy
    }

    fn recovery_wait(&self) -> Duration {
        let t = self.observation_window;
        t.saturating_mul(self.backoff_windows)
            .saturating_add(Duration::from_secs_f64(
                t.as_secs_f64() * self.recovery_phase_fraction,
            ))
    }

    // Recovery may be checked at every fresh producer epoch. Restricting it to
    // whole control windows would round different phases to the same next T.
    // The caller has already required a known window with at least 3 samples.
    fn try_recover(&mut self, input: Input, now: Instant) -> Option<Decision> {
        if !self.fresh_safe {
            return None;
        }
        let t = self.observation_window;
        let healthy = self
            .healthy_since
            .map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
        if healthy >= t.saturating_mul(INITIAL_BACKOFF_WINDOWS) {
            // Reopening keeps the old cap/debt. Earning a larger cap is a
            // separate action, so absence of traffic does not invent rate.
            if self.stopped_since.is_some() {
                self.leave_stop(now);
                self.last_action = now;
                self.healthy_since = Some(now);
                self.phase = 1;
                return Some(self.decision("safety_reopen"));
            }
            if self.probe.is_some_and(|probe| {
                now.saturating_duration_since(probe.since)
                    >= t.saturating_mul(INITIAL_BACKOFF_WINDOWS)
            }) {
                self.probe = None;
                self.backoff_windows = (self.backoff_windows / 2).max(INITIAL_BACKOFF_WINDOWS);
            }
        }
        let recovery_wait = self.recovery_wait();
        if healthy >= recovery_wait
            && now.saturating_duration_since(self.last_action) >= recovery_wait
            && input.demand
        {
            let previous_rate = self.rate?;
            let next = (previous_rate * INCREASE).min(input.local_rate);
            if next > previous_rate {
                self.rate = Some(next);
                self.probe = Some(RecoveryProbe {
                    since: now,
                    previous_rate,
                    attempted_rate: next,
                });
                self.last_action = now;
                self.healthy_since = Some(now);
                self.recoveries += 1;
                self.phase = 1;
                return Some(self.decision("recover"));
            }
        }
        None
    }

    fn decision(&self, action: &'static str) -> Decision {
        Decision {
            rate: self.rate,
            stop: self.stopped_since.is_some(),
            fresh_safe: self.fresh_safe,
            action,
        }
    }

    fn unknown(&mut self) {
        self.known = false;
        self.fresh_safe = false;
        self.window = None;
        self.last_received = None;
        self.high_since = None;
        self.restricted_since = None;
        self.restricted_high_windows = 0;
        self.healthy_since = None;
        self.relief = None;
        self.ineffective_relief = false;
        // Neither cap, debt eligibility, failed probe nor safety stop is
        // retired by missing telemetry or a new producer incarnation.
        self.phase = if self.stopped_since.is_some() { 5 } else { 0 };
    }

    /// Off/DryRun cannot earn effective-throttling or recovery evidence. Keep
    /// the cap, emergency state and failed-probe history, but require new Auto
    /// windows before another adjustment. Permit debt belongs to the caller.
    pub(super) fn pause(&mut self, now: Instant) {
        self.paused_at.get_or_insert(now);
        self.unknown();
        self.last_action = now;
        self.observation_window = MIN_WINDOW;
    }

    fn fail_probe(&mut self) -> bool {
        let Some(probe) = self.probe.take() else {
            return false;
        };
        self.rate = Some(
            self.rate
                .unwrap_or(probe.previous_rate)
                .min(probe.previous_rate),
        );
        self.failed_rate = Some(probe.attempted_rate);
        self.backoff_windows = self
            .backoff_windows
            .saturating_mul(2)
            .min(MAX_BACKOFF_WINDOWS);
        self.failures += 1;
        true
    }

    fn enter_stop(&mut self, now: Instant) {
        self.fail_probe();
        if self.stopped_since.is_none() {
            self.stopped_since = Some(now);
            self.stops += 1;
        }
        self.healthy_since = None;
        self.fresh_safe = false;
        self.phase = 5;
    }

    fn leave_stop(&mut self, now: Instant) {
        if let Some(since) = self.stopped_since.take() {
            let duration = now.saturating_duration_since(since).as_secs_f64();
            self.stopped_seconds += duration;
            self.max_stopped_seconds = self.max_stopped_seconds.max(duration);
        }
    }

    /// Consumes at most one fresh producer epoch. Repeated snapshots cannot
    /// trigger another cut, extend healthy evidence, or make old work fresh.
    pub(super) fn update(
        &mut self,
        report: &RemoteMemoryPressure,
        input: Input,
        now: Instant,
    ) -> Decision {
        if let Some(paused_at) = self.paused_at.take() {
            // The caller skips update while unenforced. Freeze stop-duration
            // accounting too: an old emergency state did not stop Off writes.
            if let Some(since) = &mut self.stopped_since {
                *since += now.saturating_duration_since(paused_at);
            }
        }
        if self.store_id.is_some_and(|store| store != report.store_id) {
            self.unknown();
            return self.decision("wrong_destination");
        }
        self.store_id = Some(report.store_id);
        if report.boot_generation != self.boot {
            if self.boot != 0 {
                self.boot_changes += 1;
            }
            self.boot = report.boot_generation;
            self.epoch = 0;
            self.unknown();
        }
        let Some(sample) = report.sample.filter(|sample| {
            report.store_id != 0
                && report.boot_generation != 0
                && report.epoch != 0
                && report.age <= MAX_SAMPLE_AGE
                && sample.soft_limit_bytes != 0
                && sample.hard_limit_bytes > sample.soft_limit_bytes
                && input.local_rate.is_finite()
                && input.local_rate > 0.0
                && input.candidate_base_rate.is_finite()
                && input.candidate_base_rate > 0.0
                && input.nominal_guarantee.is_finite()
                && input.nominal_guarantee >= 0.0
        }) else {
            self.unknown();
            return self.decision("unknown");
        };
        if report.epoch <= self.epoch {
            return self.decision("duplicate");
        }
        if self
            .last_received
            .is_some_and(|last| now.saturating_duration_since(last) > MAX_SAMPLE_AGE)
        {
            self.unknown();
        }
        self.epoch = report.epoch;
        let previous_bytes = self.last_bytes;
        let previous_received = self.last_received.replace(now);
        self.last_bytes = sample.memtable_bytes;
        let mut window = self
            .window
            .unwrap_or_else(|| Window::new(now, sample.memtable_bytes, report.age));
        if let Some(previous) = previous_received {
            window.samples += 1;
            window.largest_interval = window
                .largest_interval
                .max(now.saturating_duration_since(previous));
            window.largest_age = window.largest_age.max(report.age);
            window.growing_samples += u32::from(sample.memtable_bytes > previous_bytes);
        }
        self.observation_window = window.duration();
        self.window = Some(window);
        let elapsed = now.saturating_duration_since(window.since);
        let t = self.observation_window;
        let enough_samples = window.samples >= MIN_SAMPLES;
        let ready = enough_samples && elapsed >= t;
        self.known |= ready;
        let bytes = sample.memtable_bytes;
        let soft = sample.soft_limit_bytes as f64;
        let falling = bytes < window.first_bytes;
        let rising = bytes > window.first_bytes;
        let ratio = bytes as f64 / soft;

        // Growth is used only as a conservative time-to-danger estimate. It
        // cannot establish a cost capacity or prove guarantee-only overload.
        let risk_before_next_action = enough_samples
            && window.growing_samples >= 2
            && ratio >= 1.0
            && !elapsed.is_zero()
            && rising
            && (sample.hard_limit_bytes.saturating_sub(bytes) as f64
                <= (bytes - window.first_bytes) as f64 / elapsed.as_secs_f64() * t.as_secs_f64());
        if sample.process_memory_pressure
            || bytes >= sample.hard_limit_bytes
            || risk_before_next_action
        {
            // If danger was the first signal, retain a finite, reduced working
            // point before stopping. Recovery cannot reopen an unlimited cap.
            if self.rate.is_none() {
                self.rate = Some((input.candidate_base_rate * DECREASE).max(1.0));
            }
            self.enter_stop(now);
            return self.decision("safety_stop");
        }

        if ratio >= 1.0 && !falling {
            self.high_since.get_or_insert(now);
        } else {
            self.high_since = None;
            self.restricted_high_windows = 0;
        }
        if ratio < EARLY_RATIO {
            self.restricted_since = None;
        }
        let recovery_headroom = report_has_recovery_headroom(report) && input.local_safe;
        if recovery_headroom {
            self.healthy_since.get_or_insert(now);
        } else {
            self.healthy_since = None;
        }
        self.fresh_safe = self.known && recovery_headroom;
        if !ready {
            return self
                .try_recover(input, now)
                .unwrap_or_else(|| self.decision("observing"));
        }
        self.window = Some(Window::new(now, bytes, report.age));
        if self.stopped_since.is_some() && !self.fresh_safe {
            // New grants are already stopped. Cutting their retained rate
            // again cannot drain old work, and would penalize reopening.
            self.phase = 5;
            return self.decision("safety_draining");
        }
        let settled = now.saturating_duration_since(self.last_action) >= t;
        let pressured = ratio >= EARLY_RATIO && rising || ratio >= 1.0 && !falling;
        if pressured {
            self.healthy_since = None;
            self.fresh_safe = false;
            if !settled {
                return self.decision("settling");
            }
            if let Some(restricted_since) = self.restricted_since {
                if ratio >= 1.0 && !falling && window.since >= restricted_since {
                    self.restricted_high_windows += 1;
                }
            } else {
                // Pre-action high water is not evidence that elastic control
                // has taken effect. Even a rate already at N*G establishes
                // this stage, or guarantee_observing would never progress.
                self.restricted_since = Some(now);
            }
            if self.fail_probe() {
                self.last_action = now;
                self.phase = 2;
                return self.decision("recovery_failed");
            }
            let admitted = input
                .admitted_cost_rate
                .filter(|rate| rate.is_finite() && *rate >= 0.0);
            if let Some(baseline) = self.relief {
                let unchanged = bytes.abs_diff(baseline.bytes) as f64 <= soft * 0.001;
                self.ineffective_relief = unchanged
                    && now.saturating_duration_since(baseline.since) >= t.saturating_mul(3)
                    && admitted.is_some_and(|rate| rate <= baseline.admitted * 0.75);
                if !unchanged {
                    self.relief =
                        admitted
                            .filter(|rate| *rate > 0.0)
                            .map(|admitted| ReliefBaseline {
                                since: now,
                                bytes,
                                admitted,
                            });
                }
            }
            if self.ineffective_relief {
                self.phase = 4;
                return self.decision("ineffective_relief");
            }
            let current = self
                .rate
                .unwrap_or(input.candidate_base_rate)
                .min(input.candidate_base_rate);
            let below_guarantee_allowed = self.restricted_high_windows >= 2
                && self.restricted_since.is_some_and(|since| {
                    now.saturating_duration_since(since) >= t.saturating_mul(2)
                })
                && self.high_since.is_some_and(|since| {
                    now.saturating_duration_since(since) >= t.saturating_mul(2)
                });
            let floor = if below_guarantee_allowed {
                1.0
            } else {
                input.nominal_guarantee.min(current)
            };
            // Retire only demonstrably unused elastic headroom. Admitted cost
            // is a recent working point, never a physical sustainable capacity.
            let working = admitted.map_or(current, |rate| {
                if rate > 0.0 && current > rate * 1.25 {
                    current.min((rate * 1.1).max(input.nominal_guarantee))
                } else {
                    current
                }
            });
            let next = (working * DECREASE).max(floor).min(current);
            self.phase = if below_guarantee_allowed { 3 } else { 2 };
            if next >= current {
                return self.decision("guarantee_observing");
            }
            if self.relief.is_none() {
                self.relief = admitted
                    .filter(|rate| *rate > 0.0)
                    .map(|admitted| ReliefBaseline {
                        since: now,
                        bytes,
                        admitted,
                    });
            }
            self.rate = Some(next);
            self.last_action = now;
            self.cuts += 1;
            return self.decision(if next < input.nominal_guarantee {
                "guarantee_cut"
            } else {
                "elastic_cut"
            });
        }

        if falling {
            self.relief = None;
            self.ineffective_relief = false;
        }
        self.phase = 1;
        self.try_recover(input, now)
            .unwrap_or_else(|| self.decision(if falling { "falling_hold" } else { "hold" }))
    }

    /// Bounded diagnostic values; the caller supplies destination labels and
    /// retains the actual grant/debt ledgers separately.
    pub(super) fn status(&self, now: Instant) -> Vec<(&'static str, f64)> {
        let live_stop = self.stopped_since.map_or(0.0, |since| {
            self.paused_at
                .unwrap_or(now)
                .saturating_duration_since(since)
                .as_secs_f64()
        });
        vec![
            ("rate_cap", self.rate.unwrap_or(0.0)),
            ("rate_cap_active", u8::from(self.rate.is_some()) as f64),
            ("window_seconds", self.observation_window.as_secs_f64()),
            (
                "samples",
                self.window.map_or(0.0, |window| window.samples as f64),
            ),
            ("known", u8::from(self.known) as f64),
            ("fresh_safe", u8::from(self.fresh_safe) as f64),
            ("phase", f64::from(self.phase)),
            (
                "high_seconds",
                self.high_since.map_or(0.0, |since| {
                    now.saturating_duration_since(since).as_secs_f64()
                }),
            ),
            (
                "healthy_seconds",
                self.healthy_since.map_or(0.0, |since| {
                    now.saturating_duration_since(since).as_secs_f64()
                }),
            ),
            (
                "restricted_seconds",
                self.restricted_since.map_or(0.0, |since| {
                    now.saturating_duration_since(since).as_secs_f64()
                }),
            ),
            (
                "restricted_high_windows",
                self.restricted_high_windows as f64,
            ),
            ("backoff_windows", self.backoff_windows as f64),
            ("recovery_phase_fraction", self.recovery_phase_fraction),
            (
                "recovery_interval_seconds",
                self.recovery_wait().as_secs_f64(),
            ),
            ("failed_rate", self.failed_rate.unwrap_or(0.0)),
            (
                "ineffective_relief",
                u8::from(self.ineffective_relief) as f64,
            ),
            ("cuts_total", self.cuts as f64),
            ("recoveries_total", self.recoveries as f64),
            ("failures_total", self.failures as f64),
            ("stops_total", self.stops as f64),
            ("stop_seconds", self.stopped_seconds + live_stop),
            ("max_stop_seconds", self.max_stopped_seconds.max(live_stop)),
            ("boot_changes_total", self.boot_changes as f64),
        ]
    }
}

#[cfg(test)]
mod tests {
    use tikv_util::write_pressure::StoreMemoryPressure;

    use super::*;

    struct Harness {
        start: Instant,
        ticks: u32,
        epoch: u64,
        boot: u64,
        age: Duration,
        input: Input,
        policy: Policy,
    }

    impl Harness {
        fn new() -> Self {
            let start = Instant::now();
            Self {
                start,
                ticks: 0,
                epoch: 0,
                boot: 1,
                age: Duration::ZERO,
                input: Input {
                    local_rate: 100.0,
                    candidate_base_rate: 100.0,
                    nominal_guarantee: 40.0,
                    demand: true,
                    local_safe: true,
                    admitted_cost_rate: Some(100.0),
                },
                policy: Policy::new(start),
            }
        }

        fn now(&self) -> Instant {
            self.start + Duration::from_millis(u64::from(self.ticks) * 250)
        }

        fn report(&self, bytes: u64) -> RemoteMemoryPressure {
            RemoteMemoryPressure {
                store_id: 2,
                boot_generation: self.boot,
                epoch: self.epoch,
                age: self.age,
                sample: Some(StoreMemoryPressure {
                    memtable_bytes: bytes,
                    soft_limit_bytes: 1000,
                    hard_limit_bytes: 2000,
                    process_memory_pressure: false,
                }),
            }
        }

        fn step(&mut self, bytes: u64) -> Decision {
            self.epoch += 1;
            let decision = self
                .policy
                .update(&self.report(bytes), self.input, self.now());
            self.ticks += 1;
            decision
        }

        fn repeat(&mut self, bytes: u64, samples: u32) -> Decision {
            let mut decision = self.policy.decision("initial");
            for _ in 0..samples {
                decision = self.step(bytes);
            }
            decision
        }

        fn until_action(&mut self, bytes: u64, action: &str, max_samples: u32) -> Decision {
            for _ in 0..max_samples {
                let decision = self.step(bytes);
                if decision.action == action {
                    return decision;
                }
            }
            panic!("missing {action}: {:?}", self.policy);
        }
    }

    #[test]
    fn test_elastic_cut_requires_fresh_window_and_sustained_early_growth() {
        let mut h = Harness::new();
        for bytes in [900, 905, 910, 915] {
            assert_eq!(h.step(bytes).rate, None);
        }
        let decision = h.step(920);
        assert_eq!(decision.action, "elastic_cut");
        assert_eq!(decision.rate, Some(90.0));
        assert!(!decision.stop);
        assert_eq!(h.policy.cuts, 1);

        // A transient flush/IO interval cannot generate three new epochs by
        // repeatedly reading a cached follower report.
        let report = h.report(920);
        let later = h.now() + Duration::from_secs(2);
        let duplicate = h.policy.update(&report, h.input, later);
        assert_eq!(duplicate.action, "duplicate");
        assert_eq!(duplicate.rate, Some(90.0));
        assert_eq!(h.policy.cuts, 1);
    }

    #[test]
    fn test_persistent_high_water_reaches_guarantee_without_resetting_high_age() {
        let mut h = Harness::new();
        h.input.local_rate = 45.0;
        h.input.candidate_base_rate = 45.0;
        h.input.admitted_cost_rate = Some(45.0);
        let first = h.repeat(1100, 5);
        assert_eq!(first.action, "elastic_cut");
        assert_eq!(first.rate, Some(40.5));
        let second = h.repeat(1100, 4);
        assert_eq!(second.action, "elastic_cut");
        assert_eq!(second.rate, Some(40.0));
        assert_eq!(h.policy.restricted_high_windows, 1);
        let third = h.repeat(1100, 4);
        assert_eq!(third.action, "guarantee_cut");
        assert_eq!(third.rate, Some(36.0));
        assert_eq!(h.policy.restricted_high_windows, 2);
        assert!(!third.stop);
        assert_eq!(h.policy.high_since, Some(h.start));
        assert_eq!(
            h.policy.restricted_since,
            Some(h.start + Duration::from_secs(1))
        );
    }

    #[test]
    fn test_rate_already_at_guarantee_still_waits_two_post_restriction_windows() {
        let mut h = Harness::new();
        h.input.local_rate = 40.0;
        h.input.candidate_base_rate = 40.0;
        h.input.admitted_cost_rate = Some(40.0);
        let first = h.repeat(1100, 5);
        assert_eq!(first.action, "guarantee_observing");
        assert_eq!(first.rate, None);
        assert_eq!(
            h.policy.restricted_since,
            Some(h.start + Duration::from_secs(1))
        );
        let second = h.repeat(1100, 4);
        assert_eq!(second.action, "guarantee_observing");
        assert_eq!(second.rate, None);
        let third = h.repeat(1100, 4);
        assert_eq!(third.action, "guarantee_cut");
        assert_eq!(third.rate, Some(36.0));
        assert_eq!(h.policy.cuts, 1);
    }

    #[test]
    fn test_falling_water_and_flat_below_soft_hold_existing_cap() {
        let mut h = Harness::new();
        h.repeat(1100, 5);
        let old = h.policy.rate;
        let falling = h.repeat(1050, 4);
        assert_eq!(falling.action, "falling_hold");
        assert_eq!(falling.rate, old);
        h.repeat(950, 4);
        let flat = h.repeat(950, 8);
        assert_eq!(flat.action, "hold");
        assert_eq!(flat.rate, old);
        assert_eq!(h.policy.cuts, 1);
    }

    #[test]
    fn test_no_fixed_midpoint_stop_and_real_danger_bypasses_observation_wait() {
        let mut h = Harness::new();
        let midpoint = h.repeat(1600, 5);
        assert_eq!(midpoint.action, "elastic_cut");
        assert!(!midpoint.stop);
        let hard = h.step(2000);
        assert_eq!(hard.action, "safety_stop");
        assert!(hard.stop);
        assert_eq!(h.policy.stops, 1);
        h.step(2001);
        assert_eq!(h.policy.stops, 1);

        let mut growth = Harness::new();
        growth.step(1200);
        growth.step(1450);
        let danger = growth.step(1700);
        assert!(danger.stop);
        assert!(danger.rate.is_some());
        assert_eq!(danger.action, "safety_stop");
    }

    #[test]
    fn test_short_spike_does_not_cut_or_stop() {
        let mut h = Harness::new();
        for bytes in [500, 1200, 500, 500, 500] {
            let decision = h.step(bytes);
            assert!(!decision.stop);
            assert_eq!(decision.rate, None);
        }
        assert_eq!(h.policy.cuts, 0);
    }

    #[test]
    fn test_age_extends_window_and_restart_or_expiry_cannot_restore_credit() {
        let mut h = Harness::new();
        h.age = Duration::from_millis(400);
        let before_delay = h.repeat(1100, 5);
        assert_eq!(before_delay.rate, None);
        assert_eq!(h.policy.observation_window, Duration::from_millis(1550));
        h.until_action(1100, "elastic_cut", 8);
        let cap = h.policy.rate;
        h.boot = 2;
        h.epoch = 0;
        let restarted = h.step(500);
        assert_eq!(restarted.rate, cap);
        assert!(!restarted.fresh_safe);
        assert_eq!(h.policy.boot_changes, 1);
        assert!(h.policy.relief.is_none());
        assert!(!h.policy.ineffective_relief);
        h.age = Duration::from_secs(4);
        let expired = h.step(500);
        assert_eq!(expired.action, "unknown");
        assert_eq!(expired.rate, cap);
        assert!(!expired.fresh_safe);
    }

    #[test]
    fn test_recovery_requires_local_safety_headroom_and_credit_blocked_demand() {
        let mut h = Harness::new();
        h.repeat(1100, 5);
        h.input.demand = false;
        h.repeat(500, 40);
        assert_eq!(h.policy.rate, Some(90.0));
        assert_eq!(h.policy.recoveries, 0);
        h.input.demand = true;
        h.input.local_safe = false;
        h.repeat(500, 16);
        assert_eq!(h.policy.rate, Some(90.0));
        h.input.local_safe = true;
        let recovered = h.until_action(500, "recover", 24);
        assert_eq!(recovered.rate, Some(94.5));
        assert_eq!(h.policy.recoveries, 1);
    }

    #[test]
    fn test_failed_probe_rolls_back_and_doubles_wait_before_retry() {
        let mut h = Harness::new();
        h.repeat(1100, 5);
        let original = h.policy.rate;
        h.until_action(500, "recover", 32);
        let failed = h.until_action(1100, "recovery_failed", 12);
        assert_eq!(failed.rate, original);
        assert_eq!(h.policy.backoff_windows, 6);
        assert_eq!(h.policy.failures, 1);
        let failed_at = h.now() - Duration::from_millis(250);
        h.until_action(500, "recover", 48);
        let retried_at = h.now() - Duration::from_millis(250);
        assert!(retried_at.duration_since(failed_at) >= Duration::from_secs(6));
        h.repeat(500, 12);
        assert_eq!(h.policy.backoff_windows, 3);
        assert!(h.policy.rate.unwrap() <= 100.0);
    }

    #[test]
    fn test_safety_reopen_preserves_cap_before_separate_upward_probe() {
        let mut h = Harness::new();
        let stopped = h.step(2000);
        assert!(stopped.stop);
        let retained = stopped.rate;
        h.boot = 2;
        h.epoch = 0;
        assert!(h.step(500).stop);
        let reopened = h.until_action(500, "safety_reopen", 32);
        assert!(!reopened.stop);
        assert_eq!(reopened.rate, retained);
        assert_eq!(h.policy.recoveries, 0);
        assert_eq!(h.policy.stops, 1);
        h.until_action(500, "recover", 24);
        assert_eq!(h.policy.rate, Some(94.5));
    }

    #[test]
    fn test_stopped_grants_do_not_keep_cutting_the_retained_reopen_rate() {
        let mut h = Harness::new();
        let stopped = h.step(2000);
        let retained = stopped.rate;
        h.input.admitted_cost_rate = Some(0.0);
        h.repeat(1100, 40);
        assert_eq!(h.policy.rate, retained);
        assert_eq!(h.policy.cuts, 0);
        assert!(h.policy.decision("current").stop);
        assert!(
            h.policy
                .status(h.now())
                .iter()
                .any(|(name, value)| { *name == "stops_total" && *value == 1.0 })
        );
    }

    #[test]
    fn test_unenforced_time_does_not_earn_recovery_or_guarantee_cut_evidence() {
        let mut recovering = Harness::new();
        recovering.repeat(1100, 5);
        recovering.repeat(500, 4);
        let retained = recovering.policy.rate;
        recovering.policy.pause(recovering.now());
        recovering.ticks += 400;
        recovering.policy.pause(recovering.now());
        let auto_since = recovering.now();
        for _ in 0..12 {
            assert_eq!(recovering.step(500).rate, retained);
        }
        recovering.until_action(500, "recover", 12);
        assert!(recovering.now().duration_since(auto_since) >= Duration::from_secs(3));

        let mut regulated = Harness::new();
        regulated.input.local_rate = 45.0;
        regulated.input.candidate_base_rate = 45.0;
        regulated.input.admitted_cost_rate = Some(45.0);
        regulated.repeat(1100, 9);
        assert_eq!(regulated.policy.rate, Some(40.0));
        assert_eq!(regulated.policy.restricted_high_windows, 1);
        regulated.policy.pause(regulated.now());
        regulated.ticks += 400;
        regulated.policy.pause(regulated.now());
        let first = regulated.repeat(1100, 5);
        assert_eq!(first.action, "guarantee_observing");
        assert_eq!(first.rate, Some(40.0));
        assert_eq!(regulated.policy.restricted_high_windows, 0);
        regulated.repeat(1100, 4);
        assert_eq!(regulated.policy.rate, Some(40.0));
        assert_eq!(regulated.repeat(1100, 4).rate, Some(36.0));
    }

    #[test]
    fn test_unenforced_time_is_excluded_from_emergency_stop_duration() {
        let mut h = Harness::new();
        h.step(2000);
        let pause_at = h.now();
        h.policy.pause(pause_at);
        h.ticks += 400;
        let while_off = h.policy.status(h.now());
        let stopped_seconds = while_off
            .iter()
            .find(|(name, _)| *name == "stop_seconds")
            .unwrap()
            .1;
        assert_eq!(stopped_seconds, 0.25);
        h.policy.pause(h.now());
        h.step(500);
        let resumed = h.policy.status(h.now());
        let stopped_seconds = resumed
            .iter()
            .find(|(name, _)| *name == "stop_seconds")
            .unwrap()
            .1;
        assert_eq!(stopped_seconds, 0.5);
        assert!(h.policy.stopped_since.is_some());
    }

    #[test]
    fn test_independent_pressure_candidates_share_the_pre_feedback_rate() {
        for (prior_cap, expected_cap, expected_effective) in [
            (None, 90.0, 80.0),
            (Some(90.0), 81.0, 80.0),
            (Some(50.0), 45.0, 45.0),
        ] {
            let mut h = Harness::new();
            h.policy.rate = prior_cap;
            h.repeat(1100, 4);
            // Local memory/IO feedback has already reduced its own candidate
            // from 100 to 80 in this pass. Remote pressure still votes against
            // the same pre-action rate, rather than multiplying 80 by 0.9.
            h.input.local_rate = 80.0;
            let decision = h.step(1100);
            assert_eq!(decision.rate, Some(expected_cap));
            assert_eq!(
                decision.rate.unwrap().min(h.input.local_rate),
                expected_effective
            );
        }
    }

    #[test]
    fn test_recovery_uses_current_local_ceiling_not_pre_feedback_candidate_base() {
        let mut h = Harness::new();
        h.policy.rate = Some(70.0);
        h.input.local_rate = 80.0;
        // This pass's old local candidate was higher, but cannot authorize an
        // upward source-cap probe beyond the current local ceiling of 80.
        h.input.candidate_base_rate = 100.0;
        for _ in 0..60 {
            let decision = h.step(500);
            assert!(decision.rate.unwrap() <= 80.0);
        }
        assert_eq!(h.policy.rate, Some(80.0));
        assert_eq!(h.policy.recoveries, 3);
    }

    #[test]
    fn test_safety_stop_retains_an_independent_reopen_candidate_without_double_cut() {
        let mut h = Harness::new();
        h.input.local_rate = 80.0;
        h.input.candidate_base_rate = 100.0;
        let stopped = h.step(2000);
        assert!(stopped.stop);
        assert_eq!(stopped.rate, Some(90.0));
        assert_eq!(stopped.rate.unwrap().min(h.input.local_rate), 80.0);
        let reopened = h.until_action(500, "safety_reopen", 24);
        assert!(!reopened.stop);
        assert_eq!(reopened.rate, Some(90.0));
        assert_eq!(reopened.rate.unwrap().min(h.input.local_rate), 80.0);
    }

    #[test]
    fn test_source_recovery_phases_change_actual_fresh_epoch_probe_times() {
        let mut recovered_at = Vec::new();
        for seed in [1, 3] {
            let mut h = Harness::new();
            h.policy = Policy::with_recovery_phase(h.start, seed);
            h.repeat(1100, 5);
            let healthy_since = h.now();
            h.until_action(500, "recover", 32);
            let action_at = h.now() - Duration::from_millis(250);
            assert!(action_at.duration_since(healthy_since) >= Duration::from_secs(3));
            assert!(action_at.duration_since(healthy_since) < Duration::from_secs(4));
            recovered_at.push(action_at.duration_since(healthy_since));
        }
        // Exercise the controller rather than merely comparing deadlines:
        // distinct phases must not all round to the same complete-T boundary.
        assert_ne!(recovered_at[0], recovered_at[1]);
    }

    #[test]
    fn test_recovery_phase_keeps_minimum_backoff_and_survives_pause_or_failure() {
        let now = Instant::now();
        assert_eq!(Policy::new(now).recovery_phase_fraction, 0.0);
        let mut policy = Policy::with_recovery_phase(now, 1);
        let phase = policy.recovery_phase_fraction;
        assert!((0.0..1.0).contains(&phase));
        for windows in [3, 6, 12, 24] {
            policy.backoff_windows = windows;
            let wait = policy.recovery_wait();
            assert!(wait >= MIN_WINDOW * windows);
            assert!(wait < MIN_WINDOW * (windows + 1));
        }
        policy.probe = Some(RecoveryProbe {
            since: now,
            previous_rate: 90.0,
            attempted_rate: 94.5,
        });
        policy.rate = Some(94.5);
        assert!(policy.fail_probe());
        policy.pause(now + Duration::from_secs(100));
        assert_eq!(policy.recovery_phase_fraction, phase);
        assert_eq!(policy.rate, Some(90.0));

        // Emergency reopening keeps the original 3T confirmation and is not
        // delayed by the independent upward-probe phase.
        let mut h = Harness::new();
        h.policy = Policy::with_recovery_phase(h.start, 1);
        h.step(2000);
        let healthy_since = h.now();
        h.until_action(500, "safety_reopen", 24);
        let action_at = h.now() - Duration::from_millis(250);
        assert_eq!(
            action_at.duration_since(healthy_since),
            Duration::from_secs(3)
        );
    }

    #[test]
    fn test_low_water_normal_growth_can_recover_without_waiting_for_a_flush() {
        let mut h = Harness::new();
        h.repeat(1100, 5);
        let retained = h.policy.rate.unwrap();
        let mut recovered = false;
        for tick in 0..20 {
            let bytes = 500 + tick * 10;
            let decision = h.step(bytes);
            assert!(bytes <= 800);
            assert!(!decision.stop);
            if decision.action == "recover" {
                assert_eq!(decision.rate, Some(retained * INCREASE));
                recovered = true;
                break;
            }
        }
        assert!(
            recovered,
            "safe low-water growth must not reset every healthy sample"
        );
        assert_eq!(h.policy.cuts, 1);
    }

    #[test]
    fn test_recovery_headroom_rejects_unknown_stale_or_unsafe_reports() {
        let mut h = Harness::new();
        h.epoch = 1;
        let mut report = h.report(800);
        assert!(report_has_recovery_headroom(&report));
        report.sample.as_mut().unwrap().memtable_bytes = 801;
        assert!(!report_has_recovery_headroom(&report));
        report.sample.as_mut().unwrap().memtable_bytes = 500;
        report.sample.as_mut().unwrap().process_memory_pressure = true;
        assert!(!report_has_recovery_headroom(&report));
        report.sample.as_mut().unwrap().process_memory_pressure = false;
        report.age = MAX_SAMPLE_AGE + Duration::from_nanos(1);
        assert!(!report_has_recovery_headroom(&report));
        report.age = Duration::ZERO;
        report.epoch = 0;
        assert!(!report_has_recovery_headroom(&report));
    }

    #[test]
    fn test_no_repeated_blind_cuts_when_actual_input_dropped_and_reclaim_is_flat() {
        let mut h = Harness::new();
        for _ in 0..24 {
            h.input.admitted_cost_rate = h.policy.rate.or(Some(h.input.local_rate));
            h.step(1100);
        }
        assert!(h.policy.ineffective_relief);
        assert_eq!(h.policy.cuts, 3);
        assert!(!h.policy.decision("current").stop);
        let cap = h.policy.rate;
        h.repeat(1100, 20);
        assert_eq!(h.policy.rate, cap);
        h.repeat(1090, 4);
        assert!(!h.policy.ineffective_relief);
    }
}
