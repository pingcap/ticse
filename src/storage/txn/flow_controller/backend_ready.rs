// Copyright 2026 PingCAP, Inc.

//! Bounded observations of submission to the final engine callback. This is
//! quorum/apply/CDC-ready latency, not a WAL-persist measurement. Callbacks
//! only take this independent short mutex; they never enter the scheduling
//! policy.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use lazy_static::lazy_static;
use parking_lot::Mutex;
use prometheus::{
    HistogramVec, IntCounterVec, exponential_buckets, register_histogram_vec,
    register_int_counter_vec,
};

pub const DEFAULT_TARGET: Duration = Duration::from_millis(5);
const BUCKET_MILLIS: u64 = 100;
const BUCKETS: usize = 64;
const WINDOW_TICKS: u64 = 20;
const MAX_PROBES: usize = 4096;
const SMALL_WRITE_BYTES: usize = 4096;
const OBSERVE_INTERVAL: Duration = Duration::from_secs(2);
const RECOVERY_WINDOW: Duration = Duration::from_secs(10);

lazy_static! {
    static ref READY: HistogramVec = register_histogram_vec!(
        "tikv_tenant_store_limiter_backend_ready_seconds",
        "Submission to successful final callback, including quorum, apply and CDC; excludes subsequent scheduler wake",
        &["size"], exponential_buckets(0.000_001, 2.0, 25).unwrap()
    ).unwrap();
    static ref OBSERVATIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_backend_observations_total",
        "Backend latency observations; unknown is unrelated to byte-accounting ownership",
        &["event"]
    ).unwrap();
}

#[derive(Clone, Copy, Default)]
struct Bucket {
    tick: u64,
    successes: u64,
    slow: u64,
    healthy: u64,
    unknown: u64,
    pending: usize,
}

struct Observations {
    buckets: [Bucket; BUCKETS],
    latest_tick: u64,
    target: Duration,
    generation: u64,
    pending: usize,
    expired_pending: usize,
    overflow_pending: usize,
    last_success: Option<Instant>,
}

impl Observations {
    fn bucket(&mut self, tick: u64) -> Option<&mut Bucket> {
        self.latest_tick = self.latest_tick.max(tick);
        // Entrance timestamps are taken before this mutex. A paused publisher
        // may arrive after a complete ring; it must not rewind a newer slot or
        // relabel an expired completion as fresh evidence.
        if self.latest_tick.saturating_sub(tick) >= BUCKETS as u64 {
            return None;
        }
        let bucket = &mut self.buckets[tick as usize % BUCKETS];
        if bucket.tick > tick {
            return None;
        }
        if bucket.tick != tick {
            if bucket.pending != 0 {
                self.expired_pending += bucket.pending;
            }
            *bucket = Bucket {
                tick,
                ..Bucket::default()
            };
        }
        Some(bucket)
    }
}

/// Fixed Store-level publisher. Retaining it does not retain an engine or a
/// scheduler. Storage is independent of request/Region/keyspace cardinality.
pub struct Observer {
    origin: Instant,
    observations: Mutex<Observations>,
}

/// Last two seconds of closed 100 ms completion buckets plus live probes.
/// Missing or old successes cannot establish a healthy recovery window.
#[derive(Clone, Copy, Debug)]
pub struct Observation {
    pub observed_at: Instant,
    pub successes: u64,
    pub slow: u64,
    pub healthy: u64,
    pub sample_buckets: u64,
    pub slow_buckets: u64,
    /// Closed/current-bucket unknown outcomes plus live untimed small probes
    /// (capacity overflow or a late begin). Each is live until finish/drop,
    /// then in its outcome bucket; one probe is not counted in both places
    /// simultaneously.
    pub unknown: u64,
    pub pending: usize,
    /// Lower bound on the oldest tracked probe's age. Retired start buckets
    /// retain only the fixed ring-span lower bound, not an estimated start
    /// time.
    pub oldest_pending_age: Duration,
    pub success_age: Duration,
}

impl Observer {
    /// Creates fixed observation storage with no per-request map or engine
    /// owner.
    pub fn new(target: Duration, now: Instant) -> Arc<Self> {
        Arc::new(Self {
            origin: now,
            observations: Mutex::new(Observations {
                buckets: [Bucket::default(); BUCKETS],
                latest_tick: 0,
                target,
                generation: 0,
                pending: 0,
                expired_pending: 0,
                overflow_pending: 0,
                last_success: None,
            }),
        })
    }

    fn tick(&self, now: Instant) -> u64 {
        (now.saturating_duration_since(self.origin).as_millis() / u128::from(BUCKET_MILLIS)) as u64
    }

    /// Begins a foreground write after its grant, immediately before
    /// async_write. Large writes get diagnostic latency only; they cannot
    /// train this cap.
    pub fn begin(self: &Arc<Self>, bytes: usize, now: Instant) -> Probe {
        let tick = self.tick(now);
        let mut observations = self.observations.lock();
        let late = tick < observations.latest_tick;
        observations.latest_tick = observations.latest_tick.max(tick);
        let small = bytes != 0 && bytes <= SMALL_WRITE_BYTES;
        let tracked = if small && observations.pending < MAX_PROBES && !late {
            if let Some(bucket) = observations.bucket(tick) {
                bucket.pending += 1;
                observations.pending += 1;
                true
            } else {
                // We cannot put a delayed start into a younger probe's slot.
                // Keep its live unknown ownership without manufacturing age.
                observations.overflow_pending += 1;
                OBSERVATIONS
                    .with_label_values(&["late_begin_unknown"])
                    .inc();
                false
            }
        } else {
            if small {
                observations.overflow_pending += 1;
                OBSERVATIONS
                    .with_label_values(&[if late {
                        "late_begin_unknown"
                    } else {
                        "probe_capacity_unknown"
                    }])
                    .inc();
            } else {
                OBSERVATIONS.with_label_values(&["large_excluded"]).inc();
            }
            false
        };
        if tracked {
            OBSERVATIONS.with_label_values(&["eligible_started"]).inc();
        }
        Probe {
            observer: self.clone(),
            started: now,
            tick,
            generation: observations.generation,
            small,
            tracked,
            finished: false,
        }
    }

    /// Invalidates decision evidence on a control change, while retaining
    /// every pending probe and all request accounting outside this publisher.
    pub fn reset(&self, target: Duration) {
        let mut observations = self.observations.lock();
        observations.target = target;
        observations.generation = observations.generation.wrapping_add(1);
        observations.last_success = None;
        for bucket in &mut observations.buckets {
            bucket.successes = 0;
            bucket.slow = 0;
            bucket.healthy = 0;
            bucket.unknown = 0;
        }
    }

    /// Samples closed buckets and pending ages without taking the policy lock.
    pub fn snapshot(&self, now: Instant) -> Observation {
        let tick = self.tick(now);
        let mut observations = self.observations.lock();
        observations.latest_tick = observations.latest_tick.max(tick);
        let mut result = Observation {
            observed_at: now,
            successes: 0,
            slow: 0,
            healthy: 0,
            sample_buckets: 0,
            slow_buckets: 0,
            unknown: observations.overflow_pending as u64,
            pending: observations.pending,
            oldest_pending_age: Duration::ZERO,
            success_age: observations
                .last_success
                .map_or(Duration::MAX, |at| now.saturating_duration_since(at)),
        };
        let mut oldest: Option<u64> = None;
        for bucket in &observations.buckets {
            if bucket.pending != 0 {
                oldest = Some(oldest.map_or(bucket.tick, |old| old.min(bucket.tick)));
            }
            let age = tick.saturating_sub(bucket.tick);
            if bucket.tick <= tick && age <= WINDOW_TICKS {
                // Errors in the current bucket already block recovery.
                result.unknown += bucket.unknown;
                if age != 0 {
                    result.successes += bucket.successes;
                    result.slow += bucket.slow;
                    result.healthy += bucket.healthy;
                    result.sample_buckets += u64::from(bucket.successes != 0);
                    result.slow_buckets += u64::from(bucket.slow != 0);
                }
            }
        }
        if let Some(oldest) = oldest {
            // The oldest start bucket gives a conservative lower bound; a
            // newly started write is never called overdue early.
            result.oldest_pending_age = Duration::from_millis(
                tick.saturating_sub(oldest).saturating_sub(1) * BUCKET_MILLIS,
            );
        }
        if observations.expired_pending != 0 {
            // All retired starts were at least one full ring behind when
            // replaced. Retaining their earliest tick after its probe finishes
            // would overstate the age of the remaining retired probes.
            result.oldest_pending_age = result
                .oldest_pending_age
                .max(Duration::from_millis((BUCKETS as u64 - 1) * BUCKET_MILLIS));
        }
        result
    }
}

/// A bounded in-flight latency probe, unrelated to a Store byte receipt. An
/// error or missing callback is unknown evidence, never a fast success.
pub struct Probe {
    observer: Arc<Observer>,
    started: Instant,
    tick: u64,
    generation: u64,
    small: bool,
    tracked: bool,
    finished: bool,
}

impl Probe {
    /// Called at the existing final callback's entrance, before cleanup/wake.
    pub fn finish(mut self, success: bool, now: Instant) {
        self.publish(Some(success), now);
    }

    fn publish(&mut self, success: Option<bool>, now: Instant) {
        self.finished = true;
        let elapsed = now.saturating_duration_since(self.started);
        if success == Some(true) {
            READY
                .with_label_values(&[if self.small { "small" } else { "other" }])
                .observe(elapsed.as_secs_f64());
        }
        OBSERVATIONS
            .with_label_values(&[match success {
                Some(true) => "ready",
                Some(false) => "error_unknown",
                None => "callback_dropped_unknown",
            }])
            .inc();
        if !self.tracked {
            if self.small {
                let mut observations = self.observer.observations.lock();
                observations.overflow_pending -= 1;
                if let Some(bucket) = observations.bucket(self.observer.tick(now)) {
                    bucket.unknown += 1;
                }
            }
            return;
        }
        let mut observations = self.observer.observations.lock();
        observations.pending -= 1;
        let bucket = &mut observations.buckets[self.tick as usize % BUCKETS];
        if bucket.tick == self.tick {
            bucket.pending -= 1;
        } else {
            observations.expired_pending -= 1;
        }
        let valid = success == Some(true) && self.generation == observations.generation;
        let target = observations.target;
        let Some(bucket) = observations.bucket(self.observer.tick(now)) else {
            return;
        };
        if valid {
            bucket.successes += 1;
            bucket.slow += u64::from(elapsed > target);
            bucket.healthy += u64::from(elapsed.as_secs_f64() <= target.as_secs_f64() * 0.7);
        } else {
            bucket.unknown += 1;
        }
        if valid {
            observations.last_success = Some(
                observations
                    .last_success
                    .map_or(now, |previous| previous.max(now)),
            );
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        if !self.finished {
            self.publish(None, Instant::now());
        }
    }
}

/// Inputs owned by the existing policy; no request, membership or byte balance
/// is changed by this feedback controller.
pub struct Conditions {
    pub actual_grant_rate: f64,
    pub demand: bool,
    pub limited_backlog: bool,
    pub other_rate: f64,
    pub safe_to_recover: bool,
    pub min_rate: f64,
}

/// Independent latency upper bound. Missing/idle observations hold a finite
/// cap; they never stop tokens, clear debt or restore unlimited operation.
pub struct Feedback {
    pub rate: f64,
    pub cuts: u64,
    pub probes: u64,
    pub rollbacks: u64,
    target: Duration,
    last_observe: Instant,
    bad_windows: u64,
    healthy_since: Option<Instant>,
    probe_before: Option<f64>,
    probe_started: Option<Instant>,
    next_probe_after: Instant,
    probe_failures: u32,
}

impl Feedback {
    /// Starts without a learned byte cap or evidence of healthy capacity.
    pub fn new(now: Instant) -> Self {
        Self {
            rate: f64::INFINITY,
            cuts: 0,
            probes: 0,
            rollbacks: 0,
            target: DEFAULT_TARGET,
            last_observe: now,
            bad_windows: 0,
            healthy_since: None,
            probe_before: None,
            probe_started: None,
            next_probe_after: now,
            probe_failures: 0,
        }
    }

    /// A setter discards old good/bad windows, retaining the cap and counters.
    pub fn reset(&mut self, target: Duration, now: Instant) {
        self.target = target;
        self.last_observe = now;
        self.bad_windows = 0;
        self.healthy_since = None;
    }

    /// Discards a learned cap and its recovery probe when control is disabled.
    pub fn clear_rate(&mut self, now: Instant) {
        self.reset(self.target, now);
        self.rate = f64::INFINITY;
        self.probe_before = None;
        self.probe_started = None;
        self.next_probe_after = now;
        self.probe_failures = 0;
    }

    /// Current probe duration, not the age of a request or a byte receipt.
    pub fn probe_age(&self, now: Instant) -> Duration {
        self.probe_started
            .map_or(Duration::ZERO, |start| now.saturating_duration_since(start))
    }

    /// Remaining bounded backoff after a failed recovery probe.
    pub fn probe_cooldown(&self, now: Instant) -> Duration {
        self.next_probe_after.saturating_duration_since(now)
    }

    /// Uses successive two-second observations; it never changes tenant queues,
    /// request receipts or the legacy StoreLimiter's rate.
    pub fn observe(&mut self, now: Instant, sample: Observation, conditions: Conditions) {
        let fresh = now.saturating_duration_since(sample.observed_at) <= Duration::from_millis(500);
        // Withdrawing our own tentative increase needs less evidence than a
        // fresh capacity cut. The ordinary control cadence can undo it before
        // another two-second window; unknown evidence alone never rolls back.
        let probe_bad = fresh
            && (sample.slow != 0
                || (sample.pending != 0 && sample.oldest_pending_age > self.target));
        if probe_bad && let Some(before) = self.probe_before.take() {
            self.rate = before;
            self.probe_started = None;
            self.rollbacks += 1;
            self.probe_failures = (self.probe_failures + 1).min(4);
            self.next_probe_after = now + RECOVERY_WINDOW * (1 << self.probe_failures);
            self.healthy_since = None;
            self.bad_windows = 0;
            self.last_observe = now;
            return;
        }
        if now.saturating_duration_since(self.last_observe) < OBSERVE_INTERVAL {
            return;
        }
        self.last_observe = now;
        let enough = sample.sample_buckets >= 10
            && sample.successes >= 20
            && sample.success_age <= Duration::from_millis(500);
        // One 100 ms spike straddling a boundary cannot fill ten slow buckets.
        // A still-running probe older than two seconds is right-censored slow
        // evidence even when no successful callbacks arrive.
        let overdue =
            sample.pending != 0 && sample.oldest_pending_age >= OBSERVE_INTERVAL.max(self.target);
        let bad = fresh
            && (overdue
                || (enough
                    && sample.slow_buckets >= 10
                    && sample.slow_buckets * 2 >= sample.sample_buckets
                    && sample.slow * 100 >= sample.successes));
        let healthy = fresh
            && enough
            && sample.unknown == 0
            && !overdue
            && sample.oldest_pending_age <= self.target
            && sample.slow == 0
            && sample.healthy * 100 >= sample.successes * 99;
        if bad {
            self.healthy_since = None;
            // Low-load solo latency cannot precharge a later offender's bad
            // window or seed a floor-sized limit when that offender starts.
            if !conditions.demand
                || (self.rate.is_infinite() && conditions.actual_grant_rate <= conditions.min_rate)
            {
                self.bad_windows = 0;
                return;
            }
            self.bad_windows = self.bad_windows.saturating_add(1).min(2);
            if self.bad_windows >= 2 {
                // A pure IO overload need not have a pre-existing limited set.
                // A finite cap is never relearned from throttled grant samples;
                // another tighter domain still permits a new IO-driven cut.
                let base = if self.rate.is_finite() {
                    self.rate.min(conditions.other_rate)
                } else {
                    conditions.actual_grant_rate
                };
                if base.is_finite() && base > conditions.min_rate {
                    self.rate = (base * 0.8).max(conditions.min_rate);
                    self.cuts += 1;
                    self.bad_windows = 0;
                }
            }
            return;
        }
        self.bad_windows = 0;
        if !healthy
            || !conditions.safe_to_recover
            || !conditions.limited_backlog
            || !self.rate.is_finite()
            || self.rate > conditions.other_rate
        {
            self.healthy_since = None;
            return;
        }
        let since = *self.healthy_since.get_or_insert(now);
        if now.saturating_duration_since(since) >= RECOVERY_WINDOW && now >= self.next_probe_after {
            if self.probe_before.is_some() {
                self.probe_failures = 0;
            }
            self.probe_before = Some(self.rate);
            self.probe_started = Some(now);
            self.rate = (self.rate * 1.05).min(f64::MAX);
            self.probes += 1;
            self.healthy_since = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(now: Instant, slow_buckets: u64) -> Observation {
        Observation {
            observed_at: now,
            successes: 200,
            slow: slow_buckets * 10,
            healthy: 200 - slow_buckets * 10,
            sample_buckets: 20,
            slow_buckets,
            unknown: 0,
            pending: 0,
            oldest_pending_age: Duration::ZERO,
            success_age: Duration::ZERO,
        }
    }

    fn demand() -> Conditions {
        Conditions {
            actual_grant_rate: 1000.0,
            demand: true,
            limited_backlog: true,
            other_rate: f64::INFINITY,
            safe_to_recover: true,
            min_rate: 10.0,
        }
    }

    fn bad_cycle(feedback: &mut Feedback, origin: Instant, second: u64) {
        let now = origin + Duration::from_secs(second);
        feedback.observe(now, sample(now, 20), demand());
    }

    #[test]
    fn test_backend_one_bucket_spike_across_windows_does_not_cut() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        for second in (2..=20).step_by(2) {
            let now = origin + Duration::from_secs(second);
            feedback.observe(now, sample(now, 1), demand());
        }
        assert!(feedback.rate.is_infinite());
        assert_eq!(feedback.cuts, 0);
    }

    #[test]
    fn test_backend_sustained_two_percent_tail_with_time_coverage_cuts() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        for second in [2, 4] {
            let now = origin + Duration::from_secs(second);
            let mut observation = sample(now, 20);
            observation.successes = 2000;
            observation.slow = 40;
            observation.healthy = 1960;
            feedback.observe(now, observation, demand());
        }
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.cuts, 1);
    }

    #[test]
    fn test_backend_pure_io_pressure_seeds_without_limited_membership() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        for second in [2, 4] {
            let now = origin + Duration::from_secs(second);
            let mut conditions = demand();
            conditions.limited_backlog = false;
            feedback.observe(now, sample(now, 20), conditions);
        }
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.cuts, 1);
    }

    #[test]
    fn test_backend_finite_cap_uses_lower_budget_not_restricted_grants() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        bad_cycle(&mut feedback, origin, 2);
        bad_cycle(&mut feedback, origin, 4);
        for second in [6, 8] {
            let now = origin + Duration::from_secs(second);
            let mut conditions = demand();
            conditions.actual_grant_rate = 20.0;
            conditions.other_rate = 500.0;
            feedback.observe(now, sample(now, 20), conditions);
        }
        assert_eq!(feedback.rate, 400.0);
        assert_eq!(feedback.cuts, 2);
    }

    #[test]
    fn test_backend_low_demand_does_not_learn_minimum_or_capacity() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        for second in (2..=10).step_by(2) {
            let now = origin + Duration::from_secs(second);
            let mut conditions = demand();
            conditions.actual_grant_rate = conditions.min_rate;
            feedback.observe(now, sample(now, 20), conditions);
        }
        assert!(feedback.rate.is_infinite());
        let now = origin + Duration::from_secs(12);
        feedback.observe(now, sample(now, 20), demand());
        assert!(feedback.rate.is_infinite());
        let now = origin + Duration::from_secs(14);
        feedback.observe(now, sample(now, 20), demand());
        assert_eq!(feedback.rate, 800.0);
    }

    #[test]
    fn test_backend_persistently_unfinished_probe_is_censored_slow() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        for second in [2, 4] {
            let now = origin + Duration::from_secs(second);
            let mut observation = sample(now, 0);
            observation.successes = 0;
            observation.sample_buckets = 0;
            observation.success_age = Duration::MAX;
            observation.pending = 1;
            observation.oldest_pending_age = Duration::from_secs(second);
            feedback.observe(now, observation, demand());
        }
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.cuts, 1);
    }

    #[test]
    fn test_backend_unknown_stale_idle_and_other_pressure_never_restore_cap() {
        for reason in ["unknown", "stale", "idle", "other", "no_success"] {
            let origin = Instant::now();
            let mut feedback = Feedback::new(origin);
            bad_cycle(&mut feedback, origin, 2);
            bad_cycle(&mut feedback, origin, 4);
            for second in (6..=40).step_by(2) {
                let now = origin + Duration::from_secs(second);
                let mut observation = sample(now, 0);
                let mut conditions = demand();
                match reason {
                    "unknown" => observation.unknown = 1,
                    "stale" => observation.observed_at = now - Duration::from_secs(1),
                    "idle" => {
                        conditions.demand = false;
                        conditions.limited_backlog = false;
                    }
                    "other" => conditions.other_rate = 500.0,
                    "no_success" => observation.success_age = Duration::MAX,
                    _ => unreachable!(),
                }
                feedback.observe(now, observation, conditions);
            }
            assert_eq!(feedback.rate, 800.0, "{reason}");
            assert_eq!(feedback.probes, 0, "{reason}");
        }
    }

    #[test]
    fn test_backend_sustained_health_probes_and_bad_probe_rolls_back() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        bad_cycle(&mut feedback, origin, 2);
        bad_cycle(&mut feedback, origin, 4);
        for second in (6..=16).step_by(2) {
            let now = origin + Duration::from_secs(second);
            feedback.observe(now, sample(now, 0), demand());
        }
        assert_eq!(feedback.rate, 840.0);
        assert_eq!(feedback.probes, 1);
        bad_cycle(&mut feedback, origin, 18);
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.rollbacks, 1);
        assert_eq!(feedback.cuts, 1);
    }

    #[test]
    fn test_backend_probe_rollback_is_prompt_and_failures_back_off() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        bad_cycle(&mut feedback, origin, 2);
        bad_cycle(&mut feedback, origin, 4);
        for second in (6..=16).step_by(2) {
            let now = origin + Duration::from_secs(second);
            feedback.observe(now, sample(now, 0), demand());
        }
        let first_failure = origin + Duration::from_millis(16_100);
        feedback.observe(first_failure, sample(first_failure, 1), demand());
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.rollbacks, 1);
        assert_eq!(
            feedback.probe_cooldown(first_failure),
            Duration::from_secs(20)
        );
        for second in (18..=36).step_by(2) {
            let now = origin + Duration::from_millis(second * 1000 + 100);
            feedback.observe(now, sample(now, 0), demand());
        }
        assert_eq!(feedback.probes, 2);
        let second_failure = origin + Duration::from_millis(36_200);
        let mut censored = sample(second_failure, 0);
        censored.pending = 1;
        censored.oldest_pending_age = Duration::from_millis(10);
        feedback.observe(second_failure, censored, demand());
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.rollbacks, 2);
        assert_eq!(
            feedback.probe_cooldown(second_failure),
            Duration::from_secs(40)
        );
    }

    #[test]
    fn test_backend_unknown_during_probe_holds_without_rollback_or_more_probes() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        bad_cycle(&mut feedback, origin, 2);
        bad_cycle(&mut feedback, origin, 4);
        for second in (6..=16).step_by(2) {
            let now = origin + Duration::from_secs(second);
            feedback.observe(now, sample(now, 0), demand());
        }
        for second in (18..=40).step_by(2) {
            let now = origin + Duration::from_secs(second);
            let mut observation = sample(now, 0);
            observation.unknown = 1;
            feedback.observe(now, observation, demand());
        }
        assert_eq!(feedback.rate, 840.0);
        assert_eq!(feedback.probes, 1);
        assert_eq!(feedback.rollbacks, 0);
    }

    #[test]
    fn test_backend_reset_keeps_cap_and_requires_new_windows() {
        let origin = Instant::now();
        let mut feedback = Feedback::new(origin);
        bad_cycle(&mut feedback, origin, 2);
        bad_cycle(&mut feedback, origin, 4);
        feedback.reset(Duration::from_millis(10), origin + Duration::from_secs(5));
        bad_cycle(&mut feedback, origin, 7);
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.cuts, 1);
        bad_cycle(&mut feedback, origin, 9);
        assert_eq!(feedback.rate, 640.0);
    }

    #[test]
    fn test_backend_large_write_error_and_drop_cannot_create_healthy_sample() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        observer
            .begin(SMALL_WRITE_BYTES + 1, origin)
            .finish(true, origin + Duration::from_millis(1));
        observer
            .begin(100, origin)
            .finish(false, origin + Duration::from_millis(1));
        let mut dropped = observer.begin(100, origin);
        dropped.publish(None, origin + Duration::from_millis(2));
        drop(dropped);
        let observation = observer.snapshot(origin + Duration::from_millis(200));
        assert_eq!(observation.successes, 0);
        assert_eq!(observation.unknown, 2);
        assert_eq!(observation.pending, 0);
    }

    #[test]
    fn test_backend_callback_records_before_any_future_repoll() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let probe = observer.begin(100, origin);
        assert_eq!(observer.snapshot(origin).pending, 1);
        probe.finish(true, origin + Duration::from_millis(20));
        // No future or scheduler poll participates in observation publication.
        let observation = observer.snapshot(origin + Duration::from_millis(101));
        assert_eq!(observation.pending, 0);
        assert_eq!(observation.successes, 1);
        assert_eq!(observation.slow, 1);
    }

    #[test]
    fn test_backend_reset_preserves_pending_and_old_generation_becomes_unknown() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let probe = observer.begin(100, origin);
        observer.reset(Duration::from_millis(10));
        assert_eq!(observer.snapshot(origin).pending, 1);
        probe.finish(true, origin + Duration::from_millis(1));
        let observation = observer.snapshot(origin + Duration::from_millis(200));
        assert_eq!(observation.successes, 0);
        assert_eq!(observation.unknown, 1);
        assert_eq!(observation.pending, 0);
    }

    #[test]
    fn test_backend_expired_bucket_retains_probe_until_real_callback() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let old = observer.begin(100, origin);
        let later = origin + Duration::from_millis(BUCKETS as u64 * BUCKET_MILLIS);
        observer
            .begin(100, later)
            .finish(true, later + Duration::from_millis(1));
        let observation = observer.snapshot(later);
        assert_eq!(observation.pending, 1);
        assert!(observation.oldest_pending_age > Duration::from_secs(6));
        old.finish(true, later + Duration::from_millis(2));
        assert_eq!(
            observer
                .snapshot(later + Duration::from_millis(100))
                .pending,
            0
        );
    }

    #[test]
    fn test_backend_retired_probe_age_remains_lower_bound_when_oldest_finishes() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let oldest = observer.begin(100, origin);
        let younger_start = origin + Duration::from_secs(1);
        let younger = observer.begin(100, younger_start);
        for millis in [6400, 7400] {
            let now = origin + Duration::from_millis(millis);
            observer
                .begin(100, now)
                .finish(true, now + Duration::from_millis(1));
        }
        assert_eq!(observer.observations.lock().expired_pending, 2);
        oldest.finish(true, origin + Duration::from_secs(10));
        let now = origin + Duration::from_millis(10_100);
        let observation = observer.snapshot(now);
        assert_eq!(observation.pending, 1);
        assert_eq!(observation.oldest_pending_age, Duration::from_millis(6300));
        assert!(observation.oldest_pending_age <= now.duration_since(younger_start));
        younger.finish(true, now + Duration::from_millis(1));
        assert_eq!(
            observer.snapshot(now + Duration::from_millis(100)).pending,
            0
        );
    }

    #[test]
    fn test_backend_probe_capacity_is_bounded_and_overflow_blocks_health() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let probes: Vec<_> = (0..MAX_PROBES)
            .map(|_| observer.begin(100, origin))
            .collect();
        observer
            .begin(100, origin)
            .finish(true, origin + Duration::from_millis(1));
        let observation = observer.snapshot(origin + Duration::from_millis(100));
        assert_eq!(observation.pending, MAX_PROBES);
        assert_eq!(observation.successes, 0);
        assert_eq!(observation.unknown, 1);
        drop(probes);
        assert_eq!(
            observer
                .snapshot(origin + Duration::from_millis(100))
                .pending,
            0
        );
    }

    #[test]
    fn test_backend_live_overflow_probe_blocks_health_beyond_window_expiry() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let probes: Vec<_> = (0..MAX_PROBES)
            .map(|_| observer.begin(100, origin))
            .collect();
        let overflow = observer.begin(100, origin);
        for probe in probes {
            probe.finish(true, origin + Duration::from_millis(1));
        }
        // Fresh healthy successes cannot erase an overflow whose admission
        // event has long since left the two-second observation window.
        for tick in 111..=130 {
            let now = origin + Duration::from_millis(tick * BUCKET_MILLIS);
            observer
                .begin(100, now)
                .finish(true, now + Duration::from_millis(1));
        }
        let now = origin + Duration::from_millis(13_100);
        let observation = observer.snapshot(now);
        assert_eq!(observation.pending, 0);
        assert_eq!(observation.successes, 20);
        assert_eq!(observation.sample_buckets, 20);
        assert_eq!(observation.unknown, 1);
        let mut feedback = Feedback::new(origin);
        feedback.rate = 800.0;
        feedback.healthy_since = Some(origin);
        feedback.observe(now, observation, demand());
        assert_eq!(feedback.rate, 800.0);
        assert_eq!(feedback.probes, 0);
        overflow.finish(true, now + Duration::from_millis(1));
        assert_eq!(observer.observations.lock().overflow_pending, 0);
        assert_eq!(
            observer.snapshot(now + Duration::from_millis(100)).unknown,
            1
        );
        assert_eq!(observer.snapshot(now + Duration::from_secs(3)).unknown, 0);
    }

    #[test]
    fn test_backend_late_completion_does_not_rewind_young_start_or_create_health() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let old = observer.begin(100, origin);
        let young_start = origin + Duration::from_millis(6400);
        let young = observer.begin(100, young_start);
        // The callback took its entrance timestamp before another publisher
        // advanced a complete ring, then was paused before taking this lock.
        old.finish(true, origin + Duration::from_millis(1));
        let observation = observer.snapshot(young_start);
        assert_eq!(observation.pending, 1);
        assert_eq!(observation.oldest_pending_age, Duration::ZERO);
        assert_eq!(observation.successes, 0);
        assert_eq!(observation.success_age, Duration::MAX);
        assert_eq!(observer.observations.lock().expired_pending, 0);
        assert_eq!(observer.observations.lock().buckets[0].tick, 64);
        young.finish(true, young_start + Duration::from_millis(1));
        assert_eq!(
            observer
                .snapshot(young_start + Duration::from_millis(100))
                .pending,
            0
        );
    }

    #[test]
    fn test_backend_late_begin_and_unknown_outcome_leave_young_probe_untouched() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let young_start = origin + Duration::from_millis(6400);
        let young = observer.begin(100, young_start);
        let mut late = observer.begin(100, origin);
        let observation = observer.snapshot(young_start);
        assert_eq!(observation.pending, 1);
        assert_eq!(observation.unknown, 1);
        assert_eq!(observation.oldest_pending_age, Duration::ZERO);
        // Exercise the same unknown-publication path as Drop with a captured
        // old timestamp; it must settle live ownership without rewinding.
        late.publish(None, origin + Duration::from_millis(1));
        drop(late);
        let observation = observer.snapshot(young_start);
        assert_eq!(observation.pending, 1);
        assert_eq!(observation.unknown, 0);
        assert_eq!(observation.oldest_pending_age, Duration::ZERO);
        assert_eq!(observer.observations.lock().overflow_pending, 0);
        assert_eq!(observer.observations.lock().expired_pending, 0);
        assert_eq!(observer.observations.lock().buckets[0].tick, 64);
        young.finish(true, young_start + Duration::from_millis(1));
    }

    #[test]
    fn test_backend_late_success_inside_retained_ring_cannot_rewind_freshness() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let older = observer.begin(100, origin);
        let newer = observer.begin(100, origin + Duration::from_millis(100));
        let latest_success = origin + Duration::from_millis(102);
        newer.finish(true, latest_success);
        older.finish(true, origin + Duration::from_millis(1));
        assert_eq!(
            observer.observations.lock().last_success,
            Some(latest_success)
        );
        let observation = observer.snapshot(origin + Duration::from_millis(200));
        assert_eq!(observation.pending, 0);
        assert_eq!(observation.successes, 2);
        assert_eq!(observation.success_age, Duration::from_millis(98));
    }

    #[test]
    fn test_backend_snapshot_watermark_makes_delayed_begin_live_unknown() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let now = origin + Duration::from_millis(6400);
        observer.snapshot(now);
        // Even a delay shorter than a full ring is registered conservatively;
        // a start timestamp captured before taking the mutex is not new health.
        let late = observer.begin(100, origin + Duration::from_secs(5));
        let observation = observer.snapshot(now);
        assert_eq!(observation.pending, 0);
        assert_eq!(observation.unknown, 1);
        assert_eq!(observation.oldest_pending_age, Duration::ZERO);
        late.finish(true, origin + Duration::from_millis(5001));
        let observation = observer.snapshot(now);
        assert_eq!(observation.unknown, 1);
        assert_eq!(observation.successes, 0);
        assert_eq!(observation.success_age, Duration::MAX);
        assert_eq!(observer.observations.lock().overflow_pending, 0);
    }

    #[test]
    fn test_backend_late_overflow_settles_without_retiring_young_start() {
        let origin = Instant::now();
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let mut probes: Vec<_> = (0..MAX_PROBES)
            .map(|_| observer.begin(100, origin))
            .collect();
        let overflow = observer.begin(100, origin);
        probes
            .pop()
            .unwrap()
            .finish(true, origin + Duration::from_millis(1));
        let young_start = origin + Duration::from_millis(6400);
        let young = observer.begin(100, young_start);
        overflow.finish(true, origin + Duration::from_millis(1));
        for probe in probes {
            probe.finish(false, origin + Duration::from_millis(1));
        }
        let observation = observer.snapshot(young_start);
        assert_eq!(observation.pending, 1);
        assert_eq!(observation.oldest_pending_age, Duration::ZERO);
        assert_eq!(observation.successes, 0);
        assert_eq!(observer.observations.lock().overflow_pending, 0);
        assert_eq!(observer.observations.lock().expired_pending, 0);
        young.finish(true, young_start + Duration::from_millis(1));
    }

    #[test]
    fn test_backend_real_drop_preserves_remaining_probe_age_lower_bound() {
        let origin = Instant::now() - Duration::from_millis(6400);
        let observer = Observer::new(DEFAULT_TARGET, origin);
        let old = observer.begin(100, origin);
        let young_start = Instant::now();
        let young = observer.begin(100, young_start);
        drop(old);
        let now = Instant::now();
        let observation = observer.snapshot(now);
        assert_eq!(observation.pending, 1);
        assert!(observation.oldest_pending_age <= now.duration_since(young_start));
        young.finish(true, Instant::now());
        assert_eq!(observer.snapshot(Instant::now()).pending, 0);
    }
}
