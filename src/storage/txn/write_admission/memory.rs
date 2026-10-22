// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store memory submits a smooth candidate for the one admission rate. Elastic
//! shrinks before equal guarantees; independent emergency protection controls
//! service availability without introducing another refillable budget.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use kvengine::limiter::store_guard::{MemorySample, StoreMemoryGuard};

const CONFIRM: Duration = Duration::from_secs(3);
const CUT_INTERVAL: Duration = Duration::from_secs(1);
const GUARANTEE_CONFIRM: Duration = Duration::from_secs(5);
const RECOVER_INTERVAL: Duration = Duration::from_secs(20);
const VALIDATED_RECOVERY_INTERVAL: Duration = Duration::from_secs(5);
const PROBE_VALIDATION: Duration = Duration::from_secs(20);
const MAX_RECOVERY_DELAY: Duration = Duration::from_secs(80);

/// Memory candidates and validation history. Only the enclosing arbiter
/// changes R, and each independent producer epoch can fund at most one cut.
pub struct MemoryPolicy {
    pub samples: u64,
    pub guard: StoreMemoryGuard,
    pub regulated: bool,
    pub grant_rate: Option<f64>,
    pub cuts: u64,
    pub probes: u64,
    pub rollbacks: u64,
    pub recovery_delay: Duration,
    pub guarantee_risk: bool,
    pub target_rate: Option<f64>,
    grants: f64,
    grant_start: Instant,
    windows: VecDeque<(Duration, f64)>,
    last_sample: Option<Instant>,
    pressured_since: Option<Instant>,
    guarantee_pressure_since: Option<Instant>,
    healthy_since: Option<Instant>,
    last_cut: Option<Instant>,
    last_cut_epoch: u64,
    last_probe: Option<(Instant, f64)>,
    probe_sample: Option<MemorySample>,
    pending_rollback: Option<f64>,
    pressure_anchor: Option<f64>,
    process_pressure: bool,
}

impl MemoryPolicy {
    /// Fast feedback is available independently of legacy token enforcement.
    pub fn active(&self) -> bool {
        self.guard.configured()
    }

    /// Start without memory evidence or an inferred capacity point.
    pub fn new(now: Instant) -> Self {
        Self {
            samples: 0,
            guard: StoreMemoryGuard::default(),
            regulated: false,
            grant_rate: None,
            cuts: 0,
            probes: 0,
            rollbacks: 0,
            recovery_delay: RECOVER_INTERVAL,
            guarantee_risk: false,
            target_rate: None,
            grants: 0.0,
            grant_start: now,
            windows: VecDeque::new(),
            last_sample: None,
            pressured_since: None,
            guarantee_pressure_since: None,
            healthy_since: None,
            last_cut: None,
            last_cut_epoch: 0,
            last_probe: None,
            probe_sample: None,
            pending_rollback: None,
            pressure_anchor: None,
            process_pressure: false,
        }
    }

    /// Record actual granted cost, independently of eventual completion.
    pub fn admitted(&mut self, cost: u64) {
        self.grants += cost as f64;
    }

    /// Mode changes discard mixed grant-rate windows, never real credit debt
    /// or a latched emergency. The independently sampled guard keeps running.
    pub fn mode_changed(&mut self, now: Instant) {
        self.grants = 0.0;
        self.grant_start = now;
        self.windows.clear();
        self.grant_rate = None;
        self.healthy_since = None;
        self.guarantee_pressure_since = None;
    }

    /// Consume each producer epoch once and validate memory recovery.
    pub fn observe(&mut self, sample: Option<MemorySample>, process: bool, now: Instant) {
        self.guard.observe(sample, process, now);
        let Some(s) = self.guard.sample else { return };
        if self.last_sample == Some(s.at) {
            return;
        }
        self.last_sample = Some(s.at);
        self.samples = self.samples.saturating_add(1);
        self.process_pressure = process;
        let elapsed = now.saturating_duration_since(self.grant_start);
        if !elapsed.is_zero() {
            self.windows.push_back((elapsed, self.grants));
            while self.windows.len() > 5 {
                self.windows.pop_front();
            }
            let duration: Duration = self.windows.iter().map(|(d, _)| *d).sum();
            let cost: f64 = self.windows.iter().map(|(_, c)| *c).sum();
            self.grant_rate =
                (duration >= Duration::from_secs(2)).then(|| cost / duration.as_secs_f64());
        }
        self.grants = 0.0;
        self.grant_start = now;
        if !self.active() {
            return;
        }
        let projected = self.guard.projected(now);
        let pressured = projected >= s.soft as f64 || process;
        let margin = (s.hard - s.soft) as f64 / 4.0;
        // Only sustained growth that threatens the remaining headroom can
        // shrink private shares. A stable plateau is not guarantee overload.
        self.guarantee_risk = self.guard.growth > 0.0
            && projected + self.guard.growth * PROBE_VALIDATION.as_secs_f64()
                >= s.hard as f64 - margin;
        if !self.guarantee_risk {
            self.guarantee_pressure_since = None;
        }
        if pressured {
            let since = *self.pressured_since.get_or_insert(now);
            self.healthy_since = None;
            // A single flush-related spike does not fail a capacity probe.
            if self.guard.protecting || now.saturating_duration_since(since) >= CONFIRM {
                if let Some((_, before)) = self.last_probe.take() {
                    self.pending_rollback = Some(before);
                    self.probe_sample = None;
                    self.recovery_delay = (self.recovery_delay * 2).min(MAX_RECOVERY_DELAY);
                }
            }
        } else {
            self.pressured_since = None;
            self.guarantee_pressure_since = None;
            self.pressure_anchor = None;
            self.target_rate = None;
            if self.guard.fresh(now) && !self.guard.blocked(now) {
                self.healthy_since.get_or_insert(now);
            } else {
                self.healthy_since = None;
            }
        }
    }

    /// Low-water evidence may accumulate while rate validation is pending.
    pub fn exploration_safe(&self, now: Instant) -> bool {
        self.active()
            && !self.guard.protecting
            && !self.guard.blocked(now)
            && self.guard.fresh(now)
            && self.guard.sample.is_some_and(|sample| {
                let low = sample.soft.saturating_sub((sample.hard - sample.soft) / 4);
                self.guard.projected(now) < low as f64
            })
    }

    /// Map occupancy continuously to a rate, anchored once per pressure
    /// episode. Reapplying the same occupancy cannot compound a multiplier.
    /// Rates remain in cost/s; memory bytes never become cost estimates.
    pub fn candidate(
        &mut self,
        rate: f64,
        nominal: f64,
        demand: bool,
        old_grants_drained: bool,
        now: Instant,
    ) -> Option<f64> {
        if !self.active() {
            return None;
        }
        if let Some(before) = self.pending_rollback.take() {
            self.rollbacks += 1;
            return Some(rate.min(before));
        }
        if !demand {
            self.guarantee_pressure_since = None;
            return None;
        }
        if self.guard.blocked(now) || !self.guard.fresh(now) {
            return None;
        }
        let since = self.pressured_since?;
        if self.last_cut_epoch == self.samples
            || self
                .last_cut
                .is_some_and(|at| now.saturating_duration_since(at) < CUT_INTERVAL)
            || (!self.guard.protecting && now.saturating_duration_since(since) < CONFIRM)
        {
            return None;
        }
        if rate <= nominal {
            if !self.guarantee_risk || !old_grants_drained {
                self.guarantee_pressure_since = None;
                return None;
            }
            let since = *self.guarantee_pressure_since.get_or_insert(now);
            return (now.saturating_duration_since(since) >= GUARANTEE_CONFIRM)
                .then_some(rate * 0.8);
        }
        self.guarantee_pressure_since = None;
        let s = self.guard.sample.unwrap();
        let position = ((self.guard.projected(now) - s.soft as f64) / (s.hard - s.soft) as f64)
            .clamp(0.0, 1.0);
        let position = if self.process_pressure {
            position.max(0.5)
        } else {
            position
        };
        let anchor = *self.pressure_anchor.get_or_insert(rate);
        let weight = ((-2.0 * position).exp() - (-2.0_f64).exp()) / (1.0 - (-2.0_f64).exp());
        let target = if self.guard.protecting {
            nominal
        } else {
            nominal + (anchor - nominal).max(0.0) * weight
        };
        self.target_rate = Some(target);
        // At most 20% per fresh epoch, with no reset of private credit.
        let next = target.max(rate * 0.8).max(nominal);
        (next < rate * 0.99).then_some(next)
    }

    /// Consume this epoch only after the arbiter accepts its rate candidate.
    pub fn cut(&mut self, now: Instant) {
        self.regulated = true;
        self.cuts += 1;
        self.last_cut = Some(now);
        self.last_cut_epoch = self.samples;
        self.healthy_since = None;
        self.guarantee_pressure_since = None;
    }

    /// Restore a reduced private partition independently of elastic. Actual
    /// emergency release and three fresh safe epochs remain prerequisites.
    pub fn private_recovery_ready(&self, now: Instant) -> bool {
        self.active()
            && !self.guard.blocked(now)
            && self.guard.fresh(now)
            && self.guard.projected(now) < self.guard.sample.unwrap().soft as f64
            && self
                .healthy_since
                .is_some_and(|at| now.saturating_duration_since(at) >= CONFIRM)
    }

    /// Private service can reopen before this elastic/rate exploration gate.
    /// A new capacity step must observe a flush plus actual reclamation back
    /// to its starting occupancy, or wait a full validation window.
    pub fn recovery_ready(&self, now: Instant) -> bool {
        if !self.active() {
            return true;
        }
        let healthy = !self.guard.blocked(now)
            && !self.guard.protecting
            && self.guard.fresh(now)
            && self.guard.projected(now) < self.guard.sample.unwrap().soft as f64;
        if !healthy {
            return false;
        }
        let validated = self
            .probe_sample
            .zip(self.guard.sample)
            .is_some_and(|(before, after)| {
                after.flush_completed > before.flush_completed
                    && after.reclaimed_bytes > before.reclaimed_bytes
                    && after.bytes <= before.bytes
            });
        let delay = if validated && self.recovery_delay == RECOVER_INTERVAL {
            VALIDATED_RECOVERY_INTERVAL
        } else {
            self.recovery_delay
        };
        if self.regulated
            && self
                .healthy_since
                .is_none_or(|at| now.saturating_duration_since(at) < delay)
        {
            return false;
        }
        self.last_probe.is_none_or(|(at, _)| {
            let elapsed = now.saturating_duration_since(at);
            elapsed >= delay && (validated || elapsed >= PROBE_VALIDATION.max(delay))
        })
    }

    /// Retain the previous rate and allocation state for validation/rollback.
    pub fn probe(&mut self, before: f64, now: Instant) {
        if self.last_probe.is_some() {
            self.recovery_delay = RECOVER_INTERVAL;
        }
        self.last_probe = Some((now, before));
        self.probe_sample = self.guard.sample;
        self.healthy_since = None;
        self.probes += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(at: Instant, bytes: u64) -> MemorySample {
        MemorySample {
            at,
            bytes,
            soft: 600,
            hard: 1000,
            enabled: true,
            flush_completed: 0,
            reclaimed_bytes: 0,
            process_memory_ratio: 0.0,
        }
    }

    #[test]
    fn test_predicted_exhaustion_reaches_private_partition_then_shrinks_fairly() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        let mut rate = 200.0;
        for i in 0..=30 {
            let now = at + Duration::from_secs(i);
            policy.observe(Some(sample(now, 800 + i * 10)), false, now);
            if let Some(next) = policy.candidate(rate, 40.0, true, true, now) {
                rate = next;
                policy.cut(now);
            }
            assert!(!policy.guard.blocked(now));
        }
        assert!(rate > 0.0 && rate < 40.0);
    }

    #[test]
    fn test_flush_and_actual_reclaim_validate_an_earlier_recovery_step() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        policy.observe(Some(sample(at, 400)), false, at);
        policy.probe(200.0, at);
        for i in 1..=5 {
            let now = at + Duration::from_secs(i);
            let mut next = sample(now, 400);
            next.flush_completed = 1;
            next.reclaimed_bytes = 100;
            policy.observe(Some(next), false, now);
        }
        assert!(policy.recovery_ready(at + Duration::from_secs(5)));
        policy.recovery_delay = Duration::from_secs(40);
        assert!(!policy.recovery_ready(at + Duration::from_secs(5)));
    }

    #[test]
    fn test_stable_private_only_partition_does_not_keep_shrinking() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=60 {
            let now = at + Duration::from_secs(i);
            policy.observe(Some(sample(now, 700)), false, now);
            assert!(policy.candidate(40.0, 40.0, true, true, now).is_none());
        }
    }

    #[test]
    fn test_flat_occupancy_limits_elastic_without_compounding_or_private_cut() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        let mut rate = 200.0;
        let mut settled = None;
        for i in 0..=60 {
            let now = at + Duration::from_secs(i);
            policy.observe(Some(sample(now, 700)), false, now);
            if let Some(next) = policy.candidate(rate, 40.0, true, true, now) {
                assert!(next >= 40.0);
                rate = next;
                policy.cut(now);
                assert!(policy.candidate(rate, 40.0, true, true, now).is_none());
            }
            assert!(!policy.guard.blocked(now));
            if i == 10 {
                settled = Some(rate);
            }
            if i > 10 {
                assert_eq!(Some(rate), settled);
            }
        }
        assert!(rate > 40.0 && rate < 200.0);
    }

    #[test]
    fn test_guarantees_require_growth_and_retired_elastic_before_shrinking() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=12 {
            let now = at + Duration::from_secs(i);
            policy.observe(Some(sample(now, 800 + i * 5)), false, now);
            assert!(policy.candidate(40.0, 40.0, true, false, now).is_none());
        }
        for i in 13..=18 {
            let now = at + Duration::from_secs(i);
            policy.observe(Some(sample(now, 800 + i * 5)), false, now);
            assert_eq!(
                policy.candidate(40.0, 40.0, true, true, now),
                (i == 18).then_some(32.0)
            );
        }
    }

    #[test]
    fn test_disabled_legacy_enforcement_retains_memory_rate_feedback() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=4 {
            let now = at + Duration::from_secs(i);
            policy.observe(
                Some(MemorySample {
                    enabled: false,
                    ..sample(now, 700)
                }),
                false,
                now,
            );
        }
        assert!(!policy.guard.enabled());
        assert!(
            policy
                .candidate(200.0, 40.0, true, true, at + Duration::from_secs(4))
                .is_some()
        );
    }

    #[test]
    fn test_short_soft_spike_does_not_rollback_probe() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        policy.observe(Some(sample(at, 590)), false, at);
        policy.probe(200.0, at);
        let at = at + Duration::from_secs(1);
        policy.observe(Some(sample(at, 610)), false, at);
        assert!(policy.candidate(220.0, 40.0, true, true, at).is_none());
        let after = at + Duration::from_secs(1);
        policy.observe(Some(sample(after, 400)), false, after);
        assert!(policy.candidate(220.0, 40.0, true, true, after).is_none());
        assert_eq!(policy.rollbacks, 0);
    }

    #[test]
    fn test_unvalidated_exploration_waits_for_memory_response() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        policy.observe(Some(sample(at, 300)), false, at);
        policy.probe(200.0, at);
        for i in 1..=19 {
            let now = at + Duration::from_secs(i);
            policy.observe(Some(sample(now, 300)), false, now);
            assert!(!policy.recovery_ready(now));
        }
        let now = at + Duration::from_secs(20);
        policy.observe(Some(sample(now, 300)), false, now);
        assert!(policy.recovery_ready(now));
    }
}
