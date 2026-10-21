// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store memory contributes candidates to the one admission rate. The separate
//! limiter guard can close grants regardless of rate or tenant credit.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use kvengine::limiter::store_guard::{MemorySample, StoreMemoryGuard};

const CONFIRM: Duration = Duration::from_secs(3);
const CUT_INTERVAL: Duration = Duration::from_secs(5);
const RECOVER_INTERVAL: Duration = Duration::from_secs(20);
const MAX_RECOVERY_DELAY: Duration = Duration::from_secs(80);

/// Memory candidates and validation history for the one Store rate. Only the
/// enclosing arbiter applies candidates; the guard never owns a token bucket.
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
    grants: f64,
    grant_start: Instant,
    windows: VecDeque<(Duration, f64)>,
    last_sample: Option<Instant>,
    pressured_since: Option<Instant>,
    guarantee_pressure_since: Option<Instant>,
    healthy_since: Option<Instant>,
    last_cut: Option<Instant>,
    last_probe: Option<(Instant, f64)>,
    pending_rollback: Option<f64>,
    emergency_cut: bool,
}

impl MemoryPolicy {
    /// Fast memory feedback remains available when only Store enforcement is
    /// disabled for controlled experiments.
    pub fn active(&self) -> bool {
        self.guard.configured()
    }
    /// Start without memory or capacity evidence.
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
            grants: 0.0,
            grant_start: now,
            windows: VecDeque::new(),
            last_sample: None,
            pressured_since: None,
            guarantee_pressure_since: None,
            healthy_since: None,
            last_cut: None,
            last_probe: None,
            pending_rollback: None,
            emergency_cut: false,
        }
    }

    /// Count actual grants, independently of eventual SQL completion.
    pub fn admitted(&mut self, cost: u64) {
        self.grants += cost as f64;
    }

    /// Discard mixed-mode grant windows while retaining safety and real debt.
    pub fn mode_changed(&mut self, now: Instant) {
        self.grants = 0.0;
        self.grant_start = now;
        self.windows.clear();
        self.grant_rate = None;
        self.healthy_since = None;
        self.guarantee_pressure_since = None;
        // Changing modes cannot forgive a failed probe or reopen the guard.
    }

    /// Consume each memory epoch once and validate or interrupt recovery.
    pub fn observe(&mut self, sample: Option<MemorySample>, process: bool, now: Instant) {
        let entries = self.guard.entries;
        self.guard.observe(sample, process, now);
        if self.guard.entries != entries {
            self.emergency_cut = true;
            self.regulated = true;
        }
        let Some(s) = self.guard.sample else {
            return;
        };
        if self.last_sample == Some(s.at) {
            return;
        }
        self.last_sample = Some(s.at);
        self.samples = self.samples.saturating_add(1);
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
            self.guarantee_risk = false;
            self.guarantee_pressure_since = None;
            return;
        }
        let pressured = self.guard.projected(now) >= s.soft as f64;
        // A nearly flat plateau above soft is not evidence that guarantees
        // overload flush. Add the longest recovery window to the guard's
        // projection, leaving time for proportional guarantee cuts.
        let guard_watermark = s.hard - (s.hard - s.soft) / 4;
        self.guarantee_risk = self.guard.growth > 0.0
            && self.guard.projected(now) + self.guard.growth * MAX_RECOVERY_DELAY.as_secs_f64()
                >= guard_watermark as f64;
        if !self.guarantee_risk {
            self.guarantee_pressure_since = None;
        }
        if pressured {
            self.pressured_since.get_or_insert(now);
            self.healthy_since = None;
            if let Some((_, before)) = self.last_probe.take() {
                self.pending_rollback = Some(before);
                self.recovery_delay = (self.recovery_delay * 2).min(MAX_RECOVERY_DELAY);
            }
        } else {
            self.pressured_since = None;
            self.guarantee_pressure_since = None;
            if self.guard.fresh(now) && !self.guard.paused && !process {
                self.healthy_since.get_or_insert(now);
            } else {
                self.healthy_since = None;
            }
        }
    }

    /// Low-water eligibility for collecting fast exploration evidence. A
    /// regulated Store may collect IO evidence while its independent 20–80s
    /// memory gate settles; every upward action still checks recovery_ready.
    /// This does not estimate unobserved follower/in-flight memory.
    pub fn exploration_safe(&self, now: Instant) -> bool {
        self.active()
            && !self.guard.blocked(now)
            && self.guard.fresh(now)
            && self.guard.sample.is_some_and(|sample| {
                let low = sample.soft.saturating_sub((sample.hard - sample.soft) / 4);
                self.guard.projected(now) < low as f64
            })
    }

    /// No refillable memory budget: this returns only a candidate for R.
    pub fn candidate(
        &mut self,
        rate: f64,
        nominal: f64,
        demand: bool,
        now: Instant,
    ) -> Option<f64> {
        if !self.active() {
            return None;
        }
        if let Some(before) = self.pending_rollback.take() {
            self.rollbacks += 1;
            return Some(rate.min(before));
        }
        if self.emergency_cut {
            self.emergency_cut = false;
            // Reopen at a conservative value, never at accumulated old credit.
            return Some(0.5 * rate.min(self.grant_rate.filter(|r| *r > 0.0).unwrap_or(rate)));
        }
        if !demand {
            self.guarantee_pressure_since = None;
            return None;
        }
        if self.guard.blocked(now) || !self.guard.fresh(now) {
            return None;
        }
        let only = rate <= nominal;
        if only && self.guarantee_risk {
            self.guarantee_pressure_since.get_or_insert(now);
        } else {
            self.guarantee_pressure_since = None;
        }
        let since = self.pressured_since?;
        if now.saturating_duration_since(since) < CONFIRM
            || self
                .last_cut
                .is_some_and(|at| now.saturating_duration_since(at) < CUT_INTERVAL)
        {
            return None;
        }
        let guarantee_confirmed = only
            && self.guarantee_risk
            && self
                .guarantee_pressure_since
                .is_some_and(|at| now.saturating_duration_since(at) >= CUT_INTERVAL * 2);
        if only {
            // Actual grants exclude unused private guarantees. Anchoring a
            // guarantee cut to that sum would repeatedly halve R even when
            // memory has stopped growing. Shrink the allocation itself once,
            // then require a new confirmation window.
            return guarantee_confirmed.then_some(0.8 * rate);
        }
        let effective = self
            .grant_rate
            .filter(|r| *r > 0.0)
            .map_or(rate, |r| rate.min(r));
        Some((0.8 * effective).max(nominal))
    }

    /// Record a memory candidate accepted by the shared action arbiter.
    pub fn cut(&mut self, now: Instant) {
        self.regulated = true;
        self.cuts += 1;
        self.last_cut = Some(now);
        self.healthy_since = None;
        self.guarantee_pressure_since = None;
    }

    /// Memory-only upward gate; callers still check IO, apply, old work and
    /// executable demand. Positive low-water oscillations are projected.
    pub fn recovery_ready(&self, now: Instant) -> bool {
        !self.active()
            || (!self.guard.blocked(now)
                && self.guard.fresh(now)
                && self.guard.projected(now) < self.guard.sample.unwrap().soft as f64
                && (!self.regulated
                    || (self.healthy_since.is_some_and(|at| {
                        now.saturating_duration_since(at) >= self.recovery_delay
                    }) && self.last_probe.is_none_or(|(at, _)| {
                        now.saturating_duration_since(at) >= self.recovery_delay
                    }))))
    }

    /// Track one accepted increase for bounded rollback and recovery backoff.
    pub fn probe(&mut self, before: f64, now: Instant) {
        if !self.regulated {
            return;
        }
        if self.last_probe.is_some() {
            self.recovery_delay = RECOVER_INTERVAL;
        }
        self.last_probe = Some((now, before));
        self.healthy_since = None;
        self.probes += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_soft_cut_anchors_to_grants_and_preserves_equal_guarantee() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=5 {
            let now = at + Duration::from_secs(i);
            policy.admitted(90);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 610,
                    soft: 600,
                    hard: 1000,
                    enabled: true,
                }),
                false,
                now,
            );
        }
        let now = at + Duration::from_secs(5);
        let next = policy.candidate(200.0, 40.0, true, now).unwrap();
        assert!((next - 72.0).abs() < 1e-6);
        assert_eq!(policy.candidate(40.0, 40.0, true, now), None);
    }

    #[test]
    fn test_mode_switch_preserves_emergency_protection() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        policy.observe(
            Some(MemorySample {
                at,
                bytes: 1000,
                soft: 600,
                hard: 1000,
                enabled: true,
            }),
            false,
            at,
        );
        policy.mode_changed(at);
        assert!(policy.guard.blocked(at));
        assert!(!policy.recovery_ready(at));
    }

    #[test]
    fn test_guarantee_cut_is_proportional_and_requires_renewed_growth_confirmation() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=15 {
            let now = at + Duration::from_secs(i);
            // Half the private capacity is unused; it is not a new R anchor.
            policy.admitted(20);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 650 + 4 * i,
                    soft: 600,
                    hard: 1000,
                    enabled: true,
                }),
                false,
                now,
            );
            if i == 5 {
                assert_eq!(policy.candidate(40.0, 40.0, true, now), None);
            }
        }
        assert_eq!(
            policy.candidate(40.0, 40.0, true, at + Duration::from_secs(15)),
            Some(32.0)
        );
        policy.cut(at + Duration::from_secs(15));
        for i in 16..=26 {
            let now = at + Duration::from_secs(i);
            policy.admitted(16);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 650 + 4 * i,
                    soft: 600,
                    hard: 1000,
                    enabled: true,
                }),
                false,
                now,
            );
            assert_eq!(
                policy.candidate(32.0, 40.0, true, now),
                (i == 26).then_some(25.6)
            );
        }
    }

    #[test]
    fn test_small_growth_above_soft_does_not_collapse_private_guarantees() {
        let at = Instant::now();
        let mib = 1024 * 1024;
        // Also cover a plateau beyond the old midpoint trigger, but with ample
        // headroom and negligible net growth rather than a flush overload.
        for baseline_mib in [610, 810] {
            let mut policy = MemoryPolicy::new(at);
            for i in 0..=300 {
                let now = at + Duration::from_secs(i);
                policy.admitted(20 * mib);
                policy.observe(
                    Some(MemorySample {
                        at: now,
                        bytes: baseline_mib * mib + i * 32 * 1024,
                        soft: 600 * mib,
                        hard: 1000 * mib,
                        enabled: true,
                    }),
                    false,
                    now,
                );
                assert!(!policy.guarantee_risk);
                assert!(!policy.guard.blocked(now));
                assert_eq!(
                    policy.candidate((40 * mib) as f64, (40 * mib) as f64, true, now),
                    None
                );
            }
        }
    }

    #[test]
    fn test_stable_soft_occupancy_does_not_keep_shrinking_guarantees() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=30 {
            let now = at + Duration::from_secs(i);
            policy.admitted(40);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 700,
                    soft: 600,
                    hard: 1000,
                    enabled: true,
                }),
                false,
                now,
            );
            if let Some(candidate) = policy.candidate(40.0, 40.0, true, now) {
                assert_eq!(candidate, 40.0);
            }
        }
    }

    #[test]
    fn test_disabled_store_guard_retains_fast_admission_memory_feedback() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        for i in 0..=5 {
            let now = at + Duration::from_secs(i);
            policy.admitted(90);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 610,
                    soft: 600,
                    hard: 1000,
                    enabled: false,
                }),
                false,
                now,
            );
        }
        assert!(policy.active());
        assert!(!policy.guard.enabled());
        assert_eq!(
            policy.candidate(200.0, 40.0, true, at + Duration::from_secs(5)),
            Some(72.0)
        );
    }

    #[test]
    fn test_recovery_probe_rolls_back_and_waits_for_backoff() {
        let at = Instant::now();
        let mut policy = MemoryPolicy::new(at);
        policy.cut(at);
        for i in 0..=21 {
            let now = at + Duration::from_secs(i);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 400,
                    soft: 600,
                    hard: 2000,
                    enabled: true,
                }),
                false,
                now,
            );
        }
        assert!(policy.recovery_ready(at + Duration::from_secs(21)));
        policy.probe(100.0, at + Duration::from_secs(21));
        let failed = at + Duration::from_secs(22);
        policy.observe(
            Some(MemorySample {
                at: failed,
                bytes: 610,
                soft: 600,
                hard: 2000,
                enabled: true,
            }),
            false,
            failed,
        );
        assert_eq!(policy.candidate(105.0, 40.0, true, failed), Some(100.0));
        assert_eq!(policy.recovery_delay, Duration::from_secs(40));
        for i in 23..=62 {
            let now = at + Duration::from_secs(i);
            policy.observe(
                Some(MemorySample {
                    at: now,
                    bytes: 400,
                    soft: 600,
                    hard: 2000,
                    enabled: true,
                }),
                false,
                now,
            );
        }
        assert!(!policy.recovery_ready(at + Duration::from_secs(62)));
        let last = at + Duration::from_secs(63);
        policy.observe(
            Some(MemorySample {
                at: last,
                bytes: 400,
                soft: 600,
                hard: 2000,
                enabled: true,
            }),
            false,
            last,
        );
        assert!(policy.recovery_ready(last));
    }
}
