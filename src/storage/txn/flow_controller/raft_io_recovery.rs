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

//! Recovery of a finite IO cap. This module never changes its contraction floor
//! or estimates capacity from WAL epochs. All rates are local prepared bytes/s.

use std::collections::VecDeque;

use lazy_static::lazy_static;
use prometheus::{IntCounterVec, register_int_counter_vec};
use rfengine::WalPressureSnapshot;

lazy_static! {
    static ref RECOVERY_DECISIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_recovery_decisions_total",
        "Recovery decisions on closed observation windows; never a tenant label.",
        &["reason"]
    )
    .unwrap();
}

use super::raft_io_batch_shadow::Load;

const WINDOW: usize = 10;
const REFERENCE_TTL: u64 = 300;
const WAL_TICKET_AGE: u64 = 10;
const FAST_STEP: f64 = 1.15;
const SMALL_STEP: f64 = 1.05;

#[derive(Clone, Copy, Default)]
pub(super) struct RecoveryLoad {
    /// Stable identities and offered-demand roles; never derived from grants.
    pub workload: u64,
    pub wal: Option<WalPressureSnapshot>,
    pub upstream_limited: bool,
    pub io_enabled: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum Health {
    Strict,
    /// Healthy latency/queues, but high worker utilization.
    Relaxed,
    Neutral,
    QueueAge,
    Pressure,
    #[default]
    Unknown,
}

#[derive(Clone, Copy, Default)]
struct Sample {
    health: Health,
    exercised: bool,
    nonbinding: bool,
    grant: f64,
}

#[derive(Clone, Copy)]
struct Reference {
    rate: f64,
    second: u64,
}

#[derive(Clone, Copy)]
struct Probe {
    from: f64,
    started: u64,
    fast: bool,
}

#[derive(Default)]
pub(super) struct Recovery {
    samples: VecDeque<Sample>,
    references: VecDeque<Reference>,
    reference_block: Vec<f64>,
    workload: Option<u64>,
    last_second: Option<u64>,
    last_reference: Option<u64>,
    probe: Option<Probe>,
    /// Cleared by a successful small probe, independent reference, or reset.
    small_after_rollback: bool,
    previous_wal: Option<WalPressureSnapshot>,
    high_margin_since: Option<u64>,
    low_margin_since: Option<u64>,
    progress: Option<(u32, u64)>,
    consumed_epoch: Option<u32>,
    queue_age_streak: u64,
    pub reason: &'static str,
    pub successes: u64,
    pub rollbacks: u64,
    pub last_step: f64,
}

impl Recovery {
    pub fn healthy_seconds(&self) -> u64 {
        self.samples
            .iter()
            .filter(|s| matches!(s.health, Health::Strict | Health::Relaxed))
            .count() as u64
    }

    pub fn observed(&self, second: u64) -> bool {
        self.last_second == Some(second)
    }

    pub fn record_decision(&self) {
        RECOVERY_DECISIONS.with_label_values(&[self.reason]).inc();
    }

    pub fn probe_from(&self) -> Option<f64> {
        self.probe.map(|p| p.from)
    }

    pub fn clear_window(&mut self) {
        self.samples.clear();
        self.reference_block.clear();
        self.last_second = None;
    }

    pub fn release(&mut self) {
        self.probe = None;
        self.clear_window();
    }

    pub fn begin_probe(&mut self, second: u64, from: f64, fast: bool) {
        assert!(self.probe.is_none(), "one unverified IO probe at a time");
        self.probe = Some(Probe {
            from,
            started: second,
            fast,
        });
        self.samples.clear();
        self.last_step = if fast { 0.15 } else { 0.05 };
    }

    pub fn rollback(&mut self) -> Option<f64> {
        let probe = self.probe.take()?;
        self.small_after_rollback = true;
        self.rollbacks += 1;
        self.clear_window();
        Some(probe.from)
    }

    /// Called at the observer cadence, including while persist is blocked.
    /// A missing source revokes eligibility; it is not evidence of a failure.
    pub fn observe_wal(&mut self, second: u64, wal: Option<WalPressureSnapshot>) -> bool {
        let Some(wal) = wal else {
            self.previous_wal = None;
            self.high_margin_since = None;
            self.low_margin_since = None;
            self.progress = None;
            return false;
        };
        let previous = self.previous_wal.replace(wal);
        let wait = previous.is_some_and(|p| p.wait_events != wal.wait_events);
        let regressed = previous.is_some_and(|p| {
            wal.current_epoch_id < p.current_epoch_id
                || wal.compacted_epoch_id < p.compacted_epoch_id
                || wal.epoch_rotate_len != p.epoch_rotate_len
        });
        if regressed {
            self.progress = None;
            self.consumed_epoch = None;
            self.high_margin_since = None;
            self.low_margin_since = None;
        } else if previous.is_some_and(|p| wal.compacted_epoch_id > p.compacted_epoch_id) {
            self.progress = Some((wal.compacted_epoch_id, second));
        }
        // An unverified step must not keep running after its WAL margin worsens.
        // Static epochs do not fail a probe: only a real loss of reusable slots
        // does, rather than one sample with no compaction advance.
        let probe_lost_margin = self.probe.is_some()
            && previous.is_some_and(|p| wal.reuse_headroom() < p.reuse_headroom());
        if wait || wal.reuse_headroom() <= 1 || probe_lost_margin {
            self.clear_window();
            self.high_margin_since = None;
            self.low_margin_since = None;
            self.progress = None;
            return true;
        }
        if wal.reuse_headroom() >= 3 {
            self.high_margin_since.get_or_insert(second);
        } else {
            self.high_margin_since = None;
        }
        self.low_margin_since.get_or_insert(second);
        false
    }

    fn normal_wal(&self, second: u64) -> bool {
        self.high_margin_since
            .is_some_and(|s| second.saturating_sub(s) >= 5)
    }

    fn wal_ticket(&self, second: u64) -> Option<u32> {
        if self
            .low_margin_since
            .is_none_or(|s| second.saturating_sub(s) < 10)
        {
            return None;
        }
        self.progress
            .filter(|&(epoch, at)| {
                second.saturating_sub(at) <= WAL_TICKET_AGE
                    && self.consumed_epoch.is_none_or(|used| epoch > used)
            })
            .map(|(epoch, _)| epoch)
    }

    pub fn reference(&self, second: u64) -> Option<(f64, u64)> {
        self.references
            .iter()
            .filter(|r| second.saturating_sub(r.second) < REFERENCE_TTL)
            .max_by(|a, b| a.rate.total_cmp(&b.rate))
            .map(|r| (r.rate, second.saturating_sub(r.second)))
    }

    fn qualified(&self, strict: bool) -> bool {
        self.samples.len() == WINDOW
            && if strict {
                self.samples.iter().all(|s| s.health == Health::Strict)
            } else {
                self.samples
                    .iter()
                    .filter(|s| matches!(s.health, Health::Strict | Health::Relaxed))
                    .count()
                    >= 8
                    && self
                        .samples
                        .iter()
                        .rev()
                        .take(2)
                        .all(|s| matches!(s.health, Health::Strict | Health::Relaxed))
            }
    }

    /// Returns a proposed rate. Demand/grant validation uses a fresh ten-second
    /// window under that rate; an unverified probe is never overwritten.
    pub fn observe(
        &mut self,
        second: u64,
        cap: f64,
        load: &Load,
        health: Health,
        next_change: u64,
    ) -> Option<f64> {
        if self.workload != Some(load.recovery.workload) {
            self.workload = Some(load.recovery.workload);
            self.references.clear();
            self.last_reference = None;
            self.clear_window();
        }
        if self.last_second.is_some_and(|s| s + 1 != second) {
            self.clear_window();
        }
        self.last_second = Some(second);
        if health == Health::QueueAge {
            self.queue_age_streak += 1;
            RECOVERY_DECISIONS
                .with_label_values(&[if self.queue_age_streak == 1 {
                    "queue_age_run_start"
                } else {
                    "queue_age_run_continued"
                }])
                .inc();
        } else {
            self.queue_age_streak = 0;
        }
        while self
            .references
            .front()
            .is_some_and(|r| second.saturating_sub(r.second) >= REFERENCE_TTL)
        {
            self.references.pop_front();
        }
        let memory_binding = load.safety_rate.is_finite()
            && (load.safety_rate <= cap || load.grant >= load.safety_rate);
        let other_limit = memory_binding || load.recovery.upstream_limited;
        if other_limit || matches!(health, Health::Pressure | Health::Unknown) {
            self.samples.clear();
            self.reference_block.clear();
            self.reason = if other_limit {
                "other_limiter"
            } else {
                "io_evidence"
            };
            return None;
        }
        let nonbinding = !load.queued
            && (!load.recovery.io_enabled
                || cap.is_infinite()
                || (load.demand < cap * 0.9 && load.grant < cap * 0.9));
        let sample = Sample {
            health,
            exercised: load.recovery.io_enabled
                && cap.is_finite()
                && (load.queued || load.demand >= cap)
                && load.grant >= cap * 0.9,
            nonbinding,
            grant: load.grant,
        };
        if self.samples.len() == WINDOW {
            self.samples.pop_front();
        }
        self.samples.push_back(sample);
        // Non-overlapping blocks keep the history bounded to at most 30 entries.
        if sample.nonbinding
            && load.safety_rate.is_infinite()
            && health == Health::Strict
            && self.normal_wal(second)
            && self.probe.is_none()
        {
            self.reference_block.push(sample.grant);
            if self.reference_block.len() == WINDOW {
                self.reference_block.sort_unstable_by(f64::total_cmp);
                let rate = (self.reference_block[4] + self.reference_block[5]) / 2.0;
                self.references.push_back(Reference { rate, second });
                self.last_reference = Some(second);
                self.reference_block.clear();
                // A new independent reference ends the old recovery episode.
                self.small_after_rollback = false;
            }
        } else {
            self.reference_block.clear();
        }
        if !cap.is_finite() {
            self.reason = "unlimited";
            return None;
        }
        if !self.qualified(false) {
            self.reason = "health_window";
            return None;
        }
        if let Some(probe) = self.probe {
            if !self.qualified(probe.fast) || !self.samples.iter().all(|s| s.exercised) {
                self.reason = "probe_unverified";
                return None;
            }
            self.probe = None;
            self.successes += 1;
            if !probe.fast {
                self.small_after_rollback = false;
            }
        }
        if !self.samples.iter().all(|s| s.exercised) {
            self.reason = "insufficient_demand_or_grant";
            return None;
        }
        if second < next_change {
            self.reason = "cooldown";
            return None;
        }
        let normal_wal = load.recovery_allowed && self.normal_wal(second);
        let ticket = self.wal_ticket(second);
        if !normal_wal && ticket.is_none() {
            self.reason = "wal_eligibility";
            return None;
        }
        let reference = self.reference(second);
        let fast = !self.small_after_rollback
            && normal_wal
            && self.qualified(true)
            && reference.is_some_and(|(rate, _)| cap < 0.8 * rate);
        let mut next = cap * if fast { FAST_STEP } else { SMALL_STEP };
        if let Some((rate, _)) = reference.filter(|(rate, _)| cap < *rate) {
            next = next.min(rate);
        }
        next = next.min(load.safety_rate);
        if next <= cap {
            self.reason = "other_limiter";
            return None;
        }
        if !normal_wal {
            self.consumed_epoch = ticket;
        }
        self.reason = if fast {
            "fast_probe"
        } else if reference.is_none() {
            if self.last_reference.is_some() {
                "healthy_reference_expired"
            } else {
                "no_healthy_reference"
            }
        } else {
            "small_probe"
        };
        self.begin_probe(second, cap, fast);
        Some(next)
    }

    pub fn metrics(&self, second: u64, cap: f64) -> [(&'static str, f64); 11] {
        let reference = self.reference(second);
        [
            ("healthy_rate_bytes_per_sec", reference.map_or(0.0, |r| r.0)),
            (
                "reference_supports_fast_probe",
                f64::from(reference.is_some_and(|r| cap < r.0 * 0.8)),
            ),
            ("recovery_queue_age_streak", self.queue_age_streak as f64),
            ("recovery_rollbacks", self.rollbacks as f64),
            (
                "healthy_rate_age_seconds",
                reference.map_or(0.0, |r| r.1 as f64),
            ),
            ("probe_unverified", f64::from(self.probe.is_some())),
            (
                "probe_age_seconds",
                self.probe
                    .map_or(0.0, |p| second.saturating_sub(p.started) as f64),
            ),
            ("probe_from_bytes_per_sec", self.probe_from().unwrap_or(cap)),
            ("probe_step_ratio", self.last_step),
            (
                "recovery_small_after_rollback",
                f64::from(self.small_after_rollback),
            ),
            ("recovery_successes", self.successes as f64),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn load(grant: f64, demand: f64) -> Load {
        Load {
            active: 2,
            grant,
            demand,
            dominant: None,
            multi: None,
            queued: false,
            bypass_budget: 1.0,
            safety_rate: f64::INFINITY,
            recovery_allowed: true,
            min_rate: 1.0,
            recovery: RecoveryLoad {
                workload: 1,
                wal: Some(wal(2, 1)),
                upstream_limited: false,
                io_enabled: true,
            },
        }
    }

    fn wal(current: u32, compacted: u32) -> WalPressureSnapshot {
        WalPressureSnapshot {
            current_epoch_id: current,
            compacted_epoch_id: compacted,
            epoch_rotate_len: 4,
            wait_events: 0,
        }
    }

    fn step(r: &mut Recovery, t: u64, cap: f64, load: &Load, health: Health) -> Option<f64> {
        r.observe_wal(t, load.recovery.wal);
        r.observe(t, cap, load, health, 0)
    }

    fn with_reference() -> Recovery {
        let mut r = Recovery::default();
        for t in 0..20 {
            assert!(step(&mut r, t, f64::INFINITY, &load(50.0, 50.0), Health::Strict).is_none());
        }
        assert_eq!(r.reference(19).unwrap().0, 50.0);
        r
    }

    #[test]
    fn capped_and_low_demand_do_not_replace_or_refresh_high_reference() {
        let mut r = with_reference();
        let high = r.reference(19).unwrap();
        for t in 20..40 {
            step(&mut r, t, 10.0, &load(10.0, 50.0), Health::Strict);
        }
        assert_eq!(r.reference(39), Some((50.0, high.1 + 20)));
        r.release();
        for t in 40..60 {
            step(&mut r, t, f64::INFINITY, &load(8.0, 8.0), Health::Strict);
        }
        assert_eq!(r.reference(59), Some((50.0, high.1 + 40)));
    }

    #[test]
    fn reference_expires_during_binding_and_falls_back_to_small_probe() {
        let mut r = with_reference();
        for t in 400..409 {
            assert!(step(&mut r, t, 10.0, &load(10.0, 50.0), Health::Strict).is_none());
        }
        assert_eq!(
            step(&mut r, 409, 10.0, &load(10.0, 50.0), Health::Strict),
            Some(10.5)
        );
        assert_eq!(r.reason, "healthy_reference_expired");
        assert!(r.reference(409).is_none());
    }

    #[test]
    fn fast_probe_requires_strict_window_relaxed_and_neutral_only_get_small_probe() {
        for relaxed in [false, true] {
            let mut r = with_reference();
            let mut next = None;
            for t in 20..30 {
                let health = if t == 22 || t == 25 {
                    if relaxed {
                        Health::Relaxed
                    } else {
                        Health::Neutral
                    }
                } else {
                    Health::Strict
                };
                next = step(&mut r, t, 10.0, &load(10.0, 50.0), health);
            }
            assert_eq!(next, Some(10.5));
        }
        let mut r = with_reference();
        for t in 20..29 {
            step(&mut r, t, 10.0, &load(10.0, 50.0), Health::Strict);
        }
        assert_eq!(
            step(&mut r, 29, 10.0, &load(10.0, 50.0), Health::Strict),
            Some(11.5)
        );
    }

    #[test]
    fn unverified_probe_cannot_be_overwritten_by_quiet_low_demand_or_low_grant() {
        let mut r = with_reference();
        for t in 20..30 {
            step(&mut r, t, 10.0, &load(10.0, 50.0), Health::Strict);
        }
        for t in 30..50 {
            assert!(step(&mut r, t, 11.5, &load(10.0, 10.0), Health::Strict).is_none());
        }
        for t in 50..70 {
            assert!(step(&mut r, t, 11.5, &load(5.0, 50.0), Health::Strict).is_none());
        }
        assert_eq!(r.probe_from(), Some(10.0));
        assert_eq!(r.probe.unwrap().started, 29);
        assert_eq!(r.successes, 0);
        for t in 70..79 {
            assert!(step(&mut r, t, 11.5, &load(11.5, 50.0), Health::Strict).is_none());
        }
        assert!(step(&mut r, 79, 11.5, &load(11.5, 50.0), Health::Strict).is_some());
        assert_eq!(r.successes, 1);
        assert_eq!(r.probe_from(), Some(11.5));
    }

    #[test]
    fn memory_and_region_wait_suspend_validation_without_failing_probe() {
        for region in [false, true] {
            let mut r = with_reference();
            r.begin_probe(20, 10.0, true);
            let mut l = load(5.0, 50.0);
            if region {
                l.recovery.upstream_limited = true;
            } else {
                l.safety_rate = 5.0;
            }
            for t in 21..50 {
                assert!(step(&mut r, t, 11.5, &l, Health::Strict).is_none());
            }
            assert_eq!(r.probe_from(), Some(10.0));
            assert_eq!(r.successes, 0);
            assert_eq!(r.rollbacks, 0);
            assert_eq!(r.reason, "other_limiter");
        }
    }

    #[test]
    fn nonbinding_memory_budget_allows_validation_without_teaching_a_reference() {
        let mut r = with_reference();
        r.begin_probe(20, 10.0, false);
        let mut l = load(10.5, 50.0);
        l.safety_rate = 100.0;
        for t in 21..31 {
            step(&mut r, t, 10.5, &l, Health::Strict);
        }
        assert_eq!(r.successes, 1);
        assert_eq!(r.reference(30).unwrap().0, 50.0);
        assert_eq!(r.reference(30).unwrap().1, 16);
    }

    #[test]
    fn probe_losing_wal_margin_rolls_back_before_guard_or_headroom_one() {
        let mut r = with_reference();
        r.begin_probe(20, 10.0, true);
        assert!(!r.observe_wal(21, Some(wal(2, 1))));
        assert!(r.observe_wal(22, Some(wal(3, 1))));
        assert_eq!(r.rollback(), Some(10.0));
        assert_eq!(r.successes, 0);
        // With no unverified step, margin two is not itself a rate cut.
        assert!(!r.observe_wal(23, Some(wal(3, 1))));
    }

    #[test]
    fn rollback_needs_successful_small_probe_before_fast_step_returns() {
        let mut r = with_reference();
        r.begin_probe(20, 10.0, true);
        assert_eq!(r.rollback(), Some(10.0));
        let mut next = None;
        for t in 40..50 {
            next = step(&mut r, t, 10.0, &load(10.0, 50.0), Health::Strict);
        }
        assert_eq!(next, Some(10.5));
        assert!(r.small_after_rollback);
        for t in 50..60 {
            next = step(&mut r, t, 10.5, &load(10.5, 50.0), Health::Strict);
        }
        assert_eq!(next, Some(10.5 * 1.15));
        assert_eq!(r.successes, 1);
        assert!(!r.small_after_rollback);
    }

    #[test]
    fn wal_low_margin_ticket_is_recent_single_use_and_not_reset_by_high_margin() {
        let mut r = Recovery::default();
        for t in 0..10 {
            r.observe_wal(t, Some(wal(4, 2)));
        }
        assert!(r.wal_ticket(10).is_none());
        r.observe_wal(10, Some(wal(5, 3)));
        assert_eq!(r.wal_ticket(10), Some(3));
        r.consumed_epoch = Some(3);
        assert!(r.wal_ticket(11).is_none());
        r.observe_wal(11, Some(wal(4, 3))); // Decreasing E is a generation discontinuity.
        assert!(r.wal_ticket(12).is_none());
        let mut r = Recovery::default();
        for t in 0..10 {
            r.observe_wal(t, Some(wal(4, 2)));
        }
        r.observe_wal(10, Some(wal(5, 3)));
        r.consumed_epoch = Some(3);
        for t in 11..17 {
            r.observe_wal(t, Some(wal(5, 4)));
        }
        assert!(r.normal_wal(16));
        r.consumed_epoch = Some(4);
        r.observe_wal(17, Some(wal(6, 4)));
        assert!(r.wal_ticket(17).is_none());
        r.observe_wal(18, Some(wal(7, 5)));
        assert_eq!(r.wal_ticket(18), Some(5));
        assert!(r.wal_ticket(29).is_none());
    }

    #[test]
    fn static_epochs_are_not_failure_but_new_wait_or_low_headroom_is() {
        let mut r = Recovery::default();
        assert!(!r.observe_wal(0, Some(wal(4, 2))));
        assert!(!r.observe_wal(30, Some(wal(4, 2))));
        assert!(r.observe_wal(31, Some(wal(5, 2))));
        let mut w = wal(5, 4);
        w.wait_events = 1;
        assert!(r.observe_wal(32, Some(w)));
    }

    #[test]
    fn role_change_discards_reference_and_idle_release_clears_probe() {
        let mut r = with_reference();
        r.begin_probe(20, 10.0, true);
        let mut l = load(10.0, 50.0);
        l.recovery.workload = 2;
        step(&mut r, 21, 11.5, &l, Health::Strict);
        assert!(r.reference(21).is_none());
        assert_eq!(r.probe_from(), Some(10.0));
        r.release();
        assert!(r.probe_from().is_none());
    }

    #[test]
    fn normal_cooldown_overlaps_health_window_and_fast_recovery_takes_fifteen_steps() {
        let mut r = with_reference();
        let mut cap = 10.0;
        let mut changes = Vec::new();
        let mut cooldown = 0;
        for t in 20..170 {
            let l = load(cap, 100.0);
            r.observe_wal(t, l.recovery.wal);
            if let Some(next) = r.observe(t, cap, &l, Health::Strict, cooldown) {
                cap = next;
                cooldown = t + 5;
                changes.push(t);
            }
        }
        assert_eq!(cap, 50.0);
        assert_eq!(changes.len(), 15);
        assert!(changes.windows(2).all(|w| w[1] - w[0] == 10));
    }
}
