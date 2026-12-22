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

//! Store-local Raft IO pressure evidence and candidate write limits.
//!
//! Baseline learning uses healthy ordinary batches regardless of physical batch
//! size. If one healthy second has too few completed batches, adjacent healthy
//! seconds are merged (up to `MAX_SPARSE_WINDOWS`) and the merged histogram is
//! sampled once; unqualified windows are never forced into the baseline.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use lazy_static::lazy_static;
use prometheus::{
    GaugeVec, IntCounter, IntCounterVec, register_gauge_vec, register_int_counter,
    register_int_counter_vec,
};
use rfengine::{RaftIoBatchObserver, RaftIoBatchWindow, RaftIoInFlightBatch};

use super::raft_io_recovery::{Health, Recovery, RecoveryLoad};
use crate::storage::config::TENANT_RAFT_IO_DEFAULT_MIN_ANCHOR_RATE_RATIO;

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const MAX_POLL_GAP: Duration = Duration::from_millis(400);
const WARMUP_SECONDS: u64 = 5;
const MIN_BATCHES: u64 = 64;
const BASELINE_WINDOWS: usize = 30;
const HIGH_JITTER_MULTIPLIER: f64 = 1.5;
const MAX_SPARSE_WINDOWS: u64 = 5;
const BUSY_FRACTION: f64 = 0.9;
const QUEUE_AGE_MULTIPLIER: u32 = 4;
const MODERATE_BUSY_FRACTION: f64 = 0.95;
const MODERATE_WINDOWS: usize = 5;
const MODERATE_REQUIRED: usize = 4;
const BAD_WINDOWS: u64 = 3;
const INITIAL_GRANT_SECONDS: u64 = 5;
const HEALTHY_SECONDS: u64 = 10;
const IDLE_RELEASE_RATIO: f64 = 0.5;
// Matches the offered-demand threshold used by normal admission classification.
const REARM_RATE_RATIO: f64 = 0.9;
const CUT_INTERVAL: u64 = 5;
const ROLLBACK_DELAY: u64 = 20;
const CUT_FACTOR: f64 = 0.9;
const SEVERE_CUT_FACTOR: f64 = 0.8;

lazy_static! {
    static ref STATE: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_state",
        "Store-local batch evidence and candidate rate in native units.",
        &["field"]
    )
    .unwrap();
    static ref DECISIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_decisions_total",
        "Decisions for successive closed Store-local observation windows.",
        &["decision"]
    )
    .unwrap();
    static ref PRESSURE_DECISIONS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_pressure_decisions_total",
        "Overloaded evaluation windows by pressure source and resulting decision. \
         A merged window counts once.",
        &["source", "decision"]
    )
    .unwrap();
    static ref BASELINE_WINDOW_TOTAL: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_baseline_windows_total",
        "Closed windows evaluated while the Store baseline is not ready, by rule set. \
         The same window is counted once for the old and once for the new rule set.",
        &["rule"]
    )
    .unwrap();
    static ref BASELINE_QUALIFIED: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_baseline_qualified_windows_total",
        "Closed source windows that passed the health gates while the Store baseline is not ready, by rule set. This is not the number of accepted learning samples.",
        &["rule"]
    )
    .unwrap();
    static ref BASELINE_SAMPLES: IntCounter = register_int_counter!(
        "tikv_tenant_store_limiter_raft_io_shadow_baseline_samples_total",
        "Accepted learning samples for the effective rule. A merged block counts once."
    )
    .unwrap();
    static ref BASELINE_BLOCK_DISCARDS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_baseline_block_discard_total",
        "Merged learning blocks discarded by the effective rule, by reason.",
        &["reason"]
    )
    .unwrap();
    static ref BASELINE_REJECTS: IntCounterVec = register_int_counter_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_baseline_reject_total",
        "Gate hits of closed windows evaluated while the baseline is not ready. \
         A window may hit several gates. The old rule set also counts gates that the new \
         rule set removed, so old and new counters must not be added together. Block-level \
         discard of a merged learning block is counted separately.",
        &["rule", "reason"]
    )
    .unwrap();
}

/// Gate labels shared by both rule sets. `active`, `special`, `small_count` and
/// `small_ratio` are old-rule gates that the current learning rules no longer
/// enforce; they remain as diagnostics for the old rule set.
const BASELINE_REASONS: [&str; 10] = [
    "warmup",
    "memory",
    "wal_or_epoch",
    "learning_blocked",
    "active",
    "small_count",
    "small_ratio",
    "special",
    "backlog",
    "busy",
];

const REMOVED_BASELINE_REASONS: [&str; 4] = ["active", "special", "small_count", "small_ratio"];

#[derive(Clone, Copy)]
pub(super) struct Load {
    pub active: usize,
    pub grant: f64,
    /// Offered prepared bytes per second, measured before admission.
    pub demand: f64,
    /// Dominant tenant during local competition.
    pub dominant: Option<DominantWriter>,
    /// A bounded group of heavy local writers with lighter traffic alongside
    /// it.
    pub multi: Option<MultiAttribution>,
    /// Whether local prepared writes are still waiting for admission.
    pub queued: bool,
    pub bypass_budget: f64,
    /// The independent memory ceiling before applying the IO cap.
    pub safety_rate: f64,
    /// Whether WAL reuse margin permits a performance-cap increase.
    pub recovery_allowed: bool,
    pub recovery: RecoveryLoad,
    pub min_rate: f64,
}

/// A keyspace whose share of recent grants qualifies it as the dominant writer.
#[derive(Clone, Copy)]
pub(super) struct DominantWriter {
    /// Keyspace with the largest qualifying share of grants.
    pub keyspace: u32,
    /// Whether it is still receiving grants in the short window.
    pub granted_recently: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Cohort {
    Pair([u32; 2]),
    Triple([u32; 3]),
}

impl Cohort {
    fn size(self) -> u8 {
        match self {
            Self::Pair(_) => 2,
            Self::Triple(_) => 3,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct MultiAttribution {
    pub cohort: Cohort,
    pub grant_share: f64,
    pub grants_qualified: bool,
    pub bypass_budget: f64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Competition {
    #[default]
    None,
    Single(u32),
    Multi(Cohort),
}

impl Competition {
    fn replaces_single(self, previous: Self) -> bool {
        matches!((self, previous), (Self::Single(next), Self::Single(old)) if next != old)
    }

    fn cohort(self) -> Option<Cohort> {
        match self {
            Self::Multi(cohort) => Some(cohort),
            _ => None,
        }
    }

    fn bypass_budget(self, load: &Load) -> f64 {
        match load.multi {
            Some(multi) if self.cohort() == Some(multi.cohort) => multi.bypass_budget,
            _ => load.bypass_budget,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Safety {
    pub memory: bool,
    /// WAL reuse congestion excludes unhealthy baseline samples.
    /// Guard and rotation stalls are a poor sample of the healthy path.
    pub wal: bool,
    pub wal_epoch: Option<u32>,
    pub wal_snapshot: Option<rfengine::WalPressureSnapshot>,
    pub learning_blocked: bool,
}

#[derive(Default)]
struct WindowContext {
    invalid: bool,
    memory: bool,
    wal: bool,
    learning_blocked: bool,
    oldest: Option<(u64, Duration)>,
}

impl WindowContext {
    fn observe(
        &mut self,
        safety: Option<Safety>,
        previous: Option<Safety>,
        inflight: Option<&RaftIoInFlightBatch>,
    ) {
        let Some(safety) = safety else {
            self.invalid = true;
            return;
        };
        self.memory |= safety.memory;
        self.wal |=
            safety.wal || previous.is_some_and(|previous| previous.wal_epoch != safety.wal_epoch);
        self.learning_blocked |= safety.learning_blocked
            || safety.wal_epoch.is_none()
            || previous.is_some_and(|previous| previous.wal_epoch != safety.wal_epoch);
        if let Some(batch) = inflight.filter(|batch| batch.ordinary) {
            if self.oldest.is_none_or(|(_, age)| batch.age > age) {
                self.oldest = Some((batch.sequence, batch.age));
            }
        }
    }
}

/// Baseline gates for one closed window. Both rule sets share one measurement
/// so they can be counted on the same window: `active`, `special`,
/// `small_count` and `small_ratio` are reported for the old rule set only and
/// never as new-rule rejections.
struct LearningGates {
    warmup: bool,
    memory: bool,
    wal: bool,
    blocked: bool,
    active: bool,
    small_count: bool,
    small_ratio: bool,
    special: bool,
    backlog: bool,
    busy: bool,
}

impl LearningGates {
    fn new(
        second: u64,
        started: u64,
        window: &RaftIoBatchWindow,
        context: &WindowContext,
        load: &Load,
    ) -> Self {
        Self::from_measurements(
            second < started + WARMUP_SECONDS,
            context.memory,
            context.wal,
            context.learning_blocked,
            load.active,
            window.small_batches(),
            window.batches(),
            window.special_batches,
            !selection_queue_quiet(window),
            window.busy_seconds() >= BUSY_FRACTION,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn from_measurements(
        warmup: bool,
        memory: bool,
        wal: bool,
        blocked: bool,
        active_tenants: usize,
        small_batches: u64,
        ordinary_batches: u64,
        special_batches: u64,
        backlog: bool,
        busy: bool,
    ) -> Self {
        Self {
            warmup,
            memory,
            wal,
            blocked,
            active: active_tenants > 1,
            small_count: small_batches < MIN_BATCHES,
            small_ratio: small_batches * 10 < ordinary_batches * 9,
            special: special_batches != 0,
            backlog,
            busy,
        }
    }

    fn hits(&self) -> [(&'static str, bool); 10] {
        [
            ("warmup", self.warmup),
            ("memory", self.memory),
            ("wal_or_epoch", self.wal),
            ("learning_blocked", self.blocked),
            ("active", self.active),
            ("small_count", self.small_count),
            ("small_ratio", self.small_ratio),
            ("special", self.special),
            ("backlog", self.backlog),
            ("busy", self.busy),
        ]
    }

    fn old_reject(&self) -> bool {
        self.hits().iter().any(|(_, hit)| *hit)
    }

    fn new_reject(&self) -> bool {
        self.hits()
            .iter()
            .any(|(reason, hit)| *hit && !REMOVED_BASELINE_REASONS.contains(reason))
    }

    fn record(&self) {
        BASELINE_WINDOW_TOTAL.with_label_values(&["old"]).inc();
        BASELINE_WINDOW_TOTAL.with_label_values(&["new"]).inc();
        for (reason, hit) in self.hits() {
            if !hit {
                continue;
            }
            BASELINE_REJECTS.with_label_values(&["old", reason]).inc();
            if !REMOVED_BASELINE_REASONS.contains(&reason) {
                BASELINE_REJECTS.with_label_values(&["new", reason]).inc();
            }
        }
        if !self.old_reject() {
            BASELINE_QUALIFIED.with_label_values(&["old"]).inc();
        }
        if !self.new_reject() {
            BASELINE_QUALIFIED.with_label_values(&["new"]).inc();
        }
    }
}

struct Baseline {
    learned: Duration,
    jitter: Duration,
    low: Duration,
}
impl Baseline {
    fn learn(samples: &mut [Duration; BASELINE_WINDOWS]) -> Self {
        samples.sort_unstable();
        let learned = (samples[14] + samples[15]) / 2;
        let jitter = samples[26].saturating_sub(learned);
        Self {
            learned,
            jitter,
            low: learned.mul_f64(1.3).max(learned + jitter),
        }
    }

    fn high(&self) -> Duration {
        (self.learned * 2).max(self.learned + self.jitter.mul_f64(HIGH_JITTER_MULTIPLIER))
    }
}

#[derive(Default)]
struct Sparse {
    window: RaftIoBatchWindow,
    seconds: u64,
    competition: Competition,
}

#[derive(Default)]
struct LearningSparse {
    window: RaftIoBatchWindow,
    seconds: u64,
}

struct Evidence {
    overloaded: bool,
    severe_batch: bool,
    moderate_batch: Option<bool>,
    healthy: bool,
    recovery_health: Health,
    stalled_batch: Option<u64>,
}

#[derive(Default)]
struct Moderate {
    second: u64,
    valid: usize,
    recent: [bool; MODERATE_WINDOWS],
}

impl Moderate {
    fn observe(&mut self, second: u64, qualified: bool) -> bool {
        if self.second.checked_add(1) != Some(second) {
            *self = Self::default();
        }
        self.second = second;
        self.valid = (self.valid + 1).min(MODERATE_WINDOWS);
        self.recent.rotate_left(1);
        self.recent[MODERATE_WINDOWS - 1] = qualified;
        qualified && self.valid == MODERATE_WINDOWS && self.qualified() >= MODERATE_REQUIRED
    }

    fn qualified(&self) -> usize {
        self.recent.iter().filter(|&&sample| sample).count()
    }
}

struct GrantHistory {
    source: Competition,
    first: u64,
    last: u64,
}

struct ReleasedCap {
    rate: f64,
    // A separate offer budget detects returning demand. It never gives the
    // real admission bucket credit or forgives debt.
    last_offer: Option<Instant>,
    bytes_left: f64,
}

struct Decisions {
    bad: u64,
    healthy: u64,
    idle_seconds: u64,
    released_cap: Option<ReleasedCap>,
    grant_history: Option<GrantHistory>,
    competition: Competition,
    limited_competition: Competition,
    anchor: Option<f64>,
    min_anchor_rate_ratio: f64,
    other_rate_floor: f64,
    cap: f64,
    recovery: Recovery,
    next_change: u64,
    last_stalled_batch: Option<u64>,
    last_cut_factor: f64,
    last_cut_moderate: bool,
    moderate: Moderate,
}

impl Default for Decisions {
    fn default() -> Self {
        Self {
            bad: 0,
            healthy: 0,
            idle_seconds: 0,
            released_cap: None,
            grant_history: None,
            competition: Competition::None,
            limited_competition: Competition::None,
            anchor: None,
            min_anchor_rate_ratio: TENANT_RAFT_IO_DEFAULT_MIN_ANCHOR_RATE_RATIO,
            other_rate_floor: 0.0,
            cap: f64::INFINITY,
            recovery: Recovery::default(),
            next_change: 0,
            last_stalled_batch: None,
            last_cut_factor: 0.0,
            last_cut_moderate: false,
            moderate: Moderate::default(),
        }
    }
}

impl Decisions {
    fn reset(&mut self) {
        *self = Self {
            min_anchor_rate_ratio: self.min_anchor_rate_ratio,
            ..Self::default()
        };
    }

    fn clear_streaks(&mut self) {
        self.healthy = 0;
        self.recovery.clear_window();
        self.clear_pressure_streaks();
    }

    fn clear_pressure_streaks(&mut self) {
        self.bad = 0;
        self.grant_history = None;
        self.moderate = Moderate::default();
    }

    fn observe_grant(&mut self, second: u64, source: Competition) {
        if source == Competition::None {
            self.grant_history = None;
            return;
        }
        let continued = match &mut self.grant_history {
            Some(history) if history.source == source && second == history.last + 1 => {
                history.last = second;
                true
            }
            _ => false,
        };
        if !continued {
            self.grant_history = Some(GrantHistory {
                source,
                first: second,
                last: second,
            });
        }
    }

    fn grant_history_seconds(&self) -> u64 {
        self.grant_history.as_ref().map_or(0, |h| h.last - h.first)
    }

    fn rate_floor(&self, anchor: f64) -> f64 {
        self.other_rate_floor
            .max(anchor * self.min_anchor_rate_ratio)
    }

    fn competition(&self, load: &Load) -> Competition {
        // Once throttled, the same heavy writers may own fewer actual grants.
        // Continue to recognize them while offered or queued demand qualifies.
        if let Some(multi) = load.multi {
            if self.limited_competition == Competition::Multi(multi.cohort) {
                return Competition::Multi(multi.cohort);
            }
        }
        if let Some(dominant) = &load.dominant {
            return Competition::Single(dominant.keyspace);
        }
        match load.multi {
            Some(multi) if multi.grants_qualified => Competition::Multi(multi.cohort),
            _ => Competition::None,
        }
    }

    fn observe_load(&mut self, second: u64, load: &Load, competition: Competition) {
        if competition.replaces_single(self.competition) {
            // Healthy physical IO still supports recovery across a change
            // of dominant writer. A new cut needs fresh attribution.
            self.clear_pressure_streaks();
        } else if self.competition != competition
            && (self.competition.cohort().is_some() || competition.cohort().is_some())
        {
            self.clear_streaks();
        }
        self.competition = competition;
        let source = match competition {
            Competition::Single(_)
                if load
                    .dominant
                    .as_ref()
                    .is_some_and(|writer| writer.granted_recently) =>
            {
                competition
            }
            Competition::Multi(_) if load.multi.is_some_and(|multi| multi.grants_qualified) => {
                competition
            }
            _ => Competition::None,
        };
        self.observe_grant(second, source);
    }

    // Count source seconds independently of the batch histogram. Sparse
    // foreground writes can establish spare capacity if the queue stays quiet.
    fn observe_idle(&mut self, second: u64, load: &Load, io_quiet: bool) -> bool {
        let stable_cap = self.recovery.probe_from().unwrap_or(self.cap);
        if !stable_cap.is_finite()
            || !io_quiet
            || load.queued
            || load.demand >= stable_cap * IDLE_RELEASE_RATIO
        {
            self.idle_seconds = 0;
            return false;
        }
        self.idle_seconds = (self.idle_seconds + 1).min(HEALTHY_SECONDS);
        if self.idle_seconds < HEALTHY_SECONDS || second < self.next_change {
            return false;
        }

        self.idle_seconds = 0;
        self.released_cap = Some(ReleasedCap {
            rate: stable_cap,
            last_offer: None,
            bytes_left: 0.0,
        });
        self.cap = f64::INFINITY;
        self.recovery.release();
        self.clear_streaks();
        true
    }

    fn recover(&mut self, second: u64, load: &Load, health: Health) -> bool {
        if self.recovery.observed(second) {
            return false;
        }
        let next = self
            .recovery
            .observe(second, self.cap, load, health, self.next_change);
        self.healthy = self.recovery.healthy_seconds();
        self.recovery.record_decision();
        if let Some(next) = next {
            self.cap = next;
            self.next_change = second + CUT_INTERVAL;
            true
        } else {
            false
        }
    }

    fn evaluate(&mut self, second: u64, load: &Load, evidence: Evidence) -> &'static str {
        self.recovery.observe_wal(second, load.recovery.wal);
        if let Some(previous) = (evidence.recovery_health == Health::Pressure)
            .then(|| self.recovery.rollback())
            .flatten()
        {
            self.cap = previous;
            self.next_change = second + ROLLBACK_DELAY;
            return "would_rollback";
        }
        let competition = self.competition(load);
        self.other_rate_floor = load.min_rate.max(competition.bypass_budget(load) / 0.9);
        let competing = competition != Competition::None;
        let hard = evidence.overloaded && competing;
        let moderate = if let Some(qualified) = evidence.moderate_batch {
            if self.cap.is_finite()
                && self.cap < load.safety_rate
                && competing
                && !evidence.healthy
                && self.recovery.probe_from().is_none()
            {
                self.moderate.observe(second, qualified && load.queued)
            } else {
                self.moderate = Moderate::default();
                false
            }
        } else {
            self.moderate = Moderate::default();
            false
        };
        if hard || moderate {
            self.healthy = 0;
            if hard {
                self.bad = (self.bad + 1).min(BAD_WINDOWS);
                // Give a pending hard cut priority over a moderate one.
                if self.bad < BAD_WINDOWS {
                    return "high_evidence";
                }
            } else {
                self.bad = 0;
            }
            // The byte ledger divides by five even during ramp-up.
            if self.cap.is_infinite() && self.grant_history_seconds() < INITIAL_GRANT_SECONDS {
                return "awaiting_grant_history";
            }
            if evidence.stalled_batch.is_some() && evidence.stalled_batch == self.last_stalled_batch
            {
                return "same_stalled_batch";
            }
            if second < self.next_change {
                return "cooldown";
            }
            // A new attribution needs fresh grant history before making a cut.
            if competition != self.limited_competition
                && self.grant_history_seconds() < INITIAL_GRANT_SECONDS
            {
                return "awaiting_grant_history";
            }
            // Memory protection retains its first-cut veto.
            if self.cap.is_infinite()
                && load.safety_rate.is_finite()
                && load.grant >= load.safety_rate
            {
                return "safety_binding";
            }
            let rate = load.grant.min(load.safety_rate).min(self.cap);
            let anchor = self.anchor.unwrap_or(load.grant);
            let cut_factor = if hard && evidence.severe_batch {
                SEVERE_CUT_FACTOR
            } else {
                CUT_FACTOR
            };
            let candidate = (rate * cut_factor).max(self.rate_floor(anchor));
            if candidate >= rate {
                return "at_floor";
            }
            self.cap = candidate;
            self.limited_competition = competition;
            self.anchor = Some(anchor);
            self.next_change = second + CUT_INTERVAL;
            self.last_stalled_batch = evidence.stalled_batch;
            self.last_cut_factor = cut_factor;
            self.last_cut_moderate = !hard;
            self.moderate = Moderate::default();
            return "would_cut";
        }

        self.bad = 0;
        if self.recover(second, load, evidence.recovery_health) {
            return "would_probe";
        }
        if self.recovery.reason == "wal_eligibility" {
            "wal_recovery_blocked"
        } else if evidence.overloaded {
            "no_competition"
        } else if load.safety_rate.is_finite() {
            "safety_binding"
        } else if evidence.healthy {
            "healthy"
        } else {
            "neutral"
        }
    }
}

pub(super) struct Shadow {
    source: Arc<RaftIoBatchObserver>,
    last_sample: Option<Instant>,
    generation: u64,
    second: Option<u64>,
    started: u64,
    previous_safety: Option<Safety>,
    context: WindowContext,
    baseline_samples: [Duration; BASELINE_WINDOWS],
    learned_windows: usize,
    recalibration_windows: usize,
    baseline: Option<Baseline>,
    sparse: Sparse,
    learning_sparse: LearningSparse,
    recovery_windows: [RaftIoBatchWindow; MAX_SPARSE_WINDOWS as usize],
    decisions: Decisions,
}

impl Shadow {
    pub fn new(source: Arc<RaftIoBatchObserver>) -> Self {
        for decision in [
            "would_cut",
            "would_probe",
            "would_rollback",
            "would_release",
            "baseline_collecting_samples",
            "baseline_block_discarded",
        ] {
            DECISIONS.with_label_values(&[decision]);
        }
        for rule in ["old", "new"] {
            BASELINE_WINDOW_TOTAL.with_label_values(&[rule]);
            BASELINE_QUALIFIED.with_label_values(&[rule]);
            for reason in BASELINE_REASONS {
                BASELINE_REJECTS.with_label_values(&[rule, reason]);
            }
        }
        BASELINE_BLOCK_DISCARDS.with_label_values(&["insufficient_batches"]);
        // Register the zero value even if this process never accepts a sample.
        let _ = BASELINE_SAMPLES.get();
        Self {
            source,
            last_sample: None,
            generation: 0,
            second: None,
            started: 0,
            previous_safety: None,
            context: WindowContext::default(),
            baseline_samples: [Duration::ZERO; BASELINE_WINDOWS],
            learned_windows: 0,
            recalibration_windows: 0,
            baseline: None,
            sparse: Sparse::default(),
            learning_sparse: LearningSparse::default(),
            recovery_windows: [RaftIoBatchWindow::default(); MAX_SPARSE_WINDOWS as usize],
            decisions: Decisions::default(),
        }
    }

    /// Returns the current candidate limit in prepared bytes per second.
    pub fn cap(&self) -> f64 {
        self.decisions.cap
    }

    #[cfg(test)]
    pub(super) fn baseline_ready(&self) -> bool {
        self.baseline.is_some()
    }

    /// Seeds an idle release for admission tests after the source is
    /// initialized.
    #[cfg(test)]
    pub(super) fn release_cap_for_test(&mut self, rate: f64) {
        self.decisions.cap = f64::INFINITY;
        self.decisions.released_cap = Some(ReleasedCap {
            rate,
            last_offer: None,
            bytes_left: 0.0,
        });
    }

    /// Accounts a prepared offer while the IO cap is released. The caller
    /// reinstalls the returned rate and classifies before granting this offer.
    pub fn rearm_on_offer(&mut self, now: Instant, bytes: usize, burst: Duration) -> Option<f64> {
        let released = self.decisions.released_cap.as_mut()?;
        if bytes == 0 {
            return None;
        }
        let offer_rate = released.rate * REARM_RATE_RATIO;
        let burst_bytes = offer_rate * burst.as_secs_f64();
        let available = released.last_offer.map_or(burst_bytes, |last| {
            (released.bytes_left + now.saturating_duration_since(last).as_secs_f64() * offer_rate)
                .min(burst_bytes)
        });
        if bytes as f64 <= available {
            released.last_offer = Some(now);
            released.bytes_left = available - bytes as f64;
            return None;
        }

        let rate = released.rate;
        self.decisions.released_cap = None;
        self.decisions.cap = rate;
        self.decisions.next_change = self.second.unwrap_or_default() + CUT_INTERVAL;
        self.decisions.clear_streaks();
        self.sparse = Sparse::default();
        self.context.invalid = true;
        self.publish_decisions();
        Some(rate)
    }

    /// Starts a fresh control episode while retaining the learned baseline.
    pub fn reset_decisions(&mut self) {
        self.decisions.reset();
        self.recalibration_windows = 0;
        self.recovery_windows.fill(RaftIoBatchWindow::default());
        self.sparse = Sparse::default();
        self.learning_sparse = LearningSparse::default();
        self.context.invalid = true;
        self.publish_decisions();
    }

    /// Updates the floor used by future cuts without changing the current cap.
    pub fn update_min_anchor_rate_ratio(&mut self, ratio: f64) {
        self.decisions.min_anchor_rate_ratio = ratio;
        self.publish_decisions();
    }

    /// Lets callers defer tenant scans until the next observation is due.
    /// Mode handoffs must still call `sample` with `None` between observations.
    pub fn sample_due(&self, now: Instant) -> bool {
        self.last_sample
            .is_none_or(|last| now.saturating_duration_since(last) >= POLL_INTERVAL)
    }

    pub fn sample(&mut self, now: Instant, safety: Option<Safety>, load: impl FnOnce() -> Load) {
        let elapsed = self
            .last_sample
            .map(|last| now.saturating_duration_since(last));
        if !self.sample_due(now) {
            // A mode handoff invalidates the window even between polls.
            self.context.invalid |= safety.is_none();
            return;
        }
        self.last_sample = Some(now);
        let snapshot = self.source.snapshot();
        if self.second.is_none() || self.generation != snapshot.generation {
            self.generation = snapshot.generation;
            self.started = snapshot.second;
            self.second = Some(snapshot.second);
            self.context = WindowContext {
                invalid: true,
                ..WindowContext::default()
            };
            self.learned_windows = 0;
            self.recalibration_windows = 0;
            self.baseline = None;
            self.sparse = Sparse::default();
            self.learning_sparse = LearningSparse::default();
            self.decisions.reset();
            self.recovery_windows.fill(RaftIoBatchWindow::default());
            self.publish_decisions();
        }

        let wal_risk = self
            .decisions
            .recovery
            .observe_wal(snapshot.second, safety.and_then(|s| s.wal_snapshot));
        if self.baseline.is_some() && wal_risk {
            self.context.learning_blocked = true;
        }
        let stalled_probe = self.baseline.as_ref().is_some_and(|baseline| {
            snapshot
                .inflight
                .as_ref()
                .is_some_and(|batch| batch.ordinary && batch.age > baseline.high() * 4)
        });
        if let Some(previous) = (wal_risk || stalled_probe)
            .then(|| self.decisions.recovery.rollback())
            .flatten()
        {
            self.decisions.cap = previous;
            self.decisions.next_change = snapshot.second + ROLLBACK_DELAY;
            DECISIONS
                .with_label_values(&["probe_safety_rollback"])
                .inc();
            self.publish_decisions();
        }

        // Safety at the boundary also vetoes a decision about the closed
        // window. Do not move the current batch's age into a previous window.
        self.context.observe(safety, self.previous_safety, None);
        self.context.invalid |= elapsed.is_some_and(|elapsed| elapsed > MAX_POLL_GAP);
        if self.second != Some(snapshot.second) {
            let context = std::mem::take(&mut self.context);
            let reason = if safety.is_none() {
                self.skip("evaluation_inactive")
            } else if !context.invalid && self.second == snapshot.second.checked_sub(1) {
                let closed = snapshot.closed.unwrap();
                let load = load();
                let competition = self.decisions.competition(&load);
                for (field, value) in [
                    ("window_batches", closed.batches() as f64),
                    ("window_small_batches", closed.small_batches() as f64),
                    ("window_special_batches", closed.special_batches as f64),
                    (
                        "window_backlogged_batches",
                        closed.backlogged_batches as f64,
                    ),
                    (
                        "window_selection_backlogged_batches",
                        closed.selection_backlogged_batches as f64,
                    ),
                    (
                        "window_selected_queue_age_seconds",
                        closed.selected_queue_age.as_secs_f64(),
                    ),
                    ("window_busy_seconds", closed.busy_seconds()),
                    (
                        "window_compaction_overlap_seconds",
                        closed.compaction_overlap_seconds(),
                    ),
                    ("window_p95_seconds", seconds(closed.p95())),
                    (
                        "window_oldest_batch_seconds",
                        seconds(context.oldest.map(|(_, age)| age)),
                    ),
                    ("local_active_tenants", load.active as f64),
                    (
                        "local_competition",
                        f64::from(competition != Competition::None),
                    ),
                    (
                        "local_cohort_size",
                        f64::from(competition.cohort().map_or(0, Cohort::size)),
                    ),
                    (
                        "local_cohort_grant_share",
                        load.multi.map_or(0.0, |multi| multi.grant_share),
                    ),
                    (
                        "local_cohort_grants_qualified",
                        f64::from(load.multi.is_some_and(|multi| multi.grants_qualified)),
                    ),
                    ("local_grant_bytes_per_sec", load.grant),
                    ("local_offered_bytes_per_sec", load.demand),
                    ("local_queued", f64::from(load.queued)),
                    ("local_safety_rate_bytes_per_sec", load.safety_rate),
                    (
                        "bypass_budget_bytes_per_sec",
                        competition.bypass_budget(&load),
                    ),
                ] {
                    set(field, value);
                }
                self.evaluate(snapshot.second, closed, context, load)
            } else {
                self.skip("missing_window")
            };
            DECISIONS.with_label_values(&[reason]).inc();
            self.second = Some(snapshot.second);
            self.publish_decisions();
        }
        self.context
            .observe(safety, self.previous_safety, snapshot.inflight.as_ref());
        self.previous_safety = safety;
        set("inflight", f64::from(snapshot.inflight.is_some()));
        set(
            "inflight_age_seconds",
            seconds(snapshot.inflight.map(|batch| batch.age)),
        );
    }

    fn skip(&mut self, reason: &'static str) -> &'static str {
        self.recalibration_windows = 0;
        self.sparse = Sparse::default();
        self.learning_sparse = LearningSparse::default();
        self.recovery_windows.fill(RaftIoBatchWindow::default());
        self.decisions.clear_streaks();
        self.decisions.idle_seconds = 0;
        reason
    }

    /// Replace the ready baseline only after a complete run of healthy,
    /// unthrottled seconds. Until then every pressure decision uses the
    /// previous thresholds.
    fn recalibrate(&mut self, window: &RaftIoBatchWindow, context: &WindowContext, load: &Load) {
        let high = self.baseline.as_ref().expect("ready baseline").high();
        if self.decisions.cap.is_finite()
            || self.decisions.recovery.probe_from().is_some()
            || context.learning_blocked
            || context.wal
            || !load.recovery_allowed
            || load.recovery.upstream_limited
            || load.queued
            || window.batches() < MIN_BATCHES
            || window.busy_seconds() >= BUSY_FRACTION
            || !selection_queue_quiet(window)
            || window.selected_queue_age > high * 2
            || context.oldest.is_some_and(|(_, age)| age > high * 4)
        {
            self.recalibration_windows = 0;
            return;
        }
        let p95 = window.p95().expect("ordinary batch quorum");
        // A slow persist with queued work is already a pressure signal.
        if window.backlogged_batches != 0 && p95 > high {
            self.recalibration_windows = 0;
            return;
        }
        self.baseline_samples[self.recalibration_windows] = p95;
        self.recalibration_windows += 1;
        if self.recalibration_windows == BASELINE_WINDOWS {
            self.baseline = Some(Baseline::learn(&mut self.baseline_samples));
            self.recalibration_windows = 0;
        }
    }

    fn evaluate(
        &mut self,
        second: u64,
        mut window: RaftIoBatchWindow,
        context: WindowContext,
        load: Load,
    ) -> &'static str {
        if self.baseline.is_none() {
            // Record every gate that rejects this window, for both rule sets, before
            // choosing the decision. The effective rule set ignores `active`,
            // `special`, `small_count` and `small_ratio`; the old-rule counters
            // retain them as counterfactual evidence.
            let gates = LearningGates::new(second, self.started, &window, &context, &load);
            gates.record();
            if context.memory {
                return self.skip("memory_protection");
            }
            // A congested WAL window never teaches the baseline: guard and rotation
            // stalls do not represent the healthy path.
            if context.wal {
                return self.skip("wal_learning_blocked");
            }
            if gates.new_reject() {
                self.learning_sparse = LearningSparse::default();
                return "baseline_unqualified";
            }
            // Learn from ordinary batches only. A fast writer may merge its writes
            // into large physical batches; batch size is not a health signal. Merge
            // at most MAX_SPARSE_WINDOWS healthy seconds when one window has too few
            // completed batches, and count the merged block as one sample.
            let mut block = window;
            let mut block_seconds = 1;
            if self.learning_sparse.seconds != 0 {
                block.merge(self.learning_sparse.window);
                block_seconds += self.learning_sparse.seconds;
            }
            if block.batches() < MIN_BATCHES {
                if block_seconds >= MAX_SPARSE_WINDOWS {
                    self.learning_sparse = LearningSparse::default();
                    BASELINE_BLOCK_DISCARDS
                        .with_label_values(&["insufficient_batches"])
                        .inc();
                    return "baseline_block_discarded";
                }
                self.learning_sparse = LearningSparse {
                    window: block,
                    seconds: block_seconds,
                };
                return "baseline_collecting_samples";
            }
            self.learning_sparse = LearningSparse::default();
            self.baseline_samples[self.learned_windows] = block.p95().unwrap();
            BASELINE_SAMPLES.inc();
            self.learned_windows += 1;
            if self.learned_windows == BASELINE_WINDOWS {
                self.baseline = Some(Baseline::learn(&mut self.baseline_samples));
                return "baseline_ready";
            }
            return "baseline_learning";
        }
        if context.memory {
            return self.skip("memory_protection");
        }
        self.recalibrate(&window, &context, &load);
        let baseline = self.baseline.as_ref().expect("baseline ready above");

        let high = baseline.high();
        self.decisions
            .recovery
            .observe_wal(second, load.recovery.wal);
        let stalled = context
            .oldest
            .filter(|(_, age)| *age > high * 4)
            .map(|(sequence, _)| sequence);
        let io_quiet = stalled.is_none()
            && window.busy_seconds() < BUSY_FRACTION
            && selection_queue_quiet(&window);
        if self.decisions.observe_idle(second, &load, io_quiet) {
            self.sparse = Sparse::default();
            return "would_release";
        }
        self.recovery_windows.rotate_left(1);
        self.recovery_windows[MAX_SPARSE_WINDOWS as usize - 1] = window;
        let mut recovery_block = RaftIoBatchWindow::default();
        for source in &self.recovery_windows {
            recovery_block.merge(*source);
        }
        let recovered_p95 = (recovery_block.batches() >= MIN_BATCHES)
            .then(|| recovery_block.p95())
            .flatten();
        let queue_pressure = window.busy_seconds() >= BUSY_FRACTION
            && window.selected_queue_age > high * QUEUE_AGE_MULTIPLIER;
        let recovery_health = if stalled.is_some()
            || queue_pressure
            || (recovered_p95.is_some_and(|p| p > high)
                && (window.busy_seconds() >= BUSY_FRACTION || window.backlogged_batches != 0))
        {
            Health::Pressure
        } else if recovered_p95.is_none()
            || !selection_queue_quiet(&window)
            || window.selected_queue_age > high * 4
        {
            Health::Unknown
        } else if window.selected_queue_age > high * 2 {
            Health::QueueAge
        } else if recovered_p95.is_some_and(|p| p > baseline.low)
            || window.p95().is_some_and(|p| p > baseline.low)
        {
            Health::Neutral
        } else if window.busy_seconds() >= BUSY_FRACTION {
            Health::Relaxed
        } else {
            Health::Strict
        };
        // A pressure window can revoke an unverified probe without waiting for
        // a completed-batch quorum or re-attribution to the original offenders.
        if recovery_health == Health::Pressure {
            if let Some(previous) = self.decisions.recovery.rollback() {
                self.decisions.cap = previous;
                self.decisions.next_change = second + ROLLBACK_DELAY;
                return "would_rollback";
            }
        }
        if self.decisions.recover(second, &load, recovery_health) {
            self.decisions.bad = 0;
            return "would_probe";
        }
        if self.decisions.released_cap.is_some() {
            // Released, nonbinding traffic can teach a reference, but only
            // rearm_on_offer may reinstall the remembered cap before grant.
            return "idle_released";
        }
        let competition = self.decisions.competition(&load);
        if self.sparse.seconds != 0 && self.sparse.competition != competition {
            if !competition.replaces_single(self.sparse.competition) {
                self.decisions.clear_streaks();
            }
            self.sparse = Sparse::default();
        }
        self.decisions.observe_load(second, &load, competition);
        let mut window_seconds = 1;
        if stalled.is_some() {
            // Ongoing stalls have no completed sample yet.
            self.sparse = Sparse::default();
        } else {
            window.merge(self.sparse.window);
            window_seconds += self.sparse.seconds;
            if window.batches() < MIN_BATCHES {
                self.decisions.moderate = Moderate::default();
                if window_seconds >= MAX_SPARSE_WINDOWS {
                    self.sparse = Sparse::default();
                    self.decisions.clear_streaks();
                    return "insufficient_samples";
                }
                self.sparse = Sparse {
                    window,
                    seconds: window_seconds,
                    competition,
                };
                return "collecting_samples";
            }
            self.sparse = Sparse::default();
        }
        let busy_seconds = window.busy_seconds();
        let busy = busy_seconds >= BUSY_FRACTION * window_seconds as f64;
        let backed_up = window.backlogged_batches != 0;
        let enough_batches = window.batches() >= MIN_BATCHES;
        let p95 = window.p95().filter(|_| enough_batches);
        // A busy worker can keep persisting quickly while ordinary units wait
        // in its selection queue. Count fresh aged selections in the same
        // sustained-pressure streak as slow batches.
        let queue_overloaded = busy && window.selected_queue_age > high * QUEUE_AGE_MULTIPLIER;
        let persist_overloaded =
            (busy || backed_up) && (stalled.is_some() || p95.is_some_and(|p| p > high));
        let evidence = Evidence {
            overloaded: queue_overloaded || persist_overloaded,
            // A long in-flight age alone does not choose the faster cut.
            severe_batch: p95.is_some_and(|p| p >= high * 2),
            moderate_batch: p95
                .filter(|_| window_seconds == 1)
                .map(|p| busy_seconds >= MODERATE_BUSY_FRACTION && p > baseline.low),
            healthy: !busy
                && selection_queue_quiet(&window)
                && stalled.is_none()
                && p95.is_some_and(|p| p <= baseline.low),
            recovery_health: if queue_overloaded || persist_overloaded || stalled.is_some() {
                Health::Pressure
            } else if !selection_queue_quiet(&window) || window.selected_queue_age > high * 4 {
                Health::Unknown
            } else if window.selected_queue_age > high * 2 || p95.is_some_and(|p| p > baseline.low)
            {
                Health::Neutral
            } else if p95.is_none() {
                Health::Unknown
            } else if busy {
                Health::Relaxed
            } else {
                Health::Strict
            },
            stalled_batch: stalled,
        };
        let decision = self.decisions.evaluate(second, &load, evidence);
        let source = match (queue_overloaded, persist_overloaded) {
            (true, false) => Some("queue_age_only"),
            (false, true) => Some("persist_only"),
            (true, true) => Some("both"),
            (false, false) => None,
        };
        if let Some(source) = source {
            PRESSURE_DECISIONS
                .with_label_values(&[source, decision])
                .inc();
        }
        decision
    }

    fn publish_decisions(&self) {
        for (field, value) in self
            .decisions
            .recovery
            .metrics(self.second.unwrap_or_default(), self.decisions.cap)
        {
            set(field, value);
        }
        for (field, value) in [
            ("baseline_windows", self.learned_windows as f64),
            (
                "baseline_pending_seconds",
                self.learning_sparse.seconds as f64,
            ),
            (
                "baseline_pending_batches",
                self.learning_sparse.window.batches() as f64,
            ),
            (
                "baseline_seconds",
                seconds(self.baseline.as_ref().map(|b| b.learned)),
            ),
            (
                "high_seconds",
                seconds(self.baseline.as_ref().map(Baseline::high)),
            ),
            (
                "baseline_jitter_seconds",
                seconds(self.baseline.as_ref().map(|b| b.jitter)),
            ),
            (
                "low_seconds",
                seconds(self.baseline.as_ref().map(|b| b.low)),
            ),
            ("bad_windows", self.decisions.bad as f64),
            (
                "grant_history_seconds",
                self.decisions.grant_history_seconds() as f64,
            ),
            ("healthy_seconds", self.decisions.healthy as f64),
            ("idle_seconds", self.decisions.idle_seconds as f64),
            (
                "released_cap_bytes_per_sec",
                self.decisions
                    .released_cap
                    .as_ref()
                    .map_or(0.0, |cap| cap.rate),
            ),
            ("candidate_rate_bytes_per_sec", self.decisions.cap),
            ("last_cut_factor", self.decisions.last_cut_factor),
            (
                "last_cut_moderate",
                f64::from(self.decisions.last_cut_moderate),
            ),
            (
                "moderate_qualified_windows",
                self.decisions.moderate.qualified() as f64,
            ),
            ("high_jitter_multiplier", HIGH_JITTER_MULTIPLIER),
            (
                "min_anchor_rate_ratio",
                self.decisions.min_anchor_rate_ratio,
            ),
            (
                "anchor_rate_bytes_per_sec",
                self.decisions.anchor.unwrap_or(0.0),
            ),
            (
                "effective_floor_bytes_per_sec",
                self.decisions
                    .anchor
                    .map_or(0.0, |anchor| self.decisions.rate_floor(anchor)),
            ),
        ] {
            set(field, value);
        }
    }
}

fn selection_queue_quiet(window: &RaftIoBatchWindow) -> bool {
    // New work often arrives during persist even when every selection drains
    // the queue. Calibrate and recover against work left behind at selection.
    window.selection_backlogged_batches * 10 <= window.batches()
}

fn set(field: &str, value: f64) {
    STATE.with_label_values(&[field]).set(value);
}

fn seconds(duration: Option<Duration>) -> f64 {
    duration.map_or(0.0, |duration| duration.as_secs_f64())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sample_due_preserves_handoff_invalidation_between_polls() {
        let mut shadow = Shadow::new(Arc::default());
        let now = Instant::now();
        assert!(shadow.sample_due(now));
        shadow.sample(now, None, || unreachable!());
        shadow.context.invalid = false;
        let early = now + POLL_INTERVAL - Duration::from_millis(1);
        assert!(!shadow.sample_due(early));
        shadow.sample(early, None, || unreachable!());
        assert!(shadow.context.invalid);
        assert_eq!(shadow.last_sample, Some(now));
        assert!(shadow.sample_due(now + POLL_INTERVAL));
    }

    fn mixed_load() -> Load {
        Load {
            active: 2,
            grant: 100.0,
            demand: 110.0,
            dominant: Some(DominantWriter {
                keyspace: 1,
                granted_recently: true,
            }),
            multi: None,
            queued: false,
            bypass_budget: 5.0,
            safety_rate: f64::INFINITY,
            recovery_allowed: true,
            recovery: RecoveryLoad {
                io_enabled: true,
                wal: Some(rfengine::WalPressureSnapshot {
                    current_epoch_id: 2,
                    compacted_epoch_id: 1,
                    epoch_rotate_len: 4,
                    wait_events: 0,
                }),
                ..RecoveryLoad::default()
            },
            min_rate: 1.0,
        }
    }

    fn high(stalled_batch: Option<u64>) -> Evidence {
        Evidence {
            overloaded: true,
            severe_batch: false,
            moderate_batch: None,
            healthy: false,
            recovery_health: Health::Pressure,
            stalled_batch,
        }
    }

    fn healthy() -> Evidence {
        Evidence {
            overloaded: false,
            severe_batch: false,
            moderate_batch: None,
            healthy: true,
            recovery_health: Health::Strict,
            stalled_batch: None,
        }
    }

    fn moderate(qualified: bool) -> Evidence {
        Evidence {
            moderate_batch: Some(qualified),
            healthy: false,
            ..healthy()
        }
    }

    fn decide(
        decisions: &mut Decisions,
        second: u64,
        load: &Load,
        evidence: Evidence,
    ) -> &'static str {
        let competition = decisions.competition(load);
        decisions.observe_load(second, load, competition);
        decisions.evaluate(second, load, evidence)
    }

    #[test]
    fn test_learning_gates_count_removed_rules_only_for_the_old_rule_set() {
        let multi_tenant = LearningGates::from_measurements(
            false, false, false, false, 2, 64, 64, 0, false, false,
        );
        assert!(multi_tenant.old_reject());
        assert!(!multi_tenant.new_reject());
        assert_eq!(
            multi_tenant.hits().iter().filter(|(_, hit)| *hit).count(),
            1
        );

        let with_special = LearningGates::from_measurements(
            false, false, false, false, 1, 64, 64, 1, false, false,
        );
        assert!(with_special.old_reject());
        assert!(!with_special.new_reject());

        // Batch size is no longer a learning gate. Both small-batch rules are
        // retained as diagnostics for the old rule set only.
        let large_batches = LearningGates::from_measurements(
            false, false, false, false, 1, 0, 128, 0, false, false,
        );
        assert!(large_batches.old_reject());
        assert!(!large_batches.new_reject());
        assert_eq!(
            large_batches.hits().iter().filter(|(_, hit)| *hit).count(),
            2
        );
        assert!(large_batches.hits().contains(&("small_count", true)));
        assert!(large_batches.hits().contains(&("small_ratio", true)));
    }

    #[test]
    fn test_learning_gates_keep_common_rejections_for_both_rule_sets() {
        let sparse = LearningGates::from_measurements(
            false, false, false, false, 1, 32, 64, 0, false, false,
        );
        assert!(sparse.old_reject());
        assert!(!sparse.new_reject());
        assert!(sparse.hits().contains(&("small_count", true)));

        let multi_hit =
            LearningGates::from_measurements(true, true, true, true, 3, 32, 64, 2, true, true);
        assert!(multi_hit.old_reject());
        assert!(multi_hit.new_reject());
        for reason in [
            "warmup",
            "memory",
            "wal_or_epoch",
            "learning_blocked",
            "active",
            "small_count",
            "small_ratio",
            "special",
            "backlog",
            "busy",
        ] {
            assert!(
                multi_hit.hits().contains(&(reason, true)),
                "missing gate: {}",
                reason
            );
        }
    }

    #[test]
    fn test_learning_gates_accept_a_window_that_only_the_old_rules_rejected() {
        let healthy_multi_tenant = LearningGates::from_measurements(
            false, false, false, false, 2, 64, 64, 3, false, false,
        );
        assert!(!healthy_multi_tenant.new_reject());
        assert!(healthy_multi_tenant.old_reject());
    }

    #[test]
    fn test_raft_io_batch_shadow_thresholds_follow_local_jitter() {
        let mut observations = [Duration::from_millis(2); BASELINE_WINDOWS];
        observations[26..].fill(Duration::from_millis(3));
        let baseline = Baseline::learn(&mut observations);
        assert_eq!(baseline.learned, Duration::from_millis(2));
        assert_eq!(baseline.high(), Duration::from_millis(4));

        observations[26..].fill(Duration::from_millis(4));
        let baseline = Baseline::learn(&mut observations);
        assert_eq!(baseline.high(), Duration::from_micros(5000));
        assert_eq!(baseline.low, Duration::from_millis(4));
    }

    #[test]
    fn test_raft_io_batch_shadow_learns_baseline_with_multiple_tenants_and_special_batch() {
        let window = (0..3)
            .find_map(|_| {
                let source = RaftIoBatchObserver::default();
                let start = Instant::now();
                for index in 0..=MIN_BATCHES {
                    let selected = start + Duration::from_micros(index * 200);
                    source.begin(selected);
                    source.persisted(
                        selected + Duration::from_micros(100),
                        1024,
                        index == MIN_BATCHES,
                        false,
                        false,
                        Duration::ZERO,
                    );
                }
                // The observer exposes only its last closed window. Retry if
                // the test thread was descheduled past that window.
                std::thread::sleep(Duration::from_secs(1).saturating_sub(start.elapsed()));
                source
                    .snapshot()
                    .closed
                    .filter(|w| w.small_batches() == MIN_BATCHES && w.special_batches == 1)
            })
            .expect("closed window with ordinary samples and a special batch");
        let mut shadow = Shadow::new(Arc::default());

        for offset in 0..BASELINE_WINDOWS {
            let reason = shadow.evaluate(
                WARMUP_SECONDS + offset as u64,
                window,
                WindowContext::default(),
                mixed_load(),
            );
            let expected = if offset + 1 == BASELINE_WINDOWS {
                "baseline_ready"
            } else {
                "baseline_learning"
            };
            assert_eq!(reason, expected);
        }
        assert!(shadow.baseline.is_some());
        assert!(shadow.cap().is_infinite());
    }

    #[test]
    fn test_raft_io_batch_shadow_retunes_floor_only_for_next_pressure_cut() {
        let mut shadow = Shadow::new(Arc::default());
        shadow.decisions.cap = 70.0;
        shadow.decisions.anchor = Some(100.0);
        shadow.decisions.limited_competition = Competition::Single(1);
        shadow.decisions.bad = BAD_WINDOWS - 1;
        let mut load = mixed_load();
        load.min_rate = 66.0;
        load.bypass_budget = 58.5;
        assert_eq!(shadow.decisions.evaluate(1, &load, high(None)), "at_floor");

        shadow.update_min_anchor_rate_ratio(0.60);
        assert_eq!(shadow.cap(), 70.0);
        assert_eq!(shadow.decisions.bad, BAD_WINDOWS);
        assert_eq!(shadow.decisions.rate_floor(100.0), 66.0);
        assert_eq!(shadow.decisions.evaluate(2, &load, high(None)), "would_cut");
        assert_eq!(shadow.cap(), 66.0);

        shadow.reset_decisions();
        assert_eq!(shadow.decisions.min_anchor_rate_ratio, 0.60);
        assert!(shadow.decisions.anchor.is_none());
    }

    #[test]
    fn test_raft_io_batch_shadow_requires_sustained_local_competition() {
        let mut decisions = Decisions::default();
        let mut load = mixed_load();
        load.dominant = None;
        for second in 1..=5 {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "no_competition"
            );
        }
        load.dominant = mixed_load().dominant;
        for second in 6..=7 {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "high_evidence"
            );
        }
        assert_eq!(decide(&mut decisions, 8, &load, healthy()), "healthy");
        assert!(decisions.cap.is_infinite());
        for second in 9..=10 {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "high_evidence"
            );
        }
        assert_eq!(decide(&mut decisions, 11, &load, high(None)), "would_cut");
        assert_eq!(decisions.cap, 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_waits_for_a_complete_grant_history() {
        let mut decisions = Decisions::default();
        let mut load = mixed_load();
        load.grant = 40.0;
        for second in 1..BAD_WINDOWS {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "high_evidence"
            );
        }
        assert_eq!(
            decide(&mut decisions, BAD_WINDOWS, &load, high(None)),
            "awaiting_grant_history"
        );
        load.dominant.as_mut().unwrap().keyspace = 2;
        let replacement = BAD_WINDOWS + 1;
        for offset in 0..INITIAL_GRANT_SECONDS {
            let expected = if offset + 1 < BAD_WINDOWS {
                "high_evidence"
            } else {
                "awaiting_grant_history"
            };
            assert_eq!(
                decide(&mut decisions, replacement + offset, &load, high(None)),
                expected,
            );
        }
        assert!(decisions.cap.is_infinite());
        load.grant = 100.0;
        assert_eq!(
            decide(
                &mut decisions,
                BAD_WINDOWS + INITIAL_GRANT_SECONDS + 1,
                &load,
                high(None),
            ),
            "would_cut"
        );
        assert_eq!(decisions.anchor, Some(100.0));
        assert_eq!(decisions.cap, 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_keeps_idle_release_across_single_writer_change() {
        let mut decisions = Decisions {
            cap: 90.0,
            limited_competition: Competition::Single(1),
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.demand = 40.0;
        for second in 1..=HEALTHY_SECONDS {
            if second == 5 {
                load.dominant.as_mut().unwrap().keyspace = 2;
            }
            let competition = decisions.competition(&load);
            decisions.observe_load(second, &load, competition);
            assert_eq!(
                decisions.observe_idle(second, &load, true),
                second == HEALTHY_SECONDS
            );
        }
        assert!(decisions.cap.is_infinite());
        assert_eq!(decisions.released_cap.unwrap().rate, 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_requalifies_replacement_single_writer_before_cutting() {
        let mut decisions = Decisions::default();
        let mut load = mixed_load();
        let first_cut = INITIAL_GRANT_SECONDS + 1;
        let replacement = first_cut + CUT_INTERVAL;
        for second in 1..replacement {
            decide(&mut decisions, second, &load, high(None));
        }
        assert_eq!(decisions.cap, 90.0);
        assert_eq!(decisions.limited_competition, Competition::Single(1));

        load.dominant.as_mut().unwrap().keyspace = 2;
        assert_eq!(
            decide(&mut decisions, replacement, &load, high(None)),
            "high_evidence"
        );
        assert_eq!(decisions.bad, 1);
        for second in replacement + 1..replacement + INITIAL_GRANT_SECONDS {
            assert_ne!(
                decide(&mut decisions, second, &load, high(None)),
                "would_cut"
            );
        }
        assert_eq!(decisions.cap, 90.0);
        assert_eq!(decisions.limited_competition, Competition::Single(1));
        assert_eq!(
            decide(
                &mut decisions,
                replacement + INITIAL_GRANT_SECONDS,
                &load,
                high(None),
            ),
            "would_cut"
        );
        assert_eq!(decisions.cap, 81.0);
        assert_eq!(decisions.limited_competition, Competition::Single(2));
    }

    #[test]
    fn test_raft_io_batch_shadow_continues_same_writer_without_short_window_grants() {
        let mut decisions = Decisions {
            cap: 90.0,
            anchor: Some(100.0),
            limited_competition: Competition::Single(1),
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.dominant.as_mut().unwrap().granted_recently = false;
        for second in 1..BAD_WINDOWS {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "high_evidence"
            );
        }
        assert_eq!(
            decide(&mut decisions, BAD_WINDOWS, &load, high(None)),
            "would_cut"
        );
        assert_eq!(decisions.cap, 81.0);
        assert!(decisions.grant_history.is_none());
    }

    fn multi_load(cohort: Cohort) -> Load {
        Load {
            active: usize::from(cohort.size()) + 1,
            dominant: None,
            multi: Some(MultiAttribution {
                cohort,
                grant_share: 0.95,
                grants_qualified: true,
                bypass_budget: 5.0,
            }),
            bypass_budget: 95.0,
            ..mixed_load()
        }
    }

    #[test]
    fn test_raft_io_batch_shadow_continues_a_limited_cohort_after_grant_share_falls() {
        let mut decisions = Decisions::default();
        let cohort = Cohort::Pair([1, 2]);
        let mut load = multi_load(cohort);
        for second in 1..=INITIAL_GRANT_SECONDS {
            assert_ne!(
                decide(&mut decisions, second, &load, high(None)),
                "would_cut"
            );
        }
        let first_cut = INITIAL_GRANT_SECONDS + 1;
        assert_eq!(
            decide(&mut decisions, first_cut, &load, high(None)),
            "would_cut"
        );
        assert_eq!(decisions.cap, 90.0);
        assert_eq!(decisions.limited_competition, Competition::Multi(cohort));

        load.grant = 80.0;
        load.queued = true;
        let multi = load.multi.as_mut().unwrap();
        multi.grant_share = 0.75;
        multi.grants_qualified = false;
        for second in first_cut + 1..first_cut + CUT_INTERVAL {
            assert_eq!(
                decide(&mut decisions, second, &load, moderate(true)),
                "neutral"
            );
        }
        assert_eq!(
            decide(
                &mut decisions,
                first_cut + CUT_INTERVAL,
                &load,
                moderate(true),
            ),
            "would_cut"
        );
        assert_eq!(decisions.cap, 72.0);
        assert!(decisions.last_cut_moderate);

        load.multi = None;
        load.queued = false;
        load.demand = 20.0;
        let recovery_start = first_cut + CUT_INTERVAL + 1;
        for second in recovery_start..recovery_start + HEALTHY_SECONDS - 1 {
            assert!(!decisions.observe_idle(second, &load, true));
        }
        assert!(decisions.observe_idle(recovery_start + HEALTHY_SECONDS - 1, &load, true));
        assert!(decisions.cap.is_infinite());
        assert_eq!(decisions.released_cap.as_ref().unwrap().rate, 72.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_requalifies_replacement_cohort_before_cutting() {
        let original = Cohort::Pair([1, 2]);
        let replacement = Cohort::Triple([2, 3, 4]);
        let mut decisions = Decisions {
            cap: 90.0,
            anchor: Some(100.0),
            limited_competition: Competition::Multi(original),
            ..Decisions::default()
        };
        let load = multi_load(replacement);
        for second in 1..=INITIAL_GRANT_SECONDS {
            assert_ne!(
                decide(&mut decisions, second, &load, high(None)),
                "would_cut"
            );
            assert_eq!(decisions.limited_competition, Competition::Multi(original));
            assert_eq!(decisions.cap, 90.0);
        }
        assert_eq!(
            decide(&mut decisions, INITIAL_GRANT_SECONDS + 1, &load, high(None)),
            "would_cut"
        );
        assert_eq!(
            decisions.limited_competition,
            Competition::Multi(replacement)
        );
        assert_eq!(decisions.cap, 81.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_rolls_back_probe_before_requalifying_cohort() {
        let original = Cohort::Pair([1, 2]);
        let replacement = Cohort::Pair([2, 3]);
        let mut decisions = Decisions {
            cap: 94.5,
            recovery: {
                let mut recovery = Recovery::default();
                recovery.begin_probe(0, 90.0, false);
                recovery
            },
            anchor: Some(100.0),
            limited_competition: Competition::Multi(original),
            ..Decisions::default()
        };
        let load = multi_load(replacement);
        assert_eq!(
            decide(&mut decisions, 1, &load, high(None)),
            "would_rollback"
        );
        assert_eq!(decisions.cap, 90.0);
        assert_eq!(decisions.limited_competition, Competition::Multi(original));
    }

    #[test]
    fn test_raft_io_batch_shadow_probes_with_queued_demand_and_rolls_back() {
        let mut decisions = Decisions {
            cap: 90.0,
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.safety_rate = f64::INFINITY;
        load.grant = 90.0;
        load.demand = 60.0;
        load.queued = true;
        for second in 1..HEALTHY_SECONDS {
            assert_eq!(decisions.evaluate(second, &load, healthy()), "healthy");
        }
        assert_eq!(
            decisions.evaluate(HEALTHY_SECONDS, &load, healthy()),
            "would_probe"
        );
        assert_eq!(decisions.cap, 94.5);

        assert_eq!(
            decisions.evaluate(HEALTHY_SECONDS + 1, &load, high(None)),
            "would_rollback"
        );
        assert_eq!(decisions.next_change, HEALTHY_SECONDS + 1 + ROLLBACK_DELAY);
        assert_eq!(decisions.cap, 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_defers_first_cut_under_binding_safety() {
        let mut decisions = Decisions::default();
        let mut load = mixed_load();
        load.safety_rate = 100.0;
        load.queued = true;
        for second in 1..=INITIAL_GRANT_SECONDS {
            decide(&mut decisions, second, &load, high(None));
        }
        let ready = INITIAL_GRANT_SECONDS + 1;
        assert_eq!(
            decide(&mut decisions, ready, &load, high(None)),
            "safety_binding"
        );
        assert!(decisions.cap.is_infinite());
        assert!(decisions.anchor.is_none());

        load.safety_rate = 120.0;
        assert_eq!(
            decide(&mut decisions, ready + 1, &load, high(None)),
            "would_cut"
        );
        assert_eq!(decisions.cap, 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_cuts_dormant_cap_under_fresh_overload() {
        let mut decisions = Decisions {
            cap: 90.0,
            anchor: Some(100.0),
            limited_competition: Competition::Single(1),
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.safety_rate = 80.0;
        for second in 1..BAD_WINDOWS {
            assert_eq!(
                decisions.evaluate(second, &load, high(None)),
                "high_evidence"
            );
            assert_eq!(decisions.cap, 90.0);
        }
        assert_eq!(
            decisions.evaluate(BAD_WINDOWS, &load, high(None)),
            "would_cut"
        );
        assert_eq!(decisions.cap, 80.0 * 0.9);
    }

    #[test]
    fn test_raft_io_batch_shadow_cuts_severe_batches_faster_within_floor() {
        for (severe_batch, min_rate, expected_cap, expected_factor) in [
            (false, 1.0, 90.0, CUT_FACTOR),
            (true, 1.0, 80.0, SEVERE_CUT_FACTOR),
            (true, 85.0, 85.0, SEVERE_CUT_FACTOR),
        ] {
            let mut decisions = Decisions {
                cap: 100.0,
                anchor: Some(100.0),
                limited_competition: Competition::Single(1),
                ..Decisions::default()
            };
            let load = Load {
                min_rate,
                ..mixed_load()
            };
            for second in 1..BAD_WINDOWS {
                assert_eq!(
                    decisions.evaluate(second, &load, high(None)),
                    "high_evidence"
                );
            }
            assert_eq!(decisions.cap, 100.0);
            assert_eq!(decisions.last_cut_factor, 0.0);
            let evidence = Evidence {
                severe_batch,
                ..high(None)
            };
            assert_eq!(
                decisions.evaluate(BAD_WINDOWS, &load, evidence),
                "would_cut"
            );
            assert_eq!(decisions.cap, expected_cap);
            assert_eq!(decisions.last_cut_factor, expected_factor);
        }
    }

    #[test]
    fn test_raft_io_batch_shadow_moderate_cut_requires_four_of_five_with_current_evidence() {
        let mut decisions = Decisions {
            cap: 100.0,
            anchor: Some(100.0),
            limited_competition: Competition::Single(1),
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.queued = true;
        for second in 1..5 {
            assert_eq!(decisions.evaluate(second, &load, moderate(true)), "neutral");
        }
        assert_eq!(decisions.evaluate(5, &load, moderate(false)), "neutral");
        assert_eq!(decisions.cap, 100.0);
        assert_eq!(decisions.evaluate(6, &load, moderate(true)), "would_cut");
        assert_eq!(decisions.cap, 90.0);
        assert!(decisions.last_cut_moderate);
        assert_eq!(decisions.last_cut_factor, CUT_FACTOR);
        assert_eq!(decisions.moderate.qualified(), 0);
    }

    #[test]
    fn test_raft_io_batch_shadow_moderate_history_resets_on_gap_and_healthy_window() {
        let mut decisions = Decisions {
            cap: 100.0,
            anchor: Some(100.0),
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.queued = true;
        for second in 1..5 {
            decisions.evaluate(second, &load, moderate(true));
        }
        assert_eq!(decisions.evaluate(6, &load, moderate(true)), "neutral");
        assert_eq!(decisions.moderate.qualified(), 1);
        for second in 7..10 {
            decisions.evaluate(second, &load, moderate(true));
        }
        assert_eq!(decisions.evaluate(10, &load, healthy()), "healthy");
        assert_eq!(decisions.moderate.qualified(), 0);
        assert_eq!(decisions.evaluate(11, &load, moderate(true)), "neutral");
        assert_eq!(decisions.cap, 100.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_moderate_does_not_start_a_cap_or_cancel_a_probe() {
        let mut decisions = Decisions::default();
        let mut load = mixed_load();
        load.queued = true;
        for second in 1..=6 {
            assert_eq!(decisions.evaluate(second, &load, moderate(true)), "neutral");
        }
        assert!(decisions.cap.is_infinite());
        assert_eq!(decisions.moderate.qualified(), 0);

        decisions.cap = 105.0;
        decisions.recovery.begin_probe(0, 100.0, false);
        for second in 7..=12 {
            assert_eq!(decisions.evaluate(second, &load, moderate(true)), "neutral");
        }
        assert_eq!(decisions.cap, 105.0);
        assert_eq!(decisions.recovery.probe_from(), Some(100.0));
        assert_eq!(decisions.moderate.qualified(), 0);
    }

    #[test]
    fn test_raft_io_batch_shadow_moderate_yields_to_a_pending_hard_cut() {
        let mut decisions = Decisions {
            cap: 100.0,
            anchor: Some(100.0),
            limited_competition: Competition::Single(1),
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.queued = true;
        for second in 1..5 {
            decisions.evaluate(second, &load, moderate(true));
        }
        for second in 5..7 {
            let evidence = Evidence {
                moderate_batch: Some(true),
                ..high(None)
            };
            assert_eq!(decisions.evaluate(second, &load, evidence), "high_evidence");
        }
        assert_eq!(decisions.cap, 100.0);
        let severe = Evidence {
            severe_batch: true,
            ..high(None)
        };
        assert_eq!(decisions.evaluate(7, &load, severe), "would_cut");
        assert_eq!(decisions.cap, 80.0);
        assert!(!decisions.last_cut_moderate);
    }

    #[test]
    fn test_memory_budget_does_not_earn_a_probe_for_a_nonbinding_io_cap() {
        let mut decisions = Decisions {
            cap: 90.0,
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.safety_rate = 80.0;
        load.queued = true;
        assert_eq!(decisions.evaluate(1, &load, healthy()), "safety_binding");
        load.queued = false;
        for second in 2..=HEALTHY_SECONDS + 1 {
            assert_eq!(
                decisions.evaluate(second, &load, healthy()),
                "safety_binding"
            );
        }
        assert_eq!(decisions.cap, 90.0);
        assert_eq!(decisions.healthy, 0);
    }

    #[test]
    fn test_raft_io_batch_shadow_memory_protection_breaks_evidence() {
        let mut shadow = Shadow::new(Arc::default());
        let load = mixed_load();
        shadow.decisions.cap = 90.0;
        shadow.decisions.evaluate(1, &load, high(None));
        shadow.decisions.evaluate(2, &load, high(None));
        let mut context = WindowContext::default();
        context.observe(
            Some(Safety {
                memory: true,
                wal: false,

                wal_epoch: Some(1),
                wal_snapshot: None,

                learning_blocked: false,
            }),
            None,
            None,
        );
        assert_eq!(
            shadow.evaluate(3, RaftIoBatchWindow::default(), context, mixed_load()),
            "memory_protection"
        );
        assert_eq!(shadow.decisions.bad, 0);
        assert_eq!(shadow.cap(), 90.0);
        assert_eq!(
            shadow.decisions.evaluate(4, &load, high(None)),
            "high_evidence"
        );
    }

    #[test]
    fn test_wal_congestion_and_rotation_cannot_teach_a_cold_baseline() {
        let before = Safety {
            memory: false,
            wal: false,
            wal_epoch: Some(1),
            wal_snapshot: None,
            learning_blocked: false,
        };
        for safety in [
            Safety {
                wal: true,
                ..before
            },
            Safety {
                wal_epoch: Some(2),
                wal_snapshot: None,
                ..before
            },
        ] {
            let mut shadow = Shadow::new(Arc::default());
            let mut context = WindowContext::default();
            context.observe(Some(safety), Some(before), None);
            assert_eq!(
                shadow.evaluate(10, RaftIoBatchWindow::default(), context, mixed_load()),
                "wal_learning_blocked"
            );
            assert_eq!(shadow.learned_windows, 0);
            assert!(shadow.cap().is_infinite());
        }
    }

    #[test]
    fn test_wal_congestion_does_not_veto_ready_baseline_pressure_evaluation() {
        let mut shadow = baseline_ready_shadow();
        let context = WindowContext {
            wal: true,
            ..WindowContext::default()
        };
        assert_eq!(
            shadow.evaluate(10, RaftIoBatchWindow::default(), context, mixed_load()),
            "collecting_samples"
        );
    }

    #[test]
    fn test_low_wal_margin_allows_first_cut_but_memory_keeps_its_veto() {
        for memory_binding in [false, true] {
            let mut decisions = Decisions::default();
            let mut load = mixed_load();
            load.recovery_allowed = false;
            if memory_binding {
                load.safety_rate = load.grant;
            }
            let mut reason = "";
            for second in 1..=12 {
                reason = decide(&mut decisions, second, &load, high(None));
                if reason == "would_cut" {
                    break;
                }
            }
            assert_eq!(
                reason,
                if memory_binding {
                    "safety_binding"
                } else {
                    "would_cut"
                }
            );
            assert_eq!(decisions.cap.is_infinite(), memory_binding);
        }
    }

    #[test]
    fn test_sparse_high_p95_still_releases_a_quiet_cap_and_rearms_on_offer() {
        let mut shadow = baseline_ready_shadow();
        shadow.decisions.cap = 1_000_000.0;
        shadow.decisions.recovery.begin_probe(0, 900_000.0, false);
        let mut load = mixed_load();
        load.demand = 1_000.0;
        load.recovery_allowed = false;
        for second in 1..=HEALTHY_SECONDS {
            let result = shadow.evaluate(
                second,
                learning_window(1, Duration::from_millis(50)),
                WindowContext::default(),
                load,
            );
            assert_eq!(result == "would_release", second == HEALTHY_SECONDS);
        }
        assert!(shadow.cap().is_infinite());

        let burst = Duration::from_millis(5);
        let now = Instant::now();
        assert_eq!(shadow.rearm_on_offer(now, 512, burst), None);
        assert_eq!(
            shadow.rearm_on_offer(now + Duration::from_millis(100), 512, burst),
            None
        );
        assert_eq!(
            shadow.rearm_on_offer(now + Duration::from_millis(100), 4_000, burst),
            Some(900_000.0)
        );
        assert_eq!(shadow.cap(), 900_000.0);
        assert!(shadow.decisions.recovery.probe_from().is_none());
        assert!(shadow.context.invalid);
    }

    #[test]
    fn test_small_write_demand_with_backlog_does_not_release_cap() {
        let mut decisions = Decisions::default();
        decisions.cap = 90.0;
        decisions.anchor = Some(100.0);
        let mut load = mixed_load();
        load.demand = load.min_rate * 0.5;
        load.queued = true;
        load.recovery_allowed = false;
        let mut reason = "";
        for second in 1..=HEALTHY_SECONDS {
            assert!(!decisions.observe_idle(second, &load, true));
            reason = decide(&mut decisions, second, &load, healthy());
        }
        assert_eq!(reason, "wal_recovery_blocked");
        assert_eq!(decisions.cap, 90.0);
    }

    #[test]
    fn test_missing_observation_and_stalled_io_break_idle_release_streak() {
        let mut shadow = baseline_ready_shadow();
        let mut load = mixed_load();
        load.demand = 20.0;
        for second in 1..HEALTHY_SECONDS {
            assert!(!shadow.decisions.observe_idle(second, &load, true));
        }
        shadow.skip("missing_window");
        assert_eq!(shadow.decisions.idle_seconds, 0);
        for second in 10..30 {
            let mut context = WindowContext::default();
            context.oldest = Some((second, Duration::from_millis(100)));
            shadow.evaluate(second, RaftIoBatchWindow::default(), context, load);
            assert_eq!(shadow.decisions.idle_seconds, 0);
        }
        assert_eq!(shadow.cap(), 90.0);
    }

    #[test]
    fn test_low_wal_margin_blocks_probe_but_allows_idle_release() {
        for idle in [false, true] {
            let mut decisions = Decisions::default();
            decisions.cap = 90.0;
            decisions.anchor = Some(100.0);
            let mut load = mixed_load();
            load.recovery_allowed = false;
            load.queued = !idle;
            if idle {
                load.demand = 20.0;
            }
            let mut reason = "";
            for second in 1..=HEALTHY_SECONDS {
                reason = if decisions.observe_idle(second, &load, true) {
                    "would_release"
                } else {
                    decide(&mut decisions, second, &load, healthy())
                };
            }
            assert_eq!(
                reason,
                if idle {
                    "would_release"
                } else {
                    "wal_recovery_blocked"
                }
            );
            if !idle {
                assert_eq!(decisions.cap, 90.0);
                load.recovery_allowed = true;
                assert_eq!(
                    decide(&mut decisions, HEALTHY_SECONDS + 1, &load, healthy()),
                    "would_probe"
                );
                assert_eq!(decisions.cap, 94.5);
            }
        }
    }

    fn baseline_ready_shadow() -> Shadow {
        let mut shadow = Shadow::new(Arc::default());
        let mut observations = [Duration::from_millis(2); BASELINE_WINDOWS];
        observations[26..].fill(Duration::from_millis(4));
        shadow.baseline = Some(Baseline::learn(&mut observations));
        shadow.learned_windows = BASELINE_WINDOWS;
        shadow.decisions.cap = 90.0;
        shadow.decisions.anchor = Some(100.0);
        shadow
    }

    fn learning_window(batches: usize, duration: Duration) -> RaftIoBatchWindow {
        RaftIoBatchWindow::test_window(
            &vec![duration; batches],
            &[],
            0,
            0,
            0,
            Duration::from_millis(10),
            Duration::ZERO,
        )
    }

    fn learn(shadow: &mut Shadow, second: u64, window: RaftIoBatchWindow) -> &'static str {
        shadow.evaluate(second, window, WindowContext::default(), mixed_load())
    }

    fn busy_fast_window() -> RaftIoBatchWindow {
        RaftIoBatchWindow::test_window(
            &[Duration::from_millis(2); MIN_BATCHES as usize],
            &[],
            0,
            MIN_BATCHES,
            MIN_BATCHES,
            Duration::from_millis(990),
            Duration::ZERO,
        )
    }

    #[test]
    fn test_queue_age_only_does_not_cut_without_local_competition() {
        let mut shadow = baseline_ready_shadow();
        shadow.reset_decisions();
        let mut window = busy_fast_window();
        window.selected_queue_age = Duration::from_millis(50);
        let load = Load {
            active: 1,
            dominant: None,
            ..mixed_load()
        };
        let count = PRESSURE_DECISIONS.with_label_values(&["queue_age_only", "no_competition"]);
        let before = count.get();
        for second in 10..20 {
            assert_eq!(
                shadow.evaluate(second, window, WindowContext::default(), load),
                "no_competition"
            );
        }
        assert!(shadow.cap().is_infinite());
        assert!(count.get() >= before + 10);
    }

    #[test]
    fn test_queue_age_only_waits_for_complete_grant_history() {
        let mut shadow = baseline_ready_shadow();
        shadow.reset_decisions();
        let mut window = busy_fast_window();
        window.selected_queue_age = Duration::from_millis(50);
        let mut load = mixed_load();
        load.dominant.as_mut().unwrap().granted_recently = false;
        let count =
            PRESSURE_DECISIONS.with_label_values(&["queue_age_only", "awaiting_grant_history"]);
        let before = count.get();
        for second in 10..15 {
            let expected = if second < 12 {
                "high_evidence"
            } else {
                "awaiting_grant_history"
            };
            assert_eq!(
                shadow.evaluate(second, window, WindowContext::default(), load),
                expected
            );
        }
        load.dominant.as_mut().unwrap().granted_recently = true;
        for second in 15..20 {
            assert_eq!(
                shadow.evaluate(second, window, WindowContext::default(), load),
                "awaiting_grant_history"
            );
        }
        assert!(shadow.cap().is_infinite());
        assert!(count.get() >= before + 8);
        assert_eq!(
            shadow.evaluate(20, window, WindowContext::default(), load),
            "would_cut"
        );
        assert_eq!(shadow.cap(), 90.0);
    }

    #[test]
    fn test_sustained_busy_selection_queue_can_start_cap_with_fast_persist() {
        let mut shadow = baseline_ready_shadow();
        shadow.reset_decisions();
        let mut window = busy_fast_window();
        let quiet = window;
        window.selected_queue_age = Duration::from_millis(50);
        for second in 10..20 {
            learn(&mut shadow, second, quiet);
        }
        assert_eq!(learn(&mut shadow, 20, window), "high_evidence");
        assert!(shadow.cap().is_infinite());
        learn(&mut shadow, 21, quiet);
        assert_eq!(learn(&mut shadow, 22, window), "high_evidence");
        assert_eq!(learn(&mut shadow, 23, window), "high_evidence");
        assert_eq!(learn(&mut shadow, 24, window), "would_cut");
        assert_eq!(shadow.cap(), 90.0);
    }

    #[test]
    fn test_selection_queue_age_does_not_cut_when_worker_is_not_busy() {
        let mut shadow = baseline_ready_shadow();
        shadow.reset_decisions();
        let mut window = learning_window(MIN_BATCHES as usize, Duration::from_millis(2));
        window.selected_queue_age = Duration::from_millis(50);
        for second in 10..20 {
            assert_eq!(learn(&mut shadow, second, window), "healthy");
        }
        assert!(shadow.cap().is_infinite());
    }

    #[test]
    fn test_ordinary_large_batches_learn_without_small_batch_gate() {
        let mut shadow = Shadow::new(Arc::default());
        let cap = shadow.cap();
        let mut decision = "";
        for second in 5..35 {
            decision = learn(
                &mut shadow,
                second,
                learning_window(128, Duration::from_millis(2)),
            );
        }
        assert_eq!(decision, "baseline_ready");
        assert_eq!(shadow.learned_windows, BASELINE_WINDOWS);
        assert!(shadow.baseline.is_some());
        assert_eq!(shadow.cap(), cap, "learning must not install a cap");
    }

    #[test]
    fn test_merged_windows_use_merged_histogram_once() {
        let mut shadow = Shadow::new(Arc::default());
        assert_eq!(
            learn(
                &mut shadow,
                5,
                learning_window(32, Duration::from_millis(1))
            ),
            "baseline_collecting_samples"
        );
        assert_eq!(
            learn(
                &mut shadow,
                6,
                learning_window(32, Duration::from_millis(4))
            ),
            "baseline_learning"
        );
        assert_eq!(shadow.learned_windows, 1);
        assert_eq!(shadow.learning_sparse.seconds, 0);
        let mut combined = vec![Duration::from_millis(1); 32];
        combined.extend([Duration::from_millis(4); 32]);
        let equivalent = RaftIoBatchWindow::test_window(
            &combined,
            &[],
            0,
            0,
            0,
            Duration::from_millis(10),
            Duration::ZERO,
        );
        let expected = equivalent.p95().expect("combined histogram");
        let last_only = learning_window(32, Duration::from_millis(4))
            .p95()
            .expect("last-second histogram");
        assert_eq!(
            shadow.baseline_samples[0], expected,
            "merged sample must be the P95 of both seconds"
        );
        assert_ne!(
            shadow.baseline_samples[0], last_only,
            "the last-second P95 would hide the first second"
        );
    }

    #[test]
    fn test_fifth_healthy_second_reaching_64_batches_is_accepted() {
        let mut shadow = Shadow::new(Arc::default());
        for second in 5..9 {
            assert_eq!(
                learn(
                    &mut shadow,
                    second,
                    learning_window(15, Duration::from_millis(2))
                ),
                "baseline_collecting_samples"
            );
        }
        assert_eq!(
            learn(&mut shadow, 9, learning_window(4, Duration::from_millis(2))),
            "baseline_learning"
        );
        assert_eq!(shadow.learned_windows, 1);
        assert_eq!(shadow.learning_sparse.seconds, 0);
    }

    #[test]
    fn test_fifth_healthy_second_below_64_discards_the_block() {
        let mut shadow = Shadow::new(Arc::default());
        for second in 5..9 {
            assert_eq!(
                learn(
                    &mut shadow,
                    second,
                    learning_window(15, Duration::from_millis(2))
                ),
                "baseline_collecting_samples"
            );
        }
        assert_eq!(
            learn(&mut shadow, 9, learning_window(0, Duration::from_millis(2))),
            "baseline_block_discarded"
        );
        assert_eq!(shadow.learned_windows, 0);
        assert_eq!(shadow.learning_sparse.seconds, 0);
        assert_eq!(
            learn(
                &mut shadow,
                10,
                learning_window(15, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        assert_eq!(
            shadow.learning_sparse.seconds, 1,
            "the next second starts a fresh block"
        );
    }

    #[test]
    fn test_bad_second_breaks_the_learning_block() {
        let mut shadow = Shadow::new(Arc::default());
        assert_eq!(
            learn(
                &mut shadow,
                5,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        let busy = RaftIoBatchWindow::test_window(
            &vec![Duration::from_millis(2); 32],
            &[],
            0,
            0,
            0,
            Duration::from_secs(1),
            Duration::ZERO,
        );
        assert_eq!(learn(&mut shadow, 6, busy), "baseline_unqualified");
        assert_eq!(shadow.learning_sparse.seconds, 0);
        assert_eq!(
            learn(
                &mut shadow,
                7,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        assert_eq!(shadow.learning_sparse.seconds, 1);
        assert_eq!(shadow.learned_windows, 0);
    }

    #[test]
    fn test_memory_and_wal_boundaries_clear_the_learning_block() {
        let mut shadow = Shadow::new(Arc::default());
        assert_eq!(
            learn(
                &mut shadow,
                5,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        let memory = WindowContext {
            memory: true,
            ..WindowContext::default()
        };
        assert_eq!(
            shadow.evaluate(
                6,
                learning_window(32, Duration::from_millis(2)),
                memory,
                mixed_load()
            ),
            "memory_protection"
        );
        assert_eq!(shadow.learning_sparse.seconds, 0);

        assert_eq!(
            learn(
                &mut shadow,
                7,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        let wal = WindowContext {
            wal: true,
            ..WindowContext::default()
        };
        assert_eq!(
            shadow.evaluate(
                8,
                learning_window(32, Duration::from_millis(2)),
                wal,
                mixed_load()
            ),
            "wal_learning_blocked"
        );
        assert_eq!(shadow.learning_sparse.seconds, 0);
    }

    #[test]
    fn test_generation_change_clears_learning_state() {
        let observer = Arc::new(RaftIoBatchObserver::default());
        let mut shadow = Shadow::new(observer.clone());
        let first = Instant::now();
        shadow.sample(first, None, mixed_load);
        assert_eq!(shadow.generation, 0);
        assert!(
            shadow.second.is_some(),
            "the first sample must bind a close second"
        );

        assert_eq!(
            learn(
                &mut shadow,
                5,
                learning_window(128, Duration::from_millis(2))
            ),
            "baseline_learning"
        );
        assert_eq!(shadow.learned_windows, 1);
        assert_eq!(
            learn(
                &mut shadow,
                6,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        assert_eq!(shadow.learning_sparse.seconds, 1);

        observer.reset();
        shadow.sample(first + POLL_INTERVAL * 2, None, mixed_load);
        assert_eq!(shadow.generation, 1);
        assert_eq!(shadow.learned_windows, 0);
        assert_eq!(shadow.learning_sparse.seconds, 0);
        assert!(shadow.baseline.is_none());
    }

    #[test]
    fn test_skip_and_reset_clear_the_learning_block() {
        let mut shadow = Shadow::new(Arc::default());
        assert_eq!(
            learn(
                &mut shadow,
                5,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        let _ = shadow.skip("missing_window");
        assert_eq!(shadow.learning_sparse.seconds, 0);
        assert_eq!(
            learn(
                &mut shadow,
                7,
                learning_window(32, Duration::from_millis(2))
            ),
            "baseline_collecting_samples"
        );
        shadow.reset_decisions();
        assert_eq!(shadow.learning_sparse.seconds, 0);
    }

    #[test]
    fn test_ready_baseline_recalibrates_in_both_directions_after_continuous_healthy_io() {
        let mut shadow = baseline_ready_shadow();
        shadow.reset_decisions();
        let mut second = 10;
        for ms in [8, 1] {
            let window = learning_window(64, Duration::from_millis(ms));
            let old = shadow.baseline.as_ref().unwrap().learned;
            for _ in 1..BASELINE_WINDOWS {
                learn(&mut shadow, second, window);
                second += 1;
                assert_eq!(shadow.baseline.as_ref().unwrap().learned, old);
            }
            learn(&mut shadow, second, window);
            second += 1;
            assert_eq!(
                shadow.baseline.as_ref().unwrap().learned,
                window.p95().unwrap()
            );
        }
    }

    #[test]
    fn test_ready_baseline_discards_partial_recalibration_on_pressure_or_missing_data() {
        let mut shadow = baseline_ready_shadow();
        shadow.reset_decisions();
        let old = shadow.baseline.as_ref().unwrap().learned;
        let healthy = learning_window(64, Duration::from_millis(8));
        // Each interruption lands one second before the replacement would qualify.
        let mut backlogged = healthy;
        backlogged.selection_backlogged_batches = backlogged.batches();
        let mut aged = healthy;
        aged.selected_queue_age = Duration::from_secs(1);
        let mut slow_persist = healthy;
        slow_persist.backlogged_batches = 1;
        let ok_context = WindowContext::default;
        let ok_load = mixed_load();
        let cases = [
            (
                WindowContext {
                    memory: true,
                    ..ok_context()
                },
                ok_load,
                healthy,
            ),
            (
                WindowContext {
                    wal: true,
                    ..ok_context()
                },
                ok_load,
                healthy,
            ),
            (
                WindowContext {
                    learning_blocked: true,
                    ..ok_context()
                },
                ok_load,
                healthy,
            ),
            (
                WindowContext {
                    oldest: Some((1, Duration::from_secs(1))),
                    ..ok_context()
                },
                ok_load,
                healthy,
            ),
            (
                ok_context(),
                Load {
                    queued: true,
                    ..ok_load
                },
                healthy,
            ),
            (
                ok_context(),
                Load {
                    recovery: RecoveryLoad {
                        upstream_limited: true,
                        ..ok_load.recovery
                    },
                    ..ok_load
                },
                healthy,
            ),
            (
                ok_context(),
                Load {
                    recovery_allowed: false,
                    ..ok_load
                },
                healthy,
            ),
            (
                ok_context(),
                ok_load,
                learning_window(63, Duration::from_millis(8)),
            ),
            (ok_context(), ok_load, backlogged),
            (ok_context(), ok_load, aged),
            (ok_context(), ok_load, slow_persist),
            (ok_context(), ok_load, busy_fast_window()),
        ];
        for (index, (context, load, window)) in IntoIterator::into_iter(cases).enumerate() {
            let second = 10 + (index * BASELINE_WINDOWS) as u64;
            for i in 0..BASELINE_WINDOWS - 1 {
                learn(&mut shadow, second + i as u64, healthy);
            }
            assert_eq!(shadow.recalibration_windows, BASELINE_WINDOWS - 1);
            shadow.evaluate(second + BASELINE_WINDOWS as u64 - 1, window, context, load);
            assert_eq!(shadow.recalibration_windows, 0);
            assert_eq!(shadow.baseline.as_ref().unwrap().learned, old);
        }
        learn(&mut shadow, 500, healthy);
        shadow.skip("missing_window");
        assert_eq!(shadow.recalibration_windows, 0);
        shadow.decisions.cap = 90.0;
        learn(&mut shadow, 501, healthy);
        assert_eq!(shadow.recalibration_windows, 0);
    }

    #[test]
    fn test_raft_io_batch_shadow_deduplicates_stalled_batch() {
        let mut decisions = Decisions::default();
        let load = mixed_load();
        for second in 1..=INITIAL_GRANT_SECONDS {
            decide(&mut decisions, second, &load, healthy());
        }
        let cut_at = INITIAL_GRANT_SECONDS + BAD_WINDOWS;
        for second in INITIAL_GRANT_SECONDS + 1..cut_at {
            decide(&mut decisions, second, &load, high(Some(19)));
        }
        assert_eq!(
            decide(&mut decisions, cut_at, &load, high(Some(19))),
            "would_cut"
        );
        assert_eq!(
            decide(&mut decisions, cut_at + CUT_INTERVAL, &load, high(Some(19))),
            "same_stalled_batch"
        );
        assert_eq!(
            decide(
                &mut decisions,
                cut_at + CUT_INTERVAL + 1,
                &load,
                high(Some(20))
            ),
            "would_cut"
        );
        assert_eq!(decisions.cap, 81.0);
    }
    #[test]
    fn test_sparse_recovery_counts_source_seconds_and_requires_real_samples() {
        for batches in [1, 16] {
            let mut shadow = baseline_ready_shadow();
            let mut load = mixed_load();
            load.grant = 90.0;
            load.queued = true;
            let mut probes = 0;
            for second in 1..=20 {
                let result = shadow.evaluate(
                    second,
                    learning_window(batches, Duration::from_millis(1)),
                    WindowContext::default(),
                    load,
                );
                probes += usize::from(result == "would_probe");
            }
            assert_eq!(probes > 0, batches == 16);
        }
    }

    #[test]
    fn test_queue_neutral_window_cannot_earn_a_fast_probe() {
        let mut shadow = baseline_ready_shadow();
        shadow.decisions.cap = f64::INFINITY;
        let mut load = mixed_load();
        load.grant = 100.0;
        load.demand = 100.0;
        for second in 1..=30 {
            shadow.evaluate(
                second,
                learning_window(128, Duration::from_millis(1)),
                WindowContext::default(),
                load,
            );
        }
        shadow.decisions.cap = 50.0;
        load.grant = 50.0;
        load.demand = 100.0;
        let mut probe = None;
        for second in 31..=40 {
            let mut window = learning_window(128, Duration::from_millis(1));
            if second == 34 {
                window.selected_queue_age = shadow.baseline.as_ref().unwrap().high() * 3;
            }
            if shadow.evaluate(second, window, WindowContext::default(), load) == "would_probe" {
                probe = Some(shadow.cap());
            }
        }
        assert_eq!(probe, Some(52.5));
    }
    #[test]
    fn test_wait_event_rolls_back_probe_before_a_batch_window_completes() {
        let mut shadow = Shadow::new(Arc::default());
        let now = Instant::now();
        let mut safety = Safety {
            memory: false,
            wal: false,
            wal_epoch: Some(2),
            learning_blocked: false,
            wal_snapshot: mixed_load().recovery.wal,
        };
        shadow.sample(now, Some(safety), mixed_load);
        shadow.decisions.cap = 105.0;
        shadow.decisions.recovery.begin_probe(0, 100.0, false);
        safety.wal_snapshot.as_mut().unwrap().wait_events = 1;
        shadow.sample(now + POLL_INTERVAL, Some(safety), mixed_load);
        assert_eq!(shadow.cap(), 100.0);
        assert!(shadow.decisions.recovery.probe_from().is_none());
        assert_eq!(shadow.decisions.next_change, ROLLBACK_DELAY);
    }
}
