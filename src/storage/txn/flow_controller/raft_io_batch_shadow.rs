// Copyright 2026 PingCAP, Inc.

//! Store-local Raft IO pressure evidence and candidate write limits.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use lazy_static::lazy_static;
use prometheus::{GaugeVec, IntCounterVec, register_gauge_vec, register_int_counter_vec};
use rfengine::{RaftIoBatchObserver, RaftIoBatchWindow, RaftIoInFlightBatch};

use crate::storage::config::{
    TENANT_RAFT_IO_DEFAULT_HIGH_JITTER_MULTIPLIER, TENANT_RAFT_IO_DEFAULT_MIN_ANCHOR_RATE_RATIO,
};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const MAX_POLL_GAP: Duration = Duration::from_millis(400);
const WARMUP_SECONDS: u64 = 5;
const MIN_BATCHES: u64 = 64;
const BASELINE_WINDOWS: usize = 30;
const MAX_SPARSE_WINDOWS: u64 = 5;
const BUSY_FRACTION: f64 = 0.9;
const MODERATE_BUSY_FRACTION: f64 = 0.95;
const MODERATE_WINDOWS: usize = 5;
const MODERATE_REQUIRED: usize = 4;
const BAD_WINDOWS: u64 = 3;
const INITIAL_GRANT_SECONDS: u64 = 5;
const HEALTHY_SECONDS: u64 = 10;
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
}

pub(super) struct Load {
    pub active: usize,
    pub grant: f64,
    /// Offered prepared bytes per second, measured before admission.
    pub demand: f64,
    pub competition: bool,
    /// Dominant tenant during local competition with actual recent grants.
    pub dominant_granting: Option<u32>,
    /// A bounded group of heavy local writers with lighter traffic alongside
    /// it.
    pub multi: Option<MultiAttribution>,
    /// Whether local prepared writes are still waiting for admission.
    pub queued: bool,
    pub bypass_budget: f64,
    /// The independent memory and WAL ceiling before applying the IO cap.
    pub safety_rate: f64,
    /// Whether `safety_rate` is the WAL cap. That cap is a controller, not a
    /// hard resource bound, so a Store may take over when it is not relieving
    /// the pressure. Memory protection keeps its veto.
    pub safety_wal: bool,
    pub min_rate: f64,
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

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Competition {
    #[default]
    None,
    Single,
    Multi(Cohort),
}

impl Competition {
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
    /// WAL reuse congestion: low headroom, or a cut happened in the window.
    /// Guard and rotation stalls are a poor sample of the healthy path.
    pub wal: bool,
    /// Whether this sample's pressure decision belongs to the independent WAL
    /// controller. Without it no WAL cap can relieve the congestion, so a
    /// learned baseline must judge the physical batches instead of deferring.
    pub defer_to_wal: bool,
    pub wal_epoch: Option<u32>,
    pub wal_cuts: u64,
    pub learning_blocked: bool,
}

#[derive(Default)]
struct WindowContext {
    invalid: bool,
    memory: bool,
    wal: bool,
    defer_to_wal: bool,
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
        let cut = previous.is_some_and(|previous| previous.wal_cuts != safety.wal_cuts);
        let congested = safety.wal || cut;
        self.wal |= congested;
        // Pair the conditions per sample. Accumulating them separately could
        // defer a window in which WAL congestion and an owning controller never
        // overlapped, for example across an online switch change.
        self.defer_to_wal |= congested && safety.defer_to_wal;
        self.learning_blocked |= safety.learning_blocked
            || safety.wal_epoch.is_none()
            || previous.is_some_and(|previous| previous.wal_epoch != safety.wal_epoch);
        if let Some(batch) = inflight.filter(|batch| batch.ordinary)
            && self.oldest.is_none_or(|(_, age)| batch.age > age)
        {
            self.oldest = Some((batch.sequence, batch.age));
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

    fn high(&self, jitter_multiplier: f64) -> Duration {
        (self.learned * 2).max(self.learned + self.jitter.mul_f64(jitter_multiplier))
    }
}

#[derive(Default)]
struct Sparse {
    window: RaftIoBatchWindow,
    seconds: u64,
    competition: Competition,
}

struct Evidence {
    seconds: u64,
    overloaded: bool,
    severe_batch: bool,
    moderate_batch: Option<bool>,
    healthy: bool,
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

#[derive(Clone, Copy, Eq, PartialEq)]
enum GrantSource {
    Single(u32),
    Multi(Cohort),
}

struct GrantHistory {
    source: GrantSource,
    first: u64,
    last: u64,
}

struct Decisions {
    bad: u64,
    healthy: u64,
    recovering_nonbinding: bool,
    grant_history: Option<GrantHistory>,
    competition: Competition,
    limited_cohort: Option<Cohort>,
    anchor: Option<f64>,
    min_anchor_rate_ratio: f64,
    other_rate_floor: f64,
    cap: f64,
    probe_from: Option<f64>,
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
            recovering_nonbinding: false,
            grant_history: None,
            competition: Competition::None,
            limited_cohort: None,
            anchor: None,
            min_anchor_rate_ratio: TENANT_RAFT_IO_DEFAULT_MIN_ANCHOR_RATE_RATIO,
            other_rate_floor: 0.0,
            cap: f64::INFINITY,
            probe_from: None,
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
        self.bad = 0;
        self.healthy = 0;
        self.grant_history = None;
        self.moderate = Moderate::default();
    }

    fn observe_grant(&mut self, second: u64, source: Option<GrantSource>) {
        let Some(source) = source else {
            self.grant_history = None;
            return;
        };
        if let Some(history) = &mut self.grant_history
            && history.source == source
            && second == history.last + 1
        {
            history.last = second;
        } else {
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
        if let Some(multi) = load.multi
            && self.limited_cohort == Some(multi.cohort)
        {
            return Competition::Multi(multi.cohort);
        }
        if load.competition {
            return Competition::Single;
        }
        match load.multi {
            Some(multi) if multi.grants_qualified => Competition::Multi(multi.cohort),
            _ => Competition::None,
        }
    }

    fn observe_load(&mut self, second: u64, load: &Load, competition: Competition) {
        if self.competition != competition
            && (self.competition.cohort().is_some() || competition.cohort().is_some())
        {
            self.clear_streaks();
        }
        self.competition = competition;
        let source = match competition {
            Competition::None => None,
            Competition::Single => load.dominant_granting.map(GrantSource::Single),
            Competition::Multi(cohort) => load
                .multi
                .filter(|multi| multi.grants_qualified)
                .map(|_| GrantSource::Multi(cohort)),
        };
        self.observe_grant(second, source);
    }

    fn evaluate(&mut self, second: u64, load: &Load, evidence: Evidence) -> &'static str {
        let competition = self.competition(load);
        let cohort = competition.cohort();
        self.other_rate_floor = load.min_rate.max(competition.bypass_budget(load) / 0.9);
        let competing = competition != Competition::None;
        let hard = evidence.overloaded && competing;
        let moderate = if let Some(qualified) = evidence.moderate_batch
            && self.cap.is_finite()
            && self.cap < load.safety_rate
            && competing
            && !evidence.healthy
            && self.probe_from.is_none()
        {
            self.moderate.observe(second, qualified && load.queued)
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
            if let Some(previous) = self.probe_from.take()
                && previous < load.safety_rate
            {
                self.cap = previous;
                self.next_change = second + ROLLBACK_DELAY;
                self.last_stalled_batch = evidence.stalled_batch;
                self.moderate = Moderate::default();
                return "would_rollback";
            }
            // A new attribution needs fresh grant history before making a cut.
            // Rolling back a probe only restores the previous stable rate.
            if cohort != self.limited_cohort && self.grant_history_seconds() < INITIAL_GRANT_SECONDS
            {
                return "awaiting_grant_history";
            }
            // A first cut still requires a grant below independent safety,
            // unless that safety is the WAL cap and the WAL controller is no
            // longer relieving the pressure: the Store must then be able to
            // take over. The cut still starts from `rate` below, which keeps
            // that cap in the budget. An existing cap can become nonbinding
            // when safety contracts; fresh physical pressure after the safety
            // veto clears may tighten it from the lower, effective rate.
            if self.cap.is_infinite()
                && load.safety_rate.is_finite()
                && load.grant >= load.safety_rate
                && !load.safety_wal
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
            self.limited_cohort = cohort;
            self.anchor = Some(anchor);
            self.next_change = second + CUT_INTERVAL;
            self.last_stalled_batch = evidence.stalled_batch;
            self.last_cut_factor = cut_factor;
            self.last_cut_moderate = !hard;
            self.moderate = Moderate::default();
            return "would_cut";
        }

        self.bad = 0;
        if !evidence.healthy || (!load.queued && load.demand <= load.min_rate) {
            self.healthy = 0;
            return if evidence.overloaded {
                "no_competition"
            } else {
                "neutral"
            };
        }

        // A grant already limited by this cap cannot show it is safe to remove.
        let safety_binding = self.cap >= load.safety_rate;
        if self.cap.is_finite() && safety_binding && load.queued {
            self.healthy = 0;
            return "safety_binding";
        }
        let nonbinding = !load.queued && (safety_binding || load.demand < self.cap * 0.9);
        if nonbinding != self.recovering_nonbinding {
            self.healthy = 0;
            self.recovering_nonbinding = nonbinding;
        }
        self.healthy = (self.healthy + evidence.seconds).min(HEALTHY_SECONDS);
        if self.cap.is_infinite() || self.healthy < HEALTHY_SECONDS || second < self.next_change {
            return "healthy";
        }
        self.healthy = 0;
        self.probe_from = None;
        self.moderate = Moderate::default();
        if nonbinding {
            self.cap = f64::INFINITY;
            self.anchor = None;
            self.limited_cohort = None;
            return "would_release";
        }
        self.probe_from = Some(self.cap);
        self.cap *= 1.05;
        self.next_change = second + CUT_INTERVAL;
        "would_probe"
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
    baseline: Option<Baseline>,
    high_jitter_multiplier: f64,
    sparse: Sparse,
    decisions: Decisions,
}

impl Shadow {
    pub fn new(source: Arc<RaftIoBatchObserver>) -> Self {
        for decision in [
            "would_cut",
            "would_probe",
            "would_rollback",
            "would_release",
        ] {
            DECISIONS.with_label_values(&[decision]);
        }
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
            baseline: None,
            high_jitter_multiplier: TENANT_RAFT_IO_DEFAULT_HIGH_JITTER_MULTIPLIER,
            sparse: Sparse::default(),
            decisions: Decisions::default(),
        }
    }

    /// Returns the current candidate limit in prepared bytes per second.
    pub fn cap(&self) -> f64 {
        self.decisions.cap
    }

    /// Starts a fresh control episode while retaining the learned baseline.
    pub fn reset_decisions(&mut self) {
        self.decisions.reset();
        self.sparse = Sparse::default();
        self.context.invalid = true;
        self.publish_decisions();
    }

    /// Applies validated tuning without changing the current rate limit.
    pub fn update_tuning(
        &mut self,
        high_jitter_multiplier: Option<f64>,
        min_anchor_rate_ratio: Option<f64>,
    ) {
        if let Some(multiplier) = high_jitter_multiplier
            && multiplier != self.high_jitter_multiplier
        {
            self.high_jitter_multiplier = multiplier;
            // Do not combine windows judged against different thresholds.
            self.sparse = Sparse::default();
            self.decisions.clear_streaks();
            self.context.invalid = true;
        }
        if let Some(ratio) = min_anchor_rate_ratio {
            self.decisions.min_anchor_rate_ratio = ratio;
        }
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
            self.baseline = None;
            self.sparse = Sparse::default();
            self.decisions.reset();
            self.publish_decisions();
        }

        // Safety at the boundary also vetoes a decision about the closed
        // window. Do not move the current batch's age into a previous window.
        self.context.observe(safety, self.previous_safety, None);
        self.context.invalid |= elapsed.is_some_and(|elapsed| elapsed > MAX_POLL_GAP);
        if self.second != Some(snapshot.second) {
            let context = std::mem::take(&mut self.context);
            let reason = if !context.invalid && self.second == snapshot.second.checked_sub(1) {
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
                    ("window_busy_seconds", closed.busy_seconds()),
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
        self.sparse = Sparse::default();
        self.decisions.clear_streaks();
        reason
    }

    fn evaluate(
        &mut self,
        second: u64,
        mut window: RaftIoBatchWindow,
        context: WindowContext,
        load: Load,
    ) -> &'static str {
        if context.memory {
            return self.skip("memory_protection");
        }
        // A congested WAL window never teaches the baseline: guard and rotation
        // stalls do not price the healthy path. Repeated WAL cuts keep the
        // latency signal unavailable until the baseline exists, so this gate
        // alone can keep the feedback inactive.
        if context.wal && self.baseline.is_none() {
            return self.skip("wal_learning_blocked");
        }
        // Defer the pressure decision while an independent WAL controller owns
        // the congestion. Without one, nothing can relieve it and the physical
        // batches must judge it instead.
        if context.defer_to_wal {
            return self.skip("wal_protection");
        }
        let Some(baseline) = &self.baseline else {
            let ordinary = window.batches();
            if second < self.started + WARMUP_SECONDS
                || context.learning_blocked
                || load.active > 1
                || window.small_batches() < MIN_BATCHES
                || window.small_batches() * 10 < ordinary * 9
                || window.special_batches != 0
                || !selection_queue_quiet(&window)
                || window.busy_seconds() >= BUSY_FRACTION
            {
                return "baseline_unqualified";
            }
            self.baseline_samples[self.learned_windows] = window.small_p95().unwrap();
            self.learned_windows += 1;
            if self.learned_windows == BASELINE_WINDOWS {
                self.baseline = Some(Baseline::learn(&mut self.baseline_samples));
                return "baseline_ready";
            }
            return "baseline_learning";
        };

        let competition = self.decisions.competition(&load);
        if self.sparse.seconds != 0 && self.sparse.competition != competition {
            self.sparse = Sparse::default();
            self.decisions.clear_streaks();
        }
        self.decisions.observe_load(second, &load, competition);
        let high = baseline.high(self.high_jitter_multiplier);
        let stalled = context
            .oldest
            .filter(|(_, age)| *age > high * 4)
            .map(|(sequence, _)| sequence);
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
                    return self.skip("insufficient_samples");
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
        let evidence = Evidence {
            seconds: window_seconds,
            overloaded: (busy || backed_up) && (stalled.is_some() || p95.is_some_and(|p| p > high)),
            // A long in-flight age alone does not choose the faster cut.
            severe_batch: p95.is_some_and(|p| p >= high * 2),
            moderate_batch: p95
                .filter(|_| window_seconds == 1)
                .map(|p| busy_seconds >= MODERATE_BUSY_FRACTION && p > baseline.low),
            healthy: !busy
                && selection_queue_quiet(&window)
                && stalled.is_none()
                && p95.is_some_and(|p| p <= baseline.low),
            stalled_batch: stalled,
        };
        self.decisions.evaluate(second, &load, evidence)
    }

    fn publish_decisions(&self) {
        for (field, value) in [
            ("baseline_windows", self.learned_windows as f64),
            (
                "baseline_seconds",
                seconds(self.baseline.as_ref().map(|b| b.learned)),
            ),
            (
                "high_seconds",
                seconds(
                    self.baseline
                        .as_ref()
                        .map(|b| b.high(self.high_jitter_multiplier)),
                ),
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
            ("high_jitter_multiplier", self.high_jitter_multiplier),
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
            competition: true,
            dominant_granting: Some(1),
            multi: None,
            queued: false,
            bypass_budget: 5.0,
            safety_rate: f64::INFINITY,
            safety_wal: false,
            min_rate: 1.0,
        }
    }

    fn high(stalled_batch: Option<u64>) -> Evidence {
        Evidence {
            seconds: 1,
            overloaded: true,
            severe_batch: false,
            moderate_batch: None,
            healthy: false,
            stalled_batch,
        }
    }

    fn healthy() -> Evidence {
        Evidence {
            seconds: 1,
            overloaded: false,
            severe_batch: false,
            moderate_batch: None,
            healthy: true,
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
    fn test_raft_io_batch_shadow_thresholds_follow_local_jitter() {
        let mut observations = [Duration::from_millis(2); BASELINE_WINDOWS];
        observations[26..].fill(Duration::from_millis(3));
        let baseline = Baseline::learn(&mut observations);
        assert_eq!(baseline.learned, Duration::from_millis(2));
        assert_eq!(
            baseline.high(TENANT_RAFT_IO_DEFAULT_HIGH_JITTER_MULTIPLIER),
            Duration::from_millis(5)
        );
        assert_eq!(baseline.low, Duration::from_millis(3));
    }

    #[test]
    fn test_raft_io_batch_shadow_retunes_threshold_without_relearning_or_resetting_cap() {
        let mut shadow = Shadow::new(Arc::default());
        let mut observations = [Duration::from_millis(2); BASELINE_WINDOWS];
        observations[26..].fill(Duration::from_millis(4));
        shadow.baseline = Some(Baseline::learn(&mut observations));
        shadow.learned_windows = BASELINE_WINDOWS;
        shadow.sparse.seconds = 2;
        shadow.decisions.cap = 90.0;
        shadow.decisions.anchor = Some(100.0);
        shadow.decisions.bad = 2;
        shadow.decisions.healthy = 8;
        shadow.decisions.next_change = 6;
        shadow
            .decisions
            .observe_grant(1, Some(GrantSource::Single(1)));

        shadow.update_tuning(Some(1.5), None);
        let baseline = shadow.baseline.as_ref().unwrap();
        assert_eq!(
            baseline.high(shadow.high_jitter_multiplier),
            Duration::from_millis(5)
        );
        assert_eq!(baseline.low, Duration::from_millis(4));
        assert_eq!(shadow.learned_windows, BASELINE_WINDOWS);
        assert_eq!(shadow.sparse.seconds, 0);
        assert!(shadow.context.invalid);
        assert_eq!(shadow.decisions.bad, 0);
        assert_eq!(shadow.decisions.healthy, 0);
        assert!(shadow.decisions.grant_history.is_none());
        assert_eq!(shadow.cap(), 90.0);
        assert_eq!(shadow.decisions.anchor, Some(100.0));
        assert_eq!(shadow.decisions.next_change, 6);
    }

    #[test]
    fn test_raft_io_batch_shadow_retunes_floor_only_for_next_pressure_cut() {
        let mut shadow = Shadow::new(Arc::default());
        shadow.decisions.cap = 70.0;
        shadow.decisions.anchor = Some(100.0);
        shadow.decisions.bad = BAD_WINDOWS - 1;
        let mut load = mixed_load();
        load.min_rate = 66.0;
        load.bypass_budget = 58.5;
        assert_eq!(shadow.decisions.evaluate(1, &load, high(None)), "at_floor");

        shadow.update_tuning(None, Some(0.60));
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
        load.competition = false;
        load.dominant_granting = None;
        for second in 1..=5 {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "no_competition"
            );
        }
        load.competition = true;
        load.dominant_granting = Some(1);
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
    fn test_raft_io_batch_shadow_takes_over_a_non_relieving_wal_budget() {
        let mut load = mixed_load();
        load.safety_rate = 78.0;
        load.safety_wal = true;
        load.grant = 78.0;

        // The WAL cap binds the effective budget, so the Store starts its own
        // cap from it instead of being vetoed as an unrelated safety cap.
        let mut decisions = Decisions::default();
        let mut outcome = "high_evidence";
        for second in 1..=12 {
            outcome = decide(&mut decisions, second, &load, high(None));
            if outcome == "would_cut" {
                break;
            }
        }
        assert_eq!(outcome, "would_cut");
        assert!(decisions.cap < 78.0);
        assert!(decisions.cap >= decisions.rate_floor(78.0));
    }

    #[test]
    fn test_raft_io_batch_shadow_memory_protection_wins_over_a_wal_switch() {
        let mut shadow = baseline_ready_shadow();
        shadow.decisions.bad = BAD_WINDOWS;
        let before = Safety {
            memory: false,
            wal: false,
            defer_to_wal: false,
            wal_epoch: Some(1),
            wal_cuts: 0,
            learning_blocked: false,
        };
        // Memory protection owns the decision while the WAL switch changes
        // inside the window; no deferral state leaks either way.
        let mut context = WindowContext::default();
        for defer_to_wal in [true, false] {
            context.observe(
                Some(Safety {
                    memory: true,
                    defer_to_wal,
                    ..before
                }),
                Some(before),
                None,
            );
        }
        assert_eq!(
            shadow.evaluate(
                BAD_WINDOWS,
                RaftIoBatchWindow::default(),
                context,
                mixed_load()
            ),
            "memory_protection"
        );
        assert_eq!(shadow.decisions.bad, 0);
        assert_eq!(shadow.cap(), 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_keeps_the_first_cut_veto_for_a_resource_bound() {
        let mut load = mixed_load();
        load.safety_rate = 78.0;
        load.safety_wal = false;
        load.grant = 78.0;

        // Memory protection is a resource bound, not a controller: the Store
        // must keep deferring its first cut while that cap limits traffic.
        // `safety_wal` is also false when the WAL and memory caps tie, which
        // the policy test pins separately.
        let mut decisions = Decisions::default();
        let mut outcome = "";
        for second in 1..=12 {
            outcome = decide(&mut decisions, second, &load, high(None));
        }
        // The first seconds build the required grant history before the veto
        // decides, so only the settled outcome is asserted.
        assert_eq!(outcome, "safety_binding");
        assert!(decisions.cap.is_infinite());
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
        load.dominant_granting = Some(2);
        for second in BAD_WINDOWS + 1..=BAD_WINDOWS + INITIAL_GRANT_SECONDS {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "awaiting_grant_history"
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

    fn multi_load(cohort: Cohort) -> Load {
        Load {
            active: usize::from(cohort.size()) + 1,
            competition: false,
            dominant_granting: None,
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
        assert_eq!(decisions.limited_cohort, Some(cohort));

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
            assert_eq!(decide(&mut decisions, second, &load, healthy()), "healthy");
        }
        assert_eq!(
            decide(
                &mut decisions,
                recovery_start + HEALTHY_SECONDS - 1,
                &load,
                healthy(),
            ),
            "would_release"
        );
        assert!(decisions.cap.is_infinite());
        assert_eq!(decisions.limited_cohort, None);
    }

    #[test]
    fn test_raft_io_batch_shadow_requalifies_replacement_cohort_before_cutting() {
        let original = Cohort::Pair([1, 2]);
        let replacement = Cohort::Triple([2, 3, 4]);
        let mut decisions = Decisions {
            cap: 90.0,
            anchor: Some(100.0),
            limited_cohort: Some(original),
            ..Decisions::default()
        };
        let load = multi_load(replacement);
        for second in 1..=INITIAL_GRANT_SECONDS {
            assert_ne!(
                decide(&mut decisions, second, &load, high(None)),
                "would_cut"
            );
            assert_eq!(decisions.limited_cohort, Some(original));
            assert_eq!(decisions.cap, 90.0);
        }
        assert_eq!(
            decide(&mut decisions, INITIAL_GRANT_SECONDS + 1, &load, high(None)),
            "would_cut"
        );
        assert_eq!(decisions.limited_cohort, Some(replacement));
        assert_eq!(decisions.cap, 81.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_rolls_back_probe_before_requalifying_cohort() {
        let original = Cohort::Pair([1, 2]);
        let replacement = Cohort::Pair([2, 3]);
        let mut decisions = Decisions {
            cap: 94.5,
            probe_from: Some(90.0),
            anchor: Some(100.0),
            limited_cohort: Some(original),
            ..Decisions::default()
        };
        let load = multi_load(replacement);
        for second in 1..BAD_WINDOWS {
            assert_eq!(
                decide(&mut decisions, second, &load, high(None)),
                "high_evidence"
            );
        }
        assert_eq!(
            decide(&mut decisions, BAD_WINDOWS, &load, high(None)),
            "would_rollback"
        );
        assert_eq!(decisions.cap, 90.0);
        assert_eq!(decisions.limited_cohort, Some(original));
    }

    #[test]
    fn test_raft_io_batch_shadow_probes_with_queued_demand_and_rolls_back() {
        let mut decisions = Decisions {
            cap: 90.0,
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.safety_rate = 100.0;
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

        for second in HEALTHY_SECONDS + 1..HEALTHY_SECONDS + CUT_INTERVAL {
            decisions.evaluate(second, &load, high(None));
        }
        assert_eq!(
            decisions.evaluate(HEALTHY_SECONDS + CUT_INTERVAL, &load, high(None)),
            "would_rollback"
        );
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
        decisions.probe_from = Some(100.0);
        for second in 7..=12 {
            assert_eq!(decisions.evaluate(second, &load, moderate(true)), "neutral");
        }
        assert_eq!(decisions.cap, 105.0);
        assert_eq!(decisions.probe_from, Some(100.0));
        assert_eq!(decisions.moderate.qualified(), 0);
    }

    #[test]
    fn test_raft_io_batch_shadow_moderate_yields_to_a_pending_hard_cut() {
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
    fn test_raft_io_batch_shadow_releases_after_sustained_nonbinding_health() {
        let mut decisions = Decisions {
            cap: 90.0,
            ..Decisions::default()
        };
        let mut load = mixed_load();
        load.safety_rate = 80.0;
        load.queued = true;
        assert_eq!(decisions.evaluate(1, &load, healthy()), "safety_binding");
        load.queued = false;
        for second in 2..=HEALTHY_SECONDS {
            assert_eq!(decisions.evaluate(second, &load, healthy()), "healthy");
        }
        assert_eq!(
            decisions.evaluate(HEALTHY_SECONDS + 1, &load, healthy()),
            "would_release"
        );
        assert!(decisions.cap.is_infinite());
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
                defer_to_wal: false,
                wal_epoch: Some(1),
                wal_cuts: 0,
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

    fn wal_safety(before: Safety, wal: bool, defer_to_wal: bool) -> Safety {
        Safety {
            wal,
            defer_to_wal,
            ..before
        }
    }

    #[test]
    fn test_raft_io_batch_shadow_wal_controller_defers_pressure_windows() {
        let mut load = mixed_load();
        load.safety_rate = 80.0;
        load.grant = 78.0;
        let before = Safety {
            memory: false,
            wal: false,
            defer_to_wal: false,
            wal_epoch: Some(1),
            wal_cuts: 0,
            learning_blocked: false,
        };
        // Low headroom and a WAL cut both mark a window as congested.
        for safety in [
            wal_safety(before, true, true),
            Safety {
                wal_cuts: 1,
                ..wal_safety(before, false, true)
            },
        ] {
            let mut shadow = baseline_ready_shadow();
            for second in 1..BAD_WINDOWS {
                shadow.decisions.evaluate(second, &load, high(None));
            }
            let mut context = WindowContext::default();
            context.observe(Some(safety), Some(before), None);
            assert_eq!(
                shadow.evaluate(
                    BAD_WINDOWS,
                    RaftIoBatchWindow::default(),
                    context,
                    mixed_load(),
                ),
                "wal_protection"
            );
            assert_eq!(shadow.decisions.bad, 0);
            assert_eq!(shadow.cap(), 90.0);
            for second in BAD_WINDOWS + 1..BAD_WINDOWS * 2 {
                assert_eq!(
                    shadow.decisions.evaluate(second, &load, high(None)),
                    "high_evidence"
                );
            }
            assert_eq!(
                shadow
                    .decisions
                    .evaluate(BAD_WINDOWS * 2, &load, high(None)),
                "would_cut"
            );
        }
    }

    #[test]
    fn test_raft_io_batch_shadow_wal_learning_blocked_until_baseline_ready() {
        let before = Safety {
            memory: false,
            wal: false,
            defer_to_wal: false,
            wal_epoch: Some(1),
            wal_cuts: 0,
            learning_blocked: false,
        };
        for safety in [
            wal_safety(before, true, true),
            wal_safety(before, true, false),
            Safety {
                wal_cuts: 1,
                ..before
            },
        ] {
            // A cold baseline cannot be learned through a congested window,
            // whether or not a WAL controller owns it.
            let mut shadow = Shadow::new(Arc::default());
            let mut context = WindowContext::default();
            context.observe(Some(safety), Some(before), None);
            assert_eq!(
                shadow.evaluate(1, RaftIoBatchWindow::default(), context, mixed_load()),
                "wal_learning_blocked"
            );
        }
    }

    #[test]
    fn test_raft_io_batch_shadow_judges_pressure_without_a_wal_controller() {
        let before = Safety {
            memory: false,
            wal: false,
            defer_to_wal: false,
            wal_epoch: Some(1),
            wal_cuts: 0,
            learning_blocked: false,
        };
        // Congested, but no controller owns it: the learned baseline evaluates.
        let mut shadow = baseline_ready_shadow();
        let mut context = WindowContext::default();
        context.observe(Some(wal_safety(before, true, false)), Some(before), None);
        assert_eq!(
            shadow.evaluate(1, RaftIoBatchWindow::default(), context, mixed_load()),
            "collecting_samples"
        );
    }

    #[test]
    fn test_raft_io_batch_shadow_wal_switch_boundary_does_not_defer() {
        let before = Safety {
            memory: false,
            wal: false,
            defer_to_wal: false,
            wal_epoch: Some(1),
            wal_cuts: 0,
            learning_blocked: false,
        };
        // The switch turned on only after the congestion ended: the two
        // conditions never overlapped in one sample, so the window must not
        // defer even though both findings exist.
        let congested_without_owner = wal_safety(before, true, false);
        let owned_without_congestion = wal_safety(before, false, true);
        let mut context = WindowContext::default();
        context.observe(Some(congested_without_owner), Some(before), None);
        context.observe(
            Some(owned_without_congestion),
            Some(congested_without_owner),
            None,
        );
        assert!(context.wal);
        assert!(!context.defer_to_wal);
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
}
