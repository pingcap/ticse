// Copyright 2026 PingCAP, Inc.

//! Store-local Raft IO pressure evidence. The candidate cap is only published
//! as telemetry and never enters the live StoreLimiter policy.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use lazy_static::lazy_static;
use prometheus::{GaugeVec, IntCounterVec, register_gauge_vec, register_int_counter_vec};
use rfengine::{RaftIoBatchObserver, RaftIoBatchWindow, RaftIoInFlightBatch};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
const MAX_POLL_GAP: Duration = Duration::from_millis(400);
const WARMUP_SECONDS: u64 = 5;
const MIN_BATCHES: u64 = 64;
const BASELINE_WINDOWS: usize = 30;
const MAX_SPARSE_WINDOWS: u64 = 5;
const BUSY_FRACTION: f64 = 0.9;
const BAD_WINDOWS: u64 = 3;
const HEALTHY_SECONDS: u64 = 10;
const CUT_INTERVAL: u64 = 5;
const ROLLBACK_DELAY: u64 = 20;

lazy_static! {
    static ref STATE: GaugeVec = register_gauge_vec!(
        "tikv_tenant_store_limiter_raft_io_shadow_state",
        "Store-local batch evidence and hypothetical rate in native units.",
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
    pub demand: f64,
    pub competition: bool,
    pub bypass_budget: f64,
    pub effective_rate: f64,
    pub min_rate: f64,
}

#[derive(Clone, Copy)]
pub(super) struct Safety {
    pub memory: bool,
    pub wal: bool,
    pub wal_epoch: Option<u32>,
    pub wal_cuts: u64,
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
            safety.wal || previous.is_some_and(|previous| previous.wal_cuts != safety.wal_cuts);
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
    high: Duration,
    low: Duration,
}

impl Baseline {
    fn learn(samples: &mut [Duration; BASELINE_WINDOWS]) -> Self {
        samples.sort_unstable();
        let learned = (samples[14] + samples[15]) / 2;
        let jitter = samples[26].saturating_sub(learned);
        Self {
            learned,
            high: (learned * 2).max(learned + jitter * 3),
            low: learned.mul_f64(1.3).max(learned + jitter),
        }
    }
}

#[derive(Default)]
struct Sparse {
    window: RaftIoBatchWindow,
    seconds: u64,
    competition: bool,
}

struct Evidence {
    seconds: u64,
    overloaded: bool,
    healthy: bool,
    stalled_batch: Option<u64>,
}

struct Decisions {
    bad: u64,
    healthy: u64,
    last_grant: f64,
    anchor: Option<f64>,
    cap: f64,
    probe_from: Option<f64>,
    next_change: u64,
    last_stalled_batch: Option<u64>,
}

impl Default for Decisions {
    fn default() -> Self {
        Self {
            bad: 0,
            healthy: 0,
            last_grant: 0.0,
            anchor: None,
            cap: f64::INFINITY,
            probe_from: None,
            next_change: 0,
            last_stalled_batch: None,
        }
    }
}

impl Decisions {
    fn clear_streaks(&mut self) {
        self.bad = 0;
        self.healthy = 0;
        self.last_grant = 0.0;
        if self.cap.is_infinite() {
            self.anchor = None;
        }
    }

    fn evaluate(&mut self, second: u64, load: &Load, evidence: Evidence) -> &'static str {
        if evidence.overloaded && load.competition {
            self.healthy = 0;
            if self.cap.is_infinite() {
                let before_episode = self.anchor.unwrap_or(self.last_grant);
                self.anchor = Some(before_episode.max(load.grant));
            }
            self.bad = (self.bad + 1).min(BAD_WINDOWS);
            if self.bad < BAD_WINDOWS {
                return "high_evidence";
            }
            if evidence.stalled_batch.is_some() && evidence.stalled_batch == self.last_stalled_batch
            {
                return "same_stalled_batch";
            }
            if second < self.next_change {
                return "cooldown";
            }
            if let Some(previous) = self.probe_from.take() {
                self.cap = previous;
                self.next_change = second + ROLLBACK_DELAY;
                self.last_stalled_batch = evidence.stalled_batch;
                return "would_rollback";
            }
            let rate = load.grant.min(load.effective_rate).min(self.cap);
            let floor = load
                .min_rate
                .max(self.anchor.unwrap_or(load.grant) * 0.7)
                .max(load.bypass_budget / 0.9);
            let candidate = (rate * 0.9).max(floor);
            if candidate >= rate {
                return "at_floor";
            }
            self.cap = candidate;
            self.next_change = second + CUT_INTERVAL;
            self.last_stalled_batch = evidence.stalled_batch;
            return "would_cut";
        }

        self.bad = 0;
        self.last_grant = load.grant;
        if self.cap.is_infinite() {
            self.anchor = None;
        }
        if !evidence.healthy || load.demand <= load.min_rate {
            self.healthy = 0;
            return if evidence.overloaded {
                "no_competition"
            } else {
                "neutral"
            };
        }

        self.healthy += evidence.seconds;
        if self.cap.is_infinite() || self.healthy < HEALTHY_SECONDS || second < self.next_change {
            return "healthy";
        }
        self.healthy = 0;
        self.probe_from = None;
        if self.cap >= load.effective_rate || self.cap >= load.grant {
            self.cap = f64::INFINITY;
            self.anchor = None;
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
            sparse: Sparse::default(),
            decisions: Decisions::default(),
        }
    }

    pub fn sample(&mut self, now: Instant, safety: Option<Safety>, load: impl FnOnce() -> Load) {
        let elapsed = self
            .last_sample
            .map(|last| now.saturating_duration_since(last));
        if elapsed.is_some_and(|elapsed| elapsed < POLL_INTERVAL) {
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
            self.decisions = Decisions::default();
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
                    ("local_competition", f64::from(load.competition)),
                    ("local_grant_bytes_per_sec", load.grant),
                    ("bypass_budget_bytes_per_sec", load.bypass_budget),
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
        if context.wal {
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

        let stalled = context
            .oldest
            .filter(|(_, age)| *age > baseline.high * 4)
            .map(|(sequence, _)| sequence);
        let mut window_seconds = 1;
        if stalled.is_some() {
            // Ongoing stalls have no completed sample yet.
            self.sparse = Sparse::default();
        } else {
            if self.sparse.seconds != 0 && self.sparse.competition != load.competition {
                self.sparse = Sparse::default();
                self.decisions.clear_streaks();
            }
            window.merge(self.sparse.window);
            window_seconds += self.sparse.seconds;
            if window.batches() < MIN_BATCHES {
                if window_seconds >= MAX_SPARSE_WINDOWS {
                    return self.skip("insufficient_samples");
                }
                self.sparse = Sparse {
                    window,
                    seconds: window_seconds,
                    competition: load.competition,
                };
                return "collecting_samples";
            }
            self.sparse = Sparse::default();
        }
        let busy = window.busy_seconds() >= BUSY_FRACTION * window_seconds as f64;
        let backed_up = window.backlogged_batches != 0;
        let enough_batches = window.batches() >= MIN_BATCHES;
        let p95 = window.p95().filter(|_| enough_batches);
        let evidence = Evidence {
            seconds: window_seconds,
            overloaded: (busy || backed_up)
                && (stalled.is_some() || p95.is_some_and(|p| p > baseline.high)),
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
                seconds(self.baseline.as_ref().map(|b| b.high)),
            ),
            (
                "low_seconds",
                seconds(self.baseline.as_ref().map(|b| b.low)),
            ),
            ("bad_windows", self.decisions.bad as f64),
            ("healthy_seconds", self.decisions.healthy as f64),
            ("candidate_rate_bytes_per_sec", self.decisions.cap),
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

    fn mixed_load() -> Load {
        Load {
            active: 2,
            grant: 100.0,
            demand: 110.0,
            competition: true,
            bypass_budget: 5.0,
            effective_rate: f64::INFINITY,
            min_rate: 1.0,
        }
    }

    fn high(stalled_batch: Option<u64>) -> Evidence {
        Evidence {
            seconds: 1,
            overloaded: true,
            healthy: false,
            stalled_batch,
        }
    }

    #[test]
    fn test_raft_io_batch_shadow_thresholds_follow_local_jitter() {
        let mut observations = [Duration::from_millis(2); BASELINE_WINDOWS];
        observations[26..].fill(Duration::from_millis(3));
        let baseline = Baseline::learn(&mut observations);
        assert_eq!(baseline.learned, Duration::from_millis(2));
        assert_eq!(baseline.high, Duration::from_millis(5));
        assert_eq!(baseline.low, Duration::from_millis(3));
    }

    #[test]
    fn test_raft_io_batch_shadow_requires_sustained_local_competition() {
        let mut decisions = Decisions::default();
        let mut load = mixed_load();
        load.competition = false;
        for second in 1..=5 {
            assert_eq!(
                decisions.evaluate(second, &load, high(None)),
                "no_competition"
            );
        }
        load.competition = true;
        for second in 6..=7 {
            assert_eq!(
                decisions.evaluate(second, &load, high(None)),
                "high_evidence"
            );
        }
        let healthy = Evidence {
            seconds: 1,
            overloaded: false,
            healthy: true,
            stalled_batch: None,
        };
        assert_eq!(decisions.evaluate(8, &load, healthy), "healthy");
        assert!(decisions.cap.is_infinite());
        assert_eq!(decisions.evaluate(9, &load, high(None)), "high_evidence");
        assert_eq!(decisions.evaluate(10, &load, high(None)), "high_evidence");
        assert_eq!(decisions.evaluate(11, &load, high(None)), "would_cut");
        assert_eq!(decisions.cap, 90.0);
    }

    #[test]
    fn test_raft_io_batch_shadow_memory_protection_breaks_evidence() {
        let mut shadow = Shadow::new(Arc::default());
        let load = mixed_load();
        shadow.decisions.evaluate(1, &load, high(None));
        shadow.decisions.evaluate(2, &load, high(None));
        let mut context = WindowContext::default();
        context.observe(
            Some(Safety {
                memory: true,
                wal: false,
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
        assert!(shadow.decisions.cap.is_infinite());
        assert_eq!(
            shadow.decisions.evaluate(4, &load, high(None)),
            "high_evidence"
        );
    }

    #[test]
    fn test_raft_io_batch_shadow_deduplicates_stalled_batch() {
        let mut decisions = Decisions::default();
        let load = mixed_load();
        for second in 1..=2 {
            decisions.evaluate(second, &load, high(Some(19)));
        }
        assert_eq!(decisions.evaluate(3, &load, high(Some(19))), "would_cut");
        assert_eq!(
            decisions.evaluate(9, &load, high(Some(19))),
            "same_stalled_batch"
        );
        assert_eq!(decisions.evaluate(10, &load, high(Some(20))), "would_cut");
        assert_eq!(decisions.cap, 81.0);
    }
}
