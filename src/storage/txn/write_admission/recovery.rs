// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Slow-source validation for upward probes after Store memtable regulation.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

use super::controller::{LSM_MAX_AGE, Sample};

const SETTLE: Duration = Duration::from_secs(20);
const OBSERVATIONS: usize = 3;
// Keep room for writes already admitted and for the usage collector's lag.
// Cost is deliberately not interpreted as memtable bytes.
const MAX_PROJECTED_RATIO: f64 = 0.8;

/// Current upward-probe gate. Reasons are bounded metric labels.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Block {
    #[default]
    Disabled,
    Stale,
    LsmPressure,
    Settling,
    LsmEpochs,
    MemtableHeadroom,
    Memory,
    MemoryRecovery,
    Apply,
    Io,
    NoDemand,
    OldGrants,
    Confirming,
    Ready,
}

impl Block {
    /// Complete bounded set of current recovery-gate metric labels.
    pub const ALL: [Self; 14] = [
        Self::Disabled,
        Self::Stale,
        Self::LsmPressure,
        Self::Settling,
        Self::LsmEpochs,
        Self::MemtableHeadroom,
        Self::Memory,
        Self::MemoryRecovery,
        Self::Apply,
        Self::Io,
        Self::NoDemand,
        Self::OldGrants,
        Self::Confirming,
        Self::Ready,
    ];

    /// Stable, low-cardinality label for this gate.
    pub fn label(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Stale => "stale_lsm",
            Self::LsmPressure => "lsm_pressure",
            Self::Settling => "settling",
            Self::LsmEpochs => "lsm_epochs",
            Self::MemtableHeadroom => "memtable_headroom",
            Self::Memory => "process_memory",
            Self::MemoryRecovery => "confirming_memory",
            Self::Apply => "apply",
            Self::Io => "raft_io",
            Self::NoDemand => "no_demand",
            Self::OldGrants => "old_grants",
            Self::Confirming => "confirming_io",
            Self::Ready => "ready",
        }
    }
}

/// Once LSM has cut R, every later increase must validate the slow source.
/// Request-level tenant activation does not invalidate these observations.
pub struct Recovery {
    pub enabled: bool,
    pub blocked: Block,
    pub attempts: u64,
    pub confirmed: u64,
    pub interrupted: u64,
    pub pending: bool,
    pub before_rate: f64,
    pub probe_rate: f64,
    pub validated_rate: Option<f64>,
    samples: VecDeque<(Instant, f64)>,
    last_generation: u64,
    epochs_after_action: u64,
    action_at: Instant,
    retired_at: Option<Instant>,
}

impl Recovery {
    /// Create an unarmed guard; observing pressure never allocates credit.
    pub fn new(now: Instant) -> Self {
        Self {
            enabled: false,
            blocked: Block::Disabled,
            attempts: 0,
            confirmed: 0,
            interrupted: 0,
            pending: false,
            before_rate: 0.0,
            probe_rate: 0.0,
            validated_rate: None,
            samples: VecDeque::with_capacity(OBSERVATIONS),
            last_generation: 0,
            epochs_after_action: 0,
            action_at: now,
            retired_at: None,
        }
    }

    /// Observe each producer epoch once; repeated fast ticks cannot validate
    /// either a trend or an upward probe.
    pub fn observe(&mut self, sample: Sample, ratio: Option<f64>, now: Instant) {
        if sample.generation <= self.last_generation {
            return;
        }
        self.last_generation = sample.generation;
        let Some(ratio) = ratio.filter(|r| r.is_finite() && *r >= 0.0) else {
            self.samples.clear();
            self.epochs_after_action = 0;
            return;
        };
        if now.saturating_duration_since(sample.at) > LSM_MAX_AGE {
            self.samples.clear();
            self.epochs_after_action = 0;
            return;
        }
        self.samples.push_back((sample.at, ratio));
        if self.samples.len() > OBSERVATIONS {
            self.samples.pop_front();
        }
        if self.retired_at.is_some_and(|at| sample.at > at) {
            self.epochs_after_action += 1;
        }
    }

    fn reset_action(&mut self, now: Instant) {
        self.action_at = now;
        self.retired_at = None;
        self.epochs_after_action = 0;
        if self.pending {
            self.interrupted += 1;
            self.pending = false;
        }
    }

    /// Cuts retain their existing votes and magnitude. This only postpones
    /// the next increase and accounts for an interrupted upward probe.
    pub fn cut(&mut self, lsm: bool, now: Instant) {
        self.enabled |= lsm;
        self.reset_action(now);
        self.blocked = Block::Settling;
    }

    /// Disabled time cannot validate a probe or spend the settling interval.
    pub fn mode_changed(&mut self, now: Instant) {
        self.reset_action(now);
        self.samples.clear();
        self.blocked = Block::Disabled;
    }

    /// LSM snapshots collected before older work retires cannot validate its
    /// eventual memtable growth. Restart slow validation after retirement.
    pub fn retired(&mut self, retired: bool, now: Instant) {
        if retired {
            self.retired_at.get_or_insert(now);
        } else {
            self.retired_at = None;
            self.epochs_after_action = 0;
        }
    }

    /// Recent peak plus positive endpoint growth over the settling horizon,
    /// in Store memtable usage/soft-limit units. Missing evidence is NaN.
    pub fn projected_ratio(&self) -> f64 {
        let Some(&(last_at, last)) = self.samples.back() else {
            return f64::NAN;
        };
        let &(first_at, first) = self.samples.front().unwrap();
        let elapsed = last_at.saturating_duration_since(first_at).as_secs_f64();
        let growth = if elapsed > 0.0 {
            ((last - first) / elapsed).max(0.0)
        } else {
            0.0
        };
        let peak = self.samples.iter().map(|(_, r)| *r).fold(last, f64::max);
        peak + growth * SETTLE.as_secs_f64()
    }

    /// First slow-source condition preventing another increase. The caller
    /// must separately validate fresh IO, Apply health and executable demand.
    pub fn gate(&self, now: Instant) -> Block {
        if self
            .samples
            .back()
            .is_none_or(|(at, _)| now.saturating_duration_since(*at) > LSM_MAX_AGE)
        {
            return Block::Stale;
        }
        let Some(retired_at) = self.retired_at else {
            return Block::OldGrants;
        };
        if now.saturating_duration_since(retired_at) < SETTLE {
            return Block::Settling;
        }
        if self.samples.len() < OBSERVATIONS || self.epochs_after_action < 2 {
            return Block::LsmEpochs;
        }
        if self.projected_ratio() > MAX_PROJECTED_RATIO {
            return Block::MemtableHeadroom;
        }
        Block::Ready
    }

    /// Confirmation requires the caller's fresh IO/apply and retirement gates
    /// as well as this module's fresh, bounded LSM observations.
    pub fn confirm(&mut self, rate: f64) {
        if self.pending {
            self.pending = false;
            self.confirmed += 1;
            self.validated_rate = Some(rate);
        }
    }

    /// Begin validation after one accepted increase. No tokens, grants or
    /// guarantees are changed here.
    pub fn probe(&mut self, before: f64, after: f64, now: Instant) {
        debug_assert!(!self.pending);
        self.reset_action(now);
        self.before_rate = before;
        self.probe_rate = after;
        self.pending = true;
        self.attempts += 1;
        self.blocked = Block::Settling;
    }

    /// Store-level diagnostic gauges: rates use cost/s, ages use seconds,
    /// ratios are dimensionless, and event counts are cumulative snapshots.
    pub fn status(&self, now: Instant) -> [(&'static str, f64); 14] {
        [
            ("enabled", f64::from(self.enabled)),
            (
                "retirement_age_seconds",
                self.retired_at.map_or(f64::NAN, |at| {
                    now.saturating_duration_since(at).as_secs_f64()
                }),
            ),
            ("pending", f64::from(self.pending)),
            ("attempts", self.attempts as f64),
            ("confirmed", self.confirmed as f64),
            ("interrupted", self.interrupted as f64),
            ("before_rate", self.before_rate),
            ("probe_rate", self.probe_rate),
            ("validated_rate", self.validated_rate.unwrap_or(f64::NAN)),
            ("projected_memtable_ratio", self.projected_ratio()),
            ("maximum_projected_memtable_ratio", MAX_PROJECTED_RATIO),
            (
                "lsm_source_age_seconds",
                self.samples.back().map_or(f64::NAN, |(at, _)| {
                    now.saturating_duration_since(*at).as_secs_f64()
                }),
            ),
            ("lsm_epochs_after_action", self.epochs_after_action as f64),
            (
                "action_age_seconds",
                now.saturating_duration_since(self.action_at).as_secs_f64(),
            ),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::{super::controller::Health, *};

    fn observe(r: &mut Recovery, now: Instant, generation: u64, ratio: f64) {
        r.observe(
            Sample {
                generation,
                at: now,
                health: Health::Healthy,
            },
            Some(ratio),
            now,
        );
    }

    #[test]
    fn test_repeated_lsm_epoch_cannot_validate_probe() {
        let now = Instant::now();
        let mut r = Recovery::new(now);
        r.cut(true, now);
        r.retired(true, now);
        for tick in 1..=25 {
            observe(&mut r, now + Duration::from_secs(tick), 1, 0.5);
        }
        assert_eq!(r.gate(now + Duration::from_secs(25)), Block::LsmEpochs);
        assert_eq!(r.epochs_after_action, 1);
    }

    #[test]
    fn test_memtable_trend_and_headroom_block_upward_probe() {
        let now = Instant::now();
        let mut r = Recovery::new(now);
        r.cut(true, now);
        r.retired(true, now);
        for (generation, ratio) in [(1, 0.5), (2, 0.65), (3, 0.7)] {
            observe(
                &mut r,
                now + Duration::from_secs(generation * 10),
                generation,
                ratio,
            );
        }
        assert_eq!(
            r.gate(now + Duration::from_secs(30)),
            Block::MemtableHeadroom
        );
        observe(&mut r, now + Duration::from_secs(40), 4, 0.6);
        assert_eq!(r.gate(now + Duration::from_secs(40)), Block::Ready);
        assert_eq!(r.gate(now + Duration::from_secs(71)), Block::Stale);
    }

    #[test]
    fn test_each_upward_probe_waits_for_new_lsm_epochs() {
        let now = Instant::now();
        let mut r = Recovery::new(now);
        r.cut(true, now);
        r.retired(true, now);
        for generation in 1..=3 {
            observe(
                &mut r,
                now + Duration::from_secs(generation * 10),
                generation,
                0.5,
            );
        }
        let at = now + Duration::from_secs(30);
        assert_eq!(r.gate(at), Block::Ready);
        r.probe(100.0, 105.0, at);
        r.retired(true, at);
        observe(&mut r, at + Duration::from_secs(10), 4, 0.5);
        assert_eq!(r.gate(at + Duration::from_secs(10)), Block::Settling);
        assert_eq!(r.gate(at + Duration::from_secs(20)), Block::LsmEpochs);
        observe(&mut r, at + Duration::from_secs(20), 5, 0.5);
        assert_eq!(r.gate(at + Duration::from_secs(20)), Block::Ready);
        r.confirm(105.0);
        assert_eq!(r.confirmed, 1);
        assert_eq!(r.validated_rate, Some(105.0));
        r.confirm(105.0);
        assert_eq!(r.confirmed, 1);
    }

    #[test]
    fn test_lsm_epochs_before_retirement_cannot_validate_probe() {
        let now = Instant::now();
        let mut r = Recovery::new(now);
        r.cut(true, now);
        for generation in 1..=3 {
            observe(
                &mut r,
                now + Duration::from_secs(generation * 10),
                generation,
                0.5,
            );
        }
        let retired = now + Duration::from_secs(30);
        assert_eq!(r.gate(retired), Block::OldGrants);
        r.retired(true, retired);
        assert_eq!(r.gate(retired), Block::Settling);
        observe(&mut r, retired + Duration::from_secs(10), 4, 0.5);
        assert_eq!(r.gate(retired + Duration::from_secs(20)), Block::LsmEpochs);
        observe(&mut r, retired + Duration::from_secs(20), 5, 0.5);
        assert_eq!(r.gate(retired + Duration::from_secs(20)), Block::Ready);
    }

    #[test]
    fn test_cut_or_mode_switch_interrupts_probe_without_forgiving_rate() {
        let now = Instant::now();
        let mut r = Recovery::new(now);
        r.cut(true, now);
        r.retired(true, now);
        r.probe(100.0, 105.0, now);
        r.cut(false, now + Duration::from_secs(1));
        assert_eq!(r.interrupted, 1);
        assert!(!r.pending);
        assert!(r.enabled);
        r.probe(84.0, 88.2, now + Duration::from_secs(30));
        r.mode_changed(now + Duration::from_secs(31));
        assert_eq!(r.interrupted, 2);
        assert_eq!(r.gate(now + Duration::from_secs(100)), Block::Stale);
        assert!(r.enabled);
    }
}
