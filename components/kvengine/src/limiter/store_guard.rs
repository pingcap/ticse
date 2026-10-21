// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Independent Store memory guard. It gates new foreground admission only;
//! committed apply, flush, and reclamation must never wait on this guard.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

pub const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(3);
const REACTION: Duration = Duration::from_secs(5);
const RELEASE: Duration = Duration::from_secs(10);

/// One actual O(1) allocation observation, independent of heartbeat statistics.
/// Bytes exclude allocator caches and writes that have not reached apply.
#[derive(Clone, Copy, Debug)]
pub struct MemorySample {
    pub at: Instant,
    pub bytes: u64,
    pub soft: u64,
    pub hard: u64,
    pub enabled: bool,
}

/// Hysteretic safety state derived solely from Store memory evidence. It owns
/// no token budget and cannot consume tenant guarantee or elastic credit.
#[derive(Default)]
pub struct StoreMemoryGuard {
    pub sample: Option<MemorySample>,
    history: VecDeque<(Instant, u64)>,
    pub growth: f64,
    pub paused: bool,
    low_since: Option<Instant>,
    pub entries: u64,
    pub exits: u64,
    pub reason: &'static str,
}

impl StoreMemoryGuard {
    /// Pressure collection retains configured boundaries when enforcement is
    /// disabled. Admission feedback must not disappear with the safety switch.
    pub fn configured(&self) -> bool {
        self.sample.is_some_and(|s| s.soft > 0 && s.hard > s.soft)
    }

    /// Whether this Store has an enabled limiter and usable soft/hard limits.
    pub fn enabled(&self) -> bool {
        self.configured() && self.sample.is_some_and(|s| s.enabled)
    }

    /// Missing producer progress cannot authorize new foreground work. This
    /// check also runs at dispatch, rather than only on feedback ticks.
    pub fn fresh(&self, now: Instant) -> bool {
        self.sample
            .is_some_and(|s| now.saturating_duration_since(s.at) <= MAX_AGE)
    }

    /// Current admission gate, including a producer that stopped advancing.
    pub fn blocked(&self, now: Instant) -> bool {
        self.enabled() && (self.paused || !self.fresh(now))
    }

    /// Positive net growth across short and longer windows. A reclaim drop
    /// remains in the window; individual allocation jumps are not a rate.
    fn update_growth(&mut self) {
        let &(at, bytes) = self.history.back().unwrap();
        self.growth = [Duration::from_secs(3), Duration::from_secs(10)]
            .iter()
            .copied()
            .filter_map(|window| {
                let &(before, old) = self
                    .history
                    .iter()
                    .find(|(t, _)| at.saturating_duration_since(*t) <= window)?;
                let elapsed = at.saturating_duration_since(before).as_secs_f64();
                (elapsed >= 2.0).then(|| bytes.saturating_sub(old) as f64 / elapsed)
            })
            .fold(0.0, f64::max);
    }

    /// Conservative near-term estimate, not a reservation for in-flight work.
    pub fn projected(&self, now: Instant) -> f64 {
        self.sample.map_or(f64::NAN, |s| {
            s.bytes as f64
                + self.growth * (now.saturating_duration_since(s.at) + REACTION).as_secs_f64()
        })
    }

    /// Observe an independent producer epoch. Re-reading cannot advance the
    /// release timer or replace the source timestamp with a consumer timestamp.
    pub fn observe(&mut self, sample: Option<MemorySample>, process_pressure: bool, now: Instant) {
        let new_sample = sample.is_some_and(|s| self.sample.is_none_or(|old| s.at > old.at));
        if let Some(s) = sample.filter(|_| new_sample) {
            self.sample = Some(s);
            self.history.push_back((s.at, s.bytes));
            while self.history.len() > 11 {
                self.history.pop_front();
            }
            self.update_growth();
        }
        if !self.enabled() {
            return;
        }
        let s = self.sample.unwrap();
        let margin = (s.hard - s.soft) as f64 / 4.0;
        let critical =
            process_pressure || s.bytes >= s.hard || self.projected(now) + margin >= s.hard as f64;
        if critical || !self.fresh(now) {
            if !self.paused {
                self.entries = self.entries.saturating_add(1);
            }
            self.paused = true;
            self.reason = if process_pressure {
                "process_memory"
            } else if !self.fresh(now) {
                "stale_memory"
            } else if s.bytes >= s.hard {
                "hard_memory"
            } else {
                "projected_memory"
            };
            self.low_since = None;
        } else if new_sample {
            let low = s.soft.saturating_sub((s.hard - s.soft) / 4);
            if s.bytes > low || self.growth > 0.0 {
                self.low_since = None;
            } else {
                let since = *self.low_since.get_or_insert(s.at);
                if self.paused && s.at.saturating_duration_since(since) >= RELEASE {
                    self.paused = false;
                    self.exits = self.exits.saturating_add(1);
                    self.reason = "reopened";
                }
            }
        }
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
        }
    }

    #[test]
    fn test_projection_reserves_headroom_without_cost_to_bytes_conversion() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        for i in 0..=3 {
            let now = at + Duration::from_secs(i);
            guard.observe(Some(sample(now, 550 + 50 * i)), false, now);
        }
        assert_eq!(guard.growth, 50.0);
        assert!(guard.paused); // 700 + 5 * 50 + 100 >= hard
        assert_eq!(guard.entries, 1);
    }

    #[test]
    fn test_release_requires_new_low_samples_and_preserves_pause_on_stale_source() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        guard.observe(Some(sample(at, 1000)), false, at);
        assert!(guard.blocked(at));
        let low = sample(at + Duration::from_secs(1), 400);
        guard.observe(Some(low), false, low.at);
        guard.observe(Some(low), false, at + Duration::from_secs(20));
        assert!(guard.blocked(at + Duration::from_secs(20)));
        for i in 21..=31 {
            let now = at + Duration::from_secs(i);
            guard.observe(Some(sample(now, 400)), false, now);
        }
        assert!(!guard.paused);
        assert_eq!(guard.exits, 1);
        assert!(guard.blocked(at + Duration::from_secs(35)));
    }

    #[test]
    fn test_disabled_legacy_store_enforcement_does_not_silently_enable_combination() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        guard.observe(
            Some(MemorySample {
                enabled: false,
                ..sample(at, 2000)
            }),
            true,
            at,
        );
        assert!(!guard.enabled());
        assert!(!guard.blocked(at));
    }
}
