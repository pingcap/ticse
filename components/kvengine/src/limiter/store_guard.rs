// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Store memory protection gates new foreground work only. Ordinary pressure
//! closes elastic before private service; only exhaustion with stalled recovery
//! or a stale observer closes all grants. Apply and flush never wait here.

use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

pub const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
const MAX_AGE: Duration = Duration::from_secs(3);
const REACTION: Duration = Duration::from_secs(5);
const PRIVATE_RELEASE: Duration = Duration::from_secs(3);
const ELASTIC_RELEASE: Duration = Duration::from_secs(10);

/// One allocation observation, independent of heartbeat statistics. Bytes
/// exclude allocator caches and writes that have not reached apply. Flush
/// progress is Store-local and does not imply every tenant's data was
/// reclaimed.
#[derive(Clone, Copy, Debug)]
pub struct MemorySample {
    pub at: Instant,
    pub bytes: u64,
    pub soft: u64,
    pub hard: u64,
    pub enabled: bool,
    /// Raft-applied flush installations, independent of metric publication.
    pub flush_completed: u64,
    /// Actual allocation releases, including reader-held retired generations.
    pub reclaimed_bytes: u64,
    /// Latest process RSS divided by the TiKV cgroup/system memory quota.
    pub process_memory_ratio: f64,
}

/// Memory safety owns no independently refillable token budget. Its elastic
/// restriction is applied to the same admission rate and tenant ledgers.
pub struct StoreMemoryGuard {
    pub sample: Option<MemorySample>,
    history: VecDeque<(Instant, u64)>,
    pub growth: f64,
    pub paused: bool,
    pub protecting: bool,
    pub process_emergency_ratio: f64,
    safe_since: Option<Instant>,
    progress_at: Option<Instant>,
    paused_since: Option<Instant>,
    closed_seconds: f64,
    pub entries: u64,
    pub exits: u64,
    pub reason: &'static str,
    pub entry_reason: &'static str,
    pub entry_bytes: u64,
    pub entry_projected: f64,
    pub entry_growth: f64,
    pub entry_process_ratio: f64,
}

impl Default for StoreMemoryGuard {
    fn default() -> Self {
        Self {
            sample: None,
            history: VecDeque::new(),
            growth: 0.0,
            paused: false,
            protecting: false,
            process_emergency_ratio: 0.95,
            safe_since: None,
            progress_at: None,
            paused_since: None,
            closed_seconds: 0.0,
            entries: 0,
            exits: 0,
            reason: "initial",
            entry_reason: "initial",
            entry_bytes: 0,
            entry_projected: 0.0,
            entry_growth: 0.0,
            entry_process_ratio: 0.0,
        }
    }
}

impl StoreMemoryGuard {
    /// Configured pressure remains visible with legacy enforcement disabled.
    pub fn configured(&self) -> bool {
        self.sample.is_some_and(|s| s.soft > 0 && s.hard > s.soft)
    }

    /// Whether configured Store protection should enforce foreground gates.
    pub fn enabled(&self) -> bool {
        self.configured() && self.sample.is_some_and(|s| s.enabled)
    }

    /// Dispatch checks producer progress independently of feedback ticks.
    pub fn fresh(&self, now: Instant) -> bool {
        self.sample
            .is_some_and(|s| now.saturating_duration_since(s.at) <= MAX_AGE)
    }

    pub fn blocked(&self, now: Instant) -> bool {
        self.enabled() && (self.paused || !self.fresh(now))
    }

    /// An actual allocation release or net decrease demonstrates recovery.
    /// Flush installation alone cannot prove memory release: old snapshots may
    /// still pin its allocations. No full-path in-flight ledger is needed.
    pub fn recovery_stalled(&self, now: Instant) -> bool {
        self.progress_at
            .is_some_and(|at| now.saturating_duration_since(at) >= REACTION)
    }

    pub fn recovery_age(&self, now: Instant) -> Duration {
        self.progress_at
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }

    /// Exact accumulated latched pause time, rather than scrape integration.
    pub fn paused_seconds(&self, now: Instant) -> f64 {
        self.closed_seconds
            + self
                .paused_since
                .map_or(0.0, |at| now.saturating_duration_since(at).as_secs_f64())
    }

    pub fn safe_for(&self, now: Instant) -> Duration {
        self.safe_since
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }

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

    /// Conservative near-term projection; not an in-flight memory reservation.
    pub fn projected(&self, now: Instant) -> f64 {
        self.sample.map_or(f64::NAN, |s| {
            s.bytes as f64
                + self.growth * (now.saturating_duration_since(s.at) + REACTION).as_secs_f64()
        })
    }

    /// Only new producer epochs advance recovery. A prediction restricts
    /// elastic, but does not by itself revoke every tenant's private service.
    pub fn observe(&mut self, sample: Option<MemorySample>, process_pressure: bool, now: Instant) {
        let new_sample = sample.is_some_and(|s| self.sample.is_none_or(|old| s.at > old.at));
        if let Some(s) = sample.filter(|_| new_sample) {
            if self
                .sample
                .is_none_or(|old| s.reclaimed_bytes != old.reclaimed_bytes || s.bytes < old.bytes)
            {
                self.progress_at = Some(s.at);
            }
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
        let projected = self.projected(now);
        let margin = (s.hard - s.soft) as f64 / 4.0;
        let process_critical = s.process_memory_ratio >= self.process_emergency_ratio;
        let stalled = self.recovery_stalled(now);
        // Do not let tiny reclamation progress suppress the final OOM guard.
        // Reserve half the remaining process headroom beyond the configured
        // emergency level; this is 97.5% with the default 95% setting.
        let exhausted = s.process_memory_ratio >= (1.0 + self.process_emergency_ratio) / 2.0;
        let critical = exhausted || (process_critical && stalled);
        if critical || !self.fresh(now) {
            let entering = !self.paused;
            if entering {
                self.entries = self.entries.saturating_add(1);
                self.paused_since = Some(now);
                self.entry_bytes = s.bytes;
                self.entry_projected = projected;
                self.entry_growth = self.growth;
                self.entry_process_ratio = s.process_memory_ratio;
            }
            self.paused = true;
            self.protecting = true;
            self.reason = if !self.fresh(now) {
                "stale_memory"
            } else if exhausted {
                "process_memory_exhausted"
            } else {
                "process_memory_stalled"
            };
            if entering {
                self.entry_reason = self.reason;
            }
            self.safe_since = None;
            return;
        }
        if process_pressure || process_critical || projected + margin >= s.hard as f64 {
            self.protecting = true;
            self.reason = "protect_guarantee";
        }
        if new_sample {
            // Small positive growth is admissible when the projection still
            // leaves headroom. Private and elastic recovery have separate holds.
            let safe = projected < s.soft as f64
                && s.process_memory_ratio < self.process_emergency_ratio * 0.98;
            if !safe {
                self.safe_since = None;
                return;
            }
            let since = *self.safe_since.get_or_insert(s.at);
            let stable = s.at.saturating_duration_since(since);
            if self.paused && stable >= PRIVATE_RELEASE {
                self.paused = false;
                self.exits = self.exits.saturating_add(1);
                self.closed_seconds += now
                    .saturating_duration_since(self.paused_since.take().unwrap())
                    .as_secs_f64();
                self.reason = "guarantee_reopened";
            }
            if self.protecting && !self.paused && !process_pressure && stable >= ELASTIC_RELEASE {
                self.protecting = false;
                self.reason = "elastic_reopened";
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
            flush_completed: 0,
            reclaimed_bytes: 0,
            process_memory_ratio: 0.0,
        }
    }

    #[test]
    fn test_memtable_hard_pressure_keeps_private_service_without_process_risk() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        for i in 0..=20 {
            let now = at + Duration::from_secs(i);
            guard.observe(Some(sample(now, 1100)), false, now);
            assert!(guard.protecting);
            assert!(!guard.blocked(now));
        }
    }

    #[test]
    fn test_process_exhaustion_cannot_be_hidden_by_small_reclamation_progress() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        let mut s = sample(at, 700);
        s.process_memory_ratio = 0.98;
        s.reclaimed_bytes = 1;
        guard.observe(Some(s), true, at);
        assert!(guard.paused);
        assert_eq!(guard.entry_reason, "process_memory_exhausted");
    }

    #[test]
    fn test_flush_installation_does_not_release_pinned_allocations() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        for i in 0..=5 {
            let now = at + Duration::from_secs(i);
            let mut s = sample(now, 1000);
            s.flush_completed = i;
            s.process_memory_ratio = 0.96;
            guard.observe(Some(s), false, now);
        }
        assert!(guard.paused);
        assert_eq!(guard.reason, "process_memory_stalled");
    }

    #[test]
    fn test_prediction_closes_elastic_but_preserves_private_progress() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        for i in 0..=3 {
            let now = at + Duration::from_secs(i);
            guard.observe(Some(sample(now, 550 + 50 * i)), false, now);
        }
        assert_eq!(guard.growth, 50.0);
        assert!(guard.protecting);
        assert!(!guard.blocked(at + Duration::from_secs(3)));
        assert_eq!(guard.entries, 0);
    }

    #[test]
    fn test_high_process_memory_requires_stalled_recovery() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        for i in 0..=10 {
            let now = at + Duration::from_secs(i);
            let mut s = sample(now, 700);
            s.process_memory_ratio = 0.96;
            s.flush_completed = i;
            s.reclaimed_bytes = i * 100;
            guard.observe(Some(s), true, now);
            assert!(!guard.paused);
        }
        for i in 11..=15 {
            let now = at + Duration::from_secs(i);
            let mut s = sample(now, 700);
            s.process_memory_ratio = 0.96;
            s.flush_completed = 10;
            s.reclaimed_bytes = 1000;
            guard.observe(Some(s), true, now);
        }
        assert!(guard.paused);
        assert_eq!(guard.reason, "process_memory_stalled");
        assert_eq!(guard.entries, 1);
    }

    #[test]
    fn test_private_reopens_before_elastic_without_zero_growth_hold() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        for i in 0..=5 {
            let now = at + Duration::from_secs(i);
            let mut s = sample(now, 1000);
            s.process_memory_ratio = 0.96;
            guard.observe(Some(s), false, now);
        }
        assert!(guard.paused);
        for i in 6..=9 {
            let now = at + Duration::from_secs(i);
            guard.observe(Some(sample(now, 400 + i)), false, now);
        }
        assert!(guard.growth > 0.0);
        assert!(!guard.paused);
        assert!(guard.protecting);
        assert_eq!(guard.exits, 1);
        assert_eq!(guard.paused_seconds(at + Duration::from_secs(9)), 4.0);
        for i in 10..=16 {
            let now = at + Duration::from_secs(i);
            guard.observe(Some(sample(now, 400 + i)), false, now);
        }
        assert!(!guard.protecting);
    }

    #[test]
    fn test_repeated_epoch_cannot_release_and_stale_observer_stops_grants() {
        let at = Instant::now();
        let mut guard = StoreMemoryGuard::default();
        guard.observe(Some(sample(at, 400)), false, at);
        let late = at + Duration::from_secs(5);
        guard.observe(Some(sample(at, 400)), false, late);
        assert!(guard.blocked(late));
        assert_eq!(guard.reason, "stale_memory");
    }

    #[test]
    fn test_disabled_enforcement_keeps_pressure_without_closing_grants() {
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
