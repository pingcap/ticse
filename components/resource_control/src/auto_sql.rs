// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2026 PingCAP, Inc.

//! Node-local, measured-CPU discovery of one dominant SQL digest per tenant.
//! Cold tenants retain only aggregate accounting. Discovery uses bounded
//! conservative heavy hitters; an established target stays fixed until quiet
//! windows release it. Quiet means low observed CPU and no observed child
//! denial or debt, not proof that an external queue has no backlog.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use dashmap::DashMap;
use lazy_static::lazy_static;
use prometheus::{IntCounterVec, register_int_counter_vec};
use tikv_util::info;

use crate::{AutoSqlCpuSettings, cpu_throttle::refill_rate_to_capacity};

lazy_static! {
    static ref EVENTS: IntCounterVec = register_int_counter_vec!(
        "tikv_cpu_throttle_auto_sql_events_total",
        "Automatic SQL CPU state transitions and bounded-state admission outcomes",
        &["event"]
    )
    .unwrap();
}

fn event(name: &str) {
    EVENTS.with_label_values(&[name]).inc();
}

fn finite_quota(quota: Option<u64>) -> Option<u64> {
    quota.filter(|quota| *quota > 0 && *quota < u64::MAX)
}

/// Serialized measured budget. Fractional refill credit survives rate changes,
/// so changing quota partway through an interval cannot rewrite past refill.
struct Budget {
    balance: i128,
    capacity: u64,
    rate: u64,
    remainder: u128,
    updated_at: Instant,
}

impl Budget {
    fn new(rate: u64, limits: &AutoSqlCpuLimits, now: Instant) -> Self {
        let capacity =
            refill_rate_to_capacity(rate, limits.refill_interval_ms, limits.burst_window_ms).max(1);
        Self {
            balance: i128::from(capacity),
            capacity,
            rate,
            remainder: 0,
            updated_at: now,
        }
    }

    fn refill(&mut self, now: Instant, interval: Duration) {
        let elapsed = now.saturating_duration_since(self.updated_at);
        let numerator = elapsed
            .as_nanos()
            .saturating_mul(u128::from(self.rate))
            .saturating_add(self.remainder);
        let refill = numerator / interval.as_nanos();
        self.remainder = numerator % interval.as_nanos();
        self.balance = self
            .balance
            .saturating_add(refill.min(i128::MAX as u128) as i128)
            .min(i128::from(self.capacity));
        self.updated_at = self.updated_at.max(now);
        if self.balance == i128::from(self.capacity) {
            self.remainder = 0;
        }
    }

    fn update_quota(&mut self, rate: u64, limits: &AutoSqlCpuLimits) {
        self.rate = rate;
        self.capacity =
            refill_rate_to_capacity(rate, limits.refill_interval_ms, limits.burst_window_ms).max(1);
        self.balance = self.balance.min(i128::from(self.capacity));
    }

    fn charge(&mut self, cpu_us: u64) -> bool {
        self.balance = self.balance.saturating_sub(i128::from(cpu_us));
        self.balance <= 0
    }

    fn time_to_balance(&self, balance: i128, interval: Duration) -> Instant {
        let missing = balance.saturating_sub(self.balance).max(0) as u128;
        let numerator = missing
            .saturating_mul(interval.as_nanos())
            .saturating_sub(self.remainder);
        let nanos = numerator.saturating_add(u128::from(self.rate) - 1) / u128::from(self.rate);
        // Waking early for an extreme debt is safe: admission rechecks it.
        self.updated_at
            .checked_add(Duration::from_nanos(nanos.min(u128::from(u64::MAX)) as u64))
            .unwrap_or(self.updated_at + interval)
    }

    fn retry_at(&self, interval: Duration) -> Option<Instant> {
        (self.balance <= 0).then(|| self.time_to_balance(1, interval))
    }

    fn reset(&mut self) {
        self.balance = i128::from(self.capacity);
        self.remainder = 0;
    }
}

#[derive(Clone, Copy)]
struct Candidate {
    count: u64,
    error: u64,
}

/// Weighted Space Saving: count - error is a lower bound, so replacement can
/// delay detection but cannot invent a dominant digest under high cardinality.
#[derive(Default)]
struct Candidates(HashMap<[u8; 32], Candidate>);

impl Candidates {
    fn observe(&mut self, digest: &[u8; 32], cpu_us: u64, max_digests: usize) {
        if cpu_us == 0 {
            return;
        }
        if let Some(candidate) = self.0.get_mut(digest) {
            candidate.count = candidate.count.saturating_add(cpu_us);
        } else if self.0.len() < max_digests {
            self.0.insert(
                *digest,
                Candidate {
                    count: cpu_us,
                    error: 0,
                },
            );
        } else {
            let (&evicted, &candidate) = self
                .0
                .iter()
                .min_by_key(|(digest, candidate)| (candidate.count, **digest))
                .unwrap();
            self.0.remove(&evicted);
            self.0.insert(
                *digest,
                Candidate {
                    count: candidate.count.saturating_add(cpu_us),
                    error: candidate.count,
                },
            );
        }
    }

    fn dominant(&self, total_cpu: u64, ratio: f64, min_cpu_us: u128) -> Option<[u8; 32]> {
        self.0
            .iter()
            .find(|(_, candidate)| {
                let lower_bound = candidate.count.saturating_sub(candidate.error);
                u128::from(lower_bound) >= min_cpu_us
                    && lower_bound as f64 >= total_cpu as f64 * ratio
            })
            .map(|(digest, _)| *digest)
    }
}

enum Mode {
    Cold,
    Observing(Candidates),
    Limited { digest: [u8; 32], budget: Budget },
}

struct TenantLedger {
    keyspace_id: u32,
    quota: Option<u64>,
    parent: Option<Budget>,
    mode: Mode,
    window_start: Instant,
    accounted_until: Instant,
    quota_integral: f64,
    cpu_us: u64,
    parent_pressure: bool,
    child_denied: bool,
    child_debt: bool,
    quiet_windows: u32,
    last_activity: Instant,
}

impl TenantLedger {
    fn new(keyspace_id: u32, now: Instant) -> Self {
        Self {
            keyspace_id,
            quota: None,
            parent: None,
            mode: Mode::Cold,
            window_start: now,
            accounted_until: now,
            quota_integral: 0.0,
            cpu_us: 0,
            parent_pressure: false,
            child_denied: false,
            child_debt: false,
            quiet_windows: 0,
            last_activity: now,
        }
    }

    fn reset_window(&mut self, now: Instant) {
        self.window_start = now;
        self.accounted_until = now;
        self.quota_integral = 0.0;
        self.cpu_us = 0;
        self.parent_pressure = false;
        self.child_denied = false;
        self.child_debt = false;
    }

    fn child_rate(&self, limits: &AutoSqlCpuLimits) -> u64 {
        let quota = self.quota.unwrap();
        ((quota as f64 * limits.settings.max_ratio).floor() as u64)
            .max(1)
            .min(quota)
    }

    fn settle(&mut self, now: Instant, limits: &AutoSqlCpuLimits) {
        let elapsed = now.saturating_duration_since(self.accounted_until);
        if let Some(quota) = self.quota {
            self.quota_integral +=
                elapsed.as_secs_f64() * quota as f64 / limits.interval.as_secs_f64();
        }
        self.accounted_until = self.accounted_until.max(now);
        if let Some(parent) = &mut self.parent {
            parent.refill(now, limits.interval);
        }
        if let Mode::Limited { budget, .. } = &mut self.mode {
            // Remember debt that existed during this window, even if a later
            // refill repays it before the closing observation.
            self.child_debt |= budget.balance < 0;
            budget.refill(now, limits.interval);
        }
    }

    fn finish_window(&mut self, now: Instant, limits: &AutoSqlCpuLimits) {
        let utilization = if self.quota_integral > 0.0 {
            self.cpu_us as f64 / self.quota_integral
        } else {
            0.0
        };
        let quiet = utilization < limits.settings.low_watermark
            && !self.parent_pressure
            && !self.child_denied
            && !self.child_debt;
        self.quiet_windows = if quiet {
            self.quiet_windows.saturating_add(1)
        } else {
            0
        };
        match &mut self.mode {
            Mode::Cold => {
                if utilization >= limits.settings.high_watermark || self.parent_pressure {
                    self.mode = Mode::Observing(Candidates::default());
                    self.quiet_windows = 0;
                    event("observing");
                    info!("automatic SQL CPU observation started"; "keyspace_id" => self.keyspace_id);
                }
            }
            Mode::Observing(candidates) => {
                let target = candidates.dominant(
                    self.cpu_us,
                    limits.settings.dominance_ratio,
                    limits.settings.min_cpu_time.0.as_micros(),
                );
                if let Some(digest) = target {
                    self.mode = Mode::Limited {
                        digest,
                        budget: Budget::new(self.child_rate(limits), limits, now),
                    };
                    self.quiet_windows = 0;
                    event("limited");
                    info!("automatic SQL CPU limit enabled";
                        "keyspace_id" => self.keyspace_id,
                        "sql_digest" => hex::encode(digest),
                        "max_ratio" => limits.settings.max_ratio);
                } else if self.quiet_windows >= limits.settings.cooldown_windows {
                    self.mode = Mode::Cold;
                    event("cooled");
                } else {
                    candidates.0.clear();
                }
            }
            Mode::Limited { digest, .. } => {
                if self.quiet_windows >= limits.settings.cooldown_windows {
                    info!("automatic SQL CPU limit released after quiet windows";
                        "keyspace_id" => self.keyspace_id,
                        "sql_digest" => hex::encode(*digest));
                    self.mode = Mode::Cold;
                    event("cooled");
                }
            }
        }
        self.reset_window(now);
    }

    fn advance(&mut self, now: Instant, limits: &AutoSqlCpuLimits) {
        let now = now.max(self.accounted_until);
        while self.window_start + limits.settings.window.0 <= now {
            let end = self.window_start + limits.settings.window.0;
            self.settle(end, limits);
            self.finish_window(end, limits);

            // No CPU events occurred between completed windows. Skip empty
            // cold windows, or windows that cannot cool because debt persists.
            // This bounds maintenance after a long idle interval.
            let skip_until = match &self.mode {
                Mode::Cold => Some(now),
                Mode::Limited { budget, .. } if budget.balance < 0 => {
                    Some(now.min(budget.time_to_balance(0, limits.interval)))
                }
                _ => None,
            };
            if let Some(skip_until) = skip_until {
                let windows = skip_until
                    .saturating_duration_since(self.window_start)
                    .as_nanos()
                    / limits.settings.window.0.as_nanos();
                if windows > 0 {
                    let remainder = skip_until
                        .saturating_duration_since(self.window_start)
                        .as_nanos()
                        % limits.settings.window.0.as_nanos();
                    let end = skip_until - Duration::from_nanos(remainder as u64);
                    self.settle(end, limits);
                    self.finish_window(end, limits);
                }
            }
        }
        self.settle(now, limits);
    }

    fn prepare(&mut self, quota: Option<u64>, now: Instant, limits: &AutoSqlCpuLimits) {
        let now = now.max(self.accounted_until);
        self.advance(now, limits);
        let quota = finite_quota(quota);
        if self.quota == quota {
            return;
        }
        let previously_finite = self.quota.is_some();
        self.quota = quota;
        if let Some(quota) = quota {
            if let Some(parent) = &mut self.parent {
                parent.update_quota(quota, limits);
            } else {
                self.parent = Some(Budget::new(quota, limits, now));
            }
            let child_rate = self.child_rate(limits);
            if let Mode::Limited { budget, .. } = &mut self.mode {
                budget.update_quota(child_rate, limits);
            }
            if !previously_finite {
                self.reset_window(now);
            }
        } else {
            if let Mode::Limited { digest, .. } = &self.mode {
                info!("automatic SQL CPU limit released without a finite quota";
                    "keyspace_id" => self.keyspace_id,
                    "sql_digest" => hex::encode(*digest));
            }
            self.parent = None;
            self.mode = Mode::Cold;
            self.quiet_windows = 0;
            self.reset_window(now);
        }
    }

    fn note_parent_pressure(&mut self, now: Instant) {
        if matches!(self.mode, Mode::Cold) {
            self.mode = Mode::Observing(Candidates::default());
            self.quiet_windows = 0;
            self.reset_window(now);
            event("observing");
            info!("automatic SQL CPU observation started after parent exhaustion";
                "keyspace_id" => self.keyspace_id);
        }
        self.parent_pressure = true;
    }

    fn has_debt(&self) -> bool {
        self.parent
            .as_ref()
            .is_some_and(|budget| budget.balance < 0)
            || matches!(&self.mode, Mode::Limited { budget, .. } if budget.balance < 0)
    }
}

enum Access<T> {
    Applied(T),
    Unbounded,
    AtCapacity,
}

/// Bounded automatic CPU ledgers. The supplied quota callback runs while the
/// tenant ledger is locked; callers synchronize after mutating their quota map
/// and must not retain quota-map guards while invoking this type.
///
/// Finite tenants fail closed if the registry is full, preserving the shared
/// parent limit even before discovery selects a digest. Capacity rejection
/// increments a bounded event counter without digest labels.
pub struct AutoSqlCpuLimits {
    settings: AutoSqlCpuSettings,
    refill_interval_ms: u64,
    burst_window_ms: u64,
    interval: Duration,
    tenants: DashMap<u32, Arc<Mutex<TenantLedger>>>,
    // Also bounds full-registry cleanup under repeated capacity saturation.
    creation: Mutex<Option<Instant>>,
}

impl AutoSqlCpuLimits {
    /// Creates empty ledgers from validated startup policy.
    pub fn new(
        settings: AutoSqlCpuSettings,
        refill_interval_ms: u64,
        burst_window_ms: u64,
    ) -> Self {
        Self {
            settings,
            refill_interval_ms: refill_interval_ms.max(1),
            burst_window_ms,
            interval: Duration::from_millis(refill_interval_ms.max(1)),
            tenants: DashMap::new(),
            creation: Mutex::new(None),
        }
    }

    /// Whether automatic aggregate accounting and digest discovery are enabled.
    pub fn enabled(&self) -> bool {
        self.settings.enabled
    }

    fn existing(&self, keyspace_id: u32) -> Option<Arc<Mutex<TenantLedger>>> {
        self.tenants.get(&keyspace_id).map(|entry| entry.clone())
    }

    fn remove_unbounded(&self, keyspace_id: u32, ledger: &Arc<Mutex<TenantLedger>>) {
        self.tenants.remove_if(&keyspace_id, |_, current| {
            Arc::ptr_eq(current, ledger)
                && Arc::strong_count(current) == 2
                && current.lock().unwrap().quota.is_none()
        });
    }

    fn apply<T>(
        &self,
        keyspace_id: u32,
        ledger: Arc<Mutex<TenantLedger>>,
        quota: impl FnOnce() -> Option<u64>,
        now: Instant,
        action: impl FnOnce(&mut TenantLedger) -> T,
    ) -> Access<T> {
        let mut state = ledger.lock().unwrap();
        state.prepare(quota(), now, self);
        if state.quota.is_none() {
            drop(state);
            self.remove_unbounded(keyspace_id, &ledger);
            Access::Unbounded
        } else {
            Access::Applied(action(&mut state))
        }
    }

    fn with_tenant<T>(
        &self,
        keyspace_id: u32,
        quota: impl FnOnce() -> Option<u64>,
        now: Instant,
        action: impl FnOnce(&mut TenantLedger) -> T,
    ) -> Access<T> {
        if let Some(ledger) = self.existing(keyspace_id) {
            return self.apply(keyspace_id, ledger, quota, now, action);
        }
        // Creation is rare and serialized to make max_tenants a hard bound.
        // synchronize_quota takes this lock too, closing the interval between
        // an initial quota read and publication of the new ledger.
        let mut last_capacity_cleanup = self.creation.lock().unwrap();
        if let Some(ledger) = self.existing(keyspace_id) {
            return self.apply(keyspace_id, ledger, quota, now, action);
        }
        // Unknown or overflowing tenants need no heap allocation. Publish an
        // Arc only after a finite ledger has secured its bounded state slot.
        let ledger = Mutex::new(TenantLedger::new(keyspace_id, now));
        {
            let mut state = ledger.lock().unwrap();
            state.prepare(quota(), now, self);
            if state.quota.is_none() {
                return Access::Unbounded;
            }
        }
        if self.tenants.len() >= self.settings.max_tenants {
            if last_capacity_cleanup
                .is_none_or(|last| now.saturating_duration_since(last) >= self.settings.window.0)
            {
                self.remove_idle(now);
                *last_capacity_cleanup = Some(now);
            }
            if self.tenants.len() >= self.settings.max_tenants {
                return Access::AtCapacity;
            }
        }
        let ledger = Arc::new(ledger);
        let mut state = ledger.lock().unwrap();
        self.tenants.insert(keyspace_id, ledger.clone());
        Access::Applied(action(&mut state))
    }

    /// Charges one unscaled CPU checkpoint or tail. Unknown digests contribute
    /// to the shared tenant parent but cannot be selected. Returns whether the
    /// parent or selected digest requires the task to yield.
    pub fn observe_cpu(
        &self,
        keyspace_id: u32,
        digest: Option<&[u8; 32]>,
        cpu_us: u64,
        quota: impl FnOnce() -> Option<u64>,
        now: Instant,
    ) -> bool {
        if !self.enabled() {
            return false;
        }
        match self.with_tenant(keyspace_id, quota, now, |state| {
            let now = now.max(state.accounted_until);
            state.last_activity = now;
            state.cpu_us = state.cpu_us.saturating_add(cpu_us);
            let mut child_exhausted = false;
            match &mut state.mode {
                Mode::Observing(candidates) => {
                    if let Some(digest) = digest {
                        candidates.observe(digest, cpu_us, self.settings.max_digests);
                    }
                }
                Mode::Limited {
                    digest: target,
                    budget,
                } if digest == Some(target) => {
                    child_exhausted = budget.charge(cpu_us);
                    state.child_debt |= budget.balance < 0;
                }
                _ => {}
            }
            let parent_exhausted = state.parent.as_mut().unwrap().charge(cpu_us);
            if parent_exhausted {
                state.note_parent_pressure(now);
            }
            parent_exhausted || child_exhausted
        }) {
            Access::Applied(exhausted) => exhausted,
            Access::Unbounded => false,
            Access::AtCapacity => {
                event("capacity_parent_blocked");
                true
            }
        }
    }

    /// Checks current parent and exact-digest child budgets without reserving
    /// CPU. A rejected child check records observed demand for cooldown. Retry
    /// by the next observation boundary even if refill takes longer, so a
    /// queued task can observe state release without another request waking it.
    pub fn retry_at(
        &self,
        keyspace_id: u32,
        digest: Option<&[u8; 32]>,
        quota: impl FnOnce() -> Option<u64>,
        now: Instant,
    ) -> Option<Instant> {
        if !self.enabled() {
            return None;
        }
        match self.with_tenant(keyspace_id, quota, now, |state| {
            let now = now.max(state.accounted_until);
            state.last_activity = now;
            let parent = state.parent.as_ref().unwrap().retry_at(self.interval);
            if parent.is_some() {
                state.note_parent_pressure(now);
            }
            if parent.is_some() {
                event("parent_wait");
            }
            let child = match &state.mode {
                Mode::Limited {
                    digest: target,
                    budget,
                } if digest == Some(target) => budget.retry_at(self.interval),
                _ => None,
            };
            state.child_denied |= child.is_some();
            if child.is_some() {
                event("child_wait");
            }
            match (parent, child) {
                (Some(parent), Some(child)) => Some(parent.max(child)),
                (parent, child) => parent.or(child),
            }
            .map(|retry| retry.min(state.window_start + self.settings.window.0))
        }) {
            Access::Applied(retry) => retry,
            Access::Unbounded => None,
            Access::AtCapacity => {
                event("capacity_parent_blocked");
                Some(now + self.interval.min(self.settings.window.0))
            }
        }
    }

    /// Settles old-rate credit and window quota before applying a changed
    /// finite parent. Unknown, zero and unlimited quotas release automatic
    /// restrictions. Synchronization does not allocate a tenant slot.
    pub fn synchronize_quota(
        &self,
        keyspace_id: u32,
        quota: impl FnOnce() -> Option<u64>,
        now: Instant,
    ) {
        if !self.enabled() {
            return;
        }
        let _creation = self.creation.lock().unwrap();
        if let Some(ledger) = self.existing(keyspace_id) {
            self.apply(keyspace_id, ledger, quota, now, |_| ());
        }
    }

    /// Current exact target; queue grouping must retain raw digest identity
    /// even while this returns None, since observation can activate later.
    pub fn target_digest(&self, keyspace_id: u32) -> Option<[u8; 32]> {
        let ledger = self.existing(keyspace_id)?;
        let state = ledger.lock().unwrap();
        match &state.mode {
            Mode::Limited { digest, .. } => Some(*digest),
            _ => None,
        }
    }

    fn remove_idle(&self, now: Instant) {
        self.tenants.retain(|_, ledger| {
            // Readers clone under a DashMap guard. Holding its write guard
            // while checking the count prevents eviction of a ledger that a
            // concurrent operation has already acquired.
            if Arc::strong_count(ledger) != 1 {
                return true;
            }
            let mut state = ledger.lock().unwrap();
            state.advance(now, self);
            let remove = state.quota.is_none()
                || (now.saturating_duration_since(state.last_activity) >= self.settings.idle_ttl.0
                    && !state.has_debt());
            if remove {
                event("expired");
            }
            !remove
        });
    }

    /// Advances windows without new requests and reclaims idle, debt-free
    /// ledgers. Admission attempts count as activity; a task that keeps being
    /// denied cannot discard its debt by waiting for idle expiry.
    pub fn maintain(&self, now: Instant) {
        if !self.enabled() {
            return;
        }
        let ledgers: Vec<_> = self.tenants.iter().map(|entry| entry.clone()).collect();
        for ledger in ledgers {
            ledger.lock().unwrap().advance(now, self);
        }
        self.remove_idle(now);
    }

    /// Clears simulated budget debt when leaving dry-run, retaining measured
    /// usage and the selected target. Simulated pressure does not carry into
    /// subsequent enforcement or the rest of the current observation window.
    pub fn reset_after_dry_run(&self) {
        if !self.enabled() {
            return;
        }
        let ledgers: Vec<_> = self.tenants.iter().map(|entry| entry.clone()).collect();
        for ledger in ledgers {
            let mut state = ledger.lock().unwrap();
            if let Some(parent) = &mut state.parent {
                parent.reset();
            }
            if let Mode::Limited { budget, .. } = &mut state.mode {
                budget.reset();
            }
            state.parent_pressure = false;
            state.child_debt = false;
            state.child_denied = false;
        }
    }

    /// Snapshot of tracked tenants, including cold aggregate-only ledgers, for
    /// eager synchronization when a uniform parent quota changes.
    pub fn keyspace_ids(&self) -> Vec<u32> {
        // A creation that read the previous uniform quota must publish before
        // this snapshot. Otherwise its old-rate ledger would miss the update.
        let _creation = self.creation.lock().unwrap();
        self.tenants.iter().map(|entry| *entry.key()).collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        TryLockError,
        atomic::{AtomicU64, Ordering},
        mpsc,
    };

    use tikv_util::config::ReadableDuration;

    use super::*;

    const KEYSPACE: u32 = 42;
    const QUOTA: u64 = 10_000;
    const A: [u8; 32] = [1; 32];
    const B: [u8; 32] = [2; 32];

    fn settings() -> AutoSqlCpuSettings {
        AutoSqlCpuSettings {
            enabled: true,
            window: ReadableDuration::millis(100),
            min_cpu_time: ReadableDuration::millis(1),
            cooldown_windows: 2,
            idle_ttl: ReadableDuration::secs(1),
            ..AutoSqlCpuSettings::default()
        }
    }

    fn at(start: Instant, ms: u64) -> Instant {
        start + Duration::from_millis(ms)
    }

    fn quota() -> Option<u64> {
        Some(QUOTA)
    }

    fn observe(limits: &AutoSqlCpuLimits, digest: Option<&[u8; 32]>, cpu: u64, now: Instant) {
        limits.observe_cpu(KEYSPACE, digest, cpu, quota, now);
    }

    fn observe_after_parent_exhaustion(limits: &AutoSqlCpuLimits, now: Instant) {
        let capacity =
            refill_rate_to_capacity(QUOTA, limits.refill_interval_ms, limits.burst_window_ms);
        assert!(limits.observe_cpu(KEYSPACE, None, capacity, quota, now));
        assert!(limits.retry_at(KEYSPACE, None, quota, now).is_some());
        assert!(matches!(
            limits.existing(KEYSPACE).unwrap().lock().unwrap().mode,
            Mode::Observing(_)
        ));
    }

    fn select_a(limits: &AutoSqlCpuLimits, start: Instant) -> Instant {
        observe_after_parent_exhaustion(limits, start);
        // Let the real parent recover, then collect one complete observation
        // window and allow another half interval of parent refill.
        limits.maintain(at(start, 100));
        observe(limits, Some(&A), 8_000, at(start, 150));
        observe(limits, Some(&B), 2_000, at(start, 150));
        let selected = at(start, 250);
        limits.maintain(selected);
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
        selected
    }

    fn child_balance(limits: &AutoSqlCpuLimits) -> i128 {
        let ledger = limits.existing(KEYSPACE).unwrap();
        let state = ledger.lock().unwrap();
        match &state.mode {
            Mode::Limited { budget, .. } => budget.balance,
            _ => panic!("expected selected child"),
        }
    }

    #[test]
    fn test_disabled_auto_sql_avoids_quota_lookup_and_state() {
        let limits = AutoSqlCpuLimits::new(AutoSqlCpuSettings::default(), 100, 100);
        let now = Instant::now();
        assert!(!limits.observe_cpu(1, Some(&A), 10, || panic!("disabled"), now));
        assert_eq!(
            limits.retry_at(1, Some(&A), || panic!("disabled"), now),
            None
        );
        limits.synchronize_quota(1, || panic!("disabled"), now);
        limits.maintain(now);
        assert!(limits.keyspace_ids().is_empty());
    }

    #[test]
    fn test_hot_aggregate_starts_full_observation_before_selecting_digest() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 1_000);
        let start = Instant::now();
        limits.retry_at(KEYSPACE, None, quota, start);
        observe(&limits, Some(&A), 9_000, at(start, 50));
        limits.maintain(at(start, 100));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        {
            let ledger = limits.existing(KEYSPACE).unwrap();
            let state = ledger.lock().unwrap();
            match &state.mode {
                Mode::Observing(candidates) => assert!(candidates.0.is_empty()),
                _ => panic!("90% window must start observation"),
            }
        }
        observe(&limits, Some(&A), 6_000, at(start, 120));
        observe(&limits, Some(&B), 4_000, at(start, 120));
        limits.maintain(at(start, 199));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        limits.maintain(at(start, 200));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
    }

    #[test]
    fn test_parent_exhaustion_starts_observation_and_unknown_cpu_shares_parent() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        observe_after_parent_exhaustion(&limits, start);
        let ledger = limits.existing(KEYSPACE).unwrap();
        assert_eq!(ledger.lock().unwrap().parent.as_ref().unwrap().balance, 0);
        // Unknown digests are real tenant CPU, charged exactly once against
        // the same parent even though they can never become a child target.
        assert!(limits.observe_cpu(KEYSPACE, None, 5_001, quota, at(start, 50)));
        assert_eq!(ledger.lock().unwrap().parent.as_ref().unwrap().balance, -1);
        assert_eq!(limits.target_digest(KEYSPACE), None);
        assert!(
            limits
                .retry_at(KEYSPACE, Some(&B), quota, at(start, 50))
                .is_some()
        );
    }

    #[test]
    fn test_unknown_cpu_prevents_false_dominance_and_min_cpu_filters_noise() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        observe_after_parent_exhaustion(&limits, start);
        observe(&limits, Some(&A), 999, at(start, 50));
        limits.maintain(at(start, 100));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        observe(&limits, Some(&A), 5_000, at(start, 150));
        observe(&limits, None, 5_001, at(start, 150));
        limits.maintain(at(start, 200));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        observe(&limits, Some(&A), 6_000, at(start, 250));
        observe(&limits, None, 4_000, at(start, 250));
        limits.maintain(at(start, 300));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
    }

    #[test]
    fn test_high_cardinality_replacement_never_invents_dominant_digest() {
        let mut config = settings();
        config.max_digests = 2;
        let limits = AutoSqlCpuLimits::new(config, 100, 100);
        let start = Instant::now();
        observe_after_parent_exhaustion(&limits, start);
        for byte in 0..100 {
            observe(&limits, Some(&[byte; 32]), 100, at(start, 50));
        }
        {
            let ledger = limits.existing(KEYSPACE).unwrap();
            let state = ledger.lock().unwrap();
            match &state.mode {
                Mode::Observing(candidates) => {
                    assert_eq!(candidates.0.len(), 2);
                    assert!(
                        candidates
                            .0
                            .values()
                            .all(|candidate| candidate.count == 5_000)
                    );
                }
                _ => panic!("expected bounded discovery table"),
            }
        }
        limits.maintain(at(start, 100));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        // A real heavy hitter still wins after replacement; the previous
        // observation window's approximate counts cannot carry across windows.
        for byte in 3..23 {
            observe(&limits, Some(&[byte; 32]), 100, at(start, 150));
        }
        observe(&limits, Some(&A), 8_000, at(start, 150));
        limits.maintain(at(start, 200));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
    }

    #[test]
    fn test_child_debt_preserves_target_and_other_digests_progress() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        let selected = select_a(&limits, start);
        assert!(limits.observe_cpu(KEYSPACE, Some(&A), 48_001, quota, selected));
        assert_eq!(child_balance(&limits), -40_001);
        assert!(
            limits
                .retry_at(KEYSPACE, Some(&B), quota, selected)
                .is_some()
        );
        // Both budgets initially have debt. The faster parent recovers first,
        // allowing other digests while the selected child remains blocked.
        for ms in [100, 200, 300, 400, 500] {
            let now = at(selected, ms);
            limits.maintain(now);
            assert_eq!(limits.target_digest(KEYSPACE), Some(A));
            if ms >= 400 {
                assert_eq!(limits.retry_at(KEYSPACE, Some(&B), quota, now), None);
                assert_eq!(limits.retry_at(KEYSPACE, None, quota, now), None);
            }
        }
        assert_eq!(child_balance(&limits), -1);
        assert_eq!(
            limits.retry_at(KEYSPACE, Some(&A), quota, at(selected, 500)),
            Some(at(selected, 500) + Duration::from_micros(25))
        );
    }

    #[test]
    fn test_actual_child_denials_restart_sustained_quiet_cooldown() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        let selected = select_a(&limits, start);
        let boundary = at(selected, 50);
        // The new window has zero CPU and zero debt, but an actual child
        // admission denial must still reset its sustained-quiet counter.
        observe(&limits, Some(&A), 8_000, boundary - Duration::from_nanos(1));
        limits.maintain(boundary);
        assert!(
            limits
                .retry_at(KEYSPACE, Some(&A), quota, boundary)
                .is_some()
        );
        assert_eq!(limits.retry_at(KEYSPACE, Some(&B), quota, boundary), None);
        {
            let ledger = limits.existing(KEYSPACE).unwrap();
            let state = ledger.lock().unwrap();
            assert!(state.child_denied);
            assert!(!state.child_debt && !state.parent_pressure);
            assert_eq!(state.cpu_us, 0);
        }
        limits.maintain(at(boundary, 100));
        limits.maintain(at(boundary, 200));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
        limits.maintain(at(boundary, 300));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        let ledger = limits.existing(KEYSPACE).unwrap();
        assert!(matches!(ledger.lock().unwrap().mode, Mode::Cold));
    }

    #[test]
    fn test_low_usage_without_denial_releases_after_consecutive_windows() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        let selected = select_a(&limits, start);
        limits.maintain(at(selected, 50));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
        // A busy intervening window prevents two nonconsecutive quiet
        // windows from releasing the cap.
        observe(&limits, Some(&B), 6_000, at(selected, 100));
        limits.maintain(at(selected, 150));
        limits.maintain(at(selected, 250));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
        limits.maintain(at(selected, 350));
        assert_eq!(limits.target_digest(KEYSPACE), None);
    }

    #[test]
    fn test_quota_update_integrates_old_window_rate_and_preserves_debt() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 1_000);
        let start = Instant::now();
        let rate = AtomicU64::new(QUOTA);
        let quota = || Some(rate.load(Ordering::SeqCst));
        limits.retry_at(KEYSPACE, None, quota, start);
        limits.observe_cpu(KEYSPACE, Some(&A), 13_500, quota, at(start, 25));
        rate.store(QUOTA * 2, Ordering::SeqCst);
        limits.synchronize_quota(KEYSPACE, quota, at(start, 50));
        limits.maintain(at(start, 100));
        // Integral = 5,000us at the old rate + 10,000us at the new rate.
        // Using the final rate for the whole window would miss 90% pressure.
        assert!(matches!(
            limits.existing(KEYSPACE).unwrap().lock().unwrap().mode,
            Mode::Observing(_)
        ));

        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let selected = select_a(&limits, start);
        observe(&limits, Some(&A), 10_000, selected);
        limits.synchronize_quota(KEYSPACE, || Some(QUOTA * 2), at(selected, 10));
        // Ten old-rate milliseconds repay 800us, then the rate doubles.
        assert_eq!(child_balance(&limits), -1_200);
        assert_eq!(
            limits.retry_at(KEYSPACE, Some(&A), || Some(QUOTA * 2), at(selected, 10)),
            Some(at(selected, 10) + Duration::from_nanos(7_506_250))
        );
        limits.synchronize_quota(KEYSPACE, || Some(QUOTA / 2), at(selected, 15));
        assert_eq!(child_balance(&limits), -400);
    }

    #[test]
    fn test_retry_wakes_at_observation_boundary_before_long_refill() {
        let limits = AutoSqlCpuLimits::new(settings(), 10_000, 10_000);
        let start = Instant::now();
        assert!(limits.observe_cpu(KEYSPACE, Some(&A), QUOTA * 2, quota, start));
        assert_eq!(
            limits.retry_at(KEYSPACE, Some(&A), quota, start),
            Some(at(start, 100))
        );
    }

    #[test]
    fn test_unknown_and_unlimited_quotas_release_without_consuming_slots() {
        let mut config = settings();
        config.max_tenants = 1;
        let limits = AutoSqlCpuLimits::new(config, 100, 100);
        let start = Instant::now();
        for missing in [None, Some(0), Some(u64::MAX)] {
            assert_eq!(limits.retry_at(1, Some(&A), || missing, start), None);
            assert!(!limits.observe_cpu(1, Some(&A), u64::MAX, || missing, start));
            assert!(limits.keyspace_ids().is_empty());
        }
        let selected = select_a(&limits, start);
        observe(&limits, Some(&A), 100_000, selected);
        limits.synchronize_quota(KEYSPACE, || None, selected);
        assert_eq!(limits.target_digest(KEYSPACE), None);
        assert!(limits.keyspace_ids().is_empty());
        assert_eq!(limits.retry_at(1, None, quota, selected), None);
        assert_eq!(limits.keyspace_ids(), vec![1]);
    }

    #[test]
    fn test_capacity_blocks_untracked_finite_parent_and_idle_reclaims() {
        let mut config = settings();
        config.max_tenants = 1;
        let limits = AutoSqlCpuLimits::new(config, 100, 100);
        let start = Instant::now();
        assert_eq!(limits.retry_at(1, None, quota, start), None);
        assert_eq!(limits.retry_at(2, None, quota, start), Some(at(start, 100)));
        assert!(limits.observe_cpu(2, Some(&A), 1, quota, start));
        // Unknown quota cannot consume a slot or inherit fail-closed behavior.
        assert_eq!(limits.retry_at(3, None, || None, start), None);
        assert_eq!(limits.keyspace_ids(), vec![1]);
        assert_eq!(limits.retry_at(2, None, quota, at(start, 1_000)), None);
        assert_eq!(limits.keyspace_ids(), vec![2]);
    }

    #[test]
    fn test_idle_cleanup_preserves_debt_and_active_admission() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        assert!(limits.observe_cpu(KEYSPACE, None, 1_000_000, quota, start));
        limits.maintain(at(start, 2_000));
        assert_eq!(limits.keyspace_ids(), vec![KEYSPACE]);
        limits.retry_at(KEYSPACE, None, quota, at(start, 9_999));
        limits.maintain(at(start, 10_000));
        assert_eq!(limits.keyspace_ids(), vec![KEYSPACE]);
        limits.maintain(at(start, 11_000));
        assert!(limits.keyspace_ids().is_empty());
    }

    #[test]
    fn test_dry_run_reset_clears_debt_but_preserves_selected_digest() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        let selected = select_a(&limits, start);
        assert!(limits.observe_cpu(KEYSPACE, Some(&A), 100_000, quota, selected));
        assert!(
            limits
                .retry_at(KEYSPACE, Some(&A), quota, selected)
                .is_some()
        );
        limits.reset_after_dry_run();
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
        assert_eq!(child_balance(&limits), 8_000);
        assert_eq!(limits.retry_at(KEYSPACE, Some(&A), quota, selected), None);
        let ledger = limits.existing(KEYSPACE).unwrap();
        let state = ledger.lock().unwrap();
        assert_eq!(state.parent.as_ref().unwrap().balance, i128::from(QUOTA));
        assert_eq!(state.cpu_us, 100_000);
        assert!(!state.parent_pressure && !state.child_debt && !state.child_denied);
    }

    #[test]
    fn test_concurrent_charges_share_one_parent_and_exact_child_ledger() {
        let limits = Arc::new(AutoSqlCpuLimits::new(settings(), 100, 100));
        let start = Instant::now();
        let selected = select_a(&limits, start);
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let limits = limits.clone();
                std::thread::spawn(move || {
                    for _ in 0..100 {
                        limits.observe_cpu(KEYSPACE, Some(&A), 100, quota, selected);
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let ledger = limits.existing(KEYSPACE).unwrap();
        let state = ledger.lock().unwrap();
        assert_eq!(state.parent.as_ref().unwrap().balance, -70_000);
        assert_eq!(state.cpu_us, 80_000);
        drop(state);
        assert_eq!(child_balance(&limits), -72_000);
        assert_eq!(limits.keyspace_ids(), vec![KEYSPACE]);
    }

    #[test]
    fn test_concurrent_charges_and_quota_updates_preserve_parent_and_child_debt() {
        let wait = Duration::from_secs(5);
        let limits = Arc::new(AutoSqlCpuLimits::new(settings(), 100, 100));
        let selected = select_a(&limits, Instant::now());
        let current_quota = Arc::new(AtomicU64::new(QUOTA));
        // Start both budgets in debt so shrinking capacity cannot legitimately
        // discard spare credit and obscure the exact concurrent CPU sum.
        assert!(limits.observe_cpu(KEYSPACE, Some(&A), 20_000, quota, selected));
        let (done, finished) = mpsc::channel();
        let mut starts = Vec::new();
        let mut threads = Vec::new();
        for _ in 0..8 {
            let limits = limits.clone();
            let current_quota = current_quota.clone();
            let done = done.clone();
            let (start, started) = mpsc::channel();
            starts.push(start);
            threads.push(std::thread::spawn(move || {
                started.recv_timeout(wait).unwrap();
                for _ in 0..100 {
                    limits.observe_cpu(
                        KEYSPACE,
                        Some(&A),
                        100,
                        || Some(current_quota.load(Ordering::SeqCst)),
                        selected,
                    );
                }
                done.send(()).unwrap();
            }));
        }
        drop(done);
        for start in starts {
            start.send(()).unwrap();
        }
        for _ in 0..100 {
            for quota in [QUOTA / 2, QUOTA * 2] {
                current_quota.store(quota, Ordering::SeqCst);
                limits.synchronize_quota(
                    KEYSPACE,
                    || Some(current_quota.load(Ordering::SeqCst)),
                    selected,
                );
            }
        }
        for _ in 0..8 {
            finished.recv_timeout(wait).unwrap();
        }
        for thread in threads {
            thread.join().unwrap();
        }
        current_quota.store(QUOTA, Ordering::SeqCst);
        limits.synchronize_quota(KEYSPACE, quota, selected);
        {
            let ledger = limits.existing(KEYSPACE).unwrap();
            let state = ledger.lock().unwrap();
            assert_eq!(state.cpu_us, 100_000);
            assert_eq!(state.parent.as_ref().unwrap().balance, -90_000);
        }
        assert_eq!(child_balance(&limits), -92_000);

        // Repayment uses the final rate. The shared parent recovers before
        // the child, so only the selected digest remains blocked.
        let parent_repaid = at(selected, 1_100);
        limits.maintain(parent_repaid);
        assert_eq!(child_balance(&limits), -4_000);
        assert_eq!(
            limits.retry_at(KEYSPACE, Some(&B), quota, parent_repaid),
            None
        );
        assert!(
            limits
                .retry_at(KEYSPACE, Some(&A), quota, parent_repaid)
                .is_some()
        );
        limits.maintain(at(selected, 1_200));
        assert_eq!(child_balance(&limits), 4_000);
        assert_eq!(
            limits.retry_at(KEYSPACE, Some(&A), quota, at(selected, 1_200)),
            None
        );
    }

    #[test]
    fn test_seventy_and_eighty_percent_caps_sustain_rate_after_burst_and_debt() {
        for ratio in [0.7, 0.8] {
            let mut config = settings();
            config.max_ratio = ratio;
            let limits = AutoSqlCpuLimits::new(config, 100, 200);
            let start = Instant::now();
            let selected = select_a(&limits, start);
            let child_rate = (QUOTA as f64 * ratio) as u64;
            // A two-interval burst is allowed, but exceeding it creates debt
            // and consumes the next interval instead of minting fresh credit.
            let initial_cpu = child_rate * 3;
            assert!(limits.observe_cpu(KEYSPACE, Some(&A), initial_cpu, quota, selected));
            assert_eq!(child_balance(&limits), -i128::from(child_rate));
            let mut charged = initial_cpu;
            for window in 1..=100 {
                let now = selected + Duration::from_millis(window * 100);
                limits.maintain(now);
                assert_eq!(limits.target_digest(KEYSPACE), Some(A));
                if window == 1 {
                    assert_eq!(child_balance(&limits), 0);
                    assert!(limits.retry_at(KEYSPACE, Some(&A), quota, now).is_some());
                } else {
                    assert_eq!(child_balance(&limits), i128::from(child_rate));
                    assert_eq!(limits.retry_at(KEYSPACE, Some(&A), quota, now), None);
                    assert!(limits.observe_cpu(KEYSPACE, Some(&A), child_rate, quota, now));
                    charged += child_rate;
                }
                assert_eq!(limits.retry_at(KEYSPACE, Some(&B), quota, now), None);
            }
            // Initial capacity + exactly 100 intervals of refill accounts for
            // every charged microsecond, at both configured ratios.
            assert_eq!(charged, child_rate * 102);
            assert_eq!(child_balance(&limits), 0);
        }
    }

    #[test]
    fn test_below_high_watermark_stays_cold_and_retriggers_after_cooldown() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 1_000);
        let start = Instant::now();
        limits.retry_at(KEYSPACE, None, quota, start);
        for window in 0..5 {
            observe(&limits, Some(&A), 8_999, at(start, window * 100 + 50));
            limits.maintain(at(start, (window + 1) * 100));
            let ledger = limits.existing(KEYSPACE).unwrap();
            assert!(matches!(ledger.lock().unwrap().mode, Mode::Cold));
        }
        observe(&limits, Some(&A), 9_000, at(start, 550));
        limits.maintain(at(start, 600));
        observe(&limits, Some(&A), 8_000, at(start, 650));
        limits.maintain(at(start, 700));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
        limits.maintain(at(start, 900));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        {
            let ledger = limits.existing(KEYSPACE).unwrap();
            assert!(matches!(ledger.lock().unwrap().mode, Mode::Cold));
        }
        // A later hot period starts an empty table and can select a different
        // exact digest without inheriting the old child's debt or evidence.
        observe(&limits, Some(&B), 9_000, at(start, 950));
        limits.maintain(at(start, 1_000));
        observe(&limits, Some(&B), 8_000, at(start, 1_050));
        limits.maintain(at(start, 1_100));
        assert_eq!(limits.target_digest(KEYSPACE), Some(B));
    }

    #[test]
    fn test_repeated_capacity_denials_scan_existing_tenants_at_most_once_per_window() {
        let mut config = settings();
        config.max_tenants = 1;
        let limits = AutoSqlCpuLimits::new(config, 100, 100);
        let start = Instant::now();
        limits.retry_at(KEYSPACE, None, quota, start);
        for ms in 1..100 {
            assert!(limits.retry_at(7, None, quota, at(start, ms)).is_some());
            let ledger = limits.existing(KEYSPACE).unwrap();
            // A sweep advances existing ledgers. Only the initial saturation
            // may do so; later denied requests must not scan and lock them.
            assert_eq!(ledger.lock().unwrap().accounted_until, at(start, 1));
        }
        assert!(limits.retry_at(7, None, quota, at(start, 101)).is_some());
        let ledger = limits.existing(KEYSPACE).unwrap();
        assert_eq!(ledger.lock().unwrap().accounted_until, at(start, 101));
        assert_eq!(limits.keyspace_ids(), vec![KEYSPACE]);
    }

    #[test]
    fn test_minimum_cpu_applies_to_digest_evidence_not_tenant_total() {
        let limits = AutoSqlCpuLimits::new(settings(), 100, 100);
        let start = Instant::now();
        observe_after_parent_exhaustion(&limits, start);
        observe(&limits, Some(&A), 900, at(start, 50));
        observe(&limits, None, 200, at(start, 50));
        limits.maintain(at(start, 100));
        assert_eq!(limits.target_digest(KEYSPACE), None);
        observe(&limits, Some(&A), 1_000, at(start, 150));
        observe(&limits, None, 200, at(start, 150));
        limits.maintain(at(start, 200));
        assert_eq!(limits.target_digest(KEYSPACE), Some(A));
    }

    #[test]
    fn test_uniform_quota_snapshot_serializes_with_ledger_publication() {
        let wait = Duration::from_secs(5);
        let limits = Arc::new(AutoSqlCpuLimits::new(settings(), 100, 100));
        let start = Instant::now();
        limits.retry_at(KEYSPACE, None, quota, start);

        // Hold the map shard so collection cannot finish. The snapshot must
        // retain creation serialization throughout collection, rather than
        // merely taking and releasing that lock before iterating the map.
        let shard = limits.tenants.get_mut(&KEYSPACE).unwrap();
        let snapshot_limits = limits.clone();
        let (snapshot_done, snapshot_result) = mpsc::channel();
        let snapshot = std::thread::spawn(move || {
            snapshot_done.send(snapshot_limits.keyspace_ids()).unwrap();
        });
        let deadline = Instant::now() + wait;
        let held_creation = loop {
            match limits.creation.try_lock() {
                Err(TryLockError::WouldBlock) => break true,
                Err(TryLockError::Poisoned(_)) => panic!("creation mutex poisoned"),
                Ok(guard) => drop(guard),
            }
            if Instant::now() >= deadline {
                break false;
            }
            std::thread::yield_now();
        };
        drop(shard);
        let ids = snapshot_result.recv_timeout(wait).unwrap();
        snapshot.join().unwrap();
        assert!(
            held_creation,
            "snapshot must serialize with ledger creation"
        );
        assert_eq!(ids, vec![KEYSPACE]);

        let limits = Arc::new(AutoSqlCpuLimits::new(settings(), 100, 100));
        let current_quota = Arc::new(AtomicU64::new(QUOTA));
        let (quota_read, quota_read_done) = mpsc::channel();
        let (publish, may_publish) = mpsc::channel();
        let (creator_done, creator_result) = mpsc::channel();
        let creator_limits = limits.clone();
        let creator_quota = current_quota.clone();
        let creator = std::thread::spawn(move || {
            let exhausted = creator_limits.observe_cpu(
                KEYSPACE,
                None,
                QUOTA * 2,
                || {
                    let old_quota = creator_quota.load(Ordering::SeqCst);
                    quota_read.send(()).unwrap();
                    may_publish.recv_timeout(wait).unwrap();
                    Some(old_quota)
                },
                start,
            );
            creator_done.send(exhausted).unwrap();
        });
        quota_read_done.recv_timeout(wait).unwrap();
        current_quota.store(QUOTA / 2, Ordering::SeqCst);

        // The uniform update changes its authoritative value before taking
        // the snapshot, while creation still owns a read of the old value.
        let (snapshot_started, snapshot_started_done) = mpsc::channel();
        let (update_done, update_result) = mpsc::channel();
        let snapshot_limits = limits.clone();
        let snapshot_quota = current_quota.clone();
        let update = std::thread::spawn(move || {
            snapshot_started.send(()).unwrap();
            let ids = snapshot_limits.keyspace_ids();
            for &keyspace_id in &ids {
                snapshot_limits.synchronize_quota(
                    keyspace_id,
                    || Some(snapshot_quota.load(Ordering::SeqCst)),
                    at(start, 50),
                );
            }
            update_done.send(ids).unwrap();
        });
        snapshot_started_done.recv_timeout(wait).unwrap();
        publish.send(()).unwrap();
        assert!(creator_result.recv_timeout(wait).unwrap());
        assert_eq!(update_result.recv_timeout(wait).unwrap(), vec![KEYSPACE]);
        creator.join().unwrap();
        update.join().unwrap();
        let ledger = limits.existing(KEYSPACE).unwrap();
        let state = ledger.lock().unwrap();
        assert_eq!(state.quota, Some(QUOTA / 2));
        assert_eq!(state.parent.as_ref().unwrap().rate, QUOTA / 2);
        // The old rate repays 5,000us before the transition; synchronization
        // retains the remaining debt instead of resetting the new budget.
        assert_eq!(state.parent.as_ref().unwrap().balance, -5_000);
    }
}
