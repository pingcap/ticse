// Copyright 2026 PingCAP, Inc.

//! Deterministic byte accounting and tenant selection for Store flow control.
//!
//! The caller owns timers, request cancellation and the legacy-mode handoff.
//! This policy never estimates CPU cost or reserves per-tenant bandwidth.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

use rfengine::WalPressureSnapshot;

use super::{
    backend_ready::{
        Conditions as BackendConditions, Feedback as BackendFeedback,
        Observation as BackendObservation,
    },
    raft_io_batch_shadow::{
        Cohort as RaftIoCohort, Load as RaftIoLoad, MultiAttribution as RaftIoMultiAttribution,
        Safety as RaftIoSafety,
    },
};

const CONTROL_INTERVAL: Duration = Duration::from_millis(100);
const STALE_AFTER: Duration = Duration::from_secs(3);
const HEALTHY_WINDOW: Duration = Duration::from_secs(5);
const RESIDENCY: Duration = Duration::from_secs(10);
const IDLE_RETENTION: Duration = Duration::from_secs(60);
const MAX_KEYSPACES: usize = 4096;
const MAX_PENDING_REQUESTS: usize = 8192;
const MAX_TENANT_PENDING_REQUESTS: usize = 2048;
const WINDOW_COUNT: u64 = 50;
const MIN_PRESSURE_INTERVAL: Duration = Duration::from_millis(500);
const GROWTH_PRESSURE_HORIZON: Duration = Duration::from_secs(10);
const GROWTH_RATE_FACTOR: f64 = 0.85;
const RECOVERY_RATE_FACTOR: f64 = 1.1;
const RAFT_IO_DOMINANT_SHARE: f64 = 0.8;
const RAFT_IO_COHORT_OUTSIDE_LOAD_RATIO: f64 = 0.5;

/// Bounded reasons why a tenant is retained or being released.
pub const EXIT_STATES: &[&str] = &[
    "bypass",
    "fallback",
    "residency",
    "memory_growth",
    "load",
    "budget",
    "eligible",
    "draining",
    "observing",
];

/// One observation from the existing StoreLimiter pressure curve.
#[derive(Clone, Copy, Debug)]
pub struct Pressure {
    pub usage: u64,
    pub soft: u64,
    pub hard: u64,
    pub min_rate: f64,
    pub rate: f64,
    /// Exact source timestamp: repeated control polls must not repeat feedback.
    pub observed_at: Instant,
    pub age: Duration,
    pub process_pressure: bool,
}

/// A bounded queue rejected a request before charging any Store bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueFull {
    Bytes,
    Requests,
    Keyspaces,
}

/// A once-owned receipt for a request that passed the Store control point.
///
/// The owner must finish it with `complete` or `refund`. Moving the receipt,
/// rather than copying its charge, prevents accidental duplicate settlement.
#[derive(Debug)]
pub struct Grant {
    pub id: u64,
    pub keyspace: u32,
    pub bytes: usize,
    pub limited: bool,
    charge: usize,
}

/// Store-level diagnostics; byte rates describe grants, not disk throughput.
#[derive(Clone, Copy, Debug)]
pub struct Snapshot {
    pub total_rate: f64,
    pub bypass_rate: f64,
    pub limited_rate: f64,
    pub balance: f64,
    pub pending_bytes: usize,
    pub pending_requests: usize,
    pub inflight_bytes: usize,
    pub inflight_requests: usize,
    pub keyspaces: usize,
    pub limited_keyspaces: usize,
    pub reason: &'static str,
    pub joins: u64,
    pub exits: u64,
    pub trial_failures: u64,
    pub source_rate: f64,
    pub growth_rate: f64,
    pub growth_rate_limit: f64,
    pub growth_cuts: u64,
    pub global_fallback: bool,
    pub emergency_active: bool,
    pub fallback_hold_seconds: f64,
    pub exit_trials: usize,
    pub wal_source_available: bool,
    pub wal_current_epoch: u32,
    pub wal_compacted_epoch: u32,
    pub wal_ring_len: usize,
    pub wal_reuse_headroom: usize,
    /// WAL reuse pressure blocks performance-cap increases, not grants.
    pub wal_recovery_blocked: bool,
    pub backend_ready_rate_control_enabled: bool,
    pub raft_io_rate_control_enabled: bool,
    pub raft_io_rate_limit: f64,
    pub raft_io_rate_binding: bool,
    pub backend_rate_limit: f64,
    pub backend_cuts: u64,
    pub backend_probes: u64,
    pub backend_rollbacks: u64,
    pub backend_probe_age_seconds: f64,
    pub backend_probe_cooldown_seconds: f64,
}

/// An on-demand view for a bounded keyspace metrics allowlist.
#[derive(Clone, Copy, Debug)]
pub struct TenantSnapshot {
    pub limited: bool,
    pub pending_bytes: usize,
    pub pending_requests: usize,
    /// Age of the FIFO head, zero when no request is waiting for permission.
    pub oldest_pending_age_seconds: f64,
    pub offered_rate: f64,
    pub granted_rate: f64,
    pub residency_seconds: f64,
    pub inflight_requests: usize,
    pub inflight_bytes: usize,
    pub last_wait_age_seconds: f64,
    pub exit_state: &'static str,
}

#[derive(Default)]
struct Window {
    tick: u64,
    offered: u64,
    granted: u64,
}

struct Pending {
    id: u64,
    bytes: usize,
    enqueued_at: Instant,
}

struct Tenant {
    windows: VecDeque<Window>,
    queue: VecDeque<Pending>,
    pending_bytes: usize,
    inflight: usize,
    inflight_bytes: usize,
    virtual_bytes: u128,
    limited: bool,
    joined_at: Instant,
    last_activity: Instant,
    last_wait: Instant,
    next_exit: Instant,
    cooldown: Duration,
}

impl Tenant {
    fn new(now: Instant, virtual_bytes: u128, limited: bool) -> Self {
        Self {
            windows: VecDeque::new(),
            queue: VecDeque::new(),
            pending_bytes: 0,
            inflight: 0,
            inflight_bytes: 0,
            virtual_bytes,
            limited,
            joined_at: now,
            last_activity: now,
            last_wait: now,
            next_exit: now + RESIDENCY,
            cooldown: RESIDENCY,
        }
    }

    fn record(&mut self, tick: u64, offered: u64, granted: u64, now: Instant) {
        while self
            .windows
            .front()
            .is_some_and(|w| tick.saturating_sub(w.tick) >= WINDOW_COUNT)
        {
            self.windows.pop_front();
        }
        if self.windows.back().is_none_or(|w| w.tick != tick) {
            self.windows.push_back(Window {
                tick,
                ..Window::default()
            });
        }
        let window = self.windows.back_mut().unwrap();
        window.offered = window.offered.saturating_add(offered);
        window.granted = window.granted.saturating_add(granted);
        self.last_activity = now;
    }

    fn rates(&self, tick: u64) -> Rates {
        let mut rates = Rates::default();
        for window in &self.windows {
            let age = tick.saturating_sub(window.tick);
            if age < 10 {
                rates.offered_short += window.offered as f64;
                rates.granted_short += window.granted as f64;
            }
            if age < WINDOW_COUNT {
                rates.offered_long += window.offered as f64 / 5.0;
                rates.granted_long += window.granted as f64 / 5.0;
            }
        }
        rates
    }
}

#[derive(Clone, Copy, Default)]
struct Rates {
    offered_short: f64,
    offered_long: f64,
    granted_short: f64,
    granted_long: f64,
}

impl Rates {
    fn offered(self) -> f64 {
        self.offered_short.max(self.offered_long)
    }

    fn load(self) -> f64 {
        self.offered()
            .max(self.granted_short)
            .max(self.granted_long)
    }
}

#[derive(Clone, Copy)]
struct RaftIoCandidate {
    keyspace: u32,
    demand: f64,
    rates: Rates,
}

impl RaftIoCandidate {
    fn has_recent_traffic(self) -> bool {
        self.rates.offered_short > 0.0 || self.rates.granted_short > 0.0
    }
}

#[derive(Default)]
struct RaftIoCandidates {
    // The fourth writer bounds the load outside the largest possible cohort.
    largest: [Option<RaftIoCandidate>; 4],
    demand: f64,
    reserve: f64,
    recent_writers: usize,
}

impl RaftIoCandidates {
    fn observe(&mut self, candidate: RaftIoCandidate) {
        self.demand += candidate.demand;
        self.reserve += candidate.rates.load();
        self.recent_writers += usize::from(candidate.has_recent_traffic());
        // The policy iterates by keyspace ID, so ties already have stable order.
        if let Some(index) = self
            .largest
            .iter()
            .position(|old| old.is_none_or(|old| candidate.demand > old.demand))
        {
            self.largest[index..].rotate_right(1);
            self.largest[index] = Some(candidate);
        }
    }

    fn attribution(&self, grant: f64, min_rate: f64) -> Option<RaftIoMultiAttribution> {
        let [Some(first), Some(second), Some(third), fourth] = self.largest else {
            return None;
        };
        // Require a distinct lighter writer outside the heavy group. Avoid
        // assigning the shared backlog to an arbitrary subset of equal writers.
        let (cohort, count) = if third.demand < second.demand * RAFT_IO_COHORT_OUTSIDE_LOAD_RATIO {
            let mut ids = [first.keyspace, second.keyspace];
            ids.sort_unstable();
            (RaftIoCohort::Pair(ids), 2)
        } else if fourth.is_some_and(|outside| {
            outside.demand < third.demand * RAFT_IO_COHORT_OUTSIDE_LOAD_RATIO
        }) {
            let mut ids = [first.keyspace, second.keyspace, third.keyspace];
            ids.sort_unstable();
            (RaftIoCohort::Triple(ids), 3)
        } else {
            return None;
        };
        let mut cohort_demand = 0.0;
        let mut cohort_grant = 0.0;
        let mut cohort_reserve = 0.0;
        let mut recent_writers = 0;
        let mut all_granting = true;
        for writer in self.largest[..count].iter().flatten() {
            cohort_demand += writer.demand;
            cohort_grant += writer.rates.granted_long;
            cohort_reserve += writer.rates.load();
            recent_writers += usize::from(writer.has_recent_traffic());
            all_granting &= writer.rates.granted_short > 0.0;
        }
        if recent_writers == self.recent_writers
            || cohort_demand < self.demand * RAFT_IO_DOMINANT_SHARE
        {
            return None;
        }
        Some(RaftIoMultiAttribution {
            cohort,
            grant_share: if grant > 0.0 {
                cohort_grant / grant
            } else {
                0.0
            },
            grants_qualified: all_granting
                && cohort_grant >= min_rate
                && cohort_grant >= grant * RAFT_IO_DOMINANT_SHARE,
            bypass_budget: (self.reserve - cohort_reserve).max(0.0),
        })
    }
}

struct ExitTrial {
    // None until all previously queued requests receive their old-ledger grant.
    started: Option<Instant>,
    demand_floor: f64,
}

/// One shared byte bucket and a bounded collection of tenant FIFO queues.
///
/// Classification scans at most `MAX_KEYSPACES` once per control interval.
/// Enqueue and grant selection only touch ordered indexes and one tenant.
pub struct Policy {
    origin: Instant,
    burst: Duration,
    max_pending_bytes: usize,
    max_tenant_pending_bytes: usize,
    tenants: BTreeMap<u32, Tenant>,
    requests: BTreeMap<u64, u32>,
    // Unrestricted tenants sort before limited tenants. Only nonempty queues
    // have an entry; a grant changes one virtual-time key, not the whole map.
    ready: BTreeSet<(bool, u128, u32)>,
    next_id: u64,
    virtual_floor: u128,
    pending_bytes: usize,
    inflight_bytes: usize,
    inflight_requests: usize,
    balance: f64,
    total_rate: f64,
    // Keep memory recovery independent of the optional latency feedback caps.
    memory_rate: f64,
    bypass_rate: f64,
    limited_rate: f64,
    // Retire old limited debt after the last finite cap disappears. This
    // rate never creates positive credit or throttles unrestricted grants.
    debt_repayment_rate: f64,
    last_refill: Instant,
    last_control: Option<Instant>,
    last_recovery_step: Instant,
    healthy_since: Option<Instant>,
    fallback_until: Instant,
    global_fallback: bool,
    reason: &'static str,
    previous_usage: Option<(Instant, u64)>,
    usage_growth: f64,
    source_rate: f64,
    growth_rate_limit: f64,
    growing_samples: u64,
    growth_cuts: u64,
    growth_healthy_since: Option<Instant>,
    growth_idle_since: Option<Instant>,
    wal_pressure: Option<WalPressureSnapshot>,
    wal_recovery_healthy_since: Option<Instant>,
    backend_observation: Option<BackendObservation>,
    backend_feedback: BackendFeedback,
    backend_ready_rate_control_enabled: bool,
    raft_io_rate_control_enabled: bool,
    raft_io_rate_limit: f64,
    last_limited_wait: Instant,
    emergency_active: bool,
    // Cached once per classification, keeping allowlisted diagnostics O(1).
    exit_average_share: f64,
    metadata_overflow_until: Instant,
    trials: BTreeMap<u32, ExitTrial>,
    joins: u64,
    exits: u64,
    trial_failures: u64,
}

impl Policy {
    /// Creates an empty policy. No initial or accumulated idle credit is given.
    pub fn new(burst: Duration, max_pending_bytes: usize, now: Instant) -> Self {
        // A disabled legacy scheduler threshold must not mean an unbounded
        // queue, or reject every request when tenant-aware mode is enabled.
        let max_pending_bytes = if max_pending_bytes == 0 {
            1 << 30
        } else {
            max_pending_bytes
        };
        Self {
            origin: now,
            burst,
            max_pending_bytes,
            max_tenant_pending_bytes: (max_pending_bytes / 10 * 3).max(1),
            tenants: BTreeMap::new(),
            requests: BTreeMap::new(),
            ready: BTreeSet::new(),
            next_id: 1,
            virtual_floor: 0,
            pending_bytes: 0,
            inflight_bytes: 0,
            inflight_requests: 0,
            balance: 0.0,
            total_rate: f64::INFINITY,
            memory_rate: f64::INFINITY,
            bypass_rate: 0.0,
            limited_rate: 0.0,
            debt_repayment_rate: 0.0,
            last_refill: now,
            last_control: None,
            last_recovery_step: now,
            healthy_since: None,
            fallback_until: now,
            global_fallback: false,
            reason: "normal",
            previous_usage: None,
            usage_growth: 0.0,
            source_rate: f64::INFINITY,
            growth_rate_limit: f64::INFINITY,
            growing_samples: 0,
            growth_cuts: 0,
            growth_healthy_since: None,
            growth_idle_since: None,
            wal_pressure: None,
            wal_recovery_healthy_since: None,
            backend_observation: None,
            backend_feedback: BackendFeedback::new(now),
            backend_ready_rate_control_enabled: true,
            raft_io_rate_control_enabled: false,
            raft_io_rate_limit: f64::INFINITY,
            last_limited_wait: now,
            emergency_active: false,
            exit_average_share: 0.0,
            metadata_overflow_until: now,
            trials: BTreeMap::new(),
            joins: 0,
            exits: 0,
            trial_failures: 0,
        }
    }

    fn window_tick(&self, now: Instant) -> u64 {
        now.saturating_duration_since(self.origin).as_millis() as u64 / 100
    }

    /// Caches the latest lock-free WAL observation. Feedback runs only at the
    /// normal control cadence, using its own clock rather than the memory
    /// sample timestamp. No source preserves the memory-only policy.
    pub fn set_wal_pressure(&mut self, pressure: Option<WalPressureSnapshot>) {
        self.wal_pressure = pressure;
    }

    /// Caches an independent callback observation; no feedback runs here.
    pub fn set_backend_observation(&mut self, observation: BackendObservation) {
        self.backend_observation = Some(observation);
    }

    /// Invalidates decision windows without changing the finite cap or ledger.
    pub fn reset_backend_evidence(&mut self, target: Duration, now: Instant) {
        self.backend_observation = None;
        self.backend_feedback.reset(target, now);
    }

    fn ensure_tenant(&mut self, keyspace: u32, now: Instant) -> Result<(), QueueFull> {
        if self.tenants.contains_key(&keyspace) {
            return Ok(());
        }
        if self.tenants.len() == MAX_KEYSPACES {
            self.metadata_overflow_until = now + HEALTHY_WINDOW;
            return Err(QueueFull::Keyspaces);
        }
        self.tenants.insert(
            keyspace,
            Tenant::new(now, self.virtual_floor, self.global_fallback),
        );
        Ok(())
    }

    /// Records demand even when legacy flow control will perform the wait.
    pub fn record_offered(&mut self, keyspace: u32, bytes: usize, now: Instant) {
        if self.ensure_tenant(keyspace, now).is_ok() {
            let tick = self.window_tick(now);
            self.tenants
                .get_mut(&keyspace)
                .unwrap()
                .record(tick, bytes as u64, 0, now);
        }
    }

    /// Records actual legacy grants for shadow classification, without
    /// charging.
    pub fn record_observed(&mut self, keyspace: u32, bytes: usize, now: Instant) {
        if self.ensure_tenant(keyspace, now).is_ok() {
            let tick = self.window_tick(now);
            self.tenants
                .get_mut(&keyspace)
                .unwrap()
                .record(tick, 0, bytes as u64, now);
        }
    }

    /// Enqueues one prepared request without reserving future bucket credit.
    pub fn enqueue(&mut self, keyspace: u32, bytes: usize, now: Instant) -> Result<u64, QueueFull> {
        self.record_offered(keyspace, bytes, now);
        self.ensure_tenant(keyspace, now)?;
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        if self.requests.len() >= MAX_PENDING_REQUESTS
            || tenant.queue.len() >= MAX_TENANT_PENDING_REQUESTS
            || self.next_id == u64::MAX
        {
            return Err(QueueFull::Requests);
        }
        if bytes > self.max_pending_bytes.saturating_sub(self.pending_bytes)
            || bytes
                > self
                    .max_tenant_pending_bytes
                    .saturating_sub(tenant.pending_bytes)
        {
            return Err(QueueFull::Bytes);
        }
        let id = self.next_id;
        self.next_id += 1;
        if tenant.queue.is_empty() {
            tenant.virtual_bytes = tenant.virtual_bytes.max(self.virtual_floor);
            self.ready
                .insert((tenant.limited, tenant.virtual_bytes, keyspace));
        }
        tenant.queue.push_back(Pending {
            id,
            bytes,
            enqueued_at: now,
        });
        tenant.pending_bytes += bytes;
        self.pending_bytes += bytes;
        self.requests.insert(id, keyspace);
        Ok(id)
    }

    /// Cancels an ungranted request. No byte refund is necessary.
    pub fn cancel_pending(&mut self, id: u64, now: Instant) -> bool {
        let Some(keyspace) = self.requests.remove(&id) else {
            return false;
        };
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        let position = tenant.queue.iter().position(|r| r.id == id).unwrap();
        let request = tenant.queue.remove(position).unwrap();
        tenant.pending_bytes -= request.bytes;
        tenant.last_activity = now;
        if now > request.enqueued_at {
            tenant.last_wait = now;
        }
        self.pending_bytes -= request.bytes;
        if tenant.queue.is_empty() {
            self.ready
                .remove(&(tenant.limited, tenant.virtual_bytes, keyspace));
        }
        self.finish_exit(keyspace, now);
        true
    }

    /// Retires a grant after writing, retaining its bucket and fairness charge.
    pub fn complete(&mut self, grant: Grant, now: Instant) {
        self.retire(&grant, now);
    }

    /// Returns a grant only when its write is known not to have been submitted.
    pub fn refund(&mut self, grant: Grant, now: Instant) {
        self.refill_managed(now);
        self.retire(&grant, now);
        if grant.charge != 0 {
            self.balance = (self.balance + grant.charge as f64).min(self.capacity());
            if let Some(tenant) = self.tenants.get_mut(&grant.keyspace) {
                self.ready
                    .remove(&(tenant.limited, tenant.virtual_bytes, grant.keyspace));
                tenant.virtual_bytes = tenant
                    .virtual_bytes
                    .saturating_sub(grant.charge as u128)
                    .max(self.virtual_floor);
                if !tenant.queue.is_empty() {
                    self.ready
                        .insert((tenant.limited, tenant.virtual_bytes, grant.keyspace));
                }
            }
        }
    }

    fn retire(&mut self, grant: &Grant, now: Instant) {
        let tenant = self.tenants.get_mut(&grant.keyspace).unwrap();
        tenant.inflight -= 1;
        tenant.inflight_bytes -= grant.bytes;
        tenant.last_activity = now;
        self.inflight_bytes -= grant.bytes;
        self.inflight_requests -= 1;
    }

    /// Configured positive-credit window, independent of the current budget.
    pub fn burst_window(&self) -> Duration {
        self.burst
    }

    /// Maximum positive credit at the current limited byte rate.
    pub fn capacity(&self) -> f64 {
        self.limited_rate * self.burst.as_secs_f64()
    }

    /// Settles elapsed time under the old window, then changes only the credit
    /// cap. Callers validate the window before applying any configuration.
    /// A same-value update does nothing and returns false.
    pub fn update_burst_window(
        &mut self,
        burst: Duration,
        now: Instant,
        pressure: Pressure,
        allow_grant: bool,
    ) -> bool {
        if burst == self.burst {
            return false;
        }
        self.refill_for_mode(now, pressure, allow_grant);
        self.burst = burst;
        self.balance = self
            .balance
            .min(if allow_grant { self.capacity() } else { 0.0 });
        true
    }

    /// WAL reuse margin qualifies only probes that raise the effective budget.
    /// Idle IO release and memory recovery do not use this qualification.
    fn wal_recovery_allowed(&self) -> bool {
        self.wal_pressure.is_none()
            || self.wal_recovery_healthy_since.is_some_and(|since| {
                self.last_control
                    .is_some_and(|now| now.saturating_duration_since(since) >= HEALTHY_WINDOW)
            })
    }

    /// Selects at most one latency feedback source and settles the old refill
    /// rate before the next control tick. Request ownership stays on this
    /// ledger.
    pub fn update_latency_rate_control(
        &mut self,
        backend: Option<bool>,
        raft_io: Option<bool>,
        now: Instant,
        pressure: Pressure,
        allow_grant: bool,
    ) -> bool {
        let backend = backend.unwrap_or(self.backend_ready_rate_control_enabled);
        let raft_io = raft_io.unwrap_or(self.raft_io_rate_control_enabled);
        if backend == self.backend_ready_rate_control_enabled
            && raft_io == self.raft_io_rate_control_enabled
        {
            return false;
        }
        self.refill_for_mode(now, pressure, allow_grant);
        let backend_was_active = self.backend_rate_control_active();
        self.backend_ready_rate_control_enabled = backend;
        self.raft_io_rate_control_enabled = raft_io;
        if backend_was_active != self.backend_rate_control_active() {
            self.backend_feedback.clear_rate(now);
            self.backend_observation = None;
        }
        if !raft_io {
            self.set_raft_io_rate_limit(f64::INFINITY);
        }
        self.last_control = None;
        true
    }

    pub fn backend_rate_control_active(&self) -> bool {
        self.backend_ready_rate_control_enabled && !self.raft_io_rate_control_enabled
    }

    pub fn raft_io_rate_control_enabled(&self) -> bool {
        self.raft_io_rate_control_enabled
    }

    /// Installs a newly sampled IO cap for the next grant decision.
    pub fn set_raft_io_rate_limit(&mut self, rate: f64) {
        if self.raft_io_rate_limit != rate {
            self.raft_io_rate_limit = rate;
            self.last_control = None;
        }
    }

    fn effective_raft_io_rate_limit(&self) -> f64 {
        // Emergency fallback applies to every tenant. Use its own safety
        // budget during the hold so the IO cap cannot also throttle victims.
        if self.raft_io_rate_control_enabled && !self.global_fallback {
            self.raft_io_rate_limit
        } else {
            f64::INFINITY
        }
    }

    fn refill_for_mode(&mut self, now: Instant, pressure: Pressure, allow_grant: bool) {
        if allow_grant {
            self.refill_managed(now);
        } else {
            self.refill(now, finite_rate(pressure), false);
        }
    }

    fn refill_managed(&mut self, now: Instant) {
        if self.total_rate.is_infinite() {
            self.refill(now, self.debt_repayment_rate, false);
            if self.balance >= 0.0 {
                self.debt_repayment_rate = 0.0;
            }
        } else {
            self.refill(now, self.limited_rate, true);
        }
    }

    fn refill(&mut self, now: Instant, rate: f64, credit_allowed: bool) {
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        self.last_refill = now;
        let cap = if credit_allowed { self.capacity() } else { 0.0 };
        self.balance = (self.balance + elapsed * rate).min(cap);
    }

    /// Updates feedback and returns immediately grantable requests.
    ///
    /// Requests may call this between control ticks, avoiding a fixed timer
    /// delay for the unrestricted path. A handoff passes `allow_grant=false`:
    /// old debt is repaid using the current Store rate, without positive
    /// credit.
    pub fn tick(&mut self, now: Instant, pressure: Pressure, allow_grant: bool) -> Vec<Grant> {
        let emergency = self.emergency_reason(pressure, now);
        let control_due = self
            .last_control
            .is_none_or(|last| now.saturating_duration_since(last) >= CONTROL_INTERVAL)
            || (emergency.is_some() && !self.global_fallback);
        // Account elapsed time at the old rate before changing the target.
        self.refill_for_mode(now, pressure, allow_grant);
        if control_due {
            self.control(now, pressure);
        }
        if !allow_grant {
            self.balance = self.balance.min(0.0);
            return Vec::new();
        }
        let mut grants = Vec::new();
        while let Some(&(limited, virtual_bytes, keyspace)) = self.ready.first() {
            let tenant = self.tenants.get_mut(&keyspace).unwrap();
            let bytes = tenant.queue.front().unwrap().bytes;
            if limited && bytes != 0 {
                let capacity = self.limited_rate * self.burst.as_secs_f64();
                let can_borrow = bytes as f64 > capacity && self.balance >= 0.0;
                if self.limited_rate <= 0.0 || (self.balance < bytes as f64 && !can_borrow) {
                    tenant.last_wait = now;
                    self.last_limited_wait = now;
                    break;
                }
            }
            self.ready.remove(&(limited, virtual_bytes, keyspace));
            let request = tenant.queue.pop_front().unwrap();
            if now > request.enqueued_at {
                tenant.last_wait = now;
                if limited {
                    self.last_limited_wait = now;
                }
            }
            self.requests.remove(&request.id);
            tenant.pending_bytes -= bytes;
            tenant.inflight += 1;
            tenant.inflight_bytes += bytes;
            self.pending_bytes -= bytes;
            self.inflight_bytes += bytes;
            self.inflight_requests += 1;
            if limited {
                self.balance -= bytes as f64;
                self.virtual_floor = self.virtual_floor.max(virtual_bytes);
                tenant.virtual_bytes = tenant.virtual_bytes.saturating_add(bytes as u128);
            }
            let tick = now.saturating_duration_since(self.origin).as_millis() as u64 / 100;
            tenant.record(tick, 0, bytes as u64, now);
            if !tenant.queue.is_empty() {
                self.ready.insert((limited, tenant.virtual_bytes, keyspace));
            }
            grants.push(Grant {
                id: request.id,
                keyspace,
                bytes,
                limited,
                charge: if limited { bytes } else { 0 },
            });
            self.finish_exit(keyspace, now);
        }
        grants
    }

    fn emergency_reason(&self, pressure: Pressure, now: Instant) -> Option<&'static str> {
        if pressure.age > STALE_AFTER || pressure.rate.is_nan() {
            Some("stale")
        } else if pressure.process_pressure {
            Some("process_memory")
        } else if pressure.hard != 0 && pressure.usage >= pressure.hard {
            Some("hard_limit")
        } else if now < self.metadata_overflow_until {
            Some("metadata_capacity")
        } else if self.usage_growth > 0.0
            && pressure.hard != 0
            && pressure.hard.saturating_sub(pressure.usage) as f64
                <= self.usage_growth * STALE_AFTER.as_secs_f64()
        {
            Some("memory_headroom")
        } else {
            None
        }
    }

    fn granted_rates(&self, tick: u64) -> (f64, f64) {
        self.tenants.values().fold((0.0, 0.0), |(short, long), t| {
            let rates = t.rates(tick);
            (short + rates.granted_short, long + rates.granted_long)
        })
    }

    fn granted_rate(&self, tick: u64) -> f64 {
        let (short, long) = self.granted_rates(tick);
        short.max(long)
    }

    // The observer only reads the existing byte ledger and safety limits.
    // Grants are local prepared write bytes, not follower or disk bytes.
    pub fn raft_io_shadow_load(&self, now: Instant, min_rate: f64) -> RaftIoLoad {
        let tick = self.window_tick(now);
        let (mut active, mut grant, mut demand, mut dominant, mut other_load) =
            (0, 0.0, 0.0, 0.0, 0.0);
        let mut dominant_load = 0.0;
        let mut dominant_granting = None;
        let mut candidates = RaftIoCandidates::default();
        for (&keyspace, tenant) in &self.tenants {
            let rates = tenant.rates(tick);
            let current =
                rates.offered_short > 0.0 || rates.granted_short > 0.0 || !tenant.queue.is_empty();
            grant += rates.granted_long;
            if !current {
                continue;
            }
            active += 1;
            demand += rates.offered();
            candidates.observe(RaftIoCandidate {
                keyspace,
                demand: rates
                    .offered()
                    .max(tenant.pending_bytes as f64 / HEALTHY_WINDOW.as_secs_f64()),
                rates,
            });
            if rates.granted_long > dominant {
                other_load += dominant_load;
                dominant = rates.granted_long;
                dominant_load = rates.load();
                dominant_granting = (rates.granted_short > 0.0).then_some(keyspace);
            } else {
                other_load += rates.load();
            }
        }
        let competition =
            active >= 2 && dominant >= min_rate && dominant >= RAFT_IO_DOMINANT_SHARE * grant;
        RaftIoLoad {
            active,
            grant,
            demand,
            competition,
            dominant_granting: dominant_granting.filter(|_| competition),
            multi: candidates.attribution(grant, min_rate),
            bypass_budget: other_load,
            safety_rate: self.memory_rate,
            recovery_allowed: self.wal_recovery_allowed(),
            queued: self.has_pending(),
            min_rate,
        }
    }

    pub fn raft_io_shadow_safety(&self, _now: Instant, pressure: Pressure) -> RaftIoSafety {
        RaftIoSafety {
            memory: self.global_fallback
                || self.emergency_active
                || pressure.process_pressure
                || pressure.age > STALE_AFTER
                || (pressure.soft != 0 && pressure.usage >= pressure.soft)
                || pressure.rate.is_finite(),
            wal: self
                .wal_pressure
                .is_some_and(|wal| wal.reuse_headroom() <= 1),
            wal_epoch: self.wal_pressure.map(|wal| wal.current_epoch_id),
            // A memory or latency cap must not teach the healthy baseline.
            learning_blocked: self.memory_rate.is_finite()
                || self.backend_feedback.rate.is_finite(),
        }
    }

    fn demand_rate(&self, tick: u64) -> f64 {
        let (short, long) = self.tenants.values().fold((0.0, 0.0), |(short, long), t| {
            let rates = t.rates(tick);
            (short + rates.offered_short, long + rates.offered_long)
        });
        short.max(long).max(self.granted_rate(tick))
    }

    fn tenant_load(&self, keyspace: u32, tick: u64) -> f64 {
        let tenant = &self.tenants[&keyspace];
        tenant.rates(tick).load().max(
            (tenant.pending_bytes as f64 + tenant.inflight_bytes as f64)
                / HEALTHY_WINDOW.as_secs_f64(),
        )
    }

    // The legacy curve is a safety upper bound, not an observed drain capacity.
    // Seed a growing-memory cap from actual grants, then reduce it only once per
    // fresh observation. Bytes are an attribution proxy; no conversion from
    // prepared bytes to allocated memtable bytes is assumed.
    fn observe_growth(&mut self, pressure: Pressure, tick: u64) {
        self.source_rate = pressure.rate;
        let Some((previous_at, previous_usage)) = self.previous_usage else {
            self.previous_usage = Some((pressure.observed_at, pressure.usage));
            return;
        };
        let elapsed = pressure.observed_at.saturating_duration_since(previous_at);
        if elapsed < MIN_PRESSURE_INTERVAL {
            return;
        }
        self.previous_usage = Some((pressure.observed_at, pressure.usage));
        if elapsed > STALE_AFTER || pressure.age > STALE_AFTER {
            self.usage_growth = 0.0;
            self.growing_samples = 0;
            self.growth_healthy_since = None;
            self.growth_idle_since = None;
            return;
        }
        self.usage_growth = (pressure.usage as f64 - previous_usage as f64) / elapsed.as_secs_f64();
        let growing = pressure.soft != 0
            && !pressure.process_pressure
            && pressure.rate.is_finite()
            && pressure.usage >= pressure.soft
            && pressure.usage < pressure.hard
            && self.usage_growth > 0.0
            && pressure.hard.saturating_sub(pressure.usage) as f64
                <= self.usage_growth * GROWTH_PRESSURE_HORIZON.as_secs_f64();
        self.growing_samples = if growing { self.growing_samples + 1 } else { 0 };
        if self.growing_samples >= 2 {
            let granted = self.granted_rate(tick);
            if granted > 0.0 {
                // Do not learn the emergency minimum as sustainable capacity,
                // or reseed a learned cap from already throttled grants.
                let base = if self.growth_rate_limit.is_finite() {
                    self.growth_rate_limit
                } else {
                    granted
                };
                let next = (base.min(pressure.rate) * GROWTH_RATE_FACTOR).max(pressure.min_rate);
                if next < self.growth_rate_limit {
                    self.growth_rate_limit = next;
                    self.growth_cuts += 1;
                }
            }
        }

        let healthy = pressure.rate.is_infinite()
            && !pressure.process_pressure
            && (pressure.soft == 0 || pressure.usage as f64 <= pressure.soft as f64 * 0.95);
        if !healthy {
            self.growth_healthy_since = None;
            self.growth_idle_since = None;
            return;
        }
        let since = *self
            .growth_healthy_since
            .get_or_insert(pressure.observed_at);
        if pressure.observed_at.saturating_duration_since(since) < HEALTHY_WINDOW
            || !self.growth_rate_limit.is_finite()
        {
            return;
        }
        let low_demand = !self.has_pending()
            && self.balance >= 0.0
            && self.demand_rate(tick) < self.growth_rate_limit * 0.5;
        if low_demand {
            let since = self.growth_idle_since.get_or_insert(pressure.observed_at);
            if self.last_limited_wait > *since {
                *since = pressure.observed_at;
            }
        } else {
            self.growth_idle_since = None;
        }
        if self.growth_idle_since.is_some_and(|since| {
            pressure.observed_at.saturating_duration_since(since) >= HEALTHY_WINDOW
                && self.last_limited_wait <= since
        }) {
            self.growth_rate_limit = f64::INFINITY;
        } else {
            self.growth_rate_limit *= RECOVERY_RATE_FACTOR;
        }
    }

    fn control(&mut self, now: Instant, pressure: Pressure) {
        self.last_control = Some(now);
        if self
            .wal_pressure
            .is_some_and(|wal| wal.reuse_headroom() > 2)
        {
            self.wal_recovery_healthy_since.get_or_insert(now);
        } else {
            self.wal_recovery_healthy_since = None;
        }
        let tick = self.window_tick(now);
        self.observe_growth(pressure, tick);
        let emergency = self.emergency_reason(pressure, now);
        self.emergency_active = emergency.is_some();
        if let Some(reason) = emergency {
            self.fallback_until = now + HEALTHY_WINDOW;
            self.global_fallback = true;
            self.reason = reason;
            self.healthy_since = None;
        } else if now >= self.fallback_until && self.inflight_bytes <= self.max_pending_bytes / 10 {
            self.global_fallback = false;
        }

        let recovering = pressure.rate.is_infinite()
            && pressure.age <= STALE_AFTER
            && !pressure.process_pressure
            && (pressure.soft == 0 || pressure.usage as f64 <= pressure.soft as f64 * 0.95)
            && self.inflight_bytes <= self.max_pending_bytes / 10;
        if recovering && emergency.is_none() {
            self.healthy_since.get_or_insert(now);
        } else {
            self.healthy_since = None;
        }
        if pressure.age > STALE_AFTER || pressure.rate.is_nan() {
            self.memory_rate = pressure.min_rate.max(1.0);
        } else if pressure.rate.is_finite() || self.growth_rate_limit.is_finite() {
            self.memory_rate = pressure.rate.min(self.growth_rate_limit).max(0.0);
            self.last_recovery_step = now;
        } else if self.memory_rate.is_finite() || self.global_fallback {
            if !self.memory_rate.is_finite() {
                self.memory_rate = finite_rate(pressure);
            }
            self.memory_rate = self.memory_rate.max(pressure.min_rate);
            let healthy = self
                .healthy_since
                .is_some_and(|since| now.saturating_duration_since(since) >= HEALTHY_WINDOW);
            if healthy && !self.has_pending() && self.balance >= 0.0 {
                self.memory_rate = f64::INFINITY;
            } else if healthy
                && now.saturating_duration_since(self.last_recovery_step) >= Duration::from_secs(1)
            {
                self.memory_rate *= RECOVERY_RATE_FACTOR;
                self.last_recovery_step = now;
            }
        }
        let other_rate = self.memory_rate;
        if self.backend_rate_control_active()
            && let Some(sample) = self.backend_observation
        {
            let conditions = BackendConditions {
                actual_grant_rate: self.granted_rate(tick),
                demand: (sample.pending != 0 || sample.success_age <= Duration::from_millis(500))
                    && (self.has_pending() || self.demand_rate(tick) > pressure.min_rate)
                    && !self.global_fallback
                    && emergency.is_none(),
                limited_backlog: self
                    .tenants
                    .values()
                    .any(|tenant| tenant.limited && !tenant.queue.is_empty()),
                other_rate,
                safe_to_recover: recovering
                    && !self.global_fallback
                    && emergency.is_none()
                    && (self.wal_recovery_allowed() || self.backend_feedback.rate >= other_rate),
                min_rate: pressure.min_rate.max(1.0),
            };
            self.backend_feedback.observe(now, sample, conditions);
        }
        self.total_rate = other_rate
            .min(self.backend_feedback.rate)
            .min(self.effective_raft_io_rate_limit());

        // Metadata is retained for outstanding receipts, queues and debt. This
        // avoids recreating a tenant with a zero virtual position after a pause.
        if self.balance >= 0.0 {
            let trials = &self.trials;
            self.tenants.retain(|keyspace, tenant| {
                !tenant.queue.is_empty()
                    || tenant.inflight != 0
                    || trials.contains_key(keyspace)
                    || now.saturating_duration_since(tenant.last_activity) < IDLE_RETENTION
            });
        }
        if self.limited_rate > 0.0 {
            self.debt_repayment_rate = self.limited_rate;
        }
        if self.total_rate.is_infinite() && !self.global_fallback {
            for tenant in self.tenants.values_mut() {
                self.exits += u64::from(tenant.limited);
                tenant.limited = false;
            }
            self.trials.clear();
            self.bypass_rate = 0.0;
            self.limited_rate = 0.0;
            self.balance = self.balance.min(0.0);
            self.reason = "normal";
        } else {
            self.classify(now, pressure, tick);
            self.bypass_rate = self.bypass_rate(tick);
            self.limited_rate = (self.total_rate - self.bypass_rate).max(0.0);
            self.balance = self.balance.min(self.capacity());
        }
        self.rebuild_ready();
        let count = self.tenants.values().filter(|t| t.limited).count().max(1);
        self.exit_average_share = (self.total_rate - self.bypass_rate).max(0.0) / count as f64;
    }

    fn join(&mut self, keyspace: u32, now: Instant) {
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        if !tenant.limited {
            tenant.limited = true;
            tenant.joined_at = now;
            tenant.next_exit = now + tenant.cooldown;
            tenant.virtual_bytes = tenant.virtual_bytes.max(self.virtual_floor);
            self.joins += 1;
        }
    }

    fn finish_exit(&mut self, keyspace: u32, now: Instant) {
        let Some(trial) = self.trials.get_mut(&keyspace) else {
            return;
        };
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        if trial.started.is_none() && tenant.queue.is_empty() {
            // All old queued bytes were charged before the identity change.
            // Old receipts and shared debt retain their original owners.
            tenant.limited = false;
            trial.started = Some(now);
            self.exits += 1;
        }
    }

    fn abort_exit(&mut self, keyspace: u32, now: Instant) {
        self.trials.remove(&keyspace);
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        tenant.cooldown = (tenant.cooldown * 2).min(Duration::from_secs(60));
        tenant.next_exit = now + tenant.cooldown;
        self.join(keyspace, now);
        self.trial_failures += 1;
    }

    fn classify(&mut self, now: Instant, pressure: Pressure, tick: u64) {
        if self.global_fallback {
            let keys: Vec<_> = self.tenants.keys().copied().collect();
            for keyspace in keys {
                self.join(keyspace, now);
            }
            self.trial_failures += self.trials.len() as u64;
            self.trials.clear();
            return;
        }
        self.reason = if self.effective_raft_io_rate_limit().is_finite()
            && self.effective_raft_io_rate_limit() <= self.memory_rate
        {
            "raft_io"
        } else if self.backend_feedback.rate.is_finite()
            && self.backend_feedback.rate <= self.memory_rate
        {
            "backend_ready"
        } else if pressure.rate.is_infinite() {
            "recovering"
        } else {
            "selective"
        };
        let failed: Vec<_> = self
            .trials
            .iter()
            .filter(|(keyspace, trial)| {
                let demand = self.tenant_load(**keyspace, tick);
                demand > trial.demand_floor.max(1.0) * 2.0
                    && demand >= self.exit_average_share * 0.5
            })
            .map(|(&keyspace, _)| keyspace)
            .collect();
        for keyspace in failed {
            self.abort_exit(keyspace, now);
        }
        self.trials.retain(|_, trial| {
            trial
                .started
                .is_none_or(|started| now.saturating_duration_since(started) < HEALTHY_WINDOW)
        });

        // The pending term keeps an already throttled writer visible after its
        // offered/granted rate falls. It is a ranking proxy, not a capacity model.
        let mut candidates = Vec::new();
        let (mut bypass_short, mut bypass_long, mut total_demand) = (0.0, 0.0, 0.0);
        let mut limited_count = 0;
        let mut blocked = false;
        for (&keyspace, tenant) in &self.tenants {
            let rates = tenant.rates(tick);
            total_demand += rates.offered();
            let trial = self.trials.get(&keyspace);
            let floor = trial.map_or(0.0, |t| t.demand_floor);
            if tenant.limited {
                limited_count += 1;
                blocked |= !tenant.queue.is_empty();
                bypass_short += floor;
                bypass_long += floor;
                continue;
            }
            bypass_short += rates.granted_short.max(floor);
            bypass_long += rates.granted_long.max(floor);
            let load = rates.load().max(tenant.pending_bytes as f64 / 5.0);
            if trial.is_none() && load > 0.0 {
                candidates.push((keyspace, load, rates));
            }
        }
        candidates.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let mut index = 0;
        while index < candidates.len() {
            let bypass = bypass_short.max(bypass_long);
            let remaining = (self.total_rate - bypass).max(0.0);
            let unfair = blocked
                && limited_count != 0
                && candidates[index].1 > remaining / limited_count as f64 * 1.2;
            if bypass < self.total_rate * 0.9
                && !unfair
                && (limited_count != 0 || total_demand < self.total_rate * 0.9)
            {
                break;
            }
            let group_floor = candidates[index].1 * 0.8;
            while index < candidates.len() && candidates[index].1 >= group_floor {
                let (keyspace, _, rates) = candidates[index];
                self.join(keyspace, now);
                limited_count += 1;
                blocked |= !self.tenants[&keyspace].queue.is_empty();
                bypass_short = (bypass_short - rates.granted_short).max(0.0);
                bypass_long = (bypass_long - rates.granted_long).max(0.0);
                index += 1;
            }
        }

        // First select ordinary bypass offenders above. If the trials alone
        // still exceed U, revoke the largest contributors until U fits; a tiny
        // tenant must not rejoin merely because another bypass writer grew.
        if bypass_short.max(bypass_long) > self.total_rate * 0.9 {
            let mut trials: Vec<_> = self
                .trials
                .iter()
                .map(|(&keyspace, trial)| {
                    let tenant = &self.tenants[&keyspace];
                    let rates = tenant.rates(tick);
                    let (short, long) = if tenant.limited {
                        (trial.demand_floor, trial.demand_floor)
                    } else {
                        (
                            rates.granted_short.max(trial.demand_floor),
                            rates.granted_long.max(trial.demand_floor),
                        )
                    };
                    (keyspace, short, long)
                })
                .collect();
            trials.sort_by(|a, b| {
                b.1.max(b.2)
                    .total_cmp(&a.1.max(a.2))
                    .then_with(|| a.0.cmp(&b.0))
            });
            for (keyspace, short, long) in trials {
                if bypass_short.max(bypass_long) <= self.total_rate * 0.9 {
                    break;
                }
                self.abort_exit(keyspace, now);
                bypass_short = (bypass_short - short).max(0.0);
                bypass_long = (bypass_long - long).max(0.0);
            }
        }

        // A trial has no private budget. Reserve its recent demand in U before
        // publishing its unrestricted membership, then observe it for five seconds.
        if self.usage_growth <= 0.0 {
            let mut count = self.tenants.values().filter(|t| t.limited).count();
            let mut bypass = self.bypass_rate(tick);
            let keys: Vec<_> = self.tenants.keys().copied().collect();
            for keyspace in keys {
                if count == 0 {
                    break;
                }
                let tenant = &self.tenants[&keyspace];
                let demand = self.tenant_load(keyspace, tick);
                let average = (self.total_rate - bypass).max(0.0) / count as f64;
                if tenant.limited
                    && !self.trials.contains_key(&keyspace)
                    && now >= tenant.next_exit
                    && now.saturating_duration_since(tenant.joined_at) >= RESIDENCY
                    && demand < average * 0.5
                    && bypass + demand <= self.total_rate * 0.9
                {
                    self.trials.insert(
                        keyspace,
                        ExitTrial {
                            started: None,
                            demand_floor: demand,
                        },
                    );
                    bypass += demand;
                    count -= 1;
                    self.finish_exit(keyspace, now);
                }
            }
        }
    }

    fn bypass_rate(&self, tick: u64) -> f64 {
        let (mut short, mut long) = (0.0, 0.0);
        for (&keyspace, tenant) in &self.tenants {
            let floor = self
                .trials
                .get(&keyspace)
                .map_or(0.0, |trial| trial.demand_floor);
            if tenant.limited {
                short += floor;
                long += floor;
                continue;
            }
            let rates = tenant.rates(tick);
            short += rates.granted_short.max(floor);
            long += rates.granted_long.max(floor);
        }
        short.max(long)
    }

    fn rebuild_ready(&mut self) {
        self.ready.clear();
        for (&keyspace, tenant) in &self.tenants {
            if !tenant.queue.is_empty() {
                self.ready
                    .insert((tenant.limited, tenant.virtual_bytes, keyspace));
            }
        }
    }

    /// Whether any prepared requests are waiting for Store permission.
    pub fn has_pending(&self) -> bool {
        !self.requests.is_empty()
    }

    /// True only after queued requests, issued receipts and old debt have
    /// retired.
    pub fn drained(&self) -> bool {
        !self.has_pending() && self.inflight_requests == 0 && self.balance >= 0.0
    }

    /// Time until either the control window or the selected request needs work.
    ///
    /// A 100 ms control timer alone would underfill a 20 ms burst bucket. The
    /// executor must also wake when the selected request can consume its bytes.
    pub fn next_wakeup(&self, now: Instant) -> Duration {
        let control = self.last_control.map_or(Duration::ZERO, |last| {
            CONTROL_INTERVAL.saturating_sub(now.saturating_duration_since(last))
        });
        let Some(&(limited, _, keyspace)) = self.ready.first() else {
            return control.max(Duration::from_millis(1));
        };
        if !limited {
            return Duration::from_millis(1);
        }
        if self.limited_rate <= 0.0 {
            return control.max(Duration::from_millis(1));
        }
        let bytes = self.tenants[&keyspace].queue.front().unwrap().bytes as f64;
        let elapsed = now
            .saturating_duration_since(self.last_refill)
            .as_secs_f64();
        let balance = (self.balance + elapsed * self.limited_rate).min(self.capacity());
        let required = if bytes > self.capacity() { 0.0 } else { bytes };
        let seconds = ((required - balance) / self.limited_rate).max(0.0);
        control
            .min(Duration::from_secs_f64(
                seconds.min(CONTROL_INTERVAL.as_secs_f64()),
            ))
            .max(Duration::from_millis(1))
    }

    /// Returns bounded Store-level state for diagnostics.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            total_rate: self.total_rate,
            bypass_rate: self.bypass_rate,
            limited_rate: self.limited_rate,
            balance: self.balance,
            pending_bytes: self.pending_bytes,
            pending_requests: self.requests.len(),
            inflight_bytes: self.inflight_bytes,
            inflight_requests: self.inflight_requests,
            keyspaces: self.tenants.len(),
            limited_keyspaces: self.tenants.values().filter(|t| t.limited).count(),
            reason: self.reason,
            joins: self.joins,
            exits: self.exits,
            trial_failures: self.trial_failures,
            source_rate: self.source_rate,
            growth_rate: self.usage_growth,
            growth_rate_limit: self.growth_rate_limit,
            growth_cuts: self.growth_cuts,
            global_fallback: self.global_fallback,
            emergency_active: self.emergency_active,
            fallback_hold_seconds: self
                .fallback_until
                .saturating_duration_since(self.last_control.unwrap_or(self.origin))
                .as_secs_f64(),
            exit_trials: self.trials.len(),
            wal_source_available: self.wal_pressure.is_some(),
            wal_current_epoch: self.wal_pressure.map_or(0, |wal| wal.current_epoch_id),
            wal_compacted_epoch: self.wal_pressure.map_or(0, |wal| wal.compacted_epoch_id),
            wal_ring_len: self.wal_pressure.map_or(0, |wal| wal.epoch_rotate_len),
            wal_reuse_headroom: self.wal_pressure.map_or(0, |wal| wal.reuse_headroom()),
            wal_recovery_blocked: !self.wal_recovery_allowed(),
            backend_ready_rate_control_enabled: self.backend_ready_rate_control_enabled,
            raft_io_rate_control_enabled: self.raft_io_rate_control_enabled,
            raft_io_rate_limit: self.effective_raft_io_rate_limit(),
            raft_io_rate_binding: self.reason == "raft_io"
                && self.effective_raft_io_rate_limit().is_finite(),
            backend_rate_limit: self.backend_feedback.rate,
            backend_cuts: self.backend_feedback.cuts,
            backend_probes: self.backend_feedback.probes,
            backend_rollbacks: self.backend_feedback.rollbacks,
            backend_probe_age_seconds: self
                .backend_feedback
                .probe_age(self.last_control.unwrap_or(self.origin))
                .as_secs_f64(),
            backend_probe_cooldown_seconds: self
                .backend_feedback
                .probe_cooldown(self.last_control.unwrap_or(self.origin))
                .as_secs_f64(),
        }
    }

    /// Looks up one tenant without scanning all tracked keyspaces.
    pub fn tenant_snapshot(&self, keyspace: u32, now: Instant) -> Option<TenantSnapshot> {
        let tenant = self.tenants.get(&keyspace)?;
        let rates = tenant.rates(self.window_tick(now));
        Some(TenantSnapshot {
            limited: tenant.limited,
            pending_bytes: tenant.pending_bytes,
            pending_requests: tenant.queue.len(),
            oldest_pending_age_seconds: tenant.queue.front().map_or(0.0, |head| {
                now.saturating_duration_since(head.enqueued_at)
                    .as_secs_f64()
            }),
            offered_rate: rates.offered(),
            granted_rate: rates.granted_short.max(rates.granted_long),
            residency_seconds: if tenant.limited {
                now.saturating_duration_since(tenant.joined_at)
                    .as_secs_f64()
            } else {
                0.0
            },
            inflight_requests: tenant.inflight,
            inflight_bytes: tenant.inflight_bytes,
            last_wait_age_seconds: now
                .saturating_duration_since(tenant.last_wait)
                .as_secs_f64(),
            exit_state: self.exit_state(keyspace, now),
        })
    }

    fn exit_state(&self, keyspace: u32, now: Instant) -> &'static str {
        let tenant = &self.tenants[&keyspace];
        if let Some(trial) = self.trials.get(&keyspace) {
            return if trial.started.is_some() {
                "observing"
            } else {
                "draining"
            };
        }
        if !tenant.limited {
            return "bypass";
        }
        if self.global_fallback {
            return "fallback";
        }
        if now < tenant.next_exit || now.saturating_duration_since(tenant.joined_at) < RESIDENCY {
            return "residency";
        }
        if self.usage_growth > 0.0 {
            return "memory_growth";
        }
        let tick = self.window_tick(now);
        let demand = self.tenant_load(keyspace, tick);
        let bypass = self.bypass_rate;
        if demand >= self.exit_average_share * 0.5 {
            "load"
        } else if bypass + demand > self.total_rate * 0.9 {
            "budget"
        } else {
            "eligible"
        }
    }
}

fn finite_rate(pressure: Pressure) -> f64 {
    if pressure.age > STALE_AFTER || !pressure.rate.is_finite() {
        pressure.min_rate.max(1.0)
    } else {
        pressure.rate.max(0.0)
    }
}

#[cfg(test)]
mod backend_tests {
    use super::*;

    #[test]
    fn test_backend_pure_io_budget_classifies_heavy_tenant_and_keeps_victim_bypass() {
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 1 << 20, origin);
        for step in 1..=40 {
            let now = origin + Duration::from_millis(step * 100);
            policy.record_observed(1, 100, now);
            policy.record_observed(2, 1, now);
            policy.set_backend_observation(BackendObservation {
                observed_at: now,
                successes: 200,
                slow: 200,
                healthy: 0,
                sample_buckets: 20,
                slow_buckets: 20,
                unknown: 0,
                pending: 0,
                oldest_pending_age: Duration::ZERO,
                success_age: Duration::ZERO,
            });
            let pressure = Pressure {
                usage: 0,
                soft: 1000,
                hard: 2000,
                min_rate: 10.0,
                rate: f64::INFINITY,
                observed_at: now,
                age: Duration::ZERO,
                process_pressure: false,
            };
            assert!(policy.tick(now, pressure, false).is_empty());
        }
        let snapshot = policy.snapshot();
        assert!(snapshot.source_rate.is_infinite());
        assert_eq!(snapshot.backend_cuts, 1);
        assert_eq!(snapshot.total_rate, snapshot.backend_rate_limit);
        assert_eq!(snapshot.reason, "backend_ready");
        assert!(!snapshot.global_fallback);
        assert!(policy.tenants[&1].limited);
        assert!(!policy.tenants[&2].limited);
        assert_eq!(snapshot.inflight_bytes, 0);
        assert_eq!(snapshot.balance, 0.0);
    }

    #[test]
    fn test_backend_target_reset_preserves_finite_cap_and_existing_receipt() {
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 1 << 20, origin);
        let id = policy.enqueue(1, 100, origin).unwrap();
        let pressure = Pressure {
            usage: 0,
            soft: 1000,
            hard: 2000,
            min_rate: 10.0,
            rate: f64::INFINITY,
            observed_at: origin,
            age: Duration::ZERO,
            process_pressure: false,
        };
        let mut grants = policy.tick(origin, pressure, true);
        assert_eq!(grants.len(), 1);
        let grant = grants.pop().unwrap();
        assert_eq!(grant.id, id);
        policy.backend_feedback.rate = 500.0;
        let before = policy.snapshot();
        policy.reset_backend_evidence(Duration::from_millis(10), origin);
        let after = policy.snapshot();
        assert_eq!(after.backend_rate_limit, 500.0);
        assert_eq!(before.balance, after.balance);
        assert_eq!(before.inflight_bytes, after.inflight_bytes);
        policy.refund(grant, origin);
        assert!(policy.drained());
    }
}

#[cfg(test)]
#[path = "wal_observation_tests.rs"]
mod wal_observation_tests;

#[cfg(test)]
#[path = "tenant_policy_regression_tests.rs"]
mod regression_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn pressure(rate: f64) -> Pressure {
        Pressure {
            usage: 1200,
            soft: 1000,
            hard: 2000,
            min_rate: 100.0,
            rate,
            observed_at: Instant::now(),
            age: Duration::ZERO,
            process_pressure: false,
        }
    }

    fn policy(now: Instant) -> Policy {
        Policy::new(Duration::from_millis(20), 1 << 20, now)
    }

    fn record_load(p: &mut Policy, keyspace: u32, bytes: usize, now: Instant) {
        p.record_offered(keyspace, bytes, now);
        p.record_observed(keyspace, bytes, now);
    }

    #[test]
    fn test_burst_update_settles_old_credit_and_does_not_fill_larger_bucket() {
        let now = Instant::now();
        let mut p = policy(now);
        p.total_rate = 1000.0;
        p.limited_rate = 1000.0;
        p.balance = 15.0;
        p.memory_rate = 1500.0;
        let changed_at = now + Duration::from_millis(10);
        assert!(p.update_burst_window(
            Duration::from_millis(5),
            changed_at,
            pressure(1000.0),
            true
        ));
        assert_eq!(p.balance, 5.0);
        assert_eq!(p.capacity(), 5.0);
        assert_eq!(p.last_refill, changed_at);
        assert!(p.update_burst_window(
            Duration::from_millis(20),
            changed_at,
            pressure(1000.0),
            true
        ));
        assert_eq!(p.balance, 5.0);
        assert_eq!(p.capacity(), 20.0);

        // Reapplying the same value must not even settle elapsed credit.
        assert!(!p.update_burst_window(
            Duration::from_millis(20),
            changed_at + Duration::from_secs(1),
            pressure(1000.0),
            true
        ));
        assert_eq!(p.balance, 5.0);
        assert_eq!(p.last_refill, changed_at);
        assert_eq!(p.last_control, None);
        assert_eq!(p.growth_cuts, 0);
        assert_eq!(p.memory_rate, 1500.0);
    }

    #[test]
    fn test_burst_update_repays_only_elapsed_debt_and_unmanaged_never_keeps_credit() {
        let now = Instant::now();
        let mut p = policy(now);
        p.total_rate = 1000.0;
        p.limited_rate = 1000.0;
        p.balance = -100.0;
        assert!(p.update_burst_window(
            Duration::from_millis(5),
            now + Duration::from_millis(10),
            pressure(1000.0),
            true
        ));
        assert_eq!(p.balance, -90.0);
        assert!(p.update_burst_window(
            Duration::from_millis(20),
            now + Duration::from_millis(20),
            pressure(100.0),
            false
        ));
        assert_eq!(p.balance, -89.0);
        assert!(p.update_burst_window(
            Duration::from_millis(5),
            now + Duration::from_secs(2),
            pressure(100.0),
            false
        ));
        assert_eq!(p.balance, 0.0);

        for rate in [0.0, 1000.0] {
            p.limited_rate = rate;
            p.balance = 10.0;
            p.update_burst_window(
                Duration::from_millis(20),
                now + Duration::from_secs(3),
                pressure(f64::INFINITY),
                false,
            );
            assert_eq!(p.balance, 0.0);
            assert!(p.capacity().is_finite());
            p.update_burst_window(
                Duration::from_millis(5),
                now + Duration::from_secs(3),
                pressure(rate),
                false,
            );
        }
    }

    #[test]
    fn test_smaller_burst_reclassifies_queued_large_request_without_granting_in_setter() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 10_000, now);
        let first = p.enqueue(1, 10, now).unwrap();
        let second = p.enqueue(1, 10, now).unwrap();
        assert!(p.tick(now, pressure(1000.0), true).is_empty());
        let ready = p.ready.clone();
        assert_eq!(p.next_wakeup(now), Duration::from_millis(10));

        p.update_burst_window(Duration::from_millis(5), now, pressure(1000.0), true);
        assert_eq!(p.ready, ready);
        assert_eq!(p.snapshot().pending_requests, 2);
        assert_eq!(p.snapshot().inflight_requests, 0);
        assert_eq!(p.next_wakeup(now), Duration::from_millis(1));
        let grant = p.tick(now, pressure(1000.0), true).pop().unwrap();
        assert_eq!(grant.id, first);
        assert_eq!(p.balance, -10.0);
        assert_eq!(p.snapshot().pending_requests, 1);
        assert!(p.tick(now, pressure(1000.0), true).is_empty());
        p.refund(grant, now);
        assert_eq!(p.balance, 0.0);
        let grant = p.tick(now, pressure(1000.0), true).pop().unwrap();
        assert_eq!(grant.id, second);
        p.refund(grant, now);
        assert!(p.drained());
    }

    #[test]
    fn test_online_burst_changes_preserve_token_service_rate() {
        let start = Instant::now();
        let mut now = start;
        let mut p = policy(now);
        record_load(&mut p, 1, 10_000, now);
        p.enqueue(1, 10, now).unwrap();
        let mut granted = 0;
        let mut shrunk = false;
        let mut expanded = false;
        while now.saturating_duration_since(start) <= Duration::from_secs(1) {
            let elapsed = now.saturating_duration_since(start);
            if !shrunk && elapsed >= Duration::from_millis(300) {
                p.update_burst_window(Duration::from_millis(5), now, pressure(1000.0), true);
                shrunk = true;
            }
            if !expanded && elapsed >= Duration::from_millis(700) {
                p.update_burst_window(Duration::from_millis(20), now, pressure(1000.0), true);
                expanded = true;
            }
            for grant in p.tick(now, pressure(1000.0), true) {
                granted += grant.bytes;
                p.complete(grant, now);
                p.enqueue(1, 10, now).unwrap();
            }
            now += p.next_wakeup(now);
        }
        assert!(shrunk && expanded);
        assert!((990..=1010).contains(&granted), "granted: {}", granted);
    }

    #[test]
    fn test_victim_bypasses_offender_debt_and_is_subtracted_from_budget() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 900, now);
        record_load(&mut p, 2, 10, now);
        let offender = p.enqueue(1, 500, now).unwrap();
        let victim = p.enqueue(2, 1, now).unwrap();
        let grants = p.tick(now, pressure(100.0), true);
        assert_eq!(grants.len(), 2);
        assert_eq!(grants[0].id, victim);
        assert!(!grants[0].limited);
        assert_eq!(grants[1].id, offender);
        assert!(grants[1].limited);
        assert_eq!(p.snapshot().limited_rate, 90.0);
        assert_eq!(p.snapshot().balance, -500.0);
        let next_victim = p.enqueue(2, 1, now).unwrap();
        let grant = p.tick(now, pressure(100.0), true).pop().unwrap();
        assert_eq!(grant.id, next_victim);
        assert!(!grant.limited);
    }

    #[test]
    fn test_raft_io_cap_is_selective_and_online_disable_keeps_debt() {
        let now = Instant::now();
        let mut p = policy(now);
        let healthy = Pressure {
            usage: 800,
            ..pressure(1000.0)
        };
        p.backend_feedback.rate = 80.0;
        assert!(p.update_latency_rate_control(None, Some(true), now, healthy, true));
        assert!(!p.backend_rate_control_active());
        assert!(p.backend_feedback.rate.is_infinite());
        p.set_raft_io_rate_limit(200.0);

        record_load(&mut p, 1, 900, now);
        record_load(&mut p, 2, 10, now);
        let offender = p.enqueue(1, 500, now).unwrap();
        let victim = p.enqueue(2, 1, now).unwrap();
        let mut grants = p.tick(now, healthy, true);
        assert_eq!(grants.len(), 2);
        assert_eq!(grants[0].id, victim);
        assert!(!grants[0].limited);
        assert_eq!(grants[1].id, offender);
        assert!(grants[1].limited);
        assert_eq!(p.total_rate, 200.0);
        assert_eq!(p.balance, -500.0);

        let queued = p.enqueue(1, 500, now).unwrap();
        assert!(p.update_latency_rate_control(None, Some(false), now, healthy, true));
        assert!(p.backend_rate_control_active());
        assert!(p.tick(now, healthy, true).is_empty());
        assert_eq!(p.total_rate, 1000.0);
        assert_eq!(p.balance, -500.0);
        assert_eq!(p.inflight_requests, 2);
        p.refund(grants.pop().unwrap(), now);
        p.complete(grants.pop().unwrap(), now);
        let grant = p.tick(now, healthy, true).pop().unwrap();
        assert_eq!(grant.id, queued);
        p.refund(grant, now);
        assert!(p.drained());
    }

    #[test]
    fn test_raft_io_load_identifies_heavy_writers_with_a_lighter_tenant() {
        let now = Instant::now();
        let mut policy = policy(now);
        record_load(&mut policy, 7, 1000, now);
        record_load(&mut policy, 2, 900, now);
        record_load(&mut policy, 1, 10, now);

        let load = policy.raft_io_shadow_load(now, 100.0);
        assert!(!load.competition);
        let multi = load.multi.unwrap();
        assert_eq!(multi.cohort, RaftIoCohort::Pair([2, 7]));
        assert!(multi.grants_qualified);
        assert_eq!(multi.bypass_budget, 10.0);

        record_load(&mut policy, 9, 1100, now);
        let load = policy.raft_io_shadow_load(now, 100.0);
        assert!(!load.competition);
        let multi = load.multi.unwrap();
        assert_eq!(multi.cohort, RaftIoCohort::Triple([2, 7, 9]));
        assert!(multi.grants_qualified);
        assert_eq!(multi.bypass_budget, 10.0);
    }

    #[test]
    fn test_raft_io_load_does_not_pick_a_subset_of_comparable_writers() {
        let now = Instant::now();
        let mut policy = policy(now);
        for keyspace in 1..=5 {
            record_load(&mut policy, keyspace, 1000, now);
            let load = policy.raft_io_shadow_load(now, 100.0);
            assert!(!load.competition);
            assert!(load.multi.is_none());
        }
    }

    #[test]
    fn test_raft_io_load_retains_cohort_demand_when_actual_grants_decline() {
        let now = Instant::now();
        let mut policy = policy(now);
        for keyspace in [2, 7] {
            policy.record_offered(keyspace, 1000, now);
            policy.record_observed(keyspace, 10, now);
        }
        policy.record_offered(1, 10, now);
        policy.record_observed(1, 30, now);

        let load = policy.raft_io_shadow_load(now, 1.0);
        assert!(!load.competition);
        let multi = load.multi.unwrap();
        assert_eq!(multi.cohort, RaftIoCohort::Pair([2, 7]));
        assert!(!multi.grants_qualified);
        assert_eq!(multi.grant_share, 0.4);
        assert_eq!(multi.bypass_budget, 30.0);
    }

    #[test]
    fn test_raft_io_cap_does_not_tighten_global_memory_fallback() {
        let now = Instant::now();
        let mut p = policy(now);
        let hard = Pressure {
            usage: 2000,
            ..pressure(300.0)
        };
        p.update_latency_rate_control(None, Some(true), now, hard, true);
        p.set_raft_io_rate_limit(200.0);
        p.tick(now, hard, true);
        assert!(p.global_fallback);
        assert_eq!(p.total_rate, 300.0);
        assert!(!p.snapshot().raft_io_rate_binding);
    }

    #[test]
    fn test_large_request_debt_is_not_repeated_or_cleared_by_cancellation() {
        let now = Instant::now();
        let mut p = policy(now);
        let first = p.enqueue(1, 500, now).unwrap();
        let second = p.enqueue(1, 500, now).unwrap();
        let mut grants = p.tick(now, pressure(100.0), true);
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].id, first);
        assert_eq!(p.snapshot().balance, -500.0);
        assert!(p.cancel_pending(second, now));
        assert_eq!(p.snapshot().balance, -500.0);
        p.refund(grants.pop().unwrap(), now);
        assert_eq!(p.snapshot().balance, 0.0);
        assert!(p.drained());
    }

    #[test]
    fn test_equal_load_tenants_enter_together_and_keep_fifo() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 100, now);
        record_load(&mut p, 2, 100, now);
        let first = p.enqueue(1, 10, now).unwrap();
        let second = p.enqueue(1, 10, now).unwrap();
        let other = p.enqueue(2, 10, now).unwrap();
        let grants = p.tick(now, pressure(100.0), true);
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].id, first);
        assert_eq!(p.snapshot().limited_keyspaces, 2);
        let grants = p.tick(now + Duration::from_millis(100), pressure(100.0), true);
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].id, other);
        let grants = p.tick(now + Duration::from_millis(200), pressure(100.0), true);
        assert_eq!(grants[0].id, second);
    }

    #[test]
    fn test_stale_infinite_rate_uses_finite_global_fallback() {
        let now = Instant::now();
        let mut p = policy(now);
        let mut stale = pressure(f64::INFINITY);
        stale.age = Duration::from_secs(4);
        p.enqueue(1, 500, now).unwrap();
        p.enqueue(2, 500, now).unwrap();
        assert_eq!(p.tick(now, stale, true).len(), 1);
        let snapshot = p.snapshot();
        assert_eq!(snapshot.total_rate, 100.0);
        assert_eq!(snapshot.limited_keyspaces, 2);
        assert_eq!(snapshot.reason, "stale");
    }

    #[test]
    fn test_small_request_waits_only_for_required_credit() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 1000, now);
        p.enqueue(1, 1, now).unwrap();
        assert!(p.tick(now, pressure(100.0), true).is_empty());
        assert_eq!(
            p.tick(now + Duration::from_millis(10), pressure(100.0), true)
                .len(),
            1
        );
    }

    #[test]
    fn test_recovery_does_not_release_all_queued_requests_at_infinite_curve() {
        let now = Instant::now();
        let mut p = policy(now);
        p.enqueue(1, 500, now).unwrap();
        p.enqueue(1, 500, now).unwrap();
        let first = p.tick(now, pressure(100.0), true).pop().unwrap();
        p.complete(first, now);
        let mut healthy = pressure(f64::INFINITY);
        healthy.usage = 500;
        assert!(
            p.tick(now + Duration::from_millis(100), healthy, true)
                .is_empty()
        );
        assert!(p.snapshot().total_rate.is_finite());
        assert!(p.snapshot().balance < 0.0);
        assert_eq!(p.snapshot().pending_requests, 1);
    }

    #[test]
    fn test_handoff_repayment_never_accumulates_positive_credit() {
        let now = Instant::now();
        let mut p = policy(now);
        p.enqueue(1, 500, now).unwrap();
        let first = p.tick(now, pressure(100.0), true).pop().unwrap();
        p.complete(first, now);
        p.tick(now + Duration::from_secs(10), pressure(100.0), false);
        assert_eq!(p.snapshot().balance, 0.0);
        assert!(p.drained());
    }

    #[test]
    fn test_queue_rejection_and_cancel_do_not_charge_bucket() {
        let now = Instant::now();
        let mut p = Policy::new(Duration::from_millis(20), 1000, now);
        let id = p.enqueue(1, 300, now).unwrap();
        assert_eq!(p.enqueue(1, 1, now), Err(QueueFull::Bytes));
        assert_eq!(p.snapshot().balance, 0.0);
        assert!(p.cancel_pending(id, now));
        assert!(!p.cancel_pending(id, now));
        assert_eq!(p.snapshot().pending_bytes, 0);
        assert_eq!(p.snapshot().balance, 0.0);
    }

    #[test]
    fn test_global_pressure_blocks_trial_exit_even_after_residency() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 100, now);
        let mut danger = pressure(100.0);
        danger.usage = danger.hard;
        p.tick(now, danger, true);
        p.tick(now + Duration::from_secs(20), danger, true);
        assert_eq!(p.snapshot().limited_keyspaces, 1);
        assert_eq!(p.snapshot().exits, 0);
        assert_eq!(p.snapshot().reason, "hard_limit");
    }

    #[test]
    fn test_bypass_growth_adds_another_offender_instead_of_starving_existing_one() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 900, now);
        record_load(&mut p, 2, 10, now);
        p.tick(now, pressure(100.0), false);
        assert!(!p.tenant_snapshot(2, now).unwrap().limited);
        let later = now + CONTROL_INTERVAL;
        record_load(&mut p, 2, 900, later);
        p.tick(later, pressure(100.0), false);
        assert!(p.tenant_snapshot(2, later).unwrap().limited);
        assert_eq!(p.snapshot().bypass_rate, 0.0);
        assert_eq!(p.snapshot().limited_rate, 100.0);
    }

    #[test]
    fn test_observe_classifies_actual_grants_without_charging() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 900, now);
        record_load(&mut p, 2, 10, now);
        assert!(p.tick(now, pressure(100.0), false).is_empty());
        assert!(p.drained());
        assert!(p.tenant_snapshot(1, now).unwrap().limited);
        assert!(!p.tenant_snapshot(2, now).unwrap().limited);
        assert_eq!(p.snapshot().balance, 0.0);
        assert_eq!(p.snapshot().limited_rate, 90.0);
    }

    #[test]
    fn test_low_demand_trial_remains_out_and_keeps_floor_during_trial() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 900, now);
        record_load(&mut p, 2, 10, now);
        p.tick(now, pressure(100.0), false);
        // The old offender has really lowered its offered load, not just its
        // completed throughput, and has no delayed request or live receipt.
        for i in 1..=100 {
            let time = now + CONTROL_INTERVAL * i;
            record_load(&mut p, 1, 1, time);
            p.tick(time, pressure(100.0), false);
        }
        let time = now + Duration::from_secs(10);
        assert!(!p.tenant_snapshot(1, time).unwrap().limited);
        assert_eq!(p.snapshot().exits, 1);
        assert!(p.snapshot().bypass_rate >= 10.0);
        for i in 101..=160 {
            let time = now + CONTROL_INTERVAL * i;
            record_load(&mut p, 1, 1, time);
            p.tick(time, pressure(100.0), false);
            assert!(!p.tenant_snapshot(1, time).unwrap().limited);
        }
    }

    #[test]
    fn test_low_demand_exit_preserves_unpaid_debt() {
        let now = Instant::now();
        let mut p = policy(now);
        p.enqueue(1, 5000, now).unwrap();
        let grant = p.tick(now, pressure(100.0), true).pop().unwrap();
        p.complete(grant, now);
        p.tick(now + Duration::from_secs(11), pressure(100.0), true);
        assert!(p.snapshot().balance < 0.0);
        assert_eq!(p.snapshot().limited_keyspaces, 0);
        assert_eq!(p.snapshot().exits, 1);
        assert!(!p.drained());
    }

    #[test]
    fn test_recovery_rate_grows_across_control_ticks_then_returns_to_unlimited() {
        let now = Instant::now();
        let mut p = policy(now);
        p.enqueue(1, 500, now).unwrap();
        p.enqueue(1, 500, now).unwrap();
        let first = p.tick(now, pressure(100.0), true).pop().unwrap();
        p.complete(first, now);
        let mut healthy = pressure(f64::INFINITY);
        healthy.usage = 500;
        let mut largest_finite_rate: f64 = 0.0;
        for i in 1..=200 {
            let time = now + CONTROL_INTERVAL * i;
            for grant in p.tick(time, healthy, true) {
                p.complete(grant, time);
            }
            let rate = p.snapshot().total_rate;
            if rate.is_finite() {
                largest_finite_rate = largest_finite_rate.max(rate);
            }
        }
        assert!(largest_finite_rate > 110.0);
        assert!(p.snapshot().total_rate.is_infinite());
        assert!(p.drained());
    }

    #[test]
    fn test_inflight_backlog_prevents_unlimited_recovery() {
        let now = Instant::now();
        let mut p = Policy::new(Duration::from_millis(20), 10_000, now);
        p.enqueue(1, 2000, now).unwrap();
        let grant = p.tick(now, pressure(100.0), true).pop().unwrap();
        let mut healthy = pressure(f64::INFINITY);
        healthy.usage = 500;
        for i in 1..=300 {
            p.tick(now + CONTROL_INTERVAL * i, healthy, true);
        }
        assert!(p.snapshot().total_rate.is_finite());
        assert_eq!(p.snapshot().inflight_bytes, 2000);
        p.complete(grant, now + Duration::from_secs(30));
        for i in 301..=360 {
            p.tick(now + CONTROL_INTERVAL * i, healthy, true);
        }
        assert!(p.snapshot().total_rate.is_infinite());
    }

    #[test]
    fn test_token_wakeups_preserve_rate_with_small_burst_window() {
        let start = Instant::now();
        let mut now = start;
        let mut p = policy(now);
        record_load(&mut p, 1, 10_000, now);
        p.enqueue(1, 10, now).unwrap();
        let mut granted = 0;
        while now.saturating_duration_since(start) <= Duration::from_secs(1) {
            for grant in p.tick(now, pressure(1000.0), true) {
                granted += grant.bytes;
                p.complete(grant, now);
                p.enqueue(1, 10, now).unwrap();
            }
            now += p.next_wakeup(now);
        }
        assert!((990..=1010).contains(&granted), "granted: {}", granted);
    }

    #[test]
    fn test_zero_scheduler_threshold_keeps_a_bounded_usable_queue() {
        let now = Instant::now();
        let mut p = Policy::new(Duration::from_millis(20), 0, now);
        p.enqueue(1, 5 << 20, now).unwrap();
        assert_eq!(p.enqueue(2, 1 << 30, now), Err(QueueFull::Bytes));
    }

    #[test]
    fn test_cancelled_head_exposes_next_request_without_losing_ready_entry() {
        let now = Instant::now();
        let mut p = policy(now);
        let first = p.enqueue(1, 500, now).unwrap();
        let next = p.enqueue(1, 500, now).unwrap();
        assert!(p.cancel_pending(first, now));
        let grant = p.tick(now, pressure(100.0), true).pop().unwrap();
        assert_eq!(grant.id, next);
        p.refund(grant, now);
        assert!(p.drained());
        assert!(p.ready.is_empty());
    }

    #[test]
    fn test_trial_fails_on_new_demand_without_forgiving_old_membership() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 900, now);
        p.tick(now, pressure(100.0), false);
        for i in 1..=100 {
            let time = now + CONTROL_INTERVAL * i;
            record_load(&mut p, 1, 1, time);
            p.tick(time, pressure(100.0), false);
        }
        assert!(!p.tenants[&1].limited);
        let time = now + Duration::from_millis(10_100);
        record_load(&mut p, 1, 900, time);
        p.tick(time, pressure(100.0), false);
        assert!(p.tenants[&1].limited);
        assert_eq!(p.snapshot().trial_failures, 1);
        assert!(p.tenants[&1].next_exit >= time + RESIDENCY * 2);
    }

    #[test]
    fn test_safe_recovery_waits_for_fresh_pressure_before_reopening_bypass() {
        let now = Instant::now();
        let mut p = policy(now);
        record_load(&mut p, 1, 900, now);
        record_load(&mut p, 2, 10, now);
        let mut danger = pressure(100.0);
        danger.process_pressure = true;
        p.tick(now, danger, false);
        for i in 1..=40 {
            let time = now + CONTROL_INTERVAL * i;
            p.tick(time, pressure(100.0), false);
            assert!(p.tenants[&2].limited);
        }
        // Fresh samples alone do not clear the fallback before its healthy hold.
        assert!(p.global_fallback);
        p.tick(now + Duration::from_secs(5), pressure(100.0), false);
        assert!(!p.global_fallback);
    }
}
