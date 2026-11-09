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
const WAL_RATE_FACTOR: f64 = 0.95;
/// How long the WAL controller keeps the physical-pressure decision after a cut
/// that lowered the effective budget, so the cut can show relief first.
const WAL_RELIEF_WINDOW: Duration = Duration::from_secs(5);
/// Upper bound on how long one congestion episode may reserve the decision.
/// Successive small cuts must not extend it, otherwise the Store-level Raft IO
/// feedback could never take over.
const WAL_MAX_YIELD: Duration = Duration::from_secs(20);
const WAL_RECOVERY_INTERVAL: Duration = Duration::from_secs(1);
const WAL_RECOVERY_DEMAND_RATIO: f64 = 0.9;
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
    pub wal_rate_control_enabled: bool,
    pub wal_rate_limit: f64,
    pub wal_relief_pending: bool,
    pub wal_relief_age_seconds: f64,
    /// One-second actual grant rate used by the latest first WAL cap seed.
    pub wal_seed_short_rate: f64,
    /// Startup-normalized five-second actual grant rate at that seed.
    pub wal_seed_long_rate: f64,
    /// Selected actual grant rate before the first WAL reduction factor.
    /// Seed diagnostics reset when feedback is toggled or its source vanishes.
    pub wal_seed_rate: f64,
    pub wal_cuts: u64,
    pub wal_recoveries: u64,
    /// Recovery steps taken without new compaction progress.
    pub wal_probe_recoveries: u64,
    /// Positive-headroom rotations where compaction kept pace and avoided a
    /// cut.
    pub wal_steady_rotations: u64,
    /// Actual WAL cap reductions while published headroom was two.
    pub wal_headroom_two_cuts: u64,
    /// Actual WAL cap reductions while published headroom was at most one.
    pub wal_low_headroom_cuts: u64,
    /// Legacy diagnostic, now always zero: unchanged epochs cannot justify
    /// repeated reductions.
    pub wal_low_headroom_time_cuts: u64,
    /// Current WAL epoch that must be reclaimed before another clock probe.
    pub wal_probe_epoch: Option<u32>,
    pub wal_nonbinding_releases: u64,
    pub wal_rate_binding: bool,
    /// Five-second demand plus queued bytes amortized over that window.
    pub wal_recovery_demand_rate: f64,
    /// Whether the latest recovery observation found enough limited demand.
    pub wal_recovery_has_demand: bool,
    /// A lower memory or latency cap prevents testing a higher WAL rate.
    pub wal_recovery_blocked_by_other_cap: bool,
    /// Whether WAL headroom alone closes the backend recovery gate.
    pub backend_recovery_wal_gate_blocked: bool,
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
    // Keep memory recovery independent of the additional WAL upper bound.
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
    wal_rate_control_enabled: bool,
    wal_pressure: Option<WalPressureSnapshot>,
    // C-only observations must not consume progress since the last rotation.
    wal_last_rotation: Option<WalPressureSnapshot>,
    wal_rate_limit: f64,
    wal_seed_short_rate: f64,
    wal_seed_long_rate: f64,
    wal_seed_rate: f64,
    wal_cut_epoch: Option<u32>,
    wal_recovery_epoch: Option<u32>,
    wal_healthy_since: Option<Instant>,
    // Clock probes require their own continuous headroom >= 3 window.
    wal_probe_healthy_since: Option<Instant>,
    wal_idle_since: Option<Instant>,
    // A clock probe changes new input, not already closed WALs. Observe a
    // complete post-probe WAL cycle before awarding another clock probe.
    wal_probe_epoch: Option<u32>,
    wal_last_recovery: Instant,
    wal_last_cut: Instant,
    // Deadline of the bounded observation of the latest effective WAL cut.
    // Only cuts renew it; recoveries and probes never do.
    wal_relief_until: Option<Instant>,
    // First effective cut of the current congestion episode, bounding how long
    // the episode can reserve the pressure decision.
    wal_relief_since: Option<Instant>,
    wal_cuts: u64,
    wal_recoveries: u64,
    wal_probe_recoveries: u64,
    wal_steady_rotations: u64,
    wal_headroom_two_cuts: u64,
    wal_low_headroom_cuts: u64,
    wal_nonbinding_releases: u64,
    wal_recovery_demand_rate: f64,
    wal_recovery_has_demand: bool,
    wal_recovery_blocked_by_other_cap: bool,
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
            // Permissive construction default so the policy is usable before
            // configuration arrives. Every Store applies the validated
            // `storage.flow-control` value before serving requests, and that
            // value is off by default.
            wal_rate_control_enabled: true,
            wal_pressure: None,
            wal_last_rotation: None,
            wal_rate_limit: f64::INFINITY,
            wal_seed_short_rate: 0.0,
            wal_seed_long_rate: 0.0,
            wal_seed_rate: 0.0,
            wal_cut_epoch: None,
            wal_recovery_epoch: None,
            wal_healthy_since: None,
            wal_probe_healthy_since: None,
            wal_idle_since: None,
            wal_probe_epoch: None,
            wal_last_recovery: now,
            wal_last_cut: now,
            wal_relief_until: None,
            wal_relief_since: None,
            wal_cuts: 0,
            wal_recoveries: 0,
            wal_probe_recoveries: 0,
            wal_steady_rotations: 0,
            wal_headroom_two_cuts: 0,
            wal_low_headroom_cuts: 0,
            wal_nonbinding_releases: 0,
            wal_recovery_demand_rate: 0.0,
            wal_recovery_has_demand: false,
            wal_recovery_blocked_by_other_cap: false,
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

    /// Changes WAL feedback without changing queued requests or receipt
    /// ownership. Each transition starts a new decision history; raw source
    /// observations and cumulative counters remain available while feedback
    /// is disabled.
    pub fn update_wal_rate_control(
        &mut self,
        enabled: bool,
        now: Instant,
        pressure: Pressure,
        allow_grant: bool,
    ) -> bool {
        if self.wal_rate_control_enabled == enabled {
            return false;
        }
        self.refill_for_mode(now, pressure, allow_grant);
        self.wal_rate_control_enabled = enabled;
        self.wal_rate_limit = f64::INFINITY;
        self.wal_seed_short_rate = 0.0;
        self.wal_seed_long_rate = 0.0;
        self.wal_seed_rate = 0.0;
        self.wal_last_rotation = None;
        self.wal_cut_epoch = None;
        self.wal_recovery_epoch = None;
        self.wal_healthy_since = None;
        self.wal_probe_healthy_since = None;
        self.wal_idle_since = None;
        self.wal_probe_epoch = None;
        self.wal_recovery_demand_rate = 0.0;
        self.wal_recovery_has_demand = false;
        self.wal_recovery_blocked_by_other_cap = false;
        self.wal_relief_until = None;
        self.wal_relief_since = None;
        self.wal_last_recovery = now;
        self.wal_last_cut = now;
        // Recompute the effective budget before the next possible grant.
        self.last_control = None;
        true
    }

    fn backend_wal_recovery_allowed(&self) -> bool {
        !self.wal_rate_control_enabled
            || self
                .wal_pressure
                .is_none_or(|wal| wal.reuse_headroom() >= 3)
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
            safety_rate: self.memory_rate.min(self.wal_rate_limit),
            safety_wal: self.wal_rate_limit.is_finite() && self.wal_rate_limit < self.memory_rate,
            queued: self.has_pending(),
            min_rate,
        }
    }

    pub fn raft_io_shadow_safety(&self, now: Instant, pressure: Pressure) -> RaftIoSafety {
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
            defer_to_wal: self.wal_relief_pending(now),
            wal_epoch: self.wal_pressure.map(|wal| wal.current_epoch_id),
            wal_cuts: self.wal_cuts,
            // A finite cap alone does not mean traffic is limited. In
            // particular, live victim traffic must be able to finish learning
            // after the offender has drained. Debt and downstream work still
            // count, so a temporary empty admission queue is not enough.
            learning_blocked: self.memory_rate.is_finite()
                || (self.wal_rate_limit.is_finite() && !self.wal_low_demand(now))
                || self.backend_feedback.rate.is_finite(),
        }
    }

    /// The effective Store budget when the WAL contribution is `wal_limit`.
    ///
    /// `observe_wal` runs before this cycle's memory rate update, so the
    /// comparison around a cut uses the latest committed memory rate.
    fn effective_budget_with(&self, wal_limit: f64) -> f64 {
        self.memory_rate
            .min(self.backend_feedback.rate)
            .min(self.effective_raft_io_rate_limit())
            .min(wal_limit)
    }

    /// Whether the independent WAL controller still owns the physical-pressure
    /// decision: it recently lowered the *effective* budget and is inside the
    /// bounded observation window of that cut. Recovery does not renew it, and
    /// one congestion episode cannot reserve the decision beyond
    /// `WAL_MAX_YIELD`.
    fn wal_relief_pending(&self, now: Instant) -> bool {
        if !self.wal_rate_control_enabled || !self.wal_rate_limit.is_finite() {
            return false;
        }
        let Some(until) = self.wal_relief_until else {
            return false;
        };
        if now >= until {
            return false;
        }
        if self
            .wal_relief_since
            .is_some_and(|since| now.saturating_duration_since(since) > WAL_MAX_YIELD)
        {
            return false;
        }
        self.wal_rate_limit <= self.effective_budget_with(self.wal_rate_limit)
    }

    fn wal_low_demand(&self, now: Instant) -> bool {
        // A lower cap can hide demand for WAL capacity. Releasing behind that
        // cap would let the next warning reseed from already-limited grants.
        let effective_rate = self
            .wal_rate_limit
            .min(self.memory_rate)
            .min(self.backend_feedback.rate)
            .min(self.effective_raft_io_rate_limit());
        let outstanding = self.pending_bytes as f64 + self.inflight_bytes as f64;
        self.balance >= 0.0
            && self.demand_rate(self.window_tick(now)) < effective_rate * 0.5
            && outstanding < effective_rate * HEALTHY_WINDOW.as_secs_f64() * 0.5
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

    fn observe_wal(&mut self, now: Instant, pressure: Pressure, tick: u64) {
        if !self.wal_rate_control_enabled {
            return;
        }
        let Some(wal) = self.wal_pressure else {
            self.wal_last_rotation = None;
            self.wal_rate_limit = f64::INFINITY;
            self.wal_seed_short_rate = 0.0;
            self.wal_seed_long_rate = 0.0;
            self.wal_seed_rate = 0.0;
            self.wal_cut_epoch = None;
            self.wal_recovery_epoch = None;
            self.wal_healthy_since = None;
            self.wal_probe_healthy_since = None;
            self.wal_idle_since = None;
            self.wal_probe_epoch = None;
            self.wal_recovery_demand_rate = 0.0;
            self.wal_recovery_has_demand = false;
            self.wal_recovery_blocked_by_other_cap = false;
            self.wal_relief_until = None;
            self.wal_relief_since = None;
            return;
        };
        if wal.reuse_headroom() > 2 {
            // Reclamation is keeping up: this congestion episode and its
            // reservation are over. A later cut starts a fresh episode.
            self.wal_relief_until = None;
            self.wal_relief_since = None;
        }
        if self
            .wal_probe_epoch
            .is_some_and(|epoch| wal.compacted_epoch_id >= epoch)
        {
            self.wal_probe_epoch = None;
        }
        let rotation = self.wal_last_rotation;
        let rotated = rotation.is_none_or(|old| wal.current_epoch_id != old.current_epoch_id);
        let compaction_kept_pace = rotation.is_some_and(|old| {
            wal.current_epoch_id > old.current_epoch_id
                && wal
                    .compacted_epoch_id
                    .saturating_sub(old.compacted_epoch_id)
                    >= wal.current_epoch_id - old.current_epoch_id
        });
        if rotated {
            self.wal_last_rotation = Some(wal);
        }
        let headroom = wal.reuse_headroom();
        if headroom >= 3 {
            self.wal_probe_healthy_since.get_or_insert(now);
        } else {
            self.wal_probe_healthy_since = None;
        }
        let wal_is_binding = self.wal_rate_limit <= self.memory_rate
            && self.wal_rate_limit <= pressure.rate.min(self.growth_rate_limit)
            && self.wal_rate_limit <= self.effective_raft_io_rate_limit()
            && (!self.backend_rate_control_active()
                || self.wal_rate_limit <= self.backend_feedback.rate);
        // Reclaiming an old WAL does not prove that input needs a higher cap.
        // Use the full healthy window, rather than a short grant burst. Queued
        // bytes retain demand when the existing cap backpressures clients.
        let (offered, granted) = self.tenants.values().fold((0.0, 0.0), |(o, g), tenant| {
            let rates = tenant.rates(tick);
            (o + rates.offered_long, g + rates.granted_long)
        });
        self.wal_recovery_demand_rate =
            offered.max(granted) + self.pending_bytes as f64 / HEALTHY_WINDOW.as_secs_f64();
        self.wal_recovery_has_demand = self
            .tenants
            .values()
            .any(|tenant| tenant.limited && !tenant.queue.is_empty())
            && self.wal_recovery_demand_rate >= self.wal_rate_limit * WAL_RECOVERY_DEMAND_RATIO;
        self.wal_recovery_blocked_by_other_cap = self.wal_rate_limit.is_finite() && !wal_is_binding;
        if headroom <= 2 {
            // A stable closed-WAL backlog is not a fresh capacity deficit.
            // Compare across producer rotations, retaining C-only progress
            // between polls. At zero headroom, keep tightening on each new E
            // because the writer has no remaining reuse margin.
            let approaching = rotated && !compaction_kept_pace;
            if headroom > 0 && self.wal_rate_limit.is_finite() && rotated && compaction_kept_pace {
                self.wal_steady_rotations += 1;
            }
            if self.wal_rate_limit.is_infinite() || (rotated && (headroom == 0 || approaching)) {
                self.wal_healthy_since = None;
                self.wal_idle_since = None;
                let (base, seed) = if self.wal_rate_limit.is_infinite() {
                    // Normalize the five-second actual-grant window by the
                    // available startup history (at least one second).
                    let seconds = now
                        .saturating_duration_since(self.origin)
                        .as_secs_f64()
                        .clamp(1.0, HEALTHY_WINDOW.as_secs_f64());
                    let (short, long) = self.granted_rates(tick);
                    let long = long * HEALTHY_WINDOW.as_secs_f64() / seconds;
                    // Preserve the existing demand threshold before selecting
                    // a seed. A thin subsecond burst alone must not start
                    // limiting earlier with a floor-sized cap.
                    if long <= pressure.min_rate {
                        return;
                    }
                    // A long-lived policy can see a new write ramp after idle
                    // time. Do not dilute its actual grants across five seconds
                    // before those writers have run for that long.
                    let granted = short.max(long);
                    (granted, Some((short, long)))
                } else {
                    // The cap itself may have reduced recent grants. Do not
                    // mistake that restricted traffic for a new capacity seed.
                    (self.wal_rate_limit, None)
                };
                let next = (base * WAL_RATE_FACTOR).max(pressure.min_rate);
                if next < self.wal_rate_limit {
                    let budget_before = self.effective_budget_with(self.wal_rate_limit);
                    if let Some((short, long)) = seed {
                        self.wal_seed_short_rate = short;
                        self.wal_seed_long_rate = long;
                        self.wal_seed_rate = base;
                    }
                    self.wal_rate_limit = next;
                    // Only a cut that lowers the effective budget reserves the
                    // pressure decision. A cut that stays above another
                    // domain's cap did not change what the Store may send, and
                    // it must not gain eligibility later when that cap relaxes.
                    if self.effective_budget_with(self.wal_rate_limit) < budget_before {
                        self.wal_relief_until = Some(now + WAL_RELIEF_WINDOW);
                        self.wal_relief_since.get_or_insert(now);
                    }
                    self.wal_cut_epoch = Some(wal.compacted_epoch_id);
                    self.wal_recovery_epoch = Some(wal.compacted_epoch_id);
                    self.wal_last_recovery = now;
                    self.wal_last_cut = now;
                    self.wal_cuts += 1;
                    if headroom == 2 {
                        self.wal_headroom_two_cuts += 1;
                    } else {
                        self.wal_low_headroom_cuts += 1;
                    }
                }
                return;
            }
            if headroom <= 1 {
                self.wal_healthy_since = None;
                self.wal_idle_since = None;
                return;
            }
        }

        let since = *self.wal_healthy_since.get_or_insert(now);
        if !self.wal_rate_limit.is_finite() {
            return;
        }
        let progressed = self
            .wal_cut_epoch
            .is_some_and(|epoch| wal.compacted_epoch_id > epoch);
        if headroom >= 3 && self.wal_low_demand(now) && progressed {
            self.wal_idle_since.get_or_insert(now);
        } else {
            self.wal_idle_since = None;
        }
        if !progressed
            || now.saturating_duration_since(since) < HEALTHY_WINDOW
            || (headroom >= 3
                && self
                    .wal_probe_healthy_since
                    .is_none_or(|since| now.saturating_duration_since(since) < HEALTHY_WINDOW))
        {
            return;
        }
        if self
            .wal_idle_since
            .is_some_and(|idle| now.saturating_duration_since(idle) >= HEALTHY_WINDOW)
        {
            self.wal_rate_limit = f64::INFINITY;
            self.wal_probe_epoch = None;
            self.wal_recovery_has_demand = false;
            self.wal_recovery_blocked_by_other_cap = false;
            self.wal_nonbinding_releases += 1;
            self.wal_recoveries += 1;
        } else {
            let compaction_credit = self
                .wal_recovery_epoch
                .is_some_and(|epoch| wal.compacted_epoch_id > epoch);
            // Headroom two permits one step per fresh compaction advance,
            // after a full safe window. Clock-only probes still require all
            // closed WALs reclaimed and validation of the previous probe.
            // Otherwise steady writing could never recover a thin initial
            // cap until the clients stopped offering work.
            let caught_up_probe = headroom >= 3
                && wal.pending_compaction_wals() == 0
                && self.wal_probe_epoch.is_none()
                && self
                    .wal_probe_healthy_since
                    .is_some_and(|since| now.saturating_duration_since(since) >= HEALTHY_WINDOW);
            // Compaction progress can justify a step sooner. A clock-only
            // probe must observe the previous step for a full healthy window;
            // a briefly caught-up WAL must not undo several cuts in seconds.
            let recovery_interval = if compaction_credit {
                WAL_RECOVERY_INTERVAL
            } else {
                HEALTHY_WINDOW
            };
            if (compaction_credit || caught_up_probe)
                && self.wal_recovery_has_demand
                && wal_is_binding
                && !self.global_fallback
                && self.emergency_reason(pressure, now).is_none()
                && now.saturating_duration_since(self.wal_last_recovery) >= recovery_interval
            {
                // One bounded step consumes any new compaction credit and the
                // probe opportunity together, retaining receipts and debt.
                self.wal_rate_limit = (self.wal_rate_limit / WAL_RATE_FACTOR).min(f64::MAX);
                self.wal_recovery_epoch = Some(wal.compacted_epoch_id);
                self.wal_last_recovery = now;
                self.wal_recoveries += 1;
                self.wal_probe_recoveries += u64::from(!compaction_credit);
                if !compaction_credit {
                    self.wal_probe_epoch = Some(wal.current_epoch_id);
                }
            }
        }
    }

    fn control(&mut self, now: Instant, pressure: Pressure) {
        self.last_control = Some(now);
        let tick = self.window_tick(now);
        self.observe_growth(pressure, tick);
        self.observe_wal(now, pressure, tick);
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
        let other_rate = self.memory_rate.min(self.wal_rate_limit);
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
                    && self.backend_wal_recovery_allowed(),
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
            && self.effective_raft_io_rate_limit() <= self.memory_rate.min(self.wal_rate_limit)
        {
            "raft_io"
        } else if self.backend_feedback.rate.is_finite()
            && self.backend_feedback.rate <= self.memory_rate.min(self.wal_rate_limit)
        {
            "backend_ready"
        } else if self.wal_rate_limit.is_finite() && self.wal_rate_limit <= self.memory_rate {
            "wal_compaction"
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
        let at = self.last_control.unwrap_or_else(Instant::now);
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
            wal_rate_control_enabled: self.wal_rate_control_enabled,
            wal_rate_limit: self.wal_rate_limit,
            wal_relief_pending: self.wal_relief_pending(at),
            wal_relief_age_seconds: self.wal_relief_since.map_or(0.0, |since| {
                at.saturating_duration_since(since).as_secs_f64()
            }),
            wal_seed_short_rate: self.wal_seed_short_rate,
            wal_seed_long_rate: self.wal_seed_long_rate,
            wal_seed_rate: self.wal_seed_rate,
            wal_cuts: self.wal_cuts,
            wal_recoveries: self.wal_recoveries,
            wal_probe_recoveries: self.wal_probe_recoveries,
            wal_steady_rotations: self.wal_steady_rotations,
            wal_headroom_two_cuts: self.wal_headroom_two_cuts,
            wal_low_headroom_cuts: self.wal_low_headroom_cuts,
            wal_low_headroom_time_cuts: 0,
            wal_probe_epoch: self.wal_probe_epoch,
            wal_nonbinding_releases: self.wal_nonbinding_releases,
            wal_rate_binding: self.reason == "wal_compaction" && self.wal_rate_limit.is_finite(),
            wal_recovery_demand_rate: self.wal_recovery_demand_rate,
            wal_recovery_has_demand: self.wal_recovery_has_demand,
            wal_recovery_blocked_by_other_cap: self.wal_recovery_blocked_by_other_cap,
            backend_recovery_wal_gate_blocked: !self.backend_wal_recovery_allowed(),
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
        assert!(snapshot.wal_rate_limit.is_infinite());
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
mod wal_tests {
    use super::*;

    fn pressure(now: Instant, rate: f64, usage: u64) -> Pressure {
        Pressure {
            usage,
            soft: 1000,
            hard: 2000,
            min_rate: 100.0,
            rate,
            observed_at: now,
            age: Duration::ZERO,
            process_pressure: false,
        }
    }

    fn wal(current: u32, compacted: u32) -> WalPressureSnapshot {
        WalPressureSnapshot {
            current_epoch_id: current,
            compacted_epoch_id: compacted,
            epoch_rotate_len: 4,
        }
    }

    fn record(policy: &mut Policy, keyspace: u32, bytes: usize, now: Instant) {
        policy.record_offered(keyspace, bytes, now);
        policy.record_observed(keyspace, bytes, now);
    }

    fn seeded(origin: Instant) -> (Policy, Instant) {
        let mut policy = Policy::new(Duration::from_millis(20), 1 << 20, origin);
        for second in 1..=5 {
            record(&mut policy, 1, 1000, origin + Duration::from_secs(second));
        }
        (policy, origin + HEALTHY_WINDOW)
    }

    fn caught_up_with_pending(origin: Instant) -> (Policy, Instant) {
        let (mut policy, now) = seeded(origin);
        policy.enqueue(1, 100_000, now).unwrap();
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        policy.set_wal_pressure(Some(wal(13, 12)));
        for second in 1..=6 {
            let time = now + Duration::from_secs(second);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        }
        assert_eq!(policy.snapshot().wal_recoveries, 1);
        (policy, now + Duration::from_secs(6))
    }

    fn queued_low_headroom(origin: Instant) -> (Policy, Instant, u64) {
        let (mut policy, now) = seeded(origin);
        let pending = policy.enqueue(1, 100_000, now).unwrap();
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        let eligible = now + CONTROL_INTERVAL;
        policy.tick(eligible, pressure(eligible, f64::INFINITY, 500), false);
        assert!(policy.tenant_snapshot(1, eligible).unwrap().limited);
        assert_eq!(policy.snapshot().pending_requests, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
        (policy, eligible, pending)
    }

    #[test]
    fn test_disabled_wal_keeps_raw_observations_without_feedback_actions() {
        let origin = Instant::now();
        let (mut policy, now, _) = queued_low_headroom(origin);
        let before = policy.snapshot();
        assert!(policy.update_wal_rate_control(
            false,
            now,
            pressure(now, f64::INFINITY, 500),
            false
        ));
        for second in 1..=20 {
            let time = now + Duration::from_secs(second);
            policy.set_wal_pressure(Some(wal(12 + second as u32, 9)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        }
        let after = policy.snapshot();
        assert!(!after.wal_rate_control_enabled);
        assert!(after.wal_source_available);
        assert_eq!(after.wal_current_epoch, 32);
        assert!(after.wal_rate_limit.is_infinite());
        assert!(after.total_rate.is_infinite());
        assert!(!after.backend_recovery_wal_gate_blocked);
        assert_eq!(after.wal_cuts, before.wal_cuts);
        assert_eq!(after.wal_recoveries, before.wal_recoveries);
        assert_eq!(after.wal_steady_rotations, before.wal_steady_rotations);
        assert_eq!(
            after.wal_low_headroom_time_cuts,
            before.wal_low_headroom_time_cuts
        );
    }

    #[test]
    fn test_wal_reenable_relearns_instead_of_reusing_previous_cap() {
        let origin = Instant::now();
        let (mut policy, now, _) = queued_low_headroom(origin);
        let old_cap = policy.wal_rate_limit;
        policy.update_wal_rate_control(false, now, pressure(now, f64::INFINITY, 500), false);
        let time = now + Duration::from_secs(10);
        for second in 6..=10 {
            record(&mut policy, 1, 10_000, now + Duration::from_secs(second));
        }
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        policy.update_wal_rate_control(true, time, pressure(time, f64::INFINITY, 500), false);
        assert!(policy.wal_rate_limit.is_infinite());
        assert!(policy.wal_probe_epoch.is_none());
        assert!(policy.wal_probe_healthy_since.is_none());
        assert!(policy.wal_cut_epoch.is_none());
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert!(policy.wal_rate_limit > old_cap);
        assert_eq!(policy.wal_cuts, 2);
        let cut_at = policy.wal_last_cut;
        assert!(!policy.update_wal_rate_control(
            true,
            time + Duration::from_secs(1),
            pressure(time, f64::INFINITY, 500),
            false
        ));
        assert_eq!(policy.wal_last_cut, cut_at);
    }

    #[test]
    fn test_disabling_only_finite_cap_retires_debt_without_positive_credit() {
        let origin = Instant::now();
        let (mut policy, now, _) = queued_low_headroom(origin);
        let grant = policy
            .tick(now, pressure(now, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert!(grant.limited);
        policy.complete(grant, now);
        let debt = policy.balance;
        let old_rate = policy.limited_rate;
        assert!(debt < 0.0);
        assert!(old_rate > 0.0);
        policy.update_wal_rate_control(false, now, pressure(now, f64::INFINITY, 500), true);
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        assert_eq!(policy.balance, debt);
        assert_eq!(policy.limited_rate, 0.0);
        assert!(!policy.drained());
        let later = now + Duration::from_secs(1);
        policy.tick(later, pressure(later, f64::INFINITY, 500), true);
        assert!((policy.balance - (debt + old_rate)).abs() < 0.001);
        let repaid = later + Duration::from_secs(1000);
        policy.tick(repaid, pressure(repaid, f64::INFINITY, 500), true);
        assert_eq!(policy.balance, 0.0);
        assert!(policy.drained());
        policy.tick(
            repaid + Duration::from_secs(1000),
            pressure(repaid, f64::INFINITY, 500),
            true,
        );
        assert_eq!(policy.balance, 0.0);
    }

    #[test]
    fn test_wal_toggle_retains_pending_receipts_and_refund_ownership() {
        let origin = Instant::now();
        let (mut policy, now, _) = queued_low_headroom(origin);
        let grant = policy
            .tick(now, pressure(now, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        let pending = policy.enqueue(2, 64, now).unwrap();
        let before = policy.snapshot();
        for enabled in [false, true, false, true] {
            policy.update_wal_rate_control(enabled, now, pressure(now, f64::INFINITY, 500), true);
            let after = policy.snapshot();
            assert_eq!(after.balance, before.balance);
            assert_eq!(after.pending_requests, before.pending_requests);
            assert_eq!(after.inflight_bytes, before.inflight_bytes);
            assert_eq!(after.inflight_requests, before.inflight_requests);
        }
        assert!(policy.cancel_pending(pending, now));
        assert!(!policy.cancel_pending(pending, now));
        policy.update_wal_rate_control(false, now, pressure(now, f64::INFINITY, 500), true);
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        policy.refund(grant, now);
        assert!(policy.drained());
        assert_eq!(policy.balance, 0.0);
    }

    #[test]
    fn test_backend_recovery_at_headroom_two_requires_wal_feedback_disabled() {
        let origin = Instant::now();
        for enabled in [true, false] {
            let (mut policy, now, _) = queued_low_headroom(origin);
            policy.set_wal_pressure(Some(wal(12, 10)));
            policy.backend_feedback.rate = 400.0;
            policy.update_wal_rate_control(enabled, now, pressure(now, f64::INFINITY, 500), false);
            policy.reset_backend_evidence(super::super::backend_ready::DEFAULT_TARGET, now);
            for second in (2..=14).step_by(2) {
                let time = now + Duration::from_secs(second);
                policy.set_backend_observation(BackendObservation {
                    observed_at: time,
                    successes: 200,
                    slow: 0,
                    healthy: 200,
                    sample_buckets: 20,
                    slow_buckets: 0,
                    unknown: 0,
                    pending: 0,
                    oldest_pending_age: Duration::ZERO,
                    success_age: Duration::ZERO,
                });
                policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            }
            assert_eq!(policy.backend_feedback.probes, u64::from(!enabled));
            assert_eq!(policy.snapshot().backend_recovery_wal_gate_blocked, enabled);
            assert_eq!(
                policy.backend_feedback.rate,
                if enabled { 400.0 } else { 420.0 }
            );
        }
    }

    #[test]
    fn test_wal_none_keeps_memory_only_grants_and_recovery() {
        let origin = Instant::now();
        let (mut baseline, now) = seeded(origin);
        let (mut absent, _) = seeded(origin);
        for policy in [&mut baseline, &mut absent] {
            policy.enqueue(1, 500, now).unwrap();
            policy.enqueue(1, 500, now).unwrap();
        }
        for step in 0..=200 {
            let time = now + CONTROL_INTERVAL * step;
            let source = if step == 0 { 100.0 } else { f64::INFINITY };
            absent.set_wal_pressure(None);
            let left = baseline.tick(time, pressure(time, source, 500), true);
            let right = absent.tick(time, pressure(time, source, 500), true);
            assert_eq!(
                left.iter()
                    .map(|g| (g.id, g.bytes, g.limited))
                    .collect::<Vec<_>>(),
                right
                    .iter()
                    .map(|g| (g.id, g.bytes, g.limited))
                    .collect::<Vec<_>>()
            );
            for (left, right) in left.into_iter().zip(right) {
                baseline.complete(left, time);
                absent.complete(right, time);
            }
            assert_eq!(baseline.snapshot().total_rate, absent.snapshot().total_rate);
            assert_eq!(baseline.snapshot().balance, absent.snapshot().balance);
            assert_eq!(baseline.snapshot().reason, absent.snapshot().reason);
            assert!(!absent.snapshot().wal_source_available);
            assert!(absent.snapshot().wal_rate_limit.is_infinite());
        }
        assert!(absent.drained());
        assert!(absent.snapshot().total_rate.is_infinite());
    }

    #[test]
    fn test_wal_same_pair_without_queued_demand_cuts_once_across_one_thousand_ticks() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
        for step in 1..=1000 {
            let time = now + CONTROL_INTERVAL * step;
            record(&mut policy, 1, 100, time);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_cuts, 1);
            assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
            assert_eq!(policy.snapshot().total_rate, 950.0);
        }
        assert_eq!(policy.snapshot().wal_recoveries, 0);
    }

    #[test]
    fn test_wal_same_blocked_epoch_does_not_collapse_with_queued_demand() {
        let (mut policy, eligible, _) = queued_low_headroom(Instant::now());
        for step in 1..=6000 {
            let time = eligible + CONTROL_INTERVAL * step;
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            let snapshot = policy.snapshot();
            assert_eq!(snapshot.wal_cuts, 1);
            assert_eq!(snapshot.wal_low_headroom_time_cuts, 0);
            assert_eq!(snapshot.wal_rate_limit, 950.0);
            assert_eq!(snapshot.pending_requests, 1);
        }
        // Producer progress without reclamation still tightens the cap.
        // Polling that pair again cannot spend the same evidence twice.
        policy.set_wal_pressure(Some(wal(13, 9)));
        let time = eligible + Duration::from_secs(601);
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0 * WAL_RATE_FACTOR);
        let time = time + Duration::from_secs(10);
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 2);
    }

    #[test]
    fn test_wal_compaction_only_progress_does_not_count_as_new_overload() {
        let (mut policy, now) = seeded(Instant::now());
        policy.enqueue(1, 100_000, now).unwrap();
        policy.set_wal_pressure(Some(wal(13, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        let time = now + Duration::from_secs(3);
        policy.set_wal_pressure(Some(wal(13, 10)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
        assert_eq!(policy.snapshot().wal_reuse_headroom, 1);
        assert_eq!(policy.snapshot().pending_requests, 1);
    }

    #[test]
    fn test_wal_only_bypass_requests_do_not_trigger_a_time_cut() {
        let (mut policy, eligible, pending) = queued_low_headroom(Instant::now());
        assert!(policy.cancel_pending(pending, eligible));
        policy.enqueue(2, 1, eligible).unwrap();
        for step in 1..=50 {
            let time = eligible + CONTROL_INTERVAL * step;
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().pending_requests, 1);
            assert!(!policy.tenant_snapshot(2, time).unwrap().limited);
            assert_eq!(policy.snapshot().wal_cuts, 1);
            assert_eq!(policy.snapshot().wal_low_headroom_time_cuts, 0);
        }
    }

    #[test]
    fn test_wal_new_overloaded_epochs_respect_the_minimum_and_noop_counters() {
        let (mut policy, eligible, _) = queued_low_headroom(Instant::now());
        for step in 1..=100 {
            let time = eligible + Duration::from_secs(u64::from(step));
            policy.set_wal_pressure(Some(wal(13 + step, 9 + step)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert!(policy.snapshot().wal_rate_limit >= 100.0);
            assert_eq!(policy.snapshot().wal_low_headroom_time_cuts, 0);
        }
        assert_eq!(policy.snapshot().wal_rate_limit, 100.0);
        let cuts = policy.snapshot().wal_cuts;
        let time = eligible + Duration::from_secs(101);
        policy.set_wal_pressure(Some(wal(114, 110)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, cuts);
        assert_eq!(policy.snapshot().pending_requests, 1);
    }

    #[test]
    fn test_wal_source_removal_discards_time_pressure_and_relearns_without_a_thin_seed() {
        let (mut policy, eligible, pending) = queued_low_headroom(Instant::now());
        let time = eligible + Duration::from_secs(2);
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_low_headroom_time_cuts, 0);
        assert!(policy.cancel_pending(pending, time));
        policy.set_wal_pressure(None);
        let absent = time + CONTROL_INTERVAL;
        policy.tick(absent, pressure(absent, f64::INFINITY, 500), false);
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_seed_short_rate, 0.0);
        assert_eq!(policy.snapshot().wal_seed_long_rate, 0.0);
        assert_eq!(policy.snapshot().wal_seed_rate, 0.0);

        let low = time + Duration::from_secs(10);
        record(&mut policy, 1, 1, low);
        policy.set_wal_pressure(Some(wal(100, 97)));
        policy.tick(low, pressure(low, f64::INFINITY, 500), false);
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_low_headroom_time_cuts, 0);

        let heavy = low + CONTROL_INTERVAL;
        record(&mut policy, 1, 1000, heavy);
        policy.tick(heavy, pressure(heavy, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_rate_limit, 1001.0 * WAL_RATE_FACTOR);
        assert_eq!(policy.snapshot().wal_seed_short_rate, 1001.0);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_low_headroom_time_cuts, 0);
    }

    #[test]
    fn test_wal_effective_cut_reserves_the_decision_for_a_bounded_window() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert!(policy.snapshot().wal_relief_pending);
        assert!(policy.wal_relief_pending(now));
        assert!(policy.snapshot().wal_relief_age_seconds < f64::EPSILON);

        // The window closes on the control clock. Without a new epoch the
        // controller cannot cut again, so only the deadline changes.
        assert!(policy.wal_relief_pending(now + WAL_RELIEF_WINDOW - Duration::from_millis(1)));
        let closed = now + WAL_RELIEF_WINDOW;
        policy.tick(closed, pressure(closed, f64::INFINITY, 500), true);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert!(!policy.wal_relief_pending(closed));
        assert!(!policy.snapshot().wal_relief_pending);

        // A later cut reopens the window, but one congestion episode cannot
        // reserve the decision beyond WAL_MAX_YIELD.
        let renewed = now + WAL_MAX_YIELD - Duration::from_secs(2);
        policy.set_wal_pressure(Some(wal(13, 9)));
        policy.tick(renewed, pressure(renewed, f64::INFINITY, 500), true);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert!(policy.wal_relief_pending(renewed + Duration::from_secs(1)));
        assert!(policy.wal_relief_pending(now + WAL_MAX_YIELD));
        assert!(!policy.wal_relief_pending(now + WAL_MAX_YIELD + Duration::from_millis(1)));
    }

    #[test]
    fn test_wal_cut_above_the_memory_budget_does_not_reserve_the_decision() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        assert!(policy.wal_relief_pending(now));

        // A cut above another domain's budget did not lower the effective rate.
        policy.memory_rate = 100.0;
        assert!(!policy.wal_relief_pending(now));
        assert!(!policy.snapshot().wal_relief_pending);
    }

    #[test]
    fn test_wal_cut_that_does_not_lower_the_effective_budget_never_reserves() {
        let (mut policy, now) = seeded(Instant::now());
        // A tighter independent cap owns the budget while the WAL cap drops
        // from ~950 to ~902: the Store may send exactly the same bytes before
        // and after, so the cut must not reserve anything.
        policy.memory_rate = 100.0;
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert!(policy.snapshot().wal_rate_limit.is_finite());
        assert!(!policy.wal_relief_pending(now));

        // Relaxing that cap inside the old window must not revive the stale
        // action: it never lowered the effective budget.
        policy.memory_rate = f64::INFINITY;
        assert!(!policy.wal_relief_pending(now + Duration::from_secs(1)));
        assert!(!policy.wal_relief_pending(now + WAL_RELIEF_WINDOW - Duration::from_millis(1)));
    }

    #[test]
    fn test_wal_cap_equal_to_memory_does_not_own_the_first_cut() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        let wal = policy.snapshot().wal_rate_limit;
        assert!(wal.is_finite());

        // Equal caps leave the decision with the resource bound: the Raft IO
        // feedback may not treat this as a WAL-owned budget and take over.
        policy.memory_rate = wal;
        assert!(!policy.raft_io_shadow_load(now, 100.0).safety_wal);

        // A strictly tighter WAL cap is a controller, so the Store may take
        // over once it stops relieving pressure.
        policy.memory_rate = wal + 1.0;
        assert!(policy.raft_io_shadow_load(now, 100.0).safety_wal);
    }

    #[test]
    fn test_wal_relief_reservation_ends_with_the_congestion_episode() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), true);
        assert!(policy.wal_relief_pending(now));

        // Reclamation caught up: the episode and its reservation are over.
        let healthy = now + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(13, 12)));
        policy.tick(healthy, pressure(healthy, f64::INFINITY, 500), true);
        assert!(!policy.wal_relief_pending(healthy));

        // A later rotation starts a fresh episode.
        let recurred = healthy + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(16, 12)));
        policy.tick(recurred, pressure(recurred, f64::INFINITY, 500), true);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert!(policy.wal_relief_pending(recurred));
    }

    #[test]
    fn test_wal_new_epoch_cut_preserves_grant_debt_and_settles_each_receipt_once() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        let first = policy.enqueue(1, 100_000, now).unwrap();
        let second = policy.enqueue(1, 100_000, now).unwrap();
        let canceled = policy.enqueue(1, 5000, now).unwrap();
        let grant = policy
            .tick(now, pressure(now, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, first);
        assert!(grant.limited);
        assert_eq!(policy.snapshot().balance, -100_000.0);
        let first_position = policy.tenants[&1].virtual_bytes;

        let eligible = now + CONTROL_INTERVAL;
        assert!(
            policy
                .tick(eligible, pressure(eligible, f64::INFINITY, 500), true)
                .is_empty()
        );
        let cut = eligible + Duration::from_secs(2);
        policy.set_wal_pressure(Some(wal(13, 9)));
        assert!(
            policy
                .tick(cut, pressure(cut, f64::INFINITY, 500), true)
                .is_empty()
        );
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_low_headroom_time_cuts, 0);
        assert!((policy.snapshot().balance + 98_005.0).abs() < 1e-8);
        assert_eq!(policy.snapshot().inflight_requests, 1);
        assert_eq!(policy.tenants[&1].virtual_bytes, first_position);

        let debt = policy.snapshot().balance;
        assert!(policy.cancel_pending(canceled, cut));
        assert!(!policy.cancel_pending(canceled, cut));
        policy.complete(grant, cut);
        assert_eq!(policy.snapshot().balance, debt);
        assert_eq!(policy.snapshot().inflight_requests, 0);
        assert_eq!(policy.snapshot().pending_requests, 1);

        // Time repays the completed write's debt before the next real grant.
        let repaid = cut + Duration::from_secs(120);
        let grant = policy
            .tick(repaid, pressure(repaid, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, second);
        assert!(grant.limited);
        assert!(policy.snapshot().balance < 0.0);
        policy.refund(grant, repaid);
        assert!((policy.snapshot().balance - policy.capacity()).abs() < 1e-8);
        assert_eq!(policy.tenants[&1].virtual_bytes, first_position);
        assert!(policy.drained());
    }

    #[test]
    fn test_wal_headroom_two_does_not_cut_when_compaction_keeps_pace() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        for step in 1..=10 {
            let time = now + CONTROL_INTERVAL * step;
            policy.set_wal_pressure(Some(wal(12 + step, 10 + step)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        }
        assert_eq!(policy.snapshot().wal_reuse_headroom, 2);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
    }

    #[test]
    fn test_wal_headroom_two_keeps_capacity_when_compaction_precedes_rotation() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);

        for step in 1..=10 {
            let time = now + CONTROL_INTERVAL * (step * 3 - 2);
            policy.set_wal_pressure(Some(wal(11 + step, 10 + step)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);

            // C already advanced in the previous poll. The following E
            // advance only restores the normal one-closed-WAL backlog.
            let time = time + CONTROL_INTERVAL;
            policy.set_wal_pressure(Some(wal(12 + step, 10 + step)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
            assert_eq!(policy.snapshot().wal_cuts, 1);
            assert_eq!(policy.snapshot().wal_headroom_two_cuts, 1);
            assert_eq!(policy.snapshot().wal_low_headroom_cuts, 0);
            assert_eq!(policy.snapshot().wal_steady_rotations, u64::from(step));

            let time = time + CONTROL_INTERVAL;
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_steady_rotations, u64::from(step));
        }
    }

    #[test]
    fn test_wal_headroom_two_cuts_when_rotations_outpace_compaction() {
        for (current, compacted) in [(13, 11), (15, 13)] {
            let (mut policy, now) = seeded(Instant::now());
            policy.set_wal_pressure(Some(wal(11, 9)));
            policy.tick(now, pressure(now, f64::INFINITY, 500), false);

            // An E advance with healthy headroom must also update the anchor.
            let time = now + CONTROL_INTERVAL;
            policy.set_wal_pressure(Some(wal(12, 11)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            let time = time + CONTROL_INTERVAL;
            policy.set_wal_pressure(Some(wal(current, compacted)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_reuse_headroom, 2);
            assert_eq!(policy.snapshot().wal_cuts, 2);
            assert_eq!(policy.snapshot().wal_headroom_two_cuts, 2);
            assert_eq!(policy.snapshot().wal_low_headroom_cuts, 0);
            assert_eq!(policy.snapshot().wal_rate_limit, 950.0 * WAL_RATE_FACTOR);
            assert_eq!(policy.snapshot().wal_steady_rotations, 0);
        }
    }

    #[test]
    fn test_wal_source_removal_forgets_the_previous_rotation() {
        let (mut policy, now) = seeded(Instant::now());
        for (step, observation) in [
            Some(wal(11, 9)),
            Some(wal(12, 11)),
            None,
            Some(wal(12, 9)),
            Some(wal(13, 11)),
        ]
        .iter()
        .copied()
        .enumerate()
        {
            let time = now + CONTROL_INTERVAL * step as u32;
            policy.set_wal_pressure(observation);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        }
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
        assert_eq!(policy.snapshot().wal_steady_rotations, 1);
        assert_eq!(policy.snapshot().wal_headroom_two_cuts, 1);
        assert_eq!(policy.snapshot().wal_low_headroom_cuts, 1);
    }

    #[test]
    fn test_wal_steady_guard_boundary_keeps_cap_until_reuse_margin_worsens() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        let time = now + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(13, 10)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
        assert_eq!(policy.snapshot().wal_steady_rotations, 1);

        // Restricted grants must not become a new, lower capacity seed.
        let time = now + Duration::from_secs(6);
        record(&mut policy, 1, 2500, time);
        policy.set_wal_pressure(Some(wal(14, 11)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_headroom_two_cuts, 0);
        assert_eq!(policy.snapshot().wal_low_headroom_cuts, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
        assert_eq!(policy.snapshot().wal_steady_rotations, 2);

        // An actual loss of reuse margin still tightens the existing cap,
        // without reseeding from already restricted input.
        let time = time + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(15, 11)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_low_headroom_cuts, 2);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0 * WAL_RATE_FACTOR);
    }

    #[test]
    fn test_wal_low_demand_does_not_seed_a_floor_cap_before_heavy_writes() {
        const MIB: usize = 1024 * 1024;
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(20), 128 * MIB, origin);
        for second in 1..=90 {
            let time = origin + Duration::from_secs(second);
            record(&mut policy, 3, 37_000, time);
            policy.set_wal_pressure(Some(if second < 70 {
                wal(228, 226)
            } else {
                wal(228, 227)
            }));
            let mut source = pressure(time, f64::INFINITY, 500);
            source.min_rate = MIB as f64;
            policy.tick(time, source, true);
            assert!(policy.snapshot().wal_rate_limit.is_infinite());
            assert_eq!(policy.snapshot().wal_cuts, 0);
            assert_eq!(policy.snapshot().wal_recoveries, 0);
            assert_eq!(policy.snapshot().wal_seed_rate, 0.0);
            assert_eq!(policy.wal_cut_epoch, None);
            assert_eq!(policy.wal_recovery_epoch, None);
        }

        let time = origin + Duration::from_secs(91);
        record(&mut policy, 4, 64 * MIB, time);
        policy.set_wal_pressure(Some(wal(229, 227)));
        let mut source = pressure(time, f64::INFINITY, 500);
        source.min_rate = MIB as f64;
        policy.tick(time, source, true);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert!(policy.snapshot().wal_rate_limit > source.min_rate);
        assert_eq!(policy.wal_cut_epoch, Some(227));
        assert_eq!(policy.wal_recovery_epoch, Some(227));
    }

    #[test]
    fn test_wal_first_seed_requires_grants_above_the_minimum() {
        let now = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(20), 1 << 20, now);
        record(&mut policy, 1, 100, now);
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.wal_cut_epoch, None);
        assert_eq!(policy.wal_recovery_epoch, None);

        let time = now + CONTROL_INTERVAL;
        record(&mut policy, 1, 1, time);
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 100.0);
    }

    #[test]
    fn test_wal_startup_uses_observed_history_and_waits_for_actual_grants() {
        let now = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(20), 1 << 20, now);
        policy.record_offered(1, 5000, now);
        policy.set_wal_pressure(Some(wal(2, 0)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 0);
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        policy.record_observed(1, 5000, now);
        let time = now + CONTROL_INTERVAL;
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_rate_limit, 4750.0);
        assert_eq!(policy.snapshot().wal_seed_short_rate, 5000.0);
        assert_eq!(policy.snapshot().wal_seed_long_rate, 5000.0);
        assert_eq!(policy.snapshot().wal_seed_rate, 5000.0);
    }

    #[test]
    fn test_wal_recent_grants_do_not_lower_the_first_seed_demand_threshold() {
        const MIB: usize = 1024 * 1024;
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 128 * MIB, origin);
        let time = origin + Duration::from_secs(90);
        record(&mut policy, 2, MIB + MIB / 2, time);
        policy.set_wal_pressure(Some(wal(12, 10)));
        let mut source = pressure(time, f64::INFINITY, 500);
        source.min_rate = MIB as f64;
        let (short, long) = policy.granted_rates(policy.window_tick(time));
        assert!(short > source.min_rate);
        assert!(long <= source.min_rate);
        policy.tick(time, source, false);
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_cuts, 0);
        assert_eq!(policy.snapshot().wal_seed_rate, 0.0);

        let time = time + CONTROL_INTERVAL;
        record(&mut policy, 2, 6 * MIB, time);
        source.observed_at = time;
        policy.tick(time, source, false);
        assert_eq!(policy.snapshot().wal_cuts, 1);
        assert_eq!(policy.snapshot().wal_seed_rate, (7 * MIB + MIB / 2) as f64);
        assert_eq!(
            policy.snapshot().wal_rate_limit,
            (7 * MIB + MIB / 2) as f64 * WAL_RATE_FACTOR
        );
    }

    #[test]
    fn test_wal_first_seed_uses_recent_actual_grants_after_long_victim_only_history() {
        const MIB: usize = 1024 * 1024;
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 128 * MIB, origin);
        for second in 1..=90 {
            let time = origin + Duration::from_secs(second);
            record(&mut policy, 1, 32_000, time);
            policy.set_wal_pressure(Some(wal(12, 11)));
            let mut source = pressure(time, f64::INFINITY, 500);
            source.min_rate = MIB as f64;
            policy.tick(time, source, true);
        }
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_seed_rate, 0.0);

        let time = origin + Duration::from_secs(90) + CONTROL_INTERVAL;
        record(&mut policy, 2, 7 * MIB, time);
        record(&mut policy, 3, 8 * MIB, time);
        policy.set_wal_pressure(Some(wal(13, 11)));
        let mut source = pressure(time, f64::INFINITY, 500);
        source.min_rate = MIB as f64;
        policy.tick(time, source, true);

        let snapshot = policy.snapshot();
        let short = (15 * MIB + 32_000) as f64;
        let long = (3 * MIB + 32_000) as f64;
        assert_eq!(snapshot.wal_seed_short_rate, short);
        assert_eq!(snapshot.wal_seed_long_rate, long);
        assert_eq!(snapshot.wal_seed_rate, short);
        assert_eq!(snapshot.wal_rate_limit, short * WAL_RATE_FACTOR);
        assert_eq!(snapshot.wal_cuts, 1);

        // Later limited grants must not replace the applied seed diagnostics.
        let time = time + CONTROL_INTERVAL;
        record(&mut policy, 2, 1, time);
        policy.set_wal_pressure(Some(wal(14, 11)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_seed_short_rate, short);
        assert_eq!(policy.snapshot().wal_seed_long_rate, long);
        assert_eq!(policy.snapshot().wal_seed_rate, short);
        assert_eq!(
            policy.snapshot().wal_rate_limit,
            short * WAL_RATE_FACTOR * WAL_RATE_FACTOR
        );
    }

    #[test]
    fn test_wal_first_seed_preserves_fresh_policy_history_normalization() {
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 1 << 20, origin);
        record(&mut policy, 1, 10_000, origin);
        let time = origin + Duration::from_secs(2);
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        let snapshot = policy.snapshot();
        assert_eq!(snapshot.wal_seed_short_rate, 0.0);
        assert_eq!(snapshot.wal_seed_long_rate, 5000.0);
        assert_eq!(snapshot.wal_seed_rate, 5000.0);
        assert_eq!(snapshot.wal_rate_limit, 4750.0);
    }

    #[test]
    fn test_wal_first_seed_uses_first_offender_grants_before_second_writer_starts() {
        const MIB: usize = 1024 * 1024;
        let origin = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 128 * MIB, origin);
        for second in 1..=90 {
            let time = origin + Duration::from_secs(second);
            record(&mut policy, 1, 32_000, time);
            policy.set_wal_pressure(Some(wal(12, 10)));
            let mut source = pressure(time, f64::INFINITY, 500);
            source.min_rate = MIB as f64;
            policy.tick(time, source, true);
        }
        // Victim-only demand at headroom two must not establish a floor cap.
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_seed_rate, 0.0);

        let first_started = origin + Duration::from_secs(90);
        record(
            &mut policy,
            2,
            12 * MIB,
            first_started + Duration::from_millis(100),
        );
        let cut_at = first_started + Duration::from_millis(976);
        policy.set_wal_pressure(Some(wal(13, 11)));
        let mut source = pressure(cut_at, f64::INFINITY, 500);
        source.min_rate = MIB as f64;
        policy.tick(cut_at, source, true);

        assert!(!policy.tenants.contains_key(&3));
        let seed = policy.snapshot();
        let short = (12 * MIB + 32_000) as f64;
        let long = (12 * MIB) as f64 / 5.0 + 32_000.0;
        assert_eq!(seed.wal_seed_short_rate, short);
        assert_eq!(seed.wal_seed_long_rate, long);
        assert_eq!(seed.wal_seed_rate, short);
        assert_eq!(seed.wal_rate_limit, short * WAL_RATE_FACTOR);
        assert_eq!(seed.wal_cuts, 1);

        // The second writer was not part of the first capacity observation.
        // Its later grants cannot replace that seed or prevent a real cut.
        let second_started = cut_at + Duration::from_millis(2997);
        record(&mut policy, 3, 8 * MIB, second_started);
        policy.set_wal_pressure(Some(wal(14, 11)));
        let mut source = pressure(second_started, f64::INFINITY, 500);
        source.min_rate = MIB as f64;
        policy.tick(second_started, source, false);
        let next = policy.snapshot();
        assert_eq!(next.wal_cuts, 2);
        assert_eq!(next.wal_seed_short_rate, seed.wal_seed_short_rate);
        assert_eq!(next.wal_seed_long_rate, seed.wal_seed_long_rate);
        assert_eq!(next.wal_seed_rate, seed.wal_seed_rate);
        assert_eq!(next.wal_rate_limit, seed.wal_rate_limit * WAL_RATE_FACTOR);
    }

    #[test]
    fn test_wal_reseed_resets_diagnostics_without_changing_receipts_or_debt() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        let first = policy.enqueue(1, 5000, now).unwrap();
        let second = policy.enqueue(1, 5000, now).unwrap();
        let grant = policy
            .tick(now, pressure(now, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, first);
        assert!(grant.limited);
        let before = policy.snapshot();
        let position = policy.tenants[&1].virtual_bytes;
        assert_eq!(before.balance, -5000.0);
        assert_eq!(before.wal_seed_rate, 1000.0);

        for enabled in [false, true] {
            assert!(policy.update_wal_rate_control(
                enabled,
                now,
                pressure(now, f64::INFINITY, 500),
                false
            ));
            let snapshot = policy.snapshot();
            assert_eq!(snapshot.wal_seed_short_rate, 0.0);
            assert_eq!(snapshot.wal_seed_long_rate, 0.0);
            assert_eq!(snapshot.wal_seed_rate, 0.0);
            assert_eq!(snapshot.balance, before.balance);
            assert_eq!(snapshot.pending_requests, before.pending_requests);
            assert_eq!(snapshot.pending_bytes, before.pending_bytes);
            assert_eq!(snapshot.inflight_requests, before.inflight_requests);
            assert_eq!(snapshot.inflight_bytes, before.inflight_bytes);
            assert_eq!(policy.tenants[&1].virtual_bytes, position);
        }
        assert!(
            policy
                .tick(now, pressure(now, f64::INFINITY, 500), false)
                .is_empty()
        );
        let snapshot = policy.snapshot();
        assert_eq!(snapshot.wal_seed_short_rate, 6000.0);
        assert_eq!(snapshot.wal_seed_long_rate, 2000.0);
        assert_eq!(snapshot.wal_seed_rate, 6000.0);
        assert_eq!(snapshot.wal_rate_limit, 6000.0 * WAL_RATE_FACTOR);
        assert_eq!(snapshot.balance, before.balance);
        assert_eq!(snapshot.pending_requests, 1);
        assert_eq!(snapshot.inflight_requests, 1);
        assert_eq!(policy.tenants[&1].virtual_bytes, position);
        assert!(policy.cancel_pending(second, now));
        assert!(!policy.cancel_pending(second, now));
        policy.refund(grant, now);
        assert!(policy.drained());
        assert_eq!(policy.snapshot().balance, 0.0);
    }

    #[test]
    fn test_wal_zero_headroom_keeps_tightening_to_the_store_minimum_rate() {
        let (mut policy, now) = seeded(Instant::now());
        for step in 0..=100 {
            let time = now + CONTROL_INTERVAL * step;
            record(&mut policy, 1, 100, time);
            policy.set_wal_pressure(Some(wal(13 + step, 9 + step)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert!(policy.snapshot().total_rate >= 100.0);
        }
        assert_eq!(policy.snapshot().wal_rate_limit, 100.0);
    }

    #[test]
    fn test_wal_headroom_two_recovers_once_per_new_compaction_credit() {
        let (mut policy, now) = seeded(Instant::now());
        policy.enqueue(1, 100_000, now).unwrap();
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        policy.set_wal_pressure(Some(wal(13, 11)));
        assert_eq!(policy.wal_pressure.unwrap().reuse_headroom(), 2);

        for second in 1..=10 {
            let time = now + Duration::from_secs(second);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            let expected = u64::from(second >= 6);
            assert_eq!(policy.snapshot().wal_recoveries, expected);
            assert_eq!(policy.snapshot().wal_probe_recoveries, 0);
            assert_eq!(policy.snapshot().wal_cuts, 1);
            assert_eq!(policy.snapshot().pending_requests, 1);
            assert_eq!(policy.snapshot().balance, 0.0);
        }
        assert_eq!(policy.snapshot().wal_rate_limit, 1000.0);

        let time = now + Duration::from_secs(11);
        policy.set_wal_pressure(Some(wal(14, 12)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
        assert_eq!(policy.snapshot().wal_probe_recoveries, 0);
        assert_eq!(policy.snapshot().wal_rate_limit, 1000.0 / WAL_RATE_FACTOR);
    }

    #[test]
    fn test_wal_headroom_two_without_compaction_credit_cannot_recover_or_release() {
        for queued in [false, true] {
            let (mut policy, now) = seeded(Instant::now());
            if queued {
                policy.enqueue(1, 100_000, now).unwrap();
            }
            policy.set_wal_pressure(Some(wal(12, 10)));
            for second in 0..=60 {
                let time = now + Duration::from_secs(second);
                policy.tick(time, pressure(time, f64::INFINITY, 500), false);
                assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
                assert_eq!(policy.snapshot().wal_recoveries, 0);
            }
        }
    }

    #[test]
    fn test_wal_headroom_two_reclamation_does_not_release_an_idle_cap() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        policy.set_wal_pressure(Some(wal(13, 11)));
        for second in 1..=60 {
            let time = now + Duration::from_secs(second);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, 950.0);
            assert_eq!(policy.snapshot().wal_recoveries, 0);
        }
    }

    #[test]
    fn test_wal_cut_preserves_clock_probe_validation_until_reclamation() {
        let (mut policy, now) = caught_up_with_pending(Instant::now());
        let time = now + HEALTHY_WINDOW;
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_probe_epoch, Some(13));

        let time = time + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(14, 12)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_probe_epoch, Some(13));
        assert_eq!(policy.snapshot().pending_requests, 1);
        assert_eq!(policy.snapshot().balance, 0.0);

        let time = time + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(14, 13)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_probe_epoch, None);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
    }

    #[test]
    fn test_wal_recovery_requires_safe_window_and_new_compaction_progress() {
        let (mut policy, now) = seeded(Instant::now());
        policy.enqueue(1, 100_000, now).unwrap();
        let mut snapshot = wal(13, 9);
        snapshot.epoch_rotate_len = 5;
        policy.set_wal_pressure(Some(snapshot));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        snapshot.current_epoch_id = 14;
        snapshot.compacted_epoch_id = 12;
        assert_eq!(snapshot.reuse_headroom(), 3);
        assert_eq!(snapshot.pending_compaction_wals(), 1);
        policy.set_wal_pressure(Some(snapshot));
        for second in 1..=20 {
            let time = now + Duration::from_secs(second);
            // Reusing a memory timestamp cannot prevent WAL-clock recovery.
            policy.tick(time, pressure(now, f64::INFINITY, 500), false);
            if second < 6 {
                assert_eq!(policy.snapshot().wal_recoveries, 0);
            } else {
                assert_eq!(policy.snapshot().wal_recoveries, 1);
                assert_eq!(policy.snapshot().wal_rate_limit, 1000.0);
            }
        }
        assert_eq!(policy.snapshot().pending_requests, 1);
        assert_eq!(policy.snapshot().balance, 0.0);
        snapshot.current_epoch_id = 15;
        snapshot.compacted_epoch_id = 13;
        policy.set_wal_pressure(Some(snapshot));
        let time = now + Duration::from_secs(21);
        policy.tick(time, pressure(now, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
        assert!(policy.snapshot().wal_rate_limit > 1000.0);
        assert_eq!(policy.snapshot().pending_requests, 1);
    }

    #[test]
    fn test_wal_caught_up_clock_probe_preserves_debt_and_uses_one_recovery_step() {
        let (mut policy, now) = seeded(Instant::now());
        let first = policy.enqueue(1, 100_000, now).unwrap();
        let second = policy.enqueue(1, 100_000, now).unwrap();
        policy.set_wal_pressure(Some(wal(12, 9)));
        let grant = policy
            .tick(now, pressure(now, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, first);
        assert_eq!(policy.snapshot().balance, -100_000.0);
        policy.set_wal_pressure(Some(wal(13, 12)));

        for second in 1..=16 {
            let time = now + Duration::from_secs(second);
            let expected_balance = policy.balance
                + time
                    .saturating_duration_since(policy.last_refill)
                    .as_secs_f64()
                    * policy.limited_rate;
            assert!(
                policy
                    .tick(time, pressure(time, f64::INFINITY, 500), true)
                    .is_empty()
            );
            assert_eq!(policy.snapshot().balance, expected_balance);
            assert!(policy.snapshot().balance < 0.0);
            assert_eq!(policy.snapshot().inflight_requests, 1);
            assert_eq!(policy.snapshot().pending_requests, 1);
            let recoveries: u64 = if second < 6 {
                0
            } else if second < 11 {
                1
            } else {
                2
            };
            assert_eq!(policy.snapshot().wal_recoveries, recoveries);
            assert_eq!(
                policy.snapshot().wal_probe_recoveries,
                recoveries.saturating_sub(1)
            );
            if second == 6 {
                // Both a new C and the caught-up probe are eligible, but only
                // one step is awarded. The cooldown also covers later ticks.
                assert_eq!(policy.snapshot().wal_rate_limit, 1000.0);
                policy.tick(time, pressure(time, f64::INFINITY, 500), true);
                let later = time + Duration::from_millis(500);
                policy.tick(later, pressure(later, f64::INFINITY, 500), true);
                assert_eq!(policy.snapshot().wal_recoveries, 1);
            }
        }
        let time = now + Duration::from_secs(16);
        let debt = policy.snapshot().balance;
        policy.complete(grant, time);
        assert!(policy.cancel_pending(second, time));
        assert_eq!(policy.snapshot().balance, debt);
        assert!(!policy.drained());
    }

    #[test]
    fn test_wal_clock_probe_stops_at_headroom_two_and_restarts_the_safe_window() {
        let (mut policy, now) = caught_up_with_pending(Instant::now());
        let time = now + HEALTHY_WINDOW;
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
        assert_eq!(policy.snapshot().wal_probe_recoveries, 1);

        let time = now + Duration::from_secs(6);
        policy.set_wal_pressure(Some(wal(14, 12)));
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_cuts, 2);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
        let cap = policy.snapshot().wal_rate_limit;
        policy.set_wal_pressure(Some(wal(14, 13)));
        for second in 7..=11 {
            let time = now + Duration::from_secs(second);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap);
        }
        let time = now + Duration::from_secs(12);
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_recoveries, 3);
        assert_eq!(policy.snapshot().wal_rate_limit, cap / WAL_RATE_FACTOR);
    }

    #[test]
    fn test_wal_short_caught_up_windows_do_not_accumulate_clock_recoveries() {
        let (mut policy, now) = seeded(Instant::now());
        policy.enqueue(1, 100_000, now).unwrap();
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_rate_limit, 950.0);

        // A new C can justify one recovery. Short caught-up intervals must
        // not award additional clock probes before the following rotation.
        for cycle in 0..4 {
            let cap = policy.snapshot().wal_rate_limit;
            policy.set_wal_pressure(Some(wal(12 + cycle, 11 + cycle)));
            for second in 1..=7 {
                let time = now + Duration::from_secs(u64::from(cycle) * 8 + second);
                policy.tick(time, pressure(time, f64::INFINITY, 500), false);
                assert!(policy.snapshot().wal_rate_limit <= cap / WAL_RATE_FACTOR);
            }
            assert_eq!(policy.snapshot().wal_rate_limit, cap / WAL_RATE_FACTOR);
            assert_eq!(policy.snapshot().wal_recoveries, u64::from(cycle) + 1);
            assert_eq!(policy.snapshot().wal_probe_recoveries, 0);

            policy.set_wal_pressure(Some(wal(13 + cycle, 11 + cycle)));
            let time = now + Duration::from_secs((u64::from(cycle) + 1) * 8);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap / WAL_RATE_FACTOR);
            assert_eq!(policy.snapshot().wal_cuts, 1);
            assert_eq!(policy.snapshot().wal_steady_rotations, u64::from(cycle) + 1);
            assert_eq!(policy.snapshot().pending_requests, 1);
        }
    }

    #[test]
    fn test_wal_new_compaction_credit_does_not_wait_for_the_probe_interval() {
        let (mut policy, now) = caught_up_with_pending(Instant::now());
        policy.set_wal_pressure(Some(wal(14, 13)));
        let time = now + WAL_RECOVERY_INTERVAL;
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
        assert_eq!(policy.snapshot().wal_probe_recoveries, 0);
        let cap = policy.snapshot().wal_rate_limit;

        let time = time + WAL_RECOVERY_INTERVAL;
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_rate_limit, cap);
        assert_eq!(policy.snapshot().wal_recoveries, 2);
    }

    #[test]
    fn test_wal_compaction_progress_without_limited_demand_keeps_the_cap() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        let cap = policy.snapshot().wal_rate_limit;
        for second in 1..=30 {
            let time = now + Duration::from_secs(second);
            // Demand is above the release threshold but below the cap. New
            // compaction credits must not turn unused capacity into growth.
            record(&mut policy, 1, 600, time);
            let epoch = 13 + second as u32 / 7;
            policy.set_wal_pressure(Some(wal(epoch, epoch - 1)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap);
            assert_eq!(policy.snapshot().wal_recoveries, 0);
            assert!(!policy.snapshot().wal_recovery_has_demand);
        }
    }

    #[test]
    fn test_wal_lower_io_cap_does_not_make_busy_demand_look_idle() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        let cap = policy.snapshot().wal_rate_limit;
        policy.raft_io_rate_control_enabled = true;
        policy.backend_ready_rate_control_enabled = false;
        policy.set_raft_io_rate_limit(100.0);
        policy.set_wal_pressure(Some(wal(13, 12)));
        for second in 1..=20 {
            let time = now + Duration::from_secs(second);
            // This flow uses the IO budget. Its lower grants are not evidence
            // that WAL demand disappeared or that a new low seed is safe.
            record(&mut policy, 1, 100, time);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap);
            assert_eq!(policy.snapshot().wal_nonbinding_releases, 0);
        }
        for second in 21..=40 {
            let time = now + Duration::from_secs(second);
            record(&mut policy, 1, 1, time);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        }
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_nonbinding_releases, 1);
        assert_eq!(policy.snapshot().total_rate, 100.0);
    }

    #[test]
    fn test_wal_short_demand_spike_does_not_recover_an_underused_cap() {
        let (mut policy, now) = seeded(Instant::now());
        policy.enqueue(1, 1000, now).unwrap();
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        let cap = policy.snapshot().wal_rate_limit;
        for second in 1..=15 {
            let time = now + Duration::from_secs(second);
            record(&mut policy, 1, 500, time);
            if second == 7 {
                policy.record_offered(1, 500, time);
            }
            let epoch = 13 + second as u32 / 3;
            policy.set_wal_pressure(Some(wal(epoch, epoch - 1)));
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap);
            assert_eq!(policy.snapshot().wal_recoveries, 0);
            assert_eq!(policy.snapshot().pending_requests, 1);
        }
    }

    #[test]
    fn test_wal_recovery_waits_for_a_lower_latency_cap_to_release() {
        for raft_io in [false, true] {
            let (mut policy, now) = caught_up_with_pending(Instant::now());
            if raft_io {
                policy.raft_io_rate_control_enabled = true;
                policy.backend_ready_rate_control_enabled = false;
                policy.set_raft_io_rate_limit(500.0);
            } else {
                policy.backend_feedback.rate = 500.0;
            }
            let cap = policy.snapshot().wal_rate_limit;
            policy.set_wal_pressure(Some(wal(14, 13)));
            for second in 1..=8 {
                let time = now + Duration::from_secs(second);
                policy.tick(time, pressure(time, f64::INFINITY, 500), false);
                assert_eq!(policy.snapshot().wal_rate_limit, cap);
                assert_eq!(policy.snapshot().wal_recoveries, 1);
                assert!(policy.snapshot().wal_recovery_has_demand);
                assert!(policy.snapshot().wal_recovery_blocked_by_other_cap);
            }
            if raft_io {
                policy.set_raft_io_rate_limit(f64::INFINITY);
            } else {
                policy.backend_feedback.rate = f64::INFINITY;
            }
            let time = now + Duration::from_secs(9);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap / WAL_RATE_FACTOR);
            assert_eq!(policy.snapshot().wal_recoveries, 2);
            assert!(!policy.snapshot().wal_recovery_blocked_by_other_cap);
        }
    }

    #[test]
    fn test_wal_clock_probe_requires_wal_binding_without_memory_protection() {
        for (source_rate, growth_cap, memory_rate, fallback, process, stale, allowed) in [
            (500.0, f64::INFINITY, 10_000.0, false, false, false, false),
            (f64::INFINITY, 500.0, 10_000.0, false, false, false, false),
            (
                f64::INFINITY,
                f64::INFINITY,
                500.0,
                false,
                false,
                false,
                false,
            ),
            (
                f64::INFINITY,
                f64::INFINITY,
                10_000.0,
                true,
                false,
                false,
                false,
            ),
            (
                f64::INFINITY,
                f64::INFINITY,
                10_000.0,
                false,
                true,
                false,
                false,
            ),
            (
                f64::INFINITY,
                f64::INFINITY,
                10_000.0,
                false,
                false,
                true,
                false,
            ),
            (10_000.0, f64::INFINITY, 10_000.0, false, false, false, true),
        ] {
            let (mut policy, now) = caught_up_with_pending(Instant::now());
            policy.memory_rate = memory_rate;
            policy.growth_rate_limit = growth_cap;
            policy.global_fallback = fallback;
            policy.fallback_until = now + HEALTHY_WINDOW;
            let time = now + HEALTHY_WINDOW;
            let mut source = pressure(time, source_rate, 500);
            source.process_pressure = process;
            if stale {
                source.age = STALE_AFTER + Duration::from_secs(1);
            }
            policy.tick(time, source, false);
            assert_eq!(policy.snapshot().wal_recoveries, 1 + u64::from(allowed));
            assert_eq!(policy.snapshot().pending_requests, 1);
        }
    }

    #[test]
    fn test_wal_clock_probe_waits_for_post_probe_reclamation() {
        let (mut policy, now) = caught_up_with_pending(Instant::now());
        let probed = now + HEALTHY_WINDOW;
        policy.tick(probed, pressure(probed, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_probe_epoch, Some(13));
        let cap = policy.snapshot().wal_rate_limit;
        for second in 1..=120 {
            let time = probed + Duration::from_secs(second);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
            assert_eq!(policy.snapshot().wal_rate_limit, cap);
            assert_eq!(policy.snapshot().wal_probe_recoveries, 1);
        }
        // Completing the epoch that was open at the probe validates new
        // input. No invented fixed byte size or elapsed-time credit is used.
        policy.set_wal_pressure(Some(wal(14, 13)));
        let time = probed + Duration::from_secs(121);
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_probe_epoch, None);
        assert_eq!(policy.snapshot().wal_rate_limit, cap / WAL_RATE_FACTOR);
        let time = time + HEALTHY_WINDOW;
        policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        assert_eq!(policy.snapshot().wal_probe_epoch, Some(14));
        assert_eq!(policy.snapshot().wal_probe_recoveries, 2);
    }

    #[test]
    fn test_wal_healthy_nonbinding_cap_releases_with_victim_always_inflight() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        policy.set_wal_pressure(Some(wal(13, 12)));
        let mut previous = None;
        for second in 1..=15 {
            let time = now + Duration::from_secs(second);
            policy.record_offered(2, 1, time);
            policy.enqueue(2, 1, time).unwrap();
            let mut grants = policy.tick(time, pressure(time, f64::INFINITY, 500), true);
            assert_eq!(grants.len(), 1);
            assert!(!grants[0].limited);
            if let Some(grant) = previous.take() {
                policy.complete(grant, time);
            }
            previous = grants.pop();
            assert_eq!(policy.snapshot().inflight_requests, 1);
        }
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert_eq!(policy.snapshot().wal_nonbinding_releases, 1);
        policy.complete(previous.unwrap(), now + Duration::from_secs(15));
        assert!(policy.drained());
    }

    #[test]
    fn test_wal_nonbinding_learning_requires_small_outstanding_work_and_no_debt() {
        let now = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 1 << 20, now);
        policy.wal_rate_limit = 1000.0;
        policy.set_wal_pressure(Some(wal(13, 12)));
        let source = pressure(now, f64::INFINITY, 500);
        assert!(!policy.raft_io_shadow_safety(now, source).learning_blocked);
        policy.balance = -1.0;
        assert!(policy.raft_io_shadow_safety(now, source).learning_blocked);
        policy.balance = 0.0;
        let request = policy.enqueue(1, 10_000, now).unwrap();
        assert!(policy.raft_io_shadow_safety(now, source).learning_blocked);
        assert!(policy.cancel_pending(request, now));
        let later = now + Duration::from_secs(10);
        assert!(!policy.raft_io_shadow_safety(later, source).learning_blocked);
        policy.record_offered(1, 1000, later);
        assert!(policy.raft_io_shadow_safety(later, source).learning_blocked);
        policy.set_wal_pressure(Some(wal(15, 12)));
        assert!(policy.raft_io_shadow_safety(later, source).wal);
    }

    #[test]
    fn test_wal_cap_clears_only_after_compaction_and_sustained_idle() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        policy.tick(now, pressure(now, f64::INFINITY, 500), false);
        policy.set_wal_pressure(Some(wal(13, 12)));
        for second in 1..=12 {
            let time = now + Duration::from_secs(second);
            policy.tick(time, pressure(time, f64::INFINITY, 500), true);
            if second < 6 {
                assert!(policy.snapshot().wal_rate_limit.is_finite());
            }
        }
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert!(policy.snapshot().total_rate.is_infinite());
        assert!(policy.drained());
    }

    #[test]
    fn test_wal_and_memtable_growth_caps_take_the_lower_budget() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 10)));
        policy.tick(now, pressure(now, 10_000.0, 1100), false);
        assert_eq!(policy.snapshot().total_rate, 950.0);
        for second in 1..=3 {
            let time = now + Duration::from_secs(second);
            record(&mut policy, 1, 1000, time);
            policy.tick(time, pressure(time, 10_000.0, 1100 + 100 * second), false);
            let snapshot = policy.snapshot();
            assert_eq!(snapshot.wal_cuts, 1);
            assert_eq!(
                snapshot.total_rate,
                snapshot
                    .source_rate
                    .min(snapshot.growth_rate_limit)
                    .min(snapshot.wal_rate_limit)
            );
        }
        assert!(policy.snapshot().growth_rate_limit < policy.snapshot().wal_rate_limit);
        assert_eq!(policy.snapshot().reason, "selective");
    }

    #[test]
    fn test_wal_selection_keeps_victim_bypass_and_allows_low_load_exit() {
        let (mut policy, now) = seeded(Instant::now());
        record(&mut policy, 2, 10, now);
        policy.set_wal_pressure(Some(wal(12, 10)));
        let mut danger = pressure(now, f64::INFINITY, 500);
        danger.process_pressure = true;
        policy.tick(now, danger, false);
        assert!(policy.tenant_snapshot(2, now).unwrap().limited);
        for step in 1..=200 {
            let time = now + CONTROL_INTERVAL * step;
            record(&mut policy, 1, 100, time);
            record(&mut policy, 2, 1, time);
            policy.tick(time, pressure(time, f64::INFINITY, 500), false);
        }
        let time = now + Duration::from_secs(20);
        assert!(policy.tenant_snapshot(1, time).unwrap().limited);
        assert!(!policy.tenant_snapshot(2, time).unwrap().limited);
        assert_eq!(policy.snapshot().reason, "wal_compaction");
        assert!(policy.snapshot().bypass_rate >= 10.0);
        let offender = policy.enqueue(1, 5000, time).unwrap();
        let grant = policy
            .tick(time, pressure(time, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, offender);
        assert!(grant.limited);
        assert!(policy.snapshot().balance < 0.0);
        let victim = policy.enqueue(2, 1, time).unwrap();
        let victim_grant = policy
            .tick(time, pressure(time, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(victim_grant.id, victim);
        assert!(!victim_grant.limited);
        policy.complete(victim_grant, time);
        policy.refund(grant, time);
        assert!(policy.drained());
    }

    #[test]
    fn test_wal_feedback_preserves_large_debt_receipts_and_handoff() {
        let (mut policy, now) = seeded(Instant::now());
        policy.set_wal_pressure(Some(wal(12, 9)));
        let first = policy.enqueue(1, 5000, now).unwrap();
        let second = policy.enqueue(1, 5000, now).unwrap();
        let grant = policy
            .tick(now, pressure(now, f64::INFINITY, 500), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, first);
        assert_eq!(policy.snapshot().balance, -5000.0);
        let time = now + CONTROL_INTERVAL;
        policy.set_wal_pressure(Some(wal(13, 10)));
        assert!(
            policy
                .tick(time, pressure(time, f64::INFINITY, 500), false)
                .is_empty()
        );
        assert_eq!(policy.snapshot().balance, -4990.0);
        assert_eq!(policy.snapshot().inflight_requests, 1);
        assert_eq!(policy.snapshot().pending_requests, 1);
        policy.set_wal_pressure(None);
        let time = time + CONTROL_INTERVAL;
        assert!(
            policy
                .tick(time, pressure(time, f64::INFINITY, 500), false)
                .is_empty()
        );
        assert_eq!(policy.snapshot().balance, -4980.0);
        assert_eq!(policy.snapshot().inflight_requests, 1);
        assert!(policy.snapshot().wal_rate_limit.is_infinite());
        assert!(policy.cancel_pending(second, time));
        policy.refund(grant, time);
        assert_eq!(policy.snapshot().balance, 0.0);
        assert!(policy.drained());
    }
}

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
        p.wal_rate_limit = 1000.0;
        p.wal_cut_epoch = Some(7);
        p.wal_healthy_since = Some(now);
        p.wal_probe_healthy_since = Some(now);
        p.wal_probe_epoch = Some(8);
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
        assert_eq!(p.wal_cuts, 0);
        assert_eq!(p.growth_cuts, 0);
        assert_eq!(p.memory_rate, 1500.0);
        assert_eq!(p.wal_rate_limit, 1000.0);
        assert_eq!(p.wal_cut_epoch, Some(7));
        assert_eq!(p.wal_healthy_since, Some(now));
        assert_eq!(p.wal_probe_healthy_since, Some(now));
        assert_eq!(p.wal_probe_epoch, Some(8));
        assert_eq!(p.wal_last_cut, now);
        assert_eq!(p.wal_last_recovery, now);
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
