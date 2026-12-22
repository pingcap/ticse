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
    raft_io_batch_shadow::{
        Cohort as RaftIoCohort, DominantWriter, Load as RaftIoLoad,
        MultiAttribution as RaftIoMultiAttribution, Safety as RaftIoSafety,
    },
    raft_io_recovery::RecoveryLoad,
};

const CONTROL_INTERVAL: Duration = Duration::from_millis(100);
const STALE_AFTER: Duration = Duration::from_secs(3);
// Allow one more sampling window after freshness expires.
const STALE_BUDGET_MAX_AGE: Duration = STALE_AFTER.saturating_mul(2);
const HEALTHY_SOFT_RATIO: f64 = 0.95;
const HEALTHY_WINDOW: Duration = Duration::from_secs(5);
const RESIDENCY: Duration = Duration::from_secs(10);
const IDLE_RETENTION: Duration = Duration::from_secs(60);
pub(super) const MAX_KEYSPACES: usize = 4096;
const MAX_PENDING_REQUESTS: usize = 8192;
const MAX_TENANT_PENDING_REQUESTS: usize = 2048;
const CLEANUP_PENDING_REQUEST_RESERVE: usize = 32;
const MAX_CLEANUP_PENDING_BYTE_RESERVE: usize = 1 << 20;
const WINDOW_COUNT: u64 = 50;
const MIN_PRESSURE_INTERVAL: Duration = Duration::from_millis(500);
const GROWTH_PRESSURE_HORIZON: Duration = Duration::from_secs(10);
const GROWTH_RATE_FACTOR: f64 = 0.85;
const RECOVERY_RATE_FACTOR: f64 = 1.1;
const RAFT_IO_DOMINANT_SHARE: f64 = 0.8;
const RAFT_IO_COHORT_OUTSIDE_LOAD_RATIO: f64 = 0.5;

/// Leaves 1% of the Store byte limit for cleanup, up to 1 MiB, while
/// preserving the existing Store-wide bound for all requests.
///
/// Cleanup can use the remaining Store bytes even when its tenant is at
/// its ordinary share. An empty tenant can admit one ordinary request
/// above its share.
pub(super) fn pending_bytes_fit(
    bytes: usize,
    pending_bytes: usize,
    tenant_pending_bytes: usize,
    max_pending_bytes: usize,
    is_cleanup: bool,
) -> bool {
    if is_cleanup {
        return bytes <= max_pending_bytes.saturating_sub(pending_bytes);
    }
    // Leave at least one ordinary byte for even the smallest nonzero cap.
    let reserve = (max_pending_bytes / 100)
        .clamp(1, MAX_CLEANUP_PENDING_BYTE_RESERVE)
        .min(max_pending_bytes.saturating_sub(1));
    let ordinary_limit = max_pending_bytes - reserve;
    let tenant_limit = (max_pending_bytes / 10 * 3).max(1);
    bytes <= ordinary_limit.saturating_sub(pending_bytes)
        && (tenant_pending_bytes == 0 || bytes <= tenant_limit.saturating_sub(tenant_pending_bytes))
}

/// Leaves slots for cleanup in both Store queues, including when ordinary
/// requests occupy the slot limit without filling the byte budget.
pub(super) fn pending_requests_fit(
    pending_requests: usize,
    max_pending_requests: usize,
    is_cleanup: bool,
) -> bool {
    let limit = if is_cleanup {
        max_pending_requests
    } else {
        max_pending_requests.saturating_sub(CLEANUP_PENDING_REQUEST_RESERVE)
    };
    pending_requests < limit
}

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

impl Pressure {
    pub(super) fn is_fresh(&self) -> bool {
        self.age <= STALE_AFTER && !self.rate.is_nan()
    }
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
    pub raft_io_rate_control_enabled: bool,
    pub raft_io_rate_limit: f64,
    pub raft_io_rate_binding: bool,
}

/// An on-demand view for the bounded active-keyspace metrics registry.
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
    tenants: BTreeMap<u32, Tenant>,
    requests: BTreeMap<u64, u32>,
    // Unrestricted tenants sort before limited tenants. Only nonempty queues
    // have an entry; a grant changes one virtual-time key, not the whole map.
    ready: BTreeSet<(bool, u128, u32)>,
    next_id: u64,
    // At most one over-budget request may hold a direct-grant receipt.
    oversized_grant: Option<u64>,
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
    last_fresh_observation: Option<(Instant, u64)>,
    // Only a budget reduced by a sampling gap may probe near the soft limit.
    recovering_stale_floor: bool,
    near_soft_stable_since: Option<Instant>,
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
    active_region_waits: usize,
    region_limited_until: Option<Instant>,
    wal_recovery_healthy_since: Option<Instant>,
    raft_io_rate_control_enabled: bool,
    raft_io_rate_limit: f64,
    raft_io_rearming: bool,
    last_limited_wait: Instant,
    emergency_active: bool,
    // Cached once per classification, keeping per-keyspace diagnostics O(1).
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
            tenants: BTreeMap::new(),
            requests: BTreeMap::new(),
            ready: BTreeSet::new(),
            next_id: 1,
            oversized_grant: None,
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
            last_fresh_observation: None,
            recovering_stale_floor: false,
            near_soft_stable_since: None,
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
            active_region_waits: 0,
            region_limited_until: None,
            wal_recovery_healthy_since: None,
            raft_io_rate_control_enabled: false,
            raft_io_rate_limit: f64::INFINITY,
            raft_io_rearming: false,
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

    /// Suppresses recovery evidence while a request is delayed by Region flow
    /// control.
    pub fn begin_region_wait(&mut self) {
        self.active_region_waits += 1;
    }

    /// Starts the quiet window at the actual end of this wait, including
    /// cancellation.
    pub fn finish_region_wait(&mut self, ended: Instant) {
        self.active_region_waits -= 1;
        let until = ended + Duration::from_secs(10);
        self.region_limited_until = Some(
            self.region_limited_until
                .map_or(until, |old| old.max(until)),
        );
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

    /// Checks combined Store slots and Store/tenant bytes during a mode
    /// handoff. Both sets of counters are protected by the controller lock.
    pub fn fits_with_handoff(
        &self,
        keyspace: u32,
        bytes: usize,
        is_cleanup: bool,
        handoff_requests: usize,
        handoff_bytes: usize,
        tenant_handoff_bytes: usize,
    ) -> bool {
        let tenant_bytes = self.tenants.get(&keyspace).map_or(0, |t| t.pending_bytes);
        pending_requests_fit(
            self.requests.len() + handoff_requests,
            MAX_PENDING_REQUESTS,
            is_cleanup,
        ) && pending_bytes_fit(
            bytes,
            self.pending_bytes + handoff_bytes,
            tenant_bytes + tenant_handoff_bytes,
            self.max_pending_bytes,
            is_cleanup,
        )
    }

    /// Enqueues an ordinary write for policy tests.
    #[cfg(test)]
    pub fn enqueue(&mut self, keyspace: u32, bytes: usize, now: Instant) -> Result<u64, QueueFull> {
        self.enqueue_with_cleanup(keyspace, bytes, now, false)
    }

    /// Enqueues one prepared request without reserving future bucket credit.
    /// Explicit cleanup can use the reserved queue capacity and follows the
    /// same ordering and grant accounting as other requests.
    pub fn enqueue_with_cleanup(
        &mut self,
        keyspace: u32,
        bytes: usize,
        now: Instant,
        is_cleanup: bool,
    ) -> Result<u64, QueueFull> {
        self.record_offered(keyspace, bytes, now);
        self.ensure_tenant(keyspace, now)?;
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        // A single tenant's ordinary requests must also leave a slot for
        // that tenant's cleanup when the Store still has room.
        let tenant_request_limit = MAX_TENANT_PENDING_REQUESTS - usize::from(!is_cleanup);
        if !pending_requests_fit(self.requests.len(), MAX_PENDING_REQUESTS, is_cleanup)
            || tenant.queue.len() >= tenant_request_limit
            || self.next_id == u64::MAX
        {
            return Err(QueueFull::Requests);
        }
        if !pending_bytes_fit(
            bytes,
            self.pending_bytes,
            tenant.pending_bytes,
            self.max_pending_bytes,
            is_cleanup,
        ) {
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

    /// Grants an over-budget request without retaining it in the pending queue.
    /// The caller must record its offer and refresh pressure/rearm feedback
    /// first. Existing waiters and an outstanding oversized receipt take
    /// precedence; insufficient credit returns Busy rather than retaining
    /// an unbounded waiter.
    pub fn try_grant_oversized(
        &mut self,
        keyspace: u32,
        bytes: usize,
        now: Instant,
        is_cleanup: bool,
    ) -> Result<Grant, QueueFull> {
        self.ensure_tenant(keyspace, now)?;
        if self.next_id == u64::MAX {
            return Err(QueueFull::Requests);
        }
        if pending_bytes_fit(bytes, 0, 0, self.max_pending_bytes, is_cleanup)
            || self.has_pending()
            || self.oversized_grant.is_some()
            || !self.can_grant(self.tenants[&keyspace].limited, bytes)
        {
            return Err(QueueFull::Bytes);
        }
        let id = self.next_id;
        self.next_id += 1;
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        tenant.virtual_bytes = tenant.virtual_bytes.max(self.virtual_floor);
        let grant = self.grant(id, keyspace, bytes, now);
        self.oversized_grant = Some(id);
        self.finish_exit(keyspace, now);
        Ok(grant)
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
        if self.oversized_grant == Some(grant.id) {
            self.oversized_grant = None;
        }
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

    /// Changes Raft IO feedback after settling the old refill rate. Disabling
    /// feedback clears its cap without moving request ownership or byte debt.
    pub fn update_raft_io_rate_control(
        &mut self,
        enabled: bool,
        now: Instant,
        pressure: Pressure,
        allow_grant: bool,
    ) -> bool {
        if enabled == self.raft_io_rate_control_enabled {
            return false;
        }
        self.refill_for_mode(now, pressure, allow_grant);
        self.raft_io_rate_control_enabled = enabled;
        if !enabled {
            self.set_raft_io_rate_limit(f64::INFINITY);
        }
        self.last_control = None;
        true
    }

    pub fn raft_io_rate_control_enabled(&self) -> bool {
        self.raft_io_rate_control_enabled
    }

    /// Installs a newly sampled IO cap for the next grant decision.
    pub fn set_raft_io_rate_limit(&mut self, rate: f64) {
        self.raft_io_rearming = false;
        if self.raft_io_rate_limit != rate {
            self.raft_io_rate_limit = rate;
            self.last_control = None;
        }
    }

    /// Restores the previous IO cap before the next grant. The offer that
    /// depleted the release budget is already included in tenant demand.
    pub fn rearm_raft_io_rate_limit(&mut self, rate: f64) {
        self.set_raft_io_rate_limit(rate);
        self.raft_io_rearming = true;
        self.last_control = None;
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
        self.last_refill = self.last_refill.max(now);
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
            if self.raft_io_rearming {
                self.balance = self.balance.min(0.0);
            }
            self.control(now, pressure);
        }
        if !allow_grant {
            self.balance = self.balance.min(0.0);
            return Vec::new();
        }
        let mut grants = Vec::new();
        while let Some(&(limited, virtual_bytes, keyspace)) = self.ready.first() {
            let bytes = self.tenants[&keyspace].queue.front().unwrap().bytes;
            if !self.can_grant(limited, bytes) {
                self.tenants.get_mut(&keyspace).unwrap().last_wait = now;
                self.last_limited_wait = now;
                break;
            }
            let tenant = self.tenants.get_mut(&keyspace).unwrap();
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
            self.pending_bytes -= bytes;
            grants.push(self.grant(request.id, keyspace, bytes, now));
            let tenant = &self.tenants[&keyspace];
            if !tenant.queue.is_empty() {
                self.ready.insert((limited, tenant.virtual_bytes, keyspace));
            }
            self.finish_exit(keyspace, now);
        }
        grants
    }

    fn can_grant(&self, limited: bool, bytes: usize) -> bool {
        if !limited || bytes == 0 {
            return true;
        }
        let can_borrow = bytes as f64 > self.capacity() && self.balance >= 0.0;
        self.limited_rate > 0.0 && (self.balance >= bytes as f64 || can_borrow)
    }

    // Both queued and direct grants own a full receipt and the same byte charge.
    fn grant(&mut self, id: u64, keyspace: u32, bytes: usize, now: Instant) -> Grant {
        let tick = self.window_tick(now);
        let tenant = self.tenants.get_mut(&keyspace).unwrap();
        tenant.inflight += 1;
        tenant.inflight_bytes += bytes;
        self.inflight_bytes += bytes;
        self.inflight_requests += 1;
        if tenant.limited {
            self.balance -= bytes as f64;
            self.virtual_floor = self.virtual_floor.max(tenant.virtual_bytes);
            tenant.virtual_bytes = tenant.virtual_bytes.saturating_add(bytes as u128);
        }
        tenant.record(tick, 0, bytes as u64, now);
        Grant {
            id,
            keyspace,
            bytes,
            limited: tenant.limited,
            charge: if tenant.limited { bytes } else { 0 },
        }
    }

    fn emergency_reason(&self, pressure: Pressure, now: Instant) -> Option<&'static str> {
        if !pressure.is_fresh() {
            // A short sampling gap freezes the memory budget. Only a prolonged
            // gap (or no valid history) needs the emergency minimum.
            self.last_fresh_observation
                .is_none_or(|(at, _)| now.saturating_duration_since(at) > STALE_BUDGET_MAX_AGE)
                .then_some("stale")
        } else if pressure.process_pressure {
            Some("process_memory")
        } else if pressure.hard != 0 && pressure.usage >= pressure.hard {
            Some("hard_limit")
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
        let (mut active, mut grant, mut demand, mut dominant_rate, mut other_load) =
            (0, 0.0, 0.0, 0.0, 0.0);
        let mut dominant_load = 0.0;
        let mut workload = 0xcbf29ce484222325u64;
        let mut max_offered: f64 = 0.0;
        let mut dominant = None;
        let mut candidates = RaftIoCandidates::default();
        for (&keyspace, tenant) in &self.tenants {
            let rates = tenant.rates(tick);
            let current =
                rates.offered_short > 0.0 || rates.granted_short > 0.0 || !tenant.queue.is_empty();
            grant += rates.granted_long;
            if !current {
                continue;
            }
            max_offered = max_offered.max(rates.offered());
            // Use the same recent-traffic/queued definition as attribution;
            // grant rates never determine the recovery reference identity.
            workload = (workload ^ u64::from(keyspace)).wrapping_mul(0x100000001b3);
            active += 1;
            demand += rates.offered();
            candidates.observe(RaftIoCandidate {
                keyspace,
                demand: rates
                    .offered()
                    .max(tenant.pending_bytes as f64 / HEALTHY_WINDOW.as_secs_f64()),
                rates,
            });
            if rates.granted_long > dominant_rate {
                other_load += dominant_load;
                dominant_rate = rates.granted_long;
                dominant_load = rates.load();
                dominant = Some(DominantWriter {
                    keyspace,
                    granted_recently: rates.granted_short > 0.0,
                });
            } else {
                other_load += rates.load();
            }
        }
        let competition = active >= 2
            && dominant_rate >= min_rate
            && dominant_rate >= RAFT_IO_DOMINANT_SHARE * grant;
        RaftIoLoad {
            active,
            grant,
            demand,
            dominant: dominant.filter(|_| competition),
            multi: candidates.attribution(grant, min_rate),
            bypass_budget: other_load,
            safety_rate: self.memory_rate,
            recovery: RecoveryLoad {
                io_enabled: self.raft_io_rate_control_enabled,
                workload: candidates
                    .largest
                    .iter()
                    .flatten()
                    .filter(|writer| writer.demand >= max_offered * 0.5)
                    .fold(workload, |signature, writer| {
                        signature ^ u64::from(writer.keyspace).wrapping_mul(0x9e3779b97f4a7c15)
                    }),
                wal: self.wal_pressure,
                upstream_limited: self.active_region_waits != 0
                    || self.region_limited_until.is_some_and(|until| now < until),
            },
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
            wal_snapshot: self.wal_pressure,
            // Memory throttling cannot establish a healthy IO baseline.
            learning_blocked: self.memory_rate.is_finite(),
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
            && (pressure.soft == 0
                || pressure.usage as f64 <= pressure.soft as f64 * HEALTHY_SOFT_RATIO);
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

    /// Qualify on distinct source observations so repeated polls cannot turn
    /// one flat sample into five seconds of evidence.
    fn stale_floor_probe_ready(
        &mut self,
        pressure: Pressure,
        previous: Option<(Instant, u64)>,
    ) -> bool {
        if !self.recovering_stale_floor
            || self.emergency_active
            || pressure.usage as f64 <= pressure.soft as f64 * HEALTHY_SOFT_RATIO
            || pressure.usage >= pressure.soft
            || self.inflight_bytes > self.max_pending_bytes / 10
        {
            self.near_soft_stable_since = None;
            return false;
        }
        let at = pressure.observed_at;
        if let Some((last, usage)) = previous {
            if at == last {
                return false;
            }
            if at < last || at.duration_since(last) > STALE_AFTER || pressure.usage > usage {
                self.near_soft_stable_since = None;
            }
        }
        let since = *self.near_soft_stable_since.get_or_insert(at);
        at.saturating_duration_since(since) >= HEALTHY_WINDOW && !self.global_fallback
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
        let previous = self.last_fresh_observation;
        if pressure.is_fresh() {
            self.last_fresh_observation = Some((pressure.observed_at, pressure.usage));
            self.observe_growth(pressure, tick);
        }
        let emergency = self.emergency_reason(pressure, now);
        self.emergency_active = emergency.is_some();
        if let Some(reason) = emergency {
            self.fallback_until = now + HEALTHY_WINDOW;
            self.global_fallback = true;
            self.reason = reason;
            self.healthy_since = None;
        } else if pressure.is_fresh()
            && now >= self.fallback_until
            && self.inflight_bytes <= self.max_pending_bytes / 10
        {
            self.global_fallback = false;
        }

        let recovering = pressure.rate.is_infinite()
            && pressure.age <= STALE_AFTER
            && !pressure.process_pressure
            && (pressure.soft == 0
                || pressure.usage as f64 <= pressure.soft as f64 * HEALTHY_SOFT_RATIO)
            && self.inflight_bytes <= self.max_pending_bytes / 10;
        if recovering && emergency.is_none() {
            self.healthy_since.get_or_insert(now);
        } else {
            self.healthy_since = None;
        }
        if !pressure.is_fresh() {
            self.near_soft_stable_since = None;
            if emergency.is_some() {
                let floor = pressure.min_rate.max(1.0);
                self.recovering_stale_floor |= self.memory_rate > floor;
                self.memory_rate = floor;
            }
        } else if pressure.rate.is_finite() || self.growth_rate_limit.is_finite() {
            self.recovering_stale_floor = false;
            self.near_soft_stable_since = None;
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
            if emergency.is_some() {
                self.recovering_stale_floor = false;
            }
            let probe_ready = self.stale_floor_probe_ready(pressure, previous);
            if healthy && !self.has_pending() && self.balance >= 0.0 {
                self.recovering_stale_floor = false;
                self.memory_rate = f64::INFINITY;
            } else if (healthy || probe_ready)
                && now.saturating_duration_since(self.last_recovery_step) >= Duration::from_secs(1)
            {
                let mut next = self.memory_rate * RECOVERY_RATE_FACTOR;
                if probe_ready {
                    let queued_rate = self.pending_bytes as f64 / HEALTHY_WINDOW.as_secs_f64();
                    next = next.min(self.demand_rate(tick).max(queued_rate));
                }
                self.memory_rate = self.memory_rate.max(next);
                self.last_recovery_step = now;
            }
        }
        self.total_rate = self.memory_rate.min(self.effective_raft_io_rate_limit());
        let rearming = std::mem::take(&mut self.raft_io_rearming);

        // A returning tenant starts at the virtual floor. While the Store owes
        // tokens, preserve any lead it would lose by rejoining at that floor.
        let in_debt = self.balance < 0.0;
        let virtual_floor = self.virtual_floor;
        let trials = &self.trials;
        self.tenants.retain(|keyspace, tenant| {
            now.saturating_duration_since(tenant.last_activity) < IDLE_RETENTION
                || !tenant.queue.is_empty()
                || tenant.inflight != 0
                || (in_debt && tenant.virtual_bytes > virtual_floor)
                || trials.contains_key(keyspace)
        });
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
            self.classify(now, pressure, tick, rearming);
            self.bypass_rate = self.bypass_rate(tick);
            self.limited_rate = (self.total_rate - self.bypass_rate).max(0.0);
            self.balance = self.balance.min(self.capacity());
        }
        // Keep diagnostic reasons visible without turning a metadata rejection
        // or a brief sampling gap into Store-wide memory pressure.
        // A binding IO decision takes precedence over these advisory reasons.
        if !self.global_fallback && self.reason != "raft_io" {
            if !pressure.is_fresh() {
                self.reason = "stale";
            } else if now < self.metadata_overflow_until {
                self.reason = "metadata_capacity";
            }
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

    fn classify(&mut self, now: Instant, pressure: Pressure, tick: u64, rearming: bool) {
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
            // The release guard can see a burst before one full demand
            // window. Select its leading group before any new grants escape.
            let returning_burst = rearming && self.reason == "raft_io" && limited_count == 0;
            if bypass < self.total_rate * 0.9
                && !unfair
                && !returning_burst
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
            raft_io_rate_control_enabled: self.raft_io_rate_control_enabled,
            raft_io_rate_limit: self.effective_raft_io_rate_limit(),
            raft_io_rate_binding: self.reason == "raft_io"
                && self.effective_raft_io_rate_limit().is_finite(),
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
    fn test_out_of_order_refill_never_counts_an_interval_twice() {
        let start = Instant::now();
        for initial_balance in [-100.0, 0.0] {
            let mut p = policy(start);
            p.balance = initial_balance;
            p.limited_rate = 1000.0;
            p.last_refill = start + Duration::from_millis(100);
            for (millis, expected) in [(110, 10.0), (100, 10.0), (120, 20.0)] {
                p.refill(start + Duration::from_millis(millis), 1000.0, true);
                assert_eq!(p.balance, initial_balance + expected);
            }
        }
    }

    #[test]
    fn test_oversized_direct_grant_keeps_full_debt_and_one_outstanding_receipt() {
        let now = Instant::now();
        let bytes = 12 << 20;
        let mut p = Policy::new(Duration::from_millis(10), 8 << 20, now);
        let mut pressure = pressure((100 << 20) as f64);
        pressure.usage = pressure.hard;
        p.record_offered(1, bytes, now);
        p.tick(now, pressure, true);
        let grant = p.try_grant_oversized(1, bytes, now, false).unwrap();
        assert!(grant.limited);
        assert_eq!(grant.charge, bytes);
        assert_eq!(p.balance, -(bytes as f64));
        assert_eq!(p.snapshot().pending_bytes, 0);
        assert_eq!(p.snapshot().pending_requests, 0);
        assert_eq!(p.snapshot().inflight_bytes, bytes);
        assert_eq!(p.tenants[&1].virtual_bytes, bytes as u128);

        // Repayment does not release the slot while its receipt is outstanding.
        let later = now + Duration::from_millis(200);
        p.tick(later, pressure, true);
        assert!(p.balance >= 0.0);
        assert_eq!(
            p.try_grant_oversized(2, bytes, later, false).unwrap_err(),
            QueueFull::Bytes
        );
        p.complete(grant, later);
        let grant = p.try_grant_oversized(2, bytes, later, false).unwrap();
        p.complete(grant, later);
        assert!(p.balance < 0.0);
        assert_eq!(
            p.try_grant_oversized(1, bytes, later, false).unwrap_err(),
            QueueFull::Bytes
        );

        // A retry succeeds after repayment; pre-submit cancellation refunds it.
        let later = later + Duration::from_millis(200);
        p.tick(later, pressure, true);
        let grant = p.try_grant_oversized(1, bytes, later, false).unwrap();
        p.refund(grant, later);
        assert!(p.drained());
        assert!(p.oversized_grant.is_none());
        assert_eq!(p.snapshot().inflight_bytes, 0);
    }

    #[test]
    fn test_oversized_direct_grant_preserves_queue_order_and_cleanup_reserve() {
        let now = Instant::now();
        let max_pending = 8 << 20;
        let reserve = max_pending / 100;
        let mut p = Policy::new(Duration::from_millis(10), max_pending, now);
        let mut healthy = pressure(f64::INFINITY);
        healthy.usage = 500;
        p.tick(now, healthy, true);
        let ordinary = p.enqueue(1, max_pending - reserve, now).unwrap();
        assert_eq!(p.enqueue(2, 1, now), Err(QueueFull::Bytes));
        let cleanup = p.enqueue_with_cleanup(1, reserve, now, true).unwrap();
        assert_eq!(p.pending_bytes, max_pending);
        assert_eq!(
            p.try_grant_oversized(3, 12 << 20, now, false).unwrap_err(),
            QueueFull::Bytes
        );
        assert_eq!(p.pending_bytes, max_pending);
        assert_eq!(p.snapshot().inflight_bytes, 0);
        assert!(p.cancel_pending(ordinary, now));
        // Even cleanup already in the queue must not be overtaken.
        assert_eq!(
            p.try_grant_oversized(3, 12 << 20, now, false).unwrap_err(),
            QueueFull::Bytes
        );
        assert!(p.cancel_pending(cleanup, now));
        let grant = p.try_grant_oversized(3, 12 << 20, now, false).unwrap();
        assert!(!grant.limited);
        assert_eq!(grant.charge, 0);
        assert_eq!(p.pending_bytes, 0);
        p.refund(grant, now);
        assert!(p.drained());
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
    fn test_rearm_classifies_new_offender_before_grant_and_preserves_debt() {
        let now = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(5), 1 << 20, now);
        let pressure = pressure(f64::INFINITY);
        policy.update_raft_io_rate_control(true, now, pressure, true);
        assert!(policy.tick(now, pressure, true).is_empty());

        let victim = policy.enqueue(1, 128, now).unwrap();
        let offender = policy.enqueue(2, 10_000, now).unwrap();
        policy.balance = -200.0;
        policy.rearm_raft_io_rate_limit(1_000_000.0);
        let grants = policy.tick(now, pressure, true);
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].id, victim);
        assert!(!grants[0].limited);
        assert!(policy.tenants[&2].limited);
        assert_eq!(policy.balance, -200.0);
        assert_eq!(policy.snapshot().raft_io_rate_limit, 1_000_000.0);

        // The offender stays queued until old debt is repaid, then borrows
        // once using the existing oversized-request rule.
        let later = now + Duration::from_millis(1);
        let grants = policy.tick(later, pressure, true);
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].id, offender);
        assert!(grants[0].limited);
        assert!(policy.balance < 0.0);

        policy.update_raft_io_rate_control(false, later, pressure, true);
        assert!(policy.snapshot().raft_io_rate_limit.is_infinite());
        assert!(policy.balance < 0.0);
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
    fn test_raft_io_cap_stays_binding_during_metadata_overflow_and_stale_grace() {
        let now = Instant::now();
        let mut p = policy(now);
        let healthy = Pressure {
            observed_at: now,
            usage: 500,
            ..pressure(f64::INFINITY)
        };
        p.update_raft_io_rate_control(true, now, healthy, true);
        p.set_raft_io_rate_limit(200.0);
        p.metadata_overflow_until = now + HEALTHY_WINDOW;
        p.tick(now, healthy, true);
        let snapshot = p.snapshot();
        assert_eq!(snapshot.reason, "raft_io");
        assert_eq!(snapshot.total_rate, 200.0);
        assert!(snapshot.raft_io_rate_binding);

        for (seconds, rate, binding) in [(4, 200.0, true), (7, healthy.min_rate, false)] {
            let age = Duration::from_secs(seconds);
            p.tick(now + age, Pressure { age, ..healthy }, true);
            let snapshot = p.snapshot();
            assert_eq!(snapshot.reason, if binding { "raft_io" } else { "stale" });
            assert_eq!(snapshot.total_rate, rate);
            assert_eq!(snapshot.raft_io_rate_binding, binding);
        }
    }

    #[test]
    fn test_raft_io_cap_is_selective_and_online_disable_keeps_debt() {
        let now = Instant::now();
        let mut p = policy(now);
        let healthy = Pressure {
            usage: 800,
            ..pressure(1000.0)
        };
        assert!(p.update_raft_io_rate_control(true, now, healthy, true));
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
        assert!(p.update_raft_io_rate_control(false, now, healthy, true));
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
        assert!(load.dominant.is_none());
        let multi = load.multi.unwrap();
        assert_eq!(multi.cohort, RaftIoCohort::Pair([2, 7]));
        assert!(multi.grants_qualified);
        assert_eq!(multi.bypass_budget, 10.0);

        record_load(&mut policy, 9, 1100, now);
        let load = policy.raft_io_shadow_load(now, 100.0);
        assert!(load.dominant.is_none());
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
            assert!(load.dominant.is_none());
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
        assert!(load.dominant.is_none());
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
        p.update_raft_io_rate_control(true, now, hard, true);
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
    fn test_empty_tenant_queue_can_fit_one_write_above_its_share() {
        let now = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(20), 1000, now);
        let id = policy.enqueue(1, 500, now).unwrap();
        assert_eq!(policy.enqueue(1, 1, now), Err(QueueFull::Bytes));
        assert_eq!(policy.enqueue(2, 501, now), Err(QueueFull::Bytes));
        let grant = policy
            .tick(now, pressure(f64::INFINITY), true)
            .pop()
            .unwrap();
        assert_eq!(grant.id, id);
        assert_eq!(grant.bytes, 500);
        assert_eq!(policy.snapshot().pending_bytes, 0);
        assert_eq!(policy.enqueue(2, 1001, now), Err(QueueFull::Bytes));
    }

    #[test]
    fn test_cleanup_uses_reserved_bytes_and_keeps_tenant_fifo() {
        let now = Instant::now();
        let mut policy = Policy::new(Duration::from_millis(20), 1000, now);
        let ordinary = policy.enqueue(1, 990, now).unwrap();
        assert_eq!(policy.enqueue(2, 1, now), Err(QueueFull::Bytes));
        assert_eq!(
            policy.enqueue_with_cleanup(1, 11, now, true),
            Err(QueueFull::Bytes)
        );
        let cancelled = policy.enqueue_with_cleanup(1, 10, now, true).unwrap();
        assert_eq!(policy.snapshot().pending_bytes, 1000);
        assert_eq!(
            policy.enqueue_with_cleanup(2, 1, now, true),
            Err(QueueFull::Bytes)
        );
        assert!(policy.cancel_pending(cancelled, now));
        assert_eq!(policy.enqueue(2, 1, now), Err(QueueFull::Bytes));
        let cleanup = policy.enqueue_with_cleanup(1, 10, now, true).unwrap();

        let grants = policy.tick(now, pressure(f64::INFINITY), true);
        assert_eq!(
            grants.iter().map(|grant| grant.id).collect::<Vec<_>>(),
            [ordinary, cleanup]
        );
        assert_eq!(policy.snapshot().pending_bytes, 0);
    }

    #[test]
    fn test_region_recovery_resumes_ten_seconds_after_last_actual_end() {
        let started = Instant::now();
        let mut p = policy(started);
        let later = started + Duration::from_secs(30);
        p.begin_region_wait();
        p.begin_region_wait();
        p.finish_region_wait(started);
        assert!(p.raft_io_shadow_load(later, 10.0).recovery.upstream_limited);
        p.finish_region_wait(later);
        let cutoff = later + Duration::from_secs(10);
        assert!(
            p.raft_io_shadow_load(cutoff - Duration::from_nanos(1), 10.0)
                .recovery
                .upstream_limited
        );
        assert!(
            !p.raft_io_shadow_load(cutoff, 10.0)
                .recovery
                .upstream_limited
        );
    }

    #[test]
    fn test_handoff_and_managed_waiters_share_store_request_slots() {
        let now = Instant::now();
        let mut policy = policy(now);
        for request in 0..4096 {
            policy.enqueue(request % 4, 0, now).unwrap();
        }
        let ordinary_slots = 4096 - CLEANUP_PENDING_REQUEST_RESERVE;
        assert!(policy.fits_with_handoff(5, 0, false, ordinary_slots - 1, 0, 0));
        assert!(!policy.fits_with_handoff(5, 0, false, ordinary_slots, 0, 0));
        assert!(policy.fits_with_handoff(5, 0, true, 4095, 0, 0));
        assert!(!policy.fits_with_handoff(5, 0, true, 4096, 0, 0));
    }

    #[test]
    fn test_cleanup_uses_reserved_store_and_tenant_request_slots() {
        let now = Instant::now();
        let mut policy = policy(now);
        for _ in 0..MAX_TENANT_PENDING_REQUESTS - 1 {
            policy.enqueue(1, 0, now).unwrap();
        }
        assert_eq!(policy.enqueue(1, 0, now), Err(QueueFull::Requests));
        let tenant_cleanup = policy.enqueue_with_cleanup(1, 0, now, true).unwrap();
        assert_eq!(
            policy.enqueue_with_cleanup(1, 0, now, true),
            Err(QueueFull::Requests)
        );

        let ordinary_limit = MAX_PENDING_REQUESTS - CLEANUP_PENDING_REQUEST_RESERVE;
        for request in policy.snapshot().pending_requests..ordinary_limit {
            let keyspace = 2 + (request % 4) as u32;
            policy.enqueue(keyspace, 0, now).unwrap();
        }
        assert_eq!(policy.enqueue(6, 0, now), Err(QueueFull::Requests));
        for _ in 0..CLEANUP_PENDING_REQUEST_RESERVE {
            policy.enqueue_with_cleanup(6, 0, now, true).unwrap();
        }
        assert_eq!(policy.snapshot().pending_requests, MAX_PENDING_REQUESTS);
        assert_eq!(
            policy.enqueue_with_cleanup(6, 0, now, true),
            Err(QueueFull::Requests)
        );
        assert!(policy.cancel_pending(tenant_cleanup, now));
        assert_eq!(policy.enqueue(1, 0, now), Err(QueueFull::Requests));
        policy.enqueue_with_cleanup(1, 0, now, true).unwrap();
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
